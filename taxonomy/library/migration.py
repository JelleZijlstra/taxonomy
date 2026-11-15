"""Reviewed, resumable migration and a separate single-original retirement gate."""

import fcntl
import json
import mimetypes
import shutil
import time
import unicodedata
from collections.abc import Callable, Iterable, Iterator
from pathlib import Path
from typing import Any

from .catalog import Catalog
from .checkpoints import validate_checkpoint
from .launchers import Launcher, safe_path, write
from .references import ConflictError, FileRef, digest, verify
from .service import Library, make_archive, make_backup
from .transfers import transfer_many


def inventory(*, hash_files: bool = False) -> dict[str, object]:
    from taxonomy import config
    from taxonomy.db.models import Article, ItemFile

    rows = []
    for model in (ItemFile, Article):
        for obj in model.select():
            if isinstance(obj, Article) and not obj.kind.is_electronic():
                continue
            path = obj.get_legacy_path()
            row: dict[str, Any] = {
                "owner": obj.clirm_table_name,
                "id": obj.id,
                "name": obj.name if isinstance(obj, Article) else obj.filename,
                "source": str(path.resolve()),
                "status": "missing",
                "owner_state": (
                    {"name": obj.name, "path": obj.path, "kind": obj.kind.value}
                    if isinstance(obj, Article)
                    else {"filename": obj.filename}
                ),
            }
            if isinstance(obj, Article):
                row["launcher"] = str(obj.relative_path() / (obj.name + ".taxonomy"))
            if path.exists():
                stat = path.stat()
                # macOS UF_DATALESS: don't silently hydrate a Dropbox placeholder.
                if getattr(stat, "st_flags", 0) & 0x40000000:
                    row["status"] = "online_only"
                else:
                    row.update(
                        status="local",
                        size_bytes=stat.st_size,
                        mtime_ns=stat.st_mtime_ns,
                    )
                    if hash_files:
                        row["sha256"], row["size_bytes"] = digest(path)
                    row["media_type"] = (
                        mimetypes.guess_type(path.name)[0] or "application/octet-stream"
                    )
            rows.append(row)
    return {
        "format": "taxonomy-library-manifest",
        "version": 2,
        "database": str(config.get_options().db_filename.resolve()),
        "files": rows,
    }


def check_owner(catalog: Catalog, row: dict[str, Any]) -> None:
    from taxonomy.db.constants import ArticleKind

    state = catalog.owner_state(row["owner"], row["id"])
    if state != row.get("owner_state"):
        raise ConflictError("Catalog owner changed since inventory")
    if row["owner"] == "article":
        kind = state["kind"]
        if not isinstance(kind, int) or not ArticleKind(kind).is_electronic():
            raise ConflictError("Migration requires an active electronic Article")
        launcher = str(
            Path(str(state["path"] or "")) / (str(state["name"]) + ".taxonomy")
        )
        if row["name"] != state["name"] or row["launcher"] != launcher:
            raise ConflictError("Manifest launcher differs from reviewed Article")
    elif row["name"] != state["filename"]:
        raise ConflictError("Manifest filename differs from reviewed ItemFile")


def plan_manifest(
    library: Library,
    manifest: dict[str, Any],
    launcher_root: Path,
    *,
    verify_sources: bool = True,
) -> list[tuple[dict[str, Any], FileRef, Path, FileRef | None]]:
    if (
        manifest.get("format") != "taxonomy-library-manifest"
        or manifest.get("version") != 2
    ):
        raise ValueError("Unsupported migration manifest")
    plans = []
    owners = set()
    launcher_paths: dict[str, str] = {}
    # Validate the complete batch before any association or filesystem changes.
    total = len(manifest["files"])
    action = "validating and hashing" if verify_sources else "checking metadata for"
    library.report(f"Preflight: {action} {total} source files")
    for index, row in enumerate(manifest["files"], 1):
        if row["status"] != "local" or "sha256" not in row:
            raise ValueError("Apply requires a reviewed, fully hashed local manifest")
        reference = FileRef(row["sha256"], row["size_bytes"], row["media_type"])
        source = Path(row["source"])
        if not source.is_absolute() or source.is_symlink():
            raise ValueError("Manifest requires absolute, nonsymlink source files")
        if getattr(source.stat(), "st_flags", 0) & 0x40000000:
            raise ValueError("Online-only source requires explicit materialization")
        if verify_sources:
            verify(source, reference)
        else:
            info = source.stat()
            if info.st_size != reference.size_bytes or (
                "mtime_ns" in row and info.st_mtime_ns != row["mtime_ns"]
            ):
                raise ConflictError(f"Source changed since inventory: {source}")
        owner = library.catalog.table(row["owner"])
        identity = (owner, row["id"])
        if identity in owners:
            raise ConflictError("Duplicate owner in manifest")
        owners.add(identity)
        check_owner(library.catalog, row)
        existing = library.catalog.primary(owner, row["id"])
        if existing and existing.sha256 != reference.sha256:
            raise ConflictError("Migration cannot replace a newer preferred file")
        if owner == "article":
            relative = Path(row["launcher"])
            destination = safe_path(launcher_root, relative)
            for length in range(1, len(relative.parts) + 1):
                component = str(Path(*relative.parts[:length]))
                folded = unicodedata.normalize("NFC", component).casefold()
                if folded in launcher_paths and launcher_paths[folded] != component:
                    raise ConflictError(
                        "Case/Unicode collision in planned launcher tree"
                    )
                launcher_paths[folded] = component
            expected_launcher = Launcher(
                library.catalog.settings["catalog_uuid"], row["id"]
            )
            if (
                destination.exists()
                and Launcher.read(destination, expected_launcher.catalog_uuid)
                != expected_launcher
            ):
                raise ConflictError("Launcher destination belongs to another Article")
        plans.append((row, reference, source, existing))
        if index % 10 == 0 or index == total:
            library.report(f"Preflight: validated {index}/{total} files")
    return plans


def bind_ranges(library: Library, owners: Iterable[Any] | None = None) -> None:
    from taxonomy.db.models import Article

    from .integration import dependents, pdf_reference

    # clirm streams from a separate connection. Finish its read cursor before
    # committing catalog writes, which otherwise block on our own SQLite reader.
    bindings = []
    articles = (
        Article.select_valid()
        if owners is None
        else (article for owner in owners for article in dependents(owner))
    )
    seen = set()
    for article in articles:
        if article.id in seen:
            continue
        seen.add(article.id)
        if library.catalog.primary("article", article.id) is None:
            backing = pdf_reference(article)
            if backing:
                bindings.append((article.id, backing))
    for article_id, backing in bindings:
        library.catalog.bind(article_id, backing, "Migration range binding")


def apply_manifest(
    library: Library,
    manifest: dict[str, Any],
    launcher_root: Path,
    *,
    upload: bool = False,
    max_bytes: int = 1_000_000_000,
    max_files: int = 100,
    freeze_ranges: Callable[[Library], None] | None = None,
    full: bool = False,
    workers: int = 1,
    dropbox_batch_size: int = 1,
) -> None:
    """One invocation, bounded checkpoints; rerun the same manifest to resume."""
    if not library.catalog.writable:
        raise PermissionError("Explicit writable catalog required")
    if max_files < 1 or max_bytes < 1:
        raise ValueError("Positive batch limits are required")
    if workers < 1:
        raise ValueError("At least one transfer worker is required")
    if not 1 <= dropbox_batch_size <= 1000:
        raise ValueError("Dropbox batch size must be between 1 and 1000")
    if full and not upload:
        raise ValueError("Full migration requires --upload")
    plans = plan_manifest(library, manifest, launcher_root, verify_sources=not full)
    if (
        not full
        and upload
        and (
            len(plans) > max_files
            or sum(ref.size_bytes for _, ref, _, _ in plans) > max_bytes
        )
    ):
        raise ValueError("Migration exceeds explicit batch transfer limits")
    library.cache.root.mkdir(parents=True, exist_ok=True)
    with (library.cache.root / "migration.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise ConflictError("Another migration is running") from exc
        if not full:
            with library.migration_operations():
                _apply_manifest(
                    library,
                    manifest,
                    launcher_root,
                    upload=upload,
                    max_bytes=max_bytes,
                    max_files=max_files,
                    freeze_ranges=freeze_ranges,
                    workers=workers,
                    dropbox_batch_size=dropbox_batch_size,
                )
            return
        pending = [
            row
            for row, ref, _, _ in plans
            if not migration_complete(library, row, ref, launcher_root)
        ]
        library.report(
            f"Full migration: {len(plans) - len(pending)} already checkpointed; {len(pending)} remaining"
        )
        chunk: list[dict[str, Any]] = []
        size = 0

        def apply_chunk() -> None:
            if not chunk:
                return
            with library.migration_operations():
                _apply_manifest(
                    library,
                    {**manifest, "files": chunk},
                    launcher_root,
                    upload=True,
                    max_files=max_files,
                    max_bytes=max(max_bytes, size),
                    freeze_ranges=freeze_ranges,
                    workers=workers,
                    dropbox_batch_size=dropbox_batch_size,
                )

        for row in pending:
            if chunk and (
                len(chunk) >= max_files or size + row["size_bytes"] > max_bytes
            ):
                apply_chunk()
                chunk = []
                size = 0
            chunk.append(row)
            size += row["size_bytes"]
        apply_chunk()
        library.report(f"Full migration complete: {len(plans)} files")


def migration_complete(
    library: Library, row: dict[str, Any], ref: FileRef, launcher_root: Path
) -> bool:
    check_owner(library.catalog, row)
    if row["owner"] == "article" and not (launcher_root / row["launcher"]).exists():
        return False
    current = library.catalog.primary(row["owner"], row["id"])
    if (
        current is None
        or current.identity() != ref.identity()
        or not current.version_id
    ):
        return False
    if library.catalog.backup(current) is None:
        return False
    if "mtime_ns" not in row:
        verify(Path(row["source"]), ref)
    path = library.cache.root / "jobs" / f"{ref.sha256}.json"
    if not path.exists():
        return False
    job = json.loads(path.read_text())
    return (
        job.get("state") == "checkpoint_verified"
        and job.get("checkpoint", {}).get("catalog_uuid")
        == library.catalog.settings["catalog_uuid"]
        and job.get("originals", {}).get(row["source"])
        == {"owner": row["owner"], "owner_id": row["id"]}
    )


def _apply_manifest(
    library: Library,
    manifest: dict[str, Any],
    launcher_root: Path,
    *,
    upload: bool,
    max_bytes: int,
    max_files: int,
    freeze_ranges: Callable[[Library], None] | None,
    workers: int,
    dropbox_batch_size: int,
) -> None:
    plans = plan_manifest(library, manifest, launcher_root)
    if upload and (
        len(plans) > max_files
        or sum(ref.size_bytes for _, ref, _, _ in plans) > max_bytes
    ):
        raise ValueError("Migration exceeds explicit batch transfer limits")
    plans = [
        plan
        for plan in plans
        if not (upload and migration_complete(library, plan[0], plan[1], launcher_root))
    ]
    if not plans:
        library.report("All files already checkpointed; nothing to migrate")
        return
    library.cache.register_sources([(ref, source) for _, ref, source, _ in plans])
    total_bytes = sum(ref.size_bytes for _, ref, _, _ in plans)
    completed_bytes = 0
    last_report_bytes = 0
    started = time.monotonic()
    prepared_count = 0
    completed_count = 0

    def prepare(
        row: dict[str, Any], reference: FileRef, source: Path, existing: FileRef | None
    ) -> tuple[Path, FileRef]:
        nonlocal prepared_count
        prepared_count += 1
        library.report(
            f"File {prepared_count}/{len(plans)}: {row['owner']} {row['id']} — {source.name}"
        )
        check_owner(library.catalog, row)
        if row["owner"] == "article":
            write(
                launcher_root,
                Path(row["launcher"]),
                Launcher(library.catalog.settings["catalog_uuid"], row["id"]),
            )
        operation = library.begin_operation(
            source,
            owner=row["owner"],
            owner_id=row["id"],
            expected=existing.file_id if existing else None,
            reason="Reviewed library migration",
        )
        reference = library.catalog.register(reference)
        return operation, reference

    def finish(
        row: dict[str, Any],
        reference: FileRef,
        source: Path,
        existing: FileRef | None,
        operation: Path,
    ) -> None:
        nonlocal completed_bytes, last_report_bytes, completed_count
        # A duplicate-content owner may not have supplied the transferred path.
        # Recheck every original before associating it, including on resume.
        verify(source, reference)
        with library.catalog.transaction():
            check_owner(library.catalog, row)
            current = library.catalog.primary(row["owner"], row["id"])
            if existing is None or existing.file_id != reference.file_id:
                library.check_operation(json.loads(operation.read_text()))
            elif current is None or current.file_id != reference.file_id:
                raise ConflictError("Primary changed while resuming migration")
            library.catalog.promote(
                row["owner"],
                row["id"],
                reference,
                expected=existing.file_id if existing else None,
                reason="Reviewed library migration",
            )
        if row["owner"] == "article":
            write(
                launcher_root,
                Path(row["launcher"]),
                Launcher(library.catalog.settings["catalog_uuid"], row["id"]),
            )
        library.journal(
            reference, owner=row["owner"], owner_id=row["id"], original=str(source)
        )
        library.finish_operation(operation, reference)
        completed_count += 1
        completed_bytes += reference.size_bytes
        if (
            completed_count % 10 == 0
            or completed_bytes - last_report_bytes >= 100_000_000
            or completed_count == len(plans)
        ):
            library.report(
                f"Completed {completed_count}/{len(plans)} files; "
                f"{completed_bytes / 1e6:.1f}/{total_bytes / 1e6:.1f} MB "
                f"of source payload in {time.monotonic() - started:.0f}s"
            )
            last_report_bytes = completed_bytes

    if upload and workers > 1:
        library.report(
            f"Parallel transfers: {workers} workers; one Dropbox write at a time"
        )
        # One transfer per hash; every owner still gets its own guarded operation.
        groups: dict[
            str, list[tuple[dict[str, Any], FileRef, Path, FileRef | None]]
        ] = {}
        operations: dict[tuple[str, int], Path] = {}
        for plan in plans:
            groups.setdefault(plan[1].sha256, []).append(plan)

        def sources() -> Iterator[tuple[FileRef, Path]]:
            for group in groups.values():
                for row, ref, source, existing in group:
                    operation, registered = prepare(row, ref, source, existing)
                    operations[row["owner"], row["id"]] = operation
                yield registered, group[0][2]

        def complete(reference: FileRef) -> None:
            for row, _, source, existing in groups[reference.sha256]:
                finish(
                    row,
                    reference,
                    source,
                    existing,
                    operations[row["owner"], row["id"]],
                )

        transfer_many(
            library, sources(), complete, workers=workers, batch_size=dropbox_batch_size
        )
    else:
        for row, reference, source, existing in plans:
            operation, reference = prepare(row, reference, source, existing)
            if upload:
                reference = library.archive_file(reference, source)
            finish(row, reference, source, existing, operation)
    library.report("Binding dependent Article page ranges")
    if freeze_ranges is None:
        from taxonomy.db.models import Article, ItemFile

        bind_ranges(
            library,
            (
                (Article if row["owner"] == "article" else ItemFile)(row["id"])
                for row, _, _, _ in plans
            ),
        )
    else:
        freeze_ranges(library)
    if upload:
        library.checkpoint()
    library.report(f"Migration complete: {len(plans)} files")


def retirement_eligible(library: Library, reference: FileRef, original: Path) -> bool:
    """Read-only preliminary gate; retire_original rechecks before deletion."""
    if reference.version_id is None or library.catalog.backup(reference) is None:
        return False
    verify(original, reference)
    journal = library.cache.root / "jobs" / f"{reference.sha256}.json"
    if not journal.exists():
        return False
    data = json.loads(journal.read_text())
    if data.get("state") != "checkpoint_verified" or str(original) not in data.get(
        "originals", {}
    ):
        return False
    if any(Path(path).exists() for path in data.get("work_copies", [])):
        return False
    for operation in (library.cache.root / "operations").glob("*.json"):
        edit = json.loads(operation.read_text())
        if (
            edit.get("kind") == "edit"
            and edit.get("state") != "complete"
            and edit.get("source_file") == reference.file_id
        ):
            return False
    checkpoint = data.get("checkpoint", {})
    return checkpoint.get("catalog_uuid") == library.catalog.settings["catalog_uuid"]


def retire_original(
    library: Library, reference: FileRef, original: Path, launcher_root: Path
) -> None:
    """Explicit single-file retirement, retaining verified bytes in the cache.

    This is never called by migration. The CLI requires a separate --apply.
    Unknown files, changed bytes, absent receipts and pending edits all block it.
    """
    if original.is_symlink() or not retirement_eligible(library, reference, original):
        raise ConflictError("Original is not eligible for retirement")
    if original.resolve().is_relative_to((library.cache.root / "cache").resolve()):
        raise ConflictError("Use cache pruning for disposable cache entries")
    if reference.file_id is None:
        raise ConflictError("Unregistered original")
    journal = json.loads(
        (library.cache.root / "jobs" / f"{reference.sha256}.json").read_text()
    )
    owner = journal["originals"][str(original)]
    owner_type = library.catalog.table(owner["owner"])
    owner_id = owner["owner_id"]
    if owner_type == "article":
        row = library.catalog.connection.execute(
            "SELECT name,path FROM article WHERE id=?", (owner_id,)
        ).fetchone()
        if row is None:
            raise ConflictError("Missing Article")
        launcher = safe_path(launcher_root, Path(row[1] or "") / (row[0] + ".taxonomy"))
        if (
            Launcher.read(launcher, library.catalog.settings["catalog_uuid"]).article_id
            != owner_id
        ):
            raise ConflictError("Launcher points to another Article")
    receipt = library.catalog.backup(reference)
    assert receipt is not None
    archive = library.archive or make_archive()
    backup = library.backup_backend or make_backup()
    archive.stat(reference)
    backup.stat(receipt)
    checkpoint = journal["checkpoint"]
    snapshot_ref = FileRef(
        checkpoint["sha256"],
        checkpoint["size_bytes"],
        "application/vnd.sqlite3",
        checkpoint["version_id"],
        namespace="catalog",
    )
    archive.stat(snapshot_ref)
    backup.stat(checkpoint["backup"])
    snapshot = library.cache.root / "checkpoints" / f"{snapshot_ref.sha256}.sqlite3"
    verify(snapshot, snapshot_ref)
    restored = Catalog.open(snapshot)
    try:
        validate_checkpoint(restored)
        if (
            restored.settings["catalog_uuid"]
            != library.catalog.settings["catalog_uuid"]
        ):
            raise ConflictError("Checkpoint belongs to another catalog")
        for catalog in (library.catalog, restored):
            if (
                catalog.file(reference.file_id) != reference
                or catalog.backup(reference) != receipt
            ):
                raise ConflictError("Incomplete checkpoint file receipts")
            association = catalog.connection.execute(
                "SELECT 1 FROM library_association WHERE owner_type=? AND owner_id=? AND file_id=?",
                (owner_type, owner_id, reference.file_id),
            ).fetchone()
            if not association:
                raise ConflictError(
                    "File association is missing from catalog/checkpoint"
                )
    finally:
        restored.close()
    # Copy/admit first. Capacity failure leaves the original intact, on capacity failure.
    with library.cache.acquire(
        reference,
        lambda target: shutil.copyfile(original, target),
        use=False,
        cache_only=True,
        evictable=True,
    ):
        verify(original, reference)
        if not retirement_eligible(library, reference, original):
            raise ConflictError("Retirement state changed")
        library.journal(reference, retirement_prepared=str(original))
        original.unlink()
        library.journal(reference, retired_original=str(original))
