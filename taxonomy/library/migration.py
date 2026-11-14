"""Reviewed, resumable migration and a separate single-original retirement gate."""

import json
import mimetypes
import shutil
import unicodedata
from collections.abc import Callable
from pathlib import Path
from typing import Any

from .catalog import Catalog
from .launchers import Launcher, safe_path, write
from .references import ConflictError, FileRef, digest, verify
from .service import Library, make_archive, make_backup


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
    library: Library, manifest: dict[str, Any], launcher_root: Path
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
    for row in manifest["files"]:
        if row["status"] != "local" or "sha256" not in row:
            raise ValueError("Apply requires a reviewed, fully hashed local manifest")
        reference = FileRef(row["sha256"], row["size_bytes"], row["media_type"])
        source = Path(row["source"])
        if not source.is_absolute() or source.is_symlink():
            raise ValueError("Manifest requires absolute, nonsymlink source files")
        if getattr(source.stat(), "st_flags", 0) & 0x40000000:
            raise ValueError("Online-only source requires explicit materialization")
        verify(source, reference)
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
    return plans


def bind_ranges(library: Library) -> None:
    from taxonomy.db.models import Article

    from .integration import pdf_reference

    for article in Article.select_valid():
        if library.catalog.primary("article", article.id) is None:
            backing = pdf_reference(article)
            if backing:
                library.catalog.bind(article.id, backing, "Migration range binding")


def apply_manifest(
    library: Library,
    manifest: dict[str, Any],
    launcher_root: Path,
    *,
    upload: bool = False,
    max_bytes: int = 1_000_000_000,
    max_files: int = 100,
    freeze_ranges: Callable[[Library], None] = bind_ranges,
) -> None:
    if not library.catalog.writable:
        raise PermissionError("Explicit writable catalog required")
    plans = plan_manifest(library, manifest, launcher_root)
    if upload and (
        len(plans) > max_files
        or sum(ref.size_bytes for _, ref, _, _ in plans) > max_bytes
    ):
        raise ValueError("Migration exceeds explicit batch transfer limits")
    for row, reference, source, existing in plans:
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
        library.cache.register_source(reference, source)
        if upload:
            reference = library.archive_file(reference, source)
        with library.catalog.transaction():
            check_owner(library.catalog, row)
            library.check_operation(json.loads(operation.read_text()))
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
    freeze_ranges(library)
    if upload:
        checkpoint = library.checkpoint()
        for row, ref, source, _ in plans:
            reference = library.catalog.register(ref)
            library.journal(
                reference,
                checkpoint=checkpoint,
                state="checkpoint_verified",
                original=str(source),
                owner=row["owner"],
                owner_id=row["id"],
            )


def retirement_eligible(library: Library, reference: FileRef, original: Path) -> bool:
    """Read-only preliminary gate; retire_original rechecks before deletion."""
    if reference.version_id is None or library.catalog.backup(reference) is None:
        return False
    if (reference.sha256,) in library.cache.status()["viewers"]:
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
    # Copy/admit first. Capacity failure leaves the original intact, including pins.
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
