import json
import mimetypes
import os
import shutil
import sqlite3
import subprocess
import tempfile
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import TYPE_CHECKING, Protocol

from taxonomy import config

from .cache import Cache
from .catalog import Catalog, now
from .io import receive, write_json
from .references import (
    CapacityError,
    ConflictError,
    DownloadPolicy,
    FileRef,
    PDFReference,
    digest,
    verify,
)

if TYPE_CHECKING:
    from taxonomy.apis.library_dropbox import DropboxBackup
    from taxonomy.apis.library_s3 import S3Archive
    from taxonomy.db.models.article.pdf import PDFSource


class Archive(Protocol):
    def download(
        self, reference: FileRef, target: Path, *, min_free_bytes: int = 0
    ) -> None: ...
    def upload(self, reference: FileRef, path: Path) -> str: ...
    def stat(self, reference: FileRef) -> None: ...


class Backup(Protocol):
    def upload(self, reference: FileRef, path: Path) -> dict[str, str]: ...
    def download(
        self,
        reference: FileRef,
        receipt: dict[str, str],
        target: Path,
        *,
        min_free_bytes: int = 0,
    ) -> None: ...
    def stat(self, receipt: dict[str, str]) -> None: ...
    def verify(self, reference: FileRef, receipt: dict[str, str]) -> None: ...


def enabled() -> bool:
    return config.get_options().library_mode != "legacy"


def validate_options(options: config.Options) -> None:
    if options.library_mode not in ("legacy", "mixed", "remote"):
        raise ValueError("library_mode must be legacy, mixed, or remote")
    roots = [
        options.library_state_path,
        options.launcher_path,
        options.library_path,
        options.item_file_path,
        options.pdf_text_path,
    ]
    if any(path == Path() for path in roots):
        raise ValueError(
            "Explicit library, launcher, state, ItemFile and text paths are required"
        )
    resolved = [path.resolve() for path in roots]
    for root in resolved[1:]:
        for parent in root.parents:
            if parent.name.casefold() == "dropbox" and resolved[0].is_relative_to(
                parent
            ):
                raise ValueError("Library state and PDF cache must be outside Dropbox")
    for i, left in enumerate(resolved):
        for right in resolved[i + 1 :]:
            if left.is_relative_to(right) or right.is_relative_to(left):
                raise ValueError(f"Library roots must not overlap: {left}, {right}")
    if not options.library_bucket:
        raise ValueError("Configure library_bucket explicitly")


def make_archive(*, write: bool = False) -> S3Archive:
    import boto3
    from botocore.config import Config

    from taxonomy.apis.library_s3 import S3Archive

    if not config.is_network_available():
        raise RuntimeError("Network access disabled")
    options = config.get_options()
    profile = options.library_archive_profile if write else options.library_read_profile
    client = boto3.Session(
        profile_name=profile, region_name=options.library_region
    ).client(
        "s3",
        config=Config(connect_timeout=10, read_timeout=60, retries={"max_attempts": 2}),
    )
    return S3Archive(client, options.library_bucket)


def make_backup() -> DropboxBackup:
    import dropbox

    from taxonomy.apis.library_dropbox import DropboxBackup

    if not config.is_network_available():
        raise RuntimeError("Network access disabled")
    path = config.get_options().library_dropbox_credentials
    credentials = json.loads(path.read_text())
    client = dropbox.Dropbox(
        app_key=credentials["app_key"],
        oauth2_refresh_token=credentials["refresh_token"],
        timeout=60,
        max_retries_on_error=2,
        max_retries_on_rate_limit=2,
    )
    if client.users_get_current_account().account_id != credentials["account_id"]:
        raise ValueError("Dropbox account differs from configured account")
    return DropboxBackup(client)


class Library:
    def __init__(
        self,
        catalog: Catalog,
        cache: Cache,
        *,
        archive: Archive | None = None,
        backup: Backup | None = None,
    ) -> None:
        self.catalog = catalog
        self.cache = cache
        self.archive = archive
        self.backup_backend = backup

    @contextmanager
    def local_file(
        self,
        reference: FileRef,
        *,
        policy: DownloadPolicy = DownloadPolicy.LOCAL_ONLY,
        use: bool = True,
        viewer: bool = False,
        legacy: Path | None = None,
        cold_only: bool = False,
    ) -> Iterator[Path]:
        def download(target: Path) -> None:
            archive = self.archive or make_archive()
            archive.download(
                reference, target, min_free_bytes=self.cache.min_free_bytes
            )

        permitted = (
            policy is DownloadPolicy.ALLOW
            and config.is_network_available()
            and reference.version_id is not None
        )
        with self.cache.acquire(
            reference,
            download if permitted else None,
            use=use,
            viewer=viewer,
            legacy=legacy,
            evictable=self.catalog.backup(reference) is not None,
            cold_only=cold_only,
        ) as path:
            yield path

    @contextmanager
    def local_pdf(
        self,
        reference: PDFReference,
        *,
        policy: DownloadPolicy = DownloadPolicy.LOCAL_ONLY,
        use: bool = True,
        legacy: Path | None = None,
    ) -> Iterator[PDFSource]:
        from taxonomy.db.models.article.pdf import PDFSource

        with self.local_file(
            reference.file, policy=policy, use=use, legacy=legacy
        ) as path:
            yield PDFSource(
                path,
                reference.start_page,
                reference.end_page,
                reference.auxiliary_ranges,
                reference.cache_key(),
            )

    def open(
        self,
        reference: FileRef,
        *,
        policy: DownloadPolicy = DownloadPolicy.ALLOW,
        legacy: Path | None = None,
        name: str | None = None,
        selection: PDFReference | None = None,
    ) -> None:
        with self.local_file(
            reference, policy=policy, viewer=True, legacy=legacy
        ) as path:
            if selection is not None:
                ranges = (
                    (selection.start_page, selection.end_page),
                    *selection.auxiliary_ranges,
                )
                print(
                    "Source PDF pages: "
                    + ", ".join(f"{start}–{end or 'end'}" for start, end in ranges)
                )
            # A presentation symlink costs no second PDF copy. Its target stays
            # protected by the viewer hold until explicitly released.
            name = (
                name
                or f"LibraryFile-{reference.file_id or reference.sha256[:12]}{reference.extension}"
            )
            if name:
                if Path(name).name != name or name in (".", ".."):
                    raise ValueError("Display name must be a filename")
                if not name.lower().endswith(reference.extension):
                    name += reference.extension
                if selection and (
                    selection.start_page != 1 or selection.end_page is not None
                ):
                    page_label = ", ".join(
                        f"{start}-{end or 'end'}" for start, end in ranges
                    )
                    name = f"{name[:-len(reference.extension)]} (PDF pp. {page_label}){reference.extension}"
                # Leave room for the suffix on filesystems with a 255-byte limit.
                name = (
                    name[: -len(reference.extension)]
                    .encode()[:230]
                    .decode(errors="ignore")
                    + reference.extension
                )
                display = self.cache.root / "views" / reference.sha256 / name
                self.cache.check_path(display.parent)
                display.parent.mkdir(parents=True, exist_ok=True)
                if display.is_symlink():
                    if display.resolve() != path.resolve():
                        display.unlink()
                elif display.exists():
                    raise FileExistsError(display)
                if not display.is_symlink():
                    display.symlink_to(path.resolve())
                path = display
            subprocess.run(["open", str(path)], check=True)

    def export(
        self,
        reference: FileRef,
        target: Path,
        *,
        policy: DownloadPolicy = DownloadPolicy.ALLOW,
    ) -> Path:
        if target.exists() or target.is_symlink():
            raise FileExistsError(target)
        target.parent.mkdir(parents=True, exist_ok=True)
        with (
            self.local_file(reference, policy=policy) as source,
            tempfile.TemporaryDirectory(dir=target.parent) as directory,
        ):
            temporary = Path(directory) / "export"
            with source.open("rb") as stream:
                receive(
                    iter(lambda: stream.read(1024 * 1024), b""),
                    reference,
                    temporary,
                    min_free_bytes=self.cache.min_free_bytes,
                )
            os.link(temporary, target)
        return target

    def prefetch(
        self, references: list[FileRef], *, max_bytes: int, pin: str | None = None
    ) -> list[FileRef]:
        unique = {reference.sha256: reference for reference in references}
        if sum(ref.size_bytes for ref in unique.values()) > max_bytes:
            raise CapacityError("Prefetch exceeds explicit byte budget")
        if pin:
            pinned = {sha for sha, _ in self.cache.status()["pins"]} | unique.keys()
            sizes = {ref.sha256: ref.size_bytes for ref in self.catalog.files()}
            sizes.update({sha: ref.size_bytes for sha, ref in unique.items()})
            if (
                any(sha not in sizes for sha in pinned)
                or sum(sizes[sha] for sha in pinned) > self.cache.max_bytes
            ):
                raise CapacityError("Pin set exceeds cache capacity")
        skipped = []
        for reference in unique.values():
            if pin:
                self.cache.pin(reference, pin)
            try:
                with self.local_file(
                    reference,
                    policy=DownloadPolicy.ALLOW,
                    use=False,
                    cold_only=pin is None,
                ):
                    pass
            except CapacityError:
                if pin:
                    raise
                skipped.append(reference)
        return skipped

    def operation_guard(self, owner: str, owner_id: int) -> dict[str, object]:
        primary = self.catalog.primary(owner, owner_id)
        return {
            "catalog_uuid": self.catalog.settings["catalog_uuid"],
            "owner_state": self.catalog.owner_state(owner, owner_id),
            "expected": primary.file_id if primary else None,
            "expected_file": primary.identity() if primary else None,
        }

    def check_operation_owner(self, data: dict[str, object]) -> None:
        if data.get("catalog_uuid") != self.catalog.settings[
            "catalog_uuid"
        ] or data.get("owner_state") != self.catalog.owner_state(
            str(data["owner"]), int(str(data["owner_id"]))
        ):
            raise ConflictError("Operation catalog or owner changed; review required")

    def check_operation(self, data: dict[str, object]) -> None:
        guard = self.operation_guard(str(data["owner"]), int(str(data["owner_id"])))
        if any(key not in data or data[key] != value for key, value in guard.items()):
            raise ConflictError(
                "Operation target changed or lacks identity guards; review required"
            )

    def begin_operation(
        self,
        source: Path,
        *,
        owner: str,
        owner_id: int,
        expected: int | None,
        reason: str,
    ) -> Path:
        guard = self.operation_guard(owner, owner_id)
        if guard["expected"] != expected:
            raise ConflictError("Primary changed before operation was recorded")
        for pending in (self.cache.root / "operations").glob("*.json"):
            edit = json.loads(pending.read_text())
            if (
                edit.get("kind") == "edit"
                and edit.get("source") == str(source.resolve())
                and edit.get("state") != "complete"
            ):
                if (edit["owner"], edit["owner_id"], edit["expected"]) != (
                    owner,
                    owner_id,
                    expected,
                ):
                    raise ConflictError(
                        "Working-copy target changed; review before promotion"
                    )
                self.check_operation(edit)
                backing = self.catalog.backing(owner_id) if owner == "article" else None
                old_backing = (
                    PDFReference.from_json(edit["expected_backing"])
                    if edit.get("expected_backing")
                    else None
                )
                if (backing.cache_key() if backing else None) != (
                    old_backing.cache_key() if old_backing else None
                ):
                    raise ConflictError(
                        "Working-copy backing changed; review before promotion"
                    )
        sha, size = digest(source)
        operation = self.cache.root / "operations" / f"{uuid.uuid4().hex}.json"
        write_json(
            operation,
            {
                **guard,
                "kind": "promote",
                "state": "pending",
                "source": str(source.resolve()),
                "sha256": sha,
                "size_bytes": size,
                "media_type": (
                    mimetypes.guess_type(source.name)[0] or "application/octet-stream"
                ),
                "owner": owner,
                "owner_id": owner_id,
                "expected": expected,
                "reason": reason,
            },
        )
        return operation

    def finish_operation(self, operation: Path, reference: FileRef) -> None:
        data = json.loads(operation.read_text())
        self.check_operation_owner(data)
        if reference.identity() != {
            key: data[key] for key in ("sha256", "size_bytes", "media_type")
        }:
            raise ConflictError("Completed file differs from operation intent")
        for path in (self.cache.root / "operations").glob("*.json"):
            edit = json.loads(path.read_text())
            if (
                edit.get("kind") == "edit"
                and edit.get("source") == data["source"]
                and (edit["owner"], edit["owner_id"])
                == (data["owner"], data["owner_id"])
            ):
                edit.update(state="complete", promoted_file_id=reference.file_id)
                write_json(path, edit)
        # Last durable write: a retry must still finish edit bookkeeping.
        data.update(state="complete", file_id=reference.file_id)
        write_json(operation, data)

    def work_copy(
        self, reference: FileRef, *, owner: str, owner_id: int, reason: str
    ) -> Path:
        guard = self.operation_guard(owner, owner_id)
        identity = uuid.uuid4().hex
        target = self.cache.root / "work" / identity / ("working" + reference.extension)
        operation = self.cache.root / "operations" / f"{identity}.json"
        backing = self.catalog.backing(owner_id) if owner == "article" else None
        write_json(
            operation,
            {
                **guard,
                "kind": "edit",
                "state": "editing",
                "source": str(target),
                "source_file": reference.file_id,
                "owner": owner,
                "owner_id": owner_id,
                "expected_backing": backing.to_json() if backing else None,
                "reason": reason,
            },
        )
        return self.export(reference, target)

    def stage(self, path: Path) -> FileRef:
        """Copy intake into protected staging. Never move or modify the input."""
        sha, size = digest(path)
        media = mimetypes.guess_type(path.name)[0] or "application/octet-stream"
        reference = FileRef(sha, size, media)
        directory = self.cache.root / "staging"
        directory.mkdir(parents=True, exist_ok=True)
        target = directory / (sha + reference.extension)
        self.cache.check_path(target)
        if not target.exists():
            if shutil.disk_usage(directory).free < size + self.cache.min_free_bytes:
                raise CapacityError("Insufficient staging space")
            with tempfile.NamedTemporaryFile(dir=directory, delete=False) as stream:
                temporary = Path(stream.name)
            try:
                with path.open("rb") as original:
                    receive(
                        iter(lambda: original.read(1024 * 1024), b""),
                        reference,
                        temporary,
                        min_free_bytes=self.cache.min_free_bytes,
                    )
                temporary.chmod(0o444)
                temporary.replace(target)
            finally:
                temporary.unlink(missing_ok=True)
        verify(target, reference)
        registered = self.catalog.register(reference)
        self.cache.register_source(registered, target)
        return registered

    def journal(self, reference: FileRef, **updates: object) -> dict[str, object]:
        with self.cache.locked():
            return self._journal(reference, updates)

    def _journal(
        self, reference: FileRef, updates: dict[str, object]
    ) -> dict[str, object]:
        directory = self.cache.root / "jobs"
        directory.mkdir(parents=True, exist_ok=True)
        target = directory / f"{reference.sha256}.json"
        old = json.loads(target.read_text()) if target.exists() else {}
        if "original" in updates:
            old.setdefault("originals", {})[str(updates["original"])] = {
                "owner": updates.get("owner"),
                "owner_id": updates.get("owner_id"),
            }
        if "work_copy" in updates:
            old.setdefault("work_copies", []).append(str(updates["work_copy"]))
        old.update(
            updates,
            sha256=reference.sha256,
            file_id=reference.file_id,
            updated_at=now(),
        )
        write_json(target, old)
        return old

    def archive_file(self, reference: FileRef, path: Path) -> FileRef:
        """Explicit write operation; remote success is journaled before catalog commit."""
        if not self.catalog.writable:
            raise PermissionError("Archiving requires explicit catalog write access")
        verify(path, reference)
        self.journal(reference, state="pending")
        archive = self.archive or make_archive(write=True)
        version = archive.upload(reference, path)
        self.journal(reference, state="s3_verified", version_id=version)
        archived = self.catalog.archive_receipt(reference, version)
        backup = self.backup_backend or make_backup()
        receipt = backup.upload(archived, path)
        # Verify a genuine restore, not just metadata, before marking a backup complete.
        backup.verify(archived, receipt)
        self.journal(archived, state="backup_verified", backup=receipt)
        self.catalog.save_backup(archived, receipt)
        self.journal(archived, state="receipts_committed")
        return archived

    def restore_backup(self, reference: FileRef) -> None:
        receipt = self.catalog.backup(reference)
        if receipt is None:
            raise ValueError("No verified Dropbox receipt")
        backup = self.backup_backend or make_backup()
        with self.cache.acquire(
            reference,
            lambda target: backup.download(
                reference, receipt, target, min_free_bytes=self.cache.min_free_bytes
            ),
            use=False,
            evictable=reference.version_id is not None,
            cache_only=True,
        ):
            pass

    def archive_pending(self, *, max_files: int, max_bytes: int) -> list[FileRef]:
        if max_files < 1 or max_bytes < 1:
            raise ValueError("Positive batch limits are required")
        selected: list[FileRef] = []
        total = 0
        for reference in self.catalog.files():
            if reference.version_id and self.catalog.backup(reference):
                continue
            if len(selected) >= max_files or total + reference.size_bytes > max_bytes:
                if not selected:
                    raise CapacityError(
                        f"Next pending file {reference.file_id} requires {reference.size_bytes} bytes; increase --max-bytes explicitly"
                    )
                break
            selected.append(reference)
            total += reference.size_bytes
        completed = []
        for reference in selected:
            with self.local_file(
                reference, policy=DownloadPolicy.ALLOW, use=False
            ) as path:
                completed.append(self.archive_file(reference, path))
        pending_checkpoint = any(
            reference.version_id
            and self.catalog.backup(reference)
            and (job := self.cache.root / "jobs" / f"{reference.sha256}.json").exists()
            and json.loads(job.read_text()).get("state") != "checkpoint_verified"
            for reference in self.catalog.files()
        )
        if completed or pending_checkpoint:
            self.checkpoint()
        return completed

    def record_staging_owner(
        self, reference: FileRef, owner: str, owner_id: int
    ) -> None:
        path = self.cache.root / "staging" / (reference.sha256 + reference.extension)
        verify(path, reference)
        self.journal(
            reference,
            original=str(path),
            owner=owner,
            owner_id=owner_id,
            state="staged",
        )

    def checkpoint(self) -> dict[str, object]:
        directory = self.cache.root / "checkpoints"
        directory.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=directory) as temporary:
            path = Path(temporary) / "catalog.sqlite3"
            self.catalog.snapshot(path)
            # Recovery metadata travels with the immutable checkpoint; restoring
            # it never silently installs old machine paths or overwrites drafts.
            with self.cache.locked(), sqlite3.connect(path) as db:
                intent = self.cache.root / "intent.json"
                recovery = {
                    "intent": json.loads(intent.read_text()) if intent.exists() else {},
                    "operations": {
                        p.stem: json.loads(p.read_text())
                        for p in (self.cache.root / "operations").glob("*.json")
                    },
                }
                db.execute(
                    "CREATE TABLE IF NOT EXISTS library_recovery (key TEXT PRIMARY KEY, value TEXT NOT NULL)"
                )
                db.execute(
                    "INSERT OR REPLACE INTO library_recovery VALUES ('local_intent',?)",
                    (json.dumps(recovery),),
                )
            snapshot = Catalog.open(path)
            try:
                covered = [
                    reference
                    for reference in snapshot.files()
                    if reference.version_id and snapshot.backup(reference)
                ]
                associations = set(
                    snapshot.connection.execute(
                        "SELECT owner_type,owner_id,file_id FROM library_association"
                    )
                )
            finally:
                snapshot.close()
            sha, size = digest(path)
            reference = FileRef(
                sha, size, "application/vnd.sqlite3", namespace="catalog"
            )
            version = (self.archive or make_archive(write=True)).upload(reference, path)
            backup = self.backup_backend or make_backup()
            receipt = backup.upload(reference, path)
            backup.verify(reference, receipt)
            result = {
                "catalog_uuid": self.catalog.settings["catalog_uuid"],
                "sha256": sha,
                "size_bytes": size,
                "version_id": version,
                "key": reference.key,
                "backup": receipt,
                "created_at": now(),
            }
            write_json(directory / f"{sha}.json", result)
            path.replace(directory / f"{sha}.sqlite3")
        for reference in covered:
            job = self.cache.root / "jobs" / f"{reference.sha256}.json"
            if job.exists():
                data = json.loads(job.read_text())
                owners = data.get("originals", {}).values()
                if all(
                    (owner["owner"], owner["owner_id"], reference.file_id)
                    in associations
                    for owner in owners
                ):
                    self.journal(
                        reference, checkpoint=result, state="checkpoint_verified"
                    )
        return result


def restore_checkpoint(
    receipt: dict[str, object],
    target: Path,
    *,
    from_dropbox: bool = False,
    archive: Archive | None = None,
    backup: Backup | None = None,
) -> None:
    """Restore to a new file for review; never replace a live database."""
    if target.exists():
        raise FileExistsError(target)
    reference = FileRef(
        str(receipt["sha256"]),
        int(str(receipt["size_bytes"])),
        "application/vnd.sqlite3",
        str(receipt["version_id"]) if receipt.get("version_id") else None,
        namespace="catalog",
    )
    with tempfile.TemporaryDirectory(dir=target.parent) as directory:
        temporary = Path(directory) / "restore.sqlite3"
        if from_dropbox:
            backup_receipt = receipt["backup"]
            if not isinstance(backup_receipt, dict):
                raise ValueError("Invalid Dropbox receipt")
            (backup or make_backup()).download(reference, backup_receipt, temporary)
        else:
            (archive or make_archive()).download(reference, temporary)
        verify(temporary, reference)
        restored = Catalog.open(temporary)
        try:
            if (
                receipt.get("catalog_uuid")
                and restored.settings["catalog_uuid"] != receipt["catalog_uuid"]
            ):
                raise ValueError("Restored catalog UUID differs")
            if restored.connection.execute("PRAGMA integrity_check").fetchone() != (
                "ok",
            ):
                raise ValueError("Invalid restored SQLite database")
        finally:
            restored.close()
        os.link(temporary, target)


@contextmanager
def configured_library(*, writable: bool = False) -> Iterator[Library]:
    options = config.get_options()
    validate_options(options)
    catalog = Catalog.open(options.db_filename, writable=writable)
    try:
        settings = catalog.settings
        if (settings["bucket"], settings["region"]) != (
            options.library_bucket,
            options.library_region,
        ):
            raise ValueError("Configured archive differs from the catalog")
        yield Library(
            catalog,
            Cache(
                options.library_state_path,
                max_bytes=options.library_cache_bytes,
                min_free_bytes=options.library_min_free_bytes,
            ),
        )
    finally:
        catalog.close()
