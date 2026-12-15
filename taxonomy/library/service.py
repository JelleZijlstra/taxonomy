import hashlib
import json
import mimetypes
import os
import shutil
import subprocess
import tempfile
import uuid
from collections.abc import Callable, Generator
from contextlib import contextmanager
from contextvars import ContextVar
from itertools import groupby
from pathlib import Path
from typing import TYPE_CHECKING, Any, Protocol

from taxonomy import config

from .cache import Cache
from .catalog import Catalog, now
from .checkpoints import FORMAT, VERSION, validate_checkpoint, write_checkpoint
from .io import receive, write_json
from .operations import Operations
from .references import (
    CapacityError,
    ConflictError,
    DownloadPolicy,
    FileRef,
    IntegrityError,
    MultiPDFReference,
    PDFBacking,
    PDFReference,
    decode_pdf_backing,
    digest,
    verify,
)

if TYPE_CHECKING:
    from taxonomy.apis.library_dropbox import DropboxBackup
    from taxonomy.apis.library_s3 import S3Archive
    from taxonomy.db.models.article.pdf import PDFSource


shared_pdf_cache: ContextVar[Cache | None] = ContextVar(
    "shared_pdf_cache", default=None
)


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


@contextmanager
def configured_catalog(*, writable: bool = False) -> Generator[Catalog]:
    """Catalog access needs no cache, provider credentials, or storage configuration."""
    catalog = Catalog.open(config.get_options().db_filename, writable=writable)
    try:
        yield catalog
    finally:
        catalog.close()


def validate_options(options: config.Options) -> None:
    roots = [options.library_state_path, options.launcher_path, options.pdf_text_path]
    if any(path == Path() for path in roots):
        raise ValueError("Explicit launcher, state and text paths are required")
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


def dropbox_client(path: Path) -> Any:
    import dropbox

    from taxonomy.apis.library_dropbox import retry_transport

    if not config.is_network_available():
        raise RuntimeError("Network access disabled")
    credentials = json.loads(path.read_text())
    client = dropbox.Dropbox(
        app_key=credentials["app_key"],
        oauth2_refresh_token=credentials["refresh_token"],
        timeout=60,
        max_retries_on_error=2,
        max_retries_on_rate_limit=2,
    )
    try:
        account = retry_transport(client.users_get_current_account)()
        if account.account_id != credentials["account_id"]:
            raise ValueError("Dropbox account differs from configured account")
    except BaseException:
        client.close()
        raise
    return client


def make_backup() -> DropboxBackup:
    from taxonomy.apis.library_dropbox import DropboxBackup

    return DropboxBackup(
        dropbox_client(config.get_options().library_dropbox_credentials)
    )


def make_copy_backup(credentials: Path, source_root: Path) -> DropboxBackup:
    normal = config.get_options().library_dropbox_credentials
    if (
        json.loads(credentials.read_text())["account_id"]
        != json.loads(normal.read_text())["account_id"]
    ):
        raise ValueError("Migration credential belongs to a different Dropbox account")
    backup = make_backup()
    backup.copy_client = dropbox_client(credentials)
    backup.source_root = source_root.resolve()
    return backup


class Library:
    def __init__(
        self,
        catalog: Catalog,
        cache: Cache,
        *,
        archive: Archive | None = None,
        backup: Backup | None = None,
        archive_factory: Callable[[], Archive] | None = None,
        backup_factory: Callable[[], Backup] | None = None,
        progress: Callable[[str], None] | None = None,
    ) -> None:
        self.catalog = catalog
        self.cache = cache
        self.operations = Operations(cache)
        self.archive = archive
        self.backup_backend = backup
        self.archive_factory = archive_factory or (
            lambda: archive if archive is not None else make_archive(write=True)
        )
        self.backup_factory = backup_factory or (
            lambda: backup if backup is not None else make_backup()
        )
        self.progress = progress
        self.catalog.progress = self.report
        self._read_archive: S3Archive | None = None
        self._write_archive: Archive | None = None
        self._migration_operations: list[tuple[Path, dict[str, Any]]] | None = None

    def reader(self) -> Archive:
        if self.archive is not None:
            return self.archive
        if self._read_archive is None:
            self._read_archive = make_archive()
        return self._read_archive

    def writer(self) -> Archive:
        if self.archive is not None:
            return self.archive
        if self._write_archive is None:
            self._write_archive = self.archive_factory()
        return self._write_archive

    def backup(self) -> Backup:
        if self.backup_backend is None:
            self.backup_backend = self.backup_factory()
        return self.backup_backend

    def operation_records(
        self, *, edits_only: bool = False
    ) -> list[tuple[Path, dict[str, Any]]]:
        if self._migration_operations is not None:
            records = self._migration_operations
        else:
            records = self.operations.records()
        return [
            (path, data)
            for path, data in records
            if not edits_only or data.get("kind") == "edit"
        ]

    def organize_operations(self) -> None:
        if not self.operations.marker.exists():
            self.report("Classifying existing operation journals (one time)")
        self.operations.organize()

    @contextmanager
    def migration_operations(self) -> Generator[None]:
        self.organize_operations()
        self._migration_operations = [
            (path, data)
            for path, data in self.operation_records()
            if data.get("state") != "complete"
        ]
        try:
            yield
        finally:
            self._migration_operations = None

    def report(self, message: str) -> None:
        if self.progress is not None:
            self.progress(message)

    @contextmanager
    def local_file(
        self,
        reference: FileRef,
        *,
        policy: DownloadPolicy = DownloadPolicy.LOCAL_ONLY,
        use: bool = True,
        legacy: Path | None = None,
    ) -> Generator[Path]:
        def download(target: Path) -> None:
            self.reader().download(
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
            legacy=legacy,
            evictable=self.catalog.backup(reference) is not None,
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
    ) -> Generator[PDFSource]:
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

    @contextmanager
    def local_assembled_pdf(
        self,
        reference: MultiPDFReference,
        *,
        policy: DownloadPolicy = DownloadPolicy.LOCAL_ONLY,
        use: bool = True,
    ) -> Generator[PDFSource]:
        from taxonomy.db.models.article.pdf import PDFSource

        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "article.pdf"
            self._compose_pdf(reference, path, policy=policy, use=use)
            yield PDFSource(path, immutable_key=reference.cache_key())

    def _compose_pdf(
        self, reference: PDFBacking, target: Path, *, policy: DownloadPolicy, use: bool
    ) -> None:
        import pymupdf

        parts: list[tuple[PDFReference, str]]
        if isinstance(reference, MultiPDFReference):
            parts = [(s.reference, s.locator) for s in reference.segments]
        else:
            parts = [(reference, "")]
            parts.extend(
                (PDFReference(reference.file, start, end), "")
                for start, end in reference.auxiliary_ranges
            )
        with pymupdf.open() as combined:
            bookmarks = []
            for file, segments in groupby(parts, key=lambda part: part[0].file):
                with (
                    self.local_file(file, policy=policy, use=use) as path,
                    pymupdf.open(path) as pdf,
                ):
                    for ref, locator in segments:
                        end = ref.end_page if ref.end_page is not None else len(pdf)
                        if (
                            not pdf.is_pdf
                            or pdf.needs_pass
                            or not ref.start_page <= end <= len(pdf)
                        ):
                            raise ValueError(
                                f"Invalid source PDF range: {locator or ref}"
                            )
                        if locator:
                            bookmarks.append([1, locator, len(combined) + 1])
                        combined.insert_pdf(
                            pdf, from_page=ref.start_page - 1, to_page=end - 1
                        )
            if bookmarks:
                combined.set_toc(bookmarks)
            combined.save(target)

    def open_assembled_pdf(self, reference: MultiPDFReference, *, name: str) -> None:
        if Path(name).name != name or name in ("", ".", ".."):
            raise ValueError("Display name must be a filename")
        digest = hashlib.sha256(reference.cache_key().encode()).hexdigest()
        directory = self.cache.root / "views" / "assembled" / digest
        display_name = name.removesuffix(".pdf").encode()[:230].decode(errors="ignore")
        target = directory / f"{display_name}.pdf"
        self.cache.check_path(target)
        directory.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=directory) as temporary:
            path = Path(temporary) / "article.pdf"
            self._compose_pdf(reference, path, policy=DownloadPolicy.ALLOW, use=True)
            path.replace(target)
        subprocess.run(["open", str(target)], check=True)

    def open(
        self,
        reference: FileRef,
        *,
        policy: DownloadPolicy = DownloadPolicy.ALLOW,
        legacy: Path | None = None,
        name: str | None = None,
        selection: PDFReference | None = None,
    ) -> None:
        with self.local_file(reference, policy=policy, legacy=legacy) as path:
            ranges: tuple[tuple[int, int | None], ...] = ()
            if selection is not None:
                ranges = (
                    (selection.start_page, selection.end_page),
                    *selection.auxiliary_ranges,
                )
                print(
                    "Source PDF pages: "
                    + ", ".join(f"{start}–{end or 'end'}" for start, end in ranges)
                )
            # Presentation links share the cached bytes and are removed on eviction.
            # Keep cache filenames stable; successful dispatch refreshes LRU recency.
            extension = reference.extension
            if extension == ".bin":
                extension = (
                    Path(name or "").suffix
                    or mimetypes.guess_extension(reference.media_type)
                    or extension
                ).lower()
            name = (
                name
                or f"LibraryFile-{reference.file_id or reference.sha256[:12]}{extension}"
            )
            if name:
                if Path(name).name != name or name in (".", ".."):
                    raise ValueError("Display name must be a filename")
                if not name.lower().endswith(extension):
                    name += extension
                if selection and (
                    selection.start_page != 1 or selection.end_page is not None
                ):
                    page_label = ", ".join(
                        f"{start}-{end or 'end'}" for start, end in ranges
                    )
                    name = f"{name[:-len(extension)]} (PDF pp. {page_label}){extension}"
                # Leave room for the suffix on filesystems with a 255-byte limit.
                name = (
                    name[: -len(extension)].encode()[:230].decode(errors="ignore")
                    + extension
                )
                display = self.cache.root / "views" / reference.sha256 / name
                self.cache.check_path(display.parent)
                display.parent.mkdir(parents=True, exist_ok=True)
                # macOS resolves symlinks back to the hash-named cache file.
                # Hard links preserve the display name without copying the bytes.
                if display.is_symlink():
                    display.unlink()
                elif display.exists() and not display.samefile(path):
                    if not display.is_file():
                        raise FileExistsError(display)
                    try:
                        verify(display, reference)
                    except IntegrityError as exc:
                        raise FileExistsError(display) from exc
                    # A stale view can still point to an older copy of the file.
                    # Create the replacement before touching the existing view.
                    with tempfile.TemporaryDirectory(dir=display.parent) as directory:
                        replacement = Path(directory) / "view"
                        replacement.hardlink_to(path)
                        replacement.replace(display)
                if not display.exists():
                    display.hardlink_to(path)
                path = display
            subprocess.run(["open", str(path)], check=True)

    def export(
        self,
        reference: FileRef | PDFBacking,
        target: Path,
        *,
        policy: DownloadPolicy = DownloadPolicy.ALLOW,
    ) -> Path:
        """Copy a whole file byte for byte, or assemble only the requested PDF pages."""
        if target.exists() or target.is_symlink():
            raise FileExistsError(target)
        target.parent.mkdir(parents=True, exist_ok=True)
        if (
            isinstance(reference, PDFReference)
            and reference.start_page == 1
            and reference.end_page is None
        ):
            reference = reference.file
        with tempfile.TemporaryDirectory(dir=target.parent) as directory:
            temporary = Path(directory) / "export.pdf"
            if isinstance(reference, FileRef):
                with (
                    self.local_file(reference, policy=policy) as source,
                    source.open("rb") as stream,
                ):
                    receive(
                        iter(lambda: stream.read(1024 * 1024), b""),
                        reference,
                        temporary,
                        min_free_bytes=self.cache.min_free_bytes,
                    )
            else:
                self._compose_pdf(reference, temporary, policy=policy, use=True)
            os.link(temporary, target)
        return target

    def prefetch(self, references: list[FileRef], *, max_bytes: int) -> list[FileRef]:
        unique = {reference.sha256: reference for reference in references}
        if sum(ref.size_bytes for ref in unique.values()) > max_bytes:
            raise CapacityError("Prefetch exceeds explicit byte budget")
        if sum(ref.size_bytes for ref in unique.values()) > self.cache.max_bytes:
            raise CapacityError("Prefetch exceeds cache capacity")
        skipped = []
        for reference in unique.values():
            try:
                with self.local_file(reference, policy=DownloadPolicy.ALLOW):
                    pass
            except CapacityError:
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
        expected_content: tuple[str, int] | None = None,
    ) -> Path:
        self.organize_operations()
        guard = self.operation_guard(owner, owner_id)
        if guard["expected"] != expected:
            raise ConflictError("Primary changed before operation was recorded")
        records = self.operation_records()
        for _pending, edit in records:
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
                    decode_pdf_backing(edit["expected_backing"])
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
        if expected_content is not None and (sha, size) != expected_content:
            raise ConflictError("Source changed since promotion was reviewed")
        operation = self.operations.path(
            f"migration-{owner}-{owner_id}-{sha}"
            if self._migration_operations is not None
            else uuid.uuid4().hex
        )
        if operation.exists() and all(path != operation for path, _ in records):
            records = [*records, (operation, json.loads(operation.read_text()))]
        for pending, edit in records:
            if (
                edit.get("kind") == "promote"
                and (edit.get("state") != "complete" or pending == operation)
                and edit.get("source") == str(source.resolve())
                and (edit.get("owner"), edit.get("owner_id")) == (owner, owner_id)
            ):
                self.check_operation_owner(edit)
                if (edit.get("sha256"), edit.get("size_bytes")) != (sha, size):
                    raise ConflictError("Pending migration source changed")
                current = self.catalog.primary(owner, owner_id)
                if current is None or current.sha256 != sha:
                    self.check_operation(edit)
                return pending
        self.operations.write(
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
        if self._migration_operations is not None:
            self._migration_operations.append(
                (operation, json.loads(operation.read_text()))
            )
        return operation

    def finish_operation(self, operation: Path, reference: FileRef) -> None:
        self.organize_operations()
        operation = self.operations.path(operation.stem)
        data = json.loads(operation.read_text())
        self.check_operation_owner(data)
        if reference.identity() != {
            key: data[key] for key in ("sha256", "size_bytes", "media_type")
        }:
            raise ConflictError("Completed file differs from operation intent")
        for path, edit in self.operation_records():
            if (
                edit.get("kind") == "edit"
                and edit.get("source") == data["source"]
                and (edit["owner"], edit["owner_id"])
                == (data["owner"], data["owner_id"])
            ):
                edit.update(state="complete", promoted_file_id=reference.file_id)
                self.operations.complete(path, edit)
        # Last durable write: a retry must still finish edit bookkeeping.
        data.update(state="complete", file_id=reference.file_id)
        self.operations.complete(operation, data)
        if self._migration_operations is not None:
            self._migration_operations = [
                (path, value)
                for path, value in self._migration_operations
                if path != operation and value.get("state") != "complete"
            ]

    def work_copy(
        self, reference: FileRef, *, owner: str, owner_id: int, reason: str
    ) -> Path:
        self.organize_operations()
        guard = self.operation_guard(owner, owner_id)
        identity = uuid.uuid4().hex
        target = self.cache.root / "work" / identity / ("working" + reference.extension)
        operation = self.operations.path(identity)
        backing = self.catalog.backing(owner_id) if owner == "article" else None
        self.operations.write(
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
            catalog_uuid=self.catalog.settings["catalog_uuid"],
            updated_at=now(),
        )
        write_json(target, old)
        return old

    def archive_file(
        self,
        reference: FileRef,
        path: Path,
        *,
        batch_position: tuple[int, int] | None = None,
    ) -> FileRef:
        """Explicit write operation; remote success is journaled before catalog commit."""
        if not self.catalog.writable:
            raise PermissionError("Archiving requires explicit catalog write access")
        verify(path, reference)
        self.journal(reference, state="pending")
        archive = self.writer()
        reference = self.catalog.register(reference)
        prefix = f"({batch_position[0]}/{batch_position[1]}) " if batch_position else ""
        self.report(
            f"{prefix}S3 upload: {path.name} ({reference.size_bytes / 1e6:.1f} MB)"
        )
        if reference.version_id:
            archive.stat(reference)
            version = reference.version_id
        else:
            version = archive.upload(reference, path)
        archived = self.record_archive(reference, version)
        backup = self.backup()
        self.report(f"{prefix}S3 verified; Dropbox backup: {path.name}")
        receipt = self.catalog.backup(archived)
        if receipt is None:
            receipt = backup.upload(archived, path)
        else:
            backup.stat(receipt)
        # upload() checks provider-reported size and Dropbox content_hash.
        self.record_backup(archived, receipt)
        self.report(f"{prefix}Dropbox verified: {path.name}")
        return archived

    def record_archive(self, reference: FileRef, version: str) -> FileRef:
        self.journal(reference, state="s3_verified", version_id=version)
        return self.catalog.archive_receipt(reference, version)

    def record_backup(self, reference: FileRef, receipt: dict[str, str]) -> None:
        self.journal(reference, state="backup_verified", backup=receipt)
        self.catalog.save_backup(reference, receipt)
        self.journal(reference, state="receipts_committed")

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

    def finish_migration(self, references: list[FileRef]) -> None:
        """Record local completion only after associations and ranges are committed."""
        for reference in {ref.sha256: ref for ref in references}.values():
            self.journal(reference, state="complete", migration_pending=False)

    def archive_pending(
        self, *, max_files: int | None = None, max_bytes: int | None = None
    ) -> list[FileRef]:
        if (max_files is not None and max_files < 1) or (
            max_bytes is not None and max_bytes < 1
        ):
            raise ValueError("Positive batch limits are required")
        selected: list[FileRef] = []
        total = 0
        for reference in self.catalog.files():
            if reference.version_id and self.catalog.backup(reference):
                continue
            if (max_files is not None and len(selected) >= max_files) or (
                max_bytes is not None and total + reference.size_bytes > max_bytes
            ):
                if not selected:
                    raise CapacityError(
                        f"Next pending file {reference.file_id} requires {reference.size_bytes} bytes; increase --max-bytes explicitly"
                    )
                break
            selected.append(reference)
            total += reference.size_bytes
        file_count = len(selected)
        noun = "file" if file_count == 1 else "files"
        self.report(
            f"Archiving {file_count} pending library {noun} to S3 and Dropbox..."
        )
        completed = []
        for index, reference in enumerate(selected, 1):
            with self.local_file(
                reference, policy=DownloadPolicy.ALLOW, use=False
            ) as path:
                completed.append(
                    self.archive_file(
                        reference, path, batch_position=(index, file_count)
                    )
                )
        return completed

    def record_staging_owner(
        self, reference: FileRef, owner: str, owner_id: int
    ) -> None:
        path = self.cache.root / "staging" / (reference.sha256 + reference.extension)
        verify(path, reference)
        receipt = self.catalog.backup(reference)
        archived = reference.version_id is not None and receipt is not None
        self.journal(
            reference,
            original=str(path),
            owner=owner,
            owner_id=owner_id,
            state="receipts_committed" if archived else "staged",
            version_id=reference.version_id,
            backup=receipt,
        )

    def checkpoint(self) -> dict[str, object]:
        self.report("Preparing library-metadata checkpoint")
        directory = self.cache.root / "checkpoints"
        directory.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=directory) as temporary:
            path = Path(temporary) / "catalog.sqlite3"
            # Recovery metadata travels with the immutable checkpoint; restoring
            # it never silently installs old machine paths or overwrites drafts.
            with self.cache.locked():
                intent = self.cache.root / "intent.json"
                recovery = {
                    "intent": json.loads(intent.read_text()) if intent.exists() else {},
                    "operations": {
                        p.stem: data for p, data in self.operation_records()
                    },
                }
                write_checkpoint(self.catalog, path, recovery)
            snapshot = Catalog.open(path)
            try:
                catalog_uuid = snapshot.settings["catalog_uuid"]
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
            self.report(f"Checkpoint: uploading {size / 1e6:.1f} MB to S3")
            version = self.writer().upload(reference, path)
            backup = self.backup()
            self.report("Checkpoint: S3 verified; uploading to Dropbox")
            receipt = backup.upload(reference, path)
            result = {
                "format": FORMAT,
                "format_version": VERSION,
                "catalog_uuid": catalog_uuid,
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
        self.report("Checkpoint verified on S3 and Dropbox")
        return result


def restore_checkpoint(
    receipt: dict[str, object],
    target: Path,
    *,
    from_dropbox: bool = False,
    archive: Archive | None = None,
    backup: Backup | None = None,
) -> None:
    """Download a checkpoint for review, not installation as a taxonomy database."""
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
            kind = validate_checkpoint(restored)
            if receipt.get("format", kind) != kind or (
                "format_version" in receipt and receipt["format_version"] != VERSION
            ):
                raise ConflictError("Checkpoint format differs from receipt")
        finally:
            restored.close()
        os.link(temporary, target)


@contextmanager
def configured_library(*, writable: bool = False) -> Generator[Library]:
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
        library = Library(
            catalog,
            Cache(
                options.library_state_path,
                max_bytes=options.library_cache_bytes,
                min_free_bytes=options.library_min_free_bytes,
                read_fallback=shared_pdf_cache.get(),
            ),
        )
        try:
            yield library
        finally:
            if library._read_archive is not None:
                library._read_archive.close()
    finally:
        catalog.close()
