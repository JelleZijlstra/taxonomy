"""Independent, explicit secondary backup; never used for ordinary opening."""

import hashlib
import sys
import time
from collections.abc import Callable
from contextlib import AbstractContextManager, nullcontext
from dataclasses import asdict, dataclass
from functools import wraps
from pathlib import Path
from typing import Any

from requests.exceptions import ConnectionError as RequestsConnectionError
from requests.exceptions import SSLError, Timeout

from taxonomy.library.io import receive
from taxonomy.library.references import FileRef, IntegrityError, verify

WRITE_CONTENTION = "too_many_write_operations"


def retry_transport[**P, T](function: Callable[P, T]) -> Callable[P, T]:
    """Retry whole reconcilable operations, never individual upload chunks."""

    @wraps(function)
    def wrapped(*args: P.args, **kwargs: P.kwargs) -> T:
        for attempt in range(5):
            try:
                return function(*args, **kwargs)
            except (RequestsConnectionError, Timeout) as exc:
                if isinstance(exc, SSLError) or attempt == 4:
                    raise
                delay = 2 ** (attempt + 1)
                print(
                    f"[{time.strftime('%H:%M:%S')}] Dropbox {function.__name__}: "
                    f"{type(exc).__name__}; retry {attempt + 1}/4 in {delay}s",
                    file=sys.stderr,
                    flush=True,
                )
                time.sleep(delay)
        raise AssertionError("unreachable")

    return wrapped


@dataclass(frozen=True)
class CopyRequest:
    reference: FileRef
    path: Path
    source_id: str
    content_hash: str

    def to_json(self) -> dict[str, Any]:
        return {**asdict(self), "path": str(self.path)}

    @classmethod
    def from_json(cls, data: dict[str, Any]) -> CopyRequest:
        return cls(
            FileRef(**data["reference"]),
            Path(data["path"]),
            data["source_id"],
            data["content_hash"],
        )


def content_hash(path: Path) -> str:
    result = hashlib.sha256()
    with path.open("rb") as stream:
        while chunk := stream.read(4 * 1024**2):
            result.update(hashlib.sha256(chunk).digest())
    return result.hexdigest()


class DropboxBackup:
    def __init__(
        self,
        client: Any,
        *,
        copy_client: Any = None,
        source_root: Path | None = None,
        backup_root: str = "/Apps/Hesperomys Library Backup",
        write_lock: AbstractContextManager[object] | None = None,
    ) -> None:
        self.client = client
        self.copy_client = copy_client
        self.source_root = source_root.resolve() if source_root is not None else None
        self.backup_root = backup_root.rstrip("/")
        self.write_lock = write_lock if write_lock is not None else nullcontext()

    def close(self) -> None:
        self.client.close()
        if self.copy_client is not None:
            self.copy_client.close()

    @staticmethod
    def metadata(client: Any, path: str) -> Any:
        import dropbox

        try:
            return client.files_get_metadata(path)
        except dropbox.exceptions.ApiError as exc:
            if exc.error.is_path() and exc.error.get_path().is_not_found():
                return None
            raise

    @staticmethod
    def receipt(meta: Any, reference: FileRef, expected: str) -> dict[str, str]:
        if meta.size != reference.size_bytes or meta.content_hash != expected:
            raise IntegrityError("Dropbox backup content differs")
        return {
            "id": meta.id,
            "rev": meta.rev,
            "path": "/" + reference.key,
            "content_hash": expected,
            "sha256": reference.sha256,
        }

    @retry_transport
    def list_checkpoints(
        self, *, limit: int = 100, cursor: str | None = None
    ) -> dict[str, Any]:
        import dropbox

        if not 1 <= limit <= 2000:
            raise ValueError("Dropbox listing limit must be between 1 and 2000")
        page = (
            self.client.files_list_folder_continue(cursor)
            if cursor
            else self.client.files_list_folder("/catalog", recursive=True, limit=limit)
        )
        entries = []
        for value in page.entries:
            if isinstance(value, dropbox.files.FileMetadata):
                entries.append(
                    {
                        "sha256": value.name,
                        "size_bytes": value.size,
                        "backup": {
                            "id": value.id,
                            "rev": value.rev,
                            "path": value.path_lower,
                            "content_hash": value.content_hash,
                            "sha256": value.name,
                        },
                    }
                )
        return {"checkpoints": entries, "more": page.has_more, "cursor": page.cursor}

    @retry_transport
    def prepare_copy(
        self, reference: FileRef, path: Path
    ) -> CopyRequest | dict[str, str] | None:
        """Read-only preparation; None selects the ordinary upload fallback."""
        verify(path, reference)
        expected = content_hash(path)
        meta = self.metadata(self.client, "/" + reference.key)
        if meta is not None:
            receipt = self.receipt(meta, reference, expected)
            verify(path, reference)
            return receipt
        if (
            self.copy_client is not None
            and self.source_root is not None
            and path.resolve().is_relative_to(self.source_root)
        ):
            source = "/" + path.resolve().relative_to(self.source_root).as_posix()
            original = self.metadata(self.copy_client, source)
            if (
                original is not None
                and getattr(original, "size", None) == reference.size_bytes
                and getattr(original, "content_hash", None) == expected
            ):
                verify(path, reference)
                return CopyRequest(reference, path, original.id, expected)
        return None

    @retry_transport
    def existing_copy(self, request: CopyRequest) -> dict[str, str] | None:
        verify(request.path, request.reference)
        meta = self.metadata(self.client, "/" + request.reference.key)
        if meta is None:
            return None
        receipt = self.receipt(meta, request.reference, request.content_hash)
        verify(request.path, request.reference)
        return receipt

    def verify_copy(
        self, request: CopyRequest, error: str | None = None
    ) -> dict[str, str]:
        receipt = self.existing_copy(request)
        if receipt is None:
            if error == WRITE_CONTENTION:
                raise RuntimeError(
                    f"Dropbox write contention persists: {request.path.name}; "
                    "copy incomplete, safe to resume migration"
                )
            raise IntegrityError(
                f"Dropbox batch destination missing: {request.path.name}: {error or 'no result'}"
            )
        return receipt

    def _copy_results(
        self, result: Any, requests: list[CopyRequest]
    ) -> list[str | None]:
        import dropbox

        if len(result.entries) != len(requests):
            raise IntegrityError("Dropbox batch result count differs")
        errors: list[str | None] = []
        for request, entry in zip(requests, result.entries, strict=True):
            if entry.is_success():
                try:
                    self.receipt(
                        entry.get_success(), request.reference, request.content_hash
                    )
                except IntegrityError as exc:
                    errors.append(str(exc))
                else:
                    errors.append(None)
            else:
                failure = entry.get_failure() if entry.is_failure() else None
                errors.append(
                    WRITE_CONTENTION
                    if isinstance(failure, dropbox.files.RelocationBatchErrorEntry)
                    and failure.is_too_many_write_operations()
                    else str(failure) if failure is not None else "Unknown batch result"
                )
        return errors

    @retry_transport
    def start_copy_batch(self, requests: list[CopyRequest]) -> str | list[str | None]:
        import dropbox

        # A lost response can leave an accepted job without its ID. Repeating
        # these create-only copies cannot overwrite or rename a destination;
        # conflict results are reconciled by verify_copy before saving receipts.
        with self.write_lock:
            result = self.copy_client.files_copy_batch_v2(
                [
                    dropbox.files.RelocationPath(
                        request.source_id,
                        self.backup_root + "/" + request.reference.key,
                    )
                    for request in requests
                ],
                autorename=False,
            )
        if result.is_async_job_id():
            return result.get_async_job_id()
        if not result.is_complete():
            raise IntegrityError("Unknown Dropbox batch launch result")
        return self._copy_results(result.get_complete(), requests)

    @retry_transport
    def poll_copy_batch(
        self, job_id: str, requests: list[CopyRequest]
    ) -> list[str | None] | None:
        import dropbox

        try:
            result = self.copy_client.files_copy_batch_check_v2(job_id)
        except dropbox.exceptions.ApiError as exc:
            if not exc.error.is_invalid_async_job_id():
                raise
            # Reconcile destinations instead of polling an expired ID forever.
            return ["Dropbox batch job ID unavailable" for _ in requests]
        if result.is_in_progress():
            return None
        if not result.is_complete():
            raise IntegrityError("Unknown Dropbox batch poll result")
        return self._copy_results(result.get_complete(), requests)

    @retry_transport
    def upload(
        self, reference: FileRef, path: Path, *, part_size: int = 8 * 1024**2
    ) -> dict[str, str]:
        import dropbox

        if not 0 < part_size <= 150 * 1024**2:
            raise ValueError("Dropbox part size must be between 1 byte and 150 MiB")
        verify(path, reference)
        expected = content_hash(path)
        target = "/" + reference.key
        meta = self.metadata(self.client, target)
        if meta is not None:
            receipt = self.receipt(meta, reference, expected)
            verify(path, reference)
            return receipt
        if (
            self.copy_client is not None
            and self.source_root is not None
            and path.resolve().is_relative_to(self.source_root)
        ):
            source = "/" + path.resolve().relative_to(self.source_root).as_posix()
            original = self.metadata(self.copy_client, source)
            if (
                original is not None
                and getattr(original, "size", None) == reference.size_bytes
                and getattr(original, "content_hash", None) == expected
            ):
                try:
                    with self.write_lock:
                        copied = self.copy_client.files_copy_v2(
                            original.id, self.backup_root + target, autorename=False
                        ).metadata
                except dropbox.exceptions.ApiError as exc:
                    if not (exc.error.is_to() and exc.error.get_to().is_conflict()):
                        raise
                else:
                    self.receipt(copied, reference, expected)
                # Read through the narrow app credential too: prove that it can
                # recover this copy after the migration credential is revoked.
                meta = self.metadata(self.client, target)
                if meta is None:
                    raise IntegrityError("Copied backup is not visible to the app")
                receipt = self.receipt(meta, reference, expected)
                verify(path, reference)
                return receipt
        try:
            with path.open("rb") as stream:
                if reference.size_bytes <= part_size:
                    data = stream.read()
                    with self.write_lock:
                        meta = self.client.files_upload(
                            data,
                            target,
                            mode=dropbox.files.WriteMode.add,
                            autorename=False,
                            strict_conflict=True,
                            content_hash=expected,
                            mute=True,
                        )
                else:
                    data = stream.read(part_size)
                    with self.write_lock:
                        session = self.client.files_upload_session_start(data)
                    offset = stream.tell()
                    while reference.size_bytes - offset > part_size:
                        chunk = stream.read(part_size)
                        if not chunk:
                            raise IntegrityError(
                                "Source truncated during Dropbox upload"
                            )
                        with self.write_lock:
                            self.client.files_upload_session_append_v2(
                                chunk,
                                dropbox.files.UploadSessionCursor(
                                    session.session_id, offset
                                ),
                            )
                        offset += len(chunk)
                    commit = dropbox.files.CommitInfo(
                        target,
                        mode=dropbox.files.WriteMode.add,
                        autorename=False,
                        strict_conflict=True,
                        mute=True,
                    )
                    data = stream.read(part_size)
                    with self.write_lock:
                        meta = self.client.files_upload_session_finish(
                            data,
                            dropbox.files.UploadSessionCursor(
                                session.session_id, offset
                            ),
                            commit,
                        )
        except dropbox.exceptions.ApiError as exc:
            if not exc.error.is_path():
                raise
            error = exc.error.get_path()
            reason = getattr(error, "reason", error)
            if not reason.is_conflict():
                raise
            meta = self.client.files_get_metadata(target)
        receipt = self.receipt(meta, reference, expected)
        verify(path, reference)
        return receipt

    def download(
        self,
        reference: FileRef,
        receipt: dict[str, str],
        target: Path | None,
        *,
        min_free_bytes: int = 0,
    ) -> None:
        meta, response = self.client.files_download("rev:" + receipt["rev"])
        try:
            if meta.id != receipt["id"] or meta.rev != receipt["rev"]:
                raise IntegrityError("Unexpected Dropbox revision")
            result = receive(
                response.iter_content(chunk_size=1024 * 1024),
                reference,
                target,
                min_free_bytes=min_free_bytes,
            )
            if result != receipt["content_hash"]:
                raise IntegrityError("Dropbox content hash mismatch")
        finally:
            response.close()

    def verify(self, reference: FileRef, receipt: dict[str, str]) -> None:
        """Explicit streaming restore test; never part of routine uploads."""
        self.download(reference, receipt, None)

    @retry_transport
    def stat(self, receipt: dict[str, str]) -> None:
        meta = self.client.files_get_metadata("rev:" + receipt["rev"])
        if meta.id != receipt["id"] or meta.content_hash != receipt["content_hash"]:
            raise IntegrityError("Dropbox backup metadata differs")
