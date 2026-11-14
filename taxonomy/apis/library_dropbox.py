"""Independent, explicit secondary backup; never used for ordinary opening."""

import hashlib
from pathlib import Path
from typing import Any

from taxonomy.library.io import receive
from taxonomy.library.references import FileRef, IntegrityError, verify


def content_hash(path: Path) -> str:
    result = hashlib.sha256()
    with path.open("rb") as stream:
        while chunk := stream.read(4 * 1024**2):
            result.update(hashlib.sha256(chunk).digest())
    return result.hexdigest()


class DropboxBackup:
    def __init__(self, client: Any) -> None:
        self.client = client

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

    def upload(
        self, reference: FileRef, path: Path, *, part_size: int = 8 * 1024**2
    ) -> dict[str, str]:
        import dropbox

        if not 0 < part_size <= 150 * 1024**2:
            raise ValueError("Dropbox part size must be between 1 byte and 150 MiB")
        verify(path, reference)
        expected = content_hash(path)
        target = "/" + reference.key
        try:
            with path.open("rb") as stream:
                if reference.size_bytes <= part_size:
                    meta = self.client.files_upload(
                        stream.read(),
                        target,
                        mode=dropbox.files.WriteMode.add,
                        autorename=False,
                        strict_conflict=True,
                        content_hash=expected,
                        mute=True,
                    )
                else:
                    session = self.client.files_upload_session_start(
                        stream.read(part_size)
                    )
                    offset = stream.tell()
                    while reference.size_bytes - offset > part_size:
                        chunk = stream.read(part_size)
                        if not chunk:
                            raise IntegrityError(
                                "Source truncated during Dropbox upload"
                            )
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
                    meta = self.client.files_upload_session_finish(
                        stream.read(part_size),
                        dropbox.files.UploadSessionCursor(session.session_id, offset),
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
        if meta.size != reference.size_bytes or meta.content_hash != expected:
            raise IntegrityError("Dropbox backup content differs")
        verify(path, reference)
        return {
            "id": meta.id,
            "rev": meta.rev,
            "path": target,
            "content_hash": expected,
            "sha256": reference.sha256,
        }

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
        self.download(reference, receipt, None)

    def stat(self, receipt: dict[str, str]) -> None:
        meta = self.client.files_get_metadata("rev:" + receipt["rev"])
        if meta.id != receipt["id"] or meta.content_hash != receipt["content_hash"]:
            raise IntegrityError("Dropbox backup metadata differs")
