"""Immutable document identities; mutations go through library.catalog.Catalog."""

from clirm import Field

from taxonomy.library.references import FileRef

from .base import BaseModel


class LibraryFile(BaseModel):
    call_sign = "LF"
    label_field = "sha256"
    clirm_table_name = "library_file"

    sha256 = Field[str]()
    size_bytes = Field[int]()
    media_type = Field[str]()
    created_at = Field[str]()
    archive_version_id = Field[str | None](default=None)
    archive_verified_at = Field[str | None](default=None)

    def reference(self) -> FileRef:
        return FileRef(
            self.sha256,
            self.size_bytes,
            self.media_type,
            self.archive_version_id,
            self.id,
        )

    def edit(self) -> None:
        raise ValueError(
            "LibraryFile bytes are immutable; stage a replacement document"
        )
