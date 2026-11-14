"""Immutable document identities; mutations go through library.catalog.Catalog."""

from collections.abc import Iterator
from typing import Self

from clirm import Field, Query

from taxonomy.library.references import FileRef
from taxonomy.library.service import enabled

from .base import BaseModel


class _LibraryQuery[T: BaseModel](Query[T]):
    """Legacy installations have no library table until explicit activation."""

    def __iter__(self) -> Iterator[T]:
        if enabled():
            yield from super().__iter__()

    def count(self) -> int:
        return super().count() if enabled() else 0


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

    @classmethod
    def select(cls) -> Query[Self]:
        return _LibraryQuery(cls)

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
