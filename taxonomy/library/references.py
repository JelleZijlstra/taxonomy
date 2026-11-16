import hashlib
import json
import os
import re
from contextvars import ContextVar
from dataclasses import asdict, dataclass
from enum import Enum
from itertools import pairwise
from pathlib import Path


class LibraryError(Exception):
    pass


class NotAvailableOffline(LibraryError):
    def __init__(self, sha256: str) -> None:
        super().__init__(
            f"Document {sha256} is not available locally; open it online or prefetch it explicitly"
        )


class IntegrityError(LibraryError):
    pass


class CapacityError(LibraryError):
    pass


class ConflictError(LibraryError):
    pass


class DownloadPolicy(Enum):
    LOCAL_ONLY = "local"
    ALLOW = "allow"


# Lint scopes this permission to one invocation; ordinary reads stay local-only.
document_download_policy: ContextVar[DownloadPolicy] = ContextVar(
    "document_download_policy", default=DownloadPolicy.LOCAL_ONLY
)


def digest(path: Path) -> tuple[str, int]:
    if getattr(path.stat(), "st_flags", 0) & 0x40000000:
        raise NotAvailableOffline(str(path))
    with path.open("rb") as stream:
        before = os.fstat(stream.fileno())
        checksum = hashlib.sha256()
        size = 0
        while chunk := stream.read(1024 * 1024):
            checksum.update(chunk)
            size += len(chunk)
        after = os.fstat(stream.fileno())
        if (before.st_size, before.st_mtime_ns, before.st_ctime_ns) != (
            after.st_size,
            after.st_mtime_ns,
            after.st_ctime_ns,
        ) or size != after.st_size:
            raise IntegrityError(f"Source changed while hashing: {path}")
        return checksum.hexdigest(), size


def is_local_file(path: Path) -> bool:
    return path.is_file() and not (getattr(path.stat(), "st_flags", 0) & 0x40000000)


def verify(path: Path, reference: FileRef) -> None:
    if digest(path) != (reference.sha256, reference.size_bytes):
        raise IntegrityError(f"Content differs from {reference.sha256}: {path}")


@dataclass(frozen=True)
class FileRef:
    sha256: str
    size_bytes: int
    media_type: str = "application/pdf"
    version_id: str | None = None
    file_id: int | None = None
    namespace: str = "objects"

    def __post_init__(self) -> None:
        if self.namespace not in ("objects", "catalog"):
            raise ValueError("Unsupported archive namespace")
        if not re.fullmatch(r"[0-9a-f]{64}", self.sha256):
            raise ValueError("Expected a lowercase SHA-256 digest")
        if type(self.size_bytes) is not int or self.size_bytes < 0:
            raise ValueError("Invalid document size")

    def identity(self) -> dict[str, str | int]:
        """Immutable content identity, independent of database IDs and receipts."""
        return {
            "sha256": self.sha256,
            "size_bytes": self.size_bytes,
            "media_type": self.media_type,
        }

    @property
    def key(self) -> str:
        return f"{self.namespace}/{self.sha256[:2]}/{self.sha256}"

    @property
    def extension(self) -> str:
        return {
            "application/pdf": ".pdf",
            "text/plain": ".txt",
            "text/csv": ".csv",
            "text/html": ".html",
            "image/jpeg": ".jpg",
            "image/png": ".png",
            "application/vnd.openxmlformats-officedocument.wordprocessingml.document": (
                ".docx"
            ),
            "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet": (
                ".xlsx"
            ),
            "application/msword": ".doc",
            "application/vnd.ms-excel": ".xls",
        }.get(self.media_type, ".bin")


@dataclass(frozen=True)
class PDFReference:
    file: FileRef
    start_page: int = 1
    end_page: int | None = None
    auxiliary_ranges: tuple[tuple[int, int], ...] = ()

    def __post_init__(self) -> None:
        if self.file.media_type != "application/pdf":
            raise ValueError("Document is not a PDF")
        ranges = ((self.start_page, self.end_page), *self.auxiliary_ranges)
        if self.auxiliary_ranges and self.end_page is None:
            raise ValueError("Auxiliary ranges require a bounded primary range")
        for start, end in ranges:
            if (
                type(start) is not int
                or start < 1
                or (end is not None and (type(end) is not int or end < start))
            ):
                raise ValueError("Invalid PDF page range")
        ordered = sorted(ranges)
        for left, right in pairwise(ordered):
            if left[1] is None or left[1] >= right[0]:
                raise ValueError("Overlapping PDF ranges")

    def cache_key(self) -> str:
        return json.dumps(
            [
                "library-pdf-v1",
                self.file.sha256,
                self.start_page,
                self.end_page,
                self.auxiliary_ranges,
            ]
        )

    def select(self, start: int, end: int) -> PDFReference:
        from taxonomy.db.models.article.pdf import PDFSource

        source = PDFSource(
            Path(), self.start_page, self.end_page, self.auxiliary_ranges
        )
        selected = source.select(start, end)
        return PDFReference(
            self.file, selected.start_page, selected.end_page, selected.auxiliary_ranges
        )

    def to_json(self) -> str:
        return json.dumps(asdict(self), sort_keys=True)

    @classmethod
    def from_json(cls, value: str) -> PDFReference:
        data = json.loads(value)
        return cls(
            FileRef(**data["file"]),
            data["start_page"],
            data["end_page"],
            tuple(tuple(pair) for pair in data["auxiliary_ranges"]),
        )
