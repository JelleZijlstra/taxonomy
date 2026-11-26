import hashlib
import json
import os
import re
from collections.abc import Callable
from contextvars import ContextVar
from dataclasses import asdict, dataclass, replace
from enum import Enum
from itertools import pairwise
from pathlib import Path
from typing import Any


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

    def files(self) -> tuple[FileRef, ...]:
        return (self.file,)

    def map_files(self, fn: Callable[[FileRef], FileRef]) -> PDFReference:
        return replace(self, file=fn(self.file))

    @classmethod
    def from_json(cls, value: str) -> PDFReference:
        return cls._from_dict(json.loads(value))

    @classmethod
    def _from_dict(cls, data: dict[str, Any]) -> PDFReference:
        return cls(
            FileRef(**data["file"]),
            data["start_page"],
            data["end_page"],
            tuple(tuple(pair) for pair in data["auxiliary_ranges"]),
        )


@dataclass(frozen=True)
class PDFSegment:
    reference: PDFReference
    locator: str = ""

    def __post_init__(self) -> None:
        if self.reference.end_page is None or self.reference.auxiliary_ranges:
            raise ValueError("Each PDF segment must be one bounded range")

    @property
    def page_count(self) -> int:
        assert self.reference.end_page is not None
        return self.reference.end_page - self.reference.start_page + 1


@dataclass(frozen=True)
class MultiPDFReference:
    """An ordered reading sequence with immutable file and page provenance."""

    segments: tuple[PDFSegment, ...]

    def __post_init__(self) -> None:
        if not self.segments:
            raise ValueError("A PDF backing requires at least one segment")
        by_file: dict[str, list[tuple[int, int]]] = {}
        for segment in self.segments:
            ref = segment.reference
            assert ref.end_page is not None
            by_file.setdefault(ref.file.sha256, []).append(
                (ref.start_page, ref.end_page)
            )
        if any(
            left[1] >= right[0]
            for ranges in by_file.values()
            for left, right in pairwise(sorted(ranges))
        ):
            raise ValueError("Overlapping ranges from the same PDF")

    @property
    def page_count(self) -> int:
        return sum(segment.page_count for segment in self.segments)

    def files(self) -> tuple[FileRef, ...]:
        return tuple(dict.fromkeys(segment.reference.file for segment in self.segments))

    def map_files(self, fn: Callable[[FileRef], FileRef]) -> MultiPDFReference:
        files = {file: fn(file) for file in self.files()}
        return MultiPDFReference(
            tuple(
                replace(
                    segment, reference=segment.reference.map_files(files.__getitem__)
                )
                for segment in self.segments
            )
        )

    def cache_key(self) -> str:
        selection = json.dumps(
            [
                (segment.reference.cache_key(), segment.locator)
                for segment in self.segments
            ]
        )
        return f"library-multi-pdf-v1:{hashlib.sha256(selection.encode()).hexdigest()}"

    def to_json(self) -> str:
        return json.dumps(asdict(self), sort_keys=True)

    def page_location(self, page: int) -> tuple[PDFSegment, int]:
        if page < 1:
            raise ValueError("PDF page number must be positive")
        for segment in self.segments:
            if page <= segment.page_count:
                return segment, segment.reference.start_page + page - 1
            page -= segment.page_count
        raise ValueError("PDF page number exceeds selected range")

    def select(self, start: int, end: int) -> MultiPDFReference:
        if not 1 <= start <= end <= self.page_count:
            raise ValueError("Invalid selection within combined PDF")
        segments = []
        for segment in self.segments:
            if start <= segment.page_count:
                ref = segment.reference
                segments.append(
                    replace(
                        segment,
                        reference=replace(
                            ref,
                            start_page=ref.start_page + max(1, start) - 1,
                            end_page=ref.start_page + min(end, segment.page_count) - 1,
                        ),
                    )
                )
            start -= segment.page_count
            end -= segment.page_count
            if end <= 0:
                break
        return MultiPDFReference(tuple(segments))


type PDFBacking = PDFReference | MultiPDFReference


def decode_pdf_backing(value: str) -> PDFBacking:
    data = json.loads(value)
    if "segments" not in data:
        return PDFReference._from_dict(data)
    return MultiPDFReference(
        tuple(
            PDFSegment(
                PDFReference._from_dict(segment["reference"]), segment["locator"]
            )
            for segment in data["segments"]
        )
    )
