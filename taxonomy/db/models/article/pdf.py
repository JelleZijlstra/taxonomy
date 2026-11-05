"""Read-only access to an entire PDF or an inclusive, 1-based page range."""

import json
import subprocess
import tempfile
from dataclasses import dataclass
from itertools import pairwise
from pathlib import Path

import pymupdf


@dataclass(frozen=True)
class PDFSource:
    path: Path
    start_page: int = 1
    end_page: int | None = None
    auxiliary_ranges: tuple[tuple[int, int], ...] = ()

    def ranges(self) -> tuple[tuple[int, int | None], ...]:
        return ((self.start_page, self.end_page), *self.auxiliary_ranges)

    def validate(self) -> None:
        if self.auxiliary_ranges and self.end_page is None:
            raise ValueError("Auxiliary ranges require a bounded primary range")
        for start, end in self.ranges():
            if start < 1 or (end is not None and end < start):
                raise ValueError("PDF page range must be positive and ordered")
        ordered = sorted(self.ranges())
        if any(
            left[1] is None or left[1] >= right[0] for left, right in pairwise(ordered)
        ):
            raise ValueError("PDF page ranges must not overlap")
        with pymupdf.open(self.path) as doc:
            if not doc.is_pdf or doc.needs_pass:
                raise ValueError(f"Not a readable PDF: {self.path}")
            if any(
                start > len(doc) or (end is not None and end > len(doc))
                for start, end in self.ranges()
            ):
                raise ValueError(f"PDF page range exceeds {len(doc)} pages")

    def page_number(self, relative_page: int) -> int:
        if relative_page < 1:
            raise ValueError("PDF page number must be positive")
        offset = relative_page - 1
        for start, end in self.ranges():
            if end is None or offset <= end - start:
                return start + offset
            offset -= end - start + 1
        raise ValueError("PDF page number exceeds selected range")

    def select(self, start_page: int, end_page: int) -> PDFSource:
        """Select relative pages, preserving gaps in the underlying source."""
        if end_page < start_page:
            raise ValueError("PDF page range must be ordered")
        ranges: list[tuple[int, int]] = []
        for relative in range(start_page, end_page + 1):
            page = self.page_number(relative)
            if ranges and page == ranges[-1][1] + 1:
                ranges[-1] = (ranges[-1][0], page)
            else:
                ranges.append((page, page))
        return PDFSource(self.path, *ranges[0], tuple(ranges[1:]))

    def extract_text(self, output: Path, *, layout: bool = False) -> None:
        if not self.auxiliary_ranges:
            subprocess.check_call(self.command(output, layout=layout))
            return
        with tempfile.TemporaryDirectory() as tmp:
            chunks = []
            for i, (start, end) in enumerate(self.ranges()):
                target = Path(tmp) / f"{i}.txt"
                subprocess.check_call(
                    PDFSource(self.path, start, end).command(target, layout=layout)
                )
                chunks.append(target.read_bytes())
            output.write_bytes(b"".join(chunks))

    def command(self, output: Path | str, *, layout: bool = False) -> list[str]:
        if self.auxiliary_ranges:
            raise ValueError("Use extract_text for multiple PDF ranges")
        args = ["pdftotext", "-f", str(self.start_page)]
        if self.end_page is not None:
            args += ["-l", str(self.end_page)]
        if layout:
            args.append("-layout")
        return [*args, str(self.path), str(output)]

    def cache_key(self) -> str:
        stat = self.path.stat()
        return json.dumps(
            [
                str(self.path),
                stat.st_size,
                stat.st_mtime_ns,
                stat.st_ctime_ns,
                self.start_page,
                self.end_page,
                self.auxiliary_ranges,
            ]
        )

    def store_text(self, target: Path, *, force: bool = False) -> Path:
        key = self.cache_key()
        metadata = target.with_suffix(".source.json")
        if not force and target.exists() and metadata.exists():
            if metadata.read_text() == key:
                return target
        self.validate()
        target.parent.mkdir(parents=True, exist_ok=True)
        # A failed extraction must not leave a reusable partial cache.
        with tempfile.TemporaryDirectory(dir=target.parent) as tmp:
            temporary = Path(tmp) / "text.txt"
            self.extract_text(temporary)
            temporary.replace(target)
        metadata.write_text(key)
        return target


def split_pdf_text(text: str) -> list[str]:
    # pdftotext terminates every page, including the last, with a form feed.
    pages = text.split("\x0c")
    if pages and not pages[-1].strip():
        pages.pop()
    return pages
