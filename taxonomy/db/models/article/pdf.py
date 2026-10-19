"""Read-only access to an entire PDF or an inclusive, 1-based page range."""

import json
import subprocess
import tempfile
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path

import pymupdf


@dataclass(frozen=True)
class PDFSource:
    path: Path
    start_page: int = 1
    end_page: int | None = None

    def validate(self) -> None:
        if self.start_page < 1 or (
            self.end_page is not None and self.end_page < self.start_page
        ):
            raise ValueError("PDF page range must be positive and ordered")
        with pymupdf.open(self.path) as doc:
            if not doc.is_pdf or doc.needs_pass:
                raise ValueError(f"Not a readable PDF: {self.path}")
            if self.start_page > len(doc) or (
                self.end_page is not None and self.end_page > len(doc)
            ):
                raise ValueError(f"PDF page range exceeds {len(doc)} pages")

    def page_number(self, relative_page: int) -> int:
        if relative_page < 1:
            raise ValueError("PDF page number must be positive")
        page = self.start_page + relative_page - 1
        if self.end_page is not None and page > self.end_page:
            raise ValueError("PDF page number exceeds selected range")
        return page

    def command(self, output: Path | str, *, layout: bool = False) -> list[str]:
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
            subprocess.check_call(self.command(temporary))
            temporary.replace(target)
        metadata.write_text(key)
        return target


def split_pdf_text(text: str) -> list[str]:
    # pdftotext terminates every page, including the last, with a form feed.
    pages = text.split("\x0c")
    if pages and not pages[-1].strip():
        pages.pop()
    return pages


@lru_cache(maxsize=32)
def _page_fingerprints(
    path: Path, size: int, mtime_ns: int, ctime_ns: int
) -> tuple[tuple[int, int, bytes, bool], ...]:
    """Match rendered pages, independent of PDF object numbering/compression."""
    with pymupdf.open(path) as doc:
        if not doc.is_pdf or doc.needs_pass:
            raise ValueError(f"Not a readable PDF: {path}")
        fingerprints = []
        for page in doc:
            pix = page.get_pixmap(colorspace=pymupdf.csRGB, alpha=False)
            fingerprints.append((pix.width, pix.height, pix.digest, pix.is_unicolor))
        return tuple(fingerprints)


def page_fingerprints(path: Path) -> tuple[tuple[int, int, bytes, bool], ...]:
    stat = path.stat()
    return _page_fingerprints(path, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns)


def matching_ranges(article: Path, item: Path) -> list[tuple[int, int]]:
    """Return exact contiguous visual matches; never infer from blank pages alone."""
    needle = page_fingerprints(article)
    if not needle or all(page[3] for page in needle):
        return []
    haystack = page_fingerprints(item)
    return [
        (start + 1, start + len(needle))
        for start in range(len(haystack) - len(needle) + 1)
        if haystack[start : start + len(needle)] == needle
    ]
