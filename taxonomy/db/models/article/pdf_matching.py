"""Infer published page ranges from labels and existing PDF text, never images.

The caller must first establish a shared source ID (BHL item or Google Books
volume). PDF page numbers are local to each file; neither source-service scan
indices nor the length of an extracted Article determine the target range.
"""

import hashlib
import json
import re
import tempfile
import unicodedata
from collections.abc import Callable
from dataclasses import dataclass
from functools import cached_property, lru_cache
from pathlib import Path

import pymupdf

from .pdf import PDFSource

_CACHE_VERSION = 1
# A running header or page number alone is not evidence of page identity.
_MIN_TEXT_LENGTH = 200
_MIN_SHINGLES = 100
_MIN_SIMILARITY = 0.72


def _normalize(text: str) -> str:
    text = unicodedata.normalize("NFKC", text).casefold()
    text = re.sub(r"(?<=\w)[-\u2010\u00ad]\s*\n\s*(?=\w)", "", text)
    return " ".join(re.findall(r"[^\W_]+", text))


@dataclass
class _Page:
    label: str
    text: str

    @cached_property
    def normalized(self) -> str:
        return _normalize(self.text)

    @cached_property
    def words(self) -> frozenset[str]:
        return frozenset(word for word in self.normalized.split() if len(word) >= 4)

    @cached_property
    def shingles(self) -> frozenset[str]:
        # Removing spacing and punctuation tolerates different text extraction
        # layouts. Character shingles also tolerate modest OCR differences.
        text = self.normalized.replace(" ", "")
        return frozenset(text[i : i + 5] for i in range(len(text) - 4))

    def has_text(self) -> bool:
        return (
            len(self.normalized) >= _MIN_TEXT_LENGTH
            and len(self.shingles) >= _MIN_SHINGLES
        )

    def is_download_wrapper(self) -> bool:
        # Require generator-specific metadata, not merely a source URL that a
        # genuine article page could cite. These formats occur in library PDFs.
        text = " ".join(self.text.casefold().split())
        if (
            "biostor.org/reference/" in text
            and "page images from the biodiversity heritage library" in text
            and "creativecommons.org/licenses/" in text
        ):
            return True
        if (
            "biodiversitylibrary.org/pdf2/" in text
            and "page(s):" in text
            and "generated" in text
            and ("contributed by:" in text or "sponsored by:" in text)
        ):
            return True
        return "biodiversitylibrary.org/partpdf/" in text and any(
            marker in text
            for marker in ("copyright", "holding institution", "view this item online")
        )


def _strip_download_wrappers(pages: list[_Page]) -> list[_Page]:
    start, end = 0, len(pages)
    while start < end and (
        pages[start].is_download_wrapper()
        or (
            start > 0
            and pages[start].normalized == "this page intentionally left blank"
        )
    ):
        start += 1
    while end > start and (
        pages[end - 1].is_download_wrapper()
        or (
            end < len(pages)
            and pages[end - 1].normalized == "this page intentionally left blank"
        )
    ):
        end -= 1
    # Do not discard arbitrary textless scans: they may be genuine title pages
    # or plates. The special blank-page notice is skipped only next to a wrapper.
    return pages[start:end]


@dataclass
class PDFTextIndex:
    pages: tuple[_Page, ...]


@lru_cache(maxsize=4)
def _read_index(cache: Path, source_key: str) -> PDFTextIndex:
    data = json.loads(cache.read_text())
    if (
        not isinstance(data, dict)
        or data.get("version") != _CACHE_VERSION
        or data.get("source") != source_key
        or not isinstance(data.get("pages"), list)
    ):
        raise ValueError("Stale or invalid PDF text index")
    pages = data["pages"]
    if not all(
        isinstance(page, list)
        and len(page) == 2
        and all(isinstance(value, str) for value in page)
        for page in pages
    ):
        raise ValueError("Invalid PDF text index pages")
    return PDFTextIndex(tuple(_Page(label, text) for label, text in pages))


def get_pdf_text_index(
    path: Path | PDFSource,
    cache_dir: Path,
    *,
    progress: Callable[[str], None] | None = None,
    source_key: str | None = None,
) -> PDFTextIndex:
    """Cache text and labels on disk, with a small in-process working set.

    Cold extraction reads the existing text layer; it does not perform OCR.
    Cache identity includes path, size, mtime and ctime. Interrupted extraction
    cannot leave a partial cache, and file changes invalidate old evidence.
    """
    source = (
        path
        if isinstance(path, PDFSource)
        else PDFSource(path.resolve(), immutable_key=source_key)
    )
    key = source.cache_key()
    identity = (
        source.immutable_key if source.immutable_key is not None else str(source.path)
    )
    cache = cache_dir / f"{hashlib.sha256(identity.encode()).hexdigest()}.json"
    try:
        return _read_index(cache, key)
    except OSError, ValueError:
        pass
    with source.local(use=False) as local, pymupdf.open(local.path) as doc:
        local.validate()
        if not doc.is_pdf or doc.needs_pass:
            raise ValueError(f"Not a readable PDF: {path}")
        if progress is not None:
            progress(
                f"indexing embedded text: {source.path.name} ({len(doc)} PDF pages)"
            )
        # Some files have a partial label tree. PyMuPDF's get_label() raises
        # IndexError for pages before its first entry; those pages have no label.
        first_label = min(
            (rule["startpage"] for rule in doc.get_page_labels()), default=0
        )
        pages = [
            [page.get_label() if page.number >= first_label else "", page.get_text()]
            for page in doc
        ]
    if source.cache_key() != key:
        raise ValueError(f"PDF changed during text extraction: {path}")
    cache_dir.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=cache_dir) as tmp:
        temporary = Path(tmp) / "index.json"
        temporary.write_text(
            json.dumps({"version": _CACHE_VERSION, "source": key, "pages": pages})
        )
        temporary.replace(cache)
    return _read_index(cache, key)


def _text_matches(page: _Page, index: PDFTextIndex) -> set[int]:
    if not page.has_text():
        return set()
    matches = set()
    for i, other in enumerate(index.pages):
        # Cheap prefilter avoids constructing character sets for an entire
        # volume. Genuine fuzzy matches still need some whole words in common.
        if len(page.words & other.words) < max(3, 0.3 * len(page.words)):
            continue
        if not other.has_text():
            continue
        similarity = len(page.shingles & other.shingles) / max(
            len(page.shingles), len(other.shingles)
        )
        if similarity >= _MIN_SIMILARITY:
            matches.add(i)
    return matches


def _boundary_matches(
    page: _Page, label: str | None, index: PDFTextIndex, boundary: str
) -> tuple[set[int], str]:
    labels = {
        i
        for i, other in enumerate(index.pages)
        if label and other.label.strip().casefold() == label.strip().casefold()
    }
    if page.has_text():
        texts = _text_matches(page, index)
        if labels:
            if not labels & texts:
                return set(), f"{boundary}: PDF label {label!r} conflicts with text"
            return labels & texts, f"{boundary}: PDF label {label!r} and text"
        return texts, f"{boundary}: text" if texts else f"{boundary}: no text match"
    if labels:
        return labels, f"{boundary}: PDF label {label!r} (no usable boundary text)"
    return set(), f"{boundary}: no usable text or matching PDF label"


@dataclass(frozen=True)
class RangeMatch:
    start_page: int
    end_page: int
    evidence: str


@dataclass(frozen=True)
class RangeMatches:
    matches: tuple[RangeMatch, ...]
    diagnostic: str


def matching_ranges(
    article: Path | PDFSource,
    item: Path | PDFSource,
    *,
    cache_dir: Path,
    start_label: str | None = None,
    end_label: str | None = None,
    progress: Callable[[str], None] | None = None,
) -> RangeMatches:
    """Locate both boundaries independently, then corroborate interior text.

    Labels can establish boundaries with no OCR, but cannot overrule conflicting
    substantive text. Repeated labels/content remain ambiguous. Up to three
    interior text pages must occur in order inside each proposed range; target
    gaps are allowed (e.g. plates absent from the standalone PDF).
    """
    source = list(get_pdf_text_index(article, cache_dir, progress=progress).pages)
    target = get_pdf_text_index(item, cache_dir, progress=progress)
    source = _strip_download_wrappers(source)
    if not source or not target.pages:
        return RangeMatches((), "empty PDF or only download wrapper pages")
    starts, start_evidence = _boundary_matches(source[0], start_label, target, "start")
    ends, end_evidence = _boundary_matches(source[-1], end_label, target, "end")
    diagnostic = f"{start_evidence}; {end_evidence}"
    if not starts or not ends:
        return RangeMatches((), diagnostic)
    interior = [page for page in source[1:-1] if page.has_text()]
    if len(interior) > 3:
        interior = [interior[0], interior[len(interior) // 2], interior[-1]]
    anchors = [_text_matches(page, target) for page in interior]
    matches = []
    for start in sorted(starts):
        for end in sorted(ends):
            if (len(source) == 1 and start != end) or (
                len(source) > 1 and start >= end
            ):
                continue
            previous = start
            for positions in anchors:
                next_page = min(
                    (p for p in positions if previous < p < end), default=None
                )
                if next_page is None:
                    break
                previous = next_page
            else:
                matches.append(
                    RangeMatch(
                        start + 1,
                        end + 1,
                        f"{diagnostic}; {len(anchors)} interior text anchors",
                    )
                )
    if not matches:
        diagnostic += "; no range with ordered boundaries and interior text anchors"
    return RangeMatches(tuple(matches), diagnostic)
