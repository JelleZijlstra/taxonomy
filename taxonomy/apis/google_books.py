"""Read the page map sent to the public Google Books viewer."""

import json
import re
from collections import defaultdict
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from functools import lru_cache

from bs4 import BeautifulSoup

from taxonomy import urlparse
from taxonomy.apis.util import RateLimiter
from taxonomy.db.url_cache import CacheDomain, cached

_rate_limiter = RateLimiter(min_interval=1)
_PAGE_ID = re.compile(r"((?:[A-Z]+[0-9]+-)*P[AR])([0-9]+)")
_SECTION_PAGE_ID = re.compile(r"((?:[A-Z]+[0-9]+-)*)P[A-Z][0-9]+(?:-[A-Z]+[0-9]+)*")
_VIEWER_PAYLOAD = re.compile(r"\b_OC_Run\(\s*(?=\{)")


@dataclass(frozen=True)
class _Page:
    pid: str
    order: int
    label: str
    available: bool


@dataclass(frozen=True)
class Section:
    volume_id: str
    start: str
    end: str | None = None

    @classmethod
    def from_urls(cls, start_url: str, end_url: str | None) -> Section:
        start = urlparse.parse_url(start_url)
        if not isinstance(start, urlparse.GoogleBooksPage):
            raise ValueError("Google Books section needs a page link")  # noqa: TRY004
        if end_url is None:
            if _section_key(start.page) is None:
                raise ValueError(
                    "Google Books link does not identify a numbered section"
                )
            return cls(start.volume_id, start.page)
        end = urlparse.parse_url(end_url)
        if (
            not isinstance(end, urlparse.GoogleBooksPage)
            or end.volume_id != start.volume_id
        ):
            raise ValueError("Google Books range needs two page links in the same scan")
        return cls(start.volume_id, start.page, end.page)


@cached(CacheDomain.google_books_pagination)
def _fetch_page_map(volume_id: str) -> str:
    # The volume landing page omits pagination. Open the standard reader view
    # once per scan and extract only its navigation metadata.
    response = _rate_limiter.get(
        "https://books.google.com/books",
        params={"id": volume_id, "printsec": "frontcover", "hl": "en"},
        follow_redirects=True,
    )
    if response.status_code == 404:
        return "[]"
    response.raise_for_status()
    soup = BeautifulSoup(response.content, "html.parser")
    decoder = json.JSONDecoder()
    landing_page = False
    for script in soup.find_all("script"):
        content = script.string or ""
        for match in _VIEWER_PAYLOAD.finditer(content):
            payload, _ = decoder.raw_decode(content, match.end())
            if "page" not in payload:
                landing_page |= "is_cobrand" in payload and "sign_in_url" in payload
                continue
            prefix = urlparse.parse_url(payload["prefix"])
            if (
                not isinstance(prefix, urlparse.GoogleBooksVolume)
                or prefix.volume_id != volume_id
            ):
                raise ValueError("Google Books returned a different volume")
            pages = []
            for row in payload["page"]:
                pid, order = row["pid"], row["order"]
                label, flags = row.get("title", ""), row.get("flags", 0)
                if not (
                    isinstance(pid, str)
                    and re.fullmatch(r"[A-Z0-9-]+", pid)
                    and type(order) is int
                    and isinstance(label, str)
                    and type(flags) is int
                ):
                    raise ValueError("Invalid Google Books page entry")
                pages.append((pid, order, label.strip().casefold(), bool(flags & 2)))
            if len(pages) != len({page[0] for page in pages}) or len(pages) != len(
                {page[1] for page in pages}
            ):
                raise ValueError("Duplicate locations in Google Books page map")
            return json.dumps(pages)
    if landing_page and (tag := soup.select_one('meta[property="og:url"]')) is not None:
        canonical = tag.get("content")
        if isinstance(canonical, str):
            prefix = urlparse.parse_url(canonical)
            if (
                isinstance(prefix, urlparse.GoogleBooksVolume)
                and prefix.volume_id == volume_id
            ):
                return "[]"
    raise ValueError("Google Books did not return reader pagination")


@lru_cache(maxsize=64)
def _get_page_map(volume_id: str) -> tuple[_Page, ...]:
    return tuple(_Page(*row) for row in json.loads(_fetch_page_map(volume_id)))


def _number(label: str) -> int | None:
    if label.isascii() and label.isdecimal():
        return int(label)
    return None


def _section_key(pid: str) -> str | None:
    match = _SECTION_PAGE_ID.fullmatch(pid)
    return match[1] if match is not None else None


def _section_pages(page_map: tuple[_Page, ...], section: Section) -> Iterable[_Page]:
    by_id = {page.pid: page for page in page_map}
    start = by_id.get(section.start)
    if start is None:
        raise ValueError(f"Google Books page map has no section start {section.start}")
    if section.end is None:
        key = _section_key(start.pid)
        if key is None:
            raise ValueError(f"Google Books page {start.pid} has no section")
        return (page for page in page_map if _section_key(page.pid) == key)
    end = by_id.get(section.end)
    if end is None or end.order < start.order:
        raise ValueError(f"Missing or reversed Google Books section end {section.end}")
    return (page for page in page_map if start.order <= page.order <= end.order)


def _opening_range(
    page_map: tuple[_Page, ...], opening_id: str, start: str, end: str
) -> tuple[_Page, ...] | None:
    """Use an opening link when the surrounding run agrees with both bounds."""
    key = _section_key(opening_id)
    if key is None or _number(start) is None or _number(end) is None:
        return None
    opening = next((page for page in page_map if page.pid == opening_id), None)
    if opening is None:
        return None
    section = tuple(page for page in page_map if _section_key(page.pid) == key)
    numbered = [
        page
        for page in section
        if _PAGE_ID.fullmatch(page.pid) and _number(page.label) is not None
    ]
    if not numbered:
        return None
    first = min(numbered, key=lambda page: page.order)
    last = max(numbered, key=lambda page: page.order)
    if opening.order > first.order or first.label != start or last.label != end:
        return None
    return tuple(page for page in section if first.order <= page.order <= last.order)


def _interpolate(
    target: int, anchors: dict[int, set[_Page]], by_order: dict[int, _Page]
) -> _Page | None:
    lower = max((number for number in anchors if number < target), default=None)
    upper = min((number for number in anchors if number > target), default=None)
    if (
        lower is None
        or upper is None
        or len(anchors[lower]) != 1
        or len(anchors[upper]) != 1
    ):
        return None
    (start,), (end,) = anchors[lower], anchors[upper]
    first_id, last_id = _PAGE_ID.fullmatch(start.pid), _PAGE_ID.fullmatch(end.pid)
    first_label, last_label = _number(start.label), _number(end.label)
    distance = upper - lower
    if (
        first_id is None
        or last_id is None
        or first_id[1] != last_id[1]
        or int(last_id[2]) - int(first_id[2]) != distance
        or end.order - start.order != distance
        or first_label is None
        or last_label is None
        or last_label - first_label != distance
    ):
        return None
    for step in range(1, distance):
        page = by_order.get(start.order + step)
        if (
            page is None
            or page.pid != f"{first_id[1]}{int(first_id[2]) + step}"
            or (page.label and _number(page.label) != first_label + step)
        ):
            return None
    return by_order[start.order + target - lower]


def infer_page_ids(
    volume_id: str,
    pages: Sequence[str],
    *,
    anchors: Iterable[tuple[str, str]] = (),
    start_anchor: tuple[str, str] | None = None,
    opening_range: tuple[str, str, str] | None = None,
    sections: Sequence[Section] = (),
) -> Iterable[tuple[str, str]]:
    """Match the viewer's labels, using known pages to resolve numbering resets."""
    page_map = _get_page_map(volume_id)
    if not page_map:
        return
    volume_pages = page_map
    sections = tuple(section for section in sections if section.volume_id == volume_id)
    scoped = bool(sections)
    if sections:
        page_map = tuple(
            dict.fromkeys(
                page
                for section in sections
                for page in _section_pages(page_map, section)
            )
        )
    elif opening_range is not None:
        if (scope := _opening_range(page_map, *opening_range)) is not None:
            page_map = scope
            scoped = True
    by_id = {page.pid: page for page in page_map}
    excluded_ids = (
        {page.pid for page in volume_pages if page.pid not in by_id}
        if scoped
        else set()
    )
    by_order = {page.order: page for page in page_map}
    by_label: dict[str, list[_Page]] = defaultdict(list)
    for entry in page_map:
        if entry.label:
            by_label[entry.label].append(entry)
    known: dict[str, set[_Page]] = defaultdict(set)
    conflicting_labels: set[str] = set()
    for label, page_id in anchors:
        if page_id in by_id:
            known[label.casefold()].add(by_id[page_id])
        elif page_id in excluded_ids:
            conflicting_labels.add(label.casefold())
    if start_anchor is not None:
        label, page_id = start_anchor
        label = label.casefold()
        maybe_entry = by_id.get(page_id)
        if (
            maybe_entry is not None
            and maybe_entry.label == label
            and label not in known
        ):
            known[label].add(maybe_entry)
    arabic_anchors = {
        number: entries
        for label, entries in known.items()
        if (number := _number(label)) is not None
    }

    for page in pages:
        label = page.casefold()
        if label in conflicting_labels:
            continue
        number = _number(label)
        candidates: Iterable[_Page] = by_label.get(label, ())
        if label in known:
            candidates = known[label]
        elif number is not None and arabic_anchors:
            if (inferred := _interpolate(number, arabic_anchors, by_order)) is not None:
                candidates = (inferred,)
            else:
                candidates = _narrow_by_anchors(
                    candidates, known, restrict_section=not scoped
                )
        matches = list(candidates)
        if len(matches) == 1 and matches[0].available:
            yield page, matches[0].pid


def _narrow_by_anchors(
    candidates: Iterable[_Page], known: dict[str, set[_Page]], *, restrict_section: bool
) -> Iterable[_Page]:
    # An anchor whose printed label differs from Google's label establishes
    # that literal matches may point into the wrong section.
    sections: set[str] = set()
    for label, entries in known.items():
        if not label.isascii() or not label.isdecimal():
            continue
        for entry in entries:
            if entry.label != label:
                return ()
            if match := _PAGE_ID.fullmatch(entry.pid):
                sections.add(match[1])
    if restrict_section and len(sections) == 1:
        (section,) = sections
        return (
            entry
            for entry in candidates
            if (match := _PAGE_ID.fullmatch(entry.pid)) and match[1] == section
        )
    return candidates
