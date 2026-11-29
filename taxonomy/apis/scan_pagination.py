"""Look up printed pages in the pagination metadata for a known scan."""

import json
import re
import urllib.parse
import xml.etree.ElementTree as ET
from collections import defaultdict
from collections.abc import Iterable, Sequence

import httpx

from taxonomy import urlparse
from taxonomy.apis import google_books
from taxonomy.apis.util import RateLimiter
from taxonomy.db.url_cache import CacheDomain, cached

_gallica_rate_limiter = RateLimiter(min_interval=1)
_archive_rate_limiter = RateLimiter(min_interval=1)


def _by_label(pages: Iterable[tuple[str, str]]) -> str:
    by_label: dict[str, list[str]] = defaultdict(list)
    for label, locator in pages:
        by_label[label.strip().casefold()].append(locator)
    return json.dumps(
        {
            label: locators[0]
            for label, locators in by_label.items()
            if len(locators) == 1
        }
    )


@cached(CacheDomain.gallica_pagination)
def _gallica_pagination(volume: str) -> str:
    response = _gallica_rate_limiter.get(
        "https://gallica.bnf.fr/services/Pagination", params={"ark": volume}, timeout=15
    )
    if response.status_code == 404:
        return "{}"
    response.raise_for_status()
    root = ET.fromstring(response.content)
    if root.tag != "livre" or root.find("pages") is None:
        raise ValueError("Invalid Gallica pagination response")
    return _by_label(
        (label, f"f{order}")
        for page in root.findall("./pages/page")
        if page.findtext("pagination_type") in {"A", "R"}
        and (label := page.findtext("numero"))
        and (order := page.findtext("ordre"))
        and re.fullmatch(r"[1-9][0-9]*", order)
    )


@cached(CacheDomain.internet_archive_pagination)
def _archive_pagination(item: str) -> str:
    response = _archive_rate_limiter.get(
        f"https://archive.org/download/{item}/{item}_scandata.xml",
        follow_redirects=True,
        timeout=15,
    )
    if response.status_code == 404:
        return "{}"
    response.raise_for_status()
    root = ET.fromstring(response.content)
    if root.tag != "book" or root.find("pageData") is None:
        raise ValueError("Invalid Internet Archive scandata response")
    return _by_label(
        (label, label.strip().casefold())
        for page in root.findall("./pageData/page")
        if page.findtext("addToAccessFormats", "").lower() == "true"
        and (label := page.findtext("pageNumber"))
    )


def infer_scan_pages(
    urls: Iterable[str],
    pages: Sequence[str],
    *,
    verbose: bool,
    google_anchors: Iterable[tuple[str, str]] = (),
    article_start: tuple[str, str] | None = None,
) -> Iterable[tuple[str, str]]:
    pages = tuple(
        page for page in pages if re.fullmatch(r"[0-9]+|[ivxlcdmIVXLCDM]+", page)
    )
    if not pages:
        return
    scans: set[tuple[str, str]] = set()
    google_volumes: set[str] = set()
    for url in urls:
        parsed = urlparse.parse_url(url)
        if isinstance(parsed, (urlparse.GoogleBooksVolume, urlparse.GoogleBooksPage)):
            if re.fullmatch(r"[a-zA-Z0-9_-]+", parsed.volume_id):
                google_volumes.add(parsed.volume_id)
            continue
        if isinstance(parsed, urlparse.GallicaUrl) and not any(parsed.lint()):
            scans.add(("gallica", parsed.volume_id))
        split = urllib.parse.urlsplit(url)
        if split.hostname in {"archive.org", "www.archive.org"} and (
            match := re.fullmatch(
                r"/(?:details|stream)/([a-zA-Z0-9_.-]+)(?:/page/[^/]+)?(?:/mode/[12]up)?/?",
                split.path,
            )
        ):
            scans.add(("archive", match[1]))
    candidates: dict[str, set[str]] = defaultdict(set)
    for provider, scan in sorted(scans):
        try:
            if provider == "gallica":
                by_label = json.loads(_gallica_pagination(scan))
                base = str(urlparse.GallicaVolume(scan))
            else:
                by_label = json.loads(_archive_pagination(scan))
                base = f"https://archive.org/details/{scan}/page"
        except (httpx.HTTPError, ET.ParseError, ValueError) as exc:
            if verbose:
                print(f"Could not look up pagination for {provider} {scan}: {exc}")
            continue
        for page in pages:
            if locator := by_label.get(page.casefold()):
                candidates[page].add(f"{base}/{locator}")
    remaining = tuple(page for page in pages if page not in candidates)
    if google_volumes and remaining:
        for page, url in _infer_google_books_pages(
            google_volumes, remaining, google_anchors, article_start, verbose=verbose
        ):
            candidates[page].add(url)
    for page, links in candidates.items():
        if len(links) == 1:
            yield page, next(iter(links))


def _infer_google_books_pages(
    volume_ids: set[str],
    pages: Sequence[str],
    anchors: Iterable[tuple[str, str]],
    article_start: tuple[str, str] | None,
    *,
    verbose: bool,
) -> Iterable[tuple[str, str]]:
    anchors_by_volume = defaultdict[str, list[tuple[str, str]]](list)
    for label, url in anchors:
        if isinstance(parsed := urlparse.parse_url(url), urlparse.GoogleBooksPage):
            anchors_by_volume[parsed.volume_id].append((label, parsed.page))
    start = None
    if article_start is not None:
        label, url = article_start
        if isinstance(parsed := urlparse.parse_url(url), urlparse.GoogleBooksPage):
            start = (parsed.volume_id, label, parsed.page)
    for volume_id in sorted(volume_ids):
        start_anchor = (
            (start[1], start[2])
            if start is not None and start[0] == volume_id
            else None
        )
        try:
            for label, page_id in google_books.infer_page_ids(
                volume_id,
                pages,
                anchors=anchors_by_volume[volume_id],
                start_anchor=start_anchor,
            ):
                yield label, str(urlparse.GoogleBooksPage(volume_id, page_id))
        except (httpx.HTTPError, KeyError, TypeError, ValueError) as exc:
            if verbose:
                print(
                    f"Could not look up Google Books pagination for {volume_id}: {exc}"
                )
