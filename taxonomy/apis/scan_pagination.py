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
_bsb_rate_limiter = RateLimiter(min_interval=1)
_BSB_VIEWER = "https://www.digitale-sammlungen.de/en/view"
_BSB_PRESENTATION = "https://api.digitale-sammlungen.de/iiif/presentation/v2"
_BSB_ID = r"bsb[0-9]{8}(?:_[a-z0-9]+)*"
_BSB_CANVAS = re.compile(
    rf"{re.escape(_BSB_PRESENTATION)}/({_BSB_ID})/canvas/([1-9][0-9]*)"
)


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


def _bsb_scan_id(url: urllib.parse.SplitResult) -> str | None:
    match = None
    if url.hostname in {
        "www.digitale-sammlungen.de",
        "digitale-sammlungen.de",
        "digipress.digitale-sammlungen.de",
    }:
        match = re.fullmatch(
            rf"/(?:[a-z]{{2}}/)?(?:details|view)/({_BSB_ID})/?", url.path
        )
    elif url.hostname == "api.digitale-sammlungen.de":
        match = re.fullmatch(rf"/iiif/presentation/v2/({_BSB_ID})/manifest/?", url.path)
    elif url.hostname == "mdz-nbn-resolving.de":
        match = re.fullmatch(r"/urn:nbn:de:bvb:12-(bsb[0-9]{8})-[0-9]+", url.path)
    return match[1] if match is not None else None


@cached(CacheDomain.bsb_pagination)
def _bsb_pagination(scan: str) -> str:
    base = f"{_BSB_PRESENTATION}/{scan}"
    url = f"{base}/manifest"
    response = _bsb_rate_limiter.get(url)
    if response.status_code == 404:
        return "{}"
    response.raise_for_status()
    manifest = response.json()
    if manifest["@id"] != url or manifest["@type"] != "sc:Manifest":
        raise ValueError("Bavarian State Library returned a different manifest")
    canvases = manifest["sequences"][0]["canvases"]
    if not isinstance(canvases, list):
        raise TypeError("Bavarian State Library manifest has no canvas list")
    pages = []
    root_scan = scan.partition("_")[0]
    for canvas in canvases:
        label = canvas["label"]
        if not isinstance(label, str):
            raise TypeError("Bavarian State Library canvas label is not text")
        canvas_id = _BSB_CANVAS.fullmatch(canvas["@id"])
        if canvas_id is None or canvas_id[1] not in (scan, root_scan):
            raise ValueError(
                "Bavarian State Library canvas belongs to a different scan"
            )
        # MDZ labels are e.g. "10 (0014)" for a printed page or "(0014)"
        # when only the scan position is known.
        if match := re.fullmatch(r"(\S+)\s+\(([0-9]+)\)", label.strip()):
            if int(match[2]) != int(canvas_id[2]):
                raise ValueError(
                    "Bavarian State Library label has a different scan position"
                )
            # An issue manifest can point to canvases in the bound volume.
            pages.append(
                (match[1], f"{_BSB_VIEWER}/{canvas_id[1]}?page={canvas_id[2]}")
            )
    return _by_label(pages)


def infer_scan_pages(
    urls: Iterable[str],
    pages: Sequence[str],
    *,
    verbose: bool,
    google_anchors: Iterable[tuple[str, str]] = (),
    article_start: tuple[str, str] | None = None,
    article_range: tuple[str, str, str] | None = None,
    google_sections: Sequence[google_books.Section] = (),
) -> Iterable[tuple[str, str]]:
    pages = tuple(
        page for page in pages if re.fullmatch(r"[0-9]+|[ivxlcdmIVXLCDM]+", page)
    )
    if not pages:
        return
    scans: set[tuple[str, str]] = set()
    google_volumes: set[str] = set()
    bsb_scans: set[str] = set()
    for url in urls:
        parsed = urlparse.parse_url(url)
        if isinstance(parsed, (urlparse.GoogleBooksVolume, urlparse.GoogleBooksPage)):
            if re.fullmatch(r"[a-zA-Z0-9_-]+", parsed.volume_id):
                google_volumes.add(parsed.volume_id)
            continue
        if isinstance(parsed, urlparse.GallicaUrl) and not any(parsed.lint()):
            scans.add(("gallica", parsed.volume_id))
        split = urllib.parse.urlsplit(url)
        if scan := _bsb_scan_id(split):
            bsb_scans.add(scan)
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
            google_volumes,
            remaining,
            google_anchors,
            article_start,
            article_range,
            google_sections,
            verbose=verbose,
        ):
            candidates[page].add(url)
    remaining = tuple(page for page in remaining if page not in candidates)
    if remaining:
        for scan in sorted(bsb_scans):
            try:
                by_label = json.loads(_bsb_pagination(scan))
            except (
                httpx.HTTPError,
                IndexError,
                KeyError,
                TypeError,
                ValueError,
            ) as exc:
                if verbose:
                    print(
                        f"Could not look up Bavarian State Library pagination for {scan}: {exc}"
                    )
                continue
            for page in remaining:
                if page_url := by_label.get(page.casefold()):
                    candidates[page].add(page_url)
    for page, links in candidates.items():
        if len(links) == 1:
            yield page, next(iter(links))


def _infer_google_books_pages(
    volume_ids: set[str],
    pages: Sequence[str],
    anchors: Iterable[tuple[str, str]],
    article_start: tuple[str, str] | None,
    article_range: tuple[str, str, str] | None,
    sections: Sequence[google_books.Section],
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
    opening = None
    if article_range is not None:
        first, last, url = article_range
        if isinstance(parsed := urlparse.parse_url(url), urlparse.GoogleBooksPage):
            opening = (parsed.volume_id, parsed.page, first, last)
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
                opening_range=(
                    opening[1:]
                    if opening is not None and opening[0] == volume_id
                    else None
                ),
                sections=sections,
            ):
                yield label, str(urlparse.GoogleBooksPage(volume_id, page_id))
        except (httpx.HTTPError, KeyError, TypeError, ValueError) as exc:
            if verbose:
                print(
                    f"Could not look up Google Books pagination for {volume_id}: {exc}"
                )
