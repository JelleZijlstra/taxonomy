"""Evidence for page links shared by Name and ClassificationEntry lint."""

import re
import urllib.parse
from collections import defaultdict
from collections.abc import Iterable, Sequence
from functools import lru_cache

from taxonomy import urlparse
from taxonomy.apis import google_books, scan_pagination
from taxonomy.db import models
from taxonomy.db.constants import ArticleKind, ArticleType
from taxonomy.db.models.issue_date import page_range_contains

from .article import Article, ArticleTag


def scan_urls(article: Article) -> Iterable[str]:
    if article.url:
        yield article.url
    for tag in article.tags:
        if isinstance(tag, ArticleTag.AlternativeURL):
            yield tag.url
        elif isinstance(tag, ArticleTag.ItemFile) and tag.item_file.url:
            yield tag.item_file.url


def infer_scan_pages(
    pages: Sequence[str],
    *,
    article: Article | None,
    citation_url: str | None = None,
    verbose: bool,
) -> Iterable[tuple[str, str]]:
    if article is None:
        if citation_url:
            yield from scan_pagination.infer_scan_pages(
                (citation_url,), pages, verbose=verbose
            )
        return
    start = (
        (article.start_page, article.url)
        if article.start_page and article.url
        else None
    )
    printed_range = _article_scan_range(article)
    original_sections = tuple(_google_sections(article))
    original_volumes = {section.volume_id for section in original_sections}
    source = article
    seen = {source}
    remaining = dict.fromkeys(pages)
    while remaining:
        sections = original_sections
        if source != article:
            sections += tuple(
                section
                for section in _google_sections(source)
                if section.volume_id not in original_volumes
            )
        urls = (
            *scan_urls(source),
            *(
                str(urlparse.GoogleBooksVolume(section.volume_id))
                for section in sections
            ),
        )
        for page, url in scan_pagination.infer_scan_pages(
            urls,
            tuple(remaining),
            verbose=verbose,
            google_anchors=_google_anchors(article, urls),
            article_start=start,
            article_range=printed_range,
            google_sections=sections,
        ):
            del remaining[page]
            yield page, url
        if not remaining or not _can_use_parent_scan(source):
            return
        child_start, child_end = source.start_page, source.end_page
        if not child_start or not child_end:
            return
        remaining = {
            page: None
            for page in remaining
            if page_range_contains(child_start, child_end, page, page)
        }
        if not remaining:
            return
        parent = source.parent
        if parent is None or parent in seen or parent.is_invalid():
            return
        # A parent's URL may itself point to an excerpt from a larger scan.
        if parent.start_page and parent.end_page:
            remaining = {
                page: None
                for page in remaining
                if page_range_contains(parent.start_page, parent.end_page, page, page)
            }
        source = parent
        seen.add(source)


def _can_use_parent_scan(article: Article) -> bool:
    # A supplement or another version can have its own pagination.
    return (
        article.type is not ArticleType.SUPPLEMENT
        and article.kind not in (
            ArticleKind.alternative_version,
            ArticleKind.redirect,
            ArticleKind.removed,
        )
        and (
            article.kind is ArticleKind.part
            or article.type in (ArticleType.CHAPTER, ArticleType.PART)
        )
    )


def _article_scan_range(article: Article) -> tuple[str, str, str] | None:
    url = article.url
    if not url or not isinstance(urlparse.parse_url(url), urlparse.GoogleBooksPage):
        return None
    if article.start_page and article.end_page:
        return article.start_page, article.end_page, url
    if (
        not article.start_page
        and not article.end_page
        and article.type is ArticleType.BOOK
        and article.pages
        and re.fullmatch(r"[1-9][0-9]*", article.pages)
    ):
        return "1", article.pages, url
    return None


def _google_anchors(
    article: Article, scan_sources: Sequence[str]
) -> Iterable[tuple[str, str]]:
    for page, urls in anchored_pages(article, scan_sources=scan_sources).items():
        for url in urls:
            yield page, url


def _google_sections(article: Article) -> Iterable[google_books.Section]:
    for tag in article.get_tags(article.tags, ArticleTag.GoogleBooksSection):
        try:
            yield google_books.Section.from_urls(tag.start_url, tag.end_url)
        except ValueError:
            # The Article's tag lint reports malformed hints.
            continue


def _google_or_hathi(url: str) -> tuple[str, str | None] | None:
    parsed = urlparse.parse_url(url)
    if isinstance(parsed, (urlparse.GoogleBooksPage, urlparse.GoogleBooksVolume)):
        volume = str(urlparse.GoogleBooksVolume(parsed.volume_id))
        return volume, (
            str(parsed) if isinstance(parsed, urlparse.GoogleBooksPage) else None
        )
    split = urllib.parse.urlsplit(url)
    if split.hostname == "babel.hathitrust.org" and split.path == "/cgi/pt":
        query = urllib.parse.parse_qs(split.query.replace(";", "&"))
        ids = query.get("id", ())
        if len(ids) != 1 or not ids[0]:
            return None
        volume = "https://babel.hathitrust.org/cgi/pt?" + urllib.parse.urlencode(
            {"id": ids[0]}
        )
        seq = query.get("seq", ())
        if len(seq) == 1 and re.fullmatch(r"[1-9][0-9]*", seq[0]):
            return volume, f"{volume}&seq={seq[0]}"
        return volume, None
    if isinstance(parsed, urlparse.HDLUrl) and parsed.hdl.startswith("2027/"):
        volume = "https://babel.hathitrust.org/cgi/pt?" + urllib.parse.urlencode(
            {"id": urllib.parse.unquote(parsed.hdl.removeprefix("2027/"))}
        )
        return volume, None
    return None


def canonical_page_url(url: str) -> str:
    if (parsed := _google_or_hathi(url)) is not None and parsed[1] is not None:
        return parsed[1]
    return url


@lru_cache(maxsize=128)
def article_page_anchors(
    article: Article, volumes: frozenset[str]
) -> dict[str, set[str]]:
    by_page: dict[str, set[str]] = defaultdict(set)
    for name in article.get_new_names():
        for tag in name.type_tags:
            if isinstance(tag, models.TypeTag.AuthorityPageLink) and tag.confirmed:
                _add_anchor(by_page, volumes, tag.page, tag.url)
    for entry in article.get_classification_entries():
        for tag in entry.tags:
            if isinstance(
                tag, models.classification_entry.ClassificationEntryTag.PageLink
            ):
                _add_anchor(by_page, volumes, tag.page, tag.url)
    return by_page


def _add_anchor(
    by_page: dict[str, set[str]], volumes: frozenset[str], page: str, url: str
) -> None:
    if (parsed := _google_or_hathi(url)) is not None:
        volume, page_url = parsed
        if volume in volumes and page_url is not None:
            by_page[page].add(page_url)


def anchored_pages(
    article: Article, *, scan_sources: Iterable[str] | None = None
) -> dict[str, set[str]]:
    if article.is_virtual:
        return {}
    volumes = frozenset(
        parsed[0]
        for url in (scan_urls(article) if scan_sources is None else scan_sources)
        if (parsed := _google_or_hathi(url)) is not None
    )
    if not volumes:
        return {}
    return article_page_anchors(article, volumes)
