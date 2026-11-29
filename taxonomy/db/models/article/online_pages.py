"""Evidence for page links shared by Name and ClassificationEntry lint."""

import re
import urllib.parse
from collections import defaultdict
from collections.abc import Iterable, Sequence
from functools import lru_cache

from taxonomy import urlparse
from taxonomy.apis import scan_pagination
from taxonomy.db import models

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
    yield from scan_pagination.infer_scan_pages(
        scan_urls(article),
        pages,
        verbose=verbose,
        google_anchors=_google_anchors(article),
        article_start=start,
    )


def _google_anchors(article: Article) -> Iterable[tuple[str, str]]:
    for page, urls in anchored_pages(article).items():
        for url in urls:
            yield page, url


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


def anchored_pages(article: Article) -> dict[str, set[str]]:
    if article.is_virtual:
        return {}
    volumes = frozenset(
        parsed[0]
        for url in scan_urls(article)
        if (parsed := _google_or_hathi(url)) is not None
    )
    if not volumes:
        return {}
    return article_page_anchors(article, volumes)
