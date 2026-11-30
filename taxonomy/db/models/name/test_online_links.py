import json
import sqlite3
from typing import Any
from unittest.mock import Mock

import httpx
import pytest

from taxonomy.apis import google_books, hathitrust, scan_pagination
from taxonomy.db import models, url_cache
from taxonomy.db.constants import ArticleKind, ArticleType, NamingConvention
from taxonomy.db.models.article import ArticleTag, api_data, jstor_db, online_pages
from taxonomy.db.models.base import LintConfig, LintResource
from taxonomy.db.models.citation_group import CitationGroupTag
from taxonomy.db.models.classification_entry import lint as ce_lint
from taxonomy.db.models.classification_entry.ce import ClassificationEntryTag
from taxonomy.db.models.person import AuthorTag

from .lint import page_link, verbatim
from .name import Name, TypeTag

_OFFLINE = LintConfig(interactive=False, available_resources=frozenset())
_ONLINE = LintConfig(
    interactive=False, available_resources=frozenset({LintResource.NETWORK})
)


@pytest.fixture
def name(monkeypatch: pytest.MonkeyPatch) -> Name:
    monkeypatch.setattr(jstor_db, "get_candidates_by_journal_and_volume", lambda *_: [])
    monkeypatch.setattr(hathitrust, "get_holdings", lambda _: ())
    return Name.virtual(
        original_citation=None,
        citation_group=models.CitationGroup.virtual(
            name="Journal of Mammalogy",
            type=ArticleType.JOURNAL,
            tags=(CitationGroupTag.ISSN("0022-2372"),),
        ),
        year="1980",
        verbatim_citation="Some new fossil mammals. Journal of Mammalogy 61:66–75.",
        page_described="70",
        type_tags=(
            TypeTag.StructuredVerbatimCitation(
                volume="61", issue="1", start_page="66", end_page="75"
            ),
        ),
        author_tags=(
            AuthorTag.Author(
                models.Person.virtual(
                    family_name="Brown", naming_convention=NamingConvention.english
                )
            ),
        ),
    )


def test_crossref_citation_is_used_only_for_a_unique_match(
    name: Name, monkeypatch: pytest.MonkeyPatch
) -> None:
    match = {
        "volume": "61",
        "issue": "1",
        "published": {"date-parts": [[1980]]},
        "container-title": ["Journal of Mammalogy"],
        "author": [{"family": "Brown"}],
        "page": "66–75",
        "DOI": "10.1234/example",
    }
    rows = [match, match | {"page": "67-75", "DOI": "10.1234/wrong-pages"}]
    lookup = Mock(return_value=rows)
    monkeypatch.setattr(api_data, "get_crossref_serial_year", lookup)
    assert not list(verbatim.infer_verbatim_citation_url(name, _OFFLINE))
    lookup.assert_not_called()

    rows.append(match | {"DOI": "10.1234/also-matches"})
    assert not list(verbatim.infer_verbatim_citation_url(name, _ONLINE))
    citation = name.get_type_tag(TypeTag.StructuredVerbatimCitation)
    assert citation is not None and citation.url is None
    rows.pop()

    assert not list(verbatim.infer_verbatim_citation_url(name, _ONLINE))
    assert name.get_type_tag(TypeTag.StructuredVerbatimCitation) == (
        TypeTag.StructuredVerbatimCitation(
            volume="61",
            issue="1",
            start_page="66",
            end_page="75",
            url="https://doi.org/10.1234/example",
        )
    )
    assert name.original_citation is None
    assert not name.get_type_tag(TypeTag.AuthorityPageLink)
    assert not list(verbatim.infer_verbatim_citation_url(name, _ONLINE))
    assert lookup.call_count == 2


def test_jstor_uses_the_local_index_without_network(
    name: Name, monkeypatch: pytest.MonkeyPatch
) -> None:
    row = {
        "content_subtype": "research-article",
        "published_date": "1980-02-0",
        "issue_number": "1",
        "title": "Some new fossil mammals",
        "creators": json.dumps([{"last_name": "Brown"}]),
        "ithaka_doi": "10.2307/123",
    }
    monkeypatch.setattr(
        jstor_db, "get_candidates_by_journal_and_volume", lambda *_: [row]
    )
    assert not list(verbatim.infer_verbatim_citation_url(name, _OFFLINE))
    citation = name.get_type_tag(TypeTag.StructuredVerbatimCitation)
    assert citation is not None and citation.url == "https://www.jstor.org/stable/123"


def test_hathi_holding_is_a_volume_lead(
    name: Name, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(api_data, "get_crossref_serial_year", lambda *_: [])
    holding = hathitrust.Holding(
        "61",
        None,
        1980,
        ["The Journal of Mammalogy"],
        "https://hdl.handle.net/2027/example",
    )
    monkeypatch.setattr(hathitrust, "get_holdings", lambda _: (holding,))
    assert not list(verbatim.infer_verbatim_citation_url(name, _ONLINE))
    citation = name.get_type_tag(TypeTag.StructuredVerbatimCitation)
    assert citation is not None and citation.url == holding.url
    assert not name.get_type_tag(TypeTag.AuthorityPageLink)


def test_scan_links_for_names_and_classification_entries(
    name: Name, monkeypatch: pytest.MonkeyPatch
) -> None:
    scan = "https://gallica.bnf.fr/ark:/12148/bpt6k123"
    url = f"{scan}/f77"
    monkeypatch.setattr(
        scan_pagination, "_gallica_pagination", lambda _: '{"70": "f77"}'
    )
    article = models.Article.virtual(url=None, tags=(ArticleTag.AlternativeURL(scan),))
    ce = models.ClassificationEntry.virtual(article=article, page="70", tags=())
    name.original_citation = article
    assert not list(ce_lint.infer_page_link_from_scan(ce, _OFFLINE))
    assert ce.tags == ()
    assert not list(ce_lint.infer_page_link_from_scan(ce, _ONLINE))
    assert ce.tags == (ClassificationEntryTag.PageLink(url=url, page="70"),)
    assert not list(page_link.infer_page_link_from_scan(name, _ONLINE))
    assert name.get_type_tag(TypeTag.AuthorityPageLink) == TypeTag.AuthorityPageLink(
        url=url, confirmed=True, page="70"
    )


def test_unverified_name_uses_scan_link_as_a_lead(
    name: Name, monkeypatch: pytest.MonkeyPatch
) -> None:
    scan = "https://archive.org/details/scan"
    name.type_tags = (TypeTag.StructuredVerbatimCitation(url=scan),)  # type: ignore[assignment]
    monkeypatch.setattr(
        scan_pagination, "_archive_pagination", lambda _: '{"70": "70"}'
    )
    assert not list(page_link.infer_page_link_from_scan(name, _ONLINE))
    assert name.get_type_tag(TypeTag.AuthorityPageLink) == TypeTag.AuthorityPageLink(
        url=f"{scan}/page/70", confirmed=False, page="70"
    )
    assert name.original_citation is None


def test_google_books_infers_page_links_through_name_and_ce_lint(
    name: Name, monkeypatch: pytest.MonkeyPatch
) -> None:
    volume = "https://books.google.com/books?id=scan"
    page_url = f"{volume}&pg=PA70"
    monkeypatch.setattr(
        google_books, "_fetch_page_map", lambda _: '[["PA70", 75, "70", true]]'
    )
    article = models.Article.virtual(url=volume, tags=())
    ce = models.ClassificationEntry.virtual(article=article, page="70", tags=())
    name.type_tags = (TypeTag.StructuredVerbatimCitation(url=volume),)  # type: ignore[assignment]
    try:
        assert not list(page_link.infer_page_link_from_scan(name, _ONLINE))
        assert name.get_type_tag(
            TypeTag.AuthorityPageLink
        ) == TypeTag.AuthorityPageLink(url=page_url, confirmed=False, page="70")
        assert not list(ce_lint.infer_page_link_from_scan(ce, _ONLINE))
        assert ce.tags == (ClassificationEntryTag.PageLink(url=page_url, page="70"),)
    finally:
        google_books._get_page_map.cache_clear()


def test_name_and_ce_share_the_inherited_bavarian_page_map(
    name: Name, monkeypatch: pytest.MonkeyPatch
) -> None:
    scan = "bsb10482289"
    viewer = f"https://www.digitale-sammlungen.de/en/view/{scan}"
    api = f"https://api.digitale-sammlungen.de/iiif/presentation/v2/{scan}"
    request = httpx.Request("GET", f"{api}/manifest")
    get = Mock(
        return_value=httpx.Response(
            200,
            request=request,
            json={
                "@id": str(request.url),
                "@type": "sc:Manifest",
                "sequences": [
                    {
                        "canvases": [
                            {"@id": f"{api}/canvas/{i}", "label": f"{p} ({i:04d})"}
                            for i, p in enumerate((69, 70, 71), 1)
                        ]
                    }
                ],
            },
        )
    )
    monkeypatch.setattr(httpx, "get", get)
    monkeypatch.setattr(scan_pagination._bsb_rate_limiter, "wait", Mock())
    parent = models.Article.virtual(
        kind=ArticleKind.electronic, type=ArticleType.BOOK, url=viewer, tags=()
    )
    child = models.Article.virtual(
        kind=ArticleKind.part,
        type=ArticleType.PART,
        parent=parent,
        start_page="70",
        end_page="71",
        url=None,
        tags=(),
    )
    name.original_citation = child
    name.page_described = "69, 70"
    ce = models.ClassificationEntry.virtual(article=child, page="71", tags=())
    cache = sqlite3.connect(":memory:")
    cache.executescript("""
        CREATE TABLE url_cache(domain INT, key TEXT, content TEXT);
        CREATE UNIQUE INDEX full_key ON url_cache(domain, key);
        """)
    monkeypatch.setattr(url_cache, "get_database", lambda: cache)
    url_cache.clear_memory_cache()
    try:
        assert not list(page_link.infer_page_link_from_scan(name, _OFFLINE))
        get.assert_not_called()
        assert not list(page_link.infer_page_link_from_scan(name, _ONLINE))
        assert list(name.get_tags(name.type_tags, TypeTag.AuthorityPageLink)) == [
            TypeTag.AuthorityPageLink(f"{viewer}?page=2", confirmed=True, page="70")
        ]
        url_cache.clear_memory_cache()
        assert not list(ce_lint.infer_page_link_from_scan(ce, _ONLINE))
        assert ce.tags == (ClassificationEntryTag.PageLink(f"{viewer}?page=3", "71"),)
        get.assert_called_once()
    finally:
        url_cache.clear_memory_cache()
        cache.close()


@pytest.mark.parametrize(
    ("kind", "article_type", "end_page"),
    [
        (ArticleKind.part, ArticleType.SUPPLEMENT, "71"),
        (ArticleKind.alternative_version, ArticleType.CHAPTER, "71"),
        (ArticleKind.part, ArticleType.PART, None),
        (ArticleKind.electronic, ArticleType.JOURNAL, "71"),
    ],
)
def test_parent_scan_requires_a_contained_work_with_a_printed_range(
    kind: ArticleKind,
    article_type: ArticleType,
    end_page: str | None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    parent = models.Article.virtual(
        kind=ArticleKind.electronic,
        type=ArticleType.BOOK,
        url="https://books.google.com/books?id=scan",
        tags=(),
    )
    child = models.Article.virtual(
        kind=kind,
        type=article_type,
        parent=parent,
        start_page="69",
        end_page=end_page,
        url=None,
        tags=(),
    )
    lookup = Mock()
    monkeypatch.setattr(google_books, "infer_page_ids", lookup)
    assert not list(online_pages.infer_scan_pages(["70"], article=child, verbose=False))
    lookup.assert_not_called()


def test_scan_inheritance_prefers_a_chapters_own_scan(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    parent = models.Article.virtual(
        kind=ArticleKind.electronic,
        type=ArticleType.BOOK,
        url="https://books.google.com/books?id=parent",
        tags=(),
    )
    child = models.Article.virtual(
        kind=ArticleKind.electronic,
        type=ArticleType.CHAPTER,
        parent=parent,
        start_page="69",
        end_page="70",
        tags=(),
        url="https://books.google.com/books?id=child",
    )
    monkeypatch.setattr(
        google_books,
        "infer_page_ids",
        lambda scan, pages, **_: [
            (page, f"PA{page}") for page in pages if scan == "parent" or page == "69"
        ],
    )
    assert dict(
        online_pages.infer_scan_pages(["69", "70", "71"], article=child, verbose=False)
    ) == {
        "69": "https://books.google.com/books?id=child&pg=PA69",
        "70": "https://books.google.com/books?id=parent&pg=PA70",
    }


@pytest.mark.parametrize(
    ("volume", "opening", "end", "page", "other", "expected"),
    [
        ("6uhAAAAAcAAJ", None, "18", "11", "19", "RA2-PA11"),
        ("4DwAAAAAQAAJ", "RA1-PA1", "123", "73", "124", "RA1-PA73"),
        ("hugAAAAAYAAJ", "RA2-PP1", "91", "70", "92", "RA2-PA70"),
    ],
    ids=["Lacepede", "Brookes", "Poliakov"],
)
def test_verified_google_scopes_for_names_and_classification_entries(
    volume: str,
    opening: str | None,
    end: str,
    page: str,
    other: str,
    expected: str,
    name: Name,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    url = f"https://books.google.com/books?id={volume}"
    prefix = expected.split("-", maxsplit=1)[0]
    rows = [
        ["PA1", 5, "1", True],
        [f"PA{page}", 9, page, True],
        [f"PA{other}", 10, other, True],
        [f"{prefix}-PP1", 20, "", True],
        [f"{prefix}-PA1", 21, "1", True],
        [expected, 25, page, True],
        [f"{prefix}-PA{end}", 27, end, True],
    ]
    monkeypatch.setattr(google_books, "_fetch_page_map", lambda _: json.dumps(rows))
    tags: tuple[Any, ...] = ()
    if opening is None:
        tags = (
            ArticleTag.GoogleBooksSection(
                start_url=f"{url}&pg=RA2-PA1", end_url=f"{url}&pg=RA2-PA18"
            ),
        )
    is_poliakov = opening == "RA2-PP1"
    article = models.Article.virtual(
        kind=ArticleKind.electronic,
        type=ArticleType.JOURNAL if is_poliakov else ArticleType.BOOK,
        url=f"{url}&pg={opening}" if opening is not None else None,
        start_page="1" if is_poliakov else None,
        end_page=end if is_poliakov else None,
        pages=None if is_poliakov else end,
        tags=tags,
    )
    name.original_citation = article
    name.page_described = f"{page}, {other}"
    ce = models.ClassificationEntry.virtual(
        article=article, page=f"{page}, {other}", tags=()
    )
    expected_url = f"{url}&pg={expected}"
    try:
        assert not list(page_link.infer_page_link_from_scan(name, _ONLINE))
        assert list(name.get_tags(name.type_tags, TypeTag.AuthorityPageLink)) == [
            TypeTag.AuthorityPageLink(expected_url, confirmed=True, page=page)
        ]
        assert not list(ce_lint.infer_page_link_from_scan(ce, _ONLINE))
        assert ce.tags == (ClassificationEntryTag.PageLink(expected_url, page),)
    finally:
        google_books._get_page_map.cache_clear()


@pytest.mark.parametrize(
    ("volume_url", "page_url", "different_scan_url"),
    [
        (
            "https://books.google.com/books?id=scan",
            "https://books.google.com/books?id=scan&pg=RA1-PA70",
            "https://books.google.com/books?id=other&pg=PA70",
        ),
        (
            "https://hdl.handle.net/2027/scan",
            "https://babel.hathitrust.org/cgi/pt?id=scan&seq=83",
            "https://babel.hathitrust.org/cgi/pt?id=other&seq=83",
        ),
    ],
)
def test_reuses_page_anchors_only_from_the_same_scan(
    volume_url: str,
    page_url: str,
    different_scan_url: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    article = models.Article.virtual(url=volume_url, tags=())
    ce = models.ClassificationEntry.virtual(
        article=article,
        page="70",
        tags=(ClassificationEntryTag.PageLink(url=page_url, page="70"),),
    )
    name = Name.virtual(
        original_citation=article,
        type_tags=(
            TypeTag.AuthorityPageLink(different_scan_url, confirmed=True, page="70"),
            TypeTag.AuthorityPageLink(page_url, confirmed=False, page="71"),
        ),
    )
    monkeypatch.setattr(models.Article, "get_new_names", lambda _: [name])
    monkeypatch.setattr(models.Article, "get_classification_entries", lambda _: [ce])
    monkeypatch.setattr(models.Article, "is_virtual", False)
    try:
        assert online_pages.anchored_pages(article) == {"70": {page_url}}
    finally:
        online_pages.article_page_anchors.cache_clear()
