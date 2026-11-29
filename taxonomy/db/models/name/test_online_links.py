import json
from unittest.mock import Mock

import pytest

from taxonomy.apis import google_books, hathitrust, scan_pagination
from taxonomy.db import models
from taxonomy.db.constants import ArticleType, NamingConvention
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
