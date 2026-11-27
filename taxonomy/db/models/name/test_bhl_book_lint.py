from functools import cache
from typing import Any

import pytest

from taxonomy.apis import bhl, bhl_books
from taxonomy.db import models
from taxonomy.db.constants import ArticleType, NamingConvention
from taxonomy.db.models.base import LintConfig, LintResource
from taxonomy.db.models.person import AuthorTag

from .lint.page_link import get_candidate_bhl_pages, infer_bhl_page
from .name import Name, TypeTag

type BookExample = tuple[Name, dict[str, Any], list[dict[str, Any]], dict[str, Any]]


@pytest.fixture
def book_example(monkeypatch: pytest.MonkeyPatch) -> BookExample:
    name = Name.virtual(
        original_citation=None,
        citation_group=models.CitationGroup.virtual(
            name="London", type=ArticleType.BOOK, tags=()
        ),
        verbatim_citation="In The mammals of North America, 2nd ed., vol. IV, p. 324",
        year="1915",
        page_described="324",
        original_name="Ovis canadensis niger",
        corrected_original_name=None,
        author_tags=(
            AuthorTag.Author(
                models.Person.virtual(
                    family_name="Millais", naming_convention=NamingConvention.english
                )
            ),
        ),
        type_tags=(TypeTag.StructuredVerbatimCitation(volume="4"),),
    )
    rows = [
        {
            "TitleID": "10",
            "ShortTitle": "Mammals of North America",
            "FullTitle": "The mammals of North America : an illustrated catalogue",
            "MARCLeader": "00000nam",
            "StartYear": "1912",
            "EndYear": "1915",
        }
    ]
    title = {
        "Authors": [{"Name": "Millais, John Guille"}],
        "Edition": "2nd ed.",
        "Items": [{"ItemID": 20, "Year": "1915", "Volume": "v.IV (1915)"}],
    }
    pages: list[dict[str, Any]] = [
        {
            "PageID": 30,
            "PageNumbers": [{"Prefix": "Page", "Number": "324"}],
            "PageTypes": [{"PageTypeName": "Text"}],
        }
    ]
    page = {"OcrText": "Ovis canadensis\nNIGER.", "Names": []}
    monkeypatch.setattr(bhl, "get_titles_data", lambda: rows)
    monkeypatch.setattr(
        bhl_books, "_title_index", cache(bhl_books._title_index.__wrapped__)
    )
    monkeypatch.setattr(bhl, "get_title_metadata", lambda _: title)
    monkeypatch.setattr(bhl, "get_item_metadata", lambda _: {"Pages": pages})
    monkeypatch.setattr(bhl, "get_page_metadata", lambda _: page)
    return name, title, pages, page


def test_book_page_is_added_by_name_lint(book_example: BookExample) -> None:
    name, _, _, _ = book_example
    cfg = LintConfig(
        autofix=False,
        interactive=False,
        available_resources=frozenset({LintResource.NETWORK}),
    )
    assert len(list(infer_bhl_page(name, cfg))) == 1
    assert not name.get_type_tag(TypeTag.AuthorityPageLink)

    cfg = LintConfig(
        autofix=True,
        interactive=False,
        available_resources=frozenset({LintResource.NETWORK}),
    )
    assert not list(infer_bhl_page(name, cfg))
    assert name.get_type_tag(TypeTag.AuthorityPageLink) == TypeTag.AuthorityPageLink(
        "https://www.biodiversitylibrary.org/page/30", confirmed=True, page="324"
    )
    assert name.original_citation is None
    assert not list(infer_bhl_page(name, cfg))


@pytest.mark.parametrize(
    "mismatch", ["author", "edition", "year", "volume", "label", "name"]
)
def test_book_page_requires_bibliographic_and_page_evidence(
    book_example: BookExample, mismatch: str
) -> None:
    name, title, pages, page = book_example
    match mismatch:
        case "author":
            title["Authors"] = [{"Name": "Ogilvie-Grant, William"}]
        case "edition":
            title["Edition"] = "3rd ed."
        case "year":
            title["Items"][0]["Year"] = "1914"
        case "volume":
            title["Items"][0]["Volume"] = "v.III (1915)"
        case "label":
            pages.append(pages[0] | {"PageID": 31})
        case "name":
            page["OcrText"] = "Ovis canadensis nigeriensis"
            page["Names"] = [{"NameCanonical": "Ovis canadensis niger"}]
    assert not list(get_candidate_bhl_pages(name))


def test_book_lint_skips_two_matching_scans(
    book_example: BookExample, monkeypatch: pytest.MonkeyPatch
) -> None:
    name, title, pages, _ = book_example
    title["Items"].append(title["Items"][0] | {"ItemID": 21})
    monkeypatch.setattr(
        bhl,
        "get_item_metadata",
        lambda item: {"Pages": [pages[0] | {"PageID": item + 10}]},
    )
    assert [page.page_id for page in get_candidate_bhl_pages(name)] == [30, 31]

    cfg = LintConfig(
        autofix=True,
        interactive=False,
        available_resources=frozenset({LintResource.NETWORK}),
    )
    assert not list(infer_bhl_page(name, cfg))
    assert not name.get_type_tag(TypeTag.AuthorityPageLink)
