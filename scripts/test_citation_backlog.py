import csv
import json
import sqlite3
from dataclasses import replace
from pathlib import Path

import pytest

from taxonomy.apis import bhl
from taxonomy.db.constants import ArticleType, NomenclatureStatus
from taxonomy.db.models import Article, Name
from taxonomy.db.models.citation_group import CitationGroup, CitationGroupTag
from taxonomy.db.models.name import TypeTag
from taxonomy.db.url_cache import CacheDomain

from .citation_backlog import (
    ItemResolver,
    domain,
    page_quality,
    print_report,
    record_from_name,
    write_csv,
)


def make_name(**kwargs: object) -> Name:
    return Name.virtual(
        **{
            "original_name": "Aus bus",
            "root_name": "bus",
            "nomenclature_status": NomenclatureStatus.available,
            "year": "1900",
            "type_tags": (),
        }
        | kwargs
    )


def test_cached_item_mapping_and_explicit_fetch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cache = sqlite3.connect(":memory:")
    cache.execute("CREATE TABLE url_cache (domain INTEGER, key TEXT, content TEXT)")
    cache.executemany(
        "INSERT INTO url_cache VALUES (?, ?, ?)",
        [
            (
                CacheDomain.bhl_page.value,
                "10",
                json.dumps({"Status": "ok", "Result": [{"ItemID": "42"}]}),
            ),
            (
                CacheDomain.bhl_part.value,
                "11",
                json.dumps({"Status": "ok", "Result": [{"ItemID": 42}]}),
            ),
            (CacheDomain.bhl_page.value, "12", "not json"),
        ],
    )
    calls = []

    def fetch(url: str) -> int:
        calls.append(url)
        return 43

    monkeypatch.setattr(bhl, "get_bhl_item_from_url", fetch)
    offline = ItemResolver(cache)
    assert offline.resolve("HTTP://WWW.BIODIVERSITYLIBRARY.ORG/page/10/?foo=bar") == 42
    assert offline.resolve("https://biodiversitylibrary.org/part/11") == 42
    assert offline.resolve("https://biodiversitylibrary.org/itempdf/44") == 44
    assert offline.resolve("https://biodiversitylibrary.org/bibliography/99") is None
    assert offline.resolve("https://biodiversitylibrary.org/page/12") is None
    assert offline.resolve("https://biodiversitylibrary.org/page/13") is None
    assert calls == []
    online = ItemResolver(cache, fetch=True)
    assert online.resolve("https://biodiversitylibrary.org/page/10") == 42
    assert calls == []
    for _ in range(2):
        assert online.resolve("https://biodiversitylibrary.org/page/13") == 43
    assert len(calls) == 1
    cache.close()


@pytest.mark.parametrize(
    ("year", "page", "expected"),
    [
        ("1900", None, True),
        ("1910", "p. 12", True),
        ("1899", "12", False),
        ("1911", "12", False),
        (None, "12", False),
    ],
)
def test_bhl_search_pool_ignores_bad_pages_but_respects_years(
    year: str | None, page: str | None, *, expected: bool
) -> None:
    cg = CitationGroup.virtual(
        name="Journal",
        type=ArticleType.JOURNAL,
        tags=(
            CitationGroupTag.BHLBibliography("1"),
            CitationGroupTag.BHLYearRange(start="1900", end="1910"),
        ),
    )
    name = make_name(citation_group=cg, year=year, page_described=page)
    record = record_from_name(name, ItemResolver(None))
    assert bool(record.bhl_search_pool) == expected
    if expected:
        assert record.bhl_search_pool == "bounded year range"


def test_pool_requires_unlinked_journal_but_allows_unbounded_coverage() -> None:
    cg = CitationGroup.virtual(
        name="Journal",
        type=ArticleType.JOURNAL,
        tags=(CitationGroupTag.BHLBibliography("1"),),
    )
    name = make_name(citation_group=cg)
    resolver = ItemResolver(None)
    assert (
        record_from_name(name, resolver).bhl_search_pool
        == "open or unspecified year range"
    )
    for kwargs in (
        {
            "type_tags": (
                TypeTag.AuthorityPageLink(
                    "https://example.org/page", confirmed=True, page="1"
                ),
            )
        },
        {"original_citation": Article.virtual()},
        {
            "citation_group": CitationGroup.virtual(
                name="Book", type=ArticleType.BOOK, tags=cg.tags
            )
        },
    ):
        assert not record_from_name(
            make_name(**({"citation_group": cg} | kwargs)), resolver
        ).bhl_search_pool


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        (None, "missing"),
        (" ", "missing"),
        ("p. 23", "invalid or incompletely parsed"),
        ("23, broken(", "invalid or incompletely parsed"),
        ("23,24", "noncanonical formatting"),
        ("@unnumbered", "raw locator (not necessarily erroneous)"),
        ("iv, 23-24, pl. ii", "valid syntax (not verified against source)"),
    ],
)
def test_page_diagnostics(text: str | None, expected: str) -> None:
    assert page_quality(text) == expected


def test_name_counts_deduplicate_links_and_keep_unresolved_visible(
    capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    name = make_name(
        type_tags=(
            TypeTag.AuthorityPageLink(
                "https://biodiversitylibrary.org/item/42", confirmed=True, page="1"
            ),
            TypeTag.AuthorityPageLink(
                "http://www.biodiversitylibrary.org/item/42", confirmed=True, page="2"
            ),
            TypeTag.AuthorityPageLink(
                "https://biodiversitylibrary.org/page/999", confirmed=True, page="3"
            ),
            TypeTag.AuthorityPageLink(
                "https://example.org/page", confirmed=True, page="4"
            ),
            TypeTag.StructuredVerbatimCitation(volume="1"),
        )
    )
    record = record_from_name(name, ItemResolver(None))
    assert record.item_ids == (42,)
    assert len(record.unresolved_bhl_urls) == 1
    assert not record.has_verbatim and record.has_structured
    print_report(
        [record, replace(record, has_original=True)],
        {42: ["IF 1"]},
        scope="test",
        top=0,
        by_year=True,
    )
    output = capsys.readouterr().out
    assert "Missing original_citation: 1 / 2" in output
    assert "With AuthorityPageLink: 1 / 1" in output
    assert "Distinct resolved items: 1 (lower bound)" in output
    assert "BHL-linked Names with all links resolved: 0 / 1" in output
    assert "Of these, also no StructuredVerbatimCitation: 0 / 1" in output
    assert "         1  biodiversitylibrary.org" in output
    path = tmp_path / "names.csv"
    write_csv(path, [record, replace(record, has_original=True)])
    with path.open() as file:
        rows = list(csv.DictReader(file))
    assert len(rows) == 1
    assert rows[0]["item_ids"] == "42"


def test_bad_domains_and_empty_report(capsys: pytest.CaptureFixture[str]) -> None:
    assert domain("https://[broken") == "(invalid URL)"
    assert (
        domain("https://biodiversitylibrary.org.example.com")
        != "biodiversitylibrary.org"
    )
    print_report([], {}, scope="empty", top=0, by_year=False)
    assert "0 / 0 (n/a)" in capsys.readouterr().out
