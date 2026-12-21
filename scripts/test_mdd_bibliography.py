import csv
from pathlib import Path
from unittest.mock import Mock

import pytest

from scripts import mdd_bibliography, mdd_refs_match, mdd_taxa
from taxonomy.db.constants import ArticleKind, ArticleType, NamingConvention
from taxonomy.db.models import Article, Person
from taxonomy.db.models.person import AuthorTag


def _web_article() -> Article:
    organization = Person.virtual(
        family_name="Fish and Wildlife", naming_convention=NamingConvention.organization
    )
    return Article.virtual(
        type=ArticleType.WEB,
        kind=ArticleKind.reference,
        title="A & B: _Test species_",
        year="undated",
        url="https://example.org/Test_species",
        doi=None,
        tags=(),
        author_tags=(AuthorTag.Author(organization),),
        publisher="Explorer",
        start_page=None,
        end_page=None,
        article_number=None,
        volume=None,
        issue=None,
        citation_group=None,
    )


def test_bibliography_links_all_occurrences(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    source = tmp_path / "mdd.csv"
    source.write_text(
        "id,sciName,taxonomyNotesCitation,distributionNotesCitation\n"
        "10,Test_species,Old a#42,Old a#42\n"
        "11,Test_other,NA,By title\n"
    )
    article = _web_article()
    monkeypatch.setattr(Article, "get", Mock(return_value=article))
    monkeypatch.setattr(Article, "cite", lambda self, style: "Paper citation")
    monkeypatch.setattr(mdd_refs_match, "get_article_indexes", Mock())
    monkeypatch.setattr(
        mdd_refs_match, "resolve_reference", Mock(return_value=("title", 42))
    )
    mdd_taxa.export_bibliography(tmp_path, input_csv=str(source))
    ris = (tmp_path / "MDD_Bibliography.ris").read_text()
    bib = (tmp_path / "MDD_Bibliography.bib").read_text()
    key = "FishandWildlifeND"
    assert ris.count("TY  - ELEC") == bib.count("@misc{") == 1
    assert f"ID  - {key}\n" in ris and f"@misc{{{key}," in bib
    assert "AU  - Fish and Wildlife,\n" in ris
    assert "TI  - A & B: Test species\n" in ris
    assert "PY  -" not in ris
    assert "year = {n.d.}" in bib
    assert "author = {{Fish and Wildlife}}" in bib
    assert r"title = {{A \& B: \textit{Test species}}}" in bib
    assert article.url and article.url in bib and article.url in ris
    with (tmp_path / "MDD_SpeciesReferences.csv").open() as f:
        rows = list(csv.DictReader(f))
    assert {row["citation_key"] for row in rows} == {key}
    assert {row["hesperomys_id"] for row in rows} == {str(article.id)}
    assert [
        (row["mdd_id"], row["scientific_name"], row["citation_type"]) for row in rows
    ] == [
        ("10", "Test species", "taxonomy"),
        ("10", "Test species", "distribution"),
        ("11", "Test other", "distribution"),
    ]
    assert (tmp_path / "mdd_cited_refs.csv").exists()


def test_unresolved_citation_preserves_previous_export(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    source = tmp_path / "mdd.csv"
    source.write_text("id,sciName,taxonomyNotesCitation\n10,Test_species,Missing\n")
    previous = tmp_path / "MDD_Bibliography.bib"
    previous.write_text("Previous release")
    monkeypatch.setattr(mdd_refs_match, "get_article_indexes", Mock())
    monkeypatch.setattr(
        mdd_refs_match, "resolve_reference", Mock(return_value=(None, None))
    )
    with pytest.raises(ValueError, match="Test_species taxonomyNotesCitation: Missing"):
        mdd_taxa.export_bibliography(tmp_path, input_csv=str(source))
    assert previous.read_text() == "Previous release"


def test_author_year_keys_are_unique_and_independent_of_sheet_order(
    tmp_path: Path,
) -> None:
    articles = []
    for family in ("García", "Garcia", "GARCIA", "Olson"):
        article = _web_article()
        article.year = "2004-06-30"
        article.author_tags = (  # type: ignore[assignment]
            AuthorTag.Author(
                Person.virtual(
                    family_name=family, naming_convention=NamingConvention.general
                )
            ),
        )
        articles.append(article)
    links = [
        mdd_bibliography.Citation(str(i), "Test_species", "taxonomy", article)
        for i, article in enumerate([*articles, articles[3]])
    ]

    def read_keys() -> dict[str, str]:
        with (tmp_path / "MDD_SpeciesReferences.csv").open() as f:
            return {
                row["hesperomys_id"]: row["citation_key"] for row in csv.DictReader(f)
            }

    mdd_bibliography.write_bibliography(tmp_path, links)
    keys = read_keys()
    assert keys[str(articles[3].id)] == "Olson2004"
    assert (
        [keys[str(aid)].lower() for aid in sorted(a.id for a in articles[:3])]
        == ["garcia2004a", "garcia2004b", "garcia2004c"]
    )
    mdd_bibliography.write_bibliography(tmp_path, reversed(links))
    assert read_keys() == keys
    ris = (tmp_path / "MDD_Bibliography.ris").read_text()
    bib = (tmp_path / "MDD_Bibliography.bib").read_text()
    for key in keys.values():
        assert ris.count(f"ID  - {key}\n") == 1
        assert bib.count(f"@misc{{{key},") == 1


def test_long_collision_groups_and_missing_metadata() -> None:
    article = Article.virtual(author_tags=(), year=None)
    keys = mdd_bibliography._citation_keys(dict.fromkeys(range(1, 29), article))
    assert keys[1] == "AnonymousNDa"
    assert keys[26] == "AnonymousNDz"
    assert keys[27] == "AnonymousNDaa"
    assert keys[28] == "AnonymousNDab"
