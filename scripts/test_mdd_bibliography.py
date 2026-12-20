import csv
from pathlib import Path
from unittest.mock import Mock

import pytest

from scripts import mdd_bibliography, mdd_refs_match, mdd_taxa
from taxonomy.db.constants import ArticleKind, ArticleType, NamingConvention
from taxonomy.db.models import Article, CitationGroup, Person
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
    key = f"Hesperomys{article.id}"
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


def test_chapter_has_container_and_editors() -> None:
    chapter = _web_article()
    chapter.type = ArticleType.CHAPTER
    chapter.year = "2025-06-12"
    chapter.doi = "10.1234/test_1"
    chapter.start_page = "12"
    chapter.end_page = "25"
    editor = Person.virtual(
        family_name="Pérez",
        given_names="Ana",
        suffix=None,
        tussenvoegsel=None,
        naming_convention=NamingConvention.general,
    )
    chapter.parent = Article.virtual(
        type=ArticleType.BOOK,
        title="A book",
        publisher="Book Press",
        tags=(),
        citation_group=None,
        author_tags=(AuthorTag.Author(editor),),
    )
    ris, bib = mdd_bibliography._entry(chapter)
    assert "TY  - CHAP" in ris and "@incollection{" in bib
    assert "T2  - A book" in ris and "booktitle = {{A book}}" in bib
    assert "A2  - Pérez, Ana" in ris and "editor = {Pérez, Ana}" in bib
    assert "SP  - 12\nEP  - 25" in ris and "pages = {12--25}" in bib
    assert "PY  - 2025" in ris and "year = {2025}" in bib
    assert "DO  - 10.1234/test_1" in ris and "doi = {10.1234/test_1}" in bib
    assert "https://" not in ris + bib


def test_journal_article_number_and_thesis() -> None:
    article = _web_article()
    article.type = ArticleType.JOURNAL
    article.series = "n.s."
    article.article_number = "e123"
    article.citation_group = CitationGroup.virtual(name="Journal", tags=())
    ris, bib = mdd_bibliography._entry(article)
    assert "T3  - n.s." in ris and "series = {n.s.}" in bib
    assert "SP  - e123" in ris and "pages = {e123}" in bib
    assert "T2  - Journal" in ris and "journal = {Journal}" in bib
    assert "https://" not in ris + bib
    article.type = ArticleType.THESIS
    article.article_number = None
    article.series = "MSc"
    article.citation_group = CitationGroup.virtual(name="University", tags=())
    ris, bib = mdd_bibliography._entry(article)
    assert "TY  - THES" in ris and "@mastersthesis{" in bib
    assert "PB  - University" in ris and "school = {University}" in bib


def test_installment_in_a_section_inherits_book_publisher() -> None:
    part = _web_article()
    part.type = ArticleType.PART
    part.parent = Article.virtual(
        type=ArticleType.PART,
        title="Mammals",
        parent=Article.virtual(
            type=ArticleType.BOOK,
            title="Atlas",
            publisher="Museum",
            citation_group=None,
            tags=(),
        ),
    )
    ris, bib = mdd_bibliography._entry(part)
    assert "T2  - Mammals" in ris and "booktitle = {{Mammals}}" in bib
    assert "T3  - Atlas" in ris and "series = {{Atlas}}" in bib
    assert "PB  - Museum" in ris and "publisher = {Museum}" in bib
