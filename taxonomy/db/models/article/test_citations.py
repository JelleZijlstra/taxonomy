import pytest

from taxonomy.db.constants import ArticleKind, ArticleType, NamingConvention
from taxonomy.db.models import CitationGroup
from taxonomy.db.models.citation_group.cg import CitationGroupTag
from taxonomy.db.models.person import AuthorTag, Person

from . import citations, utils
from .article import Article, ArticleTag


def test_citepaper() -> None:
    article = utils.make_journal_article()
    assert (
        citations.citepaper(article)
        == "Zijlstra, J.S., Madern, P.A. and Hoek Ostende, L.W. van den. 2010. New"
        " genus and two new species of Pleistocene oryzomyines (Cricetidae:"
        " Sigmodontinae) from Bonaire, Netherlands Antilles. Journal of Mammalogy"
        " 91(4):860-873. doi:10.1644/09-MAMM-A-208.1"
    )


def test_citenormal() -> None:
    article = utils.make_journal_article()
    assert (
        citations.citenormal(article)
        == "*Zijlstra, J.S., Madern, P.A. and Hoek Ostende, L.W. van den. 2010."
        " [https://doi.org/10.1644/09-MAMM-A-208.1 New genus and two new species"
        " of Pleistocene oryzomyines (Cricetidae: Sigmodontinae) from Bonaire,"
        " Netherlands Antilles] (subscription required). Journal of Mammalogy"
        " 91(4):860-873."
    )


def test_citelemurnews() -> None:
    article = utils.make_journal_article()
    assert (
        citations.citelemurnews(article)
        == "Zijlstra, J.S.; Madern, P.A.; Hoek Ostende, L.W. van den. 2010. New genus"
        " and two new species of Pleistocene oryzomyines (Cricetidae: Sigmodontinae)"
        " from Bonaire, Netherlands Antilles. Journal of Mammalogy 91: 860–873."
    )


def test_citebzn() -> None:
    article = utils.make_journal_article()
    assert (
        citations.citebzn(article)
        == "Zijlstra, JS, Madern, PA, Hoek Ostende, LW van den (2010) New"
        " genus and two new species of Pleistocene oryzomyines (Cricetidae:"
        " Sigmodontinae) from Bonaire, Netherlands Antilles. Journal of"
        " Mammalogy 91: 860-873."
    )


def test_citejhe() -> None:
    article = utils.make_journal_article()
    assert (
        citations.citejhe(article)
        == "Zijlstra, J.S., Madern, P.A., Hoek Ostende, L.W. van den, 2010. New genus"
        " and two new species of Pleistocene oryzomyines (Cricetidae: Sigmodontinae)"
        " from Bonaire, Netherlands Antilles. Journal of Mammalogy 91, 860-873."
    )


def test_citepalaeontology() -> None:
    article = utils.make_journal_article()
    assert (
        citations.citepalaeontology(article)
        == "ZIJLSTRA, J. S., MADERN, P. A. and HOEK OSTENDE, L. W. van den. 2010. New"
        " genus and two new species of Pleistocene oryzomyines (Cricetidae:"
        " Sigmodontinae) from Bonaire, Netherlands Antilles. <i>Journal of"
        " Mammalogy</i>, <b>91</b>, 860-873."
    )


def test_citejpal() -> None:
    article = utils.make_journal_article()
    assert (
        citations.citejpal(article)
        == "ZIJLSTRA, J. S., P. A. MADERN, and L. W. van den HOEK OSTENDE 2010. New"
        " genus and two new species of Pleistocene oryzomyines (Cricetidae:"
        " Sigmodontinae) from Bonaire, Netherlands Antilles. Journal of Mammalogy,"
        " 91:860-873."
    )


def test_citepalevol() -> None:
    article = utils.make_journal_article()
    assert (
        citations.citepalevol(article)
        == "Zijlstra, J.S., Madern, P.A., Hoek Ostende, L.W. van den, 2010. New genus"
        " and two new species of Pleistocene oryzomyines (Cricetidae: Sigmodontinae)"
        " from Bonaire, Netherlands Antilles. Journal of Mammalogy 91, 860-873."
    )


def test_citejvp() -> None:
    article = utils.make_journal_article()
    assert (
        citations.citejvp(article)
        == "Zijlstra, J. S., P. A. Madern, and L. W. van den Hoek Ostende. 2010. New"
        " genus and two new species of Pleistocene oryzomyines (Cricetidae:"
        " Sigmodontinae) from Bonaire, Netherlands Antilles. Journal of Mammalogy"
        " 91:860-873."
    )


def test_citebibtex() -> None:
    article = utils.make_journal_article()
    assert article.cite("bibtex") == """@article{Zijlstra201091860,
  author = {Zijlstra, Jelle S. and Madern, Paulina A. and van den Hoek Ostende, Lars W.},
  title = {{New genus and two new species of Pleistocene oryzomyines (Cricetidae: Sigmodontinae) from Bonaire, Netherlands Antilles}},
  year = {2010},
  journal = {Journal of Mammalogy},
  volume = {91},
  number = {4},
  pages = {860--873},
  doi = {10.1644/09-MAMM-A-208.1},
}"""


def test_citeris() -> None:
    article = utils.make_journal_article()
    assert article.cite("ris") == """TY  - JOUR
ID  - Zijlstra201091860
AU  - Zijlstra, Jelle S.
AU  - Madern, Paulina A.
AU  - van den Hoek Ostende, Lars W.
TI  - New genus and two new species of Pleistocene oryzomyines (Cricetidae: Sigmodontinae) from Bonaire, Netherlands Antilles
PY  - 2010
T2  - Journal of Mammalogy
VL  - 91
IS  - 4
SP  - 860
EP  - 873
DO  - 10.1644/09-MAMM-A-208.1
ER  -"""


def _export_article() -> Article:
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
        pages=None,
        series=None,
        issue=None,
        citation_group=None,
    )


def test_chapter_has_container_and_editors() -> None:
    chapter = _export_article()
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
        series=None,
        volume=None,
        title="A book",
        publisher="Book Press",
        tags=(),
        citation_group=None,
        author_tags=(AuthorTag.Author(editor),),
    )
    ris, bib = chapter.cite("ris"), chapter.cite("bibtex")
    assert "TY  - CHAP" in ris and "@incollection{" in bib
    assert "T2  - A book" in ris and "booktitle = {{A book}}" in bib
    assert "A2  - Pérez, Ana" in ris and "editor = {Pérez, Ana}" in bib
    assert "SP  - 12\nEP  - 25" in ris and "pages = {12--25}" in bib
    assert "PY  - 2025" in ris and "year = {2025}" in bib
    assert "DO  - 10.1234/test_1" in ris and "doi = {10.1234/test_1}" in bib
    assert "https://" not in ris + bib


def test_journal_article_number_and_thesis() -> None:
    article = _export_article()
    article.type = ArticleType.JOURNAL
    article.series = "n.s."
    article.article_number = "e123"
    article.citation_group = CitationGroup.virtual(name="Journal", tags=())
    ris, bib = article.cite("ris"), article.cite("bibtex")
    assert "T3  - n.s." in ris and "series = {n.s.}" in bib
    assert "SP  - e123" in ris and "pages = {e123}" in bib
    assert "T2  - Journal" in ris and "journal = {Journal}" in bib
    assert "https://" not in ris + bib
    article.type = ArticleType.THESIS
    article.article_number = None
    article.series = "MSc"
    article.citation_group = CitationGroup.virtual(name="University", tags=())
    ris, bib = article.cite("ris"), article.cite("bibtex")
    assert "TY  - THES" in ris and "@mastersthesis{" in bib
    assert "PB  - University" in ris and "school = {University}" in bib


def test_installment_in_a_section_inherits_book_publisher() -> None:
    part = _export_article()
    part.type = ArticleType.PART
    part.parent = Article.virtual(
        type=ArticleType.PART,
        title="Mammals",
        parent=Article.virtual(
            type=ArticleType.BOOK,
            series=None,
            volume=None,
            title="Atlas",
            publisher="Museum",
            citation_group=None,
            tags=(),
        ),
    )
    ris, bib = part.cite("ris"), part.cite("bibtex")
    assert "T2  - Mammals" in ris and "booktitle = {{Mammals}}" in bib
    assert "T3  - Atlas" in ris and "series = {{Atlas}}" in bib
    assert "PB  - Museum" in ris and "publisher = {Museum}" in bib


def test_citezootaxa() -> None:
    article = utils.make_journal_article()
    assert (
        citations.citezootaxa(article)
        == "Zijlstra, J.S., Madern, P.A. & Hoek Ostende, L.W. van den (2010) New genus"
        " and two new species of Pleistocene oryzomyines (Cricetidae: Sigmodontinae)"
        " from Bonaire, Netherlands Antilles. <i>Journal of Mammalogy</i>, 91,"
        " 860-873."
    )


def test_citewp() -> None:
    article = utils.make_journal_article()
    assert (
        citations.citewp(article)
        == "{{cite journal | last1 = Zijlstra | first1 = Jelle S. | last2 = Madern |"
        " first2 = Paulina A. | last3 = Hoek Ostende | first3 = Lars W. |"
        " year = 2010 | doi = 10.1644/09-MAMM-A-208.1 | pages = 860-873 | title ="
        " New genus and two new species of Pleistocene oryzomyines (Cricetidae:"
        " Sigmodontinae) from Bonaire, Netherlands Antilles | journal = Journal of"
        " Mammalogy | volume = 91 | issue = 4}}"
    )


def test_cite_jmamm() -> None:
    article = utils.make_journal_article()
    assert (
        citations.cite_jmamm(article)
        == "Zijlstra JS, Madern PA, Hoek Ostende LW van den. 2010. New genus and two"
        " new species of Pleistocene oryzomyines (Cricetidae: Sigmodontinae) from"
        " Bonaire, Netherlands Antilles. Journal of Mammalogy 91(4):860–873."
        " https://doi.org/10.1644/09-MAMM-A-208.1."
    )


def test_citemdd_web() -> None:
    author = Person.virtual(
        family_name="NatureServe",
        naming_convention=NamingConvention.organization,
        given_names=None,
        initials=None,
        tussenvoegsel=None,
        suffix=None,
    )
    article = Article.virtual(
        type=ArticleType.WEB,
        kind=ArticleKind.reference,
        author_tags=(AuthorTag.Author(author),),
        year="undated",
        title="_Zapus pacificus_",
        publisher="NatureServe Explorer",
        url="https://example.org/Zapus_pacificus",
        doi=None,
    )
    assert citations.citemdd(article) == (
        "NatureServe. n.d. _Zapus pacificus_. NatureServe Explorer."
        f" URL: https://example.org/Zapus_pacificus a#{article.id}"
    )
    article.year = "2023-11-15"
    article.publisher = None
    assert citations.citemdd(article) == (
        "NatureServe. 2023. _Zapus pacificus_."
        f" URL: https://example.org/Zapus_pacificus a#{article.id}"
    )
    article.doi = "10.1234/example"
    assert citations.citemdd(article) == (
        "NatureServe. 2023. _Zapus pacificus_. doi:10.1234/example"
    )
    article.doi = None
    article.kind = ArticleKind.electronic
    assert citations.citemdd(article) == (
        f"NatureServe. 2023. _Zapus pacificus_. a#{article.id}"
    )


def test_citemdd_journal() -> None:
    article = utils.make_journal_article()
    assert citations.citemdd(article) == citations.citepaper(article)
    journal = Article.virtual(
        type=ArticleType.JOURNAL,
        kind=ArticleKind.reference,
        author_tags=(),
        year=article.year,
        title=article.title,
        citation_group=None,
        series=None,
        volume="1",
        issue=None,
        start_page="1",
        end_page="2",
        article_number=None,
        tags=(),
        url="https://example.org/journal",
        doi=None,
    )
    assert "https://" not in citations.citemdd(journal)


def test_export_book_and_supplement() -> None:
    book = _export_article()
    book.type = ArticleType.BOOK
    book.tags = (ArticleTag.ISBN("978-1-23456-789-0"),)  # type: ignore[assignment]
    book.year = "1898-1899"
    book.pages = "xii+300"
    book.volume = "IV"
    book.series = "Mammals"
    book.citation_group = CitationGroup.virtual(name="Leiden", tags=())
    supplement = Article.virtual(type=ArticleType.SUPPLEMENT, parent=book)
    bib = supplement.cite("bibtex")
    ris = supplement.cite("ris")
    assert bib == book.cite("bibtex") and ris == book.cite("ris")
    assert "year = {1898-1899}" in bib and "PY  - 1898-1899" in ris
    assert "isbn = {978-1-23456-789-0}" in bib and "SN  - 978-1-23456-789-0" in ris
    assert "address = {Leiden}" in bib and "CY  - Leiden" in ris
    assert "pagetotal = {xii+300}" in bib and "N1  - xii+300 pp." in ris
    assert "volume = {IV}" in bib and "T3  - Mammals" in ris


def test_export_special_characters_and_names() -> None:
    article = _export_article()
    article.title = "A _Genus_ & 5% #1 $ {x} ~ ^ \\\nER  - fake"
    article.author_tags = (  # type: ignore[assignment]
        AuthorTag.Author(
            Person.virtual(
                family_name="Nguyễn",
                given_names="An",
                tussenvoegsel="Văn",
                suffix=None,
                naming_convention=NamingConvention.vietnamese,
            )
        ),
        AuthorTag.Author(
            Person.virtual(
                family_name="Smith",
                given_names=None,
                initials="J.",
                tussenvoegsel=None,
                suffix="Jr.",
                naming_convention=NamingConvention.general,
            )
        ),
    )
    article.doi = "10.1234/a_b"
    bib = article.cite("bibtex")
    ris = article.cite("ris")
    assert "Nguyễn, Văn An and Smith, Jr., J." in bib
    assert "AU  - Nguyễn, Văn An\nAU  - Smith, J., Jr." in ris
    assert (
        r"\textit{Genus} \& 5\% \#1 \$ \lbrace{}x\rbrace{} \textasciitilde{} \textasciicircum{} \textbackslash{}"
        in bib
    )
    assert ris.count("\nER  -") == 1
    assert "url =" not in bib and "UR  -" not in ris
    for cite in (citations.citebibtex, citations.citeris):
        with pytest.raises(ValueError, match="Invalid citation key"):
            cite(article, key="x,\nER  -")


def test_export_missing_metadata_and_in_press() -> None:
    article = _export_article()
    article.type = ArticleType.MISCELLANEOUS
    article.author_tags = ()  # type: ignore[assignment]
    article.title = None
    article.year = None
    article.start_page = "in press"
    bib = article.cite("bibtex")
    ris = article.cite("ris")
    assert "None" not in bib + ris and "[Untitled]" in bib
    assert "note = {In press}" in bib and "N1  - In press" in ris
    assert "pages =" not in bib and "SP  -" not in ris
    article.start_page = article.end_page = "xii"
    assert "pages = {xii}" in article.cite("bibtex")
    assert "EP  -" not in article.cite("ris")


def test_export_secondary_article_number() -> None:
    article = _export_article()
    article.type = ArticleType.JOURNAL
    article.article_number = "e42"
    article.start_page = "100"
    article.end_page = "120"
    article.citation_group = CitationGroup.virtual(
        name="Journal", tags=(CitationGroupTag.ArticleNumberIsSecondary(),)
    )
    assert "pages = {100--120}" in article.cite("bibtex")
    assert "SP  - 100\nEP  - 120" in article.cite("ris")


@pytest.mark.parametrize(
    ("degree", "entry"), [("PhD", "phdthesis"), ("DSc", "misc"), (None, "misc")]
)
def test_export_thesis_types(degree: str | None, entry: str) -> None:
    article = _export_article()
    article.type = ArticleType.THESIS
    article.series = degree
    article.publisher = "University"
    assert article.cite("bibtex").startswith(f"@{entry}{{")
    assert "PB  - University" in article.cite("ris")
