"""Release files for the works cited in MDD taxonomy and distribution notes."""

import csv
import re
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path

from taxonomy.db.constants import ArticleKind, ArticleType, NamingConvention
from taxonomy.db.models import Article, Person
from taxonomy.db.models.article import ArticleTag


@dataclass(frozen=True)
class Citation:
    mdd_id: str
    scientific_name: str
    citation_type: str
    article: Article


def _key(article: Article) -> str:
    # Author-year keys can collide and change as the catalogue is corrected.
    return f"Hesperomys{article.id}"


def _tex(text: str) -> str:
    return re.sub(r"([&%$#_{}])", r"\\\1", text)


def _title(article: Article, *, bibtex: bool) -> str:
    text = article.get_title().replace(r"\.", ".")
    # Hesperomys marks italic runs with underscores.
    if not bibtex:
        return re.sub(r"_([^_]+)_", r"\1", text)
    parts = re.split(r"_([^_]+)_", text)
    title = "".join(
        r"\textit{" + _tex(part) + "}" if i % 2 else _tex(part)
        for i, part in enumerate(parts)
    )
    return "{" + title + "}"  # Protect capitalization, including genus names.


def _name(person: Person, *, bibtex: bool) -> str:
    family = person.family_name
    if person.naming_convention is NamingConvention.organization:
        return "{" + _tex(family) + "}" if bibtex else family + ","
    given = person.given_names or person.initials or ""
    if person.tussenvoegsel:
        if person.naming_convention is NamingConvention.vietnamese:
            given = f"{person.tussenvoegsel} {given}".strip()
        else:
            family = f"{person.tussenvoegsel} {family}"
    # BibTeX expects "family, suffix, given", RIS uses "family, given, suffix".
    suffix = person.suffix or ""
    parts = (family, suffix, given) if bibtex else (family, given, suffix)
    name = ", ".join(part for part in parts if part)
    return _tex(name) if bibtex else name


def _types(article: Article) -> tuple[str, str]:
    match article.type:
        case ArticleType.JOURNAL:
            return "JOUR", "article"
        case ArticleType.BOOK:
            return "BOOK", "book"
        case ArticleType.CHAPTER | ArticleType.PART:
            return "CHAP", "incollection"
        case ArticleType.THESIS:
            return "THES", {"PhD": "phdthesis", "MSc": "mastersthesis"}.get(
                article.series or "", "misc"
            )
        case ArticleType.WEB:
            return "ELEC", "misc"
        case _:
            return "GEN", "misc"


def _group(article: Article) -> str | None:
    return article.citation_group.get_citable_name() if article.citation_group else None


def _entry(article: Article) -> tuple[str, str]:
    """Build both records together so their field selection stays consistent."""
    ris_type, bib_type = _types(article)
    key = _key(article)
    ris = [f"TY  - {ris_type}", f"ID  - {key}"]
    bib = [f"@{bib_type}{{{key},"]

    def add(tag: str, field: str, value: str | None) -> None:
        if value:
            if tag:
                ris.append(f"{tag}  - {value}")
            if field:
                encoded = value if field in {"doi", "url"} else _tex(value)
                bib.append(f"  {field} = {{{encoded}}},")

    def people(tag: str, field: str, work: Article) -> None:
        authors = work.get_authors()
        for author in authors:
            ris.append(f"{tag}  - {_name(author, bibtex=False)}")
        if authors:
            names = " and ".join(_name(a, bibtex=True) for a in authors)
            bib.append(f"  {field} = {{{names}}},")

    def title(tag: str, field: str, work: Article) -> None:
        ris.append(f"{tag}  - {_title(work, bibtex=False)}")
        bib.append(f"  {field} = {{{_title(work, bibtex=True)}}},")

    people("AU", "author", article)
    title("TI", "title", article)
    if year := article.valid_numeric_year():
        add("PY", "year", str(year))
    else:
        add("", "year", "n.d.")
    if article.type is ArticleType.JOURNAL:
        add("T2", "journal", _group(article))
        add("T3", "series", article.series)
        add("VL", "volume", article.volume)
        add("IS", "number", article.issue)
    elif article.type is ArticleType.THESIS:
        institution = _group(article) or article.publisher
        add("PB", "school" if bib_type != "misc" else "howpublished", institution)
        add("M3", "type", article.series)
    elif article.type in {ArticleType.BOOK, ArticleType.CHAPTER, ArticleType.PART}:
        book = article
        if article.type is not ArticleType.BOOK and article.parent:
            book = article.parent
            title("T2", "booktitle", book)
            if article.type is ArticleType.CHAPTER:
                people("A2", "editor", book)
            # An installment can belong to a section of a multi-part book.
            if book.type is ArticleType.PART and book.parent:
                book = book.parent
                title("T3", "series", book)
        add("PB", "publisher", book.publisher)
        add("CY", "address", _group(book))
        add("SN", "isbn", book.get_identifier(ArticleTag.ISBN))
    else:
        add("PB", "howpublished", article.publisher)

    start = article.start_page
    if start == "in press":
        add("N1", "note", "In press")
        start = None
    start = start or article.article_number
    if start:
        add("SP", "", start)
        pages = start
        if article.end_page and article.end_page != start:
            add("EP", "", article.end_page)
            pages += "--" + article.end_page
        add("", "pages", pages)
    add("DO", "doi", article.doi)
    if (
        article.type is ArticleType.WEB
        and article.kind is ArticleKind.reference
        and not article.doi
    ):
        add("UR", "url", article.url)
    ris.append("ER  -")
    bib.append("}")
    return "\n".join(ris), "\n".join(bib)


def write_bibliography(directory: Path, citations: Iterable[Citation]) -> None:
    """Write one entry per Article and one mapping per citation occurrence."""
    directory.mkdir(parents=True, exist_ok=True)
    links = list(citations)
    works = {link.article.id: link.article for link in links}
    entries = [_entry(works[aid]) for aid in sorted(works)]
    ris_path = directory / "MDD_Bibliography.ris"
    bib_path = directory / "MDD_Bibliography.bib"
    csv_path = directory / "MDD_SpeciesReferences.csv"
    ris_path.write_text(
        "\n\n".join(ris for ris, _ in entries) + "\n", encoding="utf-8", newline="\r\n"
    )
    bib_path.write_text("\n\n".join(bib for _, bib in entries) + "\n", encoding="utf-8")
    with csv_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow([
            "mdd_id",
            "scientific_name",
            "hesperomys_id",
            "citation_type",
            "citation_key",
        ])
        for link in links:
            writer.writerow([
                link.mdd_id,
                link.scientific_name.replace("_", " "),
                link.article.id,
                link.citation_type,
                _key(link.article),
            ])
    print(
        f"Wrote {len(entries)} works and {len(links)} citation links to {ris_path}, {bib_path}, and {csv_path}"
    )
