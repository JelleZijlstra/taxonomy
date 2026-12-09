"""Compare original citations for today's valid living and recently extinct mammals.

Run with the archived name.csv from Hesperomys 23.2.0, the first release
(https://doi.org/10.5281/zenodo.7654755):

    CLIRM_READONLY=1 python -m scripts.mammal_citation_changes name.csv > changes.csv
"""

import argparse
import csv
import re
import sys
from collections import Counter
from collections.abc import Iterator
from pathlib import Path
from typing import TextIO
from urllib.parse import urlsplit

from taxonomy.db.constants import AgeClass, ArticleKind, Rank, Status
from taxonomy.db.models import Article, Taxon

ARCHIVE_FIELDS = {
    "id",
    "year",
    "page_described",
    "original_citation",
    "original_citation_link",
}
REPORT_FIELDS = (
    "species",
    "order",
    "age_class",
    "name_id",
    "name_url",
    "original_name",
    "archived_article_id",
    "archived_citation_url",
    "archived_citation",
    "archived_name_date",
    "archived_page_described",
    "current_article_id",
    "current_citation_url",
    "current_citation",
    "current_name_date",
    "current_page_described",
)


def current_mammal_species() -> Iterator[Taxon]:
    species = Taxon.select_valid().filter(
        Taxon.age.is_in((AgeClass.extant, AgeClass.recently_extinct)),
        Taxon.rank == Rank.species,
    )
    for taxon in species:
        mammal_class = taxon.get_derived_field("class_")
        if (
            mammal_class is not None
            and mammal_class.valid_name == "Mammalia"
            and taxon.base_name.status is Status.valid
        ):
            yield taxon


def read_archive(path: Path, name_ids: set[int]) -> dict[int, dict[str, str]]:
    names: dict[int, dict[str, str]] = {}
    with path.open(encoding="utf-8-sig", newline="") as file:
        reader = csv.DictReader(file, escapechar="\\")
        if missing := ARCHIVE_FIELDS.difference(reader.fieldnames or ()):
            raise ValueError(f"{path} is missing columns {', '.join(sorted(missing))}")
        for row in reader:
            name_id = int(row["id"])
            if name_id in name_ids:
                if name_id in names:
                    raise ValueError(f"{path} contains duplicate Name ID {name_id}")
                names[name_id] = row
    return names


def archived_article_id(link: str) -> int:
    match = re.fullmatch(r"/a/([0-9]+)/?", urlsplit(link).path)
    if match is None:
        raise ValueError(f"Invalid archived Article URL {link!r}")
    return int(match[1])


def resolve_article_id(article_id: int, redirects: dict[int, int]) -> int:
    seen: set[int] = set()
    while article_id in redirects:
        if article_id in seen:
            raise ValueError(f"Redirect cycle for Article {article_id}")
        seen.add(article_id)
        article_id = redirects[article_id]
    return article_id


def write_report(archive: Path, output: TextIO) -> Counter[str]:
    species = sorted(current_mammal_species(), key=lambda taxon: taxon.valid_name)
    archived_names = read_archive(archive, {taxon.base_name.id for taxon in species})
    # Follow merges. Alternative versions remain separate Article records.
    redirects = {
        article.id: article.parent.id
        for article in Article.select().filter(Article.kind == ArticleKind.redirect)
        if article.parent is not None
    }
    counts: Counter[str] = Counter()
    writer = csv.writer(output, lineterminator="\n")
    writer.writerow(REPORT_FIELDS)
    for taxon in species:
        name = taxon.base_name
        archived = archived_names.get(name.id)
        if archived is None:
            counts["Name absent from archive"] += 1
            continue
        article = name.original_citation
        old_link = archived["original_citation_link"]
        if not old_link or article is None:
            counts["Missing citation in at least one snapshot"] += 1
            continue
        old_id = archived_article_id(old_link)
        if old_id == article.id:
            counts["Same Article"] += 1
            continue
        if resolve_article_id(old_id, redirects) == resolve_article_id(
            article.id, redirects
        ):
            counts["Same Article after resolving redirects"] += 1
            continue
        order = taxon.get_derived_field("order")
        writer.writerow(
            (
                taxon.valid_name,
                order.valid_name if order is not None else "",
                taxon.age.name,
                name.id,
                name.get_absolute_url(),
                name.original_name or "",
                old_id,
                old_link,
                archived["original_citation"],
                archived["year"],
                archived["page_described"],
                article.id,
                article.get_absolute_url(),
                article.cite("paper"),
                name.year or "",
                name.page_described or "",
            )
        )
        counts["Changed Article"] += 1
    return counts


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("archive", type=Path, help="Path to the archived name.csv")
    args = parser.parse_args()
    try:
        counts = write_report(args.archive.expanduser(), sys.stdout)
    except (OSError, ValueError, csv.Error) as exc:
        parser.exit(1, f"{exc}\n")

    print(
        f"Compared {counts.total():,} species against {args.archive}", file=sys.stderr
    )
    for label, count in counts.most_common():
        print(f"{count:>6,}  {label}", file=sys.stderr)


if __name__ == "__main__":
    main()
