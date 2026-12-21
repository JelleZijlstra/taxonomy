"""Release files for the works cited in MDD taxonomy and distribution notes."""

import csv
from collections import Counter
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path

from taxonomy.db.models import Article
from taxonomy.db.models.article.citations import author_year_key, citebibtex, citeris


@dataclass(frozen=True)
class Citation:
    mdd_id: str
    scientific_name: str
    citation_type: str
    article: Article


def _suffix(number: int) -> str:
    """One-based alphabetic suffixes: a, b, ..., z, aa, ab, ..."""
    letters = ""
    while number:
        number, remainder = divmod(number - 1, 26)
        letters = chr(ord("a") + remainder) + letters
    return letters


def _citation_keys(works: Mapping[int, Article]) -> dict[int, str]:
    # Allocate in Article ID order so sheet order and citation frequency don't
    # influence suffixes. Reserve unsuffixed keys even for case-insensitive readers.
    bases = {aid: author_year_key(works[aid]) for aid in sorted(works)}
    counts = Counter(base.lower() for base in bases.values())
    used = set(counts)
    next_suffix: Counter[str] = Counter()
    keys = {}
    for aid, base in bases.items():
        group = base.lower()
        key = base
        if counts[group] > 1:
            while key.lower() in used:
                next_suffix[group] += 1
                key = base + _suffix(next_suffix[group])
            used.add(key.lower())
        keys[aid] = key
    return keys


def write_bibliography(directory: Path, citations: Iterable[Citation]) -> None:
    """Write one entry per Article and one mapping per citation occurrence."""
    directory.mkdir(parents=True, exist_ok=True)
    links = list(citations)
    works = {link.article.id: link.article for link in links}
    keys = _citation_keys(works)
    ris_path = directory / "MDD_Bibliography.ris"
    bib_path = directory / "MDD_Bibliography.bib"
    csv_path = directory / "MDD_SpeciesReferences.csv"
    ris_path.write_text(
        "\n\n".join(citeris(works[aid], key=key) for aid, key in keys.items()) + "\n",
        encoding="utf-8",
        newline="\r\n",
    )
    bib_path.write_text(
        "\n\n".join(citebibtex(works[aid], key=key) for aid, key in keys.items())
        + "\n",
        encoding="utf-8",
    )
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
                keys[link.article.id],
            ])
    print(
        f"Wrote {len(works)} works and {len(links)} citation links to {ris_path}, {bib_path}, and {csv_path}"
    )
