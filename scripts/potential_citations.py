"""Record proposed original citations as JSONL without editing Names."""

import argparse
import json
from collections.abc import Sequence
from pathlib import Path

from clirm import readonly

from taxonomy.db.models import Name
from taxonomy.db.models.name.citation_match import CitationMatch
from taxonomy.shell import find_potential_citations


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path, help="Path for a new JSONL inventory")
    args = parser.parse_args()

    with readonly(), args.output.open("x", encoding="utf-8") as output:

        def report_matches(name: Name, matches: Sequence[CitationMatch]) -> None:
            row = {
                "name_id": name.id,
                "name": name.description(include_parentheses=False),
                "candidates": [
                    {
                        "article_id": match.article.id,
                        "article": match.article.name,
                        "reasons": match.reasons,
                    }
                    for match in matches
                ],
            }
            output.write(json.dumps(row, ensure_ascii=False) + "\n")

        count = find_potential_citations(fix=False, report_matches=report_matches)
    print(f"Recorded {count} Names with candidate citations in {args.output}")


if __name__ == "__main__":
    main()
