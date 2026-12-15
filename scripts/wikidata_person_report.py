"""Export read-only Person/Wikidata comparisons as non-executable JSONL evidence.

Example: CLIRM_READONLY=1 python -m scripts.wikidata_person_report --limit 10
The taxonomy database is read-only. External API responses use the separate URL
cache. No tags, identifiers, dates, or other Person fields are changed.
"""

import argparse
import datetime
import json
import os
import sys
from collections import Counter
from pathlib import Path


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--output", type=Path, default=Path("recs/manifests/wikidata_people.jsonl")
    )
    parser.add_argument(
        "--person-id",
        type=int,
        action="append",
        help="Select a canonical Person or one of its aliases; repeatable",
    )
    parser.add_argument(
        "--limit", type=int, help="Maximum canonical identities to fetch"
    )
    args = parser.parse_args()
    if args.limit is not None and args.limit < 1:
        parser.error("--limit must be positive")

    # Set before importing models/initializing clirm, even if the shell is writable.
    os.environ["CLIRM_READONLY"] = "1"
    from taxonomy.db.models import Person
    from taxonomy.db.models.person.wikidata import report_people

    generated_at = datetime.datetime.now(tz=datetime.UTC).isoformat()
    try:
        rows = report_people(
            Person.select_valid(),
            person_ids=set(args.person_id) if args.person_id else None,
            limit=args.limit,
        )
    except ValueError as exc:
        parser.error(str(exc))
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("w") as output:
        for row in rows:
            output.write(
                json.dumps(
                    {
                        "schema_version": 1,
                        "generated_at": generated_at,
                        "scope": {"person_ids": args.person_id, "limit": args.limit},
                        **row,
                    },
                    ensure_ascii=False,
                )
                + "\n"
            )
    counts = Counter(row["status"] for row in rows)
    print(
        f"Wrote {len(rows)} identities to {args.output}: {dict(counts)}",
        file=sys.stderr,
    )
    if counts["error"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
