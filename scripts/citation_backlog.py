"""Report the original-citation backlog without changing taxonomy data.

Run from the repository root: python -m scripts.citation_backlog
Use --taxon Chiroptera for a subtree, --by-year for individual years, --top 0
for all groups/items, and --csv PATH for the individual missing-citation Names.
By default this is offline. --resolve-bhl fetches uncached page/part metadata
and may update the external URL cache, but never the taxonomy database.
"""

import argparse
import csv
import json
import sqlite3
from collections import Counter, defaultdict
from collections.abc import Iterable, Sequence
from dataclasses import asdict, dataclass
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit

import httpx
from clirm import readonly

from taxonomy import urlparse
from taxonomy.config import get_options
from taxonomy.db.constants import ArticleType
from taxonomy.db.models import Name, Taxon
from taxonomy.db.models.citation_group import CitationGroupTag
from taxonomy.db.models.item_file import ItemFile, ItemFileTag
from taxonomy.db.models.name import TypeTag
from taxonomy.db.models.name.page import check_page, parse_page_text
from taxonomy.db.url_cache import CacheDomain


def domain(url: str) -> str:
    try:
        parsed = urlsplit(url)
        if parsed.scheme not in {"http", "https"} or not parsed.hostname:
            return "(invalid URL)"
        return parsed.hostname.lower().removeprefix("www.")
    except ValueError:
        return "(invalid URL)"


def parse_bhl_url(url: str) -> urlparse.BhlUrl | None:
    if domain(url) != "biodiversitylibrary.org":
        return None
    split = urlsplit(url)
    parsed = urlparse.parse_url(
        urlunsplit(
            ("https", "www.biodiversitylibrary.org", split.path.rstrip("/"), "", "")
        )
    )
    return parsed if isinstance(parsed, urlparse.BhlUrl) else None


class ItemResolver:
    """Resolve item IDs without silently fetching or treating titles as items."""

    def __init__(
        self, cache: sqlite3.Connection | None, *, fetch: bool = False
    ) -> None:
        self.cache = cache
        self.fetch = fetch
        self.results: dict[str, int | None] = {}
        self.failures: Counter[str] = Counter()

    def resolve(self, url: str) -> int | None:
        parsed = parse_bhl_url(url)
        if isinstance(parsed, urlparse.BhlItem):
            return parsed.item_id
        if not isinstance(parsed, (urlparse.BhlPage, urlparse.BhlPart)):
            return None
        key = str(parsed)
        if key in self.results:
            return self.results[key]
        if isinstance(parsed, urlparse.BhlPage):
            cache_domain, identifier = CacheDomain.bhl_page, parsed.page_id
        else:
            cache_domain, identifier = CacheDomain.bhl_part, parsed.part_id
        item_id = None
        try:
            row = (
                self.cache.execute(
                    "SELECT content FROM url_cache WHERE domain = ? AND key = ?",
                    (cache_domain.value, str(identifier)),
                ).fetchone()
                if self.cache is not None
                else None
            )
            if row is not None:
                data = json.loads(row[0])
                if data["Status"] == "ok" and data["Result"]:
                    item_id = int(data["Result"][0]["ItemID"])
        except ValueError, KeyError, TypeError, IndexError:
            self.failures["invalid cached response"] += 1
        if item_id is None and self.fetch:
            from taxonomy.apis import bhl

            try:
                item_id = bhl.get_bhl_item_from_url(key)
            except httpx.HTTPError, ValueError, KeyError, TypeError, IndexError:
                self.failures["BHL lookup failed"] += 1
        if item_id is not None and item_id <= 0:
            item_id = None
        self.results[key] = item_id
        return item_id


def page_quality(text: str | None) -> str:
    if not text or not text.strip():
        return "missing"
    checker = check_page(text)
    diagnostics = []
    while True:
        try:
            diagnostics.append(next(checker))
        except StopIteration as exc:
            normalized = exc.value
            break
    if diagnostics:
        return "invalid or incompletely parsed"
    if normalized != text:
        return "noncanonical formatting"
    if any(page.is_raw for page in parse_page_text(text)):
        return "raw locator (not necessarily erroneous)"
    return "valid syntax (not verified against source)"


@dataclass(frozen=True)
class Record:
    name_id: int
    name: str
    year: int | None
    year_text: str
    citation_group: str
    nomenclature_status: str
    has_original: bool
    has_verbatim: bool
    has_structured: bool
    authority_urls: tuple[str, ...]
    bhl_urls: tuple[str, ...]
    item_ids: tuple[int, ...]
    unresolved_bhl_urls: tuple[str, ...]
    bhl_search_pool: str
    page_described: str
    page_quality: str
    verbatim_citation: str


def record_from_name(name: Name, resolver: ItemResolver) -> Record:
    urls = tuple(
        sorted(
            {
                tag.url
                for tag in name.type_tags
                if isinstance(tag, TypeTag.AuthorityPageLink)
            }
        )
    )
    bhl_urls = tuple(url for url in urls if domain(url) == "biodiversitylibrary.org")
    resolved = (
        {url: resolver.resolve(url) for url in bhl_urls}
        if name.original_citation is None
        else {}
    )
    cg = name.get_citation_group()
    year = name.valid_numeric_year()
    pool = ""
    if (
        name.original_citation is None
        and not urls
        and cg is not None
        and cg.type == ArticleType.JOURNAL
        and year is not None
        and cg.should_have_bhl_link_in_year(year)
    ):
        bounds = cg.get_tag(CitationGroupTag.BHLYearRange)
        pool = (
            "bounded year range"
            if bounds and bounds.start and bounds.end
            else "open or unspecified year range"
        )
    return Record(
        name_id=name.id,
        name=name.corrected_original_name or name.original_name or name.root_name,
        year=year,
        year_text=name.year or "",
        citation_group=f"{cg.name} [CG {cg.id}]" if cg else "(no citation group)",
        nomenclature_status=name.nomenclature_status.name,
        has_original=name.original_citation is not None,
        has_verbatim=bool(name.verbatim_citation and name.verbatim_citation.strip()),
        has_structured=name.has_type_tag(TypeTag.StructuredVerbatimCitation),
        authority_urls=urls,
        bhl_urls=bhl_urls,
        item_ids=tuple(
            sorted({item for item in resolved.values() if item is not None})
        ),
        unresolved_bhl_urls=tuple(
            url for url, item in resolved.items() if item is None
        ),
        bhl_search_pool=pool,
        page_described=name.page_described or "",
        page_quality=page_quality(name.page_described),
        verbatim_citation=name.verbatim_citation or "",
    )


def print_count(label: str, count: int, total: int) -> None:
    percentage = f"{count / total:.1%}" if total else "n/a"
    print(f"  {label}: {count:,} / {total:,} ({percentage})")


def print_counter(title: str, counts: Counter[str], top: int = 0) -> None:
    print(f"\n{title}")
    ordered = sorted(counts.items(), key=lambda pair: (-pair[1], pair[0]))
    for label, count in ordered[: top or None]:
        print(f"  {count:>8,}  {label}")
    if top and len(ordered) > top:
        print(f"  ... {len(ordered) - top:,} more; use --top 0 for all")


def print_distribution(
    title: str,
    groups: dict[str, list[Record]],
    *,
    top: int = 0,
    chronological: bool = False,
) -> None:
    print(f"\n{title}")
    print("       All   Missing      APL   BHL pool  No verbatim  Group")
    ordered = sorted(
        groups,
        key=(
            (lambda key: (key.startswith("("), key))
            if chronological
            else (lambda key: (-sum(not r.has_original for r in groups[key]), key))
        ),
    )
    for key in ordered[: top or None]:
        records = groups[key]
        missing = [r for r in records if not r.has_original]
        print(
            f"  {len(records):>8,} {len(missing):>9,}"
            f" {sum(bool(r.authority_urls) for r in missing):>8,}"
            f" {sum(bool(r.bhl_search_pool) for r in missing):>10,}"
            f" {sum(not r.has_verbatim for r in missing):>12,}  {key}"
        )
    if top and len(ordered) > top:
        print(f"  ... {len(ordered) - top:,} more; use --top 0 for all")


def print_report(
    records: Sequence[Record],
    item_files: dict[int, list[str]],
    *,
    scope: str,
    top: int,
    by_year: bool,
) -> None:
    missing = [r for r in records if not r.has_original]
    linked = [r for r in missing if r.authority_urls]
    bhl_linked = [r for r in missing if r.bhl_urls]
    pool = [r for r in missing if r.bhl_search_pool]
    items: Counter[int] = Counter(item for r in missing for item in r.item_ids)
    unresolved = {url for r in missing for url in r.unresolved_bhl_urls}
    print(f"Citation backlog: {scope}")
    print(
        "Scope excludes removed/redirect Names; includes synonyms and unavailable names."
    )
    print_count("Missing original_citation", len(missing), len(records))
    print_count("With AuthorityPageLink", len(linked), len(missing))
    print_count("Without AuthorityPageLink", len(missing) - len(linked), len(missing))
    print_count("With BHL AuthorityPageLink", len(bhl_linked), len(missing))
    print_count(
        "Missing both original_citation and verbatim_citation",
        sum(not r.has_verbatim for r in missing),
        len(missing),
    )
    print_count(
        "Of these, also no StructuredVerbatimCitation",
        sum(not r.has_verbatim and not r.has_structured for r in missing),
        sum(not r.has_verbatim for r in missing),
    )
    print(
        "  Missing verbatim text does not imply no retrieval lead: links/structured citations may remain."
    )
    print_counter(
        "AuthorityPageLink domains (distinct Names per domain; may overlap)",
        Counter(
            host for r in linked for host in {domain(url) for url in r.authority_urls}
        ),
    )
    print("\nBHL items implicated by AuthorityPageLinks")
    qualifier = " (lower bound)" if unresolved else ""
    print(f"  Distinct resolved items: {len(items):,}{qualifier}")
    print(f"  Distinct unresolved BHL URLs: {len(unresolved):,}")
    print_count(
        "BHL-linked Names with all links resolved",
        sum(not r.unresolved_bhl_urls for r in bhl_linked),
        len(bhl_linked),
    )
    print(
        f"  Resolved items already represented by ItemFiles: {len(set(items) & item_files.keys()):,}"
    )
    print_count(
        "Names pointing to an existing ItemFile",
        sum(bool(set(r.item_ids) & item_files.keys()) for r in missing),
        len(missing),
    )
    print_counter(
        "Items with most missing citations (Names per item; may overlap)",
        Counter(
            {
                f"https://www.biodiversitylibrary.org/item/{item}"
                + (
                    f"  [{'; '.join(item_files[item])}]" if item in item_files else ""
                ): count
                for item, count in items.items()
            }
        ),
        top,
    )
    print("\nUnlinked journal Names potentially covered by BHL")
    print_count("BHL journal/year search pool", len(pool), len(missing) - len(linked))
    print(
        "  Uses BHLBibliography + should_have_bhl_link_in_year; requires a usable year,"
    )
    print(
        "  not a usable page. Coverage gaps/editions are unverified, so this is a heuristic."
    )
    print_counter("Coverage confidence", Counter(r.bhl_search_pool for r in pool))
    print_counter(
        "Page data within the BHL search pool", Counter(r.page_quality for r in pool)
    )
    print(
        "  Raw/noncanonical locators are review leads, not necessarily errors; valid syntax can still be wrong."
    )
    print(
        "\nDistribution columns: APL, BHL pool, and No verbatim are subsets of Missing."
    )
    groups: dict[str, list[Record]] = defaultdict(list)
    years: dict[str, list[Record]] = defaultdict(list)
    statuses: dict[str, list[Record]] = defaultdict(list)
    for r in records:
        groups[r.citation_group].append(r)
        bucket = (
            "(unknown/invalid year)"
            if r.year is None
            else str(r.year) if by_year else f"{r.year // 10 * 10}s"
        )
        years[bucket].append(r)
        statuses[r.nomenclature_status].append(r)
    print_distribution(
        "By year" if by_year else "By decade (--by-year for individual years)",
        years,
        chronological=True,
    )
    print_distribution(
        "By citation group (ranked by missing citations)", groups, top=top
    )
    print_distribution("By nomenclatural status", statuses, top=top)


def write_csv(path: Path, records: Iterable[Record]) -> None:
    with path.open("w", encoding="utf-8", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=list(Record.__dataclass_fields__))
        writer.writeheader()
        for record in records:
            if record.has_original:
                continue
            row = asdict(record)
            for key, value in row.items():
                if isinstance(value, tuple):
                    row[key] = " | ".join(map(str, value))
            writer.writerow(row)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--taxon", help="Exact valid_name of a Taxon; default: all Names"
    )
    parser.add_argument(
        "--top", type=int, default=20, help="Group/item rows to show; 0 = all"
    )
    parser.add_argument("--by-year", action="store_true")
    parser.add_argument("--csv", type=Path, help="Export all missing-citation Names")
    parser.add_argument(
        "--resolve-bhl",
        action="store_true",
        help="Fetch uncached BHL page/part mappings (may update URL cache)",
    )
    args = parser.parse_args()
    if args.top < 0:
        parser.error("--top must be nonnegative")
    with readonly():
        names: Iterable[Name]
        if args.taxon:
            taxa = list(Taxon.select_valid().filter(Taxon.valid_name == args.taxon))
            if len(taxa) != 1:
                parser.error(
                    f"Expected one Taxon named {args.taxon!r}; found {len(taxa)}"
                )
            names = (name for name in taxa[0].all_names_lazy() if not name.is_invalid())
        else:
            names = Name.select_valid()
        cache_path = get_options().urlcache_filename
        cache = (
            sqlite3.connect(f"{cache_path.resolve().as_uri()}?mode=ro", uri=True)
            if cache_path.is_file()
            else None
        )
        resolver = ItemResolver(cache, fetch=args.resolve_bhl)
        try:
            records = [record_from_name(name, resolver) for name in names]
            item_files: dict[int, list[str]] = defaultdict(list)
            for item_file in ItemFile.select_valid():
                urls = {item_file.url} | {
                    tag.url
                    for tag in item_file.tags
                    if isinstance(tag, ItemFileTag.IFAlternativeUrl)
                }
                for item_id in {resolver.resolve(url) for url in urls if url} - {None}:
                    if item_id is not None:
                        item_files[item_id].append(
                            f"IF {item_file.id}: {item_file.filename}"
                        )
            print_report(
                records,
                item_files,
                scope=args.taxon or "all Names",
                top=args.top,
                by_year=args.by_year,
            )
            print(
                "\nBHL resolution: "
                + (
                    "cache plus requested API lookups"
                    if args.resolve_bhl
                    else "offline, existing URL cache only; --resolve-bhl fetches missing page/part mappings"
                )
            )
            if resolver.failures:
                print_counter("Resolution diagnostics", resolver.failures)
            if args.csv:
                write_csv(args.csv, records)
                print(f"\nMissing-citation Names exported to {args.csv}")
        finally:
            if cache is not None:
                cache.close()


if __name__ == "__main__":
    main()
