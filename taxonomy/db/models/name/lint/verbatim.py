import json
import re
from collections.abc import Iterable

import clirm
import httpx

from taxonomy import adt, urlparse
from taxonomy.apis import hathitrust
from taxonomy.db import models
from taxonomy.db.constants import ArticleType
from taxonomy.db.issn import normalize_issn
from taxonomy.db.models.article import Article, api_data, jstor_db
from taxonomy.db.models.base import LintConfig, LintResource
from taxonomy.db.models.citation_group import CitationGroup, CitationGroupTag
from taxonomy.db.models.citation_group import lint as cg_lint
from taxonomy.db.models.lint import (
    add_tag_fix,
    add_tag_issue,
    field_fix,
    field_issue,
    fields_issue,
    fixes_issue,
    replace_tag_issue,
)
from taxonomy.db.models.lint_types import LintResult
from taxonomy.db.models.name import parse_citations
from taxonomy.db.models.name.name import Name, TypeTag
from taxonomy.db.models.name.page import get_unique_page_text

from .base import LINT


@LINT.add("verbatim")
def clean_up_verbatim(nam: Name, cfg: LintConfig) -> Iterable[LintResult]:
    if nam.verbatim_citation is not None and nam.original_citation is not None:
        message = (
            f"cleaning up verbatim citation: {nam.original_citation.name},"
            f" {nam.verbatim_citation}"
        )
        data = nam._load_data()
        value: object = nam.verbatim_citation
        if "verbatim_citation" in data:
            existing = data["verbatim_citation"]
            if isinstance(existing, list):
                value = [*existing, value]
            else:
                value = [existing, value]
        data["verbatim_citation"] = value
        yield fields_issue(
            message, (nam, "data", json.dumps(data)), (nam, "verbatim_citation", None)
        )
    if nam.citation_group is not None and nam.original_citation is not None:
        message = (
            f"cleaning up citation group: {nam.original_citation.name},"
            f" {nam.citation_group}"
        )
        yield field_issue(message, nam, "citation_group", None)


@LINT.add("verbatim_to_citation_detail")
def verbatim_to_citation_detail(nam: Name, cfg: LintConfig) -> Iterable[LintResult]:
    if nam.verbatim_citation is None:
        return
    original = nam.verbatim_citation
    remaining = original
    new_tags: list[TypeTag.CitationDetail] = []  # type: ignore[name-defined]
    for whole_match, source, text in re.findall(
        r"(\[From \{([^}]+)\}: ([^\]]+)\])", remaining
    ):
        try:
            source_art = (
                Article.select().filter(Article.name == source).get().resolve_redirect()
            )
        except clirm.DoesNotExist:
            continue
        tag = TypeTag.CitationDetail(text, source_art)
        new_tags.append(tag)
        remaining = remaining.replace(whole_match, "")
    match = re.fullmatch(
        r"([^\]]+(?: \[[^\[\]\{\}]+\])?|[^{]+) \[from \{([^\}]+)\}\]", remaining
    )
    if match:
        text, source = match.groups()
        try:
            source_art = (
                Article.select().filter(Article.name == source).get().resolve_redirect()
            )
        except clirm.DoesNotExist:
            pass
        else:
            tag = TypeTag.CitationDetail(text, source_art)
            new_tags.append(tag)
            remaining = ""

    if new_tags:
        yield fixes_issue(
            f"convert verbatim citation to CitationDetail tags: {new_tags}",
            *(add_tag_fix(nam, tag, field="type_tags") for tag in new_tags),
            field_fix(nam, "verbatim_citation", remaining or None),
        )

    # if nam.verbatim_citation is not None and "{" in nam.verbatim_citation:
    #     yield f"unhandled verbatim citation: {nam.verbatim_citation}"


@LINT.add("verbatim_from_tags")
def verbatim_citation_from_tags(nam: Name, cfg: LintConfig) -> Iterable[LintResult]:
    if nam.verbatim_citation:
        return
    if not models.name.required_fields.is_desired(nam, "verbatim_citation"):
        return
    tags = list(nam.get_tags(nam.type_tags, TypeTag.CitationDetail))
    if not tags:
        return
    longest = max(tags, key=lambda tag: len(tag.text))
    message = f"setting verbatim citation from tag {longest}"
    yield field_issue(message, nam, "verbatim_citation", longest.text)


@LINT.add("structured_verbatim_citation")
def add_structured_verbatim_citation(
    nam: Name, cfg: LintConfig
) -> Iterable[LintResult]:
    """Add or update a StructuredVerbatimCitation tag based on verbatim_citation.

    Uses regex heuristics in parse_citations.py to extract series/volume/issue/pages
    from Name.verbatim_citation. Only emits/updates the tag if at least one field is
    parsed.
    """
    if nam.verbatim_citation is None:
        return
    parsed = parse_citations.parse_citation(nam.verbatim_citation)
    if not any(
        [parsed.series, parsed.volume, parsed.issue, parsed.start_page, parsed.end_page]
    ):
        return
    new_tag = TypeTag.StructuredVerbatimCitation(
        series=parsed.series,
        volume=parsed.volume,
        issue=parsed.issue,
        start_page=parsed.start_page,
        end_page=parsed.end_page,
    )
    existing = nam.get_type_tag(TypeTag.StructuredVerbatimCitation)

    if existing is None:
        msg = f"add StructuredVerbatimCitation from verbatim_citation: {new_tag}"
        yield add_tag_issue(msg, nam, new_tag, field="type_tags")
        return
    else:
        # Only re-add series if the journal supports it
        if existing.series:
            series = existing.series
        elif (
            new_tag.series
            and nam.citation_group
            and models.citation_group.lint.get_series_regex(nam.citation_group)
        ):
            series = new_tag.series
        else:
            series = None

        merged = TypeTag.StructuredVerbatimCitation(
            series=series,
            volume=existing.volume or new_tag.volume,
            issue=existing.issue or new_tag.issue,
            start_page=existing.start_page or new_tag.start_page,
            end_page=existing.end_page or new_tag.end_page,
            url=existing.url,
        )
        if merged != existing:
            msg = f"update StructuredVerbatimCitation from {existing} to {merged}"
            yield replace_tag_issue(msg, nam, existing, merged, field="type_tags")


@LINT.add("structured_verbatim_citation_fields")
def check_structured_verbatim_citation_fields(
    nam: Name, cfg: LintConfig
) -> Iterable[LintResult]:
    """Validate StructuredVerbatimCitation fields against CitationGroup rules.

    - Series/volume/issue must match the CitationGroup's regex tags when present;
      otherwise defaults are used from cg_lint.
    - If start_page and end_page are both present and numeric, end_page >= start_page.
    """
    # Find a citation group to validate against
    cg = nam.get_citation_group()
    if cg is None:
        return

    for tag in nam.get_tags(nam.type_tags, TypeTag.StructuredVerbatimCitation):
        # series
        series_regex = cg_lint.get_series_regex(cg)
        if series_regex is not None:
            if tag.series is not None and not re.fullmatch(series_regex, tag.series):
                yield f"series {tag.series!r} does not match regex {series_regex!r} for {cg}"
        elif tag.series is not None and cg.type is ArticleType.JOURNAL:
            # Only enforced for journals as per Article logic
            yield f"is in {cg}, which does not support series"

        # volume
        if tag.volume is not None:
            normalized_volume = tag.volume.replace("–", "-")
            if normalized_volume != tag.volume:
                msg = (
                    f"normalize SVC volume dash {tag.volume!r} -> {normalized_volume!r}"
                )
                new_tag = TypeTag.StructuredVerbatimCitation(
                    volume=normalized_volume,
                    issue=tag.issue,
                    start_page=tag.start_page,
                    end_page=tag.end_page,
                    series=tag.series,
                    url=tag.url,
                )
                yield replace_tag_issue(msg, nam, tag, new_tag, field="type_tags")
                tag = new_tag
            rgx = cg_lint.get_volume_regex(cg)
            if not re.fullmatch(rgx, tag.volume):
                yield f"volume {tag.volume!r} does not match {cg_lint.describe_volume_regex(cg)} (CG {cg})"

        # issue
        if tag.issue is not None:
            normalized_issue = re.sub(r"[–_]", "-", tag.issue)
            normalized_issue = re.sub(r"^(\d+)/(\d+)$", r"\1–\2", normalized_issue)
            if normalized_issue != tag.issue:
                msg = f"normalize SVC issue formatting {tag.issue!r} -> {normalized_issue!r}"
                new_tag = TypeTag.StructuredVerbatimCitation(
                    volume=tag.volume,
                    issue=normalized_issue,
                    start_page=tag.start_page,
                    end_page=tag.end_page,
                    series=tag.series,
                    url=tag.url,
                )
                yield replace_tag_issue(msg, nam, tag, new_tag, field="type_tags")
                tag = new_tag
            rgx = cg_lint.get_issue_regex(cg)
            if not re.fullmatch(rgx, tag.issue):
                yield f"issue {tag.issue!r} does not match {cg_lint.describe_issue_regex(cg)} (CG {cg})"

        # pages: ensure end >= start if both numeric
        if (
            tag.start_page
            and tag.end_page
            and tag.start_page.isdigit()
            and tag.end_page.isdigit()
        ):
            start_page = tag.start_page
            end_page = tag.end_page
            # Autofix shorthand like "452-58" -> "452-458" when it increases end_page beyond start_page
            if len(end_page) < len(start_page):
                try:
                    prefix = start_page[: len(start_page) - len(end_page)]
                    candidate = prefix + end_page
                    if int(candidate) > int(start_page):
                        msg = f"expand SVC end_page {end_page!r} -> {candidate!r}"
                        new_tag = TypeTag.StructuredVerbatimCitation(
                            volume=tag.volume,
                            issue=tag.issue,
                            start_page=start_page,
                            end_page=candidate,
                            series=tag.series,
                            url=tag.url,
                        )
                        yield replace_tag_issue(
                            msg, nam, tag, new_tag, field="type_tags"
                        )
                        end_page = candidate
                except ValueError:
                    pass
            if int(end_page) < int(start_page):
                yield f"end_page {end_page!r} is less than start_page {start_page!r} in StructuredVerbatimCitation"


@LINT.add(
    "verbatim_citation_url",
    uses_optional_network=True,
    clear_caches=hathitrust.get_holdings.cache_clear,
)
def infer_verbatim_citation_url(nam: Name, cfg: LintConfig) -> Iterable[LintResult]:
    if nam.original_citation is not None:
        return
    citations = list(nam.get_tags(nam.type_tags, TypeTag.StructuredVerbatimCitation))
    if len(citations) != 1:
        return
    (citation,) = citations
    cg = nam.get_citation_group()
    year = nam.valid_numeric_year()
    if (
        citation.url
        or not citation.volume
        or cg is None
        or cg.type is not ArticleType.JOURNAL
        or year is None
    ):
        return
    authors = nam.get_authors()
    families: set[str] = set()
    if authors:
        families = {
            name.casefold().strip()
            for name in (
                authors[0].family_name,
                authors[0].get_transliterated_family_name(),
            )
            if name.strip()
        }

    url = _find_jstor_citation(nam, citation, cg, year, families) if families else None
    source = "JSTOR article"
    if url is None and cfg.is_resource_available(LintResource.NETWORK):
        source = "Crossref article"
        if families:
            url = _find_crossref_citation(nam, citation, cg, year, families, cfg)
        if url is None:
            source = "HathiTrust volume"
            url = _find_hathitrust_volume(nam, citation, cg, year, cfg)
    if url is not None:
        yield replace_tag_issue(
            f"inferred {source} for the verbatim citation: {url}",
            nam,
            citation,
            adt.replace(citation, url=url),
            field="type_tags",
        )


def _words(text: str) -> str:
    return " ".join(re.findall(r"\w+", text.casefold()))


def _find_jstor_citation(
    nam: Name,
    citation: TypeTag.StructuredVerbatimCitation,  # type: ignore[name-defined]
    cg: CitationGroup,
    year: int,
    families: set[str],
) -> str | None:
    if not nam.verbatim_citation:
        return None
    verbatim_words = f" {_words(nam.verbatim_citation)} "
    candidates: set[str] = set()
    for journal in cg.get_possible_names():
        for row in jstor_db.get_candidates_by_journal_and_volume(
            journal, citation.volume
        ):
            if (
                row.get("content_subtype") != "research-article"
                or (row.get("published_date") or "")[:4] != str(year)
                or (citation.issue and row.get("issue_number") != citation.issue)
            ):
                continue
            title = _words(row.get("title") or "")
            # The local index has no page ranges. Require the article title in
            # the verbatim citation as independent evidence of identity.
            if len(title.split()) < 4 or f" {title} " not in verbatim_words:
                continue
            creators = json.loads(row.get("creators") or "[]")
            if (
                not creators
                or (creators[0].get("last_name") or "").casefold().strip()
                not in families
            ):
                continue
            if match := re.fullmatch(r"10\.2307/(\d+)", row.get("ithaka_doi") or ""):
                candidates.add(str(urlparse.JStorUrl(match[1])))
    return next(iter(candidates)) if len(candidates) == 1 else None


_ARTICLE_PAGES = re.compile(r"([0-9]+)(?:\s*[-–—]\s*([0-9]+))?")


def _find_crossref_citation(
    nam: Name,
    citation: TypeTag.StructuredVerbatimCitation,  # type: ignore[name-defined]
    cg: CitationGroup,
    year: int,
    families: set[str],
    cfg: LintConfig,
) -> str | None:
    start_page = citation.start_page
    if not start_page or citation.series or cg_lint.get_series_regex(cg) is not None:
        return None
    pages = set(get_unique_page_text(nam.page_described))
    pages.add(start_page)
    if citation.end_page:
        pages.add(citation.end_page)
    if not all(page.isascii() and page.isdecimal() for page in pages):
        return None
    first, last = min(map(int, pages)), max(map(int, pages))
    issns = tuple(
        sorted({issn for value in cg.get_issns() if (issn := normalize_issn(value))})
    )
    if not issns:
        return None
    try:
        items = api_data.get_crossref_serial_year(issns, year)
    except (httpx.HTTPError, ValueError, KeyError, TypeError) as exc:
        if cfg.verbose:
            print(f"{nam}: Crossref lookup failed: {exc}")
        return None
    candidates: set[str] = set()
    for item in items or ():
        if item.get("volume") != citation.volume or (
            citation.issue and item.get("issue") != citation.issue
        ):
            continue
        date_parts = (item.get("published") or {}).get("date-parts") or [[]]
        if date_parts[0][:1] != [year]:
            continue
        if not any(
            cg.matches_metadata_title(title)
            for title in item.get("container-title") or ()
        ):
            continue
        authors = item.get("author") or ()
        if (
            not authors
            or (authors[0].get("family") or "").casefold().strip() not in families
        ):
            continue
        match = _ARTICLE_PAGES.fullmatch(item.get("page") or "")
        if match is None:
            continue
        start, end = int(match[1]), int(match[2] or match[1])
        if not start <= first <= last <= end:
            continue
        if citation.end_page and (
            start != int(start_page) or end != int(citation.end_page)
        ):
            continue
        doi = item.get("DOI") or ""
        if re.fullmatch(r"10\.[0-9]+/[^\s?#]+", doi):
            candidates.add(str(urlparse.DOIURL(doi.lower())))
    return next(iter(candidates)) if len(candidates) == 1 else None


def _find_hathitrust_volume(
    nam: Name,
    citation: TypeTag.StructuredVerbatimCitation,  # type: ignore[name-defined]
    cg: CitationGroup,
    year: int,
    cfg: LintConfig,
) -> str | None:
    if citation.series or cg_lint.get_series_regex(cg) is not None:
        return None
    print_issns = {
        tag.text for tag in cg.tags if isinstance(tag, CitationGroupTag.ISSN)
    }
    issns = {
        issn
        for value in print_issns or set(cg.get_issns())
        if (issn := normalize_issn(value))
    }
    if len(issns) != 1:
        return None
    (issn,) = issns
    try:
        holdings = hathitrust.get_holdings(issn)
    except (httpx.HTTPError, ValueError, KeyError, TypeError) as exc:
        if cfg.verbose:
            print(f"{nam}: HathiTrust lookup failed: {exc}")
        return None
    candidates = {
        item.url
        for item in holdings
        if item.volume == citation.volume
        and item.year == year
        and (item.issue is None or item.issue == citation.issue)
        and any(cg.matches_metadata_title(title) for title in item.titles)
    }
    return next(iter(candidates)) if len(candidates) == 1 else None
