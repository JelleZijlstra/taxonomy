"""Lint steps for citation groups."""

import functools
import re
import subprocess
from collections import Counter, defaultdict
from collections.abc import Iterable
from datetime import UTC, datetime

from taxonomy import config, getinput
from taxonomy.apis import bhl, issn_registry, nlmcatalog
from taxonomy.db import constants, helpers, models
from taxonomy.db.issn import is_valid_issn
from taxonomy.db.models.base import LintConfig, LintResource
from taxonomy.db.models.lint import (
    IgnoreLint,
    Lint,
    add_tag_issue,
    field_issue,
    replace_tag_issue,
)
from taxonomy.db.models.lint_types import LintResult

from .cg import CitationGroup, CitationGroupStatus, CitationGroupTag
from .date_sources import MACHINE_DATE_SOURCES

# Shared regex defaults and helper functions for validating volume/issue/series
DEFAULT_VOLUME_REGEX = r"(Suppl\. )?\d{1,4}"
DEFAULT_ISSUE_REGEX = r"\d{1,3}|\d{1,2}-\d{1,2}|Suppl\. \d{1,2}"


def get_volume_regex(cg: CitationGroup) -> str:
    tag = cg.get_tag(CitationGroupTag.VolumeRegex)
    return tag.text if tag is not None else DEFAULT_VOLUME_REGEX


def describe_volume_regex(cg: CitationGroup) -> str:
    tag = cg.get_tag(CitationGroupTag.VolumeRegex)
    return f"regex {tag.text!r}" if tag is not None else "default volume regex"


def get_issue_regex(cg: CitationGroup) -> str:
    tag = cg.get_tag(CitationGroupTag.IssueRegex)
    return tag.text if tag is not None else DEFAULT_ISSUE_REGEX


def describe_issue_regex(cg: CitationGroup) -> str:
    tag = cg.get_tag(CitationGroupTag.IssueRegex)
    return f"regex {tag.text!r}" if tag is not None else "default issue regex"


def requires_series(cg: CitationGroup) -> bool:
    return cg.get_tag(CitationGroupTag.MustHaveSeries) is not None


def get_series_regex(cg: CitationGroup) -> str | None:
    tag = cg.get_tag(CitationGroupTag.SeriesRegex)
    return tag.text if tag is not None else None


def get_ignores(cg: CitationGroup) -> Iterable[IgnoreLint]:
    return cg.get_tags(cg.tags, CitationGroupTag.IgnoreLint)


def add_ignore(cg: CitationGroup, label: str, comment: str) -> None:
    cg.add_tag(CitationGroupTag.IgnoreLint(label, comment=comment))


LINT = Lint(CitationGroup, get_ignores, add_ignore)


@functools.cache
def get_biblio_pages() -> set[str]:
    options = config.get_options()
    biblio_dir = options.taxonomy_repo / "docs" / "biblio"
    return {path.stem for path in biblio_dir.glob("*.md")}


@LINT.add("check_status")
def check_status(cg: CitationGroup, cfg: LintConfig) -> Iterable[str]:
    if cg.target is None:
        if cg.status not in (CitationGroupStatus.normal, CitationGroupStatus.deleted):
            yield f"CG of status {cg.status} must have target"
    elif cg.status in (CitationGroupStatus.normal, CitationGroupStatus.deleted):
        yield "CG of status normal may not have target"


@LINT.add("check_tags")
def check_tags(cg: CitationGroup, cfg: LintConfig) -> Iterable[str]:
    for tag in cg.tags:
        if isinstance(tag, CitationGroupTag.IgnoreArticleISSN):
            if not tag.title.strip() or not tag.comment.strip():
                yield f"IgnoreArticleISSN requires a provider title and evidence comment: {tag}"
            if not is_valid_issn(tag.issn):
                yield f"invalid ISSN (format or checksum): {tag}"
        if isinstance(tag, CitationGroupTag.UnreliablePublicationDate):
            if tag.source not in MACHINE_DATE_SOURCES:
                yield f"UnreliablePublicationDate requires a machine date source: {tag}"
            if not tag.comment.strip():
                yield f"UnreliablePublicationDate requires an evidence comment: {tag}"
            for field in ("volume_regex", "issue_regex"):
                pattern = getattr(tag, field)
                if pattern is not None:
                    if issue := helpers.is_valid_regex(pattern):
                        yield f"invalid {field} in {tag}: {issue}"
        if tag is CitationGroupTag.MustHave or isinstance(
            tag, CitationGroupTag.MustHaveAfter
        ):
            if (
                not cg.archive
                and not cg.get_tag(CitationGroupTag.URL)
                and not cg.get_tag(CitationGroupTag.BHLBibliography)
            ):
                yield "has MustHave tag but no URL"
        if isinstance(tag, CitationGroupTag.MustHaveAfter):
            if issue := helpers.is_valid_year(tag.year):
                yield f"invalid MustHaveAfterTag {tag}: {issue}"
        if isinstance(tag, CitationGroupTag.MustHaveSeries) and not cg.get_tag(
            CitationGroupTag.SeriesRegex
        ):
            yield "MustHaveSeries tag but no SeriesRegex tag"
        if isinstance(tag, CitationGroupTag.Repository):
            yield "use of deprecated Repository tag"
        if isinstance(tag, (CitationGroupTag.ISSN, CitationGroupTag.ISSNOnline)):
            if not is_valid_issn(tag.text):
                yield f"invalid ISSN (format or checksum): {tag}"
        if isinstance(tag, CitationGroupTag.BHLBibliography):
            if not tag.text.isnumeric():
                yield f"invalid BHL tag {tag}"
        if isinstance(tag, CitationGroupTag.YearRange):
            if issue := helpers.is_valid_year(tag.start):
                yield f"invalid start year in {tag}: {issue}"
            if tag.end and (issue := helpers.is_valid_year(tag.end)):
                yield f"invalid end year in {tag}: {issue}"
            if tag.start and tag.end and int(tag.start) > int(tag.end):
                yield f"{tag}: start is after end"
            if tag.end and int(tag.end) > datetime.now(tz=UTC).year:
                yield f"{tag} is predicting the future"
        if isinstance(tag, CitationGroupTag.BiblioNote):
            if tag.text not in get_biblio_pages():
                yield f"references non-existent page {tag.text!r}"
        # TODO: if there is a Predecessor, check that the YearRange tags make sense
        if isinstance(
            tag,
            (
                CitationGroupTag.SeriesRegex,
                CitationGroupTag.VolumeRegex,
                CitationGroupTag.IssueRegex,
            ),
        ):
            if issue := helpers.is_valid_regex(tag.text):
                yield f"invalid tag {tag}: {issue}"
        if isinstance(tag, CitationGroupTag.PageRegex):
            if tag.start_page_regex is not None:
                if issue := helpers.is_valid_regex(tag.start_page_regex):
                    yield f"invalid start_page_regex in tag {tag}: {issue}"
                yield "start page regex tag is deprecated"
            if tag.pages_regex is not None:
                if issue := helpers.is_valid_regex(tag.pages_regex):
                    yield f"invalid pages_regex in tag {tag}: {issue}"


@LINT.add("format_tags")
def format_tags(cg: CitationGroup, cfg: LintConfig) -> Iterable[LintResult]:
    tags = sorted(set(cg.tags))
    counts = Counter(type(tag) for tag in tags)
    for tag_type, count in counts.items():
        if count > 1 and tag_type not in (
            CitationGroupTag.Predecessor,
            CitationGroupTag.URL,
            CitationGroupTag.ISSN,
            CitationGroupTag.ISSNOnline,
            CitationGroupTag.BHLBibliography,
            CitationGroupTag.MayHaveIdentifier,
            CitationGroupTag.MustHaveIdentifier,
            CitationGroupTag.AlternativeName,
            CitationGroupTag.UnreliablePublicationDate,
            CitationGroupTag.IgnoreArticleISSN,
        ):
            yield f"multiple {tag_type} tags"

    if tuple(tags) != tuple(cg.tags):
        message = "changing tags"
        getinput.print_diff(sorted(cg.tags), tags)
        yield field_issue(message, cg, "tags", tuple(tags))


@LINT.add("too_many_bhl")
def check_too_many_bhl_bibliographies(
    cg: CitationGroup, cfg: LintConfig
) -> Iterable[str]:
    num_bhl_biblios = len(cg.get_bhl_title_ids())
    if num_bhl_biblios > 5:
        yield f"has {num_bhl_biblios} BHL bibliographies"


@LINT.add(
    "infer_bhl_from_children",
    required_resources={LintResource.SLOW, LintResource.NETWORK},
)
def infer_bhl_biblio_from_children(
    cg: CitationGroup, cfg: LintConfig
) -> Iterable[LintResult]:
    if cg.has_tag(CitationGroupTag.SkipExtraBHLBibliographies):
        return
    if cg.type is not constants.ArticleType.JOURNAL:
        return
    bibliographies: dict[int, list[object]] = defaultdict(list)
    for nam in cg.get_names():
        for tag in nam.get_tags(nam.type_tags, models.name.TypeTag.AuthorityPageLink):
            if biblio := bhl.get_bhl_bibliography_from_url(tag.url):
                bibliographies[biblio].append(nam)
    for art in cg.get_articles():
        if art.url:
            if biblio := bhl.get_bhl_bibliography_from_url(art.url):
                bibliographies[biblio].append(art)
    if not bibliographies:
        return
    existing = cg.get_bhl_title_ids()
    for biblio in existing:
        bibliographies.pop(biblio, None)
    if not bibliographies:
        return
    for biblio, sources in bibliographies.items():
        tag = CitationGroupTag.BHLBibliography(text=str(biblio))
        message = f"inferred BHL tag {tag} from child articles and names {sources}"
        yield add_tag_issue(message, cg, tag)


@LINT.add("infer_bhl_biblio", required_resources={LintResource.NETWORK})
def infer_bhl_biblio(cg: CitationGroup, cfg: LintConfig) -> Iterable[LintResult]:
    if cg.get_bhl_title_ids():
        return
    if cg.type is not constants.ArticleType.JOURNAL:
        return
    if LINT.is_ignoring_lint(cg, "infer_bhl_biblio"):
        yield "ignoring lint"
        return
    title_dict = bhl.get_title_to_data()
    name = cg.name.casefold()
    if name not in title_dict:
        return
    candidates = title_dict[name]
    if len(candidates) > 1:
        urls = [cand["TitleURL"] for cand in candidates]
        message = f"multiple possible BHL entries: {urls}"
        if cfg.manual_mode:
            getinput.print_header(cg)
            print(message)

            def open_all() -> None:
                for cand in candidates:
                    subprocess.check_call(["open", cand["TitleURL"]])

            data = getinput.choose_one(
                candidates,
                callbacks={**cg.get_wrapped_adt_callbacks(), "open_all": open_all},
                history_key=(cg, "infer_bhl_biblio"),
            )
            if data is None:
                return
            # help pyanalyze, which picks "object" as the type otherwise
            assert isinstance(data, dict)
        else:
            return
    else:
        data = candidates[0]
        active_years = cg.get_active_year_range()
        if active_years is None:
            message = f"no active years, but may match {data['TitleURL']}"
            if cfg.manual_mode:
                print(f"{cg}: {message}")
                subprocess.check_call(["open", data["TitleURL"]])
                if not getinput.yes_no(
                    "Accept anyway? ", callbacks=cg.get_wrapped_adt_callbacks()
                ):
                    return
            else:
                yield message
            return
        my_start_year, my_end_year = active_years
        if not data["StartYear"]:
            return
        if my_start_year < int(data["StartYear"]) or (
            data["EndYear"] and my_end_year > int(data["EndYear"])
        ):
            yield (
                f"active years {my_start_year}-{my_end_year} don't match"
                f" {data['TitleURL']} {data['StartYear']}-{data['EndYear']}"
            )
            return
    message = f"inferred BHL tag {data['TitleID']}"
    yield add_tag_issue(
        message, cg, CitationGroupTag.BHLBibliography(text=str(data["TitleID"]))
    )


def _nlm_years_match(cg: CitationGroup, record: nlmcatalog.CatalogRecord) -> bool:
    if tag := cg.get_tag(CitationGroupTag.YearRange):
        for value in (tag.start, tag.end):
            if value and re.fullmatch(r"[0-9]{4}", value):
                if record.first_year is not None and int(value) < record.first_year:
                    return False
                if record.end_year is not None and int(value) > record.end_year:
                    return False
    return True


@LINT.add("abbreviated_title", requires_network=True)
def populate_abbreviated_title(
    cg: CitationGroup, cfg: LintConfig
) -> Iterable[LintResult]:
    """Infer only from a unique NLM record with matching primary identity.

    A matching ISSN is not sufficient: catalog searches also find related titles,
    and our own ISSN tags may have been copied from a successor journal.
    """
    if cg.type is not constants.ArticleType.JOURNAL:
        return
    if cg.get_tag(CitationGroupTag.AbbreviatedTitle) is not None:
        return
    issns = set(cg.get_issns())
    if any(not is_valid_issn(issn) for issn in issns):
        return  # check_tags diagnoses these; do not infer from invalid identity data.
    records: dict[str, nlmcatalog.CatalogRecord] = {}
    try:
        if issns:
            for issn in sorted(issns):
                for record in nlmcatalog.search(issn=issn):
                    records[record.nlm_id] = record
        elif cg.name.strip():
            for record in nlmcatalog.search(title=cg.name):
                records[record.nlm_id] = record
    except nlmcatalog.SearchTooBroadError as exc:
        yield str(exc)
        return
    matches = [
        record
        for record in records.values()
        if cg.matches_metadata_title(record.title)
        and issns <= {value for value, _medium in record.issns}
        and _nlm_years_match(cg, record)
    ]
    if len(matches) > 1:
        yield "ambiguous NLM Catalog identity: " + ", ".join(
            f"{record.nlm_id} ({record.title})" for record in matches
        )
        return
    if len(matches) != 1 or not matches[0].abbreviation:
        return
    record = matches[0]
    yield add_tag_issue(
        f"add AbbreviatedTitle: {record.abbreviation} (NLM {record.nlm_id}: {record.title})",
        cg,
        CitationGroupTag.AbbreviatedTitle(record.abbreviation),
    )


@LINT.add("issn_metadata", requires_network=True)
def check_issn_metadata(cg: CitationGroup, cfg: LintConfig) -> Iterable[str]:
    """Report catalog disagreements for review, without rewriting historical data."""
    if cg.type is not constants.ArticleType.JOURNAL:
        return
    for tag in cg.tags:
        if not isinstance(tag, (CitationGroupTag.ISSN, CitationGroupTag.ISSNOnline)):
            continue
        if not is_valid_issn(tag.text):
            continue
        # Ignore hits through ISSNLinking, NCBIIssnAlias or related titles.
        try:
            records = [
                record
                for record in nlmcatalog.search(issn=tag.text)
                if any(value == tag.text for value, _medium in record.issns)
            ]
        except nlmcatalog.SearchTooBroadError as exc:
            yield str(exc)
            continue
        if not records:
            continue  # Lack of NLM coverage is not an error.
        matching = [
            record for record in records if cg.is_compatible_issn_title(record.title)
        ]
        media = {
            medium
            for record in matching
            for value, medium in record.issns
            if value == tag.text
        }
        expected = "Print" if isinstance(tag, CitationGroupTag.ISSN) else "Electronic"
        opposite = "Electronic" if expected == "Print" else "Print"
        if matching and media != {opposite}:
            continue
        # NLM occasionally misclassifies print ISSNs as electronic (e.g. Hystrix,
        # OnLine Journal of Biological Sciences, Zoological Research: Diversity
        # and Conservation). Confirm a prospective warning with the assigning
        # registry. Exceptions remain indeterminate through the lint wrapper,
        # preserving IgnoreLint tags rather than treating failed checks as clean.
        registered = issn_registry.get_record(tag.text)
        if not matching and not cg.is_compatible_issn_title(registered.title):
            yield (
                f"ISSN {tag.text}: NLM primary titles do not match {cg.name!r}: "
                + "; ".join(f"{record.title!r} ({record.nlm_id})" for record in records)
                + f"; ISSN registry title: {registered.title!r}"
                + "; verify journal identity/title history"
            )
        if registered.medium == opposite:
            yield (
                f"ISSN {tag.text}: stored as {expected}, but ISSN registry says"
                f" {opposite} (https://portal.issn.org/resource/ISSN/{tag.text})"
            )
        elif registered.medium is None and media == {opposite}:
            yield (
                f"ISSN {tag.text}: NLM reports {opposite} instead of {expected},"
                " but the ISSN registry medium is indeterminate; verify before changing"
            )


@LINT.add("bhl_year_range")
def infer_bhl_year_range(cg: CitationGroup, cfg: LintConfig) -> Iterable[LintResult]:
    title_ids = cg.get_bhl_title_ids()
    if not title_ids:
        return
    if cg.get_tag(CitationGroupTag.BHLYearRange):
        return
    years: set[int] = set()
    for title_id in title_ids:
        title_metadata = bhl.get_title_metadata(title_id)
        if title_metadata is None:
            continue
        for item in title_metadata["Items"]:
            try:
                years.add(int(item["Year"]))
            except KeyError:
                pass
            except ValueError:
                print(item)
            try:
                years.add(int(item["EndYear"]))
            except KeyError:
                pass
            except ValueError:
                print(item)
    if not years:
        return
    # Add one year on either end in case the stated years are off a little
    tag = CitationGroupTag.BHLYearRange(
        start=str(min(years) - 1), end=str(max(years) + 1)
    )
    message = f"add tag {tag}"
    yield add_tag_issue(message, cg, tag)


@LINT.add("have_identifier")
def add_have_identifier_tags(
    cg: CitationGroup, cfg: LintConfig
) -> Iterable[LintResult]:
    if cg.type is not constants.ArticleType.JOURNAL:
        return
    articles_by_year = [
        (year, article)
        for article in cg.get_articles()
        if (year := article.numeric_year())
    ]
    article_counts = Counter(year for year, _ in articles_by_year)
    if not article_counts:
        return
    earliest_art_year = min(article_counts)
    latest_art_year = max(article_counts)

    def add_or_expand(
        tag_cls: type[CitationGroupTag],
        ident: constants.ArticleIdentifier,
        desired_min: int | None,
        desired_max: int | None,
    ) -> Iterable[LintResult]:
        is_requirement = tag_cls is CitationGroupTag.MustHaveIdentifier
        if is_requirement:
            assert desired_min is not None and desired_max is not None
            for may in cg.get_tags(cg.tags, CitationGroupTag.MayHaveIdentifier):
                if may.identifier != ident:
                    continue
                if may.min_year is not None and desired_min < may.min_year:
                    return
                if may.max_year is not None and desired_max > may.max_year:
                    return
        # Find existing tags of this class for the identifier
        existing: CitationGroupTag | None = None
        for tag in cg.get_tags(cg.tags, tag_cls):
            # static analysis: ignore[attribute_is_never_set]
            if tag.identifier == ident:
                existing = tag
                break
        if existing is None:
            # Add new tag
            # static analysis: ignore[incompatible_call]
            new_tag = tag_cls(ident, min_year=desired_min, max_year=desired_max)
            message = f"add tag {new_tag}"
            yield add_tag_issue(message, cg, new_tag)
            return
        # Expand existing tag if possible
        # static analysis: ignore[attribute_is_never_set]
        existing_min = existing.min_year
        # static analysis: ignore[attribute_is_never_set]
        existing_max = existing.max_year
        if is_requirement:
            # A separate run of successful years does not establish coverage in the gap.
            assert desired_min is not None and desired_max is not None
            if existing_min is not None and desired_max + 1 < existing_min:
                return
            if existing_max is not None and desired_min - 1 > existing_max:
                return
        new_min = existing_min
        new_max = existing_max
        if (
            existing_min is not None
            and desired_min is not None
            and desired_min < existing_min
        ):
            new_min = (
                None
                if not is_requirement and desired_min == earliest_art_year
                else desired_min
            )
        if (
            existing_max is not None
            and desired_max is not None
            and desired_max > existing_max
        ):
            new_max = (
                None
                if not is_requirement and desired_max == latest_art_year
                else desired_max
            )
        if new_min == existing_min and new_max == existing_max:
            return
        # static analysis: ignore[incompatible_call]
        updated = tag_cls(ident, min_year=new_min, max_year=new_max)
        message = f"expand tag {existing} -> {updated}"
        yield replace_tag_issue(message, cg, existing, updated)

    for ident in constants.ArticleIdentifier:
        per_year = Counter(
            year
            for year, article in articles_by_year
            if article.get_article_identifier(ident)
        )
        if not per_year:
            continue
        present_years = sorted(per_year)
        min_year_present = present_years[0]
        max_year_present = present_years[-1]

        # For MayHave, add a couple of years at the margins
        desired_min: int | None = (
            None if min_year_present == earliest_art_year else min_year_present - 2
        )
        desired_max: int | None = (
            None if max_year_present == latest_art_year else max_year_present + 2
        )

        # Always manage MayHaveIdentifier over the observed presence range
        yield from add_or_expand(
            CitationGroupTag.MayHaveIdentifier, ident, desired_min, desired_max
        )

        # Infer a bounded requirement only when the cataloged articles support it
        # throughout the observed range. Manual requirements can use other evidence.
        well_sampled_years = [year for year in present_years if per_year[year] >= 5]
        if len(well_sampled_years) < 2:
            continue
        first, last = well_sampled_years[0], well_sampled_years[-1]
        if all(
            per_year[year] > 0 and per_year[year] == article_counts[year]
            for year in range(first, last + 1)
        ):
            yield from add_or_expand(
                CitationGroupTag.MustHaveIdentifier, ident, first, last
            )


@LINT.add("identifier_tag_consistency")
def check_identifier_tag_consistency(
    cg: CitationGroup, cfg: LintConfig
) -> Iterable[str]:
    """Ensure there is at most one MayHaveIdentifier and one MustHaveIdentifier per
    identifier, and that the May range contains the Must range if both exist.
    """

    def lower_value(v: int | None) -> int:
        return -(10**9) if v is None else v

    def upper_value(v: int | None) -> int:
        return 10**9 if v is None else v

    for ident in constants.ArticleIdentifier:
        may_tags = [
            t
            for t in cg.get_tags(cg.tags, CitationGroupTag.MayHaveIdentifier)
            if t.identifier == ident
        ]
        must_tags = [
            t
            for t in cg.get_tags(cg.tags, CitationGroupTag.MustHaveIdentifier)
            if t.identifier == ident
        ]

        if len(may_tags) > 1:
            yield f"multiple MayHaveIdentifier tags for {ident.name}"
        if len(must_tags) > 1:
            yield f"multiple MustHaveIdentifier tags for {ident.name}"

        if not may_tags or not must_tags:
            continue

        # Validate that each Must range is contained in each May range
        for may in may_tags:
            may_min = may.min_year
            may_max = may.max_year
            for must in must_tags:
                must_min = must.min_year
                must_max = must.max_year
                if lower_value(may_min) > lower_value(must_min) or upper_value(
                    may_max
                ) < upper_value(must_max):
                    may_str = f"{may_min or '-inf'}–{may_max or '+inf'}"
                    must_str = f"{must_min or '-inf'}–{must_max or '+inf'}"
                    yield f"identifier range mismatch for {ident.name}: MayHave {may_str} does not contain MustHave {must_str}"
