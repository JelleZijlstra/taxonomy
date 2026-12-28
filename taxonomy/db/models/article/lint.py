"""Lint steps for Articles."""

import bisect
import functools
import html
import pprint
import re
import subprocess
import unicodedata
import urllib.parse
from collections import defaultdict
from collections.abc import Container, Generator, Hashable, Iterable, Iterator, Sequence
from dataclasses import dataclass, replace
from itertools import batched, pairwise
from typing import Any

import Levenshtein
import requests
from unidecode import unidecode

from taxonomy import config, getinput, urlparse
from taxonomy.apis import bhl, google_books, orcid, zoobank
from taxonomy.apis.hdl import is_hdl_valid as api_is_hdl_valid
from taxonomy.apis.zoobank import clean_lsid, get_zoobank_data_for_act, is_valid_lsid
from taxonomy.db import dates, helpers, models
from taxonomy.db.constants import (
    TRANSLITERATED_NAMING_CONVENTIONS,
    ArticleIdentifier,
    ArticleKind,
    ArticleType,
    Calendar,
    DateSource,
    Group,
    NamingConvention,
    PersonType,
    Rank,
)
from taxonomy.db.issn import ISSNKind as ISSNKind
from taxonomy.db.issn import ISSNSource, normalize_issn
from taxonomy.db.models.base import ADTField, BaseModel, LintConfig, LintResource
from taxonomy.db.models.citation_group import lint as cg_lint
from taxonomy.db.models.citation_group.cg import CitationGroup, CitationGroupTag
from taxonomy.db.models.citation_group.date_sources import get_unreliable_date_sources
from taxonomy.db.models.citation_group.lint import get_biblio_pages
from taxonomy.db.models.issue_date import IssueDate, parse_page_number
from taxonomy.db.models.lint import (
    IgnoreLint,
    Lint,
    LintFix,
    LintFixError,
    LintIncomplete,
    add_tag_fix,
    add_tag_issue,
    field_fix,
    field_issue,
    fields_issue,
    fixes_issue,
)
from taxonomy.db.models.lint_types import LintIssue, LintResult
from taxonomy.db.models.person import (
    AuthorTag,
    Person,
    VirtualPerson,
    get_initials,
    is_more_specific_than,
    is_valid_orcid,
    normalize_orcid,
)
from taxonomy.db.models.person.name_matching import (
    external_identity_matches_person,
    format_external_identity,
)
from taxonomy.library.integration import backing as library_backing
from taxonomy.library.integration import source as library_source
from taxonomy.library.references import (
    DownloadPolicy,
    NotAvailableOffline,
    PDFReference,
    document_download_policy,
)

from . import date_bounds, folder_validator, jstor_db
from .article import Article, ArticleComment, ArticleTag, PresenceStatus
from .lsid import extract_safe_publication_lsid
from .name_parser import get_name_parser
from .pdf import PDFSource
from .pdf_matching import matching_ranges
from .publication_date import PublicationDateEvidence, extract_publication_date_evidence


def get_ignores(art: Article) -> Iterable[IgnoreLint]:
    return art.get_tags(art.tags, ArticleTag.IgnoreLint)


def add_ignore(art: Article, label: str, comment: str) -> None:
    art.add_tag(ArticleTag.IgnoreLint(label, comment=comment))


LINT = Lint(Article, get_ignores, add_ignore)


@LINT.add("tags")
def check_tags(art: Article, cfg: LintConfig) -> Iterable[LintResult]:
    if not art.tags:
        return
    tags: list[ArticleTag] = []
    original_tags = list(art.tags)
    for tag in original_tags:
        if isinstance(tag, ArticleTag.LSID):
            if not tag.text:
                continue
            tag = ArticleTag.LSID(clean_lsid(tag.text), tag.present_in_article)
            if not is_valid_lsid(tag.text):
                yield f"invalid LSID {tag.text}"
        elif isinstance(tag, ArticleTag.BiblioNote):
            if tag.text not in get_biblio_pages():
                yield f"references non-existent page {tag.text!r}"
        elif isinstance(tag, ArticleTag.HDL):
            if not is_valid_hdl(tag.text):
                yield f"invalid HDL {tag.text!r}"
            elif not api_is_hdl_valid(tag.text):
                yield f"HDL {tag.text!r} does not resolve"
            if "?urlappend=" in tag.text and not tag.urlappend:
                handle, urlappend = tag.text.split("?urlappend=", maxsplit=1)
                tag = ArticleTag.HDL(handle, urlappend=urllib.parse.unquote(urlappend))
        elif isinstance(tag, ArticleTag.JSTOR):
            jstor_id = tag.text
            if len(jstor_id) < 4 or not jstor_id.isnumeric():
                yield f"invalid JSTOR id {jstor_id!r}"
            if art.doi is None:
                expected_doi = f"10.2307/{jstor_id}"
                if models.article.api_data.is_doi_valid(expected_doi):
                    message = f"adding DOI {expected_doi} based on JSTOR id"
                    yield field_issue(message, art, "doi", expected_doi)
        elif isinstance(tag, ArticleTag.PMC):
            pmc_id = tag.text
            if not re.fullmatch(r"^PMC\d+$", pmc_id):
                yield f"invalid PMC id {pmc_id!r}"
        elif isinstance(tag, ArticleTag.PMID):
            pmid = tag.text
            if not pmid.isnumeric():
                yield f"invalid PMID {pmid!r}"
        elif isinstance(tag, ArticleTag.PublicationDate):
            if art.doi is None and tag.source in (
                DateSource.doi_published,
                DateSource.doi_published_online,
                DateSource.doi_published_other,
                DateSource.doi_published_print,
            ):
                continue
            # Remove empty tags
            if not tag.date:
                if not tag.comment:
                    continue
                else:
                    yield f"tag has comment but no date: {tag}"
            else:
                try:
                    date_bounds.parse_date(tag.date, tag.calendar)
                except ValueError as exc:
                    yield f"invalid PublicationDate {tag}: {exc}"
        elif isinstance(tag, ArticleTag.KnownAlternativeYear):
            if not tag.year.isnumeric():
                yield f"invalid alternative date {tag.year!r}"
        elif isinstance(tag, ArticleTag.GoogleBooksSection):
            try:
                google_books.Section.from_urls(tag.start_url, tag.end_url)
            except ValueError as exc:
                yield str(exc)
        elif isinstance(tag, ArticleTag.IgnoreORCIDProfile):
            if not is_valid_orcid(tag.orcid):
                yield f"invalid ignored ORCID {tag.orcid!r}"
        tags.append(tag)
    tags = sorted(set(tags))
    if tags != original_tags:
        if set(tags) != set(original_tags):
            print(f"changing tags for {art}")
            getinput.print_diff(sorted(original_tags), tags)
        yield field_issue(f"{art}: needs change to tags", art, "tags", tuple(tags))


@LINT.add("name")
def check_name(art: Article, cfg: LintConfig) -> Iterable[str]:
    # Names are restricted to printable ASCII because a long time ago I stored
    # files on a file system that didn't handle non-ASCII properly. It's probably
    # safe to lift this restriction by now though.
    if not re.fullmatch(r"^[ -~]+$", art.name):
        yield "name contains invalid characters"
    parser = get_name_parser(art.name)
    if parser.error_occurred():
        parser.print_errors()
        yield "name failed to parse"
    if parser.extension:
        if not art.kind.is_electronic():
            yield (
                f"non-electronic article (kind {art.kind!r}) should not have a"
                " file extension"
            )
    elif art.kind.is_electronic():
        yield "electronic article should have a file extension"


@LINT.add("path")
def check_path(art: Article, cfg: LintConfig) -> Iterable[LintResult]:
    if art.kind.is_electronic():
        if art.path is None or art.path == "NOFILE":
            yield "electronic article should have a path"
    elif art.path is not None:
        if art.has_pdf():
            return  # The folder locates a launcher for a shared PDF.
        if (
            art.kind is ArticleKind.part
            and art.parent is not None
            and art.parent.has_pdf()
        ):
            return  # Keep the placement while the missing part backing is reviewed.
        message = (
            f"non-electronic article (kind {art.kind!r}) should have no"
            f" path, but has {art.path}"
        )
        yield field_issue(message, art, "path", None)


@LINT.add("folder", clear_caches=folder_validator.clear_caches)
def check_folder(art: Article, cfg: LintConfig) -> Iterable[str]:
    yield from folder_validator.lint(art)


@LINT.add("type_kind")
def check_type_and_kind(art: Article, cfg: LintConfig) -> Iterable[LintResult]:
    # The difference between kind and type is:
    # * kind is about how this article is stored in the database (electronic copy,
    #   physical copy, etc.)
    # * type is about what kind of publication it is (journal, book, etc.)
    # Thus redirect should primarily be a *kind*. We have the *type* too for legacy
    # reasons but *kind* should be primary.
    if art.type is None:
        yield "type is None"
    if art.type is ArticleType.REDIRECT and art.kind is not ArticleKind.redirect:
        yield "conflicting signals on whether it is a redirect"
    if art.type is ArticleType.ERROR:
        yield "type is ERROR"
    if (
        art.kind in (ArticleKind.redirect, ArticleKind.alternative_version)
        and art.parent is None
    ):
        yield f"is {art.kind.name} but has no parent"
    if art.type in (ArticleType.SUPPLEMENT, ArticleType.CHAPTER) and art.parent is None:
        yield f"is {art.type.name} but has no parent"
    if art.kind is ArticleKind.no_copy:
        if art.parent is not None and art.parent.kind is not ArticleKind.no_copy:
            yield f"is no_copy but has a parent of kind {art.parent.kind!r}"
        if art.url is not None:
            parsed = urllib.parse.urlparse(art.url)
            if parsed.netloc in (
                "www.biodiversitylibrary.org",
                "biodiversitylibrary.org",
            ):
                yield field_issue(
                    "has a BHL URL and should be of kind 'reference'",
                    art,
                    "kind",
                    ArticleKind.reference,
                )


@LINT.add("part_backing")
def check_part_backing(art: Article, cfg: LintConfig) -> Iterable[str]:
    locations = tuple(art.get_tags(art.tags, ArticleTag.PartLocation))
    if art.kind is ArticleKind.part:
        if art.parent is None:
            yield "part Article has no parent"
        if len(locations) > 1:
            yield "part Article has multiple PartLocation ranges"
        for location in locations:
            if location.parent != art.parent:
                yield "PartLocation names a different Article than the bibliographic parent"
            if not 1 <= location.start_page <= location.end_page:
                yield "PartLocation requires a positive, ordered PDF page range"
        if locations and art.has_tag(ArticleTag.ItemFile):
            yield "ItemFile and PartLocation both select backing pages for this Article"
        if art.primary_file is not None:
            yield "part Article has its own primary file; use electronic kind for a separately filed part"
        elif locations and library_backing(art) is not None:
            yield "PartLocation is ignored because this Article has bound PDF pages"
        elif (
            not locations
            and art.parent is not None
            and not art.has_pdf()
            and art.parent.has_pdf()
        ):
            yield "part has no PDF selection; bind its pages from the parent PDF"
    elif locations:
        yield "PartLocation is only used for part Articles"
    elif (
        art.kind in (ArticleKind.physical, ArticleKind.reference)
        and art.type is ArticleType.CHAPTER
        and art.parent is not None
        and art.url is None
        and not art.has_pdf()
        and art.parent.has_pdf()
    ):
        yield "chapter has no PDF selection; review filing it as a backed part of the parent PDF"


@LINT.add("alternative_version_backing")
def check_alternative_version_backing(art: Article, cfg: LintConfig) -> Iterable[str]:
    if art.kind is ArticleKind.alternative_version and art.parent is not None:
        file = art.primary_file
        if file is not None and file == art.parent.primary_file:
            yield "alternative version shares the parent's primary file; review whether separate metadata is needed"


@LINT.add("article_number")
def check_article_number(art: Article, cfg: LintConfig) -> Iterable[LintResult]:
    if not art.article_number:
        return
    if art.type is not ArticleType.JOURNAL:
        yield "only journal articles should have an article number"
    if art.citation_group is not None:
        tag = art.citation_group.get_tag(CitationGroupTag.ArticleNumberRegex)
        if tag is not None:
            if not re.fullmatch(tag.text, art.article_number):
                yield f"article number {art.article_number!r} does not match pattern {tag.text!r}"

            # Only do this if there's an ArticleNumberRegex so we know the article number is right
            if (
                art.start_page == "1"
                and art.end_page is not None
                and not art.citation_group.get_tag(
                    CitationGroupTag.ArticleNumberIsSecondary
                )
            ):
                message = f"replace start and end page {art.start_page}-{art.end_page}, since there is an article number"
                yield fields_issue(
                    message,
                    (art, "pages", art.end_page),
                    (art, "start_page", None),
                    (art, "end_page", None),
                )
        else:
            yield f"citation group {art.citation_group} has no ArticleNumberRegex tag"
        if (
            art.start_page is not None
            and art.end_page is None
            and art.start_page == art.article_number
        ):
            message = f"replace start page {art.start_page} with article number {art.article_number}"
            yield field_issue(message, art, "start_page", None)


@LINT.add("transfer_article_number")
def transfer_article_number(art: Article, cfg: LintConfig) -> Iterable[LintResult]:
    if (
        art.article_number is not None
        or art.start_page is None
        or art.end_page is not None
        or art.citation_group is None
    ):
        return
    cg = art.citation_group
    tag = cg.get_tag(CitationGroupTag.ArticleNumberRegex)
    if tag is None:
        return
    if not re.fullmatch(tag.text, art.start_page):
        return
    message = f"transferring start page {art.start_page} to article number"
    yield fields_issue(
        message, (art, "article_number", art.start_page), (art, "start_page", None)
    )


SOURCE_PRIORITY = {
    # Without an lsid, online publication doesn't count
    False: [
        DateSource.decision,
        DateSource.external,
        DateSource.internal,
        DateSource.doi_published_print,
        DateSource.doi_published,
        DateSource.jstor,
    ],
    True: [
        DateSource.decision,
        DateSource.external,
        DateSource.internal,
        DateSource.doi_published,
        DateSource.doi_published_online,
        DateSource.doi_published_print,
        DateSource.jstor,
    ],
}


def infer_publication_date_from_tags(
    tags: Sequence[ArticleTag] | None,
    *,
    citation_group: CitationGroup | None = None,
    series: str | None = None,
    volume: str | None = None,
    issue: str | None = None,
) -> tuple[str | None, list[str]]:
    excluded = get_unreliable_date_sources(
        citation_group, series=series, volume=volume, issue=issue
    )
    result, errors = _infer_publication_bounds_from_tags(
        tags, excluded_sources=excluded
    )
    return result.adopted if result else None, errors


def _infer_publication_bounds_from_tags(
    tags: Sequence[ArticleTag] | None,
    *,
    path: tuple[Article, ...] = (),
    inherited: date_bounds.DateBounds | None = None,
    excluded_sources: Container[DateSource] = (),
) -> tuple[date_bounds.DateBounds | None, list[str]]:
    if not tags:
        return inherited, []
    by_source = defaultdict(list)
    has_lsid = False
    bounds: list[date_bounds.DateBounds] = []
    for tag in tags:
        if isinstance(tag, ArticleTag.PublicationDate):
            if tag.source in excluded_sources:
                continue
            by_source[tag.source].append(tag)
            if tag.date.startswith(("<", ">")):
                try:
                    bounds.append(date_bounds.parse_date(tag.date, tag.calendar))
                except ValueError as exc:
                    return None, [f"invalid publication date: {exc}"]
        elif isinstance(tag, ArticleTag.PublishedBefore):
            result, _, errors = _infer_publication_bounds(tag.article, path=path)
            if errors:
                return None, [
                    f"PublishedBefore {tag.article.name}: {error}" for error in errors
                ]
            date = result.adopted if result else None
            if result is None and not any(
                isinstance(t, (ArticleTag.PublicationDate, ArticleTag.PublishedBefore))
                for t in tag.article.tags or ()
            ):
                date = tag.article.year
            if date is None:
                return None, [
                    f"PublishedBefore {tag.article.name}: no upper publication date available"
                ]
            try:
                bounds.append(date_bounds.parse_date(f"<{date}"))
            except ValueError as exc:
                return None, [f"PublishedBefore {tag.article.name}: {exc}"]
            by_source[DateSource.external].append(
                ArticleTag.PublicationDate(DateSource.external, f"<{date}")
            )
        elif (
            isinstance(tag, ArticleTag.LSID)
            # "inferred" strictly doesn't count but we'll allow it
            and tag.present_in_article in (
                PresenceStatus.present,
                PresenceStatus.inferred,
            )
        ):
            has_lsid = True
    if inherited is not None:
        try:
            return date_bounds.intersect([inherited, *bounds]), []
        except ValueError as exc:
            return None, [str(exc)]
    for source in SOURCE_PRIORITY[has_lsid]:
        if tags_of_source := by_source[source]:
            try:
                if bounds:
                    observations = bounds + [
                        date_bounds.parse_date(tag.date, tag.calendar)
                        for tag in tags_of_source
                        if not tag.date.startswith(("<", ">"))
                    ]
                    result = date_bounds.intersect(observations)
                    if result.latest is not None:
                        return result, []
                    # A lower bound alone does not displace an upper date from
                    # the next eligible evidence source.
                    continue
                converted = _publication_dates_to_compare(tags_of_source)
            except ValueError as exc:
                return None, [f"invalid publication date for source {source}: {exc}"]
            if len(tags_of_source) > 1 and len(_unique_dates(converted)) > 1:
                return None, [
                    f"has multiple tags for source {source}: {tags_of_source}"
                ]
            try:
                result = date_bounds.intersect(
                    [date_bounds.parse_date(t.date, t.calendar) for t in tags_of_source]
                )
            except ValueError as exc:
                return None, [f"invalid publication date for source {source}: {exc}"]
            return (
                date_bounds.DateBounds(
                    result.earliest, result.latest, max(converted, key=len)
                ),
                [],
            )
    if bounds:
        try:
            return date_bounds.intersect(bounds), []
        except ValueError as exc:
            return None, [str(exc)]
    return None, []


def _publication_dates_to_compare(tags: Sequence[Any]) -> list[str]:
    if all(tag.calendar in (None, Calendar.gregorian) for tag in tags):
        # Preserve existing Gregorian precision and support for date ranges.
        return [tag.date for tag in tags]
    observations = []
    for tag in tags:
        calendar = tag.calendar or Calendar.gregorian
        if calendar is Calendar.gregorian and not re.fullmatch(
            r"[0-9]{4}(?:-[0-9]{2}(?:-[0-9]{2})?)?", tag.date
        ):
            raise ValueError(
                f"Cannot compare Gregorian range {tag.date!r} with a custom-calendar date"
            )
        adopted = dates.to_gregorian(tag.date, calendar)
        earliest, latest = dates.gregorian_bounds(tag.date, calendar)
        observations.append((adopted, earliest, latest))
    # Intersect compatible evidence before taking the latest possible day.
    # E.g. "an XIV / 1805" constrains the date to September–December 1805.
    earliest = max(start for _, start, _ in observations)
    latest = min(end for _, _, end in observations)
    if earliest <= latest:
        return [latest]
    return [adopted for adopted, _, _ in observations]


def _unique_dates(dates: Iterable[str]) -> set[str]:
    dates = set(dates)
    return {
        date
        for date in dates
        if not any(other != date and other.startswith(date) for other in dates)
    }


def get_rejected_publication_dates(art: Article) -> dict[DateSource, str]:
    excluded = get_unreliable_date_sources(
        art.citation_group, series=art.series, volume=art.volume, issue=art.issue
    )
    return {
        tag.source: excluded[tag.source]
        for tag in art.get_tags(art.tags, ArticleTag.PublicationDate)
        if tag.source in excluded
    }


@LINT.add("unreliable_publication_date")
def check_unreliable_publication_date(art: Article, cfg: LintConfig) -> Iterable[str]:
    rejected = get_rejected_publication_dates(art)
    if not rejected:
        return
    date, _, errors = infer_publication_date(art)
    if date is None and not errors:
        reasons = "; ".join(
            f"{source.name}: {reason}" for source, reason in rejected.items()
        )
        yield f"no supported automatic publication date after excluding {reasons}"


def infer_publication_date(art: Article) -> tuple[str | None, str | None, list[str]]:
    result, issue, errors = _infer_publication_bounds(art)
    return result.adopted if result else None, issue, errors


def _infer_publication_bounds(
    art: Article, *, path: tuple[Article, ...] = ()
) -> tuple[date_bounds.DateBounds | None, str | None, list[str]]:
    if art in path:
        return (
            None,
            None,
            [
                "circular publication-date reference: "
                + " -> ".join(a.name for a in (*path, art))
            ],
        )
    path = (*path, art)
    inherited = None
    issue = None
    if art.type in (ArticleType.CHAPTER, ArticleType.SUPPLEMENT):
        if parent := art.parent:
            inherited, _, errors = _infer_publication_bounds(parent, path=path)
            if errors:
                return None, None, errors
            if (
                inherited is None
                and parent.year
                and not get_rejected_publication_dates(parent)
            ):
                try:
                    inherited = date_bounds.parse_date(parent.year)
                except ValueError as exc:
                    return None, None, [f"invalid parent publication date: {exc}"]
    elif data := infer_publication_date_from_issue_date(art):
        date, issue = data
        try:
            inherited = date_bounds.parse_date(date)
        except ValueError as exc:
            return None, issue, [f"invalid issue publication date: {exc}"]
    # Parent/issue dates retain their existing precedence, but their actual
    # bounds (not merely the adopted cutoff) must satisfy local constraints.
    result, errors = _infer_publication_bounds_from_tags(
        art.tags,
        path=path,
        inherited=inherited,
        excluded_sources=get_rejected_publication_dates(art),
    )
    return result, issue, errors


def infer_publication_date_from_issue_date(
    art: Article,
) -> tuple[str, str | None] | None:
    if (
        art.type is ArticleType.JOURNAL
        and art.citation_group
        and art.volume
        and art.start_page
        and art.end_page
        and parse_page_number(art.start_page) is not None
        and parse_page_number(art.end_page) is not None
    ):
        try:
            issue_date = IssueDate.find_matching_issue(
                art.citation_group,
                art.series,
                art.volume,
                art.start_page,
                art.end_page,
                issue=art.issue,
            )
            if isinstance(issue_date, IssueDate):
                return issue_date.get_gregorian_date(), issue_date.issue
        except ValueError:
            # Invalid source dates/calendar tags are reported by IssueDate lint.
            return None
    return None


@LINT.add("year")
def check_year(art: Article, cfg: LintConfig) -> Iterable[LintResult]:
    if art.kind is ArticleKind.alternative_version:
        return
    if art.year is not None:
        # use hyphens
        year = art.year.replace("–", "-")

        # remove spaces around the dash
        if match := re.match(r"(\d{4})\s+-\s+(\d{4})", year):
            year = f"{match.group(1)}-{match.group(2)}"

        yield from _maybe_clean(art, "year", year, cfg)

        if art.year != "undated" and not helpers.is_valid_date(art.year):
            yield f"invalid year {art.year!r}"
        if helpers.is_date_range(art.year) and not any(
            art.get_tags(art.tags, ArticleTag.MustUseChildren)
        ):
            yield f"must have MustUseChildren tag because date is a range: {art.year}"

    result, issue, messages = _infer_publication_bounds(art)
    inferred = result.adopted if result else None
    yield from messages
    if (
        inferred is None
        and not messages
        and result is not None
        and result.earliest is not None
        and art.year
        and helpers.is_valid_date(art.year)
    ):
        actual = date_bounds.parse_date(art.year)
        if actual.latest is not None and actual.latest < result.earliest:
            yield f"year {art.year} precedes publication lower bound {result.earliest}"
    if issue is not None and issue != art.issue:
        message = f"issue mismatch: inferred {issue}, actual {art.issue}"
        if art.issue is None:
            yield field_issue(message, art, "issue", issue)
        else:
            yield message

    if inferred is not None and inferred != art.year:
        # Ignore obviously wrong ones (though eventually we should retire this)
        if (
            inferred.startswith("20")
            and art.year is not None
            and art.numeric_year() < 1990
        ):
            return
        is_more_specific = helpers.is_more_specific_date(inferred, art.year)
        if is_more_specific:
            message = f"tags yield more specific date {inferred} instead of {art.year}"
        else:
            message = f"year mismatch: inferred {inferred}, actual {art.year}"
        can_autofix = is_more_specific
        try:
            inferred_year = int(inferred[:4])
        except ValueError:
            return
        if art.year is None or (
            inferred_year is not None
            and not has_new_names(art)
            and abs(art.numeric_year() - inferred_year) <= 1
        ):
            can_autofix = True
        if can_autofix:
            yield field_issue(message, art, "year", inferred)
        else:
            yield message


@LINT.add("precise_date")
def check_precise_date(art: Article, cfg: LintConfig) -> Iterable[str]:
    if art.citation_group is None:
        return
    if not art.citation_group.has_tag(CitationGroupTag.MustHavePreciseDate):
        return
    if not has_new_names(art):
        return
    if art.year is not None and "-" not in art.year:
        yield f"is in {art.citation_group} but has imprecise date {art.year}"


def get_next_article_with_earlier_date(art: Article) -> Article | None:
    group = models.citation_group.ordering.get_group_for_article(art)
    if group is None:
        return None
    index = group.index(art)
    if index == len(group) - 1:
        return None
    next = group[index + 1]
    my_date = art.get_date_object()
    next_date = next.get_date_object()
    if my_date <= next_date:
        return None
    return next


@LINT.add(
    "date_order", clear_caches=lambda: models.citation_group.ordering.clear_all_caches()
)
def check_date_ordering(art: Article, cfg: LintConfig) -> Iterable[LintResult]:
    if art.citation_group is None:
        return
    if art.citation_group.type is not ArticleType.JOURNAL:
        return
    next = get_next_article_with_earlier_date(art)
    if next is None:
        return

    # TODO: Eventually remove these conditions.
    if not LINT.is_ignoring_lint(art, "date_order"):
        if art.numeric_year() > 2010:
            return None  # online publishing is too thoroughly out of order
        if art.year is not None:
            my_date = art.get_date_object()
            next_date = next.get_date_object()
            if my_date.year == next_date.year and "-" not in art.year:
                return None
            if (
                my_date.year == next_date.year
                and my_date.month == next_date.month
                and art.year.count("-") == 1
            ):
                return None
            # For now only consider cases where the year conflicts
            if my_date.year == next_date.year:
                return None

    models.citation_group.ordering.clear_cache_for_cg(art.citation_group)
    next = get_next_article_with_earlier_date(art)
    if next is None:
        return
    if not LINT.is_ignoring_lint(art, "date_order"):
        print("- next: ", end="")
        next.display()
        print("- self: ", end="")
        art.display()
    yield LintIssue(
        f"date {art.year} is after next article {next.year} for {next!r}",
        hint=(
            "This lint aims to flag suspicious dates. If papers were genuinely "
            "published out of order, it's OK to use IgnoreLint to suppress this lint."
        ),
    )


@LINT.add("infer_precise_date")
def infer_precise_date(art: Article, cfg: LintConfig) -> Iterable[LintResult]:
    siblings = get_inferred_date_from_position(art)
    if siblings is None:
        return
    before, after = siblings
    message = (
        f"inferred publication date of {after.year} based on position between"
        f" {before!r} and {after!r}"
    )
    yield field_issue(message, art, "year", after.year)


def get_inferred_date_from_position(art: Article) -> tuple[Article, Article] | None:
    if (
        art.citation_group is None
        or art.volume is None
        or art.start_page is None
        or art.year is None
        or not art.start_page.isnumeric()
        or "-" in art.year
    ):
        return None
    start_page = int(art.start_page)
    # If there is a DOI, we can get more reliable data
    if art.doi is not None:
        return None
    siblings = [
        art
        for art in Article.select_valid().filter(
            Article.citation_group == art.citation_group,
            Article.series == art.series,
            Article.volume == art.volume,
            Article.year.contains("-"),
        )
        if art.start_page is not None
        and art.start_page.isnumeric()
        and art.has_tag(ArticleTag.PublicationDate)
        and (
            not get_rejected_publication_dates(art)
            or infer_publication_date(art)[0] == art.year
        )
    ]
    if len(siblings) <= 1:
        return None
    siblings = sorted(siblings, key=lambda sibling: int(sibling.start_page or ""))
    index = bisect.bisect_left(
        siblings, start_page, key=lambda sibling: int(sibling.start_page or "")
    )
    if index == 0 or index == len(siblings):
        return None
    if siblings[index - 1].year != siblings[index].year:
        return None
    return siblings[index - 1], siblings[index]


@LINT.add("unsupported_year")
def check_unsupported_year(art: Article, cfg: LintConfig) -> Iterable[str]:
    if not has_unsupported_publication_date(art):
        return
    yield f"precise date {art.year} is not supported by any evidence"


def has_unsupported_publication_date(art: Article) -> bool:
    if art.year is None or "-" not in art.year or helpers.is_date_range(art.year):
        return False
    if art.has_tag(ArticleTag.PublicationDate) or art.has_tag(
        ArticleTag.PublishedBefore
    ):
        return False
    if infer_publication_date_from_issue_date(art) is not None:
        return False
    if (
        (
            art.type in (ArticleType.CHAPTER, ArticleType.SUPPLEMENT)
            or art.kind is ArticleKind.alternative_version
        )
        and art.parent is not None
        and art.parent.year == art.year
        and not has_unsupported_publication_date(art.parent)
    ):
        return False
    return True


@functools.cache
def get_pdf_publication_date_evidence(
    art: Article,
) -> tuple[PublicationDateEvidence, ...]:
    """Extract evidence from the Article PDF without consulting ``Article.year``."""
    pdf_article = art
    if art.is_virtual:
        if not isinstance(art.virtual_origin, Article):
            return ()
        pdf_article = art.virtual_origin
    try:
        pages = pdf_article.get_all_pdf_pages()
    except OSError, ValueError, subprocess.CalledProcessError:
        return ()
    return extract_publication_date_evidence(pages, art.title or pdf_article.title)


def _internal_publication_date_tags(art: Article) -> tuple[Any, ...]:
    return tuple(
        tag
        for tag in art.get_tags(art.tags, ArticleTag.PublicationDate)
        if tag.source is DateSource.internal
    )


def _publication_date_comment(evidence: PublicationDateEvidence) -> str:
    return (
        f'Printed on PDF page {evidence.page_number} as "{evidence.matched_text}" '
        f"({evidence.kind})."
    )


@LINT.add(
    "infer_internal_publication_date",
    disabled=True,
    required_resources={LintResource.SLOW},
    clear_caches=get_pdf_publication_date_evidence.cache_clear,
)
def infer_internal_publication_date(
    art: Article, cfg: LintConfig
) -> Iterable[LintResult]:
    """Add a uniquely supported internal PublicationDate without changing year."""
    if _internal_publication_date_tags(art):
        return
    evidence = get_pdf_publication_date_evidence(art)
    dates = {item.date for item in evidence}
    if len(dates) != 1:
        return
    (date,) = dates
    witness = next(item for item in evidence if item.date == date)
    tag = ArticleTag.PublicationDate(
        DateSource.internal, date, comment=_publication_date_comment(witness)
    )
    message = f"adding internal PublicationDate tag from PDF evidence: {tag}"
    yield add_tag_issue(message, art, tag)


@LINT.add(
    "internal_publication_date_matches_pdf",
    required_resources={LintResource.SLOW},
    clear_caches=get_pdf_publication_date_evidence.cache_clear,
)
def internal_publication_date_matches_pdf(
    art: Article, cfg: LintConfig
) -> Iterable[str]:
    """Require exact agreement between internal tags and independent PDF evidence."""
    tags = _internal_publication_date_tags(art)
    if not tags:
        return
    evidence = get_pdf_publication_date_evidence(art)
    dates = {item.date for item in evidence}
    if not dates:
        return
    evidence_text = "; ".join(
        f"{item.date} on PDF page {item.page_number} as {item.matched_text!r}"
        for item in evidence
    )
    for tag in tags:
        if tag.date.startswith(("<", ">")):
            # Bounds are interpreted evidence, not literal issue-date imprints.
            continue
        if tag.calendar not in (None, Calendar.gregorian):
            # PDF extraction has no calendar provenance. A raw numeric date in
            # another calendar cannot be compared to its Gregorian candidates.
            continue
        if tag.date in dates:
            continue
        yield (
            f"internal PublicationDate {tag.date!r} does not exactly match PDF "
            f"publication-date evidence: {evidence_text}"
        )


_JSTOR_URL_REGEX = r"https?://www\.jstor\.org/stable/(\d+)"
_JSTOR_DOI_PREFIX = "10.2307/"


def is_valid_hdl(hdl: str) -> bool:
    return bool(re.fullmatch(r"^\d+(\.\d+)?\/\S+$", hdl))


def _set_or_replace_url_issue(message: str, art: Article, url: str) -> LintIssue:
    fixes = [field_fix(art, "url", url)]
    if art.url:
        fixes.append(add_tag_fix(art, ArticleTag.AlternativeURL(art.url)))
    return fixes_issue(message, *fixes)


def _clear_url_and_add_tag_issue(
    message: str, art: Article, tag: ArticleTag
) -> LintIssue:
    return fixes_issue(message, add_tag_fix(art, tag), field_fix(art, "url", None))


def is_valid_doi(doi: str) -> bool:
    return bool(re.fullmatch(r"^10\.[A-Za-z0-9\.\/\[\]<>\-;:_()+#]+$", doi))


@LINT.add("must_have_url")
def check_must_have_url(art: Article, cfg: LintConfig) -> Iterable[str]:
    if art.citation_group is None:
        return
    if not art.citation_group.has_tag(CitationGroupTag.MustHaveURL):
        return
    url = art.geturl()
    if url is not None:
        tag = art.citation_group.get_tag(CitationGroupTag.URLPattern)
        if tag is not None:
            if not re.fullmatch(tag.text, url):
                yield f"url {url} does not match pattern {tag.text!r}"
        return
    yield f"has no URL, but is in {art.citation_group}"


@LINT.add("must_have_publisher")
def check_must_have_publisher(art: Article, cfg: LintConfig) -> Iterable[str]:
    if art.type is not ArticleType.BOOK:
        return
    if art.citation_group is not None and art.publisher is not None:
        return
    if not has_new_names(art):
        return
    if art.citation_group is None:
        yield "book is missing citation group"
    if art.publisher is None:
        yield "book is missing publisher"


@LINT.add("url")
def check_url(art: Article, cfg: LintConfig) -> Iterable[LintResult]:
    if art.url is None:
        return
    parsed_url = urlparse.parse_url(art.url)
    match parsed_url:
        case urlparse.HDLUrl(hdl, query=None):
            message = f"inferred HDL {hdl} from url {art.url}"
            if api_is_hdl_valid(hdl):
                yield _clear_url_and_add_tag_issue(message, art, ArticleTag.HDL(hdl))
            else:
                yield message
            return
        case urlparse.HDLUrl(hdl, query=query):
            parsed = urllib.parse.parse_qs(query)
            urlappend_list = parsed.get("urlappend", [])
            if urlappend_list and len(urlappend_list) == 1:
                urlappend = urllib.parse.unquote(urlappend_list[0])
                message = f"inferred HDL {hdl} (with urlappend={urlappend}) from url {art.url}"
                if api_is_hdl_valid(hdl):
                    yield _clear_url_and_add_tag_issue(
                        message, art, ArticleTag.HDL(hdl, urlappend=urlappend)
                    )
                else:
                    yield message
                return
        case urlparse.JStorUrl(jstor_id):
            message = f"inferred JStor id {jstor_id} from url {art.url}"
            yield _clear_url_and_add_tag_issue(message, art, ArticleTag.JSTOR(jstor_id))
        case urlparse.DOIURL(doi):
            message = f"inferred DOI {doi} from url {art.url}"
            yield fields_issue(message, (art, "doi", doi), (art, "url", None))
        case urlparse.PMCUrl(pmc_id):
            message = f"inferred PMC id {pmc_id} from url {art.url}"
            yield _clear_url_and_add_tag_issue(message, art, ArticleTag.PMC(pmc_id))
        case urlparse.PubMedUrl(pmid):
            message = f"inferred PMID {pmid} from url {art.url}"
            yield _clear_url_and_add_tag_issue(message, art, ArticleTag.PMID(pmid))
        case urlparse.BhlPart(part_id):
            if art.doi is None:
                expected_doi = f"10.5962/bhl.part.{part_id}"
                if models.article.api_data.is_doi_valid(expected_doi):
                    message = f"inferred DOI {expected_doi} from BHL part url {art.url}"
                    yield field_issue(message, art, "doi", expected_doi)
                    return
        case urlparse.DeepBlueUrl(handle, _):
            message = f"inferred HDL {handle} from url {art.url}"
            if api_is_hdl_valid(handle):
                yield _clear_url_and_add_tag_issue(message, art, ArticleTag.HDL(handle))
            else:
                yield message

    if art.url is not None:
        stringified = str(parsed_url)
        if stringified != art.url:
            message = f"reformatted url to {parsed_url} from {art.url}"
            yield field_issue(message, art, "url", stringified)

        for message in parsed_url.lint():
            yield f"URL {art.url}: {message}"


@LINT.add("doi", requires_network=True)
def check_doi(art: Article, cfg: LintConfig) -> Iterable[LintResult]:
    if art.doi is None:
        return
    cleaned = urllib.parse.unquote(art.doi)
    for prefix in ("https://doi.org/", "http://doi.org/", "doi:"):
        cleaned = cleaned.removeprefix(prefix)
    yield from _maybe_clean(art, "doi", cleaned, cfg)
    if not is_valid_doi(art.doi):
        yield f"invalid doi {art.doi!r}"
    if not models.article.api_data.is_doi_valid(art.doi):
        yield f"DOI {art.doi!r} does not resolve"
    if art.doi.startswith(_JSTOR_DOI_PREFIX) and not art.has_tag(ArticleTag.JSTOR):
        jstor_id = art.doi.removeprefix(_JSTOR_DOI_PREFIX).removeprefix("/")
        if jstor_id.isnumeric():
            message = (
                f"inferred JStor id {jstor_id} from doi {art.doi} (CG"
                f" {art.citation_group})"
            )
            yield add_tag_issue(message, art, ArticleTag.JSTOR(jstor_id))


@LINT.add("bhl_item_from_bibliography", requires_network=True)
def bhl_item_from_bibliography(art: Article, cfg: LintConfig) -> Iterable[LintResult]:
    if art.url is None:
        return
    match urlparse.parse_url(art.url):
        case urlparse.BhlBibliography(bib_id):
            metadata = bhl.get_title_metadata(bib_id)
            if "Items" in metadata and len(metadata["Items"]) == 1:
                item_id = metadata["Items"][0]["ItemID"]
                new_url = f"https://www.biodiversitylibrary.org/item/{item_id}"
                message = f"inferred BHL item {item_id} from bibliography {art.url}"
                yield field_issue(message, art, "url", new_url)


@LINT.add("bhl_part_from_page", requires_network=True)
def bhl_part_from_page(art: Article, cfg: LintConfig) -> Iterable[LintResult]:
    if art.url is None or art.title is None:
        return
    parsed = urlparse.parse_url(art.url)
    if not isinstance(parsed, urlparse.BhlPage):
        return
    metadata = bhl.get_page_metadata(parsed.page_id)
    if "ItemID" not in metadata:
        return
    item_metadata = bhl.get_item_metadata(int(metadata["ItemID"]))
    if item_metadata is None or "Parts" not in item_metadata:
        return
    matching_part = None
    for part in item_metadata["Parts"]:
        if helpers.simplify_string(part["Title"]) != helpers.simplify_string(art.title):
            continue
        part_metadata = bhl.get_part_metadata(part["PartID"])
        if "StartPageID" not in part_metadata:
            continue
        if str(part_metadata["StartPageID"]) == str(parsed.page_id):
            matching_part = part
            break
    if matching_part is None:
        return
    message = f"inferred BHL part {matching_part['PartID']} from page {art.url}"
    yield field_issue(
        message, art, "url", str(urlparse.BhlPart(matching_part["PartID"]))
    )


@LINT.add("item_file")
def check_item_file(art: Article, cfg: LintConfig) -> Iterable[LintResult]:
    tags = list(art.get_tags(art.tags, ArticleTag.ItemFile))
    extra = list(art.get_tags(art.tags, ArticleTag.AuxiliaryPageRange))
    if not tags:
        if extra:
            yield "AuxiliaryPageRange requires a primary ItemFile tag"
        return
    if len(tags) > 1:
        yield "multiple ItemFile tags; only one primary range is supported"
    ranges = sorted((tag.start_page, tag.end_page) for tag in (*tags, *extra))
    if any(start < 1 or end < start for start, end in ranges):
        yield "PDF page range must be positive and ordered"
    if any(left[1] >= right[0] for left, right in pairwise(ranges)):
        yield "ItemFile PDF ranges overlap"
    if extra and art.kind.is_electronic():
        yield "AuxiliaryPageRange is only supported on ItemFile-backed Articles"
    if art.kind not in (
        ArticleKind.electronic,
        ArticleKind.alternative_version,
        ArticleKind.reference,
        ArticleKind.part,
    ):
        yield f"ItemFile tag is incompatible with kind {art.kind.name}"
    for tag in tags:
        if tag.start_page < 1 or tag.end_page < tag.start_page:
            yield "ItemFile PDF page range must be positive and ordered"
        yield from _item_file_metadata_errors(art, tag.item_file)


def _item_file_metadata_errors(art: Article, itf: models.ItemFile) -> Iterable[str]:
    if art.citation_group is not None and art.citation_group != itf.citation_group:
        yield f"Citation group mismatch between Article and ItemFile {itf}"
    if art.volume is not None and art.volume not in itf.get_allowed_volumes():
        yield f"Volume mismatch between Article ({art.volume}) and ItemFile {itf}"
    if art.series != itf.series:
        yield f"Series mismatch between Article ({art.series}) and ItemFile {itf}"
    # An ItemFile can contain an entire volume, so an absent issue is fine.
    if art.issue is not None and itf.issue is not None and art.issue != itf.issue:
        yield f"Issue mismatch between Article ({art.issue}) and ItemFile {itf}"


@LINT.add("item_file_pdf", required_resources={LintResource.SLOW})
def check_item_file_pdf(art: Article, cfg: LintConfig) -> Iterable[str]:
    for tag in art.get_tags(art.tags, ArticleTag.ItemFile):
        try:
            extra = tuple(
                (extra.start_page, extra.end_page)
                for extra in art.get_tags(art.tags, ArticleTag.AuxiliaryPageRange)
            )
            bound = art.get_pdf_reference()
            if bound is not None:
                source = art.get_pdf_source()
                assert source is not None
                source.validate()
            else:
                item_source = tag.item_file.get_pdf_source()
                source = (
                    library_source(
                        PDFReference(
                            item_source.reference.file,
                            tag.start_page,
                            tag.end_page,
                            extra,
                        )
                    )
                    if isinstance(item_source.reference, PDFReference)
                    else PDFSource(
                        item_source.path, tag.start_page, tag.end_page, extra
                    )
                )
                source.validate()
        except NotAvailableOffline:
            yield "ItemFile content unavailable offline; metadata backing is retained"
        except (OSError, ValueError, RuntimeError) as exc:
            yield f"Invalid ItemFile PDF backing: {exc}"


@LINT.add(
    "infer_item_file", requires_network=True, required_resources={LintResource.SLOW}
)
def infer_item_file(art: Article, cfg: LintConfig) -> Iterable[LintResult]:
    if not art.ispdf() or art.has_tag(ArticleTag.ItemFile):
        return
    if art.is_virtual and art.virtual_origin is None:
        return
    source_art = art.virtual_origin if art.is_virtual else art
    assert isinstance(source_art, Article)
    candidates = list(art.get_matching_item_files())
    matches: list[tuple[ArticleTag, str]] = []
    diagnostics = []
    failed = False
    for item in candidates:
        errors = list(_item_file_metadata_errors(art, item))
        if errors:
            diagnostics.extend(errors)
            continue
        try:
            article_source = source_art.get_pdf_source()
            if article_source is None:
                continue
            ranges = matching_ranges(
                article_source,
                item.get_pdf_source(),
                cache_dir=item.get_pdf_matching_cache_dir(),
                start_label=art.start_page,
                end_label=art.end_page,
                progress=lambda message: print(
                    f"{{{art.name}}}: {message} [infer_item_file]", flush=True
                ),
            )
        except (OSError, ValueError, RuntimeError, NotAvailableOffline) as exc:
            yield f"Could not compare ItemFile {item}: {exc}"
            failed = True
            continue
        matches.extend(
            (
                ArticleTag.ItemFile(item, match.start_page, match.end_page),
                match.evidence,
            )
            for match in ranges.matches
        )
        diagnostics.append(f"{item}: {ranges.diagnostic}")
    if len(matches) == 1 and not failed:
        tag, evidence = matches[0]
        yield add_tag_issue(
            f"inferred ItemFile range from shared source ID: {tag} ({evidence})",
            art,
            tag,
        )
    elif cfg.verbose:
        # Failure to infer an optional link is not a database error. Keep these
        # details available for investigation without creating manual lint work.
        if len(matches) > 1:
            print(
                f"{art}: ambiguous ItemFile PDF match: {len(matches)} matching ranges"
            )
        elif candidates and not failed:
            print(
                f"{art}: could not establish a unique contiguous ItemFile PDF range: "
                + "; ".join(diagnostics)
            )


@LINT.add("item_file_consistency", requires_network=True)
def check_item_file_consistency(art: Article, cfg: LintConfig) -> Iterable[str]:
    """If Article has a BHL URL (page, part, or item), and an ItemFile exists for the
    same BHL item id, check that citation_group and volume match between them.

    This helps keep Articles and ItemFiles consistent when both reference the
    same underlying BHL item.
    """
    for itf in art.get_matching_item_files():
        # Compare citation group if both present
        if art.citation_group is not None and itf.citation_group is not None:
            if art.citation_group != itf.citation_group:
                yield (
                    f"Citation group mismatch between Article "
                    f"({art.citation_group}) and ItemFile {itf} ({itf.citation_group})"
                )

        # Compare volume if both present
        if art.volume is not None:
            allowed = list(itf.get_allowed_volumes())
            if art.volume not in allowed:
                yield (
                    f"Volume mismatch between Article "
                    f"({art.volume}) and ItemFile {itf} ({', '.join(allowed) if allowed else 'none'})"
                )
        if art.series != itf.series:
            yield (
                f"Series mismatch between Article "
                f"({art.series}) and ItemFile {itf} ({itf.series})"
            )


@LINT.add("infer_item_file_url", requires_network=True)
def infer_item_file_url(art: Article, cfg: LintConfig) -> Iterable[LintResult]:
    if art.url is None:
        return
    item_id = bhl.get_bhl_item_from_url(art.url)
    if item_id is None:
        return
    item_metadata = bhl.get_item_metadata(item_id)
    if item_metadata is None:
        return
    source_id = item_metadata["SourceIdentifier"]
    expected_filename = f"{source_id}.pdf"
    try:
        itf = (
            models.ItemFile.select_valid()
            .filter(models.ItemFile.filename == expected_filename)
            .get()
        )
    except models.ItemFile.DoesNotExist:
        return
    expected_url = f"https://www.biodiversitylibrary.org/item/{item_id}"
    if itf.url is None:
        yield field_issue(
            f"setting URL to {expected_url} on ItemFile {itf}", itf, "url", expected_url
        )
    elif itf.url != expected_url:
        yield f"ItemFile {itf} has URL {itf.url} but expected {expected_url}"


def _get_bhl_page_ids_from_names(art: Article) -> set[int]:
    new_names = list(art.get_new_names())
    if not new_names:
        return set()
    known_pages = [
        tag
        for nam in new_names
        for tag in nam.get_tags(nam.type_tags, models.name.TypeTag.AuthorityPageLink)
    ]
    bhl_page_ids = set()
    for tag in known_pages:
        match urlparse.parse_url(tag.url):
            case urlparse.BhlPage(page_id):
                bhl_page_ids.add(page_id)
    return bhl_page_ids


MISSING_BHL_LINK_HINT = "Check the actual volume and issue in BHL. If the article cannot be found, add an IgnoreLint tag."


@LINT.add("must_have_bhl_from_names", requires_network=True)
def must_have_bhl_url_from_names(art: Article, cfg: LintConfig) -> Iterable[LintResult]:
    if not should_look_for_bhl_url(art):
        return
    bhl_page_ids = _get_bhl_page_ids_from_names(art)
    if not bhl_page_ids:
        return
    yield LintIssue(
        f"has new names with BHL page IDs {bhl_page_ids} but no BHL URL",
        hint=MISSING_BHL_LINK_HINT,
    )


@LINT.add("bhl_page_from_names", requires_network=True)
def infer_bhl_page_from_names(art: Article, cfg: LintConfig) -> Iterable[LintResult]:
    if not should_look_for_bhl_url(art):
        if cfg.verbose:
            print(f"{art}: not looking for BHL URL")
        return
    bhl_page_ids = _get_bhl_page_ids_from_names(art)
    if not bhl_page_ids:
        if cfg.verbose:
            print(f"{art}: no BHL page IDs from names")
        return
    item_ids = set()
    for page_id in bhl_page_ids:
        metadata = bhl.get_page_metadata(page_id)
        if "ItemID" in metadata:
            item_ids.add(int(metadata["ItemID"]))
    if len(item_ids) > 1:
        yield f"names are on multiple BHL items: {item_ids} (from {bhl_page_ids})"
        return
    if not item_ids:
        if cfg.verbose:
            print(f"{art}: no BHL item IDs from names")
        return
    item_id = item_ids.pop()
    item_metadata = bhl.get_item_metadata(item_id)
    if art.title is None:
        if cfg.verbose:
            print(f"{art}: no title")
    elif item_metadata is not None and "Parts" in item_metadata:
        for part in item_metadata["Parts"]:
            simplified_part_title = helpers.simplify_string(part["Title"])
            simplified_my_title = helpers.simplify_string(art.title)
            if simplified_part_title != simplified_my_title:
                if cfg.verbose:
                    print(
                        f"{art}: title {art.title!r} ({simplified_my_title!r}) does not match part title"
                        f" {part['Title']!r} ({simplified_part_title!r})"
                    )
                continue
            part_id = part["PartID"]
            part_metadata = bhl.get_part_metadata(part_id)
            if part_metadata is None:
                if cfg.verbose:
                    print(f"{art}: no metadata for part {part_id}")
                continue
            part_page_ids = {page["PageID"] for page in part_metadata["Pages"]}
            if bhl_page_ids <= part_page_ids:
                message = f"inferred BHL part {part_id} from names"
                yield _set_or_replace_url_issue(
                    message, art, f"https://www.biodiversitylibrary.org/part/{part_id}"
                )
                return
            elif cfg.verbose:
                print(
                    f"{art}: not all known pages ({bhl_page_ids}) are in part {part_id} {part_page_ids}"
                )
    elif cfg.verbose:
        print(f"{art}: no item metadata for {item_id}")

    if art.start_page is None or art.end_page is None:
        if cfg.verbose:
            print(f"{art}: no start or end page")
        return

    start_page = art.start_page
    end_page = art.end_page
    possible_start_pages = bhl.get_possible_pages(item_id, start_page)
    possible_end_pages = bhl.get_possible_pages(item_id, end_page)
    if len(possible_start_pages) != len(possible_end_pages):
        if cfg.verbose:
            print(
                f"{art}: different number of possible start and end pages"
                f" {possible_start_pages} {possible_end_pages}"
            )
        return
    page_mapping = bhl.get_page_id_to_index(item_id)
    for possible_start_page, possible_end_page in zip(
        possible_start_pages, possible_end_pages, strict=True
    ):
        if not bhl.is_contiguous_range(
            item_id, possible_start_page, possible_end_page, page_mapping
        ):
            if cfg.verbose:
                print(
                    f"{art}: non-contiguous range {possible_start_page}–{possible_end_page}"
                )
            continue
        start_page_idx = page_mapping[possible_start_page]
        end_page_idx = page_mapping[possible_end_page]
        if not all(
            start_page_idx <= page_mapping[page_id] <= end_page_idx
            for page_id in bhl_page_ids
        ):
            if cfg.verbose:
                print(
                    f"{art}: not all known pages are in range {possible_start_page}–{possible_end_page}"
                )
            continue
        message = f"inferred BHL page {possible_start_page} from names"
        yield _set_or_replace_url_issue(
            message,
            art,
            f"https://www.biodiversitylibrary.org/page/{possible_start_page}",
        )


def should_look_for_bhl_url(art: Article) -> bool:
    if art.type is ArticleType.SUPPLEMENT:
        return False
    return not has_bhl_url(art)


def has_bhl_url(art: Article) -> bool:
    if art.url is None:
        return False
    return isinstance(urlparse.parse_url(art.url), urlparse.BhlUrl)


def get_bhl_page_id(art: Article) -> int | None:
    if art.url is None:
        return None
    match urlparse.parse_url(art.url):
        case urlparse.BhlPage(page_id):
            return page_id
        case urlparse.BhlPart(part_id):
            part_metadata = bhl.get_part_metadata(part_id)
            if part_metadata is not None and "StartPageID" in part_metadata:
                return part_metadata["StartPageID"]
    return None


def should_require_bhl_link(art: Article) -> bool:
    if LINT.is_ignoring_lint(art, "must_have_bhl"):
        return True
    match art.type:
        case ArticleType.JOURNAL:
            cg = art.citation_group
            if cg is None:
                return False
            year = art.numeric_year()
            if not cg.should_have_bhl_link_in_year(year):
                return False
            if art.addyear < "2024" and not has_new_names(art):
                return False
            return True
        case ArticleType.CHAPTER | ArticleType.PART:
            if art.parent is None:
                return False
            return has_bhl_url(art.parent)
        case ArticleType.BOOK:
            if art.numeric_year() > 1922:
                # probably not in BHL
                return False
            if art.geturl() is not None:
                # probably got it from elsewhere
                return False
            if art.addyear >= "2024":
                return True
            return has_new_names(art)
    return False


def has_new_names(art: Article) -> bool:
    if art.get_new_names().count() > 0 or art.get_classification_entries().count() > 0:
        return True
    for child in art.get_children():
        if has_new_names(child):
            return True
    return False


@LINT.add("must_have_bhl", requires_network=True)
def must_have_bhl_link(art: Article, cfg: LintConfig) -> Iterable[LintResult]:
    if not should_look_for_bhl_url(art):
        return
    if not should_require_bhl_link(art):
        return
    yield LintIssue("should have BHL link", hint=MISSING_BHL_LINK_HINT)


@LINT.add("bhl_page", requires_network=True)
def infer_bhl_page(
    art: Article, cfg: LintConfig = LintConfig()
) -> Iterable[LintResult]:
    if not should_look_for_bhl_url(art):
        return
    page_obj = get_inferred_bhl_page(art, cfg)
    if page_obj is None:
        return
    message = f"inferred BHL page {page_obj} from {art.start_page}–{art.end_page}"
    if art.url is not None:
        message += f" (replacing {art.url})"
    yield _set_or_replace_url_issue(message, art, page_obj.page_url)
    print(page_obj.page_url)


def get_inferred_bhl_page(art: Article, cfg: LintConfig) -> bhl.PossiblePage | None:
    if (
        art.start_page is None
        or art.end_page is None
        or art.year is None
        or art.title is None
    ):
        return None
    year = art.numeric_year()
    cg = art.get_citation_group()
    if art.type in (ArticleType.CHAPTER, ArticleType.PART) and art.parent is not None:
        url = art.parent.url
        if url is None:
            return None
        item_id = bhl.get_bhl_item_from_url(url)
        if item_id is None:
            return None
        start_pages = bhl.get_possible_pages(item_id, art.start_page)
        if len(start_pages) != 1:
            return None
        end_pages = bhl.get_possible_pages(item_id, art.end_page)
        if len(end_pages) != 1:
            return None
        page_mapping = bhl.get_page_id_to_index(item_id)
        if not bhl.is_contiguous_range(
            item_id, start_pages[0], end_pages[0], page_mapping
        ):
            return None
        page_metadata = bhl.get_page_metadata(start_pages[0])
        item_metadata = bhl.get_item_metadata(item_id)
        if (
            item_metadata is not None
            and art.volume is not None
            and "Volume" in item_metadata
            and isinstance(item_metadata["Volume"], str)
        ):
            vol_match = bhl.volume_matches(art.volume, item_metadata["Volume"])
        else:
            vol_match = False
        return bhl.PossiblePage(
            start_pages[0],
            art.start_page,
            contains_text=True,
            contains_end_page=True,
            year_matches=True,
            ocr_text=page_metadata.get("OCRText", ""),
            item_id=item_id,
            min_distance=0,
            volume_matches=vol_match,
        )
    else:
        if cg is None:
            return None
        title_ids = cg.get_bhl_title_ids()
        if not title_ids:
            return None
        contains_text = [art.title]
        start_page = art.start_page
        end_page = art.end_page
        possible_pages = sorted(
            bhl.find_possible_pages(
                title_ids,
                year=year,
                start_page=start_page,
                end_page=end_page,
                volume=art.volume,
                contains_text=contains_text,
            ),
            key=lambda page: page.sort_key(),
        )
    confident_pages = [page for page in possible_pages if page.is_confident]
    # Even if there is more than one, just pick the first
    if len(confident_pages) >= 1:
        return confident_pages[0]
    if not cfg.manual_mode:
        return None
    if cg is not None and not cg.should_have_bhl_link_in_year(year):
        return None
    if possible_pages:
        getinput.print_header(art.name)
        art.display()
        print(f"Unconfirmed pages found: {possible_pages}")
        for page in possible_pages[:4]:
            if page.min_distance >= 50:
                continue
            getinput.print_header(page)
            ocr_text = page.ocr_text.replace("\n\n", "\n")
            print(ocr_text)
            art.display()
            if getinput.yes_no("Is this the correct page?"):
                return page

        def open_urls() -> None:
            for page in possible_pages[:2]:
                print(page)
                subprocess.check_call(["open", page.page_url])

        callbacks = {**art.get_wrapped_adt_callbacks(), "u": open_urls}
        url_to_page = {page.page_url: page for page in possible_pages}
        choice = getinput.choose_one_by_name(list(url_to_page), callbacks=callbacks)
        if choice is None:
            return None
        print("Chose", choice, "for", art)
        return url_to_page[choice]
    return None


@LINT.add("bhl_page_from_other_articles", requires_network=True)
def infer_bhl_page_from_other_articles(
    art: Article, cfg: LintConfig = LintConfig()
) -> Iterable[LintResult]:
    if not should_look_for_bhl_url(art):
        return
    page_id = get_inferred_bhl_page_from_articles(art, cfg)
    if page_id is None:
        return
    message = f"inferred BHL page {page_id} from other articles in {art.citation_group} {art.volume}"
    if art.url is not None:
        message += f" (replacing {art.url})"
    page_url = f"https://www.biodiversitylibrary.org/page/{page_id}"
    yield _set_or_replace_url_issue(message, art, page_url)
    print(page_url)


def get_inferred_bhl_page_from_articles(art: Article, cfg: LintConfig) -> int | None:
    if art.volume is None:
        if cfg.verbose:
            print(f"{art}: no volume")
        return None
    if (
        art.start_page is None
        or art.end_page is None
        or not art.start_page.isnumeric()
        or not art.end_page.isnumeric()
    ):
        if cfg.verbose:
            print(f"{art}: no numeric page range")
        return None
    cg = art.get_citation_group()
    if cg is None:
        if cfg.verbose:
            print(f"{art}: no journal")
        return None
    other_articles = list(
        Article.select_valid().filter(
            Article.citation_group == cg,
            Article.volume == art.volume,
            Article.issue == art.issue,
            Article.url != None,
            Article.series == art.series,
        )
    )
    if not other_articles:
        if cfg.verbose:
            print(f"{art}: no other articles")
        return None
    inferred_pages: dict[int, set[Article]] = {}
    for other_art in other_articles:
        if other_art.numeric_year() != art.numeric_year():
            if cfg.verbose:
                print(f"{other_art}: different year")
            continue
        if other_art.url is None:
            if cfg.verbose:
                print(f"{other_art}: no URL")
            continue
        match urlparse.parse_url(other_art.url):
            case urlparse.BhlPage(page_id):
                existing_page_id = page_id
            case urlparse.BhlPart(part_id):
                part_metadata = bhl.get_part_metadata(part_id)
                existing_page_id = int(part_metadata["StartPageID"])
            case _:
                if cfg.verbose:
                    print(f"{other_art}: {other_art.url} is not a BHL page URL")
                continue
        if other_art.start_page == art.start_page:
            inferred_pages.setdefault(existing_page_id, set()).add(other_art)
        if other_art.start_page is None or not other_art.start_page.isnumeric():
            if cfg.verbose:
                print(f"{other_art}: {other_art.start_page} is not numeric")
            continue
        diff = int(art.start_page) - int(other_art.start_page)
        page_metadata = bhl.get_page_metadata(existing_page_id)
        item_id = int(page_metadata["ItemID"])

        # Check start page
        page_mapping, pages = bhl.get_filtered_pages_and_indices(item_id)
        existing_page_idx = page_mapping.get(existing_page_id)
        if existing_page_idx is None:
            if cfg.verbose:
                print(f"{other_art}: no index for page {existing_page_id}")
            continue
        expected_page_idx = existing_page_idx + diff
        if not (0 <= expected_page_idx < len(pages)):
            if cfg.verbose:
                print(f"{other_art}: {expected_page_idx} is out of range")
            continue
        inferred_page_id = pages[expected_page_idx]["PageID"]
        if diff > 0:
            start = existing_page_id
            end = inferred_page_id
        else:
            start = inferred_page_id
            end = existing_page_id
        if not bhl.is_contiguous_range(
            item_id,
            start,
            end,
            allow_unnumbered=False,
            verbose=cfg.verbose,
            ignore_plates=True,
        ):
            if cfg.verbose:
                print(
                    f"{other_art}: {existing_page_id} and {inferred_page_id} are not"
                    " contiguous"
                )
            continue

        # Check end page
        this_art_diff = int(art.end_page) - int(art.start_page)
        expected_end_page_idx = expected_page_idx + this_art_diff
        if not (0 <= expected_end_page_idx < len(pages)):
            if cfg.verbose:
                print(
                    f"{other_art}: end page index {expected_end_page_idx} is out of range"
                )
            continue
        inferred_end_page_id = pages[expected_end_page_idx]["PageID"]
        if not bhl.is_contiguous_range(
            item_id,
            inferred_page_id,
            inferred_end_page_id,
            allow_unnumbered=False,
            verbose=cfg.verbose,
            ignore_plates=True,
        ):
            if cfg.verbose:
                print(
                    f"{other_art}: start {inferred_page_id} and end {inferred_end_page_id} are not"
                    " contiguous"
                )
            continue

        possible_pages = bhl.get_possible_pages(item_id, art.start_page)
        if inferred_page_id not in possible_pages:
            if cfg.verbose:
                print(
                    f"{other_art}: {inferred_page_id} not in possible pages {possible_pages}"
                )
            continue
        inferred_pages.setdefault(inferred_page_id, set()).add(other_art)
    if len(inferred_pages) != 1:
        if cfg.verbose:
            print(f"{art}: no single inferred page from other names ({inferred_pages})")
        if inferred_pages and cfg.interactive:
            for page_id, arts in inferred_pages.items():
                url = f"https://www.biodiversitylibrary.org/page/{page_id}"
                getinput.print_header(f"{url} ({len(arts)})")
                subprocess.check_call(["open", url])
                for other_art in arts:
                    print(f"- {other_art!r}")
            art.edit()
        return None
    (inferred_page_id,) = inferred_pages
    return inferred_page_id


# remove final period and curly quotes, italicize cyt b, other stuff
_TITLE_REGEXES = [
    # clean up HTML tags Zootaxa likes to put in
    (r"<(\/)?em>", r"<\1i>"),
    (r"<\/?(p|strong)>", ""),
    (r"<br />", ""),
    # remove stuff like final periods
    (r"(?<!\\)\.$|^\s+|\s+$|(?<=^<i>)\s+|<i><\/i>|☆", ""),
    # get rid of curly quotes
    (r'^" |(?<= )" |&quot;', '"'),
    (r"[`‘’]", "'"),
    # italicize cyt b
    (r"(?<=\bcytochrome[- ])b\b", "_b_"),
    # lowercase and normalize i tags
    (r"(<|<\/)I(?=>)", r"\1i"),
    (r"([,:();]+)<\/i>", r"</i>\1"),
    (r"<i>([,:();]+)", r"\1<i>"),
    (r"<\/i>\s+<i>|\s+", " "),
    (r"(?<![ \"'\-\(])<i>", " _"),
    (r"</i>(?![ \"'\-\),\.])", "_ "),
    (r"</?i>", "_"),
    (r"_ _", " "),
    (r"\s+", " "),
    (r'(?<=[ (])_(["\'])([A-Z][a-z \.]+)\1_(?=[ ,)])', r"\1_\2_\1"),
    (r'(?<=[ (])"_([A-Z][a-z \.]+)"(?=[ ,)])', r'_"\1"'),
    (r"(?<=[ (])_([A-Z][\.a-z ]+), ([A-Za-z\., ]+)_(?=[ ,)])", r"_\1_, _\2_"),
    (r"_([A-Z][a-z]+) \(([A-Z][a-z]+)\) ([a-z]+)_", r"_\1_ (_\2_) _\3_"),
    (r"_([A-Z][a-z]+) \(([A-Z][a-z]+)_\)", r"_\1_ (_\2_)"),
    (r"_(([A-Z][a-z]+ )?[a-z]+)([-\N{EN DASH}])([a-z]+)_", r"_\1_\3_\4_"),
    (r"_([A-Z][a-z]+)?([-\N{EN DASH}])([A-Z][a-z]+)_", r"_\1_\2_\3_"),
    (r"\)\._(?= |$)", r"_)."),
    (r"(^| )_\?([A-Z][a-z])", r"\1?_\2"),
    (r"\(_([A-Z][a-z]+)\) ([a-z]+)_", r"\(_\1_\) _\2_"),
    (r",_ ", "_, "),
    (r" _(\()?([A-Za-z]+\??)\)_( |$)", r" \1_\2_)\3"),
    (r" _([A-Za-z ]+)\?_(?= |$)", r" _\1_?"),
    (r"_'([A-Z][a-z]+)' ([a-z]+)_", r"'_\1_' _\2_"),
]


@LINT.add("title")
def check_title(art: Article, cfg: LintConfig) -> Iterable[LintResult]:
    if art.title is None:
        return
    new_title = art.title
    for regex, replacement in _TITLE_REGEXES:
        new_title = re.sub(regex, replacement, new_title)
    yield from _maybe_clean(art, "title", new_title, cfg)
    # DOI titles tend to produce this kind of mess
    if re.search(r"[A-Z] [A-Z] [A-Z]", new_title):
        yield f"spaced caps in title {art.title!r}"
    if re.search("<(?!sub|sup|/sub|/sup)", new_title):
        yield f"possible HTML tag in {art.title!r}"
    yield from md_lint(new_title)


CONTEXTS = {"2_n": False, "n_=": True, "p_3": True}


def md_lint(text: str) -> Iterable[str]:
    italics_start = None
    last_i = len(text) - 1
    for i, c in enumerate(text):
        if c == "_":
            is_closing = None
            if i == 0:
                is_closing = False
            elif i == last_i:
                is_closing = True
            if is_closing is None:
                previous = text[i - 1]
                next = text[i + 1]
                if previous == " ":
                    is_closing = False
                elif next == " ":
                    is_closing = True
                elif previous in (
                    "(",
                    "\N{EM DASH}",
                    "\N{EN DASH}",
                    "[",
                    "'",
                    '"',
                    "-",
                    "=",
                    "/",
                    "†",
                    "?",
                    "«",
                    "„",
                ):
                    is_closing = False
                elif next in (
                    ")",
                    ",",
                    ":",
                    "\N{EM DASH}",
                    "\N{EN DASH}",
                    "-",
                    "]",
                    ";",
                    '"',
                    "'",
                    ".",
                    "?",
                    "/",
                    "»",
                ):
                    is_closing = True
                elif text[:i].endswith("Cyt") and next == "b":
                    is_closing = False  # Cyt_b_
                elif text[i + 1 :].startswith("(?)"):
                    is_closing = True
                else:
                    context = f"{previous}_{next}"
                    is_closing = CONTEXTS.get(context)
            if is_closing is False:
                if italics_start is not None:
                    yield f"incorrectly paired underscores at position {i}: {text}"
                italics_start = i + 1
            elif is_closing is True:
                if italics_start is None:
                    yield f"incorrectly paired underscores at position {i}: {text}"
                italics_start = None
            else:
                yield f"underscore in unexpected position at {i}: {text}"
        elif italics_start is not None:
            if c not in (" ", ".", '"', "'") and not c.isalpha():
                yield f"unexpected italicized character at {i}: {text}"


@LINT.add("journal_specific")
def journal_specific_cleanup(art: Article, cfg: LintConfig) -> Iterable[LintResult]:
    cg = art.citation_group
    if cg is None:
        return
    if message := cg.is_year_in_range(art.numeric_year()):
        yield message
    if art.series is None and cg_lint.requires_series(cg):
        yield f"missing a series, but {cg} requires one"
    if cg.type is ArticleType.JOURNAL:
        series_regex = cg_lint.get_series_regex(cg)
        if series_regex is not None:
            if art.series is not None and not re.fullmatch(series_regex, art.series):
                yield (
                    f"series {art.series} does not match regex {series_regex} for {cg}"
                )
        elif art.series is not None:
            yield f"is in {cg}, which does not support series"
    if cg.name == "Proceedings of the Zoological Society of London":
        year = art.numeric_year()
        if art.volume is None:
            return  # other checks will complain
        try:
            volume = int(art.volume)
        except ValueError:
            if not re.match(r"^190[1-5]-II?", art.volume):
                yield f"unrecognized PZSL volume {art.volume}"
            return
        if 1901 <= volume <= 1905:
            yield "PZSL volume between 1901 and 1905 should have -I or -II"
        elif 1831 <= volume <= 1936:
            # Some of the 1851 volume was published in 1854
            if volume not in (year, year - 1, year - 2, year - 3):
                yield (
                    f"PZSL article has mismatched volume and year: {volume} vs. {year}"
                )
        elif 107 <= volume <= 145:
            if not (1937 <= year <= 1965):
                yield (
                    f"PZSL article has mismatched volume and year: {volume} vs. {year}"
                )
        else:
            yield f"Invalid PZSL volume: {volume}"
        if 107 <= volume <= 113:
            if art.series not in ("A", "B"):
                yield "PZSL articles in volumes 107–113 must have series"
        elif art.series:
            yield "PZSL article may not have series"
    jnh = "Journal of Natural History Series "
    if cg.name.startswith(jnh):
        message = "fixing Annals and Magazine citation group"
        target = CitationGroup.select_one(name="Annals and Magazine of Natural History")
        if target is None:
            yield f"{message}; target CitationGroup does not exist"
        else:
            yield fields_issue(
                message,
                (art, "series", str(int(cg.name.removeprefix(jnh)))),
                (art, "citation_group", target),
            )
    if art.issue and should_not_have_issue(art):
        message = f"{cg} article should not have issue {art.issue}"
        yield field_issue(message, art, "issue", None)


@LINT.add("verify_jstor", requires_subcode=True)
def verify_jstor(art: Article, cfg: LintConfig) -> Iterable[LintResult]:
    # Only for journal articles with a JSTOR id
    tags = list(art.get_tags(art.tags, ArticleTag.JSTOR))
    if not tags:
        return
    jstor_id = tags[0].text
    row = jstor_db.get_by_ithaka_doi(f"10.2307/{jstor_id}")
    if row is None:
        # The local index covers only part of JSTOR and may be unavailable.
        raise LintIncomplete("no matching record in the local JSTOR index")
    # Issue/volume
    vol = row.get("issue_volume")
    if vol and art.volume and vol.replace("/", "-") != art.volume:
        yield LintIssue(
            f"JSTOR volume {vol!r} does not match {art.volume!r}", subcode="volume"
        )
    iss = row.get("issue_number")
    if iss and art.issue and iss.replace("/", "-") != art.issue:
        yield LintIssue(
            f"JSTOR issue {iss!r} does not match {art.issue!r}", subcode="issue"
        )
    # Compare journal metadata if we have a citation group
    if art.citation_group is not None:
        cg = art.citation_group
        journal_name = (row.get("is_part_of") or "").strip()
        if (
            art.type is ArticleType.JOURNAL
            and cg.type is ArticleType.JOURNAL
            and row["content_type"] != "book"
        ):
            if not cg.matches_metadata_title(journal_name):
                yield LintIssue(
                    f"JSTOR journal name {journal_name!r} does not match citation group {cg.name!r}",
                    subcode="journal",
                )
            else:
                pairs = [
                    (kind, value)
                    for kind, field in (
                        (ISSNKind.print, "identifiers_print_issn"),
                        (ISSNKind.electronic, "identifiers_online_issn"),
                    )
                    if (value := row.get(field))
                ]
                pairs = _filter_ignored_issns(cg, pairs, ISSNSource.jstor, journal_name)
                for issue in _infer_issn_tags(cg, pairs, source=ISSNSource.jstor):
                    yield (
                        replace(issue, subcode="issn")
                        if isinstance(issue, LintIssue)
                        else LintIssue(issue, subcode="issn")
                    )
    # Title
    if art.title:
        jt = (row.get("title") or "").strip()
        if jt:
            art_t = art.title.replace('"', "")
            art_t = helpers.simplify_string(art_t, clean_words=False)
            jt = jt.split(" / ")[0].replace('"', "")
            jt_s = helpers.simplify_string(jt, clean_words=False)
            if art_t and jt_s and art_t != jt_s:
                dist = Levenshtein.distance(art_t, jt_s)
                norm = dist / (len(art_t) + len(jt_s) + 1)
                if cfg.interactive and not LINT.is_ignoring_lint(
                    art, "verify_jstor:title"
                ):
                    getinput.diff_strings(art_t, jt_s)
                yield LintIssue(
                    f"JSTOR title mismatch (norm_dist={norm:.2f}): {jt!r}",
                    subcode="title",
                )
    # Published date -> PublicationDate tag
    pub_date = (row.get("published_date") or "").strip()
    if pub_date:
        # ending -0, -1, -2 appears to mean a day starting with that digit
        pub_date = re.sub(r"-\d$", r"", pub_date)
        has_same = any(
            isinstance(t, ArticleTag.PublicationDate)
            and t.source is DateSource.jstor
            and t.date == pub_date
            for t in art.tags
        )
        if not has_same:
            tag = ArticleTag.PublicationDate(DateSource.jstor, pub_date)
            msg = f"adding PublicationDate {pub_date} from JSTOR"
            yield add_tag_issue(msg, art, tag, subcode="publication_date")


_RESEARCHGATE_PUBLICATION = re.compile(
    r"https?://(?:www\.)?researchgate\.net/publication/([0-9]+)(?=[_/?#\s]|$)",
    re.IGNORECASE,
)
_RESEARCHGATE_HEADER = re.compile(
    r"\s*See discussions, stats, and author profiles for this publication at:\s*",
    re.IGNORECASE,
)


# These sheets describe different works from the papers that follow them.
# A current text cache verifies the file, but cannot verify the upload metadata.
_MISMATCHED_RESEARCHGATE_COVERS = {
    (62605, "273408187"),  # Xenodontomys / Paramyocastor
    (32503, "286585088"),  # Galton 1985 / 2001
    (31791, "286956534"),  # Galton & Walker 1996 / Bromsgroveia
}


def _researchgate_id(first_page: str, article_id: int) -> str | None:
    text = " ".join(unicodedata.normalize("NFKC", first_page).split())
    header = _RESEARCHGATE_HEADER.match(text)
    if not header:
        return None
    match = _RESEARCHGATE_PUBLICATION.match(text, header.end())
    if not match or (article_id, match[1]) in _MISMATCHED_RESEARCHGATE_COVERS:
        return None
    return match[1]


def _researchgate_title_key(text: str) -> str:
    # Preserve leading numbers, which can distinguish installments.
    return " ".join(re.findall(r"[a-z0-9]+", unidecode(text).casefold()))


def _researchgate_legacy_match(art: Article, body: str, opening: str) -> bool:
    """Check a cover against the Article when the extract lacks a source hash."""
    body = unicodedata.normalize("NFKC", body).strip()
    doi = re.search(r"(?im)^doi:\s*(10\.\S+)", body)
    if doi and art.doi and doi[1].casefold() == art.doi.casefold():
        return True
    if not art.title:
        return False

    # Compare just the heading, excluding author profiles and related projects.
    metadata = re.search(
        r"(?im)^(?:article|chapter|conference paper|book|preprint|thesis|citations)\b",
        body,
    )
    end = metadata.start() if metadata else len(body)
    heading = body[:end].strip()
    details = body[end:]
    title = _researchgate_title_key(art.title)
    cover = _researchgate_title_key(heading)
    if title and title.replace(" ", "") == cover.replace(" ", ""):
        return True
    # Corrections can quote the entire original title. Consecutive installments
    # can differ by a single character. Both often share the same authors.
    markers = r"\b(?:corrections?|(?:corrigend|errat)(?:a|um)|[ivx]+|part \w+)\b"
    if re.findall(markers, title) != re.findall(markers, cover):
        return False
    # Some headings include a citation or a translation alongside the title.
    if len(title) >= 24 and f" {title} " in f" {cover} ":
        return True
    if doi and art.doi:
        return False
    title = title.replace(" ", "")
    cover = cover.replace(" ", "")
    if min(len(title), len(cover)) < 45:
        return False
    # Only shorten the comparison for explicit truncation or when the paper
    # itself supplies the full title immediately after the cover.
    printed = title in _researchgate_title_key(opening).replace(" ", "")
    if len(cover) >= 60 and (
        heading.endswith("...") or (printed and title.startswith(cover))
    ):
        title = title[: len(cover)]
    if re.findall(r"\d+", title) != re.findall(r"\d+", cover):
        return False
    if Levenshtein.ratio(title, cover) < (0.90 if printed else 0.95):
        return False
    authors = re.search(r"(?im)^\d+ authors?.*:\s*", details)
    if not authors:
        return False
    names = details[authors.end() :].split("PUBLICATIONS", 1)[0]
    names = helpers.simplify_string(names, clean_words=False, keep_whitespace=True)
    for author in art.get_authors():
        surname = helpers.simplify_string(
            author.family_name, clean_words=False, keep_whitespace=True
        )
        if len(surname) >= 2 and re.search(rf"\b{re.escape(surname)}\b", names):
            return True
    return False


def _researchgate_cover_id(art: Article) -> str | None:
    origin = art.virtual_origin if art.is_virtual else art
    if not isinstance(origin, Article):
        return None
    path = config.get_options().pdf_text_path / f"{origin.id}.txt"
    try:
        # Avoid loading entire volumes or re-extracting text for every Article.
        with path.open() as f:
            page, _, opening = f.read(4096).partition("\f")
        if not (publication_id := _researchgate_id(page, origin.id)):
            return None
        reference = origin.get_pdf_reference()
        if reference is None:
            return None
        metadata = path.with_suffix(".source.json")
        if metadata.exists():
            if metadata.read_text() == reference.cache_key():
                return publication_id
        elif _researchgate_legacy_match(
            art, page.partition(publication_id)[2], opening[:1200]
        ):
            return publication_id
    except FileNotFoundError:
        pass
    # A new or changed PDF may not have a current extract. Never download it.
    with document_download_policy.set(DownloadPolicy.LOCAL_ONLY):
        if origin.has_pdf():
            return _researchgate_id(origin.getpdfcontent(), origin.id)
    return None


@LINT.add("infer_researchgate_url", required_resources={LintResource.SLOW})
def infer_researchgate_url(art: Article, cfg: LintConfig) -> Iterable[LintResult]:
    try:
        publication_id = _researchgate_cover_id(art)
    except OSError, ValueError, subprocess.CalledProcessError, NotAvailableOffline:
        return
    if not publication_id:
        return
    urls = [
        art.url,
        *(tag.url for tag in art.get_tags(art.tags, ArticleTag.AlternativeURL)),
    ]
    for url in urls:
        if (
            url
            and (match := _RESEARCHGATE_PUBLICATION.match(url))
            and match[1] == publication_id
        ):
            return
    tag = ArticleTag.AlternativeURL(
        f"https://www.researchgate.net/publication/{publication_id}"
    )
    yield add_tag_issue(
        f"adding ResearchGate URL from PDF cover sheet: {tag.url}", art, tag
    )


@LINT.add("find_jstor", required_resources={LintResource.SLOW})
def find_jstor(art: Article, cfg: LintConfig) -> Iterable[LintResult]:
    # Try to infer JSTOR id from local DB by journal+volume+title
    if art.has_tag(ArticleTag.JSTOR):
        return
    if art.type is not ArticleType.JOURNAL:
        return
    if art.citation_group is None or not art.title:
        return
    # Volume helps substantially; skip if missing
    volume = art.volume
    cg = art.citation_group
    cand = jstor_db.find_best_jstor_match(
        journal_name=cg.name, volume=volume, title=art.title
    )
    if cand is None or cand.similarity < 0.75:
        return
    row = cand.row
    it_doi = row.get("ithaka_doi")
    if not it_doi or not isinstance(it_doi, str) or not it_doi.startswith("10.2307/"):
        return
    jstor_id = it_doi.split("/", 1)[1]
    # Year sanity check if available
    pd = (row.get("published_date") or "")[:4]
    if pd.isdigit() and art.numeric_year():
        if abs(int(pd) - art.numeric_year()) > 2:
            if cfg.verbose:
                print(
                    f"{art}: JSTOR candidate rejected due to year mismatch: {pd} vs {art.numeric_year()}"
                )
            return
    msg = f"inferred JSTOR id {jstor_id} (sim={cand.similarity:.2f}) via journal/volume/title"
    yield add_tag_issue(msg, art, ArticleTag.JSTOR(jstor_id))


def should_not_have_issue(art: Article) -> bool:
    cg = art.citation_group
    if cg is None:
        return False
    return cg.name in (
        "American Museum Novitates",
        "ZooKeys",
        "European Journal of Taxonomy",
    ) or (
        cg.name == "Bulletin of the American Museum of Natural History"
        and art.numeric_year() > 1990
    )


@LINT.add("citation_group")
def check_citation_group(art: Article, cfg: LintConfig) -> Iterable[str]:
    if art.type is ArticleType.JOURNAL:
        if art.citation_group is None:
            yield "journal article is missing a citation group"
            return
        if art.citation_group.type is not ArticleType.JOURNAL:
            yield f"citation group {art.citation_group} is not a journal"
    elif art.type is ArticleType.BOOK:
        if art.citation_group is None:
            # should ideally error but too much backlog
            return
        if art.citation_group.type is not ArticleType.BOOK:
            yield f"citation group {art.citation_group} is not a city"
    elif art.type is ArticleType.THESIS:
        if art.citation_group is None:
            yield "thesis is missing a citation group"
            return
        if art.citation_group.type is not ArticleType.THESIS:
            yield f"citation group {art.citation_group} is not a university"
    elif art.type is ArticleType.SUPPLEMENT:
        return  # don't care
    elif art.citation_group is not None:
        yield f"should not have a citation group (type {art.type!r})"


def _clean_string_field(value: str) -> str:
    value = unicodedata.normalize("NFC", value)
    value = re.sub(r"([`’‘]|&apos;)", "'", value)
    value = re.sub(r"[“”]", '"', value)
    value = value.replace("&amp;", "&")
    return re.sub(r"\s+", " ", value)


@LINT.add("string_fields")
def check_string_fields(art: Article, cfg: LintConfig) -> Iterable[LintResult]:
    for field in art.fields():
        value = getattr(art, field)
        if not isinstance(value, str):
            continue
        cleaned = _clean_string_field(value)
        if cleaned.isnumeric() and field in (
            "series",
            "volume",
            "issue",
            "start_page",
            "end_page",
        ):
            cleaned = cleaned.lstrip("0")
        yield from _maybe_clean(art, field, cleaned, cfg)
        if "??" in value:
            yield f"double question mark in field {field}: {value!r}"


@LINT.add("required")
def check_required_fields(art: Article, cfg: LintConfig) -> Iterable[str]:
    if art.title is None and not art.is_full_issue():
        yield "missing title"
    if (
        not art.author_tags
        and art.type is not ArticleType.SUPPLEMENT
        and not art.is_full_issue()
        # TODO: these should also have authors
        and art.kind is not ArticleKind.no_copy
    ):
        yield "missing author_tags"


@LINT.add("journal")
def check_journal(art: Article, cfg: LintConfig) -> Iterable[LintResult]:
    if art.type is not ArticleType.JOURNAL:
        return
    cg = art.citation_group
    if cg is None:
        yield "journal article must have a citation group"
        return
    if art.volume is not None:
        volume = art.volume.replace("–", "-")
        yield from _maybe_clean(art, "volume", volume, cfg)
        rgx = cg_lint.get_volume_regex(cg)
        if not re.fullmatch(rgx, volume):
            message = cg_lint.describe_volume_regex(cg)
            yield f"volume {volume!r} does not match {message} (CG {cg})"
    elif not art.is_in_press():
        yield "missing volume"
    if art.issue is not None:
        issue = re.sub(r"[–_]", "-", art.issue)
        issue = re.sub(r"^(\d+)/(\d+)$", r"\1–\2", issue)
        yield from _maybe_clean(art, "issue", issue, cfg)
        rgx = cg_lint.get_issue_regex(cg)
        if not re.fullmatch(rgx, issue):
            message = cg_lint.describe_issue_regex(cg)
            yield f"issue {issue!r} does not match {message} (CG {cg})"


@LINT.add("pages")
def check_start_end_page(art: Article, cfg: LintConfig) -> Iterable[str]:
    if art.type is not ArticleType.JOURNAL:
        return  # TODO: similar check for chapters
    cg = art.citation_group
    if cg is None:
        return  # error emitted in check_journal()
    if art.is_full_issue():
        return
    start_page: str | None = art.start_page
    end_page: str | None = art.end_page
    if start_page is None:
        if art.article_number is None:
            yield "missing start page"
        return
    if art.is_in_press():
        if end_page is not None:
            yield "in press article has end_page"
        return
    tag = cg.get_tag(CitationGroupTag.PageRegex)
    allow_standard = tag is None or tag.allow_standard
    parsed_start_page = parse_page_number(start_page)
    parsed_end_page = None if end_page is None else parse_page_number(end_page)

    # Standard pages: a recognized pagination sequence, end >= start.
    if (
        allow_standard
        and end_page is not None
        and parsed_start_page is not None
        and parsed_start_page[0] <= 9999
        and parsed_end_page is not None
        and parsed_end_page[0] <= 9999
        and parsed_start_page[1] == parsed_end_page[1]
    ):
        if parsed_end_page[0] < parsed_start_page[0]:
            yield f"end page is before start page: {start_page}"
        return
    if tag is None:
        yield f"invalid start and end page {start_page}-{end_page}"
        return

    if end_page is None:
        if not tag.start_page_regex:
            yield "missing end_page"
            return
        if not re.fullmatch(tag.start_page_regex, start_page):
            yield (
                f"start page {start_page} does not match regex"
                f" {tag.start_page_regex} for {cg}"
            )
        return

    if not tag.pages_regex:
        yield f"invalid start and end page {start_page}-{end_page}"
        return

    if not re.fullmatch(tag.pages_regex, start_page):
        yield f"start page {start_page} does not match regex {tag.pages_regex} for {cg}"
    if not re.fullmatch(tag.pages_regex, end_page):
        yield f"end page {end_page} does not match regex {tag.pages_regex} for {cg}"


@LINT.add("infer_lsid", required_resources={LintResource.SLOW})
def infer_lsid_from_names(art: Article, cfg: LintConfig) -> Iterable[LintResult]:
    if art.numeric_year() < 2012:
        return
    tags = list(art.get_tags(art.tags, ArticleTag.LSID))
    if any(tag.present_in_article is PresenceStatus.present for tag in tags):
        return
    pdf_article = art
    if getattr(art, "is_virtual", False):
        if not isinstance(art.virtual_origin, Article):
            return
        # A virtual update still refers to the persisted Article's unchanged PDF.
        # Reuse its cached text identity instead of attempting to cache text under
        # a temporary VirtualId.
        pdf_article = art.virtual_origin
    pages = pdf_article.get_all_pdf_pages()
    if match := extract_safe_publication_lsid(pages, art.title):
        new_tag = ArticleTag.LSID(match.lsid, PresenceStatus.present)
        conflicting_tags = [tag for tag in tags if tag.text != match.lsid]
        if conflicting_tags:
            existing = ", ".join(
                f"{tag.text} ({tag.present_in_article.name})"
                for tag in conflicting_tags
            )
            yield (
                f"PDF-identified LSID {match.lsid} conflicts with existing "
                f"LSID(s): {existing}"
            )
            return
        replaceable_tags = [tag for tag in tags if tag.text == match.lsid]
        if replaceable_tags:
            new_tags = tuple(
                new_tag if tag == replaceable_tags[0] else tag
                for tag in art.tags
                if tag not in replaceable_tags[1:]
            )
            yield field_issue(
                f"marking PDF-identified LSID as present: {new_tag}",
                art,
                "tags",
                tuple(sorted(set(new_tags))),
            )
        elif new_tag not in art.tags:
            yield add_tag_issue(
                f"adding PDF-identified LSID ({match.evidence}): {new_tag}",
                art,
                new_tag,
            )
        return
    if any(tag.present_in_article is PresenceStatus.inferred for tag in tags):
        return
    new_names = list(art.get_new_names())
    if not new_names:
        return
    act_lsids = [
        clean_lsid(tag.text).casefold()
        for nam in new_names
        for tag in nam.get_tags(nam.type_tags, models.name.TypeTag.LSID)
    ]
    if not act_lsids:
        return
    cleaned_text = "".join(
        re.sub(r"\s", "", page).replace("-", "-").casefold() for page in pages
    ).replace("-", "")
    inferred_tags = []
    for lsid in act_lsids:
        if lsid.replace("-", "") not in cleaned_text:
            continue
        try:
            datas = get_zoobank_data_for_act(lsid)
        except requests.RequestException, zoobank.ZooBankUnavailableError:
            continue
        for zoobank_data in datas:
            if zoobank_data.citation_lsid:
                new_tag = ArticleTag.LSID(
                    zoobank_data.citation_lsid, PresenceStatus.inferred
                )
                if new_tag not in art.tags and new_tag not in inferred_tags:
                    inferred_tags.append(new_tag)
    if inferred_tags:
        for tag in inferred_tags:
            yield add_tag_issue(f"adding inferred LSID: {tag}", art, tag)


@LINT.add("lsid")
def check_lsid(art: Article, cfg: LintConfig) -> Iterable[LintResult]:
    tags = list(art.get_tags(art.tags, ArticleTag.LSID))
    if not tags:
        return
    original_tags = list(art.tags)
    new_tags = original_tags
    by_status = defaultdict(set)
    by_lsid = defaultdict(set)
    for tag in tags:
        if tag.text:
            by_status[tag.present_in_article].add(tag.text)
            by_lsid[tag.text].add(tag.present_in_article)
    dupes = False
    for lsid, statuses in by_lsid.items():
        if len(statuses) > 1:
            yield f"LSID present with multiple statuses: {lsid}, {statuses}"
            dupes = True
    if dupes:
        # present > inferred > absent
        new_tags = []
        for tag in original_tags:
            if isinstance(tag, ArticleTag.LSID):
                if tag.present_in_article is PresenceStatus.absent and (
                    tag.text in by_status[PresenceStatus.present]
                    or tag.text in by_status[PresenceStatus.inferred]
                ):
                    continue
                elif (
                    tag.present_in_article is PresenceStatus.inferred
                    and tag.text in by_status[PresenceStatus.present]
                ):
                    continue
            new_tags.append(tag)

    if (
        not by_status[PresenceStatus.probably_absent]
        and not by_status[PresenceStatus.to_be_determined]
    ):
        if new_tags != original_tags:
            yield field_issue("changing LSID tags", art, "tags", tuple(new_tags))
        return
    pages = art.get_all_pdf_pages()
    cleaned_text = "".join(
        re.sub(r"\s", "", page).replace("-", "-").casefold() for page in pages
    )

    tbd_present = []
    tbd_absent = []
    prob_absent = []
    prob_present = []
    for lsid in by_status[PresenceStatus.probably_absent]:
        if clean_lsid(lsid).casefold() in cleaned_text:
            prob_present.append(lsid)
        else:
            prob_absent.append(lsid)
    for lsid in by_status[PresenceStatus.to_be_determined]:
        if clean_lsid(lsid).casefold() in cleaned_text:
            tbd_present.append(lsid)
        else:
            tbd_absent.append(lsid)
    if tbd_present:
        yield f"LSID {', '.join(tbd_present)} is present in article"
    if tbd_absent:
        yield f"LSID {', '.join(tbd_absent)} is absent in article"
    if prob_present:
        yield f"LSID {', '.join(prob_present)} is in fact present in article"
    if prob_absent:
        yield f"LSID {', '.join(prob_absent)} is really absent in article"
    resolved_tags = []
    for tag in new_tags:
        if isinstance(tag, ArticleTag.LSID):
            if (
                tag.present_in_article is PresenceStatus.probably_absent
                and tag.text in prob_absent
            ):
                resolved_tags.append(ArticleTag.LSID(tag.text, PresenceStatus.absent))
            elif (
                tag.present_in_article is PresenceStatus.to_be_determined
                and tag.text in tbd_present
            ):
                resolved_tags.append(ArticleTag.LSID(tag.text, PresenceStatus.present))
            elif (
                tag.present_in_article is PresenceStatus.to_be_determined
                and tag.text in tbd_absent
            ):
                resolved_tags.append(ArticleTag.LSID(tag.text, PresenceStatus.absent))
            else:
                # Others left for manual check
                resolved_tags.append(tag)
        else:
            resolved_tags.append(tag)
    if resolved_tags != original_tags:
        yield field_issue("adjusting LSID tags", art, "tags", tuple(resolved_tags))


@LINT.add("must_use_children")
def check_must_use_children(art: Article, cfg: LintConfig) -> Iterable[str]:
    if not any(art.get_tags(art.tags, ArticleTag.MustUseChildren)):
        return
    for field in Article.clirm_backrefs:
        if (
            field is Article.parent
            or field is ArticleComment.article
            or field is models.name.NameComment.source
            or field.related_name is None
        ):
            continue
        refs = [obj for obj in getattr(art, field.related_name) if not obj.is_invalid()]
        if not refs:
            continue
        yield (
            f"has references in {field.model_cls.__name__}.{field.name} that should be"
            f" moved to children: {refs}"
        )
        if cfg.interactive:
            for ref in refs:
                field_name = field.name
                if not hasattr(ref, field_name):
                    field_name = field_name.removesuffix("_id")
                    if not hasattr(ref, field_name):
                        continue
                ref.display()
                ref.fill_field(field_name)
    for field in Article.derived_fields:
        refs = art.get_derived_field(field.name)
        if not refs:
            continue
        num_refs = [
            get_num_referencing_tags(ref, art, interactive=cfg.interactive)
            for ref in refs
        ]
        refs = [ref for ref, num in zip(refs, num_refs, strict=True) if num > 0]
        if not refs:
            continue
        yield (
            f"has references in tags in {field.name} that should be moved to children:"
            f" {refs}"
        )


def get_num_referencing_tags(
    model: BaseModel, art: Article, *, interactive: bool = True
) -> int:
    num_references = 0
    for field in model.clirm_fields.values():
        if not isinstance(field, ADTField):
            continue

        def map_fn(existing: Article) -> Article:
            if existing != art:
                return existing
            nonlocal num_references
            num_references += 1
            if not interactive:
                return existing
            model.display()
            choice = Article.getter(None).get_one(
                callbacks=model.get_wrapped_adt_callbacks()
            )
            if choice is None:
                return existing
            return choice

        model.map_tags_by_type(field, Article, map_fn)
    return num_references


def _maybe_clean(
    art: Article, field: str, cleaned: Any, cfg: LintConfig
) -> Iterable[LintResult]:
    current = getattr(art, field)
    if cleaned != current:
        message = f"clean {field} {current!r} -> {cleaned!r}"
        yield field_issue(message, art, field, cleaned)


@LINT.add("specify_authors")
def specify_authors(art: Article, cfg: LintConfig) -> Iterable[str]:
    if art.type is ArticleType.SUPPLEMENT:
        return
    if art.has_tag(ArticleTag.InitialsOnly):
        return
    if not art.has_initials_only_authors():
        return
    if cfg.interactive:
        art.specify_authors()
    yield "has initials-only authors"


@LINT.add("find_doi", requires_network=True)
def find_doi(art: Article, cfg: LintConfig) -> Iterable[LintResult]:
    if (
        art.doi is not None
        or art.has_tag(ArticleTag.JSTOR)
        or has_bhl_url(art)
        or art.type is ArticleType.SUPPLEMENT
        or art.kind is ArticleKind.alternative_version
    ):
        return
    year = art.numeric_year()
    if year is None:
        return
    if art.citation_group is None:
        return
    # Also try for newly added articles, in case a new journal has DOIs now
    if not (
        (year > 2000 or art.id > 72_000)
        or art.citation_group.may_have_article_identifier(ArticleIdentifier.doi, year)
    ):
        return
    for doi in models.article.api_data.get_candidate_dois_from_crossref(art):
        data = models.article.api_data.expand_doi_json(doi)
        if not data:
            if cfg.verbose:
                print(f"{art}: no data for candidate DOI {doi}")
            continue
        if not is_candidate_doi_acceptable(art, doi, data, cfg):
            continue
        message = build_summary_for_doi_data(doi, data)
        if art.doi is not None:
            if art.doi != doi:
                yield f"has existing DOI {art.doi}, skipping autofix adding DOI {doi}"
        else:
            yield field_issue(message + f"\n{art!r}", art, "doi", doi)


def is_candidate_doi_acceptable(
    art: Article, doi: str, data: dict[str, Any], cfg: LintConfig
) -> bool:
    data = models.article.api_data.expand_doi_json(doi)
    if not data:
        if cfg.verbose:
            print(f"{art}: no data for candidate DOI {doi}")
        return False
    doi_title = data.get("title")
    if not doi_title or not art.title:
        if cfg.verbose:
            print(f"{art}: missing title in data for candidate DOI {doi}")
        return False
    # Loosen acceptance: compare normalized title distance, year, and authors
    art_title_s = helpers.simplify_string(art.title)
    doi_title_s = helpers.simplify_string(doi_title)
    title_dist = Levenshtein.distance(art_title_s, doi_title_s)
    norm_title_dist = title_dist / (len(art_title_s) + len(doi_title_s) + 1)
    is_prefix = (len(art_title_s) > 10 and doi_title_s.startswith(art_title_s)) or (
        len(doi_title_s) > 10 and art_title_s.startswith(doi_title_s)
    )

    # Year check
    doi_year_str = data.get("year")
    art_year = art.numeric_year() or 0
    doi_year = (
        int(doi_year_str)
        if isinstance(doi_year_str, str) and doi_year_str.isnumeric()
        else 0
    )
    year_ok = art_year and doi_year and abs(art_year - doi_year) <= 1

    # Author overlap (family names)
    doi_authors = data.get("author_tags") or []
    doi_author_last = []
    for a in doi_authors:
        if a.family_name:
            doi_author_last.append(a.family_name.casefold())
    art_author_last = [
        p.family_name.casefold() for p in art.get_authors() if p.family_name
    ]
    author_overlap = (
        bool(set(doi_author_last) & set(art_author_last))
        if doi_author_last and art_author_last
        else False
    )

    titles_equal = doi_title_s == art_title_s
    title_similar = titles_equal or is_prefix or norm_title_dist < 0.18

    if not (title_similar and (author_overlap or year_ok or titles_equal)):
        if cfg.verbose:
            print(
                f"{art}: candidate DOI {doi} rejected: title_dist={title_dist},"
                f" norm_title_dist={norm_title_dist:.3f}, is_prefix={is_prefix},"
                f" year_ok={year_ok}, author_overlap={author_overlap} (title={doi_title!r}, authors={doi_author_last})"
            )
        return False
    return True


def build_summary_for_doi_data(doi: str, data: dict[str, Any]) -> str:
    # Build a concise, verifiable summary of the DOI metadata
    journal = data.get("journal") or "?"
    vol = data.get("volume")
    iss = data.get("issue")
    sp = data.get("start_page")
    ep = data.get("end_page")
    pages = None
    if sp:
        pages = sp if not ep or ep == sp else f"{sp}-{ep}"
    vol_issue = vol or ""
    if iss:
        vol_issue = f"{vol_issue}({iss})" if vol_issue else f"({iss})"
    authors_preview: list[str] = []
    for a in (data.get("author_tags") or [])[:3]:
        if a.family_name:
            authors_preview.append(a.family_name)
    authors_str = ", ".join(authors_preview) + (
        "…" if (data.get("author_tags") and len(data["author_tags"]) > 3) else ""
    )
    doi_year_str = data.get("year")
    citation_bits = [
        f"{journal}",
        vol_issue or None,
        f": {pages}" if pages else None,
        f"({doi_year_str})" if doi_year_str else None,
    ]
    citation = " ".join(bit for bit in citation_bits if bit)
    doi_title = data.get("title")
    message = f"found DOI {doi}: '{doi_title}' — {citation}"
    if authors_str:
        message += f"; authors={authors_str}"
    return message


def has_valid_children(art: Article) -> bool:
    return Article.add_validity_check(art.article_set).count() > 0


def dupe_fixer(key_val: Hashable, arts: list[Article], cfg: LintConfig) -> None:
    if not cfg.interactive:
        return
    getinput.print_header(key_val)
    for art in arts:
        print(repr(art))
        art.add_to_history(None)  # for merge()
    name_to_art = {art.name: art for art in arts}

    def open_all() -> None:
        for art in arts:
            art.openf()

    def full_data() -> None:
        for art in arts:
            getinput.print_header(art)
            art.full_data()

    def display() -> None:
        for art in arts:
            print(repr(art))

    def mark_as_partial_page() -> None:
        for art in arts:
            art.add_tag(ArticleTag.PartialPage)

    while True:
        choice = getinput.get_with_completion(
            [art.name for art in arts],
            history_key=key_val,
            disallow_other=True,
            callbacks={
                "open_all": open_all,
                "full_data": full_data,
                "display": display,
                "partial": mark_as_partial_page,
            },
        )
        if not choice:
            break
        if choice in name_to_art:
            name_to_art[choice].edit()


@LINT.add_duplicate_finder(
    "dupe_doi",
    query=Article.select_valid().filter(
        Article.doi != None,
        Article.type != ArticleType.SUPPLEMENT,
        Article.kind != ArticleKind.alternative_version,
    ),
    interactive_fixer=dupe_fixer,
)
def dupe_doi(art: Article) -> str | None:
    if art.type is ArticleType.SUPPLEMENT:
        return None
    if art.kind == ArticleKind.alternative_version:
        return None
    if art.has_tag(ArticleTag.GeneralDOI):
        return None
    return art.doi


@LINT.add_duplicate_finder(
    "dupe_pmid",
    query=Article.with_tag(ArticleTag.PMID).filter(
        Article.type != ArticleType.SUPPLEMENT,
        Article.kind != ArticleKind.alternative_version,
    ),
    interactive_fixer=dupe_fixer,
)
def dupe_pmid(art: Article) -> str | None:
    return art.get_identifier(ArticleTag.PMID)


@LINT.add_duplicate_finder(
    "dupe_pmc",
    query=Article.with_tag(ArticleTag.PMC).filter(
        Article.type != ArticleType.SUPPLEMENT,
        Article.kind != ArticleKind.alternative_version,
    ),
    interactive_fixer=dupe_fixer,
)
def dupe_pmc(art: Article) -> str | None:
    return art.get_identifier(ArticleTag.PMC)


@LINT.add_duplicate_finder(
    "dupe_lsid_article",
    query=Article.with_tag(ArticleTag.LSID).filter(
        Article.kind != ArticleKind.alternative_version
    ),
    interactive_fixer=dupe_fixer,
)
def dupe_lsid_article(art: Article) -> str | None:
    return art.get_identifier(ArticleTag.LSID)


def _journal_candidate_ids(
    rows: Iterable[tuple[int, int, str | None, str | None, str | None]],
) -> set[int]:
    # All four keys require the same journal and volume. CitationGroup names
    # are unique. Matching either nonempty page is enough for title/page;
    # the older checks can also match two papers with no pages at all.
    first: dict[tuple[int, str | None, str, str | None], int] = {}
    candidates: set[int] = set()
    for article_id, journal, volume, start, end in rows:
        for field, page in (("start", start), ("end", end)):
            if not page and (start or end):
                continue
            previous = first.setdefault((journal, volume, field, page), article_id)
            if previous != article_id:
                candidates.update((previous, article_id))
    return candidates


class _JournalDuplicateCandidates:
    """Share the candidate scan across the four journal duplicate checks."""

    def __iter__(self) -> Iterator[Article]:
        return iter(self.get())

    @staticmethod
    @functools.cache
    def get() -> list[Article]:
        query = Article.select_valid().filter(
            Article.type == ArticleType.JOURNAL,
            Article.kind != ArticleKind.alternative_version,
            Article.citation_group != None,
        )
        sql, params = query.stringify(
            "id, citation_group_id, volume, start_page, end_page"
        )
        ids = _journal_candidate_ids(Article.clirm.select(sql, params))
        return [
            art
            for batch in batched(sorted(ids), 500, strict=False)
            for art in query.filter(Article.id.is_in(batch))
        ]


_JOURNAL_CANDIDATES = _JournalDuplicateCandidates()
LINT.cache_clearers.append(_JOURNAL_CANDIDATES.get.cache_clear)


@LINT.add_duplicate_finder(
    "dupe_journal", query=_JOURNAL_CANDIDATES, interactive_fixer=dupe_fixer
)
def dupe_journal(art: Article) -> tuple[object, ...] | None:
    if art.kind == ArticleKind.alternative_version:
        return None
    if art.is_in_press():
        return None
    if art.has_tag(ArticleTag.Incomplete):
        return None
    if art.has_tag(ArticleTag.PartialPage):
        return None
    if art.citation_group is None:
        return None
    return (
        art.citation_group.name,
        art.series,
        art.volume,
        art.issue,
        art.start_page,
        art.end_page,
        art.article_number,
    )


@LINT.add_duplicate_finder(
    "dupe_journal_title", query=_JOURNAL_CANDIDATES, interactive_fixer=dupe_fixer
)
def dupe_journal_with_title(art: Article) -> tuple[object, ...] | None:
    if art.kind == ArticleKind.alternative_version:
        return None
    if art.is_in_press():
        return None
    if art.has_tag(ArticleTag.Incomplete):
        return None
    if art.citation_group is None:
        return None
    return (
        art.citation_group.name,
        art.title,
        art.volume,
        art.issue,
        art.start_page,
        art.end_page,
    )


def _duplicate_authors(art: Article) -> tuple[int, ...]:
    authors = []
    for person in art.get_authors():
        seen = set()
        while (target := person.get_redirect_target()) is not None:
            if person.id in seen:
                return ()
            seen.add(person.id)
            person = target
        if person.is_invalid() or person.family_name == "Anonymous":
            return ()
        authors.append(person.id)
    return tuple(authors)


def _duplicate_title(art: Article) -> tuple[str, str] | None:
    if not art.title or not (title := helpers.simplify_string(art.title)):
        return None
    # simplify_string discards leading numbers, which may distinguish installments.
    leading = re.match(r"^\d+", art.title)
    return (leading.group() if leading else "", title)


def _eligible_duplicate(art: Article, article_type: ArticleType) -> bool:
    return (
        art.type is article_type
        and not art.is_invalid()
        and art.kind is not ArticleKind.alternative_version
        and not art.is_in_press()
        and not art.has_tag(ArticleTag.Incomplete)
    )


def _journal_duplicate_key(art: Article) -> tuple[object, ...] | None:
    if (
        not _eligible_duplicate(art, ArticleType.JOURNAL)
        or art.citation_group is None
        or not art.volume
        or not (authors := _duplicate_authors(art))
    ):
        return None
    return (art.citation_group.name, art.volume, authors)


def journal_title_page_keys(art: Article) -> Iterable[Hashable]:
    if not art.start_page and not art.end_page:
        return
    if (key := _journal_duplicate_key(art)) is None or (
        title := _duplicate_title(art)
    ) is None:
        return
    for field in ("start_page", "end_page"):
        if page := getattr(art, field):
            yield (*key, title, field, page)


dupe_journal_title_pages = LINT.add_multi_duplicate_finder(
    "dupe_journal_title_pages", query=_JOURNAL_CANDIDATES, interactive_fixer=dupe_fixer
)(journal_title_page_keys)


def journal_author_page_key(art: Article) -> tuple[object, ...] | None:
    if (
        not art.start_page
        or not art.end_page
        or (key := _journal_duplicate_key(art)) is None
        or art.has_tag(ArticleTag.PartialPage)
    ):
        return None
    return (*key, art.start_page, art.end_page)


def _compatible_issues(left: Article, right: Article) -> bool:
    return not left.issue or not right.issue or left.issue == right.issue


dupe_journal_author_pages = LINT.add_duplicate_finder(
    "dupe_journal_author_pages",
    query=_JOURNAL_CANDIDATES,
    matches=_compatible_issues,
    interactive_fixer=dupe_fixer,
)(journal_author_page_key)


def thesis_duplicate_key(art: Article) -> tuple[object, ...] | None:
    if (
        not _eligible_duplicate(art, ArticleType.THESIS)
        or (title := _duplicate_title(art)) is None
        or not (authors := _duplicate_authors(art))
        or not (year := art.get_year_only())
    ):
        return None
    return (title, authors, year)


dupe_thesis = LINT.add_duplicate_finder(
    "dupe_thesis",
    query=Article.select_valid().filter(Article.type == ArticleType.THESIS),
    interactive_fixer=dupe_fixer,
)(thesis_duplicate_key)


def _standardize_url(url: str) -> str:
    parsed = urllib.parse.urlsplit(url)
    parsed = parsed._replace(scheme="https")
    return urllib.parse.urlunsplit(parsed)


def get_url_from_doi(doi: str) -> str | None:
    doi_data = models.article.api_data.get_doi_json(doi)
    if doi_data is not None:
        url = (
            doi_data.get("message", {})
            .get("resource", {})
            .get("primary", {})
            .get("URL", None)
        )
        return url
    return None


@LINT.add(
    "replace_duplicate_url",
    requires_network=True,
    required_resources={LintResource.SLOW},
)
def replace_duplicate_url(art: Article, cfg: LintConfig) -> Iterable[LintResult]:
    if art.url is None:
        if art.doi is not None:
            url = get_url_from_doi(art.doi)
            if (
                url is not None
                and urllib.parse.urlsplit(url).netloc == "www.biodiversitylibrary.org"
            ):
                message = f"adding BHL URL {url} from DOI"
                yield field_issue(message, art, "url", url)
        return
    if art.doi is not None and not has_bhl_url(art):
        url = get_url_from_doi(art.doi)
        if url is not None and _standardize_url(art.url) == _standardize_url(url):
            message = f"removing URL {art.url} since it duplicates DOI"
            yield field_issue(message, art, "url", None)


@LINT.add("data_from_doi", requires_network=True, requires_subcode=True)
def data_from_doi(art: Article, cfg: LintConfig) -> Iterable[LintResult]:
    if art.doi is None or art.has_tag(ArticleTag.GeneralDOI):
        return
    data = models.article.api_data.expand_doi_json(art.doi, raise_on_error=True)
    if not data:
        return
    new_tags = [tag for tag in data["tags"] if tag not in art.tags]
    if art.kind is ArticleKind.alternative_version:
        # Alternative versions should not acquire the final Article's title,
        # pagination, authors, or other bibliographic metadata. DOI publication
        # dates still provide direct evidence for their independently stored dates.
        for tag in new_tags:
            if isinstance(tag, ArticleTag.PublicationDate):
                yield add_tag_issue(
                    f"adding tag {tag} from DOI", art, tag, subcode="publication_date"
                )
        return
    yield from _check_doi_title(art, data, cfg)
    yield from _check_doi_volume(art, data)
    yield from _check_doi_issue(art, data)
    yield from _check_doi_start_page(art, data)
    yield from _check_doi_end_page(art, data)
    yield from _check_doi_article_number(art, data)
    yield from _check_doi_isbn(art, data)
    if data.get("isbn") and art.get_identifier(ArticleTag.ISBN) is None:
        isbn_tag = ArticleTag.ISBN(data["isbn"])
        if isbn_tag not in new_tags:
            new_tags.append(isbn_tag)
    for tag in new_tags:
        if isinstance(tag, ArticleTag.PublicationDate):
            subcode = "publication_date"
        elif isinstance(tag, ArticleTag.ISBN):
            subcode = "isbn"
        else:
            subcode = "tags"
        yield add_tag_issue(f"adding tag {tag} from DOI", art, tag, subcode=subcode)
    yield from _check_doi_authors(art, data, cfg)


def _normalized_author_name_part(text: str) -> str:
    return helpers.simplify_string(text, clean_words=False).replace("-", "")


_GIVEN_NAME_PARTICLES = {
    "al",
    "da",
    "das",
    "de",
    "del",
    "della",
    "den",
    "der",
    "di",
    "do",
    "dos",
    "du",
    "e",
    "el",
    "la",
    "las",
    "le",
    "los",
    "van",
    "von",
    "y",
}


def _family_name_variants(person: Person) -> set[str]:
    names = {person.family_name}
    if (
        person.tussenvoegsel
        and person.naming_convention is not NamingConvention.vietnamese
    ):
        names.add(f"{person.tussenvoegsel} {person.family_name}")
    if person.suffix:
        names.add(f"{person.family_name} {person.suffix}")
        if (
            person.tussenvoegsel
            and person.naming_convention is not NamingConvention.vietnamese
        ):
            names.add(f"{person.tussenvoegsel} {person.family_name} {person.suffix}")
    names.update(
        tag.text
        for tag in person.get_tags(
            person.tags, models.tags.PersonTag.TransliteratedFamilyName
        )
    )
    if person.naming_convention in TRANSLITERATED_NAMING_CONVENTIONS:
        names.add(person.get_transliterated_family_name())
    variants = {_normalized_author_name_part(name) for name in names}
    if person.naming_convention is NamingConvention.pinyin and "lu" in variants:
        # Crossref commonly retains the input-method spellings Lyu or Lv for Lü.
        variants.update({"lyu", "lv"})
    return variants


def _initial_variants(person: Person | VirtualPerson) -> set[str]:
    variants: set[str] = set()
    if initials := get_initials(person):
        variants.add(_normalized_author_name_part(initials).replace(".", ""))
        if person.naming_convention is NamingConvention.bulgarian:
            variants.add(
                _normalized_author_name_part(helpers.romanize_bulgarian(initials))
            )
    if person.given_names:
        significant_names = " ".join(
            part
            for part in person.given_names.split()
            if part.strip(".,").casefold() not in _GIVEN_NAME_PARTICLES
        )
        if significant_names:
            without_particles = VirtualPerson(
                family_name=person.family_name,
                given_names=significant_names,
                naming_convention=person.naming_convention,
            )
            if initials := get_initials(without_particles):
                variants.add(_normalized_author_name_part(initials).replace(".", ""))
        split_initials = "".join(
            part[0]
            for part in re.split(r"[.\s-]+", person.given_names)
            if part and part.casefold() not in _GIVEN_NAME_PARTICLES
        )
        if split_initials:
            variants.add(_normalized_author_name_part(split_initials))
    return variants


def _full_name_tokens(person: Person | VirtualPerson) -> list[str]:
    text = " ".join(
        part
        for part in (
            person.given_names or person.initials,
            person.tussenvoegsel,
            person.family_name,
            person.suffix,
        )
        if part
    )
    if person.naming_convention is NamingConvention.bulgarian:
        text = helpers.romanize_bulgarian(text)
    return [
        _normalized_author_name_part(part) for part in re.split(r"[\s-]+", text) if part
    ]


def _raw_full_name(person: Person | VirtualPerson) -> str:
    return " ".join(
        part
        for part in (
            person.given_names or person.initials,
            person.tussenvoegsel,
            person.family_name,
            person.suffix,
        )
        if part
    )


def _significant_full_name_tokens(person: Person | VirtualPerson) -> list[str]:
    return [
        token
        for token in _full_name_tokens(person)
        if token.casefold() not in _GIVEN_NAME_PARTICLES
    ]


def _full_name_initials(person: Person | VirtualPerson) -> list[str]:
    return sorted(
        _normalized_author_name_part(part)[0]
        for part in re.split(r"[.\s-]+", _raw_full_name(person))
        if part
        and part.strip(",").casefold() not in _GIVEN_NAME_PARTICLES
        and _normalized_author_name_part(part)
    )


def _has_abbreviated_name_part(person: Person | VirtualPerson) -> bool:
    return person.initials is not None or "." in _raw_full_name(person)


def _given_name_tokens(person: Person | VirtualPerson) -> list[str]:
    if not person.given_names:
        return []
    given_names = person.given_names
    if person.naming_convention is NamingConvention.bulgarian:
        given_names = helpers.romanize_bulgarian(given_names)
    return [
        _normalized_author_name_part(part)
        for part in re.split(r"[\s-]+", given_names)
        if part and part.strip(".,").casefold() not in _GIVEN_NAME_PARTICLES
    ]


def _given_names_match_as_subset(doi_author: VirtualPerson, person: Person) -> bool:
    doi_names = _given_name_tokens(doi_author)
    person_names = _given_name_tokens(person)
    if not doi_names or not person_names or len(doi_names) == len(person_names):
        return False
    shorter, longer = sorted((doi_names, person_names), key=len)
    return shorter == longer[: len(shorter)] or shorter == longer[-len(shorter) :]


def _family_names_match(doi_author: VirtualPerson, person: Person) -> bool:
    doi_family = _normalized_author_name_part(doi_author.family_name)
    variants = _family_name_variants(person)
    if doi_family in variants:
        return True
    # Crossref inconsistently moves later given names and second family names across
    # the given/family boundary. Require at least four characters so short East Asian
    # family names do not match unrelated longer names merely by being a substring.
    return any(
        len(shorter) >= 4 and (longer.startswith(shorter) or longer.endswith(shorter))
        for variant in variants
        for shorter, longer in ((doi_family, variant), (variant, doi_family))
    )


def _doi_author_matches_person(doi_author: VirtualPerson, person: Person) -> bool:
    doi_tokens = _full_name_tokens(doi_author)
    person_tokens = _full_name_tokens(person)
    if person.naming_convention is not NamingConvention.unspecified and sorted(
        doi_tokens
    ) == sorted(person_tokens):
        # Reviewed naming conventions let us accept Crossref field reversal without
        # hiding the common Person-table mistake of swapping two unchecked fields.
        return True
    doi_significant = _significant_full_name_tokens(doi_author)
    person_significant = _significant_full_name_tokens(person)
    if sorted(doi_significant) == sorted(person_significant) and sorted(
        doi_tokens
    ) != sorted(person_tokens):
        # Crossref often drops particles such as ``de`` and ``da`` from compound
        # Portuguese and Spanish names.
        return True
    if (
        _has_abbreviated_name_part(doi_author) or _has_abbreviated_name_part(person)
    ) and _full_name_initials(doi_author) == _full_name_initials(person):
        shared_full_tokens = (
            {token for token in doi_significant if len(token) > 1}
            & {token for token in person_significant if len(token) > 1}
        )
        if shared_full_tokens:
            # This covers citation forms such as V. Deepak and N.S. Achyuthan while
            # requiring both a shared unabbreviated token and the same complete set
            # of initials. Full-name field reversals remain lint errors.
            return True
    if person.suffix and sorted(_full_name_tokens(doi_author)) == sorted(
        _full_name_tokens(person)
    ):
        # Crossref sometimes parses a generational suffix as the family name.
        return True
    if person.given_names is None and (
        _full_name_tokens(doi_author) == _full_name_tokens(person)
        or "".join(_full_name_tokens(doi_author)) == "".join(_full_name_tokens(person))
    ):
        # Some older Person records keep an indivisible full name in family_name.
        return True
    if person.naming_convention is NamingConvention.pinyin:
        # Crossref frequently receives Chinese names in citation order but assumes
        # Western given-name/family-name order when splitting the fields.
        if sorted(_full_name_tokens(doi_author)) == sorted(_full_name_tokens(person)):
            return True
        if (
            doi_author.given_names
            and person.given_names
            and _normalized_author_name_part(doi_author.family_name)
            == _normalized_author_name_part(person.given_names)
            and _normalized_author_name_part(doi_author.given_names)
            == _normalized_author_name_part(person.family_name)
        ):
            return True
    elif person.naming_convention is NamingConvention.burmese:
        if _full_name_tokens(doi_author) == _full_name_tokens(person):
            return True
        person_tokens = _full_name_tokens(person)
        if (
            person.given_names is None
            and person_tokens
            and _normalized_author_name_part(doi_author.family_name)
            == person_tokens[-1]
            and doi_author.initials
        ):
            doi_initial_text = _normalized_author_name_part(
                doi_author.initials
            ).replace(".", "")
            person_initial_text = "".join(token[0] for token in person_tokens[:-1])
            if doi_initial_text == person_initial_text:
                return True
    elif person.naming_convention is NamingConvention.vietnamese:
        # Vietnamese names appear in both family-middle-given and
        # given-middle-family order in bibliographic services.
        if sorted(_full_name_tokens(doi_author)) == sorted(_full_name_tokens(person)):
            return True
    if not _family_names_match(doi_author, person):
        return False
    if _given_names_match_as_subset(doi_author, person):
        return True
    doi_initials = _initial_variants(doi_author)
    person_initials = _initial_variants(person)
    if not doi_initials or not person_initials:
        return True
    return any(
        normalized_doi.startswith(normalized_person)
        or normalized_person.startswith(normalized_doi)
        for normalized_doi in doi_initials
        for normalized_person in person_initials
    )


def _format_doi_author(person: VirtualPerson) -> str:
    given_names = person.given_names or person.initials
    parts = [given_names] if given_names else []
    if person.tussenvoegsel:
        parts.append(person.tussenvoegsel)
    parts.append(person.family_name)
    if person.suffix:
        parts.append(person.suffix)
    return " ".join(parts)


def _doi_author_identity_matches(doi_author: Any, person: Person) -> bool:
    if _doi_author_matches_person(doi_author.person, person):
        return True
    if doi_author.orcid is None:
        return False
    return normalize_orcid(doi_author.orcid) in {
        normalize_orcid(tag.text)
        for tag in person.get_tags(person.tags, models.tags.PersonTag.ORCID)
    }


@LINT.add("infer_author_orcids", requires_network=True)
def infer_author_orcids(art: Article, cfg: LintConfig) -> Iterable[LintResult]:
    if art.doi is None or art.has_tag(ArticleTag.GeneralDOI):
        return
    doi_authors = models.article.api_data.get_doi_authors(art.doi)
    if not any(doi_author.orcid is not None for doi_author in doi_authors):
        return
    local_authors = art.get_authors()
    if len(doi_authors) != len(local_authors):
        yield (
            f"DOI author mismatch blocks ORCID inference: DOI has "
            f"{len(doi_authors)} authors, article has {len(local_authors)}"
        )
        return
    mismatches = [
        (index, doi_author.person, person)
        for index, (doi_author, person) in enumerate(
            zip(doi_authors, local_authors, strict=True), start=1
        )
        if not _doi_author_identity_matches(doi_author, person)
    ]
    if mismatches:
        details = "; ".join(
            f"position {index}: DOI {_format_doi_author(doi_author)!r}, "
            f"article {person.get_full_name()!r}"
            for index, doi_author, person in mismatches[:5]
        )
        if len(mismatches) > 5:
            details += f"; and {len(mismatches) - 5} more"
        yield f"DOI author mismatch blocks ORCID inference: {details}"
        return
    for doi_author, person in zip(doi_authors, local_authors, strict=True):
        if doi_author.orcid is None:
            continue
        if not is_valid_orcid(doi_author.orcid):
            yield (
                f"invalid ORCID {doi_author.orcid!r} for DOI author "
                f"{doi_author.person.family_name} in {art.doi}"
            )
            continue
        existing_tags = list(person.get_tags(person.tags, models.tags.PersonTag.ORCID))
        existing_orcids = {normalize_orcid(tag.text) for tag in existing_tags}
        if doi_author.orcid in existing_orcids:
            continue
        authentication = "authenticated " if doi_author.authenticated_orcid else ""
        if existing_tags:
            yield (
                f"DOI {art.doi} gives {authentication}ORCID {doi_author.orcid} "
                f"for {person}, which already has ORCID tags {existing_tags}"
            )
            continue
        tag = models.tags.PersonTag.ORCID(doi_author.orcid)
        yield add_tag_issue(
            f"adding {authentication}ORCID {doi_author.orcid} to {person} "
            f"from DOI {art.doi}",
            person,
            tag,
        )


def _orcid_result_matches_person(
    result: orcid.OrcidSearchResult, person: Person
) -> bool:
    existing_orcids = {
        normalize_orcid(tag.text)
        for tag in person.get_tags(person.tags, models.tags.PersonTag.ORCID)
    }
    if result.orcid in existing_orcids:
        return True
    return external_identity_matches_person(
        given_names=result.given_names,
        family_names=result.family_names,
        credit_name=result.credit_name,
        other_names=result.other_names,
        person=person,
    )


def _format_orcid_search_result(
    result: orcid.OrcidSearchResult, *, include_name_fields: bool = False
) -> str:
    name = format_external_identity(
        given_names=result.given_names,
        family_names=result.family_names,
        credit_name=result.credit_name,
    )
    details = [result.orcid]
    if include_name_fields:
        if result.given_names is not None:
            details.append(f"given names {result.given_names!r}")
        if result.family_names is not None:
            details.append(f"family name {result.family_names!r}")
    return f"{name} ({'; '.join(details)})"


def _orcid_name_similarity(result: orcid.OrcidSearchResult, person: Person) -> float:
    external_name = format_external_identity(
        given_names=result.given_names,
        family_names=result.family_names,
        credit_name=result.credit_name,
    )
    external = helpers.simplify_string(external_name, clean_words=False)
    local = helpers.simplify_string(person.get_full_name(), clean_words=False)
    if not external or not local:
        return 0
    return max(
        Levenshtein.ratio(external, local),
        Levenshtein.ratio(
            " ".join(sorted(external.split())), " ".join(sorted(local.split()))
        ),
    )


def _closest_article_author(
    result: orcid.OrcidSearchResult, authors: Sequence[Person]
) -> Person | None:
    if not authors:
        return None
    return max(authors, key=lambda person: _orcid_name_similarity(result, person))


def _format_person_for_orcid_comparison(person: Person) -> str:
    given_names = person.given_names or person.initials
    details = [f"family name {person.family_name!r}"]
    if given_names is not None:
        details.insert(0, f"given names {given_names!r}")
    return f"{person.get_full_name()!r} ({'; '.join(details)})"


@LINT.add("infer_author_orcids_from_orcid", requires_network=True)
def infer_author_orcids_from_orcid(
    art: Article, cfg: LintConfig
) -> Iterable[LintResult]:
    """Infer Person identifiers from public ORCID profiles claiming the DOI."""
    if art.doi is None or art.has_tag(ArticleTag.GeneralDOI):
        return
    results = orcid.search_orcids_by_doi(art.doi)
    if not results:
        return
    ignored_orcids = {
        normalize_orcid(tag.orcid)
        for tag in art.tags or ()
        if isinstance(tag, ArticleTag.IgnoreORCIDProfile)
    }
    local_authors = list(
        dict.fromkeys(person.resolve_redirect() for person in art.get_authors())
    )
    candidates_by_person: dict[Person, list[orcid.OrcidSearchResult]] = defaultdict(
        list
    )
    for result in results:
        if result.orcid in ignored_orcids:
            continue
        identifier_matches = [
            person
            for person in local_authors
            if result.orcid in {
                normalize_orcid(tag.text)
                for tag in person.get_tags(person.tags, models.tags.PersonTag.ORCID)
            }
        ]
        name_matches = [
            person
            for person in local_authors
            if _orcid_result_matches_person(result, person)
        ]
        # A stored identifier is stronger identity evidence than a fuzzy public-name
        # match. This matters for papers containing similar names (for example Tomasz
        # Szczygielski and Tomasz Sulej): once the identifier is assigned to exactly
        # one author, do not keep reporting the other name match as ambiguous.
        matches = identifier_matches or name_matches
        if len(matches) == 1:
            candidates_by_person[matches[0]].append(result)
        elif len(matches) > 1:
            people = ", ".join(person.get_full_name() for person in matches)
            yield (
                f"ORCID DOI author is ambiguous: {_format_orcid_search_result(result)} "
                f"matches multiple article authors: {people}"
            )
        elif any((
            result.given_names,
            result.family_names,
            result.credit_name,
            result.other_names,
        )):
            closest = _closest_article_author(result, local_authors)
            comparison = (
                "article has no authors"
                if closest is None
                else "closest article author: "
                f"{_format_person_for_orcid_comparison(closest)}"
            )
            yield (
                f"ORCID DOI author does not match an article author: "
                f"{_format_orcid_search_result(result, include_name_fields=True)}; "
                f"{comparison}"
            )

    for person, candidates in candidates_by_person.items():
        candidate_orcids = {candidate.orcid for candidate in candidates}
        existing_tags = list(person.get_tags(person.tags, models.tags.PersonTag.ORCID))
        existing_orcids = {normalize_orcid(tag.text) for tag in existing_tags}
        if len(candidate_orcids) > 1:
            # Multiple public profiles can legitimately belong to one researcher
            # (usually because ORCID did not deduplicate two registrations). Once
            # every identifier has been reviewed and stored on the Person, this
            # Article has no remaining identity discrepancy to report. Person lint
            # remains responsible for requiring an explicit multiple_orcids ignore.
            if candidate_orcids <= existing_orcids:
                continue
            yield (
                f"multiple ORCID profiles claiming DOI {art.doi} match {person}: "
                f"{sorted(candidate_orcids)}"
            )
            continue
        candidate_orcid = next(iter(candidate_orcids))
        if candidate_orcid in existing_orcids:
            continue
        if existing_tags:
            yield (
                f"ORCID search for DOI {art.doi} gives {candidate_orcid} for "
                f"{person}, which already has ORCID tags {existing_tags}"
            )
            continue
        tag = models.tags.PersonTag.ORCID(candidate_orcid)
        yield add_tag_issue(
            f"adding ORCID {candidate_orcid} to {person} from public ORCID "
            f"work DOI {art.doi}",
            person,
            tag,
        )


@LINT.add(
    "data_from_orcid",
    required_resources={LintResource.NETWORK, LintResource.SLOW},
    disabled=True,
    requires_subcode=True,
)
def data_from_orcid(art: Article, cfg: LintConfig) -> Iterable[LintResult]:
    """Compare title and year with consistent public ORCID work summaries.

    ORCID work metadata may be entered by researchers or imported from another
    service, so disagreements are evidence for review and are never autofixed.
    """
    if (
        art.doi is None
        or art.kind is ArticleKind.alternative_version
        or art.has_tag(ArticleTag.GeneralDOI)
    ):
        return
    doi = orcid.normalize_doi(art.doi)
    author_orcids = {
        normalize_orcid(tag.text)
        for person in art.get_authors()
        for tag in person.get_tags(person.tags, models.tags.PersonTag.ORCID)
    }
    evidence = [
        (author_orcid, work)
        for author_orcid in sorted(author_orcids)
        if (profile := orcid.get_orcid_profile(author_orcid)) is not None
        for work in profile.works
        if work.doi == doi
    ]
    if not evidence:
        return
    evidence_orcids = sorted({profile_orcid for profile_orcid, _ in evidence})
    source_names = sorted(
        {work.source_name for _, work in evidence if work.source_name is not None}
    )
    evidence_description = f"ORCID records {evidence_orcids}"
    if source_names:
        evidence_description += f", sources {source_names}"

    titles_by_normalized: dict[str, set[str]] = defaultdict(set)
    for _, work in evidence:
        for title in (work.title, work.translated_title):
            if title is None:
                continue
            normalized = helpers.simplify_string(title, clean_words=False).rstrip("*")
            if normalized:
                titles_by_normalized[normalized].add(title)
    article_title = (
        helpers.simplify_string(art.title, clean_words=False).rstrip("*")
        if art.title is not None
        else None
    )
    if (
        article_title is not None
        and article_title not in titles_by_normalized
        and len(titles_by_normalized) == 1
    ):
        ((_, display_titles),) = titles_by_normalized.items()
        yield LintIssue(
            f"title mismatch: {sorted(display_titles)!r} "
            f"({evidence_description}) vs. "
            f"{art.title} (article)",
            subcode="title",
        )

    years = {
        work.publication_year
        for _, work in evidence
        if work.publication_year is not None
    }
    article_year = art.valid_numeric_year()
    if article_year is not None and len(years) == 1 and article_year not in years:
        yield LintIssue(
            f"year mismatch: {next(iter(years))} ({evidence_description}) vs. "
            f"{article_year} (article)",
            subcode="year",
        )


def _check_doi_title(
    art: Article, data: dict[str, Any], cfg: LintConfig
) -> Iterable[LintIssue]:
    if "title" not in data or art.title is None:
        return
    title = data["title"]
    title = re.sub(r"^[IVXCL]+\.\s*[–—\-]?", "", title)
    title = re.sub(r"Citation for this article.*", "", title)
    title = re.sub(r"^Chapter \d+\.?\s*", "", title)
    title = re.sub(r"<sup>\d+</sup>", "", title)
    title = title.replace(' class="HeadingRunIn"', "")
    simplified_doi = helpers.simplify_string(title, clean_words=False).rstrip("*")
    if not simplified_doi:
        return
    simplified_art = helpers.simplify_string(art.title, clean_words=False).rstrip("*")

    # Bulletin of Zoological Nomenclature special handling
    if (
        art.citation_group
        and art.citation_group.name == "Bulletin of Zoological Nomenclature"
    ):
        simplified_doi = re.sub(r"zn\(s\)\d+$", "", simplified_doi)
        simplified_doi = simplified_doi.removeprefix("comments").removeprefix("comment")
        simplified_art = simplified_art.removeprefix("comments").removeprefix("comment")
        if simplified_art.startswith("case") and not simplified_doi.startswith("case"):
            simplified_art = re.sub(r"^case\d+", "", simplified_art).lstrip()

    if simplified_doi == simplified_art:
        return
    # Red List data puts the authors at the end of the title
    if (
        art.doi is not None
        and art.doi.startswith("10.2305/IUCN.UK")
        and simplified_doi.startswith(simplified_art)
    ):
        return
    if cfg.interactive and not LINT.is_ignoring_lint(art, "data_from_doi:title"):
        getinput.diff_strings(simplified_doi, simplified_art)
    yield LintIssue(
        f"title mismatch: {data['title']} (DOI) vs. {art.title} (article)",
        subcode="title",
    )


def _check_doi_volume(art: Article, data: dict[str, Any]) -> Iterable[LintIssue]:
    if (
        not data.get("volume")
        or art.volume is None
        or data["volume"].lstrip("0") == art.volume
    ):
        return
    # Happens for Am. Mus. Novitates
    if "issue" in data and data["issue"] == art.volume:
        return
    if not data["volume"].isnumeric() or not art.volume.isnumeric():
        return
    # Probably a totally different convention
    if abs(int(data["volume"]) - int(art.volume)) > 1000:
        return
    yield LintIssue(
        f"volume mismatch: {data['volume']} (DOI) vs. {art.volume} (article)",
        subcode="volume",
    )


def _check_doi_issue(art: Article, data: dict[str, Any]) -> Iterable[LintIssue]:
    if not data.get("issue"):
        return
    if art.issue is None:
        if not should_not_have_issue(art):
            message = f"adding issue {data['issue']} from DOI"
            yield field_issue(message, art, "issue", data["issue"], subcode="issue")
        return
    doi_issue = data["issue"].replace("/", "-").replace("–", "-")
    if doi_issue == "1":
        return
    if doi_issue.lstrip("0") == art.issue:
        return
    if not doi_issue.isnumeric() or not art.issue.isnumeric():
        return
    # Probably a totally different convention
    if abs(int(doi_issue) - int(art.issue)) > 10:
        return
    yield LintIssue(
        f"issue mismatch: {data['issue']} (DOI) vs. {art.issue} (article)",
        subcode="issue",
    )


def _check_doi_start_page(art: Article, data: dict[str, Any]) -> Iterable[LintIssue]:
    if not data.get("start_page") or art.start_page is None:
        return
    if not data["start_page"].isnumeric():
        return
    if data["start_page"].lstrip("0") == art.start_page:
        return
    if data["start_page"] == data.get("end_page") and art.start_page != art.end_page:
        return
    yield LintIssue(
        f"start page mismatch: {data['start_page']} (DOI) vs. {art.start_page} (article)",
        subcode="start_page",
    )


def _check_doi_end_page(art: Article, data: dict[str, Any]) -> Iterable[LintIssue]:
    if not data.get("end_page") or art.start_page is None:
        return
    if data["end_page"] == 1 or not data["end_page"].isnumeric():
        return
    if data["end_page"].lstrip("0") == art.end_page:
        return
    if data.get("start_page") == data["end_page"] and art.start_page != art.end_page:
        return
    yield LintIssue(
        f"end page mismatch: {data['end_page']} (DOI) vs. {art.end_page} (article)",
        subcode="end_page",
    )


def _check_doi_article_number(
    art: Article, data: dict[str, Any]
) -> Iterable[LintIssue]:
    if not data.get("article_number"):
        return
    if art.article_number is None:
        message = f"adding article number {data['article_number']} from DOI"
        yield field_issue(
            message,
            art,
            "article_number",
            data["article_number"],
            subcode="article_number",
        )
    elif data["article_number"] != art.article_number and not re.fullmatch(
        rf"(e|[a-z]+\.){re.escape(data["article_number"])}", art.article_number
    ):
        yield LintIssue(
            f"article number mismatch: {data['article_number']} (DOI) vs. {art.article_number} (article)",
            subcode="article_number",
        )


def _check_doi_isbn(art: Article, data: dict[str, Any]) -> Iterable[LintIssue]:
    if "isbn" not in data or not data["isbn"]:
        return
    existing = art.get_identifier(ArticleTag.ISBN)
    if existing is None:
        return
    existing_cleaned = existing.replace("-", "").replace(" ", "")
    new_cleaned = data["isbn"].replace("-", "").replace(" ", "")
    if existing_cleaned != new_cleaned:
        yield LintIssue(
            f"ISBN mismatch: {data['isbn']} (DOI) vs. {existing} (article)",
            subcode="isbn",
        )


def _check_doi_authors(
    art: Article, data: dict[str, Any], cfg: LintConfig
) -> Iterable[LintResult]:
    if "author_tags" not in data:
        return
    doi_authors = data["author_tags"]
    if len(doi_authors) != len(art.author_tags):
        return
    new_authors: list[AuthorTag] = []
    new_people: dict[int, VirtualPerson] = {}
    for doi_author, tag in zip(doi_authors, art.author_tags, strict=True):
        art_author = tag.person
        if is_more_specific_than(doi_author, art_author):
            candidate = doi_author.find_reusable_person()
            if candidate is None:
                new_people[len(new_authors)] = doi_author
                new_authors.append(tag)
            else:
                new_authors.append(
                    AuthorTag.Author(
                        _canonical_doi_author_person(candidate, art_author)
                    )
                )
        else:
            new_authors.append(tag)
    message = "updating authors from DOI"
    if new_people:
        yield LintIssue(
            message,
            subcode="authors",
            fix=LintFix((
                _UpdateDoiAuthors(
                    art,
                    tuple(art.author_tags),
                    tuple(new_authors),
                    tuple(new_people.items()),
                ),
            )),
        )
    elif new_authors != list(art.author_tags):
        if cfg.interactive and not LINT.is_ignoring_lint(art, "data_from_doi:authors"):
            getinput.print_diff(art.author_tags, new_authors)
        yield field_issue(
            message, art, "author_tags", tuple(new_authors), subcode="authors"
        )


@dataclass(frozen=True)
class _UpdateDoiAuthors:
    target: Article
    expected: tuple[AuthorTag, ...]
    updated: tuple[AuthorTag, ...]
    new_people: tuple[tuple[int, VirtualPerson], ...]

    @property
    def is_virtual_safe(self) -> bool:
        return False

    def validate(self) -> bool:
        if tuple(self.target.author_tags) != self.expected:
            raise LintFixError(f"{self.target}: authors changed before DOI autofix")
        return True

    def apply(self) -> None:
        tags = list(self.updated)
        for index, name in self.new_people:
            tags[index] = AuthorTag.Author(
                _resolve_doi_author_person(name, tags[index].person)
            )
        self.target.author_tags = tuple(tags)  # type: ignore[assignment]


def _resolve_doi_author_person(doi_author: VirtualPerson, current: Person) -> Person:
    """Create a DOI author without ever returning a redirect Person.

    A more detailed deposited spelling may already exist only as a redirect to the
    current canonical Person. Returning that spelling made the DOI lint recreate
    references to redirects on every run.
    """
    return _canonical_doi_author_person(doi_author.create_person(), current)


def _canonical_doi_author_person(candidate: Person, current: Person) -> Person:
    seen: set[int] = set()
    while candidate.type in (PersonType.hard_redirect, PersonType.soft_redirect):
        if candidate.id in seen or candidate.target is None:
            return current
        seen.add(candidate.id)
        candidate = candidate.target
    if candidate == current or candidate.is_more_specific_than(current):
        return candidate
    return current


@LINT.add("infer_pmid", requires_network=True)
def infer_pmid(art: Article, cfg: LintConfig) -> Iterable[LintResult]:
    if (
        art.has_tag(ArticleTag.PMID)
        or art.type is ArticleType.SUPPLEMENT
        or art.kind is ArticleKind.alternative_version
    ):
        return
    year = art.numeric_year()
    if year is None:
        return
    if art.citation_group is None:
        return
    # Also try for newly added articles, in case a new journal has PMIDs now
    if not (
        (year > 2000 and art.id > 72_000)
        or art.citation_group.may_have_article_identifier(ArticleIdentifier.pmid, year)
    ):
        return
    pmid = models.article.api_data.infer_pmid_for_article(art)
    if pmid is None:
        return
    message = f"adding PMID {pmid} inferred from DOI"
    yield add_tag_issue(message, art, ArticleTag.PMID(pmid))


@LINT.add("data_from_pubmed", requires_network=True, requires_subcode=True)
def data_from_pubmed(art: Article, cfg: LintConfig) -> Iterable[LintResult]:
    """Compare article data against PubMed (via ESummary) when PMID is present.

    Similar spirit to data_from_doi: warn on inconsistencies; autofix missing issue.
    """
    pmid = art.get_identifier(ArticleTag.PMID)
    if not pmid or art.kind is ArticleKind.alternative_version:
        return
    data = models.article.api_data.expand_pubmed_json(pmid)
    if not data:
        raise LintIncomplete(f"no usable PubMed metadata for PMID {pmid}")
    if data.get("doi") and art.doi and data["doi"].casefold() != art.doi.casefold():
        yield LintIssue(
            f"DOI mismatch: {data['doi']} (PubMed) vs. {art.doi} (article)",
            subcode="doi",
        )
        return
    # Title
    if data.get("title") and art.title:
        pubmed_title = data["title"]
        pubmed_title = pubmed_title.replace(" amp; ", " & ")
        simplified_src = (
            helpers.simplify_string(pubmed_title, clean_words=False)
            .rstrip("*")
            .replace("'", "")
        )
        options = {simplified_src}
        # Sometimes PubMed prefixes something like "Paleontology:" or "Evolution."
        for c in ":", ".":
            if c in pubmed_title:
                alt_simplified_src = (
                    helpers.simplify_string(
                        pubmed_title.split(c, 1)[1], clean_words=False
                    )
                    .rstrip("*")
                    .replace("'", "")
                )
                options.add(alt_simplified_src)
        simplified_art = (
            helpers.simplify_string(art.title, clean_words=False)
            .rstrip("*")
            .replace("'", "")
        )
        if simplified_src and simplified_art not in options:
            if cfg.interactive and not LINT.is_ignoring_lint(
                art, "data_from_pubmed:title"
            ):
                getinput.diff_strings(simplified_src, simplified_art)
            yield LintIssue(
                f"title mismatch: {pubmed_title} (PubMed) vs. {art.title} (article)",
                subcode="title",
            )
    # Journal
    if data.get("journal") and art.citation_group is not None:
        pubmed_journal = data["journal"].casefold()
        article_journal = art.citation_group.name.casefold()
        # PubMed tends to give longer journal names, e.g. "Die Naturwissenschaften" vs. "Naturwissenschaften"
        # and "Proceedings of the National Academy of Sciences of the United States of America" vs. "Proceedings of the National Academy of Sciences"
        if not pubmed_journal.startswith(
            article_journal
        ) and not pubmed_journal.endswith(pubmed_journal):
            yield LintIssue(
                f"journal mismatch: {data['journal']} (PubMed) vs. {art.citation_group.name} (article)",
                subcode="journal",
            )
    yield from _check_pubmed_pmc_fields(art, data, "PubMed")


def _check_pubmed_pmc_fields(
    art: Article, data: dict[str, Any], provider: str
) -> Iterable[LintIssue]:
    # Volume
    if data.get("volume") and art.volume is not None:
        if (
            data["volume"].lstrip("0") != art.volume
            and data["volume"].isnumeric()
            and art.volume.isnumeric()
        ):
            if abs(int(data["volume"]) - int(art.volume)) <= 1000:
                yield LintIssue(
                    f"volume mismatch: {data['volume']} ({provider}) vs. {art.volume} (article)",
                    subcode="volume",
                )
    # Issue (autofix if missing and appropriate)
    if data.get("issue"):
        if art.issue is None:
            if not should_not_have_issue(art):
                message = f"adding issue {data['issue']} from {provider}"
                yield field_issue(message, art, "issue", data["issue"], subcode="issue")
        else:
            src_issue = data["issue"].replace("/", "-").replace("–", "-")
            if (
                src_issue != "1"
                and src_issue.lstrip("0") != art.issue
                and src_issue.isnumeric()
                and art.issue.isnumeric()
            ):
                if abs(int(src_issue) - int(art.issue)) <= 10:
                    yield LintIssue(
                        f"issue mismatch: {data['issue']} ({provider}) vs. {art.issue} (article)",
                        subcode="issue",
                    )

    if data.get("start_page") and art.start_page is not None:
        sp = data["start_page"]
        if sp.isnumeric() and sp.lstrip("0") != art.start_page:
            if not (data.get("end_page") == sp and art.start_page != art.end_page):
                yield LintIssue(
                    f"start page mismatch: {sp} ({provider}) vs. {art.start_page} (article)",
                    subcode="start_page",
                )

    if data.get("end_page") and art.end_page is not None:
        ep = data["end_page"]
        if ep.isnumeric() and ep != "1" and ep.lstrip("0") != art.end_page:
            if not (data.get("start_page") == ep and art.start_page != art.end_page):
                yield LintIssue(
                    f"end page mismatch: {ep} ({provider}) vs. {art.end_page} (article)",
                    subcode="end_page",
                )

    if (
        data.get("doi")
        and not art.doi
        and models.article.api_data.is_doi_valid(data["doi"])
    ):
        message = f"adding DOI {data['doi']} from {provider}"
        yield field_issue(message, art, "doi", data["doi"], subcode="doi")


@LINT.add("data_from_pmc", requires_network=True, requires_subcode=True)
def data_from_pmc(art: Article, cfg: LintConfig) -> Iterable[LintResult]:
    """Compare article data against PMC (via Europe PMC) when PMCID is present."""
    pmc = art.get_identifier(ArticleTag.PMC)
    if not pmc or art.kind is ArticleKind.alternative_version:
        return
    data = models.article.api_data.expand_pmc_json(pmc)
    if not data:
        raise LintIncomplete(f"no usable PMC metadata for PMCID {pmc}")
    if data.get("doi") and art.doi and data["doi"].casefold() != art.doi.casefold():
        yield LintIssue(
            f"DOI mismatch: {data['doi']} (PMC) vs. {art.doi} (article)", subcode="doi"
        )
        return
    # Title
    if data.get("title") and art.title:
        simplified_src = helpers.simplify_string(
            data["title"], clean_words=False
        ).rstrip("*")
        simplified_art = helpers.simplify_string(art.title, clean_words=False).rstrip(
            "*"
        )
        if simplified_src and simplified_src != simplified_art:
            if cfg.interactive and not LINT.is_ignoring_lint(
                art, "data_from_pmc:title"
            ):
                getinput.diff_strings(simplified_src, simplified_art)
            yield LintIssue(
                f"title mismatch: {data['title']} (PMC) vs. {art.title} (article)",
                subcode="title",
            )
    # Skip journal, PMC often shows abbreviated journal names
    yield from _check_pubmed_pmc_fields(art, data, "PMC")
    # PMID (optional add if present and missing)
    if not art.get_identifier(ArticleTag.PMID):
        for tag in data.get("tags", []) or []:
            if isinstance(tag, ArticleTag.PMID):
                message = f"adding PMID {tag.text} from PMC"
                yield add_tag_issue(message, art, tag, subcode="pmid")


@LINT.add("infer_pmc", requires_network=True)
def infer_pmc(art: Article, cfg: LintConfig) -> Iterable[LintResult]:
    """Infer PMCID for articles lacking it, using PMID/DOI or metadata as fallback."""
    if (
        art.get_identifier(ArticleTag.PMC)
        or art.kind is ArticleKind.alternative_version
        or art.type is ArticleType.SUPPLEMENT
    ):
        return
    year = art.numeric_year()
    if year is None:
        return
    if art.citation_group is None:
        return
    # Also try for newly added articles, in case a new journal has PMIDs now
    if not (
        (year > 2000 and art.id > 72_000)
        or art.citation_group.may_have_article_identifier(ArticleIdentifier.pmc, year)
        or art.has_tag(ArticleTag.PMID)
    ):
        return

    # An exact DOI is stronger evidence than an existing PMID. If it does not map
    # to a PMCID, do not fall back through a possibly incorrect PMID or metadata
    # search.
    if art.doi:
        pmcid = models.article.api_data.get_pmcid_from_idconv(art.doi)
        if not pmcid:
            pmcid = models.article.api_data.get_pmcid_from_doi_via_europe_pmc(art.doi)
    elif pmid := art.get_identifier(ArticleTag.PMID):
        pmcid = models.article.api_data.get_pmcid_from_idconv(pmid)
    elif art.title:
        pmcid = models.article.api_data.get_pmcid_from_metadata(
            title=art.title, year=str(year), journal=art.citation_group.name
        )
    else:
        pmcid = None
    if not pmcid:
        return
    message = f"adding PMCID {pmcid}"
    yield add_tag_issue(message, art, ArticleTag.PMC(pmcid))


def _check_zoobank_year(art: Article, data: dict[str, Any]) -> Iterable[LintIssue]:
    if not data.get("year"):
        return
    zoobank_year = data["year"]
    if zoobank_year.isnumeric():
        art_year = art.numeric_year()
        if abs(int(zoobank_year) - (art_year or 0)) > 1:
            yield LintIssue(
                f"year mismatch: {zoobank_year} (Zoobank) vs. {art_year} (article)",
                subcode="year",
            )
    elif zoobank_year != str(art.numeric_year()):
        yield LintIssue(
            f"year mismatch: {zoobank_year} (Zoobank) vs. {art.numeric_year()} (article)",
            subcode="year",
        )


@LINT.add("data_from_zoobank", requires_network=True, requires_subcode=True)
def data_from_zoobank(art: Article, cfg: LintConfig) -> Iterable[LintIssue]:
    if art.kind is ArticleKind.alternative_version:
        return
    incomplete = False
    for tag in art.get_tags(art.tags, ArticleTag.LSID):
        lsid = tag.text
        try:
            data = zoobank.get_zoobank_data_for_article(lsid)
        except requests.RequestException, zoobank.ZooBankUnavailableError:
            # ZooBank is intermittently unavailable and may return a crawler-
            # verification page instead of API data. Keep checking other LSIDs.
            incomplete = True
            continue

        yield from _check_zoobank_year(art, data)

        if data.get("title") and art.title:
            simplified_src = helpers.simplify_string(
                data["title"], clean_words=False
            ).rstrip("*")
            simplified_art = helpers.simplify_string(
                art.title, clean_words=False
            ).rstrip("*")
            if simplified_src and simplified_src != simplified_art:
                if cfg.interactive and not LINT.is_ignoring_lint(
                    art, "data_from_zoobank:title"
                ):
                    getinput.diff_strings(simplified_src, simplified_art)
                yield LintIssue(
                    f"title mismatch: {data['title']} (Zoobank) vs. {art.title} (article)",
                    subcode="title",
                )

        if data.get("volume") and art.volume:
            if data["volume"].lstrip("0") != art.volume and not (
                art.volume.isnumeric() and not data["volume"].isnumeric()
            ):
                yield LintIssue(
                    f"volume mismatch: {data['volume']} (Zoobank) vs. {art.volume} (article)",
                    subcode="volume",
                )

        if data.get("number") and art.issue:
            if (
                data["number"].lstrip("0") != art.issue
                and not (art.issue.isnumeric() and not data["number"].isnumeric())
                and data["number"] != art.article_number
            ):
                yield LintIssue(
                    f"issue mismatch: {data['number']} (Zoobank) vs. {art.issue} (article)",
                    subcode="issue",
                )

        if data.get("startpage") and art.start_page:
            if data["startpage"].lstrip("0") != art.start_page:
                yield LintIssue(
                    f"start page mismatch: {data['startpage']} (Zoobank) vs. {art.start_page} (article)",
                    subcode="start_page",
                )
        if data.get("endpage") and art.end_page:
            if data["endpage"].lstrip("0") != art.end_page:
                yield LintIssue(
                    f"end page mismatch: {data['endpage']} (Zoobank) vs. {art.end_page} (article)",
                    subcode="end_page",
                )

        if data.get("referencetype") == "Journal Article":
            journal_name = data.get("parentreference")
            if journal_name and art.citation_group:
                simplified_src = helpers.simplify_string(
                    journal_name, clean_words=False
                )
                simplified_art = helpers.simplify_string(
                    art.citation_group.name, clean_words=False
                )
                if simplified_src and simplified_art not in simplified_src:
                    if cfg.interactive and not LINT.is_ignoring_lint(
                        art, "data_from_zoobank:journal"
                    ):
                        getinput.diff_strings(simplified_src, simplified_art)
                    yield LintIssue(
                        f"journal mismatch: {journal_name} (Zoobank) vs. {art.citation_group.name} (article)",
                        subcode="journal",
                    )
    if incomplete:
        raise LintIncomplete("at least one ZooBank reference could not be checked")


@LINT.add("raw_page_regex", required_resources={LintResource.SLOW})
def must_have_raw_page_regex(art: Article, cfg: LintConfig) -> Iterable[str]:
    if art.has_tag(ArticleTag.RawPageRegex) or art.parent is not None:
        return
    has_raw_pages: list[object] = []
    for nam in art.get_new_names_with_children():
        if any(
            page.is_raw for page in models.name.page.parse_page_text(nam.page_described)
        ):
            has_raw_pages.append(nam)
    for ce in art.get_classification_entries_with_children():
        if any(page.is_raw for page in models.name.page.parse_page_text(ce.page)):
            has_raw_pages.append(ce)
    if len(has_raw_pages) < 3:
        return
    yield f"missing RawPageRegex tag, but has {len(has_raw_pages)} raw pages (examples: {has_raw_pages[:3]})"


@LINT.add("consistent_bhl_pages")
def check_consistent_bhl_pages(art: Article, cfg: LintConfig) -> Iterable[str]:
    if not art.has_bhl_link():
        return
    bhl_page_to_page_to_objects: dict[
        str,
        dict[
            str,
            list[models.classification_entry.ClassificationEntry | models.name.Name],
        ],
    ] = {}
    page_to_bhl_page_to_objects: dict[
        str,
        dict[
            str,
            list[models.classification_entry.ClassificationEntry | models.name.Name],
        ],
    ] = {}
    for nam in art.get_new_names():
        for tag in nam.type_tags:
            if isinstance(tag, models.name.TypeTag.AuthorityPageLink):
                bhl_page_to_page_to_objects.setdefault(tag.url, {}).setdefault(
                    tag.page, []
                ).append(nam)
                page_to_bhl_page_to_objects.setdefault(tag.page, {}).setdefault(
                    tag.url, []
                ).append(nam)
    for ce in art.get_classification_entries():
        for tag in ce.tags:
            if isinstance(
                tag, models.classification_entry.ClassificationEntryTag.PageLink
            ):
                bhl_page_to_page_to_objects.setdefault(tag.url, {}).setdefault(
                    tag.page, []
                ).append(ce)
                page_to_bhl_page_to_objects.setdefault(tag.page, {}).setdefault(
                    tag.url, []
                ).append(ce)

    for bhl_page, page_to_objects in bhl_page_to_page_to_objects.items():
        if len(page_to_objects) == 1:
            continue
        yield f"multiple pages link to BHL page {bhl_page}: {pprint.pformat(page_to_objects)}"
    for page, bhl_page_to_objects in page_to_bhl_page_to_objects.items():
        if len(bhl_page_to_objects) == 1:
            continue
        yield f"multiple BHL pages link to page {page}: {pprint.pformat(bhl_page_to_objects)}"


def lint_referenced_text(text: str, prefix: str = "") -> Generator[str, None, str]:
    for ref in helpers.extract_sources(text):
        if ("/" in ref or "#" in ref) and re.search(r"^[a-z]+[/#]", ref):
            continue  # "n/123" style
        if ":" in ref:
            continue  # Status automatically changed from available to partially_suppressed because of PartiallySuppressedBy({Diademodon-conserved.pdf: International Commission on Zoological Nomenclature. 1985. Opinion 1324. _Diademodon_ Seeley, 1894 and _Diademodon tetragonus_ Seeley, 1894 conserved by the suppression of Cynochampsa _Owen_, 1859 and _Cynochampsa laniaria_ Owen, 1859 (Reptilia, Therapsida). Bulletin of Zoological Nomenclature 42(2):185-187.}, 'Official Index No. 1151')
        try:
            art = Article.select().filter(Article.name == ref).get()
        except Article.DoesNotExist:
            yield f"{prefix}referenced article {ref} does not exist"
        else:
            if target := art.get_redirect_target():
                text = text.replace(f"{{{ref}}}", f"{{{target.name}}}")
    return text


def get_issns(
    doi: str, *, verbose: bool = False
) -> tuple[str, list[tuple[ISSNKind, str]]] | None:
    data = models.article.api_data.get_doi_json(doi)
    if data is None:
        if verbose:
            print(f"{doi}: found no information")
        return None
    work = data["message"]
    journal = models.article.api_data.get_container_title(work)
    if journal is None:
        if verbose:
            print(f"{doi}: no container title")
        return None
    raw_issns = work.get("ISSN", [])
    typed_issns = work.get("issn-type", [])

    pairs = []
    seen_issns = set()
    for typed in typed_issns:
        issn = typed["value"]
        if typed["type"] == "print":
            pairs.append((ISSNKind.print, issn))
        elif typed["type"] == "electronic":
            pairs.append((ISSNKind.electronic, issn))
        else:
            print("unexpected ISSN type:", typed["type"])
            pairs.append((ISSNKind.other, issn))
        seen_issns.add(issn)
    for issn in raw_issns:
        if issn not in seen_issns:
            pairs.append((ISSNKind.other, issn))
    return html.unescape(journal), pairs


def get_cg_by_name(name: str) -> CitationGroup | None:
    try:
        cg = CitationGroup.select().filter(CitationGroup.name == name).get()
    except CitationGroup.DoesNotExist:
        return None
    if target := cg.get_redirect_target():
        return target
    return cg


def cg_matches(journal_name: str, cg: CitationGroup) -> bool:
    for cg_name in cg.get_possible_names():
        if cg_name.casefold() == journal_name.casefold().rstrip("."):
            return True
    cg_by_name = get_cg_by_name(journal_name)
    if cg_by_name is not None and cg_by_name.id == cg.id:
        return True
    return False


def _filter_ignored_issns(
    cg: CitationGroup, pairs: list[tuple[ISSNKind, str]], source: ISSNSource, title: str
) -> list[tuple[ISSNKind, str]]:
    def normalize_title(value: str) -> str:
        # Field cleanup escapes hyphens before spaces in some journal titles.
        value = value.replace("-\\ ", "- ")
        return unicodedata.normalize("NFC", " ".join(value.split())).casefold()

    normalized_title = normalize_title(title)
    ignored = {
        (tag.medium, tag.issn)
        for tag in cg.get_tags(cg.tags, CitationGroupTag.IgnoreArticleISSN)
        if tag.source is source and normalize_title(tag.title) == normalized_title
    }
    if not ignored:
        return pairs
    return [
        (kind, raw) for kind, raw in pairs if (kind, normalize_issn(raw)) not in ignored
    ]


def _infer_issn_tags(
    cg: CitationGroup, pairs: Iterable[tuple[ISSNKind, str]], *, source: ISSNSource
) -> Iterable[LintResult]:
    source_name = source.label
    media_by_issn: dict[str, set[ISSNKind]] = defaultdict(set)
    for kind, raw in pairs:
        value = normalize_issn(raw)
        if value is None:
            yield (
                f"Ignoring invalid ISSN {raw!r} from {source_name} (format or checksum)"
            )
            continue
        media_by_issn[value].add(kind)
    for value, media in sorted(media_by_issn.items()):
        known_media = media - {ISSNKind.other}
        if not known_media and (
            CitationGroupTag.ISSN(value) in cg.tags
            or CitationGroupTag.ISSNOnline(value) in cg.tags
        ):
            continue  # Untyped metadata adds no information about an existing ISSN.
        if len(known_media) != 1:
            reason = "unknown medium" if not known_media else "conflicting media"
            yield f"Ignoring ISSN {value} from {source_name}: {reason}"
            continue
        kind = next(iter(known_media))
        tag_type = (
            CitationGroupTag.ISSNOnline
            if kind is ISSNKind.electronic
            else CitationGroupTag.ISSN
        )
        opposite_type = (
            CitationGroupTag.ISSN
            if kind is ISSNKind.electronic
            else CitationGroupTag.ISSNOnline
        )
        tag = tag_type(value)
        if opposite_type(value) in cg.tags:
            yield f"ISSN {value} from {source_name} is {kind.name}, but {cg.name!r} has it under the opposite medium"
            continue
        if tag in cg.tags:
            continue
        existing = [old.text for old in cg.get_tags(cg.tags, tag_type)]
        if existing:
            yield f"ISSN {value} ({kind.name}) from {source_name} differs from {existing} on {cg.name!r}; verify journal identity/title history"
            continue
        yield add_tag_issue(f"adding ISSN tag {tag} from {source_name}", cg, tag)


@LINT.add("infer_issn", requires_network=True)
def infer_issn(art: Article, cfg: LintConfig) -> Iterable[LintResult]:
    if art.type is not ArticleType.JOURNAL or art.doi is None:
        return
    cg = art.citation_group
    if cg is None or cg.type is not ArticleType.JOURNAL:
        return
    issns = get_issns(art.doi, verbose=cfg.verbose)
    if issns is None:
        return
    journal_name, pairs = issns
    pairs = _filter_ignored_issns(cg, pairs, ISSNSource.crossref, journal_name)
    if not pairs:
        return
    if not cg.matches_metadata_title(journal_name):
        yield (
            f"Ignoring ISSNs {pairs} because {journal_name!r} (CrossRef)"
            f" does not match {cg.name!r} (citation group)."
        )
        return
    yield from _infer_issn_tags(cg, pairs, source=ISSNSource.crossref)


@LINT.add("must_have_doi")
def must_have_doi(art: Article, cfg: LintConfig) -> Iterable[str]:
    if art.doi is not None:
        return
    if (
        art.citation_group is None
        or art.type is ArticleType.SUPPLEMENT
        or art.kind is ArticleKind.alternative_version
    ):
        return
    year = art.numeric_year()
    if not art.citation_group.must_have_article_identifier(ArticleIdentifier.doi, year):
        return
    if art.has_tag(ArticleTag.JSTOR):
        return
    if has_bhl_url(art):
        return
    yield "missing DOI"


COVERED_FOLDERS = (
    "Amniota/Araeoscelidia",
    "Amniota/Choristodera",
    "Amniota/Drepanosauromorpha",
    "Amniota/Ichthyosauromorpha",
    "Artiodactyla",
    "Carnivora",
    "Chiroptera",
    "Chordata/Cephalochordata",
    "Chordata/Ichnotaxa",
    "Chordata/Veterovata",
    "Cricetidae",
    "Eulipotyphla",
    "Lissamphibia/Allocaudata",
    "Lissamphibia/Gymnophiona",
    "Mammalia",
    "Muridae",
    "Perissodactyla",
    "Primates",
    "Reptilia",
    "Rodentia",
    "Saurischia",
    "Squamata/Dibamia",
    "Squamata/Other and indeterminate",
    "Squamata/Parviraptoridae",
    "Squamata/Polyglyphanodontia",
    "Testudinata",
    # Completely excluded: Anura, Aves, Inter-group, Various
)


@LINT.add("must_have_new_names")
def must_have_new_names(art: Article, cfg: LintConfig) -> Iterable[str]:
    if not art.name.endswith(" nov.pdf") or art.kind != ArticleKind.electronic:
        return
    if art.path is None or not art.path.startswith(COVERED_FOLDERS):
        return
    if any(art.get_new_names()) or any(art.get_classification_entries()):
        return
    if art.has_tag(ArticleTag.NonOriginal):
        return
    yield "article has no new names"


EXCLUDED_GENERA = {
    "Patagonia",
    "Arizona",
    "Ten",
    "Hamster",
    "Laurasia",
    "Opossum",
    "Tingamarra",
    "Carolina",
    "Tarsier",
    "Marmot",
    "Felix",
    "Margarita",
    "Pan",
}


def get_snippets_needing_italics(text: str) -> Iterable[str]:
    # looks like "G. species"
    for match in re.findall(r"\b([A-Z]\. [a-z]{4,})\b(?!\")", text):
        yield match

    # looks like "Genus species" and is a known combination
    known_binomials = get_known_binomials()
    for match in re.findall(r"\b([A-Z][a-z]+ [a-z]{3,})\b(?!\")", text):
        if match in known_binomials:
            # Mammalian Species accounts without italics
            if match == text:
                return
            yield match

    # Looks like a generic name
    known_genera = get_known_genera()
    known_higher = get_known_higher_taxa()
    for match in re.findall(r"(?<!\")\b([A-Z][a-z]+)\b(?!\")", text):
        if (
            match in known_genera
            and match not in known_higher
            and match not in EXCLUDED_GENERA
        ):
            yield match


@functools.cache
def get_known_binomials() -> set[str]:
    return {
        nam.corrected_original_name
        for nam in models.Name.select_valid().filter(
            models.Name.group == Group.species,
            models.Name.corrected_original_name != None,
            models.Name.original_rank == Rank.species,
        )
        if nam.corrected_original_name is not None
    }


@functools.cache
def get_known_genera() -> set[str]:
    return {
        nam.corrected_original_name
        for nam in models.Name.select_valid().filter(
            models.Name.group == Group.genus,
            models.Name.corrected_original_name != None,
        )
        if nam.corrected_original_name is not None
    }


@functools.cache
def get_known_higher_taxa() -> set[str]:
    return {
        nam.corrected_original_name
        for nam in models.Name.select_valid().filter(
            models.Name.group.is_in([Group.family, Group.high]),
            models.Name.corrected_original_name != None,
        )
        if nam.corrected_original_name is not None
    }


def _clear_italics_caches() -> None:
    get_known_binomials.cache_clear()
    get_known_genera.cache_clear()
    get_known_higher_taxa.cache_clear()


@LINT.add("must_have_italics", clear_caches=_clear_italics_caches)
def must_have_italics(art: Article, cfg: LintConfig) -> Iterable[LintResult]:
    if art.title is None:
        return
    already_replaced: set[str] = set()
    for snippet in get_snippets_needing_italics(art.title):
        message = LintIssue(
            f"snippet {snippet!r} should probably be italicized",
            hint=(
                "Check whether the title uses the word as a scientific name. If not, "
                "retain roman type and document that reading with "
                "IgnoreLint."
            ),
        )
        if (
            cfg.interactive
            and art.title.count(snippet) == 1
            and not LINT.is_ignoring_lint(art, "must_have_italics")
            # Guard against cases where we first replace "Dacnomys millardi" -> "_Dacnomys millardi_"
            # and then later the code wants us to put more underscores around just the genus name.
            and not any(existing.startswith(snippet) for existing in already_replaced)
        ):
            art.display()
            print(message)
            print(art.title)
            new_title = art.title.replace(snippet, f"_{snippet}_")
            print(new_title)
            choice = getinput.choose_one_by_name(
                ["a", "i"],
                message="Choose (a=accept, i=ignore): ",
                print_choices=False,
                callbacks=art.get_adt_callbacks(),
            )
            match choice:
                case "a":
                    already_replaced.add(snippet)
                    art.title = new_title
                    continue
                case "i":
                    art.add_tag(ArticleTag.IgnoreLint("must_have_italics"))
                    yield message
                    return
        yield message
