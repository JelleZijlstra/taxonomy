"""Guarded changes to the auxiliary selection of a managed ItemFile-backed Article."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import replace
from typing import Any

from taxonomy.applicator import generic
from taxonomy.applicator.proposals import ProposalBuilder
from taxonomy.db.models import Article
from taxonomy.db.models.article import ArticleTag
from taxonomy.library import integration
from taxonomy.library.pdf_facts import PDFFacts, inspect_pdf
from taxonomy.library.references import NotAvailableOffline, PDFReference
from taxonomy.library.service import configured_library

type Ranges = tuple[tuple[int, int], ...]


def _ranges(value: object) -> Ranges:
    if not isinstance(value, list):
        raise generic.RecommendationError(
            "auxiliary_ranges must be a list of page pairs"
        )
    ranges = []
    for pair in value:
        if (
            not isinstance(pair, list)
            or len(pair) != 2
            or any(type(page) is not int for page in pair)
            or not 1 <= pair[0] <= pair[1]
        ):
            raise generic.RecommendationError("invalid auxiliary page range")
        ranges.append((pair[0], pair[1]))
    return tuple(sorted(ranges))


def parse(data: Mapping[str, Any]) -> tuple[dict[str, Any], dict[str, Any]]:
    match, values = data.get("match"), data.get("values")
    keys = ("file_id", "item_file_id", "start_page", "end_page")
    if not isinstance(match, dict) or set(match) != {*keys, "auxiliary_ranges"}:
        raise generic.RecommendationError(
            "match requires file_id, item_file_id, start_page, end_page and auxiliary_ranges"
        )
    if not isinstance(values, dict) or set(values) != {"auxiliary_ranges"}:
        raise generic.RecommendationError("values requires only auxiliary_ranges")
    if any(type(match[key]) is not int or match[key] < 1 for key in keys):
        raise generic.RecommendationError(
            "match IDs and page numbers must be positive integers"
        )
    if match["start_page"] > match["end_page"]:
        raise generic.RecommendationError("invalid primary page range")
    before, after = _ranges(match["auxiliary_ranges"]), _ranges(
        values["auxiliary_ranges"]
    )
    if before == after:
        raise generic.RecommendationError("auxiliary_ranges must change")
    return {**match, "auxiliary_ranges": before}, {"auxiliary_ranges": after}


def validate_rows(rows: Iterable[generic.Recommendation]) -> None:
    rows = list(rows)
    guarded: set[tuple[str, int | None]] = set()
    for row in rows:
        if row.action == generic.SET_ARTICLE_AUXILIARY_RANGES:
            assert row.match is not None
            key = ("Article", row.object.object_id)
            if key in guarded:
                raise generic.RecommendationError(
                    "duplicate Article auxiliary range edit"
                )
            guarded.add(key)
    item_ids = {
        row.match["item_file_id"]
        for row in rows
        if row.action == generic.SET_ARTICLE_AUXILIARY_RANGES and row.match is not None
    }
    for row in rows:
        if row.action in {generic.SET_ARTICLE_AUXILIARY_RANGES, generic.MANUAL_REVIEW}:
            continue
        for spec in (row.object, row.target):
            if spec is None:
                continue
            if (spec.model, spec.object_id) in guarded or (
                spec.model == "ItemFile" and spec.object_id in item_ids
            ):
                raise generic.RecommendationError(
                    "mutation overlaps an Article auxiliary range edit"
                )


def _snapshot(
    row: generic.Recommendation, article: Article
) -> tuple[PDFReference, PDFReference, Ranges]:
    assert row.match is not None and row.values is not None
    article.load()
    if article.name != row.object.label or article.is_invalid():
        raise generic.RecommendationError("Article label or status changed")
    current = integration.backing(article)
    item_tags = list(article.get_tags(article.tags, ArticleTag.ItemFile))
    if (
        not isinstance(current, PDFReference)
        or integration.primary(article) is not None
        or len(item_tags) != 1
    ):
        raise generic.RecommendationError("expected a managed ItemFile-backed Article")
    item_tag = item_tags[0]
    item_file = integration.primary(item_tag.item_file)
    if (
        item_file != current.file
        or current.file.file_id != row.match["file_id"]
        or item_tag.item_file.id != row.match["item_file_id"]
        or (item_tag.start_page, item_tag.end_page)
        != (current.start_page, current.end_page)
        or (current.start_page, current.end_page)
        != (row.match["start_page"], row.match["end_page"])
    ):
        raise generic.RecommendationError("bound file or primary range changed")
    tag_ranges = tuple(
        sorted(
            (tag.start_page, tag.end_page)
            for tag in article.get_tags(article.tags, ArticleTag.AuxiliaryPageRange)
        )
    )
    before, after = row.match["auxiliary_ranges"], row.values["auxiliary_ranges"]
    if current.auxiliary_ranges not in (before, after) or tag_ranges not in (
        before,
        after,
    ):
        raise generic.RecommendationError("auxiliary ranges changed since review")
    try:
        expected = replace(current, auxiliary_ranges=after)
        previous = replace(current, auxiliary_ranges=before)
    except ValueError as exc:
        raise generic.RecommendationError(str(exc)) from exc
    # The existing verified selection establishes that all earlier leaves exist.
    # Extending beyond it requires facts for the same immutable PDF.
    assert previous.end_page is not None
    previous_max = (
        max(previous.end_page, *(end for _, end in before))
        if before
        else previous.end_page
    )
    if any(end > previous_max for _, end in after) and current != expected:
        facts = PDFFacts.load(current.file.sha256)
        if facts is None:
            try:
                with (
                    configured_library() as library,
                    library.cache.review(current.file) as path,
                ):
                    facts = inspect_pdf(path)
            except NotAvailableOffline as exc:
                raise generic.RecommendationError(
                    "PDF content is required to extend beyond the verified selection"
                ) from exc
        if not facts.readable or any(end > facts.page_count for _, end in after):
            raise generic.RecommendationError(
                "auxiliary range exceeds the readable PDF"
            )
    return current, expected, tag_ranges


def plan(row: generic.Recommendation, article: Article) -> generic.PlannedAction:
    current, expected, tag_ranges = _snapshot(row, article)
    return generic.PlannedAction(
        row,
        article,
        current,
        expected,
        already_applied=current == expected and tag_ranges == expected.auxiliary_ranges,
    )


def _updated_tags(article: Article, ranges: Ranges) -> tuple[ArticleTag, ...]:
    return tuple(
        sorted(
            [
                *(
                    tag
                    for tag in article.tags
                    if not isinstance(tag, ArticleTag.AuxiliaryPageRange)
                ),
                *(ArticleTag.AuxiliaryPageRange(start, end) for start, end in ranges),
            ]
        )
    )


def add_virtual(action: generic.PlannedAction, builder: ProposalBuilder) -> None:
    if not action.already_applied:
        article = builder.copy(
            action.object,
            context=f"manifest line {action.recommendation.line_number} PDF ranges",
        )
        article.tags = _updated_tags(article, action.new_value.auxiliary_ranges)


def execute(action: generic.PlannedAction, *, apply: bool) -> None:
    row = action.recommendation
    article = action.object
    assert row.match is not None and row.values is not None
    verb = (
        "SET_ARTICLE_AUXILIARY_RANGES"
        if apply
        else "WOULD_SET_ARTICLE_AUXILIARY_RANGES"
    )
    if action.already_applied:
        verb = "SKIP_ALREADY_APPLIED"
    print(
        f"{verb} object=Article:{article.id} "
        f"{row.match['auxiliary_ranges']} -> {row.values['auxiliary_ranges']}"
    )
    if not apply or action.already_applied:
        return
    current, expected, tags = _snapshot(row, article)
    if current != expected:
        integration.rebind(article, expected, expected=current, reason=row.reason)
    if tags != expected.auxiliary_ranges:
        article.tags = _updated_tags(article, expected.auxiliary_ranges)
