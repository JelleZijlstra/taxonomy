"""Attach ordered PDF ranges to an existing reference Article."""

from __future__ import annotations

import re
import tempfile
from collections.abc import Iterable, Mapping
from functools import cache
from pathlib import Path
from typing import Any

from taxonomy import config
from taxonomy.applicator import generic
from taxonomy.applicator.proposals import ProposalBuilder
from taxonomy.db.constants import ArticleKind
from taxonomy.db.models import Article, ItemFile
from taxonomy.db.models.article import ArticleTag
from taxonomy.library import integration
from taxonomy.library.pdf_facts import PDFFacts, inspect_pdf
from taxonomy.library.references import (
    DownloadPolicy,
    FileRef,
    MultiPDFReference,
    NotAvailableOffline,
    PDFReference,
    PDFSegment,
    document_download_policy,
)
from taxonomy.library.service import configured_library


def parse(data: Mapping[str, Any]) -> tuple[dict[str, Any], dict[str, Any]]:
    match, values = data.get("match"), data.get("values")
    if match != {"backing": None}:
        raise generic.RecommendationError("match must require no existing PDF backing")
    if not isinstance(values, dict) or set(values) != {"sources", "segments"}:
        raise generic.RecommendationError("values requires sources and segments")
    sources, segments = values["sources"], values["segments"]
    if not isinstance(sources, dict) or not sources:
        raise generic.RecommendationError("sources must be a nonempty object")
    for key, source in sources.items():
        if (
            not isinstance(key, str)
            or not key
            or not isinstance(source, dict)
            or set(source) != {"model", "id", "label", "sha256"}
            or source["model"] not in ("Article", "ItemFile")
            or type(source["id"]) is not int
            or source["id"] < 1
            or not isinstance(source["label"], str)
            or not source["label"].strip()
            or not isinstance(source["sha256"], str)
            or not re.fullmatch(r"[0-9a-f]{64}", source["sha256"])
        ):
            raise generic.RecommendationError(f"invalid PDF source {key!r}")
    if not isinstance(segments, list) or not segments:
        raise generic.RecommendationError("segments must be a nonempty list")
    used_sources = set()
    for segment in segments:
        if (
            not isinstance(segment, dict)
            or set(segment) != {"source", "start_page", "end_page", "locator"}
            or not isinstance(segment["source"], str)
            or segment["source"] not in sources
            or type(segment["start_page"]) is not int
            or type(segment["end_page"]) is not int
            or not 1 <= segment["start_page"] <= segment["end_page"]
            or not isinstance(segment["locator"], str)
            or not segment["locator"].strip()
        ):
            raise generic.RecommendationError("invalid PDF segment")
        used_sources.add(segment["source"])
    if used_sources != set(sources):
        raise generic.RecommendationError("every source must supply a segment")
    return match, values


def source_objects(row: generic.Recommendation) -> set[tuple[str, int]]:
    assert row.values is not None
    return {
        (source["model"], source["id"]) for source in row.values["sources"].values()
    }


def validate_rows(rows: Iterable[generic.Recommendation]) -> None:
    rows = list(rows)
    guarded = set()
    sources = set()
    for row in rows:
        if row.action == generic.ATTACH_ARTICLE_PDF_BACKING:
            key = (row.object.model, row.object.object_id)
            if key in guarded:
                raise generic.RecommendationError(
                    "duplicate Article PDF backing attachment"
                )
            guarded.add(key)
            sources.update(source_objects(row))
    if guarded & sources:
        raise generic.RecommendationError(
            "an Article being attached cannot be a PDF source"
        )
    watched = guarded | sources
    for row in rows:
        if row.action in {generic.ATTACH_ARTICLE_PDF_BACKING, generic.MANUAL_REVIEW}:
            continue
        if (
            row.action == generic.SET_FIELD
            and row.field == "pages"
            and (row.object.model, row.object.object_id) in guarded
        ):
            # A printed locator correction does not change the underlying PDF.
            continue
        for spec in (row.object, row.target):
            if spec is not None and (spec.model, spec.object_id) in watched:
                raise generic.RecommendationError(
                    "mutation overlaps an Article PDF backing attachment or its source"
                )


@cache
def _source_facts(file: FileRef) -> PDFFacts:
    if (facts := PDFFacts.load(file.sha256)) is not None:
        return facts
    with configured_library() as library:
        try:
            with library.cache.review(file) as path:
                return inspect_pdf(path)
        except NotAvailableOffline:
            if config.is_network_available() and file.version_id is not None:
                # Planning can verify a remote scan without touching the user's cache.
                with tempfile.TemporaryDirectory() as directory:
                    path = Path(directory) / "source.pdf"
                    library.reader().download(file, path)
                    return inspect_pdf(path)
            raise


def selection(
    row: generic.Recommendation, article: Article, *, check_pages: bool
) -> MultiPDFReference:
    assert row.values is not None
    article.load()
    if (
        article.name != row.object.label
        or article.kind is not ArticleKind.reference
        or integration.primary(article) is not None
        or article.has_tag(ArticleTag.ItemFile)
    ):
        raise generic.RecommendationError(
            "expected an existing reference Article without its own PDF"
        )
    return resolve_segments(row, article.id, check_pages=check_pages)


def resolve_segments(
    row: generic.Recommendation,
    article_id: int | None,
    *,
    check_pages: bool,
    retained: frozenset[int] = frozenset(),
) -> MultiPDFReference:
    assert row.values is not None
    files: dict[str, FileRef] = {}
    page_counts: dict[str, int] = {}
    for key, source in row.values["sources"].items():
        model = Article if source["model"] == "Article" else ItemFile
        try:
            obj = model.get(model.id == source["id"])
        except model.DoesNotExist as exc:
            raise generic.RecommendationError(f"missing PDF source {key!r}") from exc
        if isinstance(obj, Article) and obj.id == article_id:
            raise generic.RecommendationError("an Article cannot be its own PDF source")
        # A retried assembly can read the retained primary of its own component.
        own_redirect = (
            isinstance(obj, Article)
            and obj.id in retained
            and obj.kind is ArticleKind.redirect
            and obj.parent is not None
            and obj.parent.id == article_id
        )
        if (obj.is_invalid() and not own_redirect) or getattr(
            obj, obj.label_field
        ) != source["label"]:
            raise generic.RecommendationError(f"PDF source {key!r} changed")
        file = integration.primary(obj)
        if (
            file is None
            or file.sha256 != source["sha256"]
            or file.media_type != "application/pdf"
        ):
            raise generic.RecommendationError(f"PDF source {key!r} file changed")
        files[key] = file
        if check_pages:
            try:
                facts = _source_facts(file)
            except NotAvailableOffline as exc:
                raise generic.RecommendationError(
                    f"PDF source {key!r} must be accessible to verify the page count"
                ) from exc
            if not facts.readable:
                raise generic.RecommendationError(f"PDF source {key!r} is unreadable")
            page_counts[key] = facts.page_count
    segments = []
    for segment in row.values["segments"]:
        key = segment["source"]
        if check_pages and segment["end_page"] > page_counts[key]:
            raise generic.RecommendationError(f"page range exceeds PDF source {key!r}")
        segments.append(
            PDFSegment(
                PDFReference(files[key], segment["start_page"], segment["end_page"]),
                segment["locator"],
            )
        )
    try:
        return MultiPDFReference(tuple(segments))
    except ValueError as exc:
        raise generic.RecommendationError(str(exc)) from exc


def plan(row: generic.Recommendation, article: Article) -> generic.PlannedAction:
    proposed = selection(row, article, check_pages=True)
    current = integration.backing(article)
    if current is not None and current.cache_key() != proposed.cache_key():
        raise generic.RecommendationError("Article already has a different PDF backing")
    return generic.PlannedAction(
        row, article, current, proposed, already_applied=current is not None
    )


def add_virtual(action: generic.PlannedAction, builder: ProposalBuilder) -> None:
    if not action.already_applied:
        article = builder.copy(
            action.object,
            context=f"manifest line {action.recommendation.line_number} PDF backing",
        )
        assert isinstance(article, Article)
        article._virtual_pdf_backing = action.new_value


def execute(action: generic.PlannedAction, *, apply: bool) -> None:
    row = action.recommendation
    article = action.object
    assert isinstance(article, Article)
    verb = "ATTACH_ARTICLE_PDF_BACKING" if apply else "WOULD_ATTACH_ARTICLE_PDF_BACKING"
    if action.already_applied:
        verb = "PDF_BACKING_ALREADY_ATTACHED"
    print(
        f"{verb} object=Article:{article.id} segments={len(action.new_value.segments)}"
    )
    if not apply:
        return
    proposed = selection(row, article, check_pages=False)
    if proposed.cache_key() != action.new_value.cache_key():
        raise generic.RecommendationError("PDF backing changed after planning")
    current = integration.backing(article)
    if current is None:
        integration.rebind(article, proposed, expected=None, reason=row.reason)
    elif current.cache_key() != proposed.cache_key():
        raise generic.RecommendationError("Article backing changed after planning")
    # Complete these steps on retries too, including after a partial application.
    article.write_launcher()
    token = document_download_policy.set(DownloadPolicy.ALLOW)
    try:
        article.index_pdf_for_search()
    finally:
        document_download_policy.reset(token)
