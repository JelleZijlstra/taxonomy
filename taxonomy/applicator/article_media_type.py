"""Guarded repair of an unarchived PDF registered as generic binary data."""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping
from dataclasses import replace
from typing import Any

import pymupdf

from taxonomy.applicator import generic
from taxonomy.applicator.proposals import ProposalBuilder
from taxonomy.db.constants import ArticleKind
from taxonomy.db.models import Article
from taxonomy.library.operations import Operations
from taxonomy.library.references import FileRef, LibraryError, PDFReference
from taxonomy.library.service import Library, configured_library

ACTION = "correct_article_pdf_media_type"


def parse(data: Mapping[str, Any]) -> tuple[dict[str, Any], dict[str, Any]]:
    match, values = data.get("match"), data.get("values")
    if not isinstance(match, dict) or set(match) != {
        "file_id",
        "sha256",
        "size_bytes",
        "media_type",
    }:
        raise generic.RecommendationError(
            "PDF media-type repair requires file ID, SHA-256, byte size and old media type"
        )
    if values != {"media_type": "application/pdf"}:
        raise generic.RecommendationError(
            "PDF media-type repair target must be application/pdf"
        )
    if (
        type(match["file_id"]) is not int
        or match["file_id"] < 1
        or match["media_type"] != "application/octet-stream"
    ):
        raise generic.RecommendationError(
            "PDF media-type repair requires a generic binary registration"
        )
    try:
        FileRef(**match)
    except (TypeError, ValueError) as exc:
        raise generic.RecommendationError(str(exc)) from exc
    return match, values


def validate_rows(rows: Iterable[generic.Recommendation]) -> None:
    rows = list(rows)
    repairs = [row for row in rows if row.action == ACTION]
    if len({row.object.object_id for row in repairs}) != len(repairs) or len(
        {row.match["file_id"] for row in repairs if row.match}
    ) != len(repairs):
        raise generic.RecommendationError("duplicate PDF media-type repair")
    for repair in repairs:
        if any(
            other is not repair
            and other.action != generic.MANUAL_REVIEW
            and (other.object.model, other.object.object_id)
            == ("Article", repair.object.object_id)
            for other in rows
        ):
            raise generic.RecommendationError(
                "PDF media-type repair conflicts with another Article mutation"
            )


def _check(row: generic.Recommendation, library: Library) -> FileRef:
    assert row.match is not None and row.object.object_id is not None
    state = library.catalog.owner_state("article", row.object.object_id)
    if (
        state["name"] != row.object.label
        or state["kind"] != ArticleKind.electronic
        or not row.object.label.endswith(".pdf")
    ):
        raise generic.RecommendationError(
            "PDF media-type repair requires the guarded electronic .pdf Article"
        )
    current = library.catalog.check_pdf_media_type_repair(
        row.object.object_id, FileRef(**row.match)
    )
    if any(
        current.sha256 in json.dumps(data)
        for _, data in Operations(library.cache).records()
    ):
        raise generic.RecommendationError(
            "PDF media-type repair conflicts with a pending library operation"
        )
    return current


def plan(row: generic.Recommendation, article: Article) -> generic.PlannedAction:
    try:
        with configured_library() as library:
            current = _check(row, library)
            with library.cache.review(current) as path, pymupdf.open(path) as pdf:
                if not pdf.is_pdf or pdf.needs_pass or not pdf.page_count:
                    raise ValueError("not a readable, nonempty PDF")
                for page in pdf:
                    page.get_text()
    except (LibraryError, OSError, RuntimeError, ValueError) as exc:
        raise generic.RecommendationError(
            f"Cannot repair PDF media type: {exc}"
        ) from exc
    return generic.PlannedAction(
        row,
        article,
        current,
        replace(current, media_type="application/pdf"),
        already_applied=current.media_type == "application/pdf",
    )


def add_virtual(action: generic.PlannedAction, builder: ProposalBuilder) -> None:
    article = builder.copy(action.object, context="PDF media-type correction")
    assert isinstance(article, Article)
    article._virtual_pdf_backing = PDFReference(action.new_value)


def execute(action: generic.PlannedAction, *, apply: bool) -> None:
    row = action.recommendation
    print(
        f"{'CORRECT' if apply else 'WOULD_CORRECT'}_ARTICLE_PDF_MEDIA_TYPE Article:{action.object.id} LibraryFile:{action.old_value.file_id} application/octet-stream -> application/pdf"
    )
    if not apply:
        return
    assert row.match is not None and row.object.object_id is not None
    with (
        configured_library(writable=True) as library,
        library.cache.locked(),
        library.catalog.transaction(),
    ):
        current = _check(row, library)
        with library.cache.review(current) as path:
            # Use the existing source registry; no special cache lookup rules.
            library.cache.register_source(current, path)
            library.catalog.correct_pdf_media_type(
                row.object.object_id, FileRef(**row.match), path, reason=row.reason
            )
