"""File an existing chapter or part against a verified range in its parent's PDF."""

from __future__ import annotations

import json
import re
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import TYPE_CHECKING, Any

from taxonomy import config
from taxonomy.applicator import article_placement, generic
from taxonomy.applicator.article_pdf_backing import _source_facts
from taxonomy.applicator.proposals import ProposalBuilder
from taxonomy.db.constants import ArticleKind, ArticleType
from taxonomy.db.models import Article
from taxonomy.db.models.article import ArticleTag
from taxonomy.library.launchers import Launcher, safe_path, write
from taxonomy.library.references import (
    DownloadPolicy,
    LibraryError,
    PDFReference,
    document_download_policy,
)
from taxonomy.library.service import configured_library

if TYPE_CHECKING:
    from taxonomy.library.catalog import Catalog


def parse(data: Mapping[str, Any]) -> tuple[dict[str, Any], dict[str, Any]]:
    match, values = data.get("match"), data.get("values")
    base_guards = {"kind", "parent_id", "parent_name", "parent_sha256"}
    if not isinstance(match, dict) or not base_guards <= match.keys():
        raise generic.RecommendationError(
            "match requires kind, parent_id, parent_name and parent_sha256"
        )
    if (
        match["kind"] not in ("physical", "reference", "part")
        or type(match["parent_id"]) is not int
        or match["parent_id"] < 1
        or not isinstance(match["parent_name"], str)
        or not match["parent_name"]
        or not isinstance(match["parent_sha256"], str)
        or not re.fullmatch(r"[0-9a-f]{64}", match["parent_sha256"])
    ):
        raise generic.RecommendationError("invalid legacy chapter or parent PDF guard")
    if not isinstance(values, dict) or set(values) != {
        "path",
        "start_page",
        "end_page",
    }:
        raise generic.RecommendationError(
            "values requires path, start_page and end_page"
        )
    article_placement._path(values["path"])
    if (
        values["path"] is None
        or values["path"].split("/")[0] == "NOFILE"
        or type(values["start_page"]) is not int
        or type(values["end_page"]) is not int
        or not 1 <= values["start_page"] <= values["end_page"]
    ):
        raise generic.RecommendationError(
            "filing a part requires a folder and an ordered PDF range"
        )
    if match["kind"] == "part":
        if (
            set(match) != base_guards | {"type", "path"}
            or match["type"] not in ("CHAPTER", "PART")
            or match["path"] != values["path"]
        ):
            raise generic.RecommendationError(
                "an existing part requires its current publication type and folder"
            )
    elif set(match) != base_guards:
        raise generic.RecommendationError("unexpected guards for an unfiled chapter")
    return match, values


def validate_rows(rows: Iterable[generic.Recommendation]) -> None:
    rows = list(rows)
    chapters: set[int | None] = set()
    parents: set[int | None] = set()
    for row in rows:
        if row.action == generic.FILE_ARTICLE_PART:
            assert row.match is not None
            if row.object.object_id in chapters:
                raise generic.RecommendationError("duplicate chapter filing")
            chapters.add(row.object.object_id)
            parents.add(row.match["parent_id"])
    if chapters & parents:
        raise generic.RecommendationError(
            "a chapter cannot also be a PDF source in this manifest"
        )
    watched = chapters | parents
    for row in rows:
        if row.action in {generic.FILE_ARTICLE_PART, generic.MANUAL_REVIEW}:
            continue
        if (
            row.action == generic.SET_FIELD
            and row.object.model == "Article"
            and row.object.object_id in chapters
            and row.field in {"start_page", "end_page"}
        ):
            # Printed pagination is independent of the verified PDF positions.
            continue
        for spec in (row.object, row.target):
            if (
                spec is not None
                and spec.model == "Article"
                and spec.object_id in watched
            ):
                raise generic.RecommendationError(
                    "mutation overlaps a chapter filing or its parent PDF"
                )


def _inspect(
    catalog: Catalog, row: generic.Recommendation, identity: int
) -> tuple[PDFReference, bool]:
    assert row.match is not None and row.values is not None
    parent_id = row.match["parent_id"]
    record = catalog.connection.execute(
        "SELECT name,kind,type,parent_id,path,tags,primary_file_id FROM article WHERE id=?",
        (identity,),
    ).fetchone()
    if record is None:
        raise generic.RecommendationError("chapter no longer exists")
    name, kind, typ, parent, path, tags, primary = record
    if (name, typ, parent, primary) != (
        row.object.label,
        ArticleType[row.match.get("type", "CHAPTER")],
        parent_id,
        None,
    ):
        raise generic.RecommendationError(
            "chapter identity, parent, type or own file changed"
        )
    parent_row = catalog.connection.execute(
        "SELECT name,kind FROM article WHERE id=?", (parent_id,)
    ).fetchone()
    parent_file = catalog.primary("article", parent_id)
    if (
        parent_row is None
        or parent_row[0] != row.match["parent_name"]
        or parent_row[1] in (ArticleKind.redirect, ArticleKind.removed)
        or parent_file is None
        or parent_file.sha256 != row.match["parent_sha256"]
        or parent_file.media_type != "application/pdf"
    ):
        raise generic.RecommendationError("parent or its preferred PDF changed")
    reference = PDFReference(
        parent_file, row.values["start_page"], row.values["end_page"]
    )
    range_tags = {ArticleTag.PartLocation._tag, ArticleTag.ItemFile._tag}
    if any(tag[0] in range_tags for tag in json.loads(tags or "[]")):
        raise generic.RecommendationError(
            "chapter already has a PartLocation or ItemFile range"
        )
    current = catalog.backing(identity)
    if (kind, path) == (
        ArticleKind[row.match["kind"]],
        row.match.get("path"),
    ) and current is None:
        return reference, False
    if (
        (kind, path) == (ArticleKind.part, row.values["path"])
        and current is not None
        and current.cache_key() == reference.cache_key()
    ):
        return reference, True
    raise generic.RecommendationError(
        "chapter kind, filing, page range or backing changed"
    )


def _launcher(
    row: generic.Recommendation, catalog: Catalog, identity: int
) -> tuple[Path, Path, Launcher]:
    assert row.values is not None
    name = row.object.label
    if name in {"", ".", ".."} or any(c in name for c in "/\\\x00"):
        raise generic.RecommendationError("invalid Article filename")
    root = config.get_options().launcher_path
    if root == Path():
        raise generic.RecommendationError(
            "configure launcher_path before filing Articles"
        )
    relative = Path(row.values["path"]) / (name + ".taxonomy")
    launcher = Launcher(catalog.settings["catalog_uuid"], identity)
    target = safe_path(root, relative)
    if target.exists() and (
        not target.is_file() or Launcher.read(target, launcher.catalog_uuid) != launcher
    ):
        raise generic.RecommendationError(
            f"destination launcher belongs to another Article: {relative}"
        )
    return root, relative, launcher


def plan(row: generic.Recommendation, article: Article) -> generic.PlannedAction:
    try:
        with configured_library() as library:
            reference, bound = _inspect(library.catalog, row, article.id)
            root, relative, _ = _launcher(row, library.catalog, article.id)
        facts = _source_facts(reference.file)
        assert reference.end_page is not None
        if not facts.readable or reference.end_page > facts.page_count:
            raise generic.RecommendationError(
                "chapter page range exceeds the verified parent PDF"
            )
    except (LibraryError, OSError, ValueError) as exc:
        raise generic.RecommendationError(str(exc)) from exc
    return generic.PlannedAction(
        row,
        article,
        None,
        reference,
        already_applied=bound and (root / relative).is_file(),
    )


def add_virtual(action: generic.PlannedAction, builder: ProposalBuilder) -> None:
    row = action.recommendation
    assert row.values is not None
    article = builder.copy(
        action.object, context=f"Chapter filing line {row.line_number}"
    )
    assert isinstance(article, Article)
    article.kind = ArticleKind.part
    article.path = row.values["path"]
    article._virtual_pdf_backing = action.new_value


def execute(action: generic.PlannedAction, *, apply: bool) -> None:
    row = action.recommendation
    article = action.object
    assert (
        isinstance(article, Article)
        and row.values is not None
        and row.match is not None
    )
    print(
        f"{'FILE_ARTICLE_PART' if apply else 'WOULD_FILE_ARTICLE_PART'} Article:{article.id} -> {row.values['path']!r}"
    )
    if not apply:
        return
    with configured_library(writable=True) as library, library.catalog.transaction():
        catalog = library.catalog
        reference, bound = _inspect(catalog, row, article.id)
        if reference.cache_key() != action.new_value.cache_key():
            raise generic.RecommendationError("chapter backing changed after review")
        root, relative, launcher = _launcher(row, catalog, article.id)
        if not bound:
            catalog.connection.execute(
                "UPDATE article SET kind=?,path=? WHERE id=?",
                (ArticleKind.part, row.values["path"], article.id),
            )
            catalog.bind(article.id, reference, row.reason)
        # A launcher collision rolls back the metadata. A verified same-ID stub
        # left by an interruption can be reused on retry.
        write(root, relative, launcher)
    article.load()
    if row.match["kind"] == "part":
        # An existing part may have indexed the entire parent under its own ID.
        token = document_download_policy.set(DownloadPolicy.ALLOW)
        try:
            article.index_pdf_for_search()
        finally:
            document_download_policy.reset(token)
