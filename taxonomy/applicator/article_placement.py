"""Guarded Article renames and folder moves, including launchers and redirects."""

from __future__ import annotations

import datetime
from collections.abc import Callable, Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any
from uuid import UUID

import pymupdf

from taxonomy import config
from taxonomy.applicator import generic
from taxonomy.applicator.proposals import ProposalBuilder
from taxonomy.db.constants import ArticleKind, ArticleType
from taxonomy.db.models import Article, BaseModel
from taxonomy.db.models.article.name_parser import get_name_parser
from taxonomy.library.integration import review_local_path
from taxonomy.library.launchers import Launcher, safe_path, write_article
from taxonomy.library.references import LibraryError
from taxonomy.library.service import configured_library

ACTION = "relocate_article"


def _adds_pdf_extension(match: Mapping[str, Any], values: Mapping[str, Any]) -> bool:
    return (
        match["kind"] == "electronic"
        and not get_name_parser(match["name"]).extension
        and values["name"] == match["name"] + ".pdf"
    )


def _path(value: Any) -> None:
    if value is None:
        return
    if (
        not isinstance(value, str)
        or not value
        or "\\" in value
        or "\x00" in value
        or any(part in {"", ".", ".."} for part in value.split("/"))
    ):
        raise generic.RecommendationError(
            "Article path must be a safe relative folder or null"
        )


def parse(data: Mapping[str, Any], label: str) -> tuple[dict[str, Any], dict[str, Any]]:
    match, values = data.get("match"), data.get("values")
    required = {"name", "path", "kind"}
    if not isinstance(match, dict) or not required <= match.keys() <= (
        required | {"launcher"}
    ):
        raise generic.RecommendationError(
            "relocate_article match requires name, path, kind and optionally launcher"
        )
    if "launcher" in match:
        launcher = match["launcher"]
        if not isinstance(launcher, dict) or set(launcher) != {
            "folder",
            "catalog_uuid",
        }:
            raise generic.RecommendationError(
                "launcher guard requires folder and catalog_uuid"
            )
        _path(launcher["folder"])
        catalog_uuid = launcher["catalog_uuid"]
        try:
            if (
                not isinstance(catalog_uuid, str)
                or str(UUID(catalog_uuid)) != catalog_uuid
            ):
                raise ValueError
        except ValueError as exc:
            raise generic.RecommendationError("invalid launcher catalog UUID") from exc
    if not isinstance(values, dict) or set(values) != {"name", "path"}:
        raise generic.RecommendationError(
            "relocate_article values requires exactly name, path"
        )
    if match["name"] != label:
        raise generic.RecommendationError(
            "relocate_article object label must equal match.name"
        )
    if not isinstance(match["kind"], str) or match["kind"] not in {
        k.name for k in ArticleKind
    } - {"removed", "redirect"}:
        raise generic.RecommendationError(
            "relocate_article requires an active Article kind"
        )
    for state in (match, values):
        name = state["name"]
        if (
            not isinstance(name, str)
            or not name
            or any(c in name for c in "/\\\x00")
            or name in {".", ".."}
        ):
            raise generic.RecommendationError("Article name must be a filename")
        _path(state["path"])
    if not values["name"].isascii():
        raise generic.RecommendationError("Article name must be ASCII")
    if values["name"] != match["name"]:
        if errors := get_name_parser(values["name"]).get_errors():
            raise generic.RecommendationError(
                f"Invalid new Article name: {'; '.join(errors)}"
            )
        if (
            get_name_parser(values["name"]).extension
            != get_name_parser(match["name"]).extension
        ) and not _adds_pdf_extension(match, values):
            raise generic.RecommendationError(
                "relocate_article cannot change the file extension"
            )
    if all(values[key] == match[key] for key in values):
        raise generic.RecommendationError(
            "relocate_article must change the name or path"
        )
    return match, values


def validate_rows(rows: Iterable[generic.Recommendation]) -> None:
    rows = list(rows)
    ids: set[int] = set()
    reserved: dict[str, int] = {}
    for row in rows:
        if row.action != ACTION:
            continue
        assert row.object.object_id is not None and row.values is not None
        aid = row.object.object_id
        if aid in ids:
            raise generic.RecommendationError(
                "Duplicate Article relocation; combine name and path in one row"
            )
        ids.add(aid)
        for name in {row.object.label, row.values["name"]}:
            if name in reserved and reserved[name] != aid:
                raise generic.RecommendationError(
                    f"Conflicting Article relocation name {name!r}"
                )
            reserved[name] = aid
    for row in rows:
        if row.object.model != "Article" or row.action in {
            ACTION,
            generic.MANUAL_REVIEW,
        }:
            continue
        if row.object.object_id in ids:
            if row.action == generic.UPDATE_OBJECT and all(
                change["field"]
                in {
                    "title",
                    "year",
                    "volume",
                    "issue",
                    "series",
                    "start_page",
                    "end_page",
                    "author_tags",
                    "citation_group",
                    "tags",
                }
                for change in row.changes
            ):
                continue
            raise generic.RecommendationError(
                "Article relocation cannot be combined with another mutation of that Article"
            )
        names = {row.object.label}
        if row.values and isinstance(row.values.get("name"), str):
            names.add(row.values["name"])
        if row.field == "name" and isinstance(row.new_value, str):
            names.add(row.new_value)
        names.update(
            c["new_value"]
            for c in row.changes
            if c.get("field") == "name" and isinstance(c.get("new_value"), str)
        )
        if names & reserved.keys():
            raise generic.RecommendationError(
                "Another Article mutation uses a name reserved by a relocation"
            )


def _find(name: str) -> list[Article]:
    return list(Article.select().filter(Article.name == name))


def _launcher_paths(
    match: Mapping[str, Any], values: Mapping[str, Any]
) -> tuple[Path, Path]:
    source = match["launcher"]["folder"] if "launcher" in match else match["path"]
    return (
        Path(source or "") / (match["name"] + ".taxonomy"),
        Path(values["path"] or "") / (values["name"] + ".taxonomy"),
    )


def _inspect_launchers(
    match: Mapping[str, Any],
    values: Mapping[str, Any],
    article_id: int,
    root: Path,
    catalog_uuid: str,
) -> set[Path]:
    if match["launcher"]["catalog_uuid"] != catalog_uuid or root == Path():
        raise generic.RecommendationError(
            "launcher guard belongs to a different or unconfigured library"
        )
    launcher = Launcher(catalog_uuid, article_id)
    found = set()
    for relative in _launcher_paths(match, values):
        try:
            path = safe_path(root, relative)
            if path.exists():
                if not path.is_file() or Launcher.read(path, catalog_uuid) != launcher:
                    raise ValueError(
                        "launcher belongs to another Article or is not a file"
                    )
                found.add(relative)
        except (OSError, ValueError, LibraryError) as exc:
            raise generic.RecommendationError(f"{relative}: {exc}") from exc
    if not found:
        raise generic.RecommendationError(
            f"Article {article_id} has no launcher at its guarded source or destination"
        )
    return found


def stage_simulation_launchers(
    rows: Iterable[tuple[int, Mapping[str, Any], Mapping[str, Any]]],
    source_root: Path,
    sandbox_root: Path,
) -> None:
    """Reproduce guarded launcher locations inside the simulation tree."""
    with configured_library() as library:
        catalog_uuid = library.catalog.settings["catalog_uuid"]
    for article_id, match, values in rows:
        found = _inspect_launchers(match, values, article_id, source_root, catalog_uuid)
        for relative in found:
            target = sandbox_root / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(Launcher(catalog_uuid, article_id).encode())


def _check(
    row: generic.Recommendation,
    article: Article,
    find: Callable[[str], Sequence[BaseModel]],
) -> bool:
    assert row.match is not None and row.values is not None
    before = (row.match["name"], row.match["path"])
    after = (row.values["name"], row.values["path"])
    current = (article.name, article.path)
    if article.kind.name != row.match["kind"] or current not in {before, after}:
        raise generic.RecommendationError(
            f"Article {article.id} name, path or kind changed"
        )
    if _adds_pdf_extension(row.match, row.values):
        try:
            with review_local_path(article) as path, pymupdf.open(path) as pdf:
                if not pdf.is_pdf or not pdf.page_count:
                    raise ValueError("not a nonempty PDF")
        except (OSError, RuntimeError, ValueError, LibraryError) as exc:
            raise generic.RecommendationError(
                f"Cannot add .pdf without a verified readable PDF: {exc}"
            ) from exc
    if any(candidate != article for candidate in find(after[0])):
        raise generic.RecommendationError(
            f"Destination Article name already exists: {after[0]!r}"
        )
    if before[0] != after[0]:
        for candidate in find(before[0]):
            if candidate == article:
                continue
            if (
                not isinstance(candidate, Article)
                or candidate.kind is not ArticleKind.redirect
                or candidate.parent != article
            ):
                raise generic.RecommendationError(
                    f"Old Article name belongs to another object: {before[0]!r}"
                )
    if "launcher" in row.match:
        with configured_library() as library:
            catalog_uuid = library.catalog.settings["catalog_uuid"]
        found = _inspect_launchers(
            row.match,
            row.values,
            article.id,
            config.get_options().launcher_path,
            catalog_uuid,
        )
        _, target = _launcher_paths(row.match, row.values)
        if found != {target}:
            return False  # A retry still needs to reconcile the physical launcher.
    return current == after


def plan(
    row: generic.Recommendation,
    article: Article,
    find: Callable[[str], Sequence[BaseModel]],
) -> generic.PlannedAction:
    applied = _check(row, article, find)
    assert row.match is not None and row.values is not None
    if row.match["name"] != row.values["name"] and not find(row.match["name"]):
        applied = False  # Interrupted rename still needs its redirect.
    return generic.PlannedAction(
        row, article, row.match, row.values, already_applied=applied
    )


def add_virtual(planned: generic.PlannedAction, builder: ProposalBuilder) -> None:
    row = planned.recommendation
    assert row.match is not None and row.values is not None
    proposal = builder.copy(
        planned.object, context=f"Article relocation line {row.line_number}"
    )
    proposal.name = row.values["name"]
    proposal.path = row.values["path"]
    if not planned.already_applied and row.match["name"] != row.values["name"]:
        now = datetime.datetime.now(tz=datetime.UTC)
        builder.create(
            Article,
            context="Article old-name redirect",
            name=row.match["name"],
            kind=ArticleKind.redirect,
            type=ArticleType.REDIRECT,
            parent=proposal,
            addmonth=str(now.month),
            addday=str(now.day),
            addyear=str(now.year),
            _location="None",
            misc_data="None",
        )


def execute(
    planned: generic.PlannedAction,
    *,
    apply: bool,
    find: Callable[[str], Sequence[BaseModel]] = _find,
) -> None:
    row = planned.recommendation
    assert row.match is not None and row.values is not None
    print(
        f"{'RELOCATE_ARTICLE' if apply else 'WOULD_RELOCATE_ARTICLE'} Article:{planned.object.id} {row.match['name']!r} ({row.match['path']!r}) -> {row.values['name']!r} ({row.values['path']!r})"
    )
    if not apply:
        return
    article = planned.object
    if not article.is_virtual:
        article.load()
    _check(row, article, find)  # Recheck after review, immediately before any writes.
    previous, _ = _launcher_paths(row.match, row.values)
    original = article.name, article.path
    try:
        article.name = row.values["name"]
        article.path = row.values["path"]
        # This verifies launcher ownership and creates the destination folder.
        # Run on retries too: a crash can leave final metadata but an old launcher.
        if "launcher" in row.match:
            # An existing guarded launcher can be moved even when its backing
            # is currently unavailable.
            write_article(article, previous=previous)
        else:
            article.write_launcher(previous=previous)
    except Exception:
        article.name, article.path = original
        raise
    if row.match["name"] != row.values["name"] and not find(row.match["name"]):
        # A failure here leaves a resumable final state. Retrying adds only the
        # missing redirect and reconciles the launcher, without another rename.
        Article.create_redirect_static(row.match["name"], article)
