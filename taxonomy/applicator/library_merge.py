"""Guarded merges and copy consolidation for managed library records."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from taxonomy.applicator import generic
from taxonomy.applicator.proposals import ProposalBuilder
from taxonomy.db.constants import ArticleKind
from taxonomy.db.models import Article, ItemFile
from taxonomy.library import integration
from taxonomy.library.catalog import Catalog
from taxonomy.library.service import configured_catalog

ACTIONS = {"merge_article", "merge_item_file", "consolidate_article_copy"}
type LibraryObject = Article | ItemFile


def _fields(obj: LibraryObject) -> dict[str, Any]:
    return {
        name: field.serialize(getattr(obj, name))
        for name, field in obj.clirm_fields.items()
    }


def _state(obj: LibraryObject, *, include_backing: bool = False) -> dict[str, Any]:
    file = integration.primary(obj)
    state: dict[str, Any] = {
        "fields": _fields(obj),
        "file": file.identity() if file else None,
    }
    if (
        file is None
        and include_backing
        and isinstance(obj, Article)
        and obj.kind in (ArticleKind.reference, ArticleKind.part)
        and (backing := obj.get_pdf_reference()) is not None
        and all(ref.file_id is not None for ref in backing.files())
    ):
        state["backing"] = backing.cache_key()
    return state


def snapshot(source: LibraryObject, target: LibraryObject) -> dict[str, Any]:
    """Capture modeled metadata, primary files, and any preferred PDF selection.

    References stay on the source redirect until ordinary reference lint moves them;
    no reference is deleted or rewritten by these actions themselves.
    """
    return {
        "source": _state(source),
        "target": _state(target, include_backing=True),
        "references": {},
    }


def _preview(
    source: LibraryObject,
    target: LibraryObject,
    guard: dict[str, Any],
    *,
    consolidate: bool,
) -> tuple[LibraryObject, LibraryObject]:
    copies = []
    for obj, role in ((source, "source"), (target, "target")):
        fields = guard[role]["fields"]
        if set(fields) != set(obj.clirm_fields):
            raise generic.RecommendationError(
                "merge metadata guard has unexpected fields"
            )
        copy = type(obj).virtual(
            **{
                name: field.deserialize(fields[name])
                for name, field in obj.clirm_fields.items()
            }
        )
        copy._clirm_virtual_values["id"] = obj.id
        copies.append(copy)
    left, right = copies
    if isinstance(left, Article) and isinstance(right, Article):
        if consolidate:
            if left.kind is ArticleKind.alternative_version and (
                left.parent is None or left.parent.id != target.id
            ):
                raise generic.RecommendationError(
                    "copy must already be linked to its preferred Article"
                )
            if not left.kind.is_electronic():
                raise generic.RecommendationError(
                    "copy consolidation requires a standalone source Article"
                )
            left.kind = ArticleKind.redirect
            left.path = None
            left.parent = right
        else:
            left.merge(right)
    elif isinstance(left, ItemFile) and isinstance(right, ItemFile):
        left._merge_metadata(right)
    else:
        raise generic.RecommendationError("merge source and target models differ")
    return left, right


def plan(
    row: generic.Recommendation, source: LibraryObject, target: LibraryObject
) -> generic.PlannedAction:
    assert row.match is not None and row.target is not None
    guard = dict(row.match)
    consolidate = row.action == generic.CONSOLIDATE_ARTICLE_COPY
    for obj in (source, target):
        if not obj.is_virtual:
            obj.load()
    if guard.get("references") != {}:
        raise generic.RecommendationError(
            "library merges leave references for redirect lint"
        )
    if type(source) is not type(target) or source == target or target.is_invalid():
        raise generic.RecommendationError(
            "merge requires distinct records and a valid target"
        )
    if getattr(target, target.label_field) != row.target.label:
        raise generic.RecommendationError("merge target label changed")
    if (
        not consolidate
        and isinstance(source, Article)
        and isinstance(target, Article)
        and (
            source.kind is ArticleKind.alternative_version
            or target.kind is ArticleKind.alternative_version
        )
    ):
        raise generic.RecommendationError("merge does not accept alternative versions")
    for role in ("source", "target"):
        required_keys = {"fields", "file"}
        if consolidate and role == "target" and "backing" in guard[role]:
            required_keys.add("backing")
        if set(guard[role]) != required_keys or not isinstance(
            guard[role]["fields"], dict
        ):
            raise generic.RecommendationError("merge requires metadata and file guards")
    if consolidate:
        target_guard = guard["target"]
        if (
            not isinstance(source, Article)
            or not isinstance(target, Article)
            or not guard["source"]["file"]
            or not (
                (
                    target.kind is ArticleKind.electronic
                    and target_guard["file"]
                    and "backing" not in target_guard
                )
                or (
                    target.kind in (ArticleKind.reference, ArticleKind.part)
                    and target_guard["file"] is None
                    and isinstance(target_guard.get("backing"), str)
                )
            )
        ):
            raise generic.RecommendationError(
                "copy consolidation requires a managed source file and a managed survivor document"
            )
    elif (
        not guard["source"]["file"]
        or guard["source"]["file"] != guard["target"]["file"]
    ):
        raise generic.RecommendationError("merge requires identical primary files")
    for obj, role in ((source, "source"), (target, "target")):
        current = _state(obj, include_backing=consolidate and role == "target")
        if current["file"] != guard[role]["file"]:
            raise generic.RecommendationError(f"merge {role} primary file changed")
        if current.get("backing") != guard[role].get("backing"):
            raise generic.RecommendationError(f"merge {role} PDF selection changed")
    proposed_source, proposed_target = _preview(
        source, target, guard, consolidate=consolidate
    )
    already_applied = source.is_invalid() and source.get_redirect_target() == target
    expected = (
        (_fields(proposed_source), _fields(proposed_target))
        if already_applied
        else (guard["source"]["fields"], guard["target"]["fields"])
    )
    if source.is_invalid() and not already_applied:
        raise generic.RecommendationError(
            "merge source is already invalid or redirected elsewhere"
        )
    if _fields(source) != expected[0] or (
        not (consolidate and already_applied) and _fields(target) != expected[1]
    ):
        raise generic.RecommendationError("merge source or target metadata changed")
    if consolidate and already_applied:
        with configured_catalog() as catalog:
            # A retry must still be able to reach every retained copy.
            if catalog.connection.execute(
                "SELECT file_id FROM library_association WHERE owner_type='article' AND owner_id=? "
                "UNION SELECT primary_file_id FROM article WHERE id=? "
                "EXCEPT SELECT file_id FROM library_association WHERE owner_type='article' AND owner_id=? "
                "EXCEPT SELECT primary_file_id FROM article WHERE id=?",
                (source.id, source.id, target.id, target.id),
            ).fetchone():
                raise generic.RecommendationError(
                    "redirect is missing retained file associations"
                )
    return generic.PlannedAction(
        row,
        source,
        guard,
        {
            "target": target,
            "proposed_source": proposed_source,
            "proposed_target": proposed_target,
        },
        already_applied,
    )


def consolidate_copy(
    row: generic.Recommendation, source: LibraryObject, target: LibraryObject
) -> None:
    assert isinstance(source, Article) and isinstance(target, Article)
    source.clirm.check_writable()
    with configured_catalog(writable=True) as catalog, catalog.transaction():
        if plan(row, source, target).already_applied:
            return
        retain_copy(catalog, source, target, reason=row.reason)
    source.load()


def retain_copy(
    catalog: Catalog, source: Article, target: Article, *, reason: str
) -> None:
    """Retain the files and redirect a reviewed copy within the caller's transaction."""
    db = catalog.connection
    if db.execute(
        "SELECT 1 FROM article WHERE parent_id=? AND kind NOT IN (?,?) LIMIT 1",
        (source.id, ArticleKind.redirect, ArticleKind.removed),
    ).fetchone():
        raise generic.RecommendationError("source has active child Articles")
    preferred = catalog.primary("article", source.id)
    if preferred is None or preferred.file_id is None:
        raise generic.RecommendationError("source has no managed file to retain")
    db.execute(
        "INSERT OR IGNORE INTO library_association VALUES ('article',?,?,'secondary',?)",
        (
            target.id,
            preferred.file_id,
            f"Copy catalogued as {{{source.name}}} (Article {source.id})",
        ),
    )
    db.execute(
        """INSERT OR IGNORE INTO library_association
               SELECT owner_type,?,file_id,'secondary',provenance FROM library_association
               WHERE owner_type='article' AND owner_id=?""",
        (target.id, source.id),
    )
    db.execute(
        "UPDATE article SET kind=?,path=NULL,parent_id=? WHERE id=?",
        (ArticleKind.redirect, target.id, source.id),
    )
    db.execute(
        "INSERT INTO library_history(owner_type,owner_id,old_file,new_file,reason,created_at) "
        "VALUES ('article',?,NULL,?,?,datetime('now'))",
        (target.id, preferred.file_id, f"Consolidated Article {source.id}. {reason}"),
    )


def validate_interactions(actions: Sequence[generic.PlannedAction]) -> None:
    for action in actions:
        if action.recommendation.action not in ACTIONS:
            continue
        protected = {
            (type(obj), obj.id) for obj in (action.object, action.new_value["target"])
        }
        for other in actions:
            if other is action or other.recommendation.action == generic.MANUAL_REVIEW:
                continue
            if (
                action.recommendation.action
                == other.recommendation.action
                == generic.CONSOLIDATE_ARTICLE_COPY
                and action.object != other.object
                and action.new_value["target"] == other.new_value["target"]
            ):
                # Each copy adds an association and redirects its own Article.
                continue
            if (
                action.recommendation.action == generic.CONSOLIDATE_ARTICLE_COPY
                and other.recommendation.action == generic.SET_FIELD
                and other.object == action.new_value["target"]
                and other.recommendation.line_number > action.recommendation.line_number
                and other.recommendation.field in {
                    "doi",
                    "volume",
                    "issue",
                    "start_page",
                    "end_page",
                    "article_number",
                }
            ):
                # The copy guard is verified before a guarded citation correction.
                continue
            objects = [other.object]
            if other.recommendation.action in ACTIONS:
                objects.append(other.new_value["target"])
            if any((type(obj), obj.id) in protected for obj in objects):
                raise generic.RecommendationError(
                    "mutation overlaps a guarded library merge"
                )


def add_virtual_models(action: generic.PlannedAction, builder: ProposalBuilder) -> None:
    for obj, key in (
        (action.object, "proposed_source"),
        (action.new_value["target"], "proposed_target"),
    ):
        proposal = builder.copy(
            obj,
            context=f"manifest line {action.recommendation.line_number} library merge",
        )
        expected = action.new_value[key]
        for name in obj.clirm_fields:
            if name != "id":
                setattr(proposal, name, getattr(expected, name))
