"""Guarded merges of separately cataloged works with identical primary files."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from taxonomy.applicator import generic
from taxonomy.applicator.proposals import ProposalBuilder
from taxonomy.db.constants import ArticleKind
from taxonomy.db.models import Article, ItemFile
from taxonomy.library import integration

ACTIONS = {"merge_article", "merge_item_file"}
type LibraryObject = Article | ItemFile


def _fields(obj: LibraryObject) -> dict[str, Any]:
    return {
        name: field.serialize(getattr(obj, name))
        for name, field in obj.clirm_fields.items()
    }


def _state(obj: LibraryObject) -> dict[str, Any]:
    file = integration.primary(obj)
    return {"fields": _fields(obj), "file": file.identity() if file else None}


def snapshot(source: LibraryObject, target: LibraryObject) -> dict[str, Any]:
    """Capture all modeled metadata and each current primary file identity.

    References stay on the source redirect until ordinary reference lint moves them;
    no reference is deleted or rewritten by these actions themselves.
    """
    return {"source": _state(source), "target": _state(target), "references": {}}


def _preview(
    source: LibraryObject, target: LibraryObject, guard: dict[str, Any]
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
        isinstance(source, Article)
        and isinstance(target, Article)
        and (
            source.kind is ArticleKind.alternative_version
            or target.kind is ArticleKind.alternative_version
        )
    ):
        raise generic.RecommendationError("merge does not accept alternative versions")
    for role in ("source", "target"):
        if set(guard[role]) != {"fields", "file"} or not isinstance(
            guard[role]["fields"], dict
        ):
            raise generic.RecommendationError("merge requires metadata and file guards")
    if (
        not guard["source"]["file"]
        or guard["source"]["file"] != guard["target"]["file"]
    ):
        raise generic.RecommendationError("merge requires identical primary files")
    for obj, role in ((source, "source"), (target, "target")):
        if _state(obj)["file"] != guard[role]["file"]:
            raise generic.RecommendationError(f"merge {role} primary file changed")
    proposed_source, proposed_target = _preview(source, target, guard)
    already_applied = source.get_redirect_target() == target
    expected = (
        (_fields(proposed_source), _fields(proposed_target))
        if already_applied
        else (guard["source"]["fields"], guard["target"]["fields"])
    )
    if source.is_invalid() and not already_applied:
        raise generic.RecommendationError(
            "merge source is already invalid or redirected elsewhere"
        )
    if (_fields(source), _fields(target)) != expected:
        raise generic.RecommendationError("merge source or target metadata changed")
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
