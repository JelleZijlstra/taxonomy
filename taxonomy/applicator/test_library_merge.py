from typing import Any
from unittest.mock import Mock

import pytest

from taxonomy.applicator import generic, library_merge
from taxonomy.applicator.proposals import ProposalBuilder
from taxonomy.db.constants import ArticleKind, ArticleType
from taxonomy.db.models import Article, CitationGroup, ItemFile
from taxonomy.library import integration
from taxonomy.library.references import FileRef


@pytest.fixture(params=[Article, ItemFile])
def pair(
    request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch
) -> tuple[Any, Any]:
    model = request.param
    objects = []
    for i in (1, 2):
        values: dict[str, Any] = {
            model.label_field: f"file{i}.pdf",
            "title": "Same work",
            "tags": (),
        }
        if model is Article:
            values.update(
                kind=ArticleKind.electronic,
                type=ArticleType.BOOK,
                path="Folder",
                addmonth="1",
                addday="1",
                addyear="2020",
                _location="",
                misc_data="",
            )
        else:
            cg = CitationGroup.virtual(name="Journal")
            cg._clirm_virtual_values["id"] = 100
            values["citation_group"] = cg
        obj = model.virtual(**values)
        obj._clirm_virtual_values["id"] = i
        objects.append(obj)
    monkeypatch.setattr(
        integration, "primary", lambda obj: FileRef("a" * 64, 42, "application/pdf")
    )
    monkeypatch.setattr(model, "reload", lambda self: self)
    return tuple(objects)


def row(source: Any, target: Any) -> dict[str, Any]:
    return {
        "schema_version": 2,
        "action": "merge_article" if isinstance(source, Article) else "merge_item_file",
        "confidence": "high",
        "reason": "Same citable work and identical scan.",
        "evidence": [{"kind": "file", "text": "Verified SHA-256 and bibliography."}],
        "object": {
            "model": type(source).__name__,
            "id": source.id,
            "label": getattr(source, source.label_field),
        },
        "target": {
            "model": type(target).__name__,
            "id": target.id,
            "label": getattr(target, target.label_field),
        },
        "guard": library_merge.snapshot(source, target),
    }


def plan(
    data: list[dict[str, Any]], source: Any, target: Any
) -> generic.RecommendationPlan:
    return generic.build_plan(
        [generic.parse_recommendation(value, i) for i, value in enumerate(data, 1)],
        get_object=lambda model, identity: {1: source, 2: target}[identity],
        get_unique_constraints=lambda model: (),
    )


def test_dry_run_apply_retry_and_virtual(
    pair: tuple[Any, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    source, target = pair
    source.url = "https://example.org/source"
    data = row(source, target)
    planned = plan([data], source, target)
    merge = type(source).merge
    spy = Mock(side_effect=merge)
    monkeypatch.setattr(type(source), "merge", lambda self, other: spy(self, other))
    generic.execute_plan(planned, apply=False)
    spy.assert_not_called()
    assert not source.is_invalid()
    builder = ProposalBuilder()
    library_merge.add_virtual_models(planned.actions[0], builder)
    assert not source.is_invalid()
    generic.execute_plan(planned, apply=True)
    assert source.get_redirect_target() == target
    assert source.url == "https://example.org/source"
    retry = plan([data], source, target)
    assert retry.actions[0].already_applied
    spy.reset_mock()
    generic.execute_plan(retry, apply=True)
    spy.assert_not_called()


@pytest.mark.parametrize("mutation", ["source", "target", "file", "invalid"])
def test_stale_guards(
    pair: tuple[Any, Any], mutation: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    source, target = pair
    data = row(source, target)
    if mutation in ("source", "target"):
        (source if mutation == "source" else target).title = "Changed"
    elif mutation == "file":
        monkeypatch.setattr(
            integration, "primary", lambda obj: FileRef("b" * 64, 42, "application/pdf")
        )
    elif isinstance(target, Article):
        target.kind = ArticleKind.redirect
    else:
        target.target = source
    with pytest.raises(generic.RecommendationError):
        plan([data], source, target)


def test_interacting_merges_rejected(pair: tuple[Any, Any]) -> None:
    source, target = pair
    with pytest.raises(generic.RecommendationError):
        plan([row(source, target), row(target, source)], source, target)


@pytest.mark.parametrize(
    "mutation", ["self", "model", "version", "missing_guard", "different_hash"]
)
def test_bad_manifest(pair: tuple[Any, Any], mutation: str) -> None:
    source, target = pair
    data = row(source, target)
    if mutation == "self":
        data["target"] = data["object"]
    elif mutation == "model":
        data["target"]["model"] = "Person"
    elif mutation == "version":
        data["schema_version"] = 1
    elif mutation == "missing_guard":
        del data["guard"]
    else:
        data["guard"]["target"]["file"]["sha256"] = "b" * 64
    with pytest.raises(generic.RecommendationError):
        plan([data], source, target)
