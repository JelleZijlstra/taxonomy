import copy
import json
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from scripts import apply_recommendations as cli
from taxonomy import config
from taxonomy.applicator import article_placement, generic
from taxonomy.applicator.proposals import ProposalBuilder
from taxonomy.db.constants import ArticleKind, ArticleType
from taxonomy.db.models import Article, BaseModel
from taxonomy.library.launchers import Launcher, write, write_article
from taxonomy.library.references import ConflictError


def row_data(a: Article) -> dict[str, Any]:
    return {
        "schema_version": 2,
        "action": "relocate_article",
        "object": {"model": "Article", "id": a.id, "label": a.name},
        "match": {"name": a.name, "path": a.path, "kind": a.kind.name},
        "values": {
            "name": "Mammalia France-review.pdf",
            "path": "Mammalia/Inter-group/Europe/France",
        },
        "confidence": "high",
        "reason": "Correct a reviewed geographic placement.",
        "evidence": [{"kind": "source", "text": "The paper concerns France."}],
    }


@pytest.fixture
def article() -> Article:
    return Article.virtual(
        name="Mammalia Europe-review.pdf",
        path="Mammalia/Inter-group/Europe",
        kind=ArticleKind.electronic,
        type=ArticleType.JOURNAL,
        parent=None,
    )


def build(
    data: dict[str, Any], article: Article, others: tuple[Article, ...] = ()
) -> generic.RecommendationPlan:
    row = generic.parse_recommendation(data, 1)
    return generic.build_plan(
        (row,),
        get_object=lambda _model, _id: article,
        find_objects_by_label=lambda _model, name: [
            a for a in (article, *others) if a.name == name
        ],
    )


@pytest.mark.parametrize(
    ("section", "field", "value"),
    [
        ("match", "kind", []),
        ("match", "kind", "redirect"),
        ("match", "path", "../outside"),
        ("values", "path", "/absolute"),
        ("values", "path", "a//b"),
        ("values", "path", "a/./b"),
        ("values", "name", "../escape.pdf"),
        ("values", "name", "Mammalia Fránce.pdf"),
        ("values", "name", "Mammalia France-review.txt"),
    ],
)
def test_reject_unsafe_or_invalid_fields(
    article: Article, section: str, field: str, value: Any
) -> None:
    data = row_data(article)
    data[section][field] = value
    with pytest.raises(generic.RecommendationError):
        generic.parse_recommendation(data, 1)


@pytest.mark.parametrize("field", ["name", "path", "kind"])
def test_stale_state_rejected(article: Article, field: str) -> None:
    data = row_data(article)
    setattr(article, field, ArticleKind.reference if field == "kind" else "changed")
    with pytest.raises(generic.RecommendationError, match="changed"):
        build(data, article)


def test_partial_metadata_state_is_not_assumed_safe(article: Article) -> None:
    data = row_data(article)
    article.name = data["values"]["name"]
    with pytest.raises(generic.RecommendationError, match="changed"):
        build(data, article)


def test_old_name_must_be_a_redirect_to_this_article(article: Article) -> None:
    data = row_data(article)
    article.name, article.path = data["values"]["name"], data["values"]["path"]
    other = Article.virtual(name="Other.pdf")
    wrong_redirect = Article.virtual(
        name=data["match"]["name"], kind=ArticleKind.redirect, parent=other
    )
    with pytest.raises(generic.RecommendationError, match="belongs to another"):
        build(data, article, (wrong_redirect,))


def test_name_collision_including_redirect(article: Article) -> None:
    data = row_data(article)
    collision = Article.virtual(
        name=data["values"]["name"], kind=ArticleKind.redirect, parent=article
    )
    with pytest.raises(generic.RecommendationError, match="already exists"):
        build(data, article, (collision,))


def test_reject_duplicate_and_interacting_rows(article: Article) -> None:
    data = row_data(article)
    row = generic.parse_recommendation(data, 1)
    with pytest.raises(generic.RecommendationError, match="Duplicate"):
        generic.build_plan((row, row))
    other = copy.deepcopy(data)
    other.update(
        action="set_field",
        schema_version=1,
        field="path",
        old_value=article.path,
        new_value="Other",
    )
    with pytest.raises(generic.RecommendationError, match="another mutation"):
        generic.build_plan((row, generic.parse_recommendation(other, 2)))
    other = copy.deepcopy(data)
    other["object"]["id"] -= 1
    with pytest.raises(generic.RecommendationError, match="Conflicting"):
        generic.build_plan((row, generic.parse_recommendation(other, 2)))


def test_cli_registration_review_and_virtual_preview(
    article: Article, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    data = row_data(article)
    manifest = tmp_path / "manifest.jsonl"
    manifest.write_text(json.dumps(data) + "\n")
    rows = cli.read_recommendations(manifest)
    assert rows.generic_rows[0].action == "relocate_article"
    cli.print_review(rows)
    assert data["values"]["path"] in capsys.readouterr().out
    plan = build(data, article)
    generic.execute_plan(plan, apply=False)
    assert "WOULD_RELOCATE_ARTICLE" in capsys.readouterr().out
    builder = ProposalBuilder()
    generic.add_virtual_models(plan, builder)
    proposed = [p.model for p in builder.build() if isinstance(p.model, Article)]
    renamed = next(a for a in proposed if a.name == data["values"]["name"])
    redirect = next(a for a in proposed if a.name == article.name)
    assert renamed.path == data["values"]["path"]
    assert redirect.kind is ArticleKind.redirect and redirect.parent == renamed
    assert not redirect.missing_virtual_fields
    assert (article.name, article.path) == (
        data["match"]["name"],
        data["match"]["path"],
    )


def test_cli_rejects_create_colliding_with_relocation(
    article: Article, tmp_path: Path
) -> None:
    data = row_data(article)
    # A reference Article has no extension and no intake file.
    article.name = "Mammalia Europe-review"
    data = row_data(article)
    data["values"]["name"] = "Mammalia France-review"
    create = {
        "schema_version": 1,
        "action": "create_article",
        "confidence": "high",
        "reason": "Fixture",
        "evidence": [{"kind": "source", "text": "Fixture"}],
        "article": {"name": data["values"]["name"], "type": "JOURNAL"},
    }
    manifest = tmp_path / "manifest.jsonl"
    manifest.write_text(json.dumps(data) + "\n" + json.dumps(create) + "\n")
    rows = cli.read_recommendations(manifest)
    with pytest.raises(cli.RecommendationError, match="conflicts"):
        cli.build_plans(rows)


@pytest.mark.parametrize("mode", ["rename", "folder", "both"])
@pytest.mark.parametrize("collision", [False, True])
def test_apply_launchers_redirects_and_retry(
    article: Article,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    mode: str,
    *,
    collision: bool,
) -> None:
    data = row_data(article)
    if mode == "rename":
        data["values"]["path"] = article.path
    elif mode == "folder":
        data["values"]["name"] = article.name
    objects = [article]

    def find(name: str) -> list[BaseModel]:
        return [a for a in objects if a.name == name]

    row = generic.parse_recommendation(data, 1)
    planned = article_placement.plan(row, article, find)
    uuid = "11111111-1111-1111-1111-111111111111"
    launcher = Launcher(uuid, 42)
    assert article.path is not None
    old = write(tmp_path, Path(article.path) / (article.name + ".taxonomy"), launcher)
    target = tmp_path / data["values"]["path"] / (data["values"]["name"] + ".taxonomy")
    if collision:
        write(tmp_path, target.relative_to(tmp_path), Launcher(uuid, 43))
    payload = tmp_path / "payload.pdf"
    payload.write_bytes(b"untouched immutable document")
    monkeypatch.setattr(
        config, "get_options", lambda: SimpleNamespace(launcher_path=tmp_path)
    )
    monkeypatch.setattr(
        "taxonomy.library.launchers.configured_library",
        lambda: nullcontext(
            SimpleNamespace(catalog=SimpleNamespace(settings={"catalog_uuid": uuid}))
        ),
    )

    def refresh(a: Article, *, previous: Path | None = None) -> None:
        adapter = SimpleNamespace(
            id=42,
            name=a.name,
            kind=a.kind,
            is_virtual=False,
            relative_path=a.relative_path,
        )
        write_article(adapter, previous=previous)

    def redirect(name: str, parent: Article) -> Article:
        result = Article.virtual(
            name=name,
            kind=ArticleKind.redirect,
            type=ArticleType.REDIRECT,
            parent=parent,
        )
        objects.append(result)
        return result

    monkeypatch.setattr(Article, "write_launcher", refresh)
    monkeypatch.setattr(Article, "create_redirect_static", redirect)
    article_placement.execute(planned, apply=False, find=find)
    assert old.exists() and article.name == data["match"]["name"]
    assert len(objects) == 1
    if collision:
        with pytest.raises(ConflictError):
            article_placement.execute(planned, apply=True, find=find)
        assert (article.name, article.path) == (
            data["match"]["name"],
            data["match"]["path"],
        )
        assert old.exists() and Launcher.read(target, uuid).article_id == 43
        assert len(objects) == 1
        return
    article_placement.execute(planned, apply=True, find=find)
    assert not old.exists() and Launcher.read(target, uuid) == launcher
    assert article.path == data["values"]["path"]
    assert len(objects) == (1 if mode == "folder" else 2)
    retry = article_placement.plan(row, article, find)
    assert retry.already_applied
    article_placement.execute(retry, apply=True, find=find)
    assert len(objects) == (1 if mode == "folder" else 2)
    assert payload.read_bytes() == b"untouched immutable document"


def test_retry_repairs_missing_redirect_and_rechecks_state(
    article: Article, monkeypatch: pytest.MonkeyPatch
) -> None:
    data = row_data(article)
    row = generic.parse_recommendation(data, 1)
    objects = [article]

    def find(name: str) -> list[BaseModel]:
        return [a for a in objects if a.name == name]

    planned = article_placement.plan(row, article, find)
    writes = []
    monkeypatch.setattr(Article, "write_launcher", lambda a, **kw: writes.append(kw))

    def fail(name: str, target: Article) -> Article:
        raise OSError("redirect interrupted")

    monkeypatch.setattr(Article, "create_redirect_static", fail)
    with pytest.raises(OSError, match="interrupted"):
        article_placement.execute(planned, apply=True, find=find)
    retry = build(data, article)
    assert not retry.actions[0].already_applied

    def redirect(name: str, target: Article) -> Article:
        result = Article.virtual(name=name, kind=ArticleKind.redirect, parent=target)
        objects.append(result)
        return result

    monkeypatch.setattr(Article, "create_redirect_static", redirect)
    article_placement.execute(retry.actions[0], apply=True, find=find)
    assert len(objects) == 2
    assert all(
        w["previous"]
        == Path(data["match"]["path"]) / (data["match"]["name"] + ".taxonomy")
        for w in writes
    )
    article.path = "Drift"
    with pytest.raises(generic.RecommendationError, match="changed"):
        article_placement.execute(retry.actions[0], apply=True, find=find)
    assert len(writes) == 2
