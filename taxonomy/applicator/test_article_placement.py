import copy
import json
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pymupdf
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
    assert data["values"]["path"] is not None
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


def test_guarded_move_uses_observed_launcher_and_creates_folder(
    article: Article, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    article._clirm_virtual_values["id"] = 42
    catalog_uuid = "11111111-1111-1111-1111-111111111111"
    launcher = Launcher(catalog_uuid, article.id)
    library = SimpleNamespace(
        catalog=SimpleNamespace(settings={"catalog_uuid": catalog_uuid})
    )
    monkeypatch.setattr(
        config, "get_options", lambda: SimpleNamespace(launcher_path=tmp_path)
    )
    monkeypatch.setattr(
        article_placement, "configured_library", lambda: nullcontext(library)
    )
    monkeypatch.setattr(
        "taxonomy.library.launchers.configured_library", lambda: nullcontext(library)
    )
    monkeypatch.setattr(
        article_placement,
        "write_article",
        lambda art, *, previous: write_article(
            SimpleNamespace(
                id=art.id,
                name=art.name,
                kind=art.kind,
                is_virtual=False,
                relative_path=art.relative_path,
            ),
            previous=previous,
        ),
    )
    data = row_data(article)
    data["values"]["name"] = article.name
    data["match"]["launcher"] = {"folder": "Observed", "catalog_uuid": catalog_uuid}
    source = write(tmp_path, Path("Observed") / f"{article.name}.taxonomy", launcher)
    assert data["values"]["path"] is not None
    target = tmp_path / data["values"]["path"] / source.name
    row = generic.parse_recommendation(data, 1)
    plan = build(data, article).actions[0]
    article_placement.stage_simulation_launchers(
        [(article.id, data["match"], data["values"])], tmp_path, tmp_path / "simulation"
    )
    assert (
        Launcher.read(
            tmp_path / "simulation" / source.relative_to(tmp_path), catalog_uuid
        )
        == launcher
    )
    assert not target.parent.exists()

    article_placement.execute(plan, apply=True, find=lambda _: [article])
    assert article.path == data["values"]["path"]
    assert not source.exists() and Launcher.read(target, catalog_uuid) == launcher
    assert article_placement.plan(row, article, lambda _: [article]).already_applied

    write(tmp_path, source.relative_to(tmp_path), Launcher(catalog_uuid, 43))
    with pytest.raises(generic.RecommendationError, match="another Article"):
        article_placement.plan(row, article, lambda _: [article])


def test_add_missing_pdf_extension_checks_content_and_rechecks_before_writes(
    article: Article, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    article.name = "Mammalia Europe-review"
    data = row_data(article)
    data["values"]["name"] = article.name + ".pdf"
    data["values"]["path"] = article.path
    payload = tmp_path / "extensionless"
    with pymupdf.open() as pdf:
        pdf.new_page()
        pdf.save(payload)
    monkeypatch.setattr(
        article_placement, "review_local_path", lambda _: nullcontext(payload)
    )
    plan = build(data, article)
    assert not plan.actions[0].already_applied
    # A readable non-PDF (including a text file MuPDF can open) must fail.
    payload.write_text("not a PDF")
    with pytest.raises(generic.RecommendationError, match="verified readable PDF"):
        build(data, article)
    with pytest.raises(generic.RecommendationError, match="verified readable PDF"):
        article_placement.execute(plan.actions[0], apply=True, find=lambda _: [])
    assert article.name == data["match"]["name"]
    payload.unlink()
    with pytest.raises(generic.RecommendationError, match="verified readable PDF"):
        build(data, article)


@pytest.mark.parametrize("kind", [ArticleKind.reference, ArticleKind.part])
def test_only_electronic_articles_can_gain_pdf_extension(
    article: Article, kind: ArticleKind
) -> None:
    article.name = "Mammalia Europe-review"
    article.kind = kind
    data = row_data(article)
    data["values"]["name"] = article.name + ".pdf"
    with pytest.raises(generic.RecommendationError, match="file extension"):
        generic.parse_recommendation(data, 1)


@pytest.mark.parametrize("rename_first", [False, True])
def test_companion_metadata_update_and_references_survive_rename_retry(
    article: Article, monkeypatch: pytest.MonkeyPatch, *, rename_first: bool
) -> None:
    article.title = None
    relocation = generic.parse_recommendation(row_data(article), 1)
    update_data = row_data(article)
    update_data.update(
        action="update_object",
        changes=[
            {
                "operation": "set",
                "field": "title",
                "old_value": None,
                "new_value": "Reviewed title",
            }
        ],
    )
    update = generic.parse_recommendation(update_data, 2)
    rows = [relocation, update] if rename_first else [update, relocation]
    objects = [article]

    def find(_model: type[BaseModel], name: str) -> list[BaseModel]:
        return [obj for obj in objects if obj.name == name]

    def plan() -> generic.RecommendationPlan:
        return generic.build_plan(
            rows, get_object=lambda *_: article, find_objects_by_label=find
        )

    execute = article_placement.execute
    monkeypatch.setattr(
        article_placement,
        "execute",
        lambda planned, *, apply: execute(
            planned, apply=apply, find=lambda name: find(Article, name)
        ),
    )
    monkeypatch.setattr(Article, "write_launcher", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(
        Article,
        "create_redirect_static",
        lambda name, parent: objects.append(
            Article.virtual(name=name, kind=ArticleKind.redirect, parent=parent)
        ),
    )
    initial = plan()
    builder = ProposalBuilder()
    generic.add_virtual_models(initial, builder)
    proposal = builder.replacement(article)
    assert proposal.name == row_data(article)["values"]["name"]
    assert proposal.title == "Reviewed title"
    assert article.title is None
    placement = next(
        action
        for action in initial.actions
        if action.recommendation.action == "relocate_article"
    )
    execute(placement, apply=True, find=lambda name: find(Article, name))
    # A crash between relocation and metadata update can resume.
    partial = plan()
    assert next(
        action
        for action in partial.actions
        if action.recommendation.action == "relocate_article"
    ).already_applied
    generic.execute_plan(partial, apply=True)
    assert article.title == "Reviewed title"
    assert all(action.already_applied for action in plan().actions)
    monkeypatch.setattr(generic, "_get_object", lambda *_: article)
    refs = generic._PlanReferences({}, rows, {"Article": Article})
    assert (
        generic._decode_reference(
            update_data["object"], Article, context="companion CE", references=refs
        )
        is article
    )
    article.name = "Unrelated.pdf"
    with pytest.raises(generic.RecommendationError, match="changed"):
        plan()
