"""ItemFile creation, dependent Articles and Name updates without live writes."""

import copy
import hashlib
from collections.abc import Mapping
from functools import partial
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from scripts import apply_recommendations as cli
from taxonomy.applicator import article, generic, item_file
from taxonomy.db.constants import ArticleKind, ArticleType
from taxonomy.db.models import Article, CitationGroup, ItemFile, Name, Person
from taxonomy.db.models.article import ArticleTag
from taxonomy.db.models.article.lint import check_item_file_pdf
from taxonomy.db.models.article.test_item_file import make_pdf
from taxonomy.db.models.base import LintConfig


def paper_row(cg: CitationGroup) -> dict[str, Any]:
    return {
        "schema_version": 1,
        "action": "create_article",
        "confidence": "high",
        "reason": "Verified text and plates.",
        "evidence": [{"kind": "source", "text": "Reviewed pages."}],
        "article": {
            "name": "Mammalia-example",
            "ref": "paper",
            "type": "JOURNAL",
            "fields": {
                "year": "1850",
                "title": "Example",
                "volume": "1",
                "start_page": "5",
                "end_page": "6",
            },
            "authors": [{"family_name": "Example", "given_names": "Ada"}],
            "citation_group": {"id": cg.id, "name": cg.name},
            "backing": {
                "item_file": {"model": "ItemFile", "ref": "volume"},
                "start_page": 2,
                "end_page": 3,
                "auxiliary_ranges": [{"start_page": 5, "end_page": 5}],
            },
        },
    }


@pytest.fixture
def bundle(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> SimpleNamespace:
    options = SimpleNamespace(
        new_path=tmp_path / "new", item_file_path=tmp_path / "items"
    )
    options.new_path.mkdir()
    options.item_file_path.mkdir()
    source = options.new_path / "volume.pdf"
    make_pdf(source, ["Cover", "Paper first", "Paper last", "Other paper", "Plate"])
    monkeypatch.setattr("taxonomy.db.models.item_file.get_options", lambda: options)
    cg = CitationGroup.virtual(name="Journal", type=ArticleType.JOURNAL, tags=())
    volume = {
        "schema_version": 1,
        "action": "create_item_file",
        "confidence": "high",
        "reason": "Complete volume.",
        "evidence": [{"kind": "source", "text": "Verified."}],
        "item_file": {
            "ref": "volume",
            "filename": "volume.pdf",
            "citation_group": {"id": cg.id, "name": cg.name},
            "fields": {"volume": "1"},
        },
        "file": {
            "source_path": "volume.pdf",
            "size": source.stat().st_size,
            "sha256": hashlib.sha256(source.read_bytes()).hexdigest(),
        },
    }
    created_items: list[ItemFile] = []
    created_articles: list[Article] = []
    monkeypatch.setattr(
        item_file,
        "build_plan",
        partial(
            item_file.build_plan,
            options=options,
            get_item_file=lambda _: next(iter(created_items), None),
            get_citation_group=lambda _: cg,
        ),
    )
    monkeypatch.setattr(
        article,
        "build_plan",
        partial(
            article.build_plan,
            get_article=lambda _: next(iter(created_articles), None),
            get_citation_group=lambda _: cg,
        ),
    )

    def promote(item: ItemFile, path: Path, *, reason: str) -> None:
        item._virtual_source_path = path

    monkeypatch.setattr(ItemFile, "promote_file", promote)
    from taxonomy.library.references import FileRef, digest

    monkeypatch.setattr(
        item_file,
        "primary",
        lambda item: (
            FileRef(*digest(item.get_path()))
            if item._virtual_source_path is not None
            else None
        ),
    )

    # Virtual models stand in for persisted records; no database writer is called.
    def create_item(values: Mapping[str, Any]) -> ItemFile:
        item = ItemFile.virtual(**values)
        item._clirm_virtual_origin = ItemFile(item.id)
        created_items.append(item)
        return item

    def create_article(name: str, values: Mapping[str, Any]) -> Article:
        assert created_items and created_items[0].get_path().exists()
        art = Article.virtual(name=name, **values)
        created_articles.append(art)
        return art

    indexed: list[Article] = []

    def index(art: Article, *, add_history: bool) -> None:
        assert add_history
        indexed.append(art)

    monkeypatch.setattr(
        item_file,
        "execute_plan",
        partial(item_file.execute_plan, create_item_file=create_item),
    )
    monkeypatch.setattr(
        article,
        "execute_plan",
        partial(
            article.execute_plan,
            create_article=create_article,
            get_or_create_person=lambda **values: Person.virtual(**values),
            run_auxiliary=index,
        ),
    )
    return SimpleNamespace(
        options=options,
        source=source,
        cg=cg,
        volume=volume,
        paper=paper_row(cg),
        items=created_items,
        articles=created_articles,
        indexed=indexed,
    )


def recommendations(bundle: SimpleNamespace) -> cli.Recommendations:
    # Review order deliberately puts the Article before its ItemFile.
    return cli.Recommendations(
        (article.parse_recommendation(bundle.paper, 1),),
        (),
        (),
        (),
        item_file_rows=(item_file.parse_recommendation(bundle.volume, 2),),
    )


def test_bundle_planning_execution_and_retry(
    bundle: SimpleNamespace, monkeypatch: pytest.MonkeyPatch
) -> None:
    rows = recommendations(bundle)
    plans = cli.build_plans(rows)
    assert isinstance(plans, cli.UnifiedRecommendationPlan)
    paper = plans.references["paper"]
    assert isinstance(paper, Article)
    assert paper.kind is ArticleKind.reference
    assert paper.path is None
    pdf_source = paper.get_pdf_source()
    assert pdf_source is not None
    # Preview must read the verified intake file before any library installation.
    assert pdf_source.path == bundle.source
    assert not list(check_item_file_pdf(paper, LintConfig()))
    assert (
        next(iter(paper.get_tags(paper.tags, ArticleTag.ItemFile))).item_file
        is plans.references["volume"]
    )
    cli.execute_plans(plans, apply=False)
    assert bundle.source.exists() and not bundle.articles
    result = cli.execute_plans(plans, apply=True)
    assert bundle.source.exists()
    assert len(bundle.items) == len(bundle.articles) == len(bundle.indexed) == 1
    actual = bundle.articles[0]
    assert (
        next(iter(actual.get_tags(actual.tags, ArticleTag.ItemFile))).item_file
        is bundle.items[0]
    )
    assert result.references["volume"] is bundle.items[0]
    assert result.references["paper"] is actual
    assert bundle.source.exists()
    assert not list(bundle.options.item_file_path.iterdir())
    retry = cli.build_plans(rows)
    assert isinstance(retry, cli.UnifiedRecommendationPlan)
    assert retry.article.actions[0].already_applied
    assert retry.item_file.actions[0].already_applied
    cli.execute_plans(retry, apply=True)
    assert len(bundle.items) == len(bundle.articles) == 1
    assert len(bundle.indexed) == 2
    # Per-row review can use an ItemFile accepted in an earlier step.
    selected = cli.Recommendations(rows.article_rows, (), (), ())
    rebuilt = cli.build_plans(selected, initial_references={"volume": bundle.items[0]})
    assert isinstance(rebuilt, cli.UnifiedRecommendationPlan)
    assert rebuilt.article.actions[0].already_applied


def test_existing_backing_and_stale_bytes(bundle: SimpleNamespace) -> None:
    cli.execute_plans(cli.build_plans(recommendations(bundle)), apply=True)
    item = bundle.items[0]
    bundle.paper["article"]["backing"]["item_file"] = {
        "id": item.id,
        "filename": item.filename,
    }
    row = article.parse_recommendation(bundle.paper, 1)
    plan = article.build_plan([row], get_item_file_by_id=lambda _: item)
    assert plan.actions[0].already_applied
    item.get_path().write_bytes(b"changed after review")
    with pytest.raises(article.RecommendationError, match="backing changed"):
        article.execute_plan(plan, apply=True)


@pytest.mark.parametrize(
    "problem", ["unknown", "label", "range", "volume", "duplicate_ref"]
)
def test_invalid_backing_bundle_is_read_only(
    bundle: SimpleNamespace, problem: str
) -> None:
    if problem == "unknown":
        bundle.paper["article"]["backing"]["item_file"]["ref"] = "absent"
    elif problem == "label":
        bundle.paper["article"]["backing"]["item_file"]["label"] = "wrong.pdf"
    elif problem == "range":
        bundle.paper["article"]["backing"]["end_page"] = 99
        bundle.paper["article"]["backing"]["auxiliary_ranges"] = []
    elif problem == "volume":
        bundle.paper["article"]["fields"]["volume"] = "2"
    else:
        bundle.paper["article"]["ref"] = "volume"
    with pytest.raises(cli.RecommendationError):
        cli.build_plans(recommendations(bundle))
    assert bundle.source.exists()
    assert not list(bundle.options.item_file_path.iterdir())
    assert not bundle.articles and not bundle.items


def test_backing_parser_rejects_overlapping_ranges(bundle: SimpleNamespace) -> None:
    data = copy.deepcopy(bundle.paper)
    data["article"]["backing"]["auxiliary_ranges"] = [{"start_page": 3, "end_page": 4}]
    with pytest.raises(article.RecommendationError, match="overlap"):
        article.parse_recommendation(data, 1)


def test_bundle_updates_name_with_actual_article(
    bundle: SimpleNamespace, monkeypatch: pytest.MonkeyPatch
) -> None:
    from dataclasses import replace

    from taxonomy.db.models.name.test_type_tag_requiredness import make_name

    nam = make_name(year="1850")
    nam.original_citation = None
    nam.corrected_original_name = nam.root_name
    row = generic.parse_recommendation(
        {
            "schema_version": 2,
            "action": "set_field",
            "confidence": "high",
            "reason": "The original description is in this paper.",
            "evidence": [{"kind": "source", "text": "Description on page 5."}],
            "object": {"model": "Name", "id": nam.id, "label": nam.root_name},
            "field": "original_citation",
            "old_value": None,
            "new_value": {"model": "Article", "ref": "paper"},
        },
        3,
    )
    monkeypatch.setattr(
        generic,
        "build_plan",
        partial(generic.build_plan, get_object=lambda _model, _id: nam),
    )
    rows = replace(recommendations(bundle), generic_rows=(row,))
    plans = cli.build_plans(rows)
    assert isinstance(plans, cli.UnifiedRecommendationPlan)
    proposed_name = next(
        proposal.model
        for proposal in plans.proposals
        if isinstance(proposal.model, Name)
    )
    assert proposed_name.original_citation is plans.references["paper"]
    from taxonomy.db.models.name.required_fields import has_recent_original_citation

    assert has_recent_original_citation(proposed_name)
    cli.execute_plans(plans, apply=True)
    assert nam.original_citation is bundle.articles[0]
    retry = cli.build_plans(rows)
    assert isinstance(retry, cli.UnifiedRecommendationPlan)
    assert retry.generic.actions[0].already_applied


def test_retry_after_indexing_failure(
    bundle: SimpleNamespace, monkeypatch: pytest.MonkeyPatch
) -> None:
    executor = article.execute_plan

    def fail_index(_article: Article, **_kwargs: Any) -> None:
        raise RuntimeError("index failed")

    monkeypatch.setattr(
        article, "execute_plan", partial(executor, run_auxiliary=fail_index)
    )
    rows = recommendations(bundle)
    with pytest.raises(RuntimeError, match="index failed"):
        cli.execute_plans(cli.build_plans(rows), apply=True)
    assert len(bundle.items) == len(bundle.articles) == 1
    assert bundle.source.exists()
    monkeypatch.setattr(article, "execute_plan", executor)
    cli.execute_plans(cli.build_plans(rows), apply=True)
    assert bundle.indexed == bundle.articles
    assert len(bundle.items) == 1


def test_isolated_item_intake_copies_only_explicit_source(
    bundle: SimpleNamespace, tmp_path: Path
) -> None:
    from taxonomy.applicator.simulation import isolated_intake

    plans = cli.build_plans(recommendations(bundle))
    assert isinstance(plans, cli.UnifiedRecommendationPlan)
    original = bundle.source.read_bytes()
    with isolated_intake(plans, tmp_path / "simulation") as isolated:
        assert isinstance(isolated, cli.UnifiedRecommendationPlan)
        source = isolated.item_file.actions[0].source_path
        assert source != bundle.source
        assert source.read_bytes() == original
        source.write_bytes(b"private simulation change")
    assert bundle.source.read_bytes() == original
