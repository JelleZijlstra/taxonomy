from dataclasses import replace
from typing import Any

import pytest

from taxonomy.applicator import article_pdf_ranges, generic
from taxonomy.db.constants import ArticleKind
from taxonomy.db.models import Article, ItemFile
from taxonomy.db.models.article import ArticleTag
from taxonomy.library import integration
from taxonomy.library.references import FileRef, PDFReference

BEFORE = ((341, 367),)
AFTER = ((337, 367),)


@pytest.fixture
def article_and_backing(
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[Article, list[PDFReference]]:
    item = ItemFile.virtual(filename="Volume.pdf")
    item._clirm_virtual_values["id"] = 1470
    file = FileRef("a" * 64, 100, file_id=64878)
    backing: list[PDFReference] = [PDFReference(file, 71, 187, BEFORE)]
    article = Article.virtual(
        name="Mammalia Egypt Fayum Oligocene (Schlosser 1911)",
        kind=ArticleKind.reference,
        tags=(
            ArticleTag.ItemFile(item, 71, 187),
            ArticleTag.AuxiliaryPageRange(*BEFORE[0]),
        ),
    )
    article._clirm_virtual_values["id"] = 77942

    def rebind(
        target: Article, proposed: PDFReference, *, expected: PDFReference, reason: str
    ) -> None:
        assert target is article and expected == backing[0]
        assert reason
        backing[0] = proposed

    monkeypatch.setattr(Article, "load", lambda self: None)
    monkeypatch.setattr(integration, "backing", lambda obj: backing[0])
    monkeypatch.setattr(
        integration, "primary", lambda obj: file if obj is item else None
    )
    monkeypatch.setattr(integration, "rebind", rebind)
    return article, backing


def row_data(article: Article) -> dict[str, Any]:
    return {
        "schema_version": 2,
        "action": generic.SET_ARTICLE_AUXILIARY_RANGES,
        "object": {"model": "Article", "id": article.id, "label": article.name},
        "reason": "Restore the plate.",
        "confidence": "high",
        "evidence": [{"kind": "plate", "text": "Pages 337–339 contain the plate."}],
        "match": {
            "item_file_id": 1470,
            "file_id": 64878,
            "start_page": 71,
            "end_page": 187,
            "auxiliary_ranges": [[341, 367]],
        },
        "values": {"auxiliary_ranges": [[337, 367]]},
    }


def plan_for(article: Article) -> generic.RecommendationPlan:
    row = generic.parse_recommendation(row_data(article), 1)
    return generic.build_plan(
        (row,),
        get_object=lambda _model, _id: article,
        find_objects_by_label=lambda _model, _label: [article],
    )


@pytest.mark.parametrize("partial", ["none", "binding", "tag"])
def test_dry_run_apply_and_retry(
    article_and_backing: tuple[Article, list[PDFReference]], partial: str
) -> None:
    article, backing = article_and_backing
    if partial == "binding":
        backing[0] = replace(backing[0], auxiliary_ranges=AFTER)
    if partial == "tag":
        article.tags = (  # type: ignore[assignment]
            *tuple(
                tag
                for tag in article.tags
                if not isinstance(tag, ArticleTag.AuxiliaryPageRange)
            ),
            ArticleTag.AuxiliaryPageRange(*AFTER[0]),
        )
    current_tags, current_backing = article.tags, backing[0]
    plan = plan_for(article)
    assert not plan.actions[0].already_applied
    generic.execute_plan(plan, apply=False)
    assert article.tags == current_tags and backing[0] == current_backing
    generic.execute_plan(plan, apply=True)
    assert backing[0].auxiliary_ranges == AFTER
    assert article.has_tag(ArticleTag.AuxiliaryPageRange)
    assert ArticleTag.AuxiliaryPageRange(*AFTER[0]) in article.tags
    assert ArticleTag.AuxiliaryPageRange(*BEFORE[0]) not in article.tags
    assert plan_for(article).actions[0].already_applied


def test_reject_overlap_and_stale_state(
    article_and_backing: tuple[Article, list[PDFReference]],
) -> None:
    article, backing = article_and_backing
    data = row_data(article)
    data["values"] = {"auxiliary_ranges": [[0, 10]]}
    with pytest.raises(generic.RecommendationError, match="invalid auxiliary"):
        generic.parse_recommendation(data, 1)
    data["values"] = {"auxiliary_ranges": [[180, 190]]}
    row = generic.parse_recommendation(data, 1)
    with pytest.raises(generic.RecommendationError, match="Overlapping"):
        article_pdf_ranges.plan(row, article)
    with pytest.raises(generic.RecommendationError, match="duplicate"):
        article_pdf_ranges.validate_rows([row, row])
    plan = plan_for(article)
    backing[0] = replace(backing[0], auxiliary_ranges=((340, 367),))
    with pytest.raises(generic.RecommendationError, match="changed since review"):
        generic.execute_plan(plan, apply=True)
