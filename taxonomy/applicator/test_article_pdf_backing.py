from dataclasses import replace
from unittest.mock import Mock

import pytest

from taxonomy.applicator import article_pdf_backing, generic
from taxonomy.db.constants import ArticleKind
from taxonomy.db.models import Article
from taxonomy.library import integration
from taxonomy.library.pdf_facts import PDFFacts
from taxonomy.library.references import FileRef, MultiPDFReference, PDFReference


def test_attach_pdf_backing_guards_and_retry(monkeypatch: pytest.MonkeyPatch) -> None:
    article = Article.virtual(name="Installment", kind=ArticleKind.reference)
    article._clirm_virtual_values["id"] = 1
    source = Article.virtual(name="Bound volume.pdf", kind=ArticleKind.electronic)
    source._clirm_virtual_values["id"] = 2
    file = FileRef("a" * 64, 100, file_id=22)
    files = {source.id: file}
    bindings: dict[int, MultiPDFReference | PDFReference] = {}
    index = Mock()
    launcher = Mock()

    def rebind(
        obj: Article, backing: MultiPDFReference, *, expected: None, reason: str
    ) -> None:
        assert obj == article and expected is None and reason
        assert obj.id not in bindings
        bindings[obj.id] = backing

    monkeypatch.setattr(Article, "load", lambda self: None)
    monkeypatch.setattr(Article, "get", lambda _: source)
    monkeypatch.setattr(Article, "write_launcher", launcher)
    monkeypatch.setattr(Article, "index_pdf_for_search", index)
    monkeypatch.setattr(integration, "primary", lambda obj: files.get(obj.id))
    monkeypatch.setattr(integration, "backing", lambda obj: bindings.get(obj.id))
    monkeypatch.setattr(integration, "rebind", rebind)
    monkeypatch.setattr(
        article_pdf_backing,
        "_source_facts",
        lambda _: PDFFacts(readable=True, page_count=3, first_page_link=None),
    )

    row = generic.parse_recommendation(
        {
            "schema_version": 2,
            "action": generic.ATTACH_ARTICLE_PDF_BACKING,
            "object": {"model": "Article", "id": article.id, "label": article.name},
            "reason": "Reassemble the installment from bound leaves.",
            "confidence": "high",
            "evidence": [{"kind": "source", "text": "Verified physical scan pages."}],
            "match": {"backing": None},
            "values": {
                "sources": {
                    "I": {
                        "model": "Article",
                        "id": source.id,
                        "label": source.name,
                        "sha256": file.sha256,
                    }
                },
                "segments": [
                    {
                        "source": "I",
                        "start_page": 2,
                        "end_page": 3,
                        "locator": "Pl. I-2",
                    }
                ],
            },
        },
        1,
    )

    def plan_for(row: generic.Recommendation) -> generic.RecommendationPlan:
        return generic.build_plan(
            [row],
            get_object=lambda _model, _id: article,
            find_objects_by_label=lambda _model, _label: [article],
        )

    assert row.values is not None
    too_long = {"source": "I", "start_page": 2, "end_page": 4, "locator": "Pl. I-2"}
    with pytest.raises(generic.RecommendationError, match="page range exceeds"):
        plan_for(replace(row, values={**row.values, "segments": [too_long]}))

    plan = plan_for(row)
    generic.execute_plan(plan, apply=False)
    assert not bindings
    index.assert_not_called()
    launcher.assert_not_called()

    files[source.id] = replace(file, sha256="b" * 64)
    with pytest.raises(generic.RecommendationError, match="source 'I' file changed"):
        generic.execute_plan(plan, apply=True)
    files[source.id] = file
    generic.execute_plan(plan, apply=True)

    retry = plan_for(row)
    assert retry.actions[0].already_applied
    generic.execute_plan(retry, apply=True)
    assert bindings == {article.id: plan.actions[0].new_value}
    assert index.call_count == launcher.call_count == 2
