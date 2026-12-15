from contextlib import nullcontext
from typing import Any
from unittest.mock import Mock

import pytest

from taxonomy.applicator import generic, library_merge
from taxonomy.applicator.proposals import ProposalBuilder
from taxonomy.db.constants import ArticleKind, ArticleType
from taxonomy.db.models import Article, CitationGroup, ItemFile
from taxonomy.db.models.article import ArticleTag
from taxonomy.library import integration
from taxonomy.library.catalog import Catalog
from taxonomy.library.references import FileRef, PDFReference
from taxonomy.library.test_library import catalog as catalog
from taxonomy.library.test_library import reference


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
    return objects[0], objects[1]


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


@pytest.mark.parametrize("page_backed", [False, True])
@pytest.mark.parametrize(
    "source_kind", [ArticleKind.alternative_version, ArticleKind.electronic]
)
def test_consolidate_copy_retains_file_and_citation(
    catalog: Catalog,
    monkeypatch: pytest.MonkeyPatch,
    source_kind: ArticleKind,
    *,
    page_backed: bool,
) -> None:
    db = catalog.connection
    target_kind = ArticleKind.reference if page_backed else ArticleKind.electronic
    parent_id = 2 if source_kind is ArticleKind.alternative_version else None
    db.execute("ALTER TABLE article ADD COLUMN parent_id INTEGER")
    db.execute(
        "INSERT INTO article (id,name,kind,path) VALUES (2,'Final.pdf',?,'Final')",
        (target_kind,),
    )
    db.execute(
        "UPDATE article SET kind=?,parent_id=?,path='Proofs' WHERE id=1",
        (source_kind, parent_id),
    )
    db.commit()
    source = Article.virtual(
        name="paper.pdf",
        kind=source_kind,
        path="Proofs",
        year="2010",
        tags=(ArticleTag.InPress(comment="Publisher proof"),),
    )
    target = Article.virtual(
        name="Final.pdf", kind=target_kind, path="Final", year="2011"
    )
    for identity, obj in enumerate((source, target), 1):
        obj._clirm_virtual_values["id"] = identity
        obj.addmonth = obj.addday = "1"
        obj.addyear = "2020"
        obj._location = obj.misc_data = ""
    if parent_id is not None:
        source.parent = target
    proof = catalog.register(reference(b"proof scan"))
    final = catalog.register(reference(b"final scan"))
    catalog.promote("article", 1, proof, expected=None, reason="proof provenance")
    selection = PDFReference(final, 10, 16, ((25, 26),))
    if page_backed:
        catalog.promote("item_file", 1, final, expected=None, reason="volume")
        catalog.bind(target.id, selection, "Reviewed ItemFile range")
    else:
        catalog.promote("article", 2, final, expected=None, reason="final provenance")
    monkeypatch.setattr(
        Article, "get_pdf_reference", lambda obj: catalog.backing(obj.id)
    )
    monkeypatch.setattr(
        integration, "primary", lambda obj: catalog.primary("article", obj.id)
    )
    monkeypatch.setattr(
        library_merge, "configured_catalog", lambda **_: nullcontext(catalog)
    )
    monkeypatch.setattr(source.clirm, "check_writable", lambda: None)

    def reload_source(obj: Article) -> None:
        if obj is source:
            kind, path, current_parent = db.execute(
                "SELECT kind,path,parent_id FROM article WHERE id=1"
            ).fetchone()
            obj.kind, obj.path = ArticleKind(kind), path
            obj.parent = target if current_parent == target.id else None

    monkeypatch.setattr(Article, "load", reload_source)
    data = row(source, target)
    data["action"] = generic.CONSOLIDATE_ARTICLE_COPY
    planned = plan([data], source, target)
    assert not planned.actions[0].already_applied
    generic.execute_plan(planned, apply=False)
    assert not source.is_invalid()
    target.year = "2012"
    with pytest.raises(generic.RecommendationError, match="metadata changed"):
        generic.execute_plan(planned, apply=True)
    assert not source.is_invalid()
    target.year = "2011"
    if page_backed:
        shifted = PDFReference(final, 11, 16, ((25, 26),))
        catalog.rebind(target.id, shifted, expected=selection, reason="Changed range")
        with pytest.raises(generic.RecommendationError, match="PDF selection changed"):
            generic.execute_plan(planned, apply=True)
        assert not source.is_invalid()
        catalog.rebind(target.id, selection, expected=shifted, reason="Restore range")
    generic.execute_plan(planned, apply=True)
    assert source.kind is ArticleKind.redirect and source.path is None
    assert source.parent == target
    assert source.year == "2010" and target.year == "2011"
    assert source.tags == (ArticleTag.InPress(comment="Publisher proof"),)
    assert not target.tags
    assert catalog.primary("article", 2) == (None if page_backed else final)
    assert catalog.backing(target.id) == (selection if page_backed else None)
    assert catalog.connection.execute(
        "SELECT file_id,role FROM library_association WHERE owner_id=2 AND role='secondary'"
    ).fetchall() == [(proof.file_id, "secondary")]
    assert plan([data], source, target).actions[0].already_applied
