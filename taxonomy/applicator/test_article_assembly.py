from contextlib import nullcontext
from typing import Any
from unittest.mock import Mock

import pytest

from taxonomy.applicator import article_assembly as assembly
from taxonomy.applicator import article_pdf_backing, generic
from taxonomy.db.constants import ArticleKind, ArticleType
from taxonomy.db.models import Article, ItemFile
from taxonomy.library import integration
from taxonomy.library.catalog import Catalog
from taxonomy.library.references import MultiPDFReference, PDFReference, PDFSegment
from taxonomy.library.test_library import catalog as catalog
from taxonomy.library.test_library import reference


def _row() -> dict[str, Any]:
    return {
        "schema_version": 2,
        "action": "assemble_article_part",
        "confidence": "high",
        "reason": "The contemporary list includes the plate.",
        "evidence": [{"kind": "list", "text": "No. 1, plate 3."}],
        "object": {
            "model": "Article",
            "label": "Mammalia (Smith 1900) (Heft 1)",
            "ref": "h1",
        },
        "match": {"part": None, "components": []},
        "values": {
            "path": "Mammalia",
            "fields": {
                "parent": {"model": "Article", "id": 1, "label": "Book.pdf"},
                "title": "Heft 1",
                "year": "1900",
                "start_page": "1",
                "end_page": "7",
                "pages": "1-7, pl. 3",
                "tags": [],
                "author_tags": [[2, 1]],
                "url": None,
                "doi": None,
            },
            "sources": {
                "book": {
                    "model": "Article",
                    "id": 1,
                    "label": "Book.pdf",
                    "sha256": "a" * 64,
                }
            },
            "segments": [
                {"source": "book", "start_page": 2, "end_page": 8, "locator": "1-7"}
            ],
        },
    }


def test_assembly_parse_and_overlap() -> None:
    row = _row()
    parsed = generic.parse_recommendation(row, 1)
    assembly.validate_rows([parsed])
    with pytest.raises(generic.RecommendationError, match="duplicate"):
        generic.build_plan([parsed, parsed])
    row["values"]["segments"][0]["end_page"] = 1
    with pytest.raises(generic.RecommendationError, match="segment"):
        generic.parse_recommendation(row, 1)
    row = _row()
    row["values"]["path"] = "../unsafe"
    with pytest.raises(generic.RecommendationError, match="safe relative"):
        generic.parse_recommendation(row, 1)
    row = _row()
    row["match"]["components"] = [{
        "id": 1,
        "fields": dict.fromkeys(Article.clirm_fields),
        "aliases": {},
        "file": None,
        "selection": None,
        "names": [],
        "ces": [],
    }]
    with pytest.raises(generic.RecommendationError, match="parent or PDF source"):
        generic.build_plan([generic.parse_recommendation(row, 1)])


@pytest.mark.parametrize("standalone", [True, False])
def test_assemble_part_preserves_files_and_retries(
    catalog: Catalog, monkeypatch: pytest.MonkeyPatch, *, standalone: bool
) -> None:
    db = catalog.connection
    kind = ArticleKind.electronic if standalone else ArticleKind.part
    db.execute("ALTER TABLE article ADD COLUMN parent_id INTEGER")
    db.execute("UPDATE article SET kind=?, parent_id=3 WHERE id=1", (kind,))
    db.execute("INSERT INTO article(id,name,kind) VALUES (2,'Heft',4),(3,'Book',1)")
    db.commit()
    book = Article.virtual(
        name="Book", kind=ArticleKind.electronic, type=ArticleType.BOOK
    )
    part = Article.virtual(
        name="Heft", kind=ArticleKind.part, type=ArticleType.PART, parent=book
    )
    plate = Article.virtual(
        name="Plate",
        kind=kind,
        type=ArticleType.PART,
        parent=book,
        path="Plates",
        start_page="pl. 3",
        end_page="pl. 3",
    )
    for i, obj in enumerate((plate, part, book), 1):
        obj._clirm_virtual_values["id"] = i
        obj.addday = obj.addmonth = "1"
        obj.addyear = "2020"
        obj._location = obj.misc_data = ""
    file = catalog.register(reference(b"volume"))
    sheet = catalog.register(reference(b"plate"))
    if standalone:
        catalog.promote("article", 1, sheet, expected=None, reason="separate plate")
    else:
        catalog.bind(1, PDFReference(file, 9, 9), "plate")
    target = MultiPDFReference((
        PDFSegment(PDFReference(file, 2, 8), "1-7"),
        PDFSegment(PDFReference(sheet if standalone else file, 9, 9), "pl. 3"),
    ))
    monkeypatch.setattr(
        assembly, "configured_catalog", lambda **_: nullcontext(catalog)
    )
    monkeypatch.setattr(
        integration, "primary", lambda obj: catalog.primary("article", obj.id)
    )
    monkeypatch.setattr(integration, "backing", lambda obj: catalog.backing(obj.id))
    monkeypatch.setattr(Article, "make", lambda **kw: part)
    monkeypatch.setattr(part.clirm, "check_writable", lambda: None)
    monkeypatch.setattr(Article, "write_launcher", Mock())
    monkeypatch.setattr(Article, "index_pdf_for_search", Mock())

    def reload(obj: Article) -> None:
        if obj is plate:
            status, path, parent = db.execute(
                "SELECT kind,path,parent_id FROM article WHERE id=1"
            ).fetchone()
            obj._clirm_virtual_values.update(
                kind=ArticleKind(status),
                path=path,
                parent_id=part if parent == 2 else book,
            )

    monkeypatch.setattr(Article, "load", reload)
    monkeypatch.setattr(assembly, "_article", lambda _: plate)
    monkeypatch.setattr(
        assembly,
        "component",
        lambda obj: {**assembly.snapshot(obj), "aliases": {}, "names": [5], "ces": []},
    )
    data = _row()
    data["match"]["components"] = [assembly.component(plate)]
    row = generic.parse_recommendation(data, 1)
    with pytest.raises(generic.RecommendationError, match="redirect to itself"):
        assembly._components(row, plate)
    guard = data["match"]["components"][0]
    guard["fields"]["end_page"] = "pl. 4"
    with pytest.raises(generic.RecommendationError, match="single-plate"):
        assembly._components(row, part)
    guard["fields"]["end_page"] = "pl. 3"

    def plan(
        row: generic.Recommendation, *, check_pages: bool = True
    ) -> generic.PlannedAction:
        pending = assembly._components(row, part)
        return generic.PlannedAction(
            row,
            part,
            None,
            {"fields": {}, "backing": target, "components": pending},
            not pending and catalog.backing(2) == target,
        )

    monkeypatch.setattr(assembly, "plan", plan)
    action = plan(row)
    assembly.execute(action, apply=False)
    assert catalog.backing(2) is None and plate.parent == book
    plate._clirm_virtual_values["title"] = "changed"
    with pytest.raises(generic.RecommendationError, match="stale component"):
        assembly.execute(action, apply=True)
    plate._clirm_virtual_values["title"] = None
    assembly.execute(action, apply=True)
    assert plate.get_redirect_target() == part and catalog.backing(2) == target
    if standalone:
        assert catalog.primary("article", 1) == sheet
        assert db.execute(
            "SELECT file_id FROM library_association WHERE owner_id=2 AND role='secondary'"
        ).fetchall() == [(sheet.file_id,)]
    else:
        assert catalog.backing(1) == PDFReference(file, 9, 9)
    retry = plan(row)
    assert retry.already_applied
    assembly.execute(retry, apply=True)


def test_assembly_item_file_source(monkeypatch: pytest.MonkeyPatch) -> None:
    data = _row()
    file = reference(b"plates")
    item = ItemFile.virtual(filename="Plates.pdf")
    item._clirm_virtual_values["id"] = 1
    monkeypatch.setattr(ItemFile, "get", lambda _: item)
    monkeypatch.setattr(integration, "primary", lambda _: file)
    source = data["values"]["sources"]["book"]
    source.update(model="ItemFile", label=item.filename, sha256=file.sha256)
    row = generic.parse_recommendation(data, 1)
    assembly.validate_rows([row])
    # A numeric ID in the other model is not a self-reference.
    backing = article_pdf_backing.resolve_segments(row, 1, check_pages=False)
    assert backing.segments[0].reference.file == file
    mutation = generic.parse_recommendation(
        {
            "schema_version": 1,
            "action": "set_field",
            "confidence": "high",
            "reason": data["reason"],
            "evidence": data["evidence"],
            "object": {"model": "ItemFile", "id": 1, "label": item.filename},
            "field": "title",
            "old_value": None,
            "new_value": "Plates",
        },
        2,
    )
    with pytest.raises(generic.RecommendationError, match="ItemFile source"):
        assembly.validate_rows([row, mutation])
    source["sha256"] = "0" * 64
    with pytest.raises(generic.RecommendationError, match="file changed"):
        article_pdf_backing.resolve_segments(row, 1, check_pages=False)


def test_collective_note_keeps_virtual_selection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from collections import Counter

    from taxonomy.applicator.proposals import ProposalBuilder

    source = Article.virtual(
        name="Heft 1-2", kind=ArticleKind.part, type=ArticleType.PART
    )
    pdf = PDFReference(reference(b"volume"), 10, 41)
    monkeypatch.setattr(integration, "backing", lambda _: pdf)
    data = _row()
    del data["match"], data["values"]
    data.update(
        action="update_object",
        object={"model": "Article", "label": source.name, "id": 1},
        changes=[{
            "operation": "set",
            "field": "pages",
            "old_value": None,
            "new_value": "Collective",
        }],
    )
    row = generic.parse_recommendation(data, 1)
    plan = generic.RecommendationPlan(
        (
            generic.PlannedAction(
                row,
                source,
                None,
                None,
                already_applied=False,
                changes=(("set", "pages", None, "Collective"),),
            ),
        ),
        Counter({row.action: 1}),
    )
    builder = ProposalBuilder()
    generic.add_virtual_models(plan, builder)
    copy = builder.replacement(source)
    assert copy.pages == "Collective" and copy._virtual_pdf_backing == pdf
    assert source.pages is None
