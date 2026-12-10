from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import Mock

import pytest

from taxonomy import config
from taxonomy.db.constants import ArticleKind, ArticleType
from taxonomy.db.models import Article
from taxonomy.library.catalog import Catalog
from taxonomy.library.launchers import Launcher, write
from taxonomy.library.test_library import catalog as catalog
from taxonomy.library.test_library import reference

from . import article_part, generic


@pytest.fixture
def chapter(
    catalog: Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> tuple[Article, dict[str, Any]]:
    catalog.connection.execute("ALTER TABLE article ADD COLUMN type INTEGER")
    catalog.connection.execute("ALTER TABLE article ADD COLUMN parent_id INTEGER")
    catalog.connection.execute("ALTER TABLE article ADD COLUMN tags TEXT")
    catalog.connection.execute(
        "INSERT INTO article (id,name,kind,type,parent_id) VALUES (2,'Reviewed chapter',?,?,1)",
        (ArticleKind.physical, ArticleType.CHAPTER),
    )
    file = catalog.register(reference(b"parent PDF"))
    catalog.promote("article", 1, file, expected=None, reason="test")
    article = Article.virtual(name="Reviewed chapter", kind=ArticleKind.physical)
    article._clirm_virtual_values["id"] = 2
    monkeypatch.setattr(Article, "load", lambda _: None)
    monkeypatch.setattr(
        article_part,
        "configured_library",
        lambda **_: nullcontext(SimpleNamespace(catalog=catalog)),
    )
    monkeypatch.setattr(
        article_part,
        "_source_facts",
        lambda _: SimpleNamespace(readable=True, page_count=100),
    )
    monkeypatch.setattr(
        config, "get_options", lambda: SimpleNamespace(launcher_path=tmp_path)
    )
    return article, {
        "schema_version": 2,
        "action": generic.FILE_ARTICLE_PART,
        "object": {"model": "Article", "id": 2, "label": "Reviewed chapter"},
        "match": {
            "kind": "physical",
            "parent_id": 1,
            "parent_name": "paper.pdf",
            "parent_sha256": file.sha256,
        },
        "values": {"path": "Chapters", "start_page": 4, "end_page": 10},
        "reason": "Use the verified pages in the parent PDF.",
        "confidence": "high",
        "evidence": [
            {"kind": "scan", "text": "Printed chapter and page numbers match."}
        ],
    }


def test_file_part_dry_run_and_retry(
    catalog: Catalog, tmp_path: Path, chapter: tuple[Article, dict[str, Any]]
) -> None:
    article, data = chapter
    row = generic.parse_recommendation(data, 1)
    action = article_part.plan(row, article)
    target = tmp_path / "Chapters/Reviewed chapter.taxonomy"
    article_part.execute(action, apply=False)
    assert catalog.backing(2) is None and not target.exists()
    assert not action.already_applied
    article_part.execute(action, apply=True)
    assert catalog.connection.execute(
        "SELECT kind,path FROM article WHERE id=2"
    ).fetchone() == (ArticleKind.part, "Chapters")
    assert catalog.backing(2) == action.new_value
    assert Launcher.read(target, catalog.settings["catalog_uuid"]).article_id == 2
    assert article_part.plan(row, article).already_applied
    target.unlink()
    retry = article_part.plan(row, article)
    assert not retry.already_applied
    article_part.execute(retry, apply=True)
    assert Launcher.read(target, catalog.settings["catalog_uuid"]).article_id == 2


def test_file_part_rejects_conflict_and_stale_catalog(
    catalog: Catalog, tmp_path: Path, chapter: tuple[Article, dict[str, Any]]
) -> None:
    article, data = chapter
    row = generic.parse_recommendation(data, 1)
    with pytest.raises(generic.RecommendationError, match="duplicate chapter"):
        article_part.validate_rows([row, row])
    action = article_part.plan(row, article)
    occupied = write(
        tmp_path,
        Path("Chapters/Reviewed chapter.taxonomy"),
        Launcher(catalog.settings["catalog_uuid"], 99),
    )
    with pytest.raises(generic.RecommendationError, match="another Article"):
        article_part.execute(action, apply=True)
    assert catalog.backing(2) is None
    assert catalog.connection.execute(
        "SELECT kind,path FROM article WHERE id=2"
    ).fetchone() == (ArticleKind.physical, None)
    occupied.unlink()
    catalog.connection.execute("UPDATE article SET path='Other' WHERE id=2")
    with pytest.raises(generic.RecommendationError, match="filing"):
        article_part.execute(action, apply=True)


def test_file_part_rolls_back_when_launcher_write_fails(
    catalog: Catalog,
    chapter: tuple[Article, dict[str, Any]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    article, data = chapter
    row = generic.parse_recommendation(data, 1)
    action = article_part.plan(row, article)

    def fail(*_: object) -> None:
        raise OSError("launcher unavailable")

    monkeypatch.setattr(article_part, "write", fail)
    with pytest.raises(OSError, match="launcher unavailable"):
        article_part.execute(action, apply=True)
    assert catalog.backing(2) is None
    assert catalog.connection.execute(
        "SELECT kind,path FROM article WHERE id=2"
    ).fetchone() == (ArticleKind.physical, None)


def test_bind_existing_part_in_place(
    catalog: Catalog,
    tmp_path: Path,
    chapter: tuple[Article, dict[str, Any]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    article, data = chapter
    index = Mock()
    monkeypatch.setattr(Article, "index_pdf_for_search", index)
    catalog.connection.execute(
        "UPDATE article SET kind=?,type=?,path='Chapters' WHERE id=2",
        (ArticleKind.part, ArticleType.PART),
    )
    data["match"].update(kind="part", type="PART", path="Chapters")
    row = generic.parse_recommendation(data, 1)
    launcher = Launcher(catalog.settings["catalog_uuid"], 2)
    target = write(tmp_path, Path("Chapters/Reviewed chapter.taxonomy"), launcher)
    action = article_part.plan(row, article)
    assert not action.already_applied
    article_part.execute(action, apply=True)
    assert catalog.backing(2) == action.new_value
    assert catalog.connection.execute(
        "SELECT kind,type,path FROM article WHERE id=2"
    ).fetchone() == (ArticleKind.part, ArticleType.PART, "Chapters")
    assert Launcher.read(target, launcher.catalog_uuid) == launcher
    index.assert_called_once_with()
    assert article_part.plan(row, article).already_applied
    data["values"]["path"] = "Other"
    with pytest.raises(
        generic.RecommendationError, match="current publication type and folder"
    ):
        generic.parse_recommendation(data, 1)
