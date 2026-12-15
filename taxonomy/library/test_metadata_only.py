"""Metadata reads need only the database; document access remains explicit."""

from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import Mock

import pytest

from taxonomy import config
from taxonomy.db.constants import ArticleKind
from taxonomy.db.models.article import Article
from taxonomy.db.models.item_file import ItemFile

from . import integration, service
from .catalog import Catalog
from .references import PDFReference
from .test_library import catalog as catalog
from .test_library import reference


def test_metadata_without_storage_settings(
    catalog: Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import sqlite3

    ref = catalog.register(reference(b"pdf"))
    catalog.promote("item_file", 1, ref, expected=None, reason="test")
    selection = PDFReference(ref, 2, 3)
    catalog.bind(1, selection, "test")
    database = tmp_path / "metadata.db"
    catalog.connection.commit()
    with sqlite3.connect(database) as target:
        catalog.connection.backup(target)
    before = database.read_bytes()
    monkeypatch.setattr(
        config, "get_options", lambda: config.Options(db_filename=database)
    )
    forbidden = Mock(side_effect=AssertionError("metadata must not initialize storage"))
    monkeypatch.setattr(integration, "configured_library", forbidden)
    monkeypatch.setattr(service, "make_archive", forbidden)
    monkeypatch.setattr(service, "make_backup", forbidden)
    article: Any = SimpleNamespace(
        id=1,
        clirm_table_name="article",
        is_virtual=False,
        kind=ArticleKind.reference,
        get_pdf_reference=lambda: integration.pdf_reference(article),
    )
    item: Any = SimpleNamespace(id=1, clirm_table_name="item_file", is_virtual=False)
    assert integration.primary(item) == ref
    assert integration.primary(article) is None
    assert integration.backing(article) == selection
    assert Article.has_pdf(article)
    source = Article.get_pdf_source(article)
    assert source is not None and source.reference == selection
    assert ItemFile.get_pdf_source(item).reference == PDFReference(ref)
    forbidden.assert_not_called()
    assert database.read_bytes() == before
    assert list(tmp_path.iterdir()) == [database]


def test_unregistered_documents_have_no_implicit_disk_fallback(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    old = tmp_path / "old.pdf"
    old.write_bytes(b"old bytes")
    monkeypatch.setattr(integration, "primary", lambda _: None)
    monkeypatch.setattr(integration, "pdf_reference", lambda _: None)
    article: Any = SimpleNamespace(
        id=1,
        name=old.name,
        parent=None,
        is_virtual=False,
        kind=ArticleKind.electronic,
        _virtual_source_path=old,
    )
    item: Any = SimpleNamespace(is_virtual=False, _virtual_source_path=old)
    assert Article.get_pdf_source(article) is None
    for obj, method in ((article, Article.get_path), (item, ItemFile.get_path)):
        with pytest.raises(ValueError, match="no direct document path"):
            method(obj)
    assert old.read_bytes() == b"old bytes"


def test_virtual_input_uses_only_explicit_source(tmp_path: Path) -> None:
    path = tmp_path / "intake.pdf"
    article = Article.virtual(name=path.name, kind=ArticleKind.electronic)
    item = ItemFile.virtual(filename=path.name)
    for obj in (article, item):
        with pytest.raises(ValueError, match="no direct document path"):
            obj.get_path()
        obj._virtual_source_path = path
        assert obj.get_path() == path
        source = obj.get_pdf_source()
        assert source is not None and source.path == path


def test_storage_configuration_does_not_require_legacy_roots(tmp_path: Path) -> None:
    service.validate_options(
        config.Options(
            launcher_path=tmp_path / "launchers",
            library_state_path=tmp_path / "cache",
            pdf_text_path=tmp_path / "text",
            library_bucket="test",
        )
    )
    assert not list(tmp_path.iterdir())
