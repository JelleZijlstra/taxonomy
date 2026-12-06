"""Folder reports follow catalog placements, without database writes."""

import subprocess
from collections.abc import Collection
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from taxonomy.db import models
from taxonomy.db.constants import AgeClass, ArticleKind, Rank

from . import check
from .article import Article


@pytest.fixture
def launchers(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    root = tmp_path / "launchers"
    root.mkdir()
    monkeypatch.setattr(
        check,
        "_options",
        SimpleNamespace(launcher_path=root, library_path=tmp_path / "legacy"),
    )
    monkeypatch.setattr(Article, "folder_tree", None)
    return root


def test_root_catalog_articles_and_finder_metadata(
    launchers: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    articles = [
        Article.virtual(name=f"article-{index}.pdf", kind=ArticleKind.electronic)
        for index in range(32)
    ]
    articles.append(Article.virtual(name="No copy", kind=ArticleKind.no_copy))
    articles.append(
        Article.virtual(
            name="Unfiled chapter", kind=ArticleKind.physical, parent=articles[0]
        )
    )
    monkeypatch.setattr(Article, "select_valid", lambda: articles)
    (launchers / ".DS_Store").touch()
    (launchers / "unrelated.txt").touch()
    (launchers / "Disk only.taxonomy").touch()
    check.oversized_folders()
    assert capsys.readouterr().out == ""
    backed_article = Article.virtual(
        name="ItemFile-backed Article", kind=ArticleKind.reference
    )
    articles.append(backed_article)
    monkeypatch.setattr(Article, "has_pdf", lambda article: article is backed_article)
    Article.rebuild_folder_cache()
    opener = Mock()
    monkeypatch.setattr(subprocess, "check_call", opener)
    check.oversized_folders(should_open=True)
    assert capsys.readouterr().out == ".: 33\n"
    opener.assert_called_once_with(["open", launchers])


def test_moves_use_reconciled_catalog_paths(
    launchers: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    old, new = launchers / "old", launchers / "new"
    old.mkdir()
    new.mkdir()
    articles = []
    for index in range(3):
        (old / f"article-{index}.taxonomy").touch()
        articles.append(
            Article.virtual(
                name=f"article-{index}", path="old", kind=ArticleKind.electronic
            )
        )
    monkeypatch.setattr(Article, "select_valid", lambda: articles)
    check.oversized_folders(limit=2)
    assert capsys.readouterr().out == "old: 3\n"
    for source in old.iterdir():
        source.rename(new / source.name)
    check.oversized_folders(limit=2)
    assert capsys.readouterr().out == "old: 3\n"
    for article in articles:
        article.path = "new"
    Article.rebuild_folder_cache()
    opener = Mock()
    monkeypatch.setattr(subprocess, "check_call", opener)
    check.oversized_folders(limit=2, should_open=True)
    assert capsys.readouterr().out == "new: 3\n"
    opener.assert_called_once_with(["open", new])


def test_child_directories_count_with_the_existing_double_limit(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    articles = [
        Article.virtual(
            name=f"article-{index}", path=f"child-{index}", kind=ArticleKind.electronic
        )
        for index in range(4)
    ]
    monkeypatch.setattr(Article, "select_valid", lambda: articles)
    monkeypatch.setattr(Article, "folder_tree", None)
    check.oversized_folders(limit=2)
    assert ".: 4\n" not in capsys.readouterr().out
    articles.append(
        Article.virtual(name="Fifth", path="child-4", kind=ArticleKind.electronic)
    )
    Article.rebuild_folder_cache()
    check.oversized_folders(limit=2)
    assert ".: 5\n" in capsys.readouterr().out
    articles.append(Article.virtual(name="At root", kind=ArticleKind.electronic))
    Article.rebuild_folder_cache()
    check.oversized_folders(limit=2)
    assert ".: 6\n" in capsys.readouterr().out


def test_open_dir_uses_current_directories_including_empty_ones(
    launchers: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from taxonomy import getinput

    folder = launchers / "Carnivora" / "Mustelidae" / "Mustelinae"
    folder.mkdir(parents=True)
    opener = Mock()
    monkeypatch.setattr(subprocess, "check_call", opener)

    def choose(*, options: Collection[str], **kwargs: object) -> str:
        assert "Mustelinae" in options
        return "Mustelinae"

    monkeypatch.setattr(getinput, "get_with_completion", choose)
    check.open_dir()
    opener.assert_called_once_with(["open", folder])


def test_check_folder_structure_uses_stored_paths_and_filing_themes(
    launchers: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    family = models.Taxon.virtual(
        valid_name="Muridae", rank=Rank.family, age=AgeClass.extant, parent=None
    )
    mus = models.Taxon.virtual(
        valid_name="Mus", rank=Rank.genus, age=AgeClass.extant, parent=family
    )
    zyzomys = models.Taxon.virtual(
        valid_name="Zyzomys", rank=Rank.genus, age=AgeClass.extant, parent=family
    )
    argurus = models.Taxon.virtual(
        valid_name="Zyzomys argurus",
        rank=Rank.species,
        age=AgeClass.extant,
        parent=zyzomys,
    )
    monkeypatch.setattr(
        models.Taxon, "select_valid", lambda: [family, mus, zyzomys, argurus]
    )
    monkeypatch.setattr(models.Region, "select_valid", list)
    monkeypatch.setattr(models.Name, "select_valid", list)
    parent = launchers / "Muridae"
    # An empty disk-only sibling does not establish the genus theme.
    (parent / "Mus").mkdir(parents=True)
    articles = [
        Article.virtual(name=name, path="Muridae", kind=ArticleKind.electronic)
        for name in (
            "Zyzomys-ecology.pdf",
            "Zyzomys argurus-morphology.pdf",
            "Zyzomys-taxonomy.pdf",
            "Zyzomys, Mus-review.pdf",
        )
    ]
    monkeypatch.setattr(Article, "select_valid", lambda: articles)
    check.check_folder_structure()
    assert capsys.readouterr().out == ""

    articles.append(
        Article.virtual(
            name="Mus ecology.pdf", path="Muridae/Mus", kind=ArticleKind.electronic
        )
    )
    articles[2].path = "Muridae/Topic"
    (parent / "Zyzomys-taxonomy.pdf.taxonomy").touch()
    check.check_folder_structure()
    assert capsys.readouterr().out == ""

    articles[2].path = "Muridae"
    check.check_folder_structure()
    assert capsys.readouterr().out == (
        "missing_child_folder: 3 files directly in 'Muridae' fit 'Muridae/Zyzomys'\n"
        "  Zyzomys argurus-morphology.pdf\n"
        "  Zyzomys-ecology.pdf\n"
        "  Zyzomys-taxonomy.pdf\n"
    )


def test_folder_cache_survives_article_changes_until_rebuilt(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    first = Article.virtual(name="First.pdf", path="First", kind=ArticleKind.electronic)
    second = Article.virtual(
        name="Second.pdf", path="Mustelinae", kind=ArticleKind.electronic
    )
    articles = [first, second]
    monkeypatch.setattr(Article, "folder_tree", None)
    select = Mock(return_value=articles)
    monkeypatch.setattr(Article, "select_valid", select)
    assert "Mustelinae" in Article.get_foldertree().folder_name_occurrences
    Article.get_foldertree()
    select.assert_called_once()

    second.path = "Renamed"
    Article.save_event.trigger(second)
    third = Article.virtual(name="Third.pdf", path="Third", kind=ArticleKind.electronic)
    articles.append(third)
    Article.creation_event.trigger(third)
    assert set(Article.get_foldertree().folder_name_occurrences) == {
        "First",
        "Mustelinae",
    }
    select.assert_called_once()

    Article.rebuild_folder_cache()
    assert select.call_count == 2
    folders = Article.get_foldertree().folder_name_occurrences
    assert set(folders) == {"First", "Renamed", "Third"}
    assert select.call_count == 2
