"""Folder-size reports follow the current launcher tree, without database writes."""

import subprocess
from collections.abc import Collection
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from taxonomy.db.constants import ArticleKind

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
    monkeypatch.setattr(
        Article,
        "get_foldertree",
        Mock(side_effect=AssertionError("Used cached database folders")),
    )
    return root


def test_root_launchers_and_finder_metadata(
    launchers: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    for index in range(32):
        (launchers / f"article-{index}.taxonomy").touch()
    (launchers / ".DS_Store").touch()
    (launchers / "unrelated.txt").touch()
    check.oversized_folders()
    assert capsys.readouterr().out == ""
    (launchers / "ItemFile-backed Article.taxonomy").touch()
    opener = Mock()
    monkeypatch.setattr(subprocess, "check_call", opener)
    check.oversized_folders(should_open=True)
    assert capsys.readouterr().out == ".: 33\n"
    opener.assert_called_once_with(["open", launchers])


def test_moves_are_counted_fresh_without_database_reconciliation(
    launchers: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    old, new = launchers / "old", launchers / "new"
    old.mkdir()
    new.mkdir()
    for index in range(3):
        (old / f"article-{index}.taxonomy").touch()
    check.oversized_folders(limit=2)
    assert capsys.readouterr().out == "old: 3\n"
    for source in old.iterdir():
        source.rename(new / source.name)
    opener = Mock()
    monkeypatch.setattr(subprocess, "check_call", opener)
    check.oversized_folders(limit=2, should_open=True)
    assert capsys.readouterr().out == "new: 3\n"
    opener.assert_called_once_with(["open", new])


def test_child_directories_count_with_the_existing_double_limit(
    launchers: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    for index in range(4):
        (launchers / f"child-{index}").mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "external.taxonomy").touch()
    (launchers / "linked-directory").symlink_to(outside, target_is_directory=True)
    check.oversized_folders(limit=2)
    assert ".: 4\n" not in capsys.readouterr().out
    (launchers / "child-4").mkdir()
    check.oversized_folders(limit=2)
    assert ".: 5\n" in capsys.readouterr().out
    (launchers / "article.taxonomy").touch()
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
