"""Folder-size reports follow the current launcher tree, without database writes."""

import subprocess
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from . import check
from .article import Article


@pytest.fixture
def launchers(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    root = tmp_path / "launchers"
    root.mkdir()
    monkeypatch.setattr(check, "enabled", lambda: True)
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


def test_legacy_folder_report_still_uses_database_tree(
    launchers: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(check, "enabled", lambda: False)
    tree = Mock()
    tree.print_if_too_big.return_value = []
    monkeypatch.setattr(
        Article, "get_foldertree", lambda: SimpleNamespace(count_tree=tree)
    )
    check.oversized_folders(limit=17)
    tree.print_if_too_big.assert_called_once_with(limit=17)
