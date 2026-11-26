"""Finder folder moves use stable Article IDs and never infer renames."""

from collections.abc import Iterator
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from taxonomy import config
from taxonomy.db.constants import ArticleKind
from taxonomy.db.models.article import Article, check, lint
from taxonomy.db.models.base import LintConfig

from .audit import audit
from .catalog import Catalog
from .launchers import Launcher, folder_moves, write
from .references import PDFReference
from .test_library import catalog as catalog
from .test_library import reference


def range_article(catalog: Catalog) -> Launcher:
    catalog.connection.execute(
        "UPDATE article SET path=NULL,kind=? WHERE id=1", (ArticleKind.reference,)
    )
    ref = catalog.register(reference(b"volume"))
    catalog.bind(1, PDFReference(ref, 2, 4, ((6, 6),)), "test")
    return Launcher(catalog.settings["catalog_uuid"], 1)


def test_range_launcher_root_and_folder_move(catalog: Catalog, tmp_path: Path) -> None:
    launcher = range_article(catalog)
    original = write(tmp_path, Path("paper.pdf.taxonomy"), launcher)
    (tmp_path / ".DS_Store").write_bytes(b"Finder metadata")
    assert not any(
        finding.kind in (
            "missing_launcher",
            "moved_launcher",
            "unexpected_launcher_payload",
        )
        for finding in audit(catalog, tmp_path)
    )
    folder = tmp_path / "Primates"
    folder.mkdir()
    original.rename(folder / original.name)
    assert list(folder_moves(catalog, tmp_path, audit(catalog, tmp_path))) == [
        (1, "paper.pdf", None, "Primates")
    ]
    backing = catalog.backing(1)
    assert isinstance(backing, PDFReference)
    assert backing.start_page == 2
    assert backing.auxiliary_ranges == ((6, 6),)


@pytest.mark.parametrize("case", ["duplicate", "rename", "removed", "redirect"])
def test_ambiguous_launcher_moves_are_not_adopted(
    catalog: Catalog, tmp_path: Path, case: str
) -> None:
    launcher = range_article(catalog)
    name = "renamed.taxonomy" if case == "rename" else "paper.pdf.taxonomy"
    write(tmp_path, Path("Primates") / name, launcher)
    if case == "duplicate":
        write(tmp_path, Path("paper.pdf.taxonomy"), launcher)
    elif case in ("removed", "redirect"):
        catalog.connection.execute(
            "UPDATE article SET kind=? WHERE id=1", (ArticleKind[case],)
        )
    assert list(folder_moves(catalog, tmp_path, audit(catalog, tmp_path))) == []


@pytest.mark.parametrize("dry_run", [True, False])
def test_check_reconciles_folder_only_outside_dry_run(
    catalog: Catalog,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    *,
    dry_run: bool,
) -> None:
    write(tmp_path, Path("Primates/paper.pdf.taxonomy"), range_article(catalog))
    article = Article.virtual(name="paper.pdf", path=None, kind=ArticleKind.reference)
    monkeypatch.setattr(Article, "get", Mock(return_value=article))
    monkeypatch.setattr(Article, "load", Mock())
    monkeypatch.setattr(Article, "folder_tree", None)
    select = Mock(return_value=[article])
    monkeypatch.setattr(Article, "select_valid", select)
    assert not Article.get_foldertree().folder_name_occurrences
    monkeypatch.setattr(
        "taxonomy.library.service.configured_library",
        lambda: nullcontext(SimpleNamespace(catalog=catalog)),
    )
    monkeypatch.setattr(
        config, "get_options", lambda: SimpleNamespace(launcher_path=tmp_path)
    )
    monkeypatch.setattr(
        check,
        "_options",
        SimpleNamespace(
            library_path=tmp_path / "legacy", item_file_path=tmp_path / "items"
        ),
    )
    oversized = Mock()
    monkeypatch.setattr(check, "oversized_folders", oversized)
    scanned_roots = []
    original_rglob = Path.rglob

    def rglob(path: Path, pattern: str) -> Iterator[Path]:
        scanned_roots.append(path)
        return original_rglob(path, pattern)

    monkeypatch.setattr(Path, "rglob", rglob)
    check.check(dry_run=dry_run)
    assert scanned_roots == [tmp_path]
    assert article.path == (None if dry_run else "Primates")
    assert select.call_count == 2
    assert set(Article.get_foldertree().folder_name_occurrences) == (
        set() if dry_run else {"Primates"}
    )
    assert select.call_count == 2
    oversized.assert_called_once()
    assert callable(oversized.call_args.kwargs["progress"])
    output = capsys.readouterr().out
    assert "Validating launchers: done" in output
    assert "Library check complete" in output
    assert ("Reconciling launcher folder moves" in output) == (not dry_run)


@pytest.mark.parametrize("backed", [True, False])
def test_lint_preserves_shared_pdf_launcher_folder(
    monkeypatch: pytest.MonkeyPatch, *, backed: bool
) -> None:
    article = Article.virtual(name="paper", kind=ArticleKind.reference, path="Primates")
    monkeypatch.setattr(Article, "has_pdf", lambda _: backed)
    findings = list(lint.check_path(article, LintConfig(autofix=False)))
    assert bool(findings) == (not backed)


@pytest.mark.parametrize("dry_run", [True, False])
def test_check_prompts_for_duplicate_repair_only_when_writable(
    catalog: Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *, dry_run: bool
) -> None:
    launcher = range_article(catalog)
    write(tmp_path, Path("paper.pdf.taxonomy"), launcher)
    old = write(tmp_path, Path("old-name.pdf.taxonomy"), launcher)
    monkeypatch.setattr(
        "taxonomy.library.service.configured_library",
        lambda: nullcontext(SimpleNamespace(catalog=catalog)),
    )
    monkeypatch.setattr(
        config, "get_options", lambda: SimpleNamespace(launcher_path=tmp_path)
    )
    monkeypatch.setattr(check, "oversized_folders", Mock())
    monkeypatch.setattr(Article, "rebuild_folder_cache", Mock())
    confirm = Mock(return_value=True)
    monkeypatch.setattr("taxonomy.getinput.yes_no", confirm)
    check.check(dry_run=dry_run)
    assert confirm.call_count == (0 if dry_run else 1)
    assert old.exists() == dry_run
