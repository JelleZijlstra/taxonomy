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
from taxonomy.db.models.article.folder_tree import FolderTree
from taxonomy.db.models.base import LintConfig

from .audit import audit
from .catalog import Catalog
from .launchers import (
    Launcher,
    folder_moves,
    remove_empty_folders,
    retire_redirect_launchers,
    write,
)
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
    catalog.connection.execute("UPDATE article SET path='Vacant/Child' WHERE id=1")
    empty = tmp_path / "Vacant" / "Child"
    empty.mkdir(parents=True)
    (empty / ".DS_Store").touch()
    article = Article.virtual(
        name="paper.pdf", path="Vacant/Child", kind=ArticleKind.reference
    )
    article._clirm_virtual_values["id"] = 1
    monkeypatch.setattr(Article, "get", Mock(return_value=article))
    monkeypatch.setattr(Article, "load", Mock())
    monkeypatch.setattr(Article, "folder_tree", None)
    select = Mock(return_value=[article])
    monkeypatch.setattr(Article, "select_valid", select)
    assert set(Article.get_foldertree().folder_name_occurrences) == {"Vacant", "Child"}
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
    assert article.path == ("Vacant/Child" if dry_run else "Primates")
    expected_queries = 3 if dry_run else 2
    assert select.call_count == expected_queries
    assert set(Article.get_foldertree().folder_name_occurrences) == (
        {"Vacant", "Child"} if dry_run else {"Primates"}
    )
    assert select.call_count == expected_queries
    oversized.assert_called_once()
    assert callable(oversized.call_args.kwargs["progress"])
    assert (tmp_path / "Vacant").exists() == dry_run
    output = capsys.readouterr().out
    assert "Validating launchers: done" in output
    assert "Library check complete" in output
    assert ("Reconciling launcher folder moves" in output) == (not dry_run)
    action = "Would remove" if dry_run else "Removed"
    assert [
        line for line in output.splitlines() if "empty launcher directory:" in line
    ] == [
        f"{action} empty launcher directory: Vacant/Child",
        f"{action} empty launcher directory: Vacant",
    ]
    assert (empty / ".DS_Store").is_file() == dry_run


def test_remove_empty_folders_preserves_payloads_links_and_catalog_paths(
    tmp_path: Path,
) -> None:
    root = tmp_path / "launchers"
    root.mkdir()
    (root / ".DS_Store").touch()
    empty = root / "Empty" / "Nested"
    empty.mkdir(parents=True)
    (empty / ".DS_Store").touch()
    (empty.parent / ".DS_Store").touch()
    payload = root / "Payload"
    payload.mkdir()
    (payload / "paper.taxonomy").touch()
    (payload / ".DS_Store").touch()
    protected = root / "Catalogued"
    protected.mkdir()
    (protected / ".DS_Store").touch()
    (root / ".hidden").mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "Empty").mkdir()
    (root / "Link").symlink_to(outside, target_is_directory=True)
    metadata_link = root / "MetadataLink"
    metadata_link.mkdir()
    (metadata_link / ".DS_Store").symlink_to(outside / "missing")

    protected_paths = [("CATALOGUED", "Missing child")]
    expected = [Path("Empty/Nested"), Path("Empty")]
    assert (
        list(remove_empty_folders(root, protected=protected_paths, dry_run=True))
        == expected
    )
    assert (empty / ".DS_Store").is_file() and (empty.parent / ".DS_Store").is_file()
    assert list(remove_empty_folders(root, protected=protected_paths)) == expected
    assert root.is_dir() and (root / ".DS_Store").is_file()
    assert (payload / "paper.taxonomy").is_file() and (payload / ".DS_Store").is_file()
    assert (protected / ".DS_Store").is_file()
    assert (root / ".hidden").is_dir()
    assert (root / "Link").is_symlink() and (outside / "Empty").is_dir()
    assert (metadata_link / ".DS_Store").is_symlink()
    assert list(remove_empty_folders(root / "Link")) == []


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
    catalog: Catalog,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    *,
    dry_run: bool,
) -> None:
    launcher = range_article(catalog)
    write(tmp_path, Path("paper.pdf.taxonomy"), launcher)
    old = write(tmp_path, Path("Duplicate/old-name.pdf.taxonomy"), launcher)
    monkeypatch.setattr(
        "taxonomy.library.service.configured_library",
        lambda: nullcontext(SimpleNamespace(catalog=catalog)),
    )
    monkeypatch.setattr(
        config, "get_options", lambda: SimpleNamespace(launcher_path=tmp_path)
    )
    monkeypatch.setattr(check, "oversized_folders", Mock())
    monkeypatch.setattr(Article, "rebuild_folder_cache", lambda: FolderTree())
    confirm = Mock(return_value=True)
    monkeypatch.setattr("taxonomy.getinput.yes_no", confirm)
    check.check(dry_run=dry_run)
    assert confirm.call_count == (0 if dry_run else 1)
    assert old.exists() == dry_run
    assert old.parent.exists() == dry_run
    output = capsys.readouterr().out
    assert "Would remove empty launcher directory: Duplicate" not in output
    assert ("Removed empty launcher directory: Duplicate" in output) == (not dry_run)


@pytest.mark.parametrize("dry_run", [True, False])
def test_check_retires_redirect_launcher_after_verifying_canonical_copy(
    catalog: Catalog,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    *,
    dry_run: bool,
) -> None:
    launcher = range_article(catalog)
    canonical = write(tmp_path, Path("paper.pdf.taxonomy"), launcher)
    catalog.connection.execute("ALTER TABLE article ADD COLUMN parent_id INTEGER")
    catalog.connection.executemany(
        "INSERT INTO article(id,name,kind,parent_id) VALUES (?,?,?,?)",
        [
            (2, "old.pdf", ArticleKind.redirect, 3),
            (3, "earlier.pdf", ArticleKind.redirect, 1),
        ],
    )
    old = write(
        tmp_path, Path("Vacated/old.pdf.taxonomy"), Launcher(launcher.catalog_uuid, 2)
    )
    (old.parent / ".DS_Store").touch()
    monkeypatch.setattr(
        "taxonomy.library.service.configured_library",
        lambda: nullcontext(SimpleNamespace(catalog=catalog)),
    )
    monkeypatch.setattr(
        config, "get_options", lambda: SimpleNamespace(launcher_path=tmp_path)
    )
    monkeypatch.setattr(Article, "rebuild_folder_cache", FolderTree)
    monkeypatch.setattr(check, "oversized_folders", Mock())
    confirm = Mock()
    monkeypatch.setattr("taxonomy.getinput.yes_no", confirm)

    check.check(dry_run=dry_run)
    output = capsys.readouterr().out
    action = "Would remove" if dry_run else "Removed"
    assert "moved_launcher:" not in output
    assert f"{action} redirect launcher: Vacated/old.pdf.taxonomy" in output
    assert f"{action} empty launcher directory: Vacated" in output
    assert old.exists() == old.parent.exists() == dry_run
    assert Launcher.read(canonical, launcher.catalog_uuid) == launcher
    confirm.assert_not_called()
    assert catalog.connection.execute(
        "SELECT kind,parent_id FROM article WHERE id=2"
    ).fetchone() == (ArticleKind.redirect, 3)
    if not dry_run:
        check.check()
        assert "redirect_launcher:" not in capsys.readouterr().out


@pytest.mark.parametrize("problem", ["missing", "conflict", "cycle", "removed"])
def test_check_keeps_redirect_without_verified_canonical_launcher(
    catalog: Catalog, tmp_path: Path, problem: str
) -> None:
    launcher = range_article(catalog)
    catalog.connection.execute("ALTER TABLE article ADD COLUMN parent_id INTEGER")
    catalog.connection.execute(
        "INSERT INTO article(id,name,kind,parent_id) VALUES (2,'old.pdf',?,?)",
        (ArticleKind.redirect, 2 if problem == "cycle" else 1),
    )
    if problem == "removed":
        catalog.connection.execute(
            "UPDATE article SET kind=? WHERE id=1", (ArticleKind.removed,)
        )
    if problem != "missing":
        identity = 99 if problem == "conflict" else 1
        write(
            tmp_path,
            Path("paper.pdf.taxonomy"),
            Launcher(launcher.catalog_uuid, identity),
        )
    old = write(tmp_path, Path("old.pdf.taxonomy"), Launcher(launcher.catalog_uuid, 2))
    findings = list(audit(catalog, tmp_path))
    assert any(
        f.kind == "redirect_launcher" and f.subject == str(old) for f in findings
    )
    progress = Mock()
    assert (
        list(
            retire_redirect_launchers(
                catalog, tmp_path, findings, dry_run=False, progress=progress
            )
        )
        == []
    )
    assert old.is_file()
    assert "Retained redirect launcher" in progress.call_args.args[0]
