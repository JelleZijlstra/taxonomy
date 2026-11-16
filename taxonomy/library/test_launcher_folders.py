"""Finder folder moves use stable Article IDs and never infer renames."""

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
    assert backing is not None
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
    catalog: Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *, dry_run: bool
) -> None:
    write(tmp_path, Path("Primates/paper.pdf.taxonomy"), range_article(catalog))
    article = SimpleNamespace(name="paper.pdf", path=None, load=Mock())
    monkeypatch.setattr(Article, "get", Mock(return_value=article))
    monkeypatch.setattr("taxonomy.library.service.enabled", lambda: True)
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
    check.check(dry_run=dry_run)
    assert article.path == (None if dry_run else "Primates")
    oversized.assert_called_once_with()


@pytest.mark.parametrize("backed", [True, False])
@pytest.mark.parametrize("managed", [True, False])
def test_lint_preserves_shared_pdf_launcher_folder(
    monkeypatch: pytest.MonkeyPatch, *, backed: bool, managed: bool
) -> None:
    article = Article.virtual(name="paper", kind=ArticleKind.reference, path="Primates")
    monkeypatch.setattr(Article, "has_pdf", lambda _: backed)
    monkeypatch.setattr(lint, "library_enabled", lambda: managed)
    findings = list(lint.check_path(article, LintConfig(autofix=False)))
    assert bool(findings) == (not backed or not managed)
