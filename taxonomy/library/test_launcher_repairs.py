"""Launcher repair only changes verified stubs, never document payloads."""

from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import Mock

import pytest

from taxonomy import config
from taxonomy.db.constants import ArticleKind
from taxonomy.db.models.article import Article, set_path

from .audit import audit
from .catalog import Catalog
from .launchers import Launcher, repair_launchers, write, write_article
from .references import ConflictError
from .test_launcher_folders import range_article
from .test_library import catalog as catalog


@pytest.mark.parametrize("change", ["rename", "folder", "suggested_folder"])
@pytest.mark.parametrize("collision", [False, True])
def test_model_move_retires_previous_launcher(
    catalog: Catalog,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    change: str,
    *,
    collision: bool,
) -> None:
    launcher = Launcher(catalog.settings["catalog_uuid"], 1)
    old = write(tmp_path, Path("old/paper.pdf.taxonomy"), launcher)
    new_relative = Path(
        "old/renamed.pdf.taxonomy" if change == "rename" else "new/paper.pdf.taxonomy"
    )
    if collision:
        write(tmp_path, new_relative, Launcher(launcher.catalog_uuid, 2))
    monkeypatch.setattr(
        config, "get_options", lambda: SimpleNamespace(launcher_path=tmp_path)
    )
    monkeypatch.setattr(
        "taxonomy.library.launchers.configured_library",
        lambda: nullcontext(SimpleNamespace(catalog=catalog)),
    )
    article: Any = SimpleNamespace(
        id=1,
        kind=ArticleKind.electronic,
        is_virtual=False,
        name="paper.pdf",
        path="old",
        create_redirect_static=Mock(),
    )
    article.relative_path = lambda: Path(article.path)
    article.write_launcher = lambda **kwargs: write_article(article, **kwargs)
    monkeypatch.setattr(
        set_path,
        "folder_suggestions",
        lambda obj, **kwargs: setattr(obj, "path", "new"),
    )

    def move() -> None:
        if change == "rename":
            Article.move(article, "renamed.pdf")
        elif change == "folder":
            Article.change_folder(article)
        else:
            Article.change_folder(article, folder=("new",))

    if collision:
        with pytest.raises(ConflictError):
            move()
        assert (article.name, article.path) == ("paper.pdf", "old")
        assert Launcher.read(old, launcher.catalog_uuid) == launcher
        article.create_redirect_static.assert_not_called()
    else:
        move()
        assert not old.exists()
        assert Launcher.read(tmp_path / new_relative, launcher.catalog_uuid) == launcher
        assert len(list(tmp_path.rglob("*.taxonomy"))) == 1


@pytest.mark.parametrize("kind", [ArticleKind.electronic, ArticleKind.reference])
def test_rename_then_change_folder_retires_both_previous_launchers(
    catalog: Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, kind: ArticleKind
) -> None:
    launcher = range_article(catalog)
    old = write(tmp_path, Path("old/paper.pdf.taxonomy"), launcher)
    monkeypatch.setattr(
        config, "get_options", lambda: SimpleNamespace(launcher_path=tmp_path)
    )
    monkeypatch.setattr(
        "taxonomy.library.launchers.configured_library",
        lambda: nullcontext(SimpleNamespace(catalog=catalog)),
    )
    article: Any = SimpleNamespace(
        id=1,
        kind=kind,
        is_virtual=False,
        name="paper.pdf",
        path="old",
        has_pdf=lambda: True,
        create_redirect_static=Mock(),
    )
    article.relative_path = lambda: Path(article.path)
    article.write_launcher = lambda **kwargs: write_article(article, **kwargs)
    monkeypatch.setattr(
        set_path,
        "folder_suggestions",
        lambda obj, **kwargs: setattr(obj, "path", "new"),
    )

    Article.move(article, "renamed.pdf")
    renamed = tmp_path / "old/renamed.pdf.taxonomy"
    assert not old.exists()
    assert Launcher.read(renamed, launcher.catalog_uuid) == launcher
    article.create_redirect_static.assert_called_once_with("paper.pdf", article)

    Article.change_folder(article)
    canonical = tmp_path / "new/renamed.pdf.taxonomy"
    assert not renamed.exists()
    assert Launcher.read(canonical, launcher.catalog_uuid) == launcher
    assert list(tmp_path.rglob("*.taxonomy")) == [canonical]
    catalog.connection.execute(
        "UPDATE article SET name=?,path=?,kind=? WHERE id=1",
        (article.name, article.path, kind),
    )
    assert (
        {f.kind for f in audit(catalog, tmp_path)}
        <= {"unarchived", "backup_pending"}
    )

    # A genuinely leftover copy with the renamed basename is still detected.
    write(tmp_path, Path("old/renamed.pdf.taxonomy"), launcher)
    findings = list(audit(catalog, tmp_path))
    assert any(f.kind == "duplicate_launcher" for f in findings)
    assert any(f.kind == "moved_launcher" for f in findings)


@pytest.mark.parametrize(
    "old_path", ["old-name.pdf.taxonomy", "old/paper.pdf.taxonomy"]
)
@pytest.mark.parametrize("accept", [False, True])
def test_check_repairs_rename_and_folder_duplicates(
    catalog: Catalog, tmp_path: Path, old_path: str, *, accept: bool
) -> None:
    launcher = range_article(catalog)
    canonical = write(tmp_path, Path("paper.pdf.taxonomy"), launcher)
    old = write(tmp_path, Path(old_path), launcher)
    payload = tmp_path / "unrelated.pdf"
    payload.write_bytes(b"original document")
    confirm = Mock(return_value=accept)
    findings = list(audit(catalog, tmp_path))
    remaining = repair_launchers(catalog, tmp_path, findings, confirm=confirm)
    confirm.assert_called_once()
    assert old.exists() == (not accept)
    assert Launcher.read(canonical, launcher.catalog_uuid) == launcher
    assert payload.read_bytes() == b"original document"
    assert catalog.connection.execute(
        "SELECT name,path FROM article WHERE id=1"
    ).fetchone() == ("paper.pdf", None)
    assert any(f.kind == "duplicate_launcher" for f in remaining) == (not accept)
    assert any(f.kind == "moved_launcher" for f in remaining) == (not accept)


def test_misnamed_launcher_is_recreated_before_removal(
    catalog: Catalog, tmp_path: Path
) -> None:
    launcher = range_article(catalog)
    old = write(tmp_path, Path("old-name.pdf.taxonomy"), launcher)
    repair_launchers(
        catalog, tmp_path, audit(catalog, tmp_path), confirm=lambda _: True
    )
    assert not old.exists()
    assert (
        Launcher.read(tmp_path / "paper.pdf.taxonomy", launcher.catalog_uuid)
        == launcher
    )


@pytest.mark.parametrize("changed", ["source", "catalog", "target"])
def test_repair_revalidates_after_confirmation(
    catalog: Catalog, tmp_path: Path, changed: str
) -> None:
    launcher = range_article(catalog)
    old = write(tmp_path, Path("old-name.pdf.taxonomy"), launcher)
    canonical = tmp_path / "paper.pdf.taxonomy"
    findings = list(audit(catalog, tmp_path))

    def confirm(_: str) -> bool:
        if changed == "source":
            old.write_bytes(Launcher(launcher.catalog_uuid, 2).encode())
        elif changed == "target":
            write(
                tmp_path,
                canonical.relative_to(tmp_path),
                Launcher(launcher.catalog_uuid, 2),
            )
        else:
            catalog.connection.execute("UPDATE article SET name='other.pdf' WHERE id=1")
        return True

    with pytest.raises(ConflictError):
        repair_launchers(catalog, tmp_path, findings, confirm=confirm)
    assert old.exists()
    if changed != "target":
        assert not canonical.exists()


def test_cleanup_failure_leaves_a_recoverable_canonical_copy(
    catalog: Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    launcher = range_article(catalog)
    old = write(tmp_path, Path("old-name.pdf.taxonomy"), launcher)
    unlink = Path.unlink

    def fail(path: Path, *, missing_ok: bool = False) -> None:
        if path == old:
            raise OSError("interrupted")
        unlink(path, missing_ok=missing_ok)

    with monkeypatch.context() as patch:
        patch.setattr(Path, "unlink", fail)
        with pytest.raises(OSError, match="interrupted"):
            repair_launchers(
                catalog, tmp_path, audit(catalog, tmp_path), confirm=lambda _: True
            )
    assert old.exists()
    assert (
        Launcher.read(tmp_path / "paper.pdf.taxonomy", launcher.catalog_uuid)
        == launcher
    )
    repair_launchers(
        catalog, tmp_path, audit(catalog, tmp_path), confirm=lambda _: True
    )
    assert not old.exists()


def test_repair_rejects_symlinks_without_removing_the_target(
    catalog: Catalog, tmp_path: Path
) -> None:
    launcher = range_article(catalog)
    root = tmp_path / "launchers"
    canonical = write(root, Path("paper.pdf.taxonomy"), launcher)
    external = tmp_path / "external.taxonomy"
    external.write_bytes(launcher.encode())
    linked = root / "old-name.pdf.taxonomy"
    linked.symlink_to(external)
    with pytest.raises(ValueError, match="symlink"):
        repair_launchers(catalog, root, audit(catalog, root), confirm=lambda _: True)
    assert linked.is_symlink()
    assert external.read_bytes() == launcher.encode()
    assert Launcher.read(canonical, launcher.catalog_uuid) == launcher
