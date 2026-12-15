"""Interactive intake completes archiving using only temporary files and fake providers."""

import json
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import Mock

import pytest

from taxonomy import uitools
from taxonomy.db.constants import ArticleKind
from taxonomy.db.models.article import Article, check, lint
from taxonomy.db.models.article.check import newcheck as real_newcheck

from . import integration
from .cache import Cache
from .catalog import Catalog
from .intake import finish_intake, intake_sources
from .launchers import Launcher, write
from .references import ConflictError, FileRef, IntegrityError, PDFReference
from .service import Library
from .test_library import FakeArchive, FakeBackup
from .test_library import catalog as catalog


@pytest.fixture
def library(
    catalog: Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> Library:
    library = Library(
        catalog,
        Cache(tmp_path / "state", min_free_bytes=0),
        archive=FakeArchive(),
        backup=FakeBackup(),
    )
    monkeypatch.setattr(
        check,
        "_options",
        SimpleNamespace(
            new_path=tmp_path,
            downloads_path=tmp_path / "downloads",
            launcher_path=tmp_path / "launchers",
        ),
    )
    monkeypatch.setattr(check, "newcheck", Mock())
    monkeypatch.setattr(check, "burstcheck", Mock())
    monkeypatch.setattr(check, "oversized_folders", Mock())
    monkeypatch.setattr(
        "taxonomy.library.service.configured_library",
        lambda **kwargs: nullcontext(library),
    )
    return library


def stage(
    library: Library,
    tmp_path: Path,
    *,
    identities: tuple[int, ...] = (1, 2),
    source_dir: Path | None = None,
) -> None:
    for identity in identities:
        library.catalog.connection.execute(
            "INSERT OR REPLACE INTO article(id,name,path) VALUES (?,?,'papers')",
            (identity, f"paper{identity}.pdf"),
        )
        path = (source_dir or tmp_path) / f"paper{identity}.pdf"
        path.write_bytes(f"PDF {identity}".encode())
        ref = library.stage(path)
        library.catalog.promote(
            "article", identity, ref, expected=None, reason="intake"
        )
        library.record_staging_owner(ref, "article", identity)
        library.journal(ref, original=str(path), owner="article", owner_id=identity)
        write(
            tmp_path / "launchers",
            Path("papers") / (path.name + ".taxonomy"),
            Launcher(library.catalog.settings["catalog_uuid"], identity),
        )


def test_check_new_archives_all_intake_without_checkpoints(
    library: Library,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:

    def intake(**kwargs: object) -> bool:
        if not kwargs.get("downloads_folder"):
            stage(library, tmp_path)
        return True

    monkeypatch.setattr(check, "newcheck", intake)
    check.check_new()
    lines = capsys.readouterr().out.splitlines()
    start = lines.index("Archiving 2 pending library files to S3 and Dropbox...")
    assert lines[start + 1].startswith("(1/2) S3 upload:")
    assert lines[start + 3].startswith("(1/2) Dropbox verified:")
    assert lines[start + 4].startswith("(2/2) S3 upload:")
    assert lines[start + 6].startswith("(2/2) Dropbox verified:")
    cleanup = lines.index("Cleaning up 2 staged library files...", start + 7)
    assert [
        line.split()[0]
        for line in lines[cleanup + 1 :]
        if "Finishing library intake:" in line
    ] == ["(1/2)", "(1/2)", "(2/2)", "(2/2)"]
    for ref in library.catalog.files():
        assert ref.version_id and library.catalog.backup(ref)
        job = json.loads(
            (library.cache.root / "jobs" / f"{ref.sha256}.json").read_text()
        )
        assert job["state"] == "receipts_committed"
        assert library.cache.path(ref).exists()
        assert not library.cache.staging_path(ref).exists()
    assert not (tmp_path / "paper1.pdf").exists()
    assert not (tmp_path / "paper2.pdf").exists()
    assert isinstance(library.archive, FakeArchive)
    backup = library.backup()
    assert isinstance(backup, FakeBackup)
    assert set(library.archive.data) == {ref.sha256 for ref in library.catalog.files()}
    assert set(backup.data) == set(library.archive.data)
    assert not list((library.cache.root / "checkpoints").glob("*"))


def test_check_new_replacement_keeps_prior_file_as_secondary(
    library: Library, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    stage(library, tmp_path, identities=(1,))
    previous = library.catalog.primary("article", 1)
    assert previous is not None
    path = tmp_path / "paper1.pdf"
    path.write_bytes(b"Final PDF")
    article = SimpleNamespace(
        id=1,
        kind=ArticleKind.electronic,
        is_virtual=False,
        clirm_table_name="article",
        clirm=Mock(),
        load=Mock(),
        get_children=list,
        write_launcher=Mock(),
        isredirect=lambda: False,
        display_names=Mock(),
        edit=Mock(),
        index_pdf_for_search=Mock(),
    )
    article.resolve_redirect = lambda: article
    article.promote_file = lambda path, **kwargs: Article.promote_file(
        cast(Article, article), path, **kwargs
    )
    monkeypatch.setattr(Article, "maybe_get", lambda _: article)
    monkeypatch.setattr(
        integration, "configured_library", lambda **kwargs: nullcontext(library)
    )
    monkeypatch.setattr(
        integration, "configured_catalog", lambda **kwargs: nullcontext(library.catalog)
    )

    def choose_replacement(**kwargs: Any) -> tuple[str, None]:
        assert not kwargs["process"]["r"]("r", None)
        return "r", None

    def intake(**kwargs: object) -> bool:
        if not kwargs.get("downloads_folder"):
            assert (
                check.check_for_existing_file(check.LsFile(tmp_path, path.name)) is None
            )
        return True

    monkeypatch.setattr(uitools, "menu", choose_replacement)
    monkeypatch.setattr(check, "newcheck", intake)
    check.check_new()

    current = library.catalog.primary("article", 1)
    assert current is not None and current.file_id != previous.file_id
    assert library.catalog.connection.execute(
        "SELECT owner_id,role FROM library_association WHERE owner_type='article' AND file_id=?",
        (previous.file_id,),
    ).fetchall() == [(1, "secondary")]
    assert (
        Launcher.read(
            tmp_path / "launchers/papers/paper1.pdf.taxonomy",
            library.catalog.settings["catalog_uuid"],
        ).article_id
        == 1
    )
    article.index_pdf_for_search.assert_called_once_with()
    article.edit.assert_called_once_with()


def test_check_new_retries_backup_without_new_files(
    library: Library, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    stage(library, tmp_path)
    backup = library.backup()
    original_upload = backup.upload
    monkeypatch.setattr(backup, "upload", Mock(side_effect=RuntimeError("offline")))
    with pytest.raises(RuntimeError, match="offline"):
        check.check_new()
    assert all(
        library.cache.staging_path(ref).exists() for ref in library.catalog.files()
    )
    assert (tmp_path / "paper1.pdf").exists()
    assert (tmp_path / "paper2.pdf").exists()
    monkeypatch.setattr(backup, "upload", original_upload)
    check.check_new()
    assert all(
        ref.version_id and library.catalog.backup(ref)
        for ref in library.catalog.files()
    )
    monkeypatch.setattr(backup, "upload", Mock(side_effect=AssertionError("reupload")))
    check.check_new()
    assert not list((library.cache.root / "checkpoints").glob("*"))


def test_check_new_retries_file_registered_during_upload(
    library: Library,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    stage(library, tmp_path, identities=(1,))
    backup = library.backup()
    original_upload = backup.upload
    late_path = tmp_path / "paper2.pdf"

    def upload(ref: FileRef, path: Path) -> dict[str, str]:
        stage(library, tmp_path, identities=(2,))
        return original_upload(ref, path)

    with monkeypatch.context() as patch:
        patch.setattr(backup, "upload", upload)
        check.check_new()
    late_ref = library.catalog.primary("article", 2)
    assert late_ref is not None and late_ref.version_id is None
    assert late_path.read_bytes() == b"PDF 2"
    assert library.cache.staging_path(late_ref).exists()
    assert not (tmp_path / "paper1.pdf").exists()
    output = capsys.readouterr().out
    assert "Deferred library intake cleanup for paper2.pdf" in output
    assert "Archiving 1 pending library file to S3 and Dropbox..." in output

    check.check_new()
    assert library.catalog.backup(late_ref) is not None
    assert not late_path.exists()
    assert not library.cache.staging_path(late_ref).exists()
    assert "(1/1) S3 upload:" in capsys.readouterr().out


def test_intake_cleanup_resumes_after_input_removed(
    library: Library, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    stage(library, tmp_path)
    library.archive_pending()
    original = Path.unlink

    def unlink(path: Path, **kwargs: object) -> None:
        if path.parent.name == "staging":
            raise OSError("interrupted cleanup")
        original(path, **kwargs)  # type: ignore[arg-type]

    with monkeypatch.context() as patch:
        patch.setattr(Path, "unlink", unlink)
        with pytest.raises(OSError, match="interrupted cleanup"):
            finish_intake(library, [tmp_path], tmp_path / "launchers")
    assert sum((tmp_path / f"paper{i}.pdf").exists() for i in (1, 2)) == 1
    assert all(
        library.cache.staging_path(ref).exists() for ref in library.catalog.files()
    )
    monkeypatch.setattr(
        library.backup(), "upload", Mock(side_effect=AssertionError("reupload"))
    )
    check.check_new()
    assert not list((library.cache.root / "staging").iterdir())


def test_cleanup_verifies_remote_and_cache_once_per_file(
    library: Library, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    stage(library, tmp_path)
    library.archive_pending()
    archive = Mock(wraps=library.archive)
    backup = Mock(wraps=library.backup())
    make_archive = Mock(return_value=archive)
    make_backup = Mock(return_value=backup)
    monkeypatch.setattr("taxonomy.library.service.make_archive", make_archive)
    monkeypatch.setattr("taxonomy.library.service.make_backup", make_backup)
    acquire = Mock(wraps=library.cache.acquire)
    monkeypatch.setattr(library.cache, "acquire", acquire)
    cleanup = Library(library.catalog, library.cache)

    finish_intake(cleanup, [tmp_path], tmp_path / "launchers")

    make_archive.assert_called_once_with()
    make_backup.assert_called_once_with()
    assert archive.stat.call_count == backup.stat.call_count == acquire.call_count == 2
    assert not list((cleanup.cache.root / "staging").iterdir())


@pytest.mark.parametrize(
    ("change", "error", "message"),
    [
        ("bytes", IntegrityError, "Content differs"),
        ("receipt", ConflictError, "Catalog file receipts changed"),
        ("association", ConflictError, "File association is missing"),
        ("launcher", FileNotFoundError, "paper1.pdf.taxonomy"),
    ],
)
def test_cleanup_rechecks_staging_after_retiring_input(
    library: Library,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    change: str,
    error: type[Exception],
    message: str,
) -> None:
    stage(library, tmp_path, identities=(1,))
    (ref,) = library.archive_pending()
    original = tmp_path / "paper1.pdf"
    staged = library.cache.staging_path(ref)
    launchers = tmp_path / "launchers"
    unlink_path = Path.unlink

    def unlink(path: Path, *, missing_ok: bool = False) -> None:
        unlink_path(path, missing_ok=missing_ok)
        if path != original:
            return
        match change:
            case "bytes":
                staged.chmod(0o644)
                staged.write_bytes(b"changed staging")
            case "receipt":
                old_receipt = library.catalog.backup(ref)
                assert old_receipt is not None
                receipt = {**old_receipt, "rev": "changed"}
                library.catalog.save_backup(ref, receipt)
                library.journal(ref, backup=receipt)
            case "association":
                library.catalog.connection.execute(
                    "DELETE FROM library_association WHERE file_id=?", (ref.file_id,)
                )
            case "launcher":
                unlink_path(launchers / "papers" / "paper1.pdf.taxonomy")

    monkeypatch.setattr(Path, "unlink", unlink)
    with pytest.raises(error, match=message):
        finish_intake(library, [tmp_path], launchers)
    assert not original.exists()
    assert staged.exists()
    assert library.cache.path(ref).read_bytes() == b"PDF 1"


def test_cleanup_preserves_changed_input_and_finishes_other_files(
    library: Library, tmp_path: Path
) -> None:
    stage(library, tmp_path)
    path = tmp_path / "paper1.pdf"
    path.write_bytes(b"edited after intake")
    check.check_new()
    assert path.read_bytes() == b"edited after intake"
    assert not (tmp_path / "paper2.pdf").exists()
    assert not list((library.cache.root / "staging").iterdir())


@pytest.mark.parametrize("failure", ["backup", "association", "launcher"])
def test_cleanup_preserves_unverified_input(
    library: Library, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, failure: str
) -> None:
    stage(library, tmp_path)
    library.archive_pending()
    path = tmp_path / "paper1.pdf"
    if failure == "backup":
        monkeypatch.setattr(
            library.backup(), "stat", Mock(side_effect=IntegrityError("wrong receipt"))
        )
    elif failure == "association":
        library.catalog.connection.execute(
            "DELETE FROM library_association WHERE owner_type='article' AND owner_id=1"
        )
    else:
        (tmp_path / "launchers/papers/paper1.pdf.taxonomy").unlink()
    if failure == "association":
        finish_intake(library, [tmp_path], tmp_path / "launchers")
    else:
        with pytest.raises((IntegrityError, FileNotFoundError)):
            finish_intake(library, [tmp_path], tmp_path / "launchers")
    assert path.exists()
    assert library.cache.staging_path(library.catalog.files()[0]).exists()


@pytest.mark.parametrize("folder", ["rec-staging", "rec-staging/campaign/papers"])
def test_check_new_cleans_registered_recommendations_without_prompting(
    library: Library, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, folder: str
) -> None:
    sources = tmp_path / folder
    sources.mkdir(parents=True)
    (tmp_path / "downloads").mkdir()
    stage(library, tmp_path, source_dir=sources)
    library.archive_pending()  # Backlog from a previous check_new().
    (sources / "paper2.pdf").write_bytes(b"changed")
    (sources / "pending.pdf").write_bytes(b"PDF 1")  # Same bytes, no journal entry.
    (tmp_path / "manual.pdf").write_bytes(b"manual")
    add = Mock()
    monkeypatch.setattr(check, "newcheck", real_newcheck)
    monkeypatch.setattr(check, "add_new_file", add)

    check.check_new()

    assert [call.args[0].name for call in add.call_args_list] == ["manual.pdf"]
    assert not (sources / "paper1.pdf").exists()
    assert (sources / "paper2.pdf").read_bytes() == b"changed"
    assert (sources / "pending.pdf").read_bytes() == b"PDF 1"
    assert not list((library.cache.root / "staging").iterdir())


def test_check_new_limits_nested_cleanup_to_real_recommendation_paths(
    library: Library, tmp_path: Path
) -> None:
    campaign = tmp_path / "rec-staging/campaign"
    campaign.mkdir(parents=True)
    stage(library, tmp_path, identities=(1,), source_dir=campaign)
    other = tmp_path / "other"
    campaign.rename(other)
    campaign.symlink_to(other, target_is_directory=True)
    stage(library, tmp_path, identities=(2,), source_dir=other)

    check.check_new()

    assert (other / "paper1.pdf").exists()
    assert (other / "paper2.pdf").exists()
    assert all(
        library.cache.staging_path(ref).exists() for ref in library.catalog.files()
    )


def test_unrelated_staged_originals_are_not_retired(
    library: Library, tmp_path: Path
) -> None:
    stage(library, tmp_path)
    library.archive_pending()
    finish_intake(library, [tmp_path / "other"], tmp_path / "launchers")
    assert (tmp_path / "paper1.pdf").exists()
    assert all(
        library.cache.staging_path(ref).exists() for ref in library.catalog.files()
    )


def test_item_file_intake_reusing_archived_bytes_needs_no_launcher_or_upload(
    library: Library, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "volume.pdf"
    path.write_bytes(b"volume")
    ref = library.stage(path)
    library.archive_file(ref, path)
    ref = library.stage(path)
    library.catalog.promote("item_file", 1, ref, expected=None, reason="intake")
    library.record_staging_owner(ref, "item_file", 1)
    library.journal(ref, original=str(path), owner="item_file", owner_id=1)
    monkeypatch.setattr(
        library.backup(), "upload", Mock(side_effect=AssertionError("reupload"))
    )
    check.check_new()
    assert not path.exists()
    assert not library.cache.staging_path(ref).exists()
    assert library.cache.path(ref).read_bytes() == b"volume"
    assert library.cache.status()["entries"][0][2] > 0  # Newly used in the LRU.


def test_newcheck_skips_registered_input_but_not_changed_bytes(
    library: Library, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    stage(library, tmp_path)
    registered: dict[Path, set[tuple[str, int]]] = {}
    for ref, paths in intake_sources(library, [tmp_path]).items():
        for path in paths:
            registered[path] = {(ref.sha256, ref.size_bytes)}
    registered[tmp_path / "paper1.pdf"].add(("0" * 64, 0))
    # Exercise the real newcheck; the fixture mocks it for orchestration tests.
    (tmp_path / "paper2.pdf").write_bytes(b"a replacement")
    add = Mock()
    monkeypatch.setattr(check, "add_new_file", add)
    real_newcheck(registered=registered)
    assert [call.args[0].name for call in add.call_args_list] == ["paper2.pdf"]


def test_metadata_only_intake_and_old_checkpoint_requests_do_not_upload(
    library: Library, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    stage(library, tmp_path)
    check.check_new()
    # A request left by an older version must not trigger a metadata upload.
    marker = library.cache.root / "checkpoint-needed.json"
    marker.write_text('"old request"')
    assert library.archive is not None
    monkeypatch.setattr(
        library.archive, "upload", Mock(side_effect=AssertionError("metadata upload"))
    )
    monkeypatch.setattr(
        library.backup(), "upload", Mock(side_effect=AssertionError("metadata upload"))
    )

    def intake(**kwargs: object) -> None:
        library.catalog.bind(2, PDFReference(library.catalog.files()[0], 1, 1), "range")
        raise KeyboardInterrupt

    monkeypatch.setattr(check, "newcheck", intake)
    with pytest.raises(KeyboardInterrupt):
        check.check_new()
    monkeypatch.setattr(check, "newcheck", Mock())
    check.check_new()
    assert library.catalog.backing(2) is not None
    assert marker.read_text() == '"old request"'
    assert not list((library.cache.root / "checkpoints").glob("*"))


def test_cleanup_does_not_read_migration_history(
    library: Library, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    stage(library, tmp_path)
    library.archive_pending()
    directory = library.cache.root / "operations"
    directory.mkdir()
    for ref in library.catalog.files():
        (directory / f"migration-article-{ref.file_id}-{ref.sha256}.json").write_text(
            json.dumps({"kind": "promote", "state": "complete"})
        )
    read_text = Path.read_text
    library.organize_operations()  # The one-time legacy classification may read history.

    def read(path: Path, *args: object, **kwargs: object) -> str:
        assert not path.name.startswith("migration-"), "Cleanup read migration history"
        return read_text(path, *args, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(Path, "read_text", read)
    check.check_new()
    assert not (tmp_path / "paper1.pdf").exists()
    assert not (tmp_path / "paper2.pdf").exists()
    assert not list((library.cache.root / "staging").iterdir())


def test_cleanup_still_blocks_an_edit_whose_work_copy_failed(
    library: Library, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    stage(library, tmp_path)
    library.archive_pending()
    ref = library.catalog.primary("article", 1)
    assert ref is not None
    monkeypatch.setattr(library, "export", Mock(side_effect=RuntimeError("disk")))
    with pytest.raises(RuntimeError, match="disk"):
        library.work_copy(ref, owner="article", owner_id=1, reason="annotations")
    finish_intake(library, [tmp_path], tmp_path / "launchers")
    assert (tmp_path / "paper1.pdf").exists()
    assert library.cache.staging_path(ref).exists()
    assert not (tmp_path / "paper2.pdf").exists()
    # Existing UUID-named edit records need no index or format migration.
    operation, data = library.operation_records(edits_only=True)[0]
    data["state"] = "complete"
    operation.write_text(json.dumps(data))
    finish_intake(library, [tmp_path], tmp_path / "launchers")
    assert not (tmp_path / "paper1.pdf").exists()


def test_edit_lookup_filters_in_memory_migration_records(
    library: Library, tmp_path: Path
) -> None:
    directory = library.cache.root / "operations"
    directory.mkdir(parents=True)
    for name, kind in (("migration-article-1", "promote"), ("old-uuid", "edit")):
        (directory / f"{name}.json").write_text(
            json.dumps({"kind": kind, "state": "pending"})
        )
    with library.migration_operations():
        records = library.operation_records(edits_only=True)
        assert (
            [(path.name, data["kind"]) for path, data in records]
            == [("old-uuid.json", "edit")]
        )


def test_check_new_defaults_to_fast_lint_and_restores_shell_settings(
    library: Library, monkeypatch: pytest.MonkeyPatch
) -> None:
    article = Article.virtual(name="A.pdf", kind=ArticleKind.electronic)
    monkeypatch.setattr(Article, "check_renderable", lambda self: ())
    monkeypatch.setattr(Article, "check_all_fields", lambda self, cfg: ())
    monkeypatch.setattr("taxonomy.db.models.lint.is_network_available", lambda: True)
    monkeypatch.setattr(
        "taxonomy.config.get_available_lint_resources", lambda: {"slow", "network"}
    )
    local = Mock(return_value=[])
    network = Mock(return_value=[])
    slow = Mock(return_value=[])
    monkeypatch.setattr(lint.check_path, "linter", local)
    monkeypatch.setattr(lint.infer_pmid, "linter", network)
    monkeypatch.setattr(lint.infer_pmc, "linter", network)
    monkeypatch.setattr(lint.find_jstor, "linter", slow)
    monkeypatch.setattr(
        lint.LINT,
        "linters",
        [lint.check_path, lint.infer_pmid, lint.infer_pmc, lint.find_jstor],
    )

    def intake(**kwargs: object) -> None:
        if not kwargs.get("downloads_folder"):
            article.format()
            article.edit_until_clean()

    monkeypatch.setattr(check, "newcheck", intake)
    check.check_new()
    local.assert_called()
    network.assert_not_called()
    slow.assert_not_called()

    article.format()
    network.assert_called()
    slow.assert_called()

    network.reset_mock()
    slow.reset_mock()
    check.check_new(fast=False)
    network.assert_called()
    slow.assert_called()


def test_intake_line_profile(
    library: Library,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    tmp_path: Path,
) -> None:
    pytest.importorskip("line_profiler")
    monkeypatch.setattr("tempfile.tempdir", str(tmp_path))

    check.check_new(profile=True)
    (report,) = tmp_path.glob("check-new-*.txt")
    assert str(report) in capsys.readouterr().out
    content = report.read_text()
    assert "Function: _check_new_files" in content
    assert "Line #" in content
