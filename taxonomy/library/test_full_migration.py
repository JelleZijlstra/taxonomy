"""Bulk migration recovery and Dropbox copying, with no live services or database."""

import fcntl
import json
from collections import Counter
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import Mock

import pytest
from dropbox import files
from dropbox.exceptions import ApiError

from taxonomy.apis.library_dropbox import DropboxBackup, content_hash

from .cache import Cache
from .catalog import Catalog
from .migration import apply_manifest
from .references import ConflictError, FileRef, IntegrityError
from .service import Library
from .test_library import FakeArchive, FakeBackup, make_manifest, reference
from .test_library import catalog as catalog


def manifest_for(catalog: Catalog, tmp_path: Path, count: int = 3) -> dict[str, Any]:
    rows = []
    for identity in range(1, count + 1):
        name = f"paper-{identity}.pdf"
        catalog.connection.execute(
            "INSERT OR REPLACE INTO article(id,name,path) VALUES(?,?,'papers')",
            (identity, name),
        )
        source = tmp_path / name
        source.write_bytes(f"document {identity}".encode())
        row = make_manifest(source)["files"][0]
        row.update(
            id=identity,
            name=name,
            launcher=f"papers/{name}.taxonomy",
            mtime_ns=source.stat().st_mtime_ns,
        )
        row["owner_state"]["name"] = name
        rows.append(row)
    catalog.connection.commit()
    return {"format": "taxonomy-library-manifest", "version": 2, "files": rows}


def run(library: Library, manifest: dict[str, Any], tmp_path: Path) -> None:
    apply_manifest(
        library,
        manifest,
        tmp_path / "launchers",
        full=True,
        upload=True,
        max_files=1,
        max_bytes=1,
        freeze_ranges=lambda _: None,
    )


def test_full_resume_skips_completed_files_and_s3_stage(
    catalog: Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    manifest = manifest_for(catalog, tmp_path)
    archive, backup = FakeArchive(), FakeBackup()
    library = Library(
        catalog,
        Cache(tmp_path / "state", min_free_bytes=0),
        archive=archive,
        backup=backup,
    )
    uploads: Counter[str] = Counter()
    original_upload = archive.upload

    def upload(ref: FileRef, path: Path) -> str:
        uploads[ref.sha256] += 1
        return original_upload(ref, path)

    monkeypatch.setattr(archive, "upload", upload)
    original_backup = backup.upload

    def fail_second(ref: FileRef, path: Path) -> dict[str, str]:
        if ref.sha256 == manifest["files"][1]["sha256"]:
            raise RuntimeError("interrupted")
        return original_backup(ref, path)

    monkeypatch.setattr(backup, "upload", fail_second)
    with pytest.raises(RuntimeError, match="interrupted"):
        run(library, manifest, tmp_path)
    first = manifest["files"][0]["sha256"]
    assert (
        json.loads((library.cache.root / "jobs" / f"{first}.json").read_text())["state"]
        == "complete"
    )
    assert catalog.primary("article", 2) is None
    monkeypatch.setattr(backup, "upload", original_backup)
    # A fresh process has no in-memory progress to rely on.
    fresh = Library(catalog, library.cache, archive=archive, backup=backup)
    run(fresh, manifest, tmp_path)
    assert [uploads[row["sha256"]] for row in manifest["files"]] == [1, 1, 1]
    assert len(list((library.cache.root / "operations").glob("*.json"))) == 3
    assert (
        catalog.connection.execute("SELECT count(*) FROM library_history").fetchone()[0]
        == 3
    )
    before = uploads.copy()
    run(fresh, manifest, tmp_path)
    assert uploads == before
    assert all(Path(row["source"]).exists() for row in manifest["files"])


@pytest.mark.parametrize("failure", ["finish_operation", "finish_migration"])
def test_resume_after_association_does_not_duplicate_operations(
    catalog: Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, failure: str
) -> None:
    manifest = manifest_for(catalog, tmp_path, 1)
    archive, backup = FakeArchive(), FakeBackup()
    library = Library(
        catalog,
        Cache(tmp_path / "state", min_free_bytes=0),
        archive=archive,
        backup=backup,
    )
    with monkeypatch.context() as patcher:
        patcher.setattr(library, failure, Mock(side_effect=RuntimeError("interrupted")))
        with pytest.raises(RuntimeError):
            run(library, manifest, tmp_path)
    assert catalog.primary("article", 1) is not None
    payload = manifest["files"][0]["sha256"]
    archive_upload, backup_upload = archive.upload, backup.upload

    def guarded_archive(ref: FileRef, path: Path) -> str:
        assert ref.sha256 != payload
        return archive_upload(ref, path)

    def guarded_backup(ref: FileRef, path: Path) -> dict[str, str]:
        assert ref.sha256 != payload
        return backup_upload(ref, path)

    monkeypatch.setattr(archive, "upload", guarded_archive)
    monkeypatch.setattr(backup, "upload", guarded_backup)
    run(
        Library(catalog, library.cache, archive=archive, backup=backup),
        manifest,
        tmp_path,
    )
    assert len(list((library.cache.root / "operations").glob("*.json"))) == 1
    assert (
        catalog.connection.execute("SELECT count(*) FROM library_history").fetchone()[0]
        == 1
    )


def test_full_guards_changed_sources_and_concurrent_run(
    catalog: Catalog, tmp_path: Path
) -> None:
    manifest = manifest_for(catalog, tmp_path, 1)
    library = Library(
        catalog,
        Cache(tmp_path / "state", min_free_bytes=0),
        archive=FakeArchive(),
        backup=FakeBackup(),
    )
    source = Path(manifest["files"][0]["source"])
    source.write_bytes(b"changed")
    with pytest.raises(ConflictError, match="Source changed"):
        run(library, manifest, tmp_path)
    assert not library.cache.root.exists()
    manifest = manifest_for(catalog, tmp_path, 1)
    library.cache.root.mkdir()
    with (library.cache.root / "migration.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with pytest.raises(ConflictError, match="Another migration"):
            run(library, manifest, tmp_path)
    assert catalog.files() == []


def test_historical_completion_resumes_without_checkpoint_file(
    catalog: Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    manifest = manifest_for(catalog, tmp_path, 1)
    archive, backup = FakeArchive(), FakeBackup()
    library = Library(
        catalog,
        Cache(tmp_path / "state", min_free_bytes=0),
        archive=archive,
        backup=backup,
    )
    run(library, manifest, tmp_path)
    path = library.cache.root / "jobs" / f"{manifest['files'][0]['sha256']}.json"
    job = json.loads(path.read_text())
    job.pop("catalog_uuid")
    job["state"] = "checkpoint_verified"
    job["checkpoint"] = {"catalog_uuid": catalog.settings["catalog_uuid"]}
    path.write_text(json.dumps(job))
    monkeypatch.setattr(archive, "upload", Mock(side_effect=AssertionError("upload")))
    monkeypatch.setattr(backup, "upload", Mock(side_effect=AssertionError("upload")))
    run(library, manifest, tmp_path)
    from .migration import retirement_eligible

    ref = catalog.primary("article", 1)
    assert ref is not None
    assert retirement_eligible(library, ref, Path(manifest["files"][0]["source"]))
    assert not (library.cache.root / "checkpoints").exists()


def test_clients_reused_for_files(
    catalog: Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from . import service

    manifest = manifest_for(catalog, tmp_path, 2)
    archive, backup = Mock(return_value=FakeArchive()), Mock(return_value=FakeBackup())
    monkeypatch.setattr(service, "make_archive", archive)
    monkeypatch.setattr(service, "make_backup", backup)
    run(
        Library(catalog, Cache(tmp_path / "state", min_free_bytes=0)),
        manifest,
        tmp_path,
    )
    archive.assert_called_once_with(write=True)
    backup.assert_called_once_with()


def missing() -> ApiError:
    return ApiError(
        "request", files.GetMetadataError.path(files.LookupError.not_found), None, None
    )


@pytest.mark.parametrize("source_state", ["matching", "missing", "stale", "outside"])
def test_dropbox_server_copy_or_upload_fallback(
    tmp_path: Path, source_state: str
) -> None:
    root = tmp_path / "Dropbox"
    root.mkdir()
    source = (tmp_path if source_state == "outside" else root) / "file.pdf"
    source.write_bytes(b"document")
    ref = reference(b"document")
    meta = SimpleNamespace(
        id="id:copy", rev="rev", size=8, content_hash=content_hash(source)
    )
    original = SimpleNamespace(id="id:original", size=8, content_hash=meta.content_hash)
    if source_state == "stale":
        original.content_hash = "wrong"
    app, full = Mock(), Mock()
    app.files_get_metadata.side_effect = [missing(), meta]
    app.files_upload.return_value = meta
    full.files_get_metadata.return_value = original
    if source_state == "missing":
        full.files_get_metadata.side_effect = missing()
    full.files_copy_v2.return_value = SimpleNamespace(metadata=meta)
    receipt = DropboxBackup(app, copy_client=full, source_root=root).upload(ref, source)
    assert receipt["content_hash"] == meta.content_hash
    if source_state == "matching":
        full.files_copy_v2.assert_called_once_with(
            "id:original",
            "/Apps/Hesperomys Library Backup/" + ref.key,
            autorename=False,
        )
        app.files_upload.assert_not_called()
        assert app.files_get_metadata.call_count == 2
    else:
        full.files_copy_v2.assert_not_called()
        app.files_upload.assert_called_once()
    assert source.read_bytes() == b"document"


def test_dropbox_adopts_existing_destination_and_rejects_bad_copy(
    tmp_path: Path,
) -> None:
    source = tmp_path / "file.pdf"
    source.write_bytes(b"document")
    ref = reference(b"document")
    meta = SimpleNamespace(
        id="id", rev="rev", size=8, content_hash=content_hash(source)
    )
    app, full = Mock(), Mock()
    app.files_get_metadata.return_value = meta
    backup = DropboxBackup(app, copy_client=full, source_root=tmp_path)
    assert backup.upload(ref, source)["id"] == "id"
    app.files_upload.assert_not_called()
    full.files_copy_v2.assert_not_called()
    app.files_get_metadata.side_effect = [missing()]
    full.files_get_metadata.return_value = meta
    full.files_copy_v2.return_value = SimpleNamespace(
        metadata=SimpleNamespace(size=8, content_hash="wrong")
    )
    with pytest.raises(IntegrityError, match="content differs"):
        backup.upload(ref, source)
    app.files_upload.assert_not_called()


def test_unchanged_intent_is_not_reloaded_for_every_journal(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cache = Cache(tmp_path / "state", min_free_bytes=0)
    source = tmp_path / "file.pdf"
    source.write_bytes(b"PDF")
    cache.register_source(reference(b"PDF"), source)
    original = json.loads
    loads = Mock(wraps=original)
    monkeypatch.setattr(json, "loads", loads)
    with cache.locked():
        pass
    with cache.locked():
        pass
    loads.assert_not_called()
    intent = cache.root / "intent.json"
    data = original(intent.read_text())
    data["source"] = [[reference(b"PDF").sha256, str(tmp_path / "replacement.pdf")]]
    intent.write_text(json.dumps(data))
    with cache.locked() as db:
        assert db.execute("SELECT path FROM source").fetchone() == (
            str(tmp_path / "replacement.pdf"),
        )
    loads.assert_called_once()


def test_migration_credentials_must_match_backup_account(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from . import service

    normal, temporary = tmp_path / "normal.json", tmp_path / "temporary.json"
    normal.write_text(json.dumps({"account_id": "owner"}))
    temporary.write_text(json.dumps({"account_id": "someone-else"}))
    monkeypatch.setattr(
        "taxonomy.library.service.config.get_options",
        lambda: SimpleNamespace(library_dropbox_credentials=normal),
    )
    client = Mock(side_effect=AssertionError("must reject before connecting"))
    monkeypatch.setattr(service, "dropbox_client", client)
    with pytest.raises(ValueError, match="different Dropbox account"):
        service.make_copy_backup(temporary, tmp_path)
    client.assert_not_called()


def test_copy_conflict_adopts_matching_destination(tmp_path: Path) -> None:
    source = tmp_path / "file.pdf"
    source.write_bytes(b"document")
    ref = reference(b"document")
    meta = SimpleNamespace(
        id="id", rev="rev", size=8, content_hash=content_hash(source)
    )
    app, full = Mock(), Mock()
    app.files_get_metadata.side_effect = [missing(), meta]
    full.files_get_metadata.return_value = meta
    full.files_copy_v2.side_effect = ApiError(
        "request",
        files.RelocationError.to(
            files.WriteError.conflict(files.WriteConflictError.file)
        ),
        None,
        None,
    )
    backup = DropboxBackup(app, copy_client=full, source_root=tmp_path)
    assert backup.upload(ref, source)["rev"] == "rev"
    app.files_upload.assert_not_called()


def test_full_resume_repairs_launcher_but_rejects_changed_completed_source(
    catalog: Catalog, tmp_path: Path
) -> None:
    manifest = manifest_for(catalog, tmp_path, 1)
    library = Library(
        catalog,
        Cache(tmp_path / "state", min_free_bytes=0),
        archive=FakeArchive(),
        backup=FakeBackup(),
    )
    run(library, manifest, tmp_path)
    launcher = tmp_path / "launchers" / manifest["files"][0]["launcher"]
    launcher.unlink()
    run(library, manifest, tmp_path)
    assert launcher.exists()
    assert len(list((library.cache.root / "operations").glob("*.json"))) == 1
    Path(manifest["files"][0]["source"]).write_bytes(b"modified")
    with pytest.raises(ConflictError, match="Source changed"):
        run(library, manifest, tmp_path)


@pytest.mark.parametrize("wrong_account", [False, True])
def test_oauth_helper_only_reads_remote_metadata(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *, wrong_account: bool
) -> None:
    from scripts import authorize_dropbox_migration as helper

    output, existing = tmp_path / "migration.json", tmp_path / "existing.json"
    existing.write_text(json.dumps({"account_id": "owner"}))
    monkeypatch.setattr(
        "sys.argv", ["authorize", "--output", str(output), "--existing", str(existing)]
    )
    monkeypatch.setattr("builtins.input", lambda _: "app-key")
    monkeypatch.setattr(
        "scripts.authorize_dropbox_migration.getpass.getpass", lambda _: "code"
    )
    oauth = Mock()
    oauth.start.return_value = "https://example.test/authorize"
    oauth.finish.return_value = SimpleNamespace(
        refresh_token="test-refresh",  # noqa: S106
        account_id="owner",
        scope="account_info.read files.metadata.read files.content.write",
    )
    factory = Mock(return_value=oauth)
    monkeypatch.setattr(
        "scripts.authorize_dropbox_migration.dropbox.DropboxOAuth2FlowNoRedirect",
        factory,
    )
    client = Mock()
    client.__enter__ = Mock(return_value=client)
    client.__exit__ = Mock(return_value=False)
    client.users_get_current_account.return_value = SimpleNamespace(
        account_id="other" if wrong_account else "owner"
    )
    client.files_get_metadata.return_value = files.FolderMetadata(
        name="folder", id="id:folder"
    )
    monkeypatch.setattr(
        "scripts.authorize_dropbox_migration.dropbox.Dropbox", Mock(return_value=client)
    )
    if wrong_account:
        with pytest.raises(ValueError, match="Account differs"):
            helper.main()
        assert not output.exists()
    else:
        helper.main()
        assert output.stat().st_mode & 0o777 == 0o600
        assert json.loads(output.read_text())["account_id"] == "owner"
        assert client.files_get_metadata.call_count == 3
        assert factory.call_args.kwargs["use_pkce"] is True
    client.files_upload.assert_not_called()
    client.files_copy_v2.assert_not_called()
