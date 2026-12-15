"""Transport failures must not replay chunks or accept unverified destinations."""

import time
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import Mock

import pytest
from requests.exceptions import ConnectionError as RequestsConnectionError
from requests.exceptions import ReadTimeout, SSLError

from taxonomy.apis import library_dropbox
from taxonomy.apis.library_dropbox import CopyRequest, DropboxBackup, content_hash

from .catalog import Catalog
from .references import IntegrityError
from .test_copy_batches import Remote, completed, library_for, run
from .test_dropbox_concurrency import OwnedLock
from .test_full_migration import manifest_for, missing
from .test_library import catalog as catalog
from .test_library import reference


@pytest.fixture
def sleeps(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    delays: list[float] = []
    monkeypatch.setattr(
        library_dropbox,
        "time",
        SimpleNamespace(sleep=delays.append, strftime=time.strftime),
    )
    return delays


@pytest.mark.parametrize("error", [RequestsConnectionError, ReadTimeout])
def test_read_retry_is_bounded_and_visible(
    error: type[Exception], sleeps: list[float], capsys: pytest.CaptureFixture[str]
) -> None:
    client = Mock()
    client.files_get_metadata.side_effect = error("connection lost")
    backup = DropboxBackup(client)
    with pytest.raises(error):
        backup.stat({"rev": "r", "id": "i", "content_hash": "h"})
    assert client.files_get_metadata.call_count == 5
    assert sleeps == [2, 4, 8, 16]
    output = capsys.readouterr().err
    assert "retry 1/4 in 2s" in output and "retry 4/4 in 16s" in output


@pytest.mark.parametrize(
    "error",
    [
        SSLError("certificate"),
        IntegrityError("bad hash"),
        missing(),
        KeyboardInterrupt(),
    ],
)
def test_permanent_errors_and_interrupts_are_not_retried(
    error: BaseException, sleeps: list[float]
) -> None:
    client = Mock()
    client.files_get_metadata.side_effect = error
    with pytest.raises(type(error)):
        DropboxBackup(client).stat({"rev": "r"})
    client.files_get_metadata.assert_called_once()
    assert sleeps == []


@pytest.mark.parametrize("mode", ["copy", "upload", "start", "append", "finish"])
def test_lost_write_response_reconciles_or_restarts_session(
    tmp_path: Path, sleeps: list[float], mode: str
) -> None:
    path = tmp_path / "paper.pdf"
    path.write_bytes(b"0123456789abcdef")
    ref = reference(path.read_bytes())
    meta = SimpleNamespace(
        id="i", rev="r", size=ref.size_bytes, content_hash=content_hash(path)
    )
    app, full = Mock(), Mock()
    gate = OwnedLock()
    remote = False
    failed = False
    sessions: dict[str, bytes] = {}

    def metadata(target: str) -> Any:
        assert gate.owner is None
        if remote:
            return meta
        raise missing()

    def lose_response(stage: str) -> None:
        nonlocal failed
        if stage == mode and not failed:
            failed = True
            raise RequestsConnectionError("response lost after server accepted write")

    def write(data: bytes, target: str, **kwargs: Any) -> Any:
        nonlocal remote
        assert gate.owner is not None and not kwargs["autorename"]
        assert kwargs["strict_conflict"] and kwargs["mode"].is_add()
        assert not remote
        remote = True
        lose_response("upload")
        return meta

    def copy(*args: Any, **kwargs: Any) -> Any:
        nonlocal remote
        assert gate.owner is not None and not kwargs["autorename"]
        assert not remote
        remote = True
        lose_response("copy")
        return SimpleNamespace(metadata=meta)

    def start(data: bytes) -> Any:
        assert gate.owner is not None
        session_id = str(len(sessions))
        sessions[session_id] = data
        lose_response("start")
        return SimpleNamespace(session_id=session_id)

    def append(data: bytes, cursor: Any) -> None:
        assert gate.owner is not None
        assert cursor.offset == len(sessions[cursor.session_id])
        sessions[cursor.session_id] += data
        lose_response("append")

    def finish(data: bytes, cursor: Any, commit: Any) -> Any:
        nonlocal remote
        assert gate.owner is not None
        assert cursor.offset == len(sessions[cursor.session_id])
        assert sessions[cursor.session_id] + data == path.read_bytes()
        assert commit.mode.is_add() and commit.strict_conflict and not commit.autorename
        remote = True
        lose_response("finish")
        return meta

    app.files_get_metadata.side_effect = metadata
    app.files_upload.side_effect = write
    app.files_upload_session_start.side_effect = start
    app.files_upload_session_append_v2.side_effect = append
    app.files_upload_session_finish.side_effect = finish
    full.files_get_metadata.return_value = SimpleNamespace(**vars(meta))
    full.files_copy_v2.side_effect = copy
    backup = DropboxBackup(
        app,
        copy_client=full if mode == "copy" else None,
        source_root=tmp_path,
        write_lock=gate,
    )
    receipt = backup.upload(
        ref, path, part_size=4 if mode in {"start", "append", "finish"} else 100
    )
    assert receipt["content_hash"] == meta.content_hash and remote
    assert sleeps == [2] and gate.owner is None
    assert len(sessions) == (
        2 if mode in {"start", "append"} else 1 if mode == "finish" else 0
    )
    assert full.files_copy_v2.call_count == (1 if mode == "copy" else 0)
    app.files_download.assert_not_called()


@pytest.mark.parametrize("corrupt", [False, True])
def test_lost_batch_response_and_poll_retry_verify_destinations(
    tmp_path: Path, sleeps: list[float], *, corrupt: bool
) -> None:
    path = tmp_path / "paper.pdf"
    path.write_bytes(b"pdf")
    ref = reference(path.read_bytes())
    request = CopyRequest(ref, path, "id:source", content_hash(path))
    app, full = Mock(), Mock()
    gate = OwnedLock()
    meta = SimpleNamespace(
        id="i",
        rev="r",
        size=ref.size_bytes,
        content_hash="bad" if corrupt else request.content_hash,
    )
    launches = 0

    def launch(entries: list[Any], *, autorename: bool) -> Any:
        nonlocal launches
        assert gate.owner is not None and not autorename
        assert entries[0].to_path.endswith(ref.key)
        launches += 1
        if launches == 1:
            # The original job has already created its destination.
            app.files_get_metadata.return_value = meta
            raise RequestsConnectionError("lost accepted job ID")
        return SimpleNamespace(
            is_async_job_id=lambda: True, get_async_job_id=lambda: "job-2"
        )

    conflict = SimpleNamespace(
        is_success=lambda: False,
        is_failure=lambda: True,
        get_failure=lambda: "destination conflict",
    )
    full.files_copy_batch_v2.side_effect = launch
    full.files_copy_batch_check_v2.side_effect = [ReadTimeout(), completed([conflict])]
    backup = DropboxBackup(app, copy_client=full, write_lock=gate)
    job = backup.start_copy_batch([request])
    assert job == "job-2"
    errors = backup.poll_copy_batch(job, [request])
    assert errors == ["destination conflict"]
    if corrupt:
        with pytest.raises(IntegrityError):
            backup.verify_copy(request, errors[0])
    else:
        assert backup.verify_copy(request, errors[0])["rev"] == "r"
    assert sleeps == [2, 2]
    assert (
        [call.args for call in full.files_copy_batch_check_v2.call_args_list]
        == [(job,), (job,)]
    )


def test_exhausted_batch_retries_resume_without_reupload(
    catalog: Catalog,
    tmp_path: Path,
    sleeps: list[float],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    manifest = manifest_for(catalog, tmp_path, 2)
    remote = Remote(tmp_path, manifest)
    factory = remote.factory

    def broken_factory() -> DropboxBackup:
        backend = factory()
        launch = backend.copy_client.files_copy_batch_v2.side_effect

        def lost_response(*args: Any, **kwargs: Any) -> Any:
            launch(*args, **kwargs)
            raise RequestsConnectionError("lost batch response")

        backend.copy_client.files_copy_batch_v2.side_effect = lost_response
        return backend

    monkeypatch.setattr(remote, "factory", broken_factory)
    library = library_for(catalog, tmp_path, remote)
    upload = Mock(wraps=library.writer().upload)
    monkeypatch.setattr(library.writer(), "upload", upload)
    with pytest.raises(RequestsConnectionError):
        run(library, manifest, tmp_path, size=2)
    assert len(remote.objects) == 2 and len(remote.batches) == 5
    assert sleeps == [2, 4, 8, 16]
    source_uploads = [
        call for call in upload.call_args_list if call.args[0].namespace == "objects"
    ]
    assert len(source_uploads) == 2
    library.backup_factory = factory
    run(library, manifest, tmp_path, size=2)
    assert all(count == 1 for count in remote.writes.values())
    assert len(remote.batches) == 5  # Adopted the unknown job's copies on resume.
    assert [
        call for call in upload.call_args_list if call.args[0].namespace == "objects"
    ] == source_uploads
    for row in manifest["files"]:
        assert catalog.primary(row["owner"], row["id"]) is not None
