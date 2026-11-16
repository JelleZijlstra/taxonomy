"""Dropbox batch queue/recovery tests using only fake remote objects."""

import hashlib
import json
import threading
from collections import Counter
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import Mock

import pytest
from dropbox import async_
from dropbox.exceptions import ApiError

from taxonomy.apis.library_dropbox import DropboxBackup

from . import copy_batches, transfers
from .cache import Cache
from .catalog import Catalog
from .cli import parser
from .migration import apply_manifest
from .references import ConflictError, FileRef, IntegrityError
from .service import Archive, Library
from .test_full_migration import manifest_for, missing
from .test_library import FakeArchive
from .test_library import catalog as catalog


def metadata(data: bytes, key: str) -> SimpleNamespace:
    blocks = b"".join(
        hashlib.sha256(data[i : i + 4 * 1024**2]).digest()
        for i in range(0, len(data), 4 * 1024**2)
    )
    return SimpleNamespace(
        id="id:" + key,
        rev=key,
        size=len(data),
        content_hash=hashlib.sha256(blocks).hexdigest(),
    )


def completed(entries: list[Any]) -> Any:
    return SimpleNamespace(
        is_async_job_id=lambda: False,
        is_in_progress=lambda: False,
        is_complete=lambda: True,
        get_complete=lambda: SimpleNamespace(entries=entries),
    )


class Remote:
    def __init__(self, root: Path, manifest: dict[str, Any]) -> None:
        self.root = root
        self.sources = {
            "/" + row["name"]: metadata(Path(row["source"]).read_bytes(), row["name"])
            for row in manifest["files"]
        }
        self.objects: dict[str, Any] = {}
        self.batches: list[list[Any]] = []
        self.jobs: dict[str, list[Any]] = {}
        self.writes: Counter[str] = Counter()
        self.polls = 0
        self.async_jobs = False
        self.hold = False
        self.expired = False
        self.fail_sources: set[str] = set()
        self.lose_response = False
        self.gates: list[Any] = []

    def get(self, path: str) -> Any:
        if path.startswith("rev:"):
            return self.objects[path[4:]]
        if path in self.sources:
            return self.sources[path]
        if path in self.objects:
            return self.objects[path]
        raise missing()

    def copy(self, source_id: str, destination: str) -> Any:
        target = destination.removeprefix("/Apps/Hesperomys Library Backup")
        if source_id in self.fail_sources:
            return SimpleNamespace(
                is_success=lambda: False,
                is_failure=lambda: True,
                get_failure=lambda: "source unavailable",
            )
        if target not in self.objects:
            original = next(
                value for value in self.sources.values() if value.id == source_id
            )
            self.objects[target] = SimpleNamespace(
                id="id:" + target,
                rev=target,
                size=original.size,
                content_hash=original.content_hash,
            )
            self.writes[target] += 1
        meta = self.objects[target]
        return SimpleNamespace(is_success=lambda: True, get_success=lambda: meta)

    def factory(self) -> DropboxBackup:
        app, full = Mock(), Mock()
        backend = DropboxBackup(app, copy_client=full, source_root=self.root)
        app.files_get_metadata.side_effect = self.get
        full.files_get_metadata.side_effect = self.get

        def batch(entries: list[Any], *, autorename: bool) -> Any:
            assert not autorename
            self.gates.append(backend.write_lock)
            assert isinstance(backend.write_lock, type(threading.Lock()))
            assert backend.write_lock.locked()
            self.batches.append(entries)
            if self.async_jobs:
                job_id = f"job-{len(self.batches)}"
                self.jobs[job_id] = entries
                if self.lose_response:
                    self.lose_response = False
                    raise RuntimeError("lost batch launch response")
                return SimpleNamespace(
                    is_async_job_id=lambda: True, get_async_job_id=lambda: job_id
                )
            result = completed(
                [self.copy(entry.from_path, entry.to_path) for entry in entries]
            )
            if self.lose_response:
                self.lose_response = False
                raise RuntimeError("lost batch launch response")
            return result

        def poll(job_id: str) -> Any:
            self.polls += 1
            if self.expired:
                raise ApiError(
                    "request", async_.PollError.invalid_async_job_id, None, None
                )
            if self.hold:
                return SimpleNamespace(is_in_progress=lambda: True)
            return completed(
                [
                    self.copy(entry.from_path, entry.to_path)
                    for entry in self.jobs[job_id]
                ]
            )

        def upload(data: bytes, target: str, **kwargs: Any) -> Any:
            assert kwargs["autorename"] is False and kwargs["strict_conflict"] is True
            if target not in self.objects:
                self.objects[target] = metadata(data, target)
                self.writes[target] += 1
            return self.objects[target]

        app.files_upload.side_effect = upload
        full.files_copy_batch_v2.side_effect = batch
        full.files_copy_batch_check_v2.side_effect = poll
        full.files_copy_v2.side_effect = (
            lambda source, target, **kwargs: SimpleNamespace(
                metadata=self.copy(source, target).get_success()
            )
        )
        return backend


@pytest.fixture(autouse=True)
def quick_poll(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(copy_batches, "POLL_INTERVAL", 0.001)


def library_for(
    catalog: Catalog, root: Path, remote: Remote, archive: Archive | None = None
) -> Library:
    return Library(
        catalog,
        Cache(root / "state", min_free_bytes=0),
        archive=archive or FakeArchive(),
        backup_factory=remote.factory,
    )


def run(
    library: Library, manifest: dict[str, Any], root: Path, *, size: int = 5
) -> None:
    apply_manifest(
        library,
        manifest,
        root / "launchers",
        full=True,
        upload=True,
        workers=2,
        dropbox_batch_size=size,
        freeze_ranges=lambda _: None,
    )


@pytest.mark.parametrize("asynchronous", [False, True])
def test_batches_exceed_worker_count_and_flush_tail(
    catalog: Catalog,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    asynchronous: bool,
) -> None:
    manifest = manifest_for(catalog, tmp_path, 12)
    remote = Remote(tmp_path, manifest)
    remote.async_jobs = asynchronous
    library = library_for(catalog, tmp_path, remote)
    coordinator = threading.get_ident()
    sql_threads: set[int] = set()
    catalog.connection.set_trace_callback(
        lambda _: sql_threads.add(threading.get_ident())
    )
    journal = library.journal

    def checked_journal(ref: FileRef, **updates: Any) -> dict[str, object]:
        assert threading.get_ident() == coordinator
        return journal(ref, **updates)

    monkeypatch.setattr(library, "journal", checked_journal)
    run(library, manifest, tmp_path)
    assert [len(batch) for batch in remote.batches] == [5, 5, 2]
    assert sql_threads == {coordinator}
    assert all(value == 1 for value in remote.writes.values())
    assert all(catalog.primary("article", i) for i in range(1, 13))
    journals = list((library.cache.root / "dropbox-batches").glob("*.json"))
    assert len(journals) == 3
    assert all(json.loads(path.read_text())["state"] == "finished" for path in journals)
    run(library, manifest, tmp_path)
    assert len(remote.batches) == 3


def test_queue_backpressure_and_saved_async_job_resume(
    catalog: Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    manifest = manifest_for(catalog, tmp_path, 30)
    remote = Remote(tmp_path, manifest)
    remote.async_jobs = remote.hold = True
    library = library_for(catalog, tmp_path, remote)
    # Hold the remote job until the bounded queue fills, then interrupt polling.
    original_call = copy_batches.CopyBatches._call
    queue_full = threading.Event()

    def call(batch: copy_batches.CopyBatches, method: str, *args: Any) -> Any:
        if method == "poll_copy_batch" and queue_full.is_set():
            raise KeyboardInterrupt
        return original_call(batch, method, *args)

    monkeypatch.setattr(copy_batches.CopyBatches, "_call", call)
    prepared = 0
    begin = library.begin_operation

    def prepare(*args: Any, **kwargs: Any) -> Path:
        nonlocal prepared
        prepared += 1
        assert prepared <= 12  # 2 workers + 2 batches of 5.
        if prepared == 12:
            queue_full.set()
        return begin(*args, **kwargs)

    monkeypatch.setattr(library, "begin_operation", prepare)
    with pytest.raises(KeyboardInterrupt):
        run(library, manifest, tmp_path)
    assert prepared == 12 and len(remote.batches) == 1
    batch = json.loads(
        next((library.cache.root / "dropbox-batches").glob("*.json")).read_text()
    )
    assert batch["state"] == "submitted" and batch["job_id"] == "job-1"
    monkeypatch.setattr(copy_batches.CopyBatches, "_call", original_call)
    remote.hold = False
    fresh = library_for(catalog, tmp_path, remote, library.writer())
    run(fresh, manifest, tmp_path)
    assert all(value == 1 for value in remote.writes.values())
    assert all(catalog.primary("article", i) for i in range(1, 31))


@pytest.mark.parametrize("failure", ["lost_response", "partial", "receipt_commit"])
def test_partial_success_and_crash_resume(
    catalog: Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, failure: str
) -> None:
    manifest = manifest_for(catalog, tmp_path, 5)
    remote = Remote(tmp_path, manifest)
    library = library_for(catalog, tmp_path, remote)
    if failure == "lost_response":
        remote.lose_response = True
    elif failure == "partial":
        remote.fail_sources.add("id:paper-2.pdf")

    with monkeypatch.context() as patch:
        if failure == "receipt_commit":
            patch.setattr(
                catalog,
                "save_backup",
                Mock(side_effect=RuntimeError("receipt commit failed")),
            )
        with pytest.raises((RuntimeError, IntegrityError)):
            run(library, manifest, tmp_path)
    assert not list((library.cache.root / "checkpoints").glob("*.json"))
    if failure == "partial":
        assert sum(catalog.backup(ref) is not None for ref in catalog.files()) == 4
    remote.fail_sources.clear()
    fresh = library_for(catalog, tmp_path, remote, library.writer())
    run(fresh, manifest, tmp_path)
    assert all(value == 1 for value in remote.writes.values())
    assert all(catalog.primary("article", i) for i in range(1, 6))
    assert catalog.connection.execute(
        "SELECT count(*) FROM library_history"
    ).fetchone() == (5,)


def test_upload_fallback_and_existing_receipts(
    catalog: Catalog, tmp_path: Path
) -> None:
    manifest = manifest_for(catalog, tmp_path, 7)
    remote = Remote(tmp_path, manifest)
    del remote.sources["/paper-3.pdf"]
    remote.sources["/paper-4.pdf"].content_hash = "stale"
    library = library_for(catalog, tmp_path, remote)
    # Simulate files archived by the current per-file implementation.
    for row in manifest["files"][:2]:
        library.archive_file(
            FileRef(row["sha256"], row["size_bytes"]), Path(row["source"])
        )
    run(library, manifest, tmp_path)
    assert sum(len(batch) for batch in remote.batches) == 3
    assert all(value == 1 for value in remote.writes.values())
    assert all(catalog.primary("article", i) for i in range(1, 8))


def test_batch_cli_defaults_and_validation(catalog: Catalog, tmp_path: Path) -> None:
    assert parser().parse_args(["migrate", "manifest.json"]).dropbox_batch_size == 20
    manifest = manifest_for(catalog, tmp_path, 1)
    library = library_for(catalog, tmp_path, Remote(tmp_path, manifest))
    with pytest.raises(ValueError, match="batch size"):
        run(library, manifest, tmp_path, size=0)
    assert not library.cache.root.exists()


def test_age_flush_with_workers_busy_on_s3(
    catalog: Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    manifest = manifest_for(catalog, tmp_path, 8)
    remote = Remote(tmp_path, manifest)
    library = library_for(catalog, tmp_path, remote)
    monkeypatch.setattr(transfers, "BATCH_FLUSH_SECONDS", 0.01)
    first_batch = threading.Event()
    original_start = DropboxBackup.start_copy_batch

    def start(backend: DropboxBackup, requests: Any) -> Any:
        result = original_start(backend, requests)
        first_batch.set()
        return result

    monkeypatch.setattr(DropboxBackup, "start_copy_batch", start)
    archive = library.writer()
    upload = archive.upload
    slow = {row["sha256"] for row in manifest["files"][2:]}

    def slow_upload(ref: FileRef, path: Path) -> str:
        if ref.sha256 in slow:
            assert first_batch.wait(timeout=10)
        return upload(ref, path)

    monkeypatch.setattr(archive, "upload", slow_upload)
    run(library, manifest, tmp_path)
    assert 1 <= len(remote.batches[0]) <= 2
    assert all(catalog.primary("article", i) for i in range(1, 9))


@pytest.mark.parametrize("recovery", ["poll", "expired", "lost_id"])
def test_async_recovery_with_missing_destinations(
    catalog: Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, recovery: str
) -> None:
    manifest = manifest_for(catalog, tmp_path, 5)
    remote = Remote(tmp_path, manifest)
    remote.async_jobs = remote.hold = True
    remote.lose_response = recovery == "lost_id"
    library = library_for(catalog, tmp_path, remote)
    with monkeypatch.context() as patch:
        patch.setattr(copy_batches, "MAX_WAIT", 0)
        with pytest.raises((TimeoutError, RuntimeError)):
            run(library, manifest, tmp_path)
    assert len(remote.jobs) == len(remote.batches) == 1
    # Some objects may have appeared while the client was down.
    entry = remote.jobs["job-1"][0]
    remote.copy(entry.from_path, entry.to_path)
    remote.expired = recovery == "expired"
    remote.hold = False
    remote.async_jobs = False
    fresh = library_for(catalog, tmp_path, remote, library.writer())
    run(fresh, manifest, tmp_path)
    assert all(catalog.primary("article", i) for i in range(1, 6))
    assert all(count == 1 for count in remote.writes.values())
    if recovery == "poll":
        assert len(remote.batches) == 1
    else:
        assert len(remote.batches[-1]) == 4
    # A late unknown job completing must not replace any destination.
    for entry in remote.jobs["job-1"]:
        remote.copy(entry.from_path, entry.to_path)
    assert all(count == 1 for count in remote.writes.values())


@pytest.mark.parametrize("field", ["catalog_uuid", "backup_root"])
def test_recovery_rejects_changed_identity(
    catalog: Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, field: str
) -> None:
    manifest = manifest_for(catalog, tmp_path, 2)
    remote = Remote(tmp_path, manifest)
    remote.async_jobs = True
    library = library_for(catalog, tmp_path, remote)
    with monkeypatch.context() as patch:
        patch.setattr(copy_batches, "MAX_WAIT", 0)
        with pytest.raises(TimeoutError):
            run(library, manifest, tmp_path)
    path = next((library.cache.root / "dropbox-batches").glob("*.json"))
    data = json.loads(path.read_text())
    data[field] = "different"
    path.write_text(json.dumps(data))
    with pytest.raises(ConflictError, match="different catalog or destination"):
        run(
            library_for(catalog, tmp_path, remote, library.writer()), manifest, tmp_path
        )
    assert len(remote.batches) == 1 and remote.polls == 0


def test_batch_deduplicates_content(catalog: Catalog, tmp_path: Path) -> None:
    from .test_parallel_migration import duplicate_manifest

    manifest = duplicate_manifest(catalog, tmp_path)
    remote = Remote(tmp_path, manifest)
    library = library_for(catalog, tmp_path, remote)
    run(library, manifest, tmp_path)
    assert [len(batch) for batch in remote.batches] == [1]
    target = (
        "/objects/"
        + manifest["files"][0]["sha256"][:2]
        + "/"
        + manifest["files"][0]["sha256"]
    )
    assert remote.writes[target] == 1
    assert catalog.primary("article", 1) == catalog.primary("item_file", 1)


def test_corrupt_batch_destination_fails_closed(
    catalog: Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    manifest = manifest_for(catalog, tmp_path, 5)
    remote = Remote(tmp_path, manifest)
    copy = remote.copy

    def corrupted(source_id: str, destination: str) -> Any:
        entry = copy(source_id, destination)
        if source_id == "id:paper-2.pdf":
            entry.get_success().content_hash = "wrong"
        return entry

    monkeypatch.setattr(remote, "copy", corrupted)
    library = library_for(catalog, tmp_path, remote)
    with pytest.raises(IntegrityError, match="content differs"):
        run(library, manifest, tmp_path)
    assert catalog.primary("article", 2) is None
    assert sum(catalog.backup(ref) is not None for ref in catalog.files()) == 4
    assert not list((library.cache.root / "checkpoints").glob("*.json"))
    with pytest.raises(IntegrityError, match="content differs"):
        run(
            library_for(catalog, tmp_path, remote, library.writer()), manifest, tmp_path
        )
    assert catalog.primary("article", 2) is None
    assert all(value == 1 for value in remote.writes.values())
