"""Parallel transfer recovery with fake providers and isolated local state."""

import json
import sqlite3
import threading
from collections import Counter
from contextlib import closing
from pathlib import Path
from typing import Any

import pytest

from . import catalog as catalog_module
from .cache import Cache
from .catalog import Catalog
from .cli import parser
from .migration import apply_manifest
from .references import ConflictError, FileRef, IntegrityError
from .service import Library
from .test_full_migration import manifest_for
from .test_library import FakeArchive, FakeBackup
from .test_library import catalog as catalog


def run(
    library: Library, manifest: dict[str, Any], tmp_path: Path, *, workers: int = 3
) -> None:
    apply_manifest(
        library,
        manifest,
        tmp_path / "launchers",
        full=True,
        upload=True,
        workers=workers,
        freeze_ranges=lambda _: None,
    )


def make_library(catalog: Catalog, tmp_path: Path) -> Library:
    return Library(
        catalog,
        Cache(tmp_path / "state", min_free_bytes=0),
        archive=FakeArchive(),
        backup=FakeBackup(),
    )


def test_overlapping_transfers_out_of_order_and_single_writer(
    catalog: Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    manifest = manifest_for(catalog, tmp_path)
    library = make_library(catalog, tmp_path)
    archive, backup = library.writer(), library.backup()
    first = manifest["files"][0]["sha256"]
    barrier = threading.Barrier(3)
    second_committed = threading.Event()
    coordinator = threading.get_ident()
    uploads: Counter[str] = Counter()
    upload = archive.upload

    def parallel_upload(ref: FileRef, path: Path) -> str:
        if ref.namespace == "objects":
            assert threading.get_ident() != coordinator
            uploads[ref.sha256] += 1
            barrier.wait(timeout=10)
            if ref.sha256 == first:
                assert second_committed.wait(timeout=10)
        return upload(ref, path)

    monkeypatch.setattr(archive, "upload", parallel_upload)
    # Every SQL statement and journal update must run on the coordinator.
    sql_threads = []
    catalog.connection.set_trace_callback(
        lambda _: sql_threads.append(threading.get_ident())
    )
    journal = library.journal

    def checked_journal(ref: FileRef, **updates: object) -> dict[str, object]:
        assert threading.get_ident() == coordinator
        return journal(ref, **updates)

    monkeypatch.setattr(library, "journal", checked_journal)
    finished = []
    finish = library.finish_operation

    def finished_operation(path: Path, ref: FileRef) -> None:
        assert threading.get_ident() == coordinator
        finish(path, ref)
        owner_id = json.loads(library.operations.path(path.stem).read_text())[
            "owner_id"
        ]
        finished.append(owner_id)
        if owner_id == 2:
            second_committed.set()

    monkeypatch.setattr(library, "finish_operation", finished_operation)
    backup_lock = threading.Lock()
    backup_upload = backup.upload

    def serial_backup(ref: FileRef, path: Path) -> dict[str, str]:
        assert backup_lock.acquire(blocking=False)
        try:
            return backup_upload(ref, path)
        finally:
            backup_lock.release()

    monkeypatch.setattr(backup, "upload", serial_backup)
    finish_migration = library.finish_migration

    def checked_finish(references: list[FileRef]) -> None:
        assert sorted(finished) == [1, 2, 3]
        return finish_migration(references)

    monkeypatch.setattr(library, "finish_migration", checked_finish)
    run(library, manifest, tmp_path)
    assert finished.index(2) < finished.index(1)
    assert set(sql_threads) == {coordinator}
    assert list(uploads.values()) == [1, 1, 1]
    before = uploads.copy()
    run(library, manifest, tmp_path)
    assert uploads == before
    assert all(Path(row["source"]).exists() for row in manifest["files"])


def duplicate_manifest(catalog: Catalog, tmp_path: Path) -> dict[str, Any]:
    manifest = manifest_for(catalog, tmp_path)
    first = manifest["files"][0]
    for row in manifest["files"][1:]:
        path = Path(row["source"])
        path.write_bytes(Path(first["source"]).read_bytes())
        row.update(
            sha256=first["sha256"],
            size_bytes=first["size_bytes"],
            mtime_ns=path.stat().st_mtime_ns,
        )
    manifest["files"][-1].update(
        owner="item_file",
        id=1,
        name="volume.pdf",
        owner_state={"filename": "volume.pdf"},
    )
    return manifest


def test_duplicate_content_transfers_once_for_all_owners(
    catalog: Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    manifest = duplicate_manifest(catalog, tmp_path)
    library = make_library(catalog, tmp_path)
    payload = manifest["files"][0]["sha256"]
    calls: Counter[str] = Counter()
    for name in ("s3", "dropbox"):
        backend = library.writer() if name == "s3" else library.backup()
        original = backend.upload

        def upload(
            ref: FileRef, path: Path, *, name: str = name, original: Any = original
        ) -> Any:
            if ref.sha256 == payload:
                calls[name] += 1
            return original(ref, path)

        monkeypatch.setattr(backend, "upload", upload)
    run(library, manifest, tmp_path)
    assert calls == {"s3": 1, "dropbox": 1}
    refs = [catalog.primary(row["owner"], row["id"]) for row in manifest["files"]]
    assert refs[0] is not None and refs[0] == refs[1] == refs[2]
    job = json.loads((library.cache.root / "jobs" / f"{payload}.json").read_text())
    assert len(job["originals"]) == 3
    assert job["state"] == "complete"


def test_failure_drains_inflight_receipts_and_bounds_scheduling(
    catalog: Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    manifest = manifest_for(catalog, tmp_path, 5)
    library = make_library(catalog, tmp_path)
    archive = library.writer()
    first, second = [row["sha256"] for row in manifest["files"][:2]]
    both_started = threading.Barrier(2)
    draining = threading.Event()
    uploaded = []
    original = archive.upload

    def upload(ref: FileRef, path: Path) -> str:
        uploaded.append(ref.sha256)
        both_started.wait(timeout=10)
        if ref.sha256 == first:
            raise RuntimeError("provider failed")
        assert draining.wait(timeout=10)
        return original(ref, path)

    monkeypatch.setattr(archive, "upload", upload)
    library.progress = lambda message: (
        draining.set() if "Stopping new" in message else None
    )
    with pytest.raises(RuntimeError, match="provider failed"):
        run(library, manifest, tmp_path, workers=2)
    assert set(uploaded) == {first, second}
    assert len(catalog.files()) == 2
    assert (
        next(ref for ref in catalog.files() if ref.sha256 == second).version_id == "v1"
    )
    assert not list((library.cache.root / "checkpoints").glob("*.json"))
    assert all(catalog.primary("article", i) is None for i in range(1, 6))
    monkeypatch.setattr(archive, "upload", original)
    run(library, manifest, tmp_path)
    assert all(catalog.primary("article", i) is not None for i in range(1, 6))


@pytest.mark.parametrize(
    "stage", ["record_archive", "record_backup", "finish_operation", "finish_migration"]
)
def test_parallel_interruption_and_resume(
    catalog: Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, stage: str
) -> None:
    manifest = manifest_for(catalog, tmp_path)
    library = make_library(catalog, tmp_path)
    original = getattr(library, stage)
    interrupted = False

    def interrupt(*args: Any, **kwargs: Any) -> Any:
        nonlocal interrupted
        result = original(*args, **kwargs)
        if not interrupted:
            interrupted = True
            raise KeyboardInterrupt
        return result

    with monkeypatch.context() as patch:
        patch.setattr(library, stage, interrupt)
        with pytest.raises(KeyboardInterrupt):
            run(library, manifest, tmp_path)
    # Recreate the service, retaining only durable state and fake remote objects.
    fresh = Library(
        catalog, library.cache, archive=library.writer(), backup=library.backup()
    )
    run(fresh, manifest, tmp_path)
    assert catalog.connection.execute(
        "SELECT count(*) FROM library_history"
    ).fetchone() == (3,)
    assert len(list((library.cache.root / "operations").glob("*.json"))) == 3
    assert all(catalog.primary("article", i) is not None for i in (1, 2, 3))


def test_resume_sequential_partial_run_with_parallel_workers(
    catalog: Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    manifest = manifest_for(catalog, tmp_path)
    library = make_library(catalog, tmp_path)
    second = manifest["files"][1]["sha256"]
    backup = library.backup()
    upload = backup.upload

    def fail_second(ref: FileRef, path: Path) -> dict[str, str]:
        if ref.sha256 == second:
            raise RuntimeError("interrupted old run")
        return upload(ref, path)

    with monkeypatch.context() as patch:
        patch.setattr(backup, "upload", fail_second)
        with pytest.raises(RuntimeError, match="interrupted old run"):
            run(library, manifest, tmp_path, workers=1)
    archive = library.writer()
    existing = {row["sha256"] for row in manifest["files"][:2]}
    s3_upload = archive.upload

    def no_reupload(ref: FileRef, path: Path) -> str:
        assert ref.sha256 not in existing
        return s3_upload(ref, path)

    monkeypatch.setattr(archive, "upload", no_reupload)
    fresh = Library(catalog, library.cache, archive=archive, backup=backup)
    run(fresh, manifest, tmp_path)
    assert catalog.connection.execute(
        "SELECT count(*) FROM library_history"
    ).fetchone() == (3,)


@pytest.mark.parametrize("change", ["owner", "duplicate_source"])
def test_parallel_rechecks_owner_and_each_duplicate_source(
    catalog: Catalog, tmp_path: Path, change: str
) -> None:
    manifest = duplicate_manifest(catalog, tmp_path)
    library = make_library(catalog, tmp_path)

    def change_before_commit(message: str) -> None:
        if not message.startswith("Dropbox verified:"):
            return
        if change == "owner":
            with catalog.connection:
                catalog.connection.execute(
                    "UPDATE article SET name='changed' WHERE id=1"
                )
        else:
            Path(manifest["files"][1]["source"]).write_bytes(b"changed")

    library.progress = change_before_commit
    with pytest.raises((ConflictError, IntegrityError)):
        run(library, manifest, tmp_path)
    assert catalog.primary("article", 2) is None
    assert not list((library.cache.root / "checkpoints").glob("*.json"))


def test_worker_validation_and_cli_default(catalog: Catalog, tmp_path: Path) -> None:
    manifest = manifest_for(catalog, tmp_path)
    library = make_library(catalog, tmp_path)
    with pytest.raises(ValueError, match="At least one"):
        run(library, manifest, tmp_path, workers=0)
    assert not library.cache.root.exists()
    assert parser().parse_args(["migrate", "manifest.json"]).workers == 4
    assert (
        parser().parse_args(["migrate", "manifest.json", "--workers", "1"]).workers == 1
    )


@pytest.mark.parametrize("stage", ["archive_receipt", "save_backup"])
def test_provider_receipt_survives_failed_database_commit(
    catalog: Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, stage: str
) -> None:
    manifest = manifest_for(catalog, tmp_path, 1)
    library = make_library(catalog, tmp_path)
    payload = manifest["files"][0]["sha256"]

    def locked(*args: Any) -> None:
        raise sqlite3.OperationalError("database is locked")

    with monkeypatch.context() as patch:
        patch.setattr(catalog, stage, locked)
        with pytest.raises(sqlite3.OperationalError, match="database is locked"):
            run(library, manifest, tmp_path)
    job = json.loads((library.cache.root / "jobs" / f"{payload}.json").read_text())
    assert job["version_id"] == "v1"
    if stage == "save_backup":
        assert job["backup"]["id"] == payload
    assert catalog.primary("article", 1) is None
    assert not list((library.cache.root / "checkpoints").glob("*.json"))
    run(
        Library(
            catalog, library.cache, archive=library.writer(), backup=library.backup()
        ),
        manifest,
        tmp_path,
    )
    assert catalog.primary("article", 1) is not None


def test_parallel_commit_lock_retries_without_repeating_transfers(
    catalog: Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    manifest = manifest_for(catalog, tmp_path)
    path = tmp_path / "catalog.sqlite3"
    catalog.snapshot(path)
    monkeypatch.setattr(catalog_module, "LOCK_RETRY_SECONDS", 0.001)
    monkeypatch.setattr(catalog_module, "LOCK_WAIT_SECONDS", 1)
    with (
        closing(sqlite3.connect(path)) as writer,
        closing(sqlite3.connect(path)) as reader,
    ):
        library = make_library(Catalog(writer, writable=True), tmp_path)
        original = library.record_archive
        locked = False

        def record(ref: FileRef, version: str) -> FileRef:
            nonlocal locked
            if not locked:
                reader.execute("BEGIN")
                reader.execute("SELECT * FROM article").fetchall()
                locked = True
            return original(ref, version)

        monkeypatch.setattr(library, "record_archive", record)
        messages = []

        def report(message: str) -> None:
            messages.append(message)
            if "Database locked" in message:
                reader.rollback()

        library.progress = report
        counts: Counter[str] = Counter()
        archive = library.writer()
        upload = archive.upload

        def counted_upload(ref: FileRef, path: Path) -> str:
            counts[ref.sha256] += 1
            return upload(ref, path)

        monkeypatch.setattr(archive, "upload", counted_upload)
        run(library, manifest, tmp_path)
        assert any("COMMIT; retrying" in message for message in messages)
        assert all(counts[row["sha256"]] == 1 for row in manifest["files"])
        assert all(library.catalog.primary("article", i) for i in (1, 2, 3))


def test_worker_clients_are_private_reused_and_closed(
    catalog: Catalog, tmp_path: Path
) -> None:
    manifest = manifest_for(catalog, tmp_path, 6)
    coordinator = threading.get_ident()
    s3_data: dict[str, bytes] = {}
    dropbox_data: dict[str, bytes] = {}
    instances: list[Any] = []
    barrier = threading.Barrier(2)

    class Archive(FakeArchive):
        def __init__(self) -> None:
            self.data = s3_data
            self.owner = threading.get_ident()
            self.closed = False
            self.calls = 0
            instances.append(self)

        def upload(self, reference: FileRef, path: Path) -> str:
            assert threading.get_ident() == self.owner and not self.closed
            self.calls += 1
            if self.owner != coordinator and self.calls == 1:
                barrier.wait(timeout=10)
            return super().upload(reference, path)

        def close(self) -> None:
            assert not self.closed
            self.closed = True

    class Backup(FakeBackup):
        def __init__(self) -> None:
            super().__init__()
            self.data = dropbox_data
            self.owner = threading.get_ident()
            self.closed = False
            self.calls = 0
            instances.append(self)

        def upload(self, reference: FileRef, path: Path) -> dict[str, str]:
            assert threading.get_ident() == self.owner and not self.closed
            self.calls += 1
            return super().upload(reference, path)

        def close(self) -> None:
            assert not self.closed
            self.closed = True

    library = Library(
        catalog,
        Cache(tmp_path / "state", min_free_bytes=0),
        archive_factory=lambda: Archive(),
        backup_factory=lambda: Backup(),
    )
    run(library, manifest, tmp_path, workers=2)
    worker_archives = [
        obj
        for obj in instances
        if isinstance(obj, Archive) and obj.owner != coordinator
    ]
    assert len(worker_archives) == 2
    assert sum(obj.calls for obj in worker_archives) == 6
    assert all(obj.closed == (obj.owner != coordinator) for obj in instances)


def test_dropbox_failure_resumes_without_reuploading_s3(
    catalog: Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    manifest = manifest_for(catalog, tmp_path, 2)
    archive, backup = FakeArchive(), FakeBackup()
    backup.fail = True
    library = Library(
        catalog,
        Cache(tmp_path / "state", min_free_bytes=0),
        archive=archive,
        backup=backup,
    )
    with pytest.raises(RuntimeError, match="quota"):
        run(library, manifest, tmp_path, workers=2)
    assert all(ref.version_id for ref in catalog.files())
    assert all(catalog.primary("article", i) is None for i in (1, 2))
    assert not list((library.cache.root / "checkpoints").glob("*.json"))
    upload = archive.upload

    def only_checkpoint(ref: FileRef, path: Path) -> str:
        assert ref.namespace == "catalog"
        return upload(ref, path)

    monkeypatch.setattr(archive, "upload", only_checkpoint)
    backup.fail = False
    run(library, manifest, tmp_path)
    assert all(catalog.primary("article", i) for i in (1, 2))


def test_preparation_failure_drains_submitted_transfer(
    catalog: Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    manifest = manifest_for(catalog, tmp_path)
    library = make_library(catalog, tmp_path)
    begin = library.begin_operation

    def fail_prepare(source: Path, **kwargs: Any) -> Path:
        if kwargs["owner_id"] == 2:
            raise ConflictError("changed during preparation")
        return begin(source, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(library, "begin_operation", fail_prepare)
        with pytest.raises(ConflictError, match="changed during preparation"):
            run(library, manifest, tmp_path)
    assert len(catalog.files()) == 1
    assert catalog.files()[0].version_id == "v1"
    assert catalog.primary("article", 1) is None
    run(library, manifest, tmp_path)
    assert all(catalog.primary("article", i) for i in (1, 2, 3))
