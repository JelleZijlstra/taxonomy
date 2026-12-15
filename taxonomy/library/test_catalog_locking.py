"""SQLite lock recovery using isolated databases and no network calls."""

import sqlite3
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace

import pytest

from . import catalog as catalog_module
from .cache import Cache
from .catalog import Catalog
from .references import FileRef
from .service import Library
from .test_library import FakeArchive, FakeBackup, reference
from .test_library import catalog as catalog


@pytest.fixture(autouse=True)
def short_lock_wait(monkeypatch: pytest.MonkeyPatch) -> None:
    # Real SQLite contention, but a deterministic deadline and millisecond waits.
    clock = 0.0

    def sleep(seconds: float) -> None:
        nonlocal clock
        clock += seconds

    monkeypatch.setattr(catalog_module, "LOCK_WAIT_SECONDS", 0.003)
    monkeypatch.setattr(catalog_module, "LOCK_RETRY_SECONDS", 0.001)
    monkeypatch.setattr(
        catalog_module, "time", SimpleNamespace(monotonic=lambda: clock, sleep=sleep)
    )


@pytest.mark.parametrize("stage", ["BEGIN IMMEDIATE", "COMMIT"])
@pytest.mark.parametrize("release", [True, False])
def test_lock_retry_and_timeout(
    catalog: Catalog, tmp_path: Path, stage: str, *, release: bool
) -> None:
    path = tmp_path / "catalog.sqlite3"
    catalog.snapshot(path)
    with (
        closing(sqlite3.connect(path)) as writer,
        closing(sqlite3.connect(path)) as blocker,
    ):
        writer.execute("PRAGMA busy_timeout=37")
        assert writer.execute("PRAGMA journal_mode").fetchone() == ("delete",)
        blocker.execute("BEGIN IMMEDIATE" if stage == "BEGIN IMMEDIATE" else "BEGIN")
        blocker.execute("SELECT * FROM article").fetchall()
        target = Catalog(writer, writable=True)
        messages: list[str] = []

        def report(message: str) -> None:
            messages.append(message)
            if "retrying" in message and release:
                blocker.rollback()

        target.progress = report
        bodies = 0

        def write() -> None:
            nonlocal bodies
            with target.transaction():
                bodies += 1
                writer.execute("UPDATE article SET name='updated' WHERE id=1")

        if release:
            write()
            assert bodies == 1
            assert messages[-1] == f"Database lock cleared; {stage} succeeded"
        else:
            with pytest.raises(sqlite3.OperationalError, match="database is locked"):
                write()
            assert bodies == (stage == "COMMIT")
            assert "lock wait expired" in messages[-1]
        assert f"Database locked during {stage}; retrying" in messages[0]
        assert not writer.in_transaction
        assert writer.execute("PRAGMA busy_timeout").fetchone() == (37,)
        blocker.rollback()
        expected = "updated" if release else "paper.pdf"
        assert blocker.execute("SELECT name FROM article WHERE id=1").fetchone() == (
            expected,
        )
        # An exhausted wait must not poison this connection for a later resume.
        if not release:
            write()
            assert not writer.in_transaction


def test_archive_receipt_commit_retry_does_not_repeat_upload(
    catalog: Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "catalog.sqlite3"
    ref = catalog.register(reference(b"pdf", archived=False))
    catalog.snapshot(path)
    source = tmp_path / "paper.pdf"
    source.write_bytes(b"pdf")
    with (
        closing(sqlite3.connect(path)) as writer,
        closing(sqlite3.connect(path)) as reader,
    ):
        archive, backup = FakeArchive(), FakeBackup()
        library = Library(
            Catalog(writer, writable=True),
            Cache(tmp_path / "state", min_free_bytes=0),
            archive=archive,
            backup=backup,
        )
        uploads = 0
        upload = archive.upload

        def locked_upload(ref: FileRef, path: Path) -> str:
            nonlocal uploads
            uploads += 1
            version = upload(ref, path)
            reader.execute("BEGIN")
            reader.execute("SELECT * FROM library_file").fetchall()
            return version

        monkeypatch.setattr(archive, "upload", locked_upload)
        messages: list[str] = []

        def report(message: str) -> None:
            messages.append(message)
            if "Database locked" in message:
                assert writer.in_transaction
                reader.rollback()

        # CLI assigns progress after constructing the library.
        library.progress = report
        archived = library.archive_file(ref, source)
        assert uploads == 1
        assert archived.version_id is not None
        assert ref.file_id is not None
        assert library.catalog.file(ref.file_id).version_id == archived.version_id
        assert library.catalog.backup(archived) is not None
        assert any("COMMIT; retrying" in message for message in messages)
        assert source.read_bytes() == b"pdf"


def test_transaction_errors_and_nested_rollback(catalog: Catalog) -> None:
    messages: list[str] = []
    catalog.progress = messages.append
    with (
        pytest.raises(sqlite3.OperationalError, match="no such table"),
        catalog.transaction(),
    ):
        catalog.connection.execute("INSERT INTO nonexistent VALUES (1)")
    assert not catalog.connection.in_transaction
    with catalog.transaction():
        catalog.connection.execute("UPDATE article SET name='outer' WHERE id=1")

        def fail_nested() -> None:
            with catalog.transaction():
                catalog.connection.execute("UPDATE article SET name='inner' WHERE id=1")
                raise ValueError("rollback savepoint")

        with pytest.raises(ValueError, match="rollback savepoint"):
            fail_nested()
    assert catalog.connection.execute("SELECT name FROM article").fetchone() == (
        "outer",
    )
    assert messages == []


def test_interrupted_commit_wait_rolls_back(catalog: Catalog, tmp_path: Path) -> None:
    path = tmp_path / "catalog.sqlite3"
    catalog.snapshot(path)
    with (
        closing(sqlite3.connect(path)) as writer,
        closing(sqlite3.connect(path)) as reader,
    ):
        reader.execute("BEGIN")
        reader.execute("SELECT * FROM article").fetchall()
        target = Catalog(writer, writable=True)
        timeout = writer.execute("PRAGMA busy_timeout").fetchone()

        def interrupt(message: str) -> None:
            raise KeyboardInterrupt

        target.progress = interrupt

        def write() -> None:
            with target.transaction():
                writer.execute("UPDATE article SET name='interrupted' WHERE id=1")

        with pytest.raises(KeyboardInterrupt):
            write()
        assert not writer.in_transaction
        assert writer.execute("PRAGMA busy_timeout").fetchone() == timeout
        reader.rollback()
        assert reader.execute("SELECT name FROM article").fetchone() == ("paper.pdf",)


def test_non_busy_boundary_error_is_not_retried(catalog: Catalog) -> None:
    messages: list[str] = []
    catalog.progress = messages.append
    timeout = catalog.connection.execute("PRAGMA busy_timeout").fetchone()
    with pytest.raises(sqlite3.OperationalError, match="syntax error"):
        catalog._execute_with_lock_retry("invalid SQL")
    assert catalog.connection.execute("PRAGMA busy_timeout").fetchone() == timeout
    assert messages == []
