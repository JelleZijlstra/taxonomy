import json
import os
import sqlite3
import subprocess
from pathlib import Path
from typing import Any

import pytest

from scripts import backup_sqlite as backup


def make_config(tmp_path: Path) -> dict[str, Any]:
    source = tmp_path / "live.db"
    with sqlite3.connect(source) as db:
        db.execute("create table records (value text)")
        db.execute("insert into records values ('original')")
    return {
        "state_dir": str(tmp_path / "state"),
        "repository": "test-repository",
        "databases": [{"name": "main.db", "path": str(source)}],
    }


def success(config: dict[str, Any], arguments: list[str], cwd: Path) -> str:
    return json.dumps({"message_type": "summary", "snapshot_id": "verified-test-id"})


def test_unchanged_does_not_copy_or_upload(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = make_config(tmp_path)
    assert backup.run_backup(config, runner=success)["status"] == "backed_up"

    def unexpected(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("Unchanged sources must not be copied or uploaded")

    monkeypatch.setattr(backup, "sqlite_snapshot", unexpected)
    result = backup.run_backup(config, runner=unexpected)
    assert result["status"] == "unchanged"
    assert result["last_backup_at"]
    assert not result["rebuilt_snapshots"]


def test_wal_only_change_is_backed_up(tmp_path: Path) -> None:
    config = make_config(tmp_path)
    source = Path(config["databases"][0]["path"])
    with sqlite3.connect(source) as db:
        db.execute("pragma journal_mode=wal")
        db.execute("pragma wal_autocheckpoint=0")
        backup.run_backup(config, runner=success)
        before = source.stat().st_mtime_ns
        db.execute("insert into records values ('only in WAL')")
        db.commit()
        assert source.stat().st_mtime_ns == before
        result = backup.run_backup(config, runner=success)
        assert result["status"] == "backed_up"
        with sqlite3.connect(tmp_path / "state/snapshots/main.db") as restored:
            assert restored.execute("select value from records").fetchall() == [
                ("original",),
                ("only in WAL",),
            ]


def test_failed_upload_is_retried(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = make_config(tmp_path)
    backup.run_backup(config, runner=success)
    state_path = tmp_path / "state/state.json"
    old_state = state_path.read_bytes()
    with sqlite3.connect(config["databases"][0]["path"]) as db:
        db.execute("insert into records values ('new data')")

    def fail(*args: Any) -> str:
        raise RuntimeError("Network unavailable")

    with pytest.raises(RuntimeError, match="Network unavailable"):
        backup.run_backup(config, runner=fail)
    assert state_path.read_bytes() == old_state
    assert backup.read_json(tmp_path / "state/status.json")["status"] == "failed"

    def unexpected(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("Retry should reuse the verified pending snapshot")

    monkeypatch.setattr(backup, "sqlite_snapshot", unexpected)
    assert backup.run_backup(config, runner=success)["status"] == "backed_up"


def test_metadata_change_with_identical_contents_skips_upload(tmp_path: Path) -> None:
    config = make_config(tmp_path)
    backup.run_backup(config, runner=success)
    source = Path(config["databases"][0]["path"])
    old = source.stat()
    os.utime(source, ns=(old.st_atime_ns, old.st_mtime_ns + 1_000_000))

    def unexpected(*args: Any) -> str:
        raise AssertionError("Identical contents must not be uploaded")

    result = backup.run_backup(config, runner=unexpected)
    assert result["status"] == "unchanged"
    assert result["rebuilt_snapshots"] == ["main.db"]


def test_changes_during_backup_force_next_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = make_config(tmp_path)
    original = backup.sqlite_snapshot

    def change_after_copy(source: Path, target: Path, timeout: float) -> str:
        digest = original(source, target, timeout)
        with sqlite3.connect(source) as db:
            db.execute("insert into records values ('concurrent change')")
        return digest

    monkeypatch.setattr(backup, "sqlite_snapshot", change_after_copy)
    backup.run_backup(config, runner=success)
    state = backup.read_json(tmp_path / "state/state.json")
    assert state["databases"]["main.db"]["source_signature"] is None
    monkeypatch.setattr(backup, "sqlite_snapshot", original)
    assert backup.run_backup(config, runner=success)["status"] == "backed_up"


def test_missing_database_fails_instead_of_creating_empty_backup(
    tmp_path: Path,
) -> None:
    config = make_config(tmp_path)
    Path(config["databases"][0]["path"]).unlink()
    with pytest.raises(FileNotFoundError):
        backup.run_backup(config, runner=success)
    assert not (tmp_path / "state/state.json").exists()


def test_missing_remote_snapshot_confirmation_does_not_advance_state(
    tmp_path: Path,
) -> None:
    config = make_config(tmp_path)
    with pytest.raises(RuntimeError, match="did not confirm"):
        backup.run_backup(config, runner=lambda *args: "")
    assert not (tmp_path / "state/state.json").exists()


def test_overlapping_runs_cannot_share_staging(tmp_path: Path) -> None:
    config = make_config(tmp_path)
    state = tmp_path / "state"
    state.mkdir()
    with backup.exclusive_run(state / "run.lock"), pytest.raises(BlockingIOError):
        backup.run_backup(config, runner=success)


def test_changed_repository_requires_new_backup(tmp_path: Path) -> None:
    config = make_config(tmp_path)
    backup.run_backup(config, runner=success)
    config["repository"] = "a-different-repository"
    assert backup.run_backup(config, runner=success)["status"] == "backed_up"


def test_retention_failure_retries_without_reupload(tmp_path: Path) -> None:
    config = make_config(tmp_path)
    config["retention"] = {"hourly": 48, "daily": 30, "monthly": 12}

    def fail_retention(config: dict[str, Any], arguments: list[str], cwd: Path) -> str:
        if arguments[0] == "forget":
            raise RuntimeError("Retention unavailable")
        return success(config, arguments, cwd)

    with pytest.raises(RuntimeError, match="Retention unavailable"):
        backup.run_backup(config, runner=fail_retention)
    assert backup.read_json(tmp_path / "state/state.json")["snapshot_id"]

    def retention_only(config: dict[str, Any], arguments: list[str], cwd: Path) -> str:
        assert arguments[0] == "forget"
        assert arguments[arguments.index("--tag") + 1] == backup.TAG
        return "[]"

    result = backup.run_backup(config, runner=retention_only)
    assert result["status"] == "unchanged"
    assert result["maintenance_ran"]


def test_corrupt_source_preserves_previous_snapshot(tmp_path: Path) -> None:
    config = make_config(tmp_path)
    backup.run_backup(config, runner=success)
    target = tmp_path / "state/snapshots/main.db"
    previous = target.read_bytes()
    Path(config["databases"][0]["path"]).write_bytes(b"not a SQLite database")
    with pytest.raises(sqlite3.DatabaseError):
        backup.run_backup(config, runner=success)
    assert target.read_bytes() == previous


@pytest.mark.parametrize("after_stat", [False, True])
def test_empty_source_preserves_last_backup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *, after_stat: bool
) -> None:
    config = make_config(tmp_path)
    source = Path(config["databases"][0]["path"])
    backup.run_backup(config, runner=success)
    state = tmp_path / "state"
    paths = [state / "state.json", state / "snapshots/main.db"]
    before = [p.read_bytes() for p in paths]
    original = backup.sqlite_snapshot

    def truncate(source: Path, target: Path, timeout: float) -> str:
        assert after_stat
        source.write_bytes(b"")
        return original(source, target, timeout)

    def unexpected(*args: Any) -> str:
        raise AssertionError("An empty database must not reach restic")

    if after_stat:
        # Force a rebuild rather than reuse of the unchanged good snapshot.
        with sqlite3.connect(source) as db:
            db.execute("insert into records values ('new data')")
        monkeypatch.setattr(backup, "sqlite_snapshot", truncate)
    else:
        source.write_bytes(b"")
    with pytest.raises(RuntimeError, match="empty database"):
        backup.run_backup(config, runner=unexpected)
    assert [p.read_bytes() for p in paths] == before
    assert backup.read_json(state / "status.json")["status"] == "failed"


def test_empty_source_fails_on_first_run(tmp_path: Path) -> None:
    config = make_config(tmp_path)
    Path(config["databases"][0]["path"]).write_bytes(b"")

    def unexpected(*args: Any) -> str:
        raise AssertionError("An empty database must not reach restic")

    with pytest.raises(RuntimeError, match="empty database"):
        backup.run_backup(config, runner=unexpected)
    state = tmp_path / "state"
    assert not (state / "state.json").exists()
    assert not (state / "snapshots/main.db").exists()
    assert backup.read_json(state / "status.json")["status"] == "failed"


def test_empty_source_does_not_reuse_old_cache(tmp_path: Path) -> None:
    config = make_config(tmp_path)
    source = Path(config["databases"][0]["path"])
    source.unlink()
    with sqlite3.connect(source) as db:
        db.execute("VACUUM")
    backup.run_backup(config, runner=success)
    source.write_bytes(b"")
    # Simulate a cache recorded by an older version that accepted a zero-byte source.
    state_path = tmp_path / "state/state.json"
    state = backup.read_json(state_path)
    state["databases"]["main.db"]["source_signature"] = {
        suffix: backup.file_signature(Path(f"{source}{suffix}"))
        for suffix in ("", "-wal", "-journal")
    }
    backup.write_json(state_path, state)
    before = state_path.read_bytes()

    def unexpected(*args: Any) -> str:
        raise AssertionError("An empty database must not reach restic")

    with pytest.raises(RuntimeError, match="empty database"):
        backup.run_backup(config, runner=unexpected)
    assert state_path.read_bytes() == before
    assert backup.read_json(state_path.with_name("status.json"))["status"] == "failed"


def test_initialized_empty_database_is_allowed(tmp_path: Path) -> None:
    config = make_config(tmp_path)
    source = Path(config["databases"][0]["path"])
    source.unlink()
    with sqlite3.connect(source) as db:
        db.execute("VACUUM")
        assert db.execute("PRAGMA page_count").fetchone() == (1,)
    assert source.stat().st_size > 0
    assert backup.run_backup(config, runner=success)["status"] == "backed_up"


def test_retention_policy_change_applies_without_upload(tmp_path: Path) -> None:
    config = make_config(tmp_path)
    config["retention"] = {"hourly": 48, "daily": 30, "monthly": 12}
    backup.run_backup(config, runner=success)
    config["retention"] = {"daily": 14, "monthly": 6}

    def retention_only(config: dict[str, Any], arguments: list[str], cwd: Path) -> str:
        assert arguments[0] == "forget"
        assert arguments[arguments.index("--keep-hourly") + 1] == "0"
        assert arguments[arguments.index("--keep-daily") + 1] == "14"
        assert arguments[arguments.index("--keep-monthly") + 1] == "6"
        return "[]"

    result = backup.run_backup(config, runner=retention_only)
    assert result["status"] == "unchanged"
    assert result["maintenance_ran"]
    assert backup.read_json(tmp_path / "state/state.json")["last_retention_policy"] == {
        "daily": 14,
        "monthly": 6,
    }


@pytest.mark.parametrize(("backup_exit", "notification_exit"), [(0, 0), (7, 0), (7, 1)])
def test_notification_wrapper_preserves_backup_result(
    tmp_path: Path, backup_exit: int, notification_exit: int
) -> None:
    child = tmp_path / "python"
    child.write_text(f"#!/bin/sh\nexit {backup_exit}\n")
    child.chmod(0o700)
    notifier = tmp_path / "osascript"
    notifier.write_text(
        '#!/bin/sh\nprintf "%s\\n" "$@" > "$NOTIFICATION_RECORD"\n'
        f"exit {notification_exit}\n"
    )
    notifier.chmod(0o700)
    record = tmp_path / "notification"
    wrapper = Path(__file__).with_name("run_sqlite_backup.sh")
    result = subprocess.run(
        ["/bin/sh", str(wrapper), str(child), str(tmp_path / "config.json")],
        env={
            **os.environ,
            "PATH": f"{tmp_path}:/usr/bin:/bin",
            "NOTIFICATION_RECORD": str(record),
        },
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == backup_exit
    assert record.exists() == bool(backup_exit)
    if backup_exit:
        assert "Taxonomy backup failed" in record.read_text()
    if notification_exit:
        assert "Could not deliver" in result.stderr
