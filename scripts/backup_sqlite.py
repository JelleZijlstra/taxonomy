"""Back up consistent SQLite snapshots with restic, skipping unchanged sources.

This program deliberately does not import taxonomy or open its database for writes.
Configuration, state, snapshots, credentials, and the installed copy belong outside
the synced checkout. See docs/sqlite-backups.md.
"""

import argparse
import contextlib
import datetime
import fcntl
import hashlib
import json
import os
import socket
import sqlite3
import stat
import subprocess
import sys
import tempfile
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

TAG = "taxonomy-sqlite"


def now() -> str:
    return datetime.datetime.now(datetime.UTC).isoformat()


def read_json(path: Path) -> dict[str, Any]:
    return json.loads(path.read_text()) if path.exists() else {}


def write_json(path: Path, value: dict[str, Any]) -> None:
    """Publish state atomically, so interruption cannot imply backup success."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, name = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    try:
        with os.fdopen(fd, "w") as stream:
            json.dump(value, stream, indent=2)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        Path(name).replace(path)
    finally:
        Path(name).unlink(missing_ok=True)


def file_signature(path: Path) -> list[int] | None:
    try:
        info = path.stat()
    except FileNotFoundError:
        return None
    if getattr(info, "st_flags", 0) & getattr(stat, "SF_DATALESS", 0):
        raise RuntimeError(f"Refusing to read an online-only file: {path}")
    return [info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns]


def source_signature(path: Path) -> dict[str, list[int] | None]:
    """A committed change may be in the WAL without changing the main file."""
    result = {
        suffix: file_signature(Path(f"{path}{suffix}"))
        for suffix in ("", "-wal", "-journal")
    }
    main = result[""]
    if main is None:
        raise FileNotFoundError(path)
    if main[2] == 0:
        raise RuntimeError(f"Refusing to back up an empty database: {path}")
    return result


def checksum(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def sqlite_snapshot(source: Path, target: Path, timeout: float = 1800) -> str:
    """Capture committed data, including WAL, without modifying the source."""
    deadline = time.monotonic() + timeout

    def progress(status: int, remaining: int, total: int) -> None:
        # SQLite turns a zero-page source into a valid one-page destination.
        if status == sqlite3.SQLITE_DONE and total == 0:
            raise RuntimeError(f"Refusing to back up an empty database: {source}")
        if time.monotonic() >= deadline:
            raise TimeoutError(f"SQLite backup timed out: {source}")

    fd, temporary = tempfile.mkstemp(prefix=f".{target.name}.", dir=target.parent)
    os.close(fd)
    temporary_path = Path(temporary)
    try:
        with (
            contextlib.closing(
                sqlite3.connect(
                    source.resolve().as_uri() + "?mode=ro", uri=True, timeout=5
                )
            ) as src,
            contextlib.closing(sqlite3.connect(temporary_path)) as dst,
        ):
            src.execute("PRAGMA query_only=ON")
            src.backup(dst, pages=1024, progress=progress, sleep=0.1)
            dst.set_progress_handler(lambda: int(time.monotonic() >= deadline), 10000)
            checks = dst.execute("PRAGMA quick_check").fetchall()
            if checks != [("ok",)]:
                raise RuntimeError(
                    f"SQLite integrity check failed for {source}: {checks[:5]}"
                )
        digest = checksum(temporary_path)
        with temporary_path.open("rb") as stream:
            os.fsync(stream.fileno())
        temporary_path.replace(target)
        return digest
    finally:
        temporary_path.unlink(missing_ok=True)


@contextlib.contextmanager
def exclusive_run(path: Path) -> Iterator[None]:
    with path.open("a") as stream:
        fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            yield
        finally:
            fcntl.flock(stream, fcntl.LOCK_UN)


def restic(config: dict[str, Any], arguments: list[str], cwd: Path) -> str:
    environment = os.environ.copy()
    environment.update(
        RESTIC_REPOSITORY=config["repository"],
        RESTIC_PASSWORD_FILE=config["password_file"],
        RESTIC_CACHE_DIR=str(Path(config["state_dir"]) / "restic-cache"),
        AWS_PROFILE=config["aws_profile"],
        AWS_DEFAULT_REGION=config.get("aws_region", "us-east-1"),
    )
    result = subprocess.run(
        [config["restic_binary"], "--json", *arguments],
        cwd=cwd,
        env=environment,
        capture_output=True,
        text=True,
        timeout=config.get("restic_timeout", 7200),
        check=False,
    )
    if result.returncode:
        # Exit 3 is a partial backup and MUST NOT count as success.
        raise RuntimeError(
            f"restic {arguments[0]} exited {result.returncode}: {result.stderr[-4000:]}"
        )
    return result.stdout


def run_backup(
    config: dict[str, Any],
    *,
    runner: Callable[[dict[str, Any], list[str], Path], str] = restic,
) -> dict[str, Any]:
    state_dir = Path(config["state_dir"])
    staging = state_dir / "snapshots"
    staging.mkdir(parents=True, exist_ok=True)
    state_path = state_dir / "state.json"
    pending_path = state_dir / "pending.json"
    status_path = state_dir / "status.json"
    with exclusive_run(state_dir / "run.lock"):
        previous = read_json(state_path)
        pending = read_json(pending_path)
        started = now()
        write_json(status_path, {"status": "running", "started_at": started})
        try:
            entries = config["databases"]
            if not entries or len({entry["name"] for entry in entries}) != len(entries):
                raise ValueError("Database names must be nonempty and unique")
            records: dict[str, Any] = {}
            rebuilt = []
            for entry in entries:
                name = entry["name"]
                if Path(name).name != name or name in ("", ".", ".."):
                    raise ValueError(f"Unsafe database name: {name!r}")
                source = Path(entry["path"])
                target = staging / name
                before = source_signature(source)
                prior = previous.get("databases", {}).get(name, {})
                if pending.get("repository") == config["repository"]:
                    prior = pending.get("databases", {}).get(name, prior)
                if (
                    prior.get("source") == str(source)
                    and prior.get("source_signature") == before
                    and prior.get("snapshot_signature") == file_signature(target)
                    and prior.get("sha256")
                ):
                    records[name] = prior
                    continue
                print(f"{now()} Snapshotting {name}", flush=True)
                digest = sqlite_snapshot(
                    source, target, config.get("sqlite_timeout", 1800)
                )
                after = source_signature(source)
                # If the live database changed while copying, deliberately make
                # the next run retry; never record the newer, unbacked-up signature.
                records[name] = {
                    "source": str(source),
                    "source_signature": before if before == after else None,
                    "snapshot_signature": file_signature(target),
                    "sha256": digest,
                    "size": target.stat().st_size,
                }
                rebuilt.append(name)
                # Preserve verified local work across failed uploads. This is
                # intentionally separate from the successful remote-backup state.
                write_json(
                    pending_path,
                    {"repository": config["repository"], "databases": records},
                )
            write_json(
                pending_path, {"repository": config["repository"], "databases": records}
            )
            changed = (
                previous.get("repository") != config["repository"]
                or not previous.get("snapshot_id")
                or {k: v["sha256"] for k, v in records.items()}
                != {k: v["sha256"] for k, v in previous.get("databases", {}).items()}
            )
            state = {
                **previous,
                "repository": config["repository"],
                "last_checked_at": now(),
                "databases": records,
            }
            if changed:
                print(f"{now()} Uploading verified snapshots", flush=True)
                output = runner(
                    config,
                    [
                        "backup",
                        "--host",
                        config.get("host", socket.gethostname()),
                        "--tag",
                        TAG,
                        "--",
                        *sorted(records),
                    ],
                    staging,
                )
                summaries = [
                    json.loads(line)
                    for line in output.splitlines()
                    if line.strip().startswith("{")
                ]
                snapshot_id = next(
                    (
                        item["snapshot_id"]
                        for item in reversed(summaries)
                        if item.get("message_type") == "summary"
                        and item.get("snapshot_id")
                    ),
                    None,
                )
                if not snapshot_id:
                    raise RuntimeError("restic did not confirm a completed snapshot")
                state.update(last_backup_at=now(), snapshot_id=snapshot_id)
            # Commit signatures only after the remote backup succeeded, or after
            # proving that all snapshot contents still match the previous success.
            write_json(state_path, state)
            pending_path.unlink(missing_ok=True)
            retention = config.get("retention")
            maintenance_due = (
                time.time() - state.get("last_maintenance_epoch", 0) > 86400
                or state.get("last_retention_policy") != retention
            )
            if retention and maintenance_due:
                runner(
                    config,
                    [
                        "forget",
                        "--host",
                        config.get("host", socket.gethostname()),
                        "--tag",
                        TAG,
                        "--group-by",
                        "host,paths",
                        "--prune",
                        "--keep-hourly",
                        str(retention.get("hourly", 0)),
                        "--keep-daily",
                        str(retention["daily"]),
                        "--keep-monthly",
                        str(retention["monthly"]),
                    ],
                    staging,
                )
                state["last_maintenance_epoch"] = time.time()
                state["last_retention_policy"] = retention
                write_json(state_path, state)
            result = {
                "status": "backed_up" if changed else "unchanged",
                "started_at": started,
                "last_checked_at": state["last_checked_at"],
                "last_backup_at": state.get("last_backup_at"),
                "snapshot_id": state.get("snapshot_id"),
                "rebuilt_snapshots": rebuilt,
                "database_count": len(records),
                "maintenance_ran": bool(retention and maintenance_due),
            }
            write_json(status_path, result)
        except Exception as exc:
            write_json(
                status_path,
                {
                    "status": "failed",
                    "started_at": started,
                    "failed_at": now(),
                    "last_backup_at": read_json(state_path).get("last_backup_at"),
                    "error": str(exc),
                },
            )
            raise
        else:
            return result


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--status", action="store_true")
    args = parser.parse_args()
    os.umask(0o077)
    config = read_json(args.config)
    if args.status:
        print(
            json.dumps(read_json(Path(config["state_dir"]) / "status.json"), indent=2)
        )
        return 0
    try:
        result = run_backup(config)
    except BlockingIOError:
        print("Another backup is already running; skipped.")
        return 0
    except Exception as exc:
        print(f"Backup failed: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(result, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
