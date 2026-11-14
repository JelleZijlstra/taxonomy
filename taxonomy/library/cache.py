"""Machine-local cache. A process lock serializes admission, use and eviction.

The conservative lock is also a read lease: it is held for the whole context, so
pruning cannot race a consumer. Viewer holds outlive the process, until released.
"""

import fcntl
import functools
import json
import os
import shutil
import sqlite3
import tempfile
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import closing, contextmanager
from pathlib import Path
from typing import Any

from .io import write_json
from .references import (
    CapacityError,
    FileRef,
    IntegrityError,
    NotAvailableOffline,
    is_local_file,
    verify,
)

_local = threading.local()


@functools.cache
def _mutex(root: Path) -> Any:
    return threading.RLock()


class Cache:
    def __init__(
        self,
        root: Path,
        *,
        max_bytes: int = 300_000_000_000,
        min_free_bytes: int = 30 * 1024**3,
    ) -> None:
        self.root = root
        self.max_bytes = max_bytes
        self.min_free_bytes = min_free_bytes
        if max_bytes < 0 or min_free_bytes < 0:
            raise ValueError("Cache limits must be nonnegative")

    def path(self, reference: FileRef) -> Path:
        return (
            self.root
            / "cache"
            / reference.sha256[:2]
            / (reference.sha256 + reference.extension)
        )

    def staging_path(self, reference: FileRef) -> Path:
        return self.root / "staging" / (reference.sha256 + reference.extension)

    def save_intent(self, db: sqlite3.Connection) -> None:
        # This file, unlike the index, must be retained with staging/work/jobs.
        write_json(
            self.root / "intent.json",
            {
                table: db.execute(f"SELECT * FROM {table}").fetchall()
                for table in ("pin", "viewer", "source")
            },
        )
        db.commit()

    def check_path(self, path: Path) -> None:
        current = path
        while current != self.root.parent:
            if current.is_symlink():
                raise IntegrityError(f"Symlink in managed cache: {current}")
            if current == current.parent:
                break
            current = current.parent

    def peek(self, reference: FileRef) -> Path | None:
        """Metadata-only availability hint; acquire() performs verification later."""
        path = self.path(reference)
        self.check_path(path)
        if path.is_file():
            return path
        staged = self.staging_path(reference)
        self.check_path(staged)
        if is_local_file(staged):
            return staged
        intent = self.root / "intent.json"
        if intent.exists():
            sources = dict(json.loads(intent.read_text())["source"])
            if reference.sha256 in sources and is_local_file(
                Path(sources[reference.sha256])
            ):
                return Path(sources[reference.sha256])
        index = self.root / "cache.sqlite3"
        if index.exists():
            with closing(
                sqlite3.connect(f"{index.resolve().as_uri()}?mode=ro", uri=True)
            ) as db:
                row = db.execute(
                    "SELECT path FROM source WHERE sha=?", (reference.sha256,)
                ).fetchone()
            if row and is_local_file(Path(row[0])):
                return Path(row[0])
        return None

    @contextmanager
    def locked(self) -> Iterator[sqlite3.Connection]:
        root = self.root.resolve()
        if not hasattr(_local, "connections"):
            _local.connections = {}
            _local.leases = {}
        with _mutex(root):
            if root in _local.connections:
                yield _local.connections[root]
                return
            with self._locked() as db:
                _local.connections[root] = db
                _local.leases[root] = {}
                try:
                    yield db
                finally:
                    del _local.connections[root]
                    del _local.leases[root]

    @contextmanager
    def _locked(self) -> Iterator[sqlite3.Connection]:
        self.root.mkdir(parents=True, exist_ok=True)
        self.check_path(self.root / "cache.sqlite3")
        self.check_path(self.root / "cache.lock")
        with (self.root / "cache.lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            with closing(sqlite3.connect(self.root / "cache.sqlite3")) as db:
                db.executescript("""
                    CREATE TABLE IF NOT EXISTS entry (
                        sha TEXT PRIMARY KEY, size INTEGER NOT NULL, path TEXT NOT NULL,
                        used_seq INTEGER NOT NULL DEFAULT 0, last_used_at REAL,
                        evictable INTEGER NOT NULL DEFAULT 0);
                    CREATE TABLE IF NOT EXISTS counter (id INTEGER PRIMARY KEY, value INTEGER NOT NULL);
                    INSERT OR IGNORE INTO counter VALUES (1,0);
                    CREATE TABLE IF NOT EXISTS pin (sha TEXT, name TEXT, PRIMARY KEY(sha,name));
                    CREATE TABLE IF NOT EXISTS viewer (sha TEXT PRIMARY KEY);
                    CREATE TABLE IF NOT EXISTS source (sha TEXT PRIMARY KEY, path TEXT NOT NULL);
                """)
                intent = self.root / "intent.json"
                self.check_path(intent)
                if intent.exists():
                    saved = json.loads(intent.read_text())
                    for table, columns in (("pin", 2), ("viewer", 1), ("source", 2)):
                        db.execute(f"DELETE FROM {table}")
                        db.executemany(
                            f"INSERT INTO {table} VALUES ({','.join('?' * columns)})",
                            saved[table],
                        )
                    db.commit()
                yield db

    def register_source(self, reference: FileRef, path: Path) -> None:
        verify(path, reference)
        with self.locked() as db:
            db.execute(
                "INSERT INTO source VALUES (?,?) ON CONFLICT(sha) DO UPDATE SET path=excluded.path",
                (reference.sha256, str(path.resolve())),
            )
            self.save_intent(db)

    def source(self, db: sqlite3.Connection, reference: FileRef) -> Path | None:
        staged = self.staging_path(reference)
        self.check_path(staged)
        if is_local_file(staged):
            verify(staged, reference)
            return staged
        row = db.execute(
            "SELECT path FROM source WHERE sha=?", (reference.sha256,)
        ).fetchone()
        if row and is_local_file(Path(row[0])):
            path = Path(row[0])
            verify(path, reference)
            return path
        return None

    def _prune(
        self,
        db: sqlite3.Connection,
        *,
        incoming: int = 0,
        target: int | None = None,
        cold_only: bool = False,
    ) -> list[str]:
        self.check_path(self.root / "cache")
        limit = self.max_bytes if target is None else min(target, self.max_bytes)
        if limit < 0:
            raise ValueError("Cache target must be nonnegative")
        if incoming > limit:
            raise CapacityError("Document is larger than the cache budget")
        removed = []
        total = sum(
            path.stat().st_size
            for path in (self.root / "cache").rglob("*")
            if path.is_file()
        )
        candidates = iter(
            db.execute(
                """SELECT sha,size,path FROM entry WHERE evictable=1
            AND sha NOT IN (SELECT sha FROM pin) AND sha NOT IN (SELECT sha FROM viewer)
            AND (? = 0 OR used_seq = 0)
            ORDER BY used_seq,sha""",
                (cold_only,),
            ).fetchall()
        )
        while (
            total + incoming > limit
            or shutil.disk_usage(self.root).free < self.min_free_bytes + incoming
        ):
            candidate = next(candidates, None)
            if candidate is None:
                raise CapacityError(
                    "Insufficient evictable space; pins, viewer holds and unverified files are protected"
                )
            sha, size, raw_path = candidate
            if sha in _local.leases[self.root.resolve()]:
                continue
            path = Path(raw_path)
            if (
                not path.resolve().is_relative_to((self.root / "cache").resolve())
                or path.is_symlink()
            ):
                raise IntegrityError("Cache index points outside cache")
            if path.exists():
                try:
                    verify(path, FileRef(sha, size))
                except IntegrityError:
                    db.execute("UPDATE entry SET evictable=0 WHERE sha=?", (sha,))
                    db.commit()
                    continue
                path.unlink()
            else:
                size = 0
            db.execute("DELETE FROM entry WHERE sha=?", (sha,))
            db.commit()
            total -= size
            removed.append(sha)
        return removed

    def prune(self, *, target: int | None = None) -> list[str]:
        with self.locked() as db:
            return self._prune(db, target=target)

    @contextmanager
    def acquire(
        self,
        reference: FileRef,
        download: Callable[[Path], object] | None = None,
        *,
        use: bool = True,
        viewer: bool = False,
        legacy: Path | None = None,
        evictable: bool | None = None,
        cache_only: bool = False,
        cold_only: bool = False,
    ) -> Iterator[Path]:
        with self.locked() as db:
            leases = _local.leases[self.root.resolve()]
            leases[reference.sha256] = leases.get(reference.sha256, 0) + 1
            try:
                with self._acquire(
                    reference,
                    download,
                    legacy=legacy,
                    evictable=evictable,
                    cache_only=cache_only,
                    cold_only=cold_only,
                ) as path:
                    added_hold = (
                        viewer
                        and not db.execute(
                            "SELECT 1 FROM viewer WHERE sha=?", (reference.sha256,)
                        ).fetchone()
                    )
                    if added_hold:
                        db.execute("INSERT INTO viewer VALUES (?)", (reference.sha256,))
                        self.save_intent(db)
                    try:
                        yield path
                    except BaseException:
                        if added_hold:
                            db.execute(
                                "DELETE FROM viewer WHERE sha=?", (reference.sha256,)
                            )
                            self.save_intent(db)
                        raise
                    else:
                        if use:
                            db.execute("UPDATE counter SET value=value+1 WHERE id=1")
                            db.execute(
                                "UPDATE entry SET used_seq=(SELECT value FROM counter WHERE id=1),last_used_at=? WHERE sha=?",
                                (time.time(), reference.sha256),
                            )
                            db.commit()
            finally:
                leases[reference.sha256] -= 1
                if not leases[reference.sha256]:
                    del leases[reference.sha256]

    @contextmanager
    def _acquire(
        self,
        reference: FileRef,
        download: Callable[[Path], object] | None = None,
        *,
        legacy: Path | None = None,
        evictable: bool | None = None,
        cache_only: bool = False,
        cold_only: bool = False,
    ) -> Iterator[Path]:
        with self.locked() as db:
            path = self.path(reference)
            self.check_path(path)
            if path.exists():
                verify(path, reference)
                # Recovery from a crash after publication but before index commit.
                db.execute(
                    "INSERT OR IGNORE INTO entry(sha,size,path,evictable) VALUES (?,?,?,?)",
                    (
                        reference.sha256,
                        reference.size_bytes,
                        str(path),
                        0,  # Lost bookkeeping also loses pins/viewer holds.
                    ),
                )
            else:
                source = None if cache_only else self.source(db, reference)
                if (
                    source is None
                    and not cache_only
                    and legacy is not None
                    and is_local_file(legacy)
                ):
                    verify(legacy, reference)
                    source = legacy
                if source is not None:
                    # Registered originals/staging are never eviction candidates.
                    yield source
                    return
                if download is None:
                    raise NotAvailableOffline(reference.sha256)
                self._prune(db, incoming=reference.size_bytes, cold_only=cold_only)
                path.parent.mkdir(parents=True, exist_ok=True)
                with tempfile.NamedTemporaryFile(
                    dir=path.parent, prefix=".download-", delete=False
                ) as temporary:
                    temporary_path = Path(temporary.name)
                try:
                    download(temporary_path)
                    verify(temporary_path, reference)
                    with temporary_path.open("rb") as stream:
                        os.fsync(stream.fileno())
                    temporary_path.chmod(0o444)
                    temporary_path.replace(path)
                    db.execute(
                        "INSERT OR REPLACE INTO entry(sha,size,path,evictable) VALUES (?,?,?,?)",
                        (
                            reference.sha256,
                            reference.size_bytes,
                            str(path),
                            int(
                                reference.version_id is not None
                                and evictable is not False
                            ),
                        ),
                    )
                finally:
                    temporary_path.unlink(missing_ok=True)
            db.commit()
            yield path

    def pin(self, reference: FileRef, name: str, *, remove: bool = False) -> None:
        with self.locked() as db:
            if remove:
                db.execute(
                    "DELETE FROM pin WHERE sha=? AND name=?", (reference.sha256, name)
                )
            else:
                db.execute(
                    "INSERT OR IGNORE INTO pin VALUES (?,?)", (reference.sha256, name)
                )
            self.save_intent(db)

    def release_viewer(self, reference: FileRef, *, evictable: bool = False) -> None:
        with self.locked() as db:
            db.execute("DELETE FROM viewer WHERE sha=?", (reference.sha256,))
            if (
                evictable
                and reference.version_id is not None
                and self.path(reference).exists()
            ):
                verify(self.path(reference), reference)
                db.execute(
                    "UPDATE entry SET evictable=1 WHERE sha=?", (reference.sha256,)
                )
            self.save_intent(db)

    def rebuild(self, references: list[FileRef]) -> None:
        """Adopt only verified known bytes; unknown/modified files remain protected."""
        with self.locked() as db:
            for reference in references:
                path = self.path(reference)
                if path.is_file() and not path.is_symlink():
                    verify(path, reference)
                    db.execute(
                        "INSERT OR IGNORE INTO entry(sha,size,path,evictable) VALUES (?,?,?,0)",
                        (reference.sha256, reference.size_bytes, str(path)),
                    )
            db.commit()

    def status(self) -> dict[str, Any]:
        # A status check must not initialize the cache or change access order.
        index = self.root / "cache.sqlite3"
        if not index.exists():
            intent = self.root / "intent.json"
            saved = json.loads(intent.read_text()) if intent.exists() else {}
            return {
                "bytes": 0,
                "entries": [],
                "pins": saved.get("pin", []),
                "viewers": saved.get("viewer", []),
            }
        with closing(
            sqlite3.connect(f"{index.resolve().as_uri()}?mode=ro", uri=True)
        ) as db:
            return {
                "bytes": (
                    db.execute("SELECT COALESCE(sum(size),0) FROM entry").fetchone()[0]
                ),
                "entries": (
                    db.execute(
                        "SELECT sha,size,used_seq,last_used_at,evictable FROM entry ORDER BY used_seq"
                    ).fetchall()
                ),
                "pins": db.execute("SELECT sha,name FROM pin").fetchall(),
                "viewers": db.execute("SELECT sha FROM viewer").fetchall(),
            }
