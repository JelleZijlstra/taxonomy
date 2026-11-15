"""Reviewable, resumable bulk retirement. Never writes the taxonomy catalog."""

import errno
import fcntl
import hashlib
import json
import os
import shutil
import sqlite3
from contextlib import ExitStack, closing
from dataclasses import asdict
from pathlib import Path
from typing import Any, Self

from .catalog import Catalog
from .checkpoints import validate_checkpoint
from .io import write_json
from .launchers import Launcher, safe_path
from .references import CapacityError, ConflictError, FileRef, verify
from .retention import contributions
from .service import Library, make_archive

FORMAT = "taxonomy-library-retirement"


def fingerprint(path: Path) -> list[int]:
    if path.is_symlink() or any(parent.is_symlink() for parent in path.parents):
        raise ConflictError(f"Symlink in original path: {path}")
    info = path.stat()
    if not path.is_file() or getattr(info, "st_flags", 0) & 0x40000000:
        raise ConflictError(f"Original is not a regular local file: {path}")
    return [info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns]


def cache_snapshot(library: Library) -> dict[str, Any]:
    """Read intent and cache files without creating or modifying bookkeeping."""
    root = library.cache.root
    sizes = {}
    for path in (root / "cache").rglob("*"):
        if path.is_file():
            library.cache.check_path(path)
            sizes[str(path)] = path.stat().st_size
    return {"sizes": sizes}


def plan_retirement(
    library: Library,
    manifest: dict[str, Any],
    launcher_root: Path,
    *,
    derived: dict[str, Any],
    max_bytes: int | None = None,
) -> dict[str, Any]:
    budget = (
        library.cache.max_bytes
        if max_bytes is None
        else min(max_bytes, library.cache.max_bytes)
    )
    if budget < 0:
        raise ValueError("Cache budget must be nonnegative")
    library.report("Scoring stored references and preparing retirement preview")
    weights = contributions(library.catalog.connection, derived)
    snapshot = cache_snapshot(library)
    rows: dict[str, dict[str, Any]] = {}
    paths: set[str] = set()
    for source in manifest["files"]:
        ref = library.catalog.primary(source["owner"], source["id"])
        if (
            ref is None
            or ref.sha256 != source["sha256"]
            or ref.size_bytes != source["size_bytes"]
        ):
            raise ConflictError("Migration manifest no longer matches primary files")
        row = rows.setdefault(
            ref.sha256, {"reference": asdict(ref), "originals": [], "weights": {}}
        )
        row["weights"].update(weights.get((source["owner"], source["id"]), {}))
        path = Path(source["source"])
        if not path.is_absolute() or path.is_relative_to(library.cache.root):
            raise ConflictError(
                "Original must be an absolute path outside managed library state"
            )
        if str(path) in paths:
            raise ConflictError("Duplicate source path in migration manifest")
        paths.add(str(path))
        info = fingerprint(path)
        if info[2] != ref.size_bytes:
            raise ConflictError(f"Original size changed: {path}")
        verified_mtime = source.get("mtime_ns")
        if verified_mtime is not None and info[3] != verified_mtime:
            raise ConflictError(
                f"Original changed since verified migration inventory: {path}"
            )
        row["originals"].append(
            {
                "path": str(path),
                "fingerprint": info,
                "verified_mtime_ns": verified_mtime,
                "ctime_ns": path.stat().st_ctime_ns,
                "owner": source["owner"],
                "id": source["id"],
                "score": sum(weights.get((source["owner"], source["id"]), {}).values()),
                "owner_state": library.catalog.owner_state(
                    source["owner"], source["id"]
                ),
            }
        )
    used = sum(snapshot["sizes"].values())
    for row in rows.values():
        ref = FileRef(**row["reference"])
        row["score"] = sum(row.pop("weights").values())
        target = library.cache.path(ref)
        row["cached"] = fingerprint(target) if target.exists() else None
        used -= snapshot["sizes"].get(str(target), 0)
        row["keep"] = False
    if used > budget:
        raise CapacityError("Existing cache exceeds the requested budget")
    ranked = sorted(
        rows.values(),
        key=lambda row: (
            -row["score"],
            row["reference"]["size_bytes"],
            row["reference"]["sha256"],
        ),
    )
    for row in ranked:
        if not row["keep"] and used + row["reference"]["size_bytes"] <= budget:
            row["keep"] = True
            used += row["reference"]["size_bytes"]
    plan = {
        "format": FORMAT,
        "version": 1,
        "catalog_uuid": library.catalog.settings["catalog_uuid"],
        "cache_root": str(library.cache.root.resolve()),
        "launcher_root": str(launcher_root.resolve()),
        "max_bytes": budget,
        "files": ranked,
        "summary": {
            "files": len(ranked),
            "retained_files": sum(row["keep"] for row in ranked),
            "remote_only_files": sum(not row["keep"] for row in ranked),
            "retained_bytes": sum(
                row["reference"]["size_bytes"] for row in ranked if row["keep"]
            ),
            "total_cache_bytes": used,
            "original_bytes": sum(
                row["reference"]["size_bytes"] * len(row["originals"]) for row in ranked
            ),
        },
    }
    # Preview validates all local receipts/associations/checkpoints, but no hashes
    # of PDFs, provider requests, cache writes, or file mutations occur here.
    validate_plan(library, plan, launcher_root)
    return plan


class RetirementChecks:
    def __init__(
        self, library: Library, launchers: Path, *, online: bool = False
    ) -> None:
        self.library = library
        self.launchers = launchers
        self.online = online
        self.stack = ExitStack()
        self.checkpoints: dict[str, tuple[dict[str, Any], Catalog]] = {}
        self.operations_stamp: int | None = None
        self.pending: set[int] = set()
        self.archive = library.archive

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *args: object) -> None:
        self.stack.close()

    def check(self, row: dict[str, Any]) -> None:
        library = self.library
        ref = FileRef(**row["reference"])
        if ref.file_id is None:
            raise ConflictError("Retirement requires a registered file")
        if library.catalog.file(ref.file_id) != ref:
            raise ConflictError("Catalog file changed since retirement preview")
        directory = library.cache.root / "operations"
        stamp = directory.stat().st_mtime_ns if directory.exists() else 0
        if stamp != self.operations_stamp:
            self.pending = {
                data["source_file"]
                for _, data in library.operation_records()
                if data.get("kind") == "edit"
                and data.get("state") != "complete"
                and isinstance(data.get("source_file"), int)
            }
            self.operations_stamp = stamp
        if ref.file_id in self.pending:
            raise ConflictError("Pending edit prevents retirement")
        job = json.loads(
            (library.cache.root / "jobs" / f"{ref.sha256}.json").read_text()
        )
        receipt = library.catalog.backup(ref)
        if (
            job.get("state") != "checkpoint_verified"
            or not ref.version_id
            or not receipt
        ):
            raise ConflictError("Original lacks verified backup/checkpoint receipts")
        if job.get("version_id") != ref.version_id or job.get("backup") != receipt:
            raise ConflictError("Migration receipts differ from catalog")
        if any(Path(path).exists() for path in job.get("work_copies", [])):
            raise ConflictError("Working copy prevents retirement")
        checkpoint = job["checkpoint"]
        sha = checkpoint["sha256"]
        if sha not in self.checkpoints:
            snapshot_ref = FileRef(
                sha,
                checkpoint["size_bytes"],
                "application/vnd.sqlite3",
                checkpoint["version_id"],
                namespace="catalog",
            )
            path = library.cache.root / "checkpoints" / f"{sha}.sqlite3"
            verify(path, snapshot_ref)
            restored = Catalog.open(path)
            self.stack.callback(restored.close)
            validate_checkpoint(restored)
            if (
                restored.settings["catalog_uuid"]
                != library.catalog.settings["catalog_uuid"]
                or checkpoint["catalog_uuid"]
                != library.catalog.settings["catalog_uuid"]
            ):
                raise ConflictError("Checkpoint belongs to another catalog")
            if self.online:
                if self.archive is None:
                    self.archive = make_archive()
                self.archive.stat(snapshot_ref)
                library.backup().stat(checkpoint["backup"])
            self.checkpoints[sha] = checkpoint, restored
        saved, restored = self.checkpoints[sha]
        if (
            saved != checkpoint
            or restored.file(ref.file_id) != ref
            or restored.backup(ref) != receipt
        ):
            raise ConflictError("Checkpoint receipts differ")
        for original in row["originals"]:
            owner, identity = original["owner"], original["id"]
            if job.get("originals", {}).get(original["path"]) != {
                "owner": owner,
                "owner_id": identity,
            }:
                raise ConflictError("Original is not covered by the migration journal")
            if (
                library.catalog.owner_state(owner, identity) != original["owner_state"]
                or library.catalog.primary(owner, identity) != ref
            ):
                raise ConflictError("Owner changed since retirement preview")
            for catalog in (library.catalog, restored):
                if not catalog.connection.execute(
                    "SELECT 1 FROM library_association WHERE owner_type=? AND owner_id=? AND file_id=?",
                    (owner, identity, ref.file_id),
                ).fetchone():
                    raise ConflictError("Checkpoint association missing")
            if owner == "article":
                state = original["owner_state"]
                launcher = safe_path(
                    self.launchers,
                    Path(state["path"] or "") / (state["name"] + ".taxonomy"),
                )
                if (
                    Launcher.read(
                        launcher, library.catalog.settings["catalog_uuid"]
                    ).article_id
                    != identity
                ):
                    raise ConflictError("Launcher points to another Article")


def sync_directory(path: Path) -> None:
    descriptor = os.open(path, os.O_RDONLY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def move_verified(
    source: Path, target: Path, ref: FileRef, min_free: int, temporary: Path
) -> None:
    """Same-volume rename; cross-volume copy is published before unlinking."""
    target.parent.mkdir(parents=True, exist_ok=True)
    try:
        source.rename(target)
    except OSError as exc:
        if exc.errno != errno.EXDEV:
            raise
        if temporary.is_symlink():
            raise ConflictError("Symlink in retirement staging") from exc
        temporary.unlink(
            missing_ok=True
        )  # Private scratch of this journaled operation.
        temporary.parent.mkdir(parents=True, exist_ok=True)
        if shutil.disk_usage(target.parent).free < min_free + ref.size_bytes:
            raise CapacityError(
                "Cross-volume copy would cross the free-space floor"
            ) from exc
        try:
            with temporary.open("xb") as output, source.open("rb") as incoming:
                shutil.copyfileobj(incoming, output)
                output.flush()
                os.fsync(output.fileno())
            verify(temporary, ref)
            temporary.rename(target)
            sync_directory(target.parent)
            verify(source, ref)
            source.unlink()
        finally:
            temporary.unlink(missing_ok=True)
    sync_directory(source.parent)
    sync_directory(target.parent)


def plan_id(plan: dict[str, Any]) -> str:
    return hashlib.sha256(json.dumps(plan, sort_keys=True).encode()).hexdigest()


def check_original(source: Path, original: dict[str, Any]) -> list[int]:
    info = fingerprint(source)
    if info != original["fingerprint"] or (
        "ctime_ns" in original and source.stat().st_ctime_ns != original["ctime_ns"]
    ):
        raise ConflictError(f"Original changed since preview: {source}")
    return info


def validate_plan(library: Library, plan: dict[str, Any], launcher_root: Path) -> None:
    if (
        plan.get("format"),
        plan.get("version"),
        plan.get("catalog_uuid"),
        plan.get("cache_root"),
        plan.get("launcher_root"),
    ) != (
        FORMAT,
        1,
        library.catalog.settings["catalog_uuid"],
        str(library.cache.root.resolve()),
        str(launcher_root.resolve()),
    ):
        raise ConflictError("Retirement plan belongs to another library")
    budget = min(plan["max_bytes"], library.cache.max_bytes)
    if budget < 0:
        raise CapacityError("Cache budget must be nonnegative")
    snapshot = cache_snapshot(library)
    required = sum(snapshot["sizes"].values())
    seen_paths: set[str] = set()
    seen_hashes: set[str] = set()
    directory = library.cache.root / "retirements" / plan_id(plan)
    with RetirementChecks(library, launcher_root) as checks:
        for row in plan["files"]:
            ref = FileRef(**row["reference"])
            if ref.sha256 in seen_hashes or not row["originals"]:
                raise ConflictError(
                    "Duplicate file or empty originals in retirement plan"
                )
            seen_hashes.add(ref.sha256)
            state_path = directory / f"{ref.sha256}.json"
            state = json.loads(state_path.read_text()) if state_path.exists() else {}
            if state and state.get("state") not in ("prepared", "complete"):
                raise ConflictError("Invalid retirement journal")
            target = library.cache.path(ref)
            if state.get("state") != "complete":
                checks.check(row)
                if row["keep"] and str(target) not in snapshot["sizes"]:
                    required += ref.size_bytes
                if not row["keep"] and target.exists():
                    if fingerprint(target) != row.get("cached"):
                        raise ConflictError("Cached file changed since preview")
                    required -= snapshot["sizes"][str(target)]
            for original in row["originals"]:
                source = Path(original["path"])
                if (
                    str(source) in seen_paths
                    or not source.is_absolute()
                    or source.is_relative_to(library.cache.root)
                ):
                    raise ConflictError("Unsafe or duplicate original path")
                seen_paths.add(str(source))
                if source.exists() or source.is_symlink():
                    if state.get("state") == "complete":
                        raise ConflictError(
                            "Retired original reappeared; review required"
                        )
                    check_original(source, original)
                elif not state or (
                    state.get("state") != "complete"
                    and row["keep"]
                    and not target.exists()
                ):
                    raise ConflictError(
                        f"Original missing without completed retirement: {source}"
                    )
    if required > budget:
        raise CapacityError("Existing cache plus retained files exceed the budget")


class CacheInventory:
    """Scan once; rescan only after another cache user commits changes."""

    def __init__(self, library: Library, watcher: sqlite3.Connection) -> None:
        self.library = library
        self.watcher = watcher
        self.version = -1
        self.paths: dict[str, int] = {}
        self.bytes = 0

    def total(self) -> int:
        version = self.watcher.execute("PRAGMA data_version").fetchone()[0]
        if version != self.version:
            self.paths = cache_snapshot(self.library)["sizes"]
            self.bytes = sum(self.paths.values())
            self.version = version
        return self.bytes

    def committed(self, path: Path, size: int) -> None:
        self.bytes += size - self.paths.get(str(path), 0)
        self.paths[str(path)] = size
        self.version = self.watcher.execute("PRAGMA data_version").fetchone()[0]


def apply_retirement(
    library: Library, plan: dict[str, Any], launcher_root: Path
) -> None:
    library.report("Validating retirement plan and local checkpoint coverage")
    validate_plan(library, plan, launcher_root)
    budget = min(plan["max_bytes"], library.cache.max_bytes)
    rows = plan["files"]
    if sum(row["reference"]["size_bytes"] for row in rows if row["keep"]) > budget:
        raise CapacityError("Retained files exceed cache budget")
    identifier = plan_id(plan)
    directory = library.cache.root / "retirements" / identifier
    library.cache.root.mkdir(parents=True, exist_ok=True)
    with (library.cache.root / "migration.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise ConflictError("Another migration or retirement is running") from exc
        with library.cache.locked():
            pass  # Create the local cache index only on explicit apply.
        with (
            RetirementChecks(library, launcher_root, online=True) as checks,
            closing(
                sqlite3.connect(
                    f"{(library.cache.root / 'cache.sqlite3').resolve().as_uri()}?mode=ro",
                    uri=True,
                )
            ) as watcher,
        ):
            inventory = CacheInventory(library, watcher)
            # Remove remote-only originals first, releasing space before any copies.
            for number, row in enumerate(sorted(rows, key=lambda row: row["keep"]), 1):
                ref = FileRef(**row["reference"])
                state_path = directory / f"{ref.sha256}.json"
                state = (
                    json.loads(state_path.read_text()) if state_path.exists() else {}
                )
                with library.cache.locked() as db:
                    if state.get("state") == "complete":
                        if any(
                            Path(original["path"]).exists()
                            for original in row["originals"]
                        ):
                            raise ConflictError(
                                "Retired original reappeared; review required"
                            )
                        db.executemany(
                            "DELETE FROM source WHERE sha=? AND path=?",
                            [
                                (ref.sha256, original["path"])
                                for original in row["originals"]
                            ],
                        )
                        db.commit()
                        continue
                    if number == 1 or ref.size_bytes >= 100_000_000:
                        library.report(
                            f"Retirement {number}/{len(rows)}: {'retain' if row['keep'] else 'remote only'}; {ref.size_bytes / 1e6:.1f} MB"
                        )
                    checks.check(row)
                    target = library.cache.path(ref)
                    library.cache.check_path(target)
                    if target.exists():
                        verify(target, ref)
                        if not row["keep"] and fingerprint(target) != row.get("cached"):
                            raise ConflictError("Cached file changed since preview")
                    originals = row["originals"]
                    for original in originals:
                        source = Path(original["path"])
                        if (
                            source.is_relative_to(library.cache.root)
                            or not source.is_absolute()
                        ):
                            raise ConflictError("Unsafe original path")
                        if source.exists():
                            info = check_original(source, original)
                            # Trust unchanged size/mtime from the hashed migration
                            # inventory, not merely the new retirement preview.
                            # Older plans lacking that evidence retain full hashing.
                            if original.get("verified_mtime_ns") is None:
                                verify(source, ref)
                            elif info[2:] != [
                                ref.size_bytes,
                                original["verified_mtime_ns"],
                            ]:
                                raise ConflictError(
                                    "Original differs from verified inventory"
                                )
                        elif not state or (row["keep"] and not target.exists()):
                            raise ConflictError(
                                f"Original missing without completed retirement: {source}"
                            )
                    if row["keep"] and not target.exists():
                        total = inventory.total()
                        if total + ref.size_bytes > budget:
                            raise CapacityError(
                                "Cache changed since preview; regenerate the plan"
                            )
                    temporary = directory / f"{ref.sha256}.copy"
                    library.cache.check_path(temporary)
                    if state.get("state") == "prepared":
                        temporary.unlink(missing_ok=True)
                    if (
                        row["keep"]
                        and shutil.disk_usage(library.cache.root).free
                        < library.cache.min_free_bytes
                    ):
                        raise CapacityError("Free space is below the configured floor")
                    inventory.total()
                    write_json(state_path, {"state": "prepared"})
                    if not row["keep"] and target.exists():
                        library.cache._remove_hardlink_views(ref.sha256, target)
                        target.unlink()
                        sync_directory(target.parent)
                        db.execute("DELETE FROM entry WHERE sha=?", (ref.sha256,))
                    for original in originals:
                        source = Path(original["path"])
                        if not source.exists():
                            db.execute(
                                "DELETE FROM source WHERE sha=? AND path=?",
                                (ref.sha256, str(source)),
                            )
                            continue
                        check_original(source, original)
                        if row["keep"] and not target.exists():
                            move_verified(
                                source,
                                target,
                                ref,
                                library.cache.min_free_bytes,
                                temporary,
                            )
                        else:
                            source.unlink()
                            sync_directory(source.parent)
                        db.execute(
                            "DELETE FROM source WHERE sha=? AND path=?",
                            (ref.sha256, str(source)),
                        )
                    if row["keep"]:
                        target.chmod(0o444)
                        db.execute(
                            "INSERT OR IGNORE INTO entry(sha,size,path,evictable) VALUES (?,?,?,1)",
                            (ref.sha256, ref.size_bytes, str(target)),
                        )
                    db.commit()
                    if row["keep"]:
                        inventory.committed(target, ref.size_bytes)
                    else:
                        inventory.committed(target, 0)
                    write_json(state_path, {"state": "complete"})
                    if number % 100 == 0 or number == len(rows):
                        library.cache.save_intent(db)
                        inventory.version = watcher.execute(
                            "PRAGMA data_version"
                        ).fetchone()[0]
                if number % 100 == 0 or number == len(rows):
                    library.report(f"Retirement: {number}/{len(rows)} files complete")
        with library.cache.locked() as db:
            library.cache.save_intent(db)
    library.report("Bulk retirement complete")
