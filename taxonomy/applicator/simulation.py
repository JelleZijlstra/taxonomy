"""Run recommendation cleanup against a disposable, consistent SQLite snapshot.

This file is also the worker entry point. Keep its top-level imports stdlib-only:
install write/network guards before importing taxonomy in the child process.
"""

from __future__ import annotations

import configparser
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from collections import Counter
from contextlib import closing
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, unquote, urlsplit


def snapshot_database(source: Path, destination: Path) -> None:
    """SQLite backup includes committed WAL state; never open the source writable."""
    if source.resolve() == destination.resolve():
        raise ValueError("snapshot destination must differ from the source")
    if destination.exists():
        raise ValueError("snapshot destination must be a new file")
    with (
        closing(
            sqlite3.connect(source.resolve().as_uri() + "?mode=ro", uri=True)
        ) as origin,
        closing(sqlite3.connect(destination)) as target,
    ):
        origin.backup(target)


def run_simulation(manifest: Path) -> None:
    from taxonomy.config import get_options

    options = get_options()
    if not options.use_sqlite or not options.db_filename.is_file():
        raise ValueError("--simulate-apply requires an existing SQLite database")
    # Refuse file intake rather than copying/moving originals in a simulation.
    for number, line in enumerate(manifest.read_text().splitlines(), 1):
        if not line.strip():
            continue
        action = json.loads(line).get("action")
        if action in {
            "create_article",
            "create_item_file",
            "replace_article_file",
            "move_to_not_cataloged",
        }:
            raise ValueError(
                f"line {number}: --simulate-apply does not support file intake "
                f"action {action!r}; use virtual lint for this manifest"
            )
    with tempfile.TemporaryDirectory(prefix="taxonomy-simulation-") as directory:
        root = Path(directory).resolve()
        database = root / "taxonomy.db"
        snapshot_database(options.db_filename, database)
        staged_manifest = root / "recommendations.jsonl"
        shutil.copyfile(manifest, staged_manifest)
        # Preserve absolute read paths, but keep all mutable database state local.
        section = {
            key: str(value.resolve())
            for key, value in options._asdict().items()
            if isinstance(value, Path)
        }
        section.update(use_sqlite="true", db_filename=str(database))
        derived = root / "derived.data"
        if options.derived_data_filename.is_file():
            shutil.copyfile(options.derived_data_filename, derived)
        section["derived_data_filename"] = str(derived)
        parser = configparser.ConfigParser(interpolation=None)
        parser["taxonomy"] = section
        config_path = root / "taxonomy.ini"
        with config_path.open("w") as stream:
            parser.write(stream)
        env = dict(os.environ)
        env.pop("TAXONOMY_DB_FILENAME", None)
        repo = Path(__file__).resolve().parents[2]
        env.update(
            TAXONOMY_CONFIG_FILE=str(config_path),
            CLIRM_READONLY="0",  # Child only; its sole writable DB is the snapshot.
            TAXONOMY_NO_NETWORK="1",
            PYTHONDONTWRITEBYTECODE="1",
            PYTHONPATH=os.pathsep.join(
                filter(None, (str(repo), env.get("PYTHONPATH")))
            ),
        )
        print(
            "SIMULATION_START disposable SQLite snapshot; live database read-only; "
            "offline; no interactive editing",
            flush=True,
        )
        completed = subprocess.run(
            [sys.executable, str(Path(__file__).resolve()), str(root)],
            env=env,
            cwd=root,
            stdin=subprocess.DEVNULL,
            check=False,
        )
        if completed.returncode:
            raise ValueError(
                f"simulation failed (exit {completed.returncode}); snapshot discarded; "
                "live database unchanged"
            )
    print("SIMULATION_END snapshot discarded; live database unchanged")


def install_worker_guards(root: Path) -> list[str]:
    """Guard trusted cleanup code against writing source files or using the network."""
    root = root.resolve(strict=True)
    blocked: list[str] = []

    def inside(path: Any) -> bool:
        if isinstance(path, int):
            return False
        return Path(os.fsdecode(path)).resolve().is_relative_to(root)

    def reject(event: str, detail: Any) -> None:
        message = f"simulation blocked {event}: {detail!r}"
        blocked.append(message)
        raise PermissionError(message)

    def audit(event: str, args: tuple[Any, ...]) -> None:
        if event == "open":
            path, _mode, flags = args
            if flags & (
                os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND
            ):
                if not inside(path):
                    reject(event, path)
        elif event == "sqlite3.connect":
            path = os.fsdecode(args[0])
            if path == ":memory:":
                return
            if path.startswith("file:"):
                url = urlsplit(path)
                if parse_qs(url.query).get("mode") == ["ro"]:
                    return
                path = unquote(url.path)
            if not inside(path):
                reject(event, path)
        elif event in {
            "os.remove",
            "os.rmdir",
            "os.mkdir",
            "os.chmod",
            "os.chown",
            "os.truncate",
            "os.utime",
        }:
            if not inside(args[0]):
                reject(event, args[0])
        elif event in {"os.rename", "os.link", "os.symlink"}:
            if not all(inside(path) for path in args[:2]):
                reject(event, args[:2])
        elif event in {
            "socket.connect",
            "socket.getaddrinfo",
            "subprocess.Popen",
            "os.system",
            "os.exec",
            "os.posix_spawn",
            "os.fork",
            "builtins.input",
            "sqlite3.enable_load_extension",
            "sqlite3.load_extension",
        }:
            reject(event, args[:1])

    # Caches may be read, but an ordinary sqlite.connect must not grant them writes.
    connect = sqlite3.connect

    def guarded_connect(database: Any, *args: Any, **kwargs: Any) -> sqlite3.Connection:
        path = os.fsdecode(database)
        if path != ":memory:" and not path.startswith("file:") and not inside(path):
            database = Path(path).resolve().as_uri() + "?mode=ro"
            kwargs["uri"] = True
        connection = connect(database, *args, **kwargs)

        def authorize(
            action: int,
            arg1: str | None,
            _arg2: str | None,
            _database: str | None,
            _trigger: str | None,
        ) -> int:
            # ATTACH (including VACUUM INTO) could bypass connection audit events.
            if action == sqlite3.SQLITE_ATTACH:
                blocked.append(f"simulation blocked SQLite ATTACH: {arg1!r}")
                return sqlite3.SQLITE_DENY
            return sqlite3.SQLITE_OK

        connection.set_authorizer(authorize)
        return connection

    sqlite3.connect = guarded_connect  # type: ignore[assignment]
    sys.addaudithook(audit)
    return blocked


def worker(root: Path) -> int:
    root = root.resolve(strict=True)
    expected_database = root / "taxonomy.db"
    config_path = root / "taxonomy.ini"
    if (
        not expected_database.is_file()
        or expected_database.is_symlink()
        or os.environ.get("TAXONOMY_CONFIG_FILE") != str(config_path)
        or os.environ.get("CLIRM_READONLY") != "0"
    ):
        raise ValueError("worker requires its isolated snapshot and configuration")
    blocked = install_worker_guards(root)
    from scripts import apply_recommendations as app
    from taxonomy.applicator.proposals import ProposedModel, get_skipped_lints
    from taxonomy.config import get_options
    from taxonomy.db.models.base import LintConfig, LintResource
    from taxonomy.db.models.lint import count_lint_codes

    if get_options().db_filename.resolve() != expected_database:
        raise ValueError("worker configuration does not point to the snapshot")
    recommendations = app.read_recommendations(root / "recommendations.jsonl")
    if (
        recommendations.article_rows
        or recommendations.item_file_rows
        or recommendations.staged_file_rows
    ):
        raise ValueError("simulation supports database-only manifests, not file intake")
    plans = app.build_plans(recommendations)
    initial = app.execute_plans(plans, apply=True)
    cfg = LintConfig(
        interactive=False, available_resources=frozenset({LintResource.SLOW})
    )
    created: Counter[str] = Counter()

    def record_creation(obj: Any) -> None:
        created[type(obj).__name__] += 1

    events = {
        id(event): event
        for model in app.AppliedObjectRecorder._all_model_classes()
        if (event := getattr(model, "creation_event", None)) is not None
    }
    for event in events.values():
        event.handlers.append(record_creation)
    try:
        result = app.cleanup_applied_objects(
            initial, interactive=False, lint_config=cfg
        )
    finally:
        for event in events.values():
            event.handlers.remove(record_creation)
    for obj, messages in result.remaining:
        label = getattr(obj, obj.label_field, None)
        print(
            f"SIMULATION_ISSUES model={type(obj).__name__} snapshot_id={obj.id} label={label!r}"
        )
        for message in messages:
            print(f"- {message}")
    skipped = get_skipped_lints(
        tuple(ProposedModel(obj, ()) for obj in result.objects), cfg=cfg
    )
    for model, resources in sorted(skipped.items()):
        for resource, labels in sorted(resources.items()):
            print(
                f"SIMULATION_INCOMPLETE model={model} "
                f"{resource.value}_incomplete_lints={','.join(labels)}"
            )
    for message in dict.fromkeys(blocked):
        print(f"SIMULATION_INCOMPLETE {message}")
    for message in result.failures:
        print(f"SIMULATION_ERROR {message}")
    summary = {
        "objects_checked": len(result.objects),
        "objects_with_issues": len(result.remaining),
        "remaining_messages": sum(len(messages) for _, messages in result.remaining),
        "remaining_by_code": dict(
            count_lint_codes(
                message for _, messages in result.remaining for message in messages
            )
        ),
        "structured_fixes_applied": result.fixes_applied,
        "created_by_cleanup": dict(created),
        "cleanup_limit_reached": result.limit_reached,
        "errors": len(result.failures),
        "blocked_operations": len(blocked),
        "offline": True,
        "live_database_writes": 0,
    }
    print("SIMULATION_SUMMARY " + json.dumps(summary, sort_keys=True))
    return int(bool(result.failures or result.limit_reached or blocked))


if __name__ == "__main__":
    raise SystemExit(worker(Path(sys.argv[1])))
