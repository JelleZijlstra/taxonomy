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
from collections.abc import Iterator
from contextlib import closing, contextmanager
from dataclasses import replace
from pathlib import Path
from typing import TYPE_CHECKING, Any
from unittest.mock import patch
from urllib.parse import parse_qs, unquote, urlsplit

if TYPE_CHECKING:
    from scripts.apply_recommendations import AnyRecommendationPlans
    from taxonomy.db.models import Article, ItemFile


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
    # Replacement/discard actions are separate from catalog intake.
    for number, line in enumerate(manifest.read_text().splitlines(), 1):
        if not line.strip():
            continue
        action = json.loads(line).get("action")
        if action in {"replace_article_file", "move_to_not_cataloged"}:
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
        section.update(
            library_mode=options.library_mode,
            library_bucket=options.library_bucket,
            library_region=options.library_region,
            library_state_path=str(root / "library"),
            launcher_path=str(root / "launchers"),
        )
        # Even offline BHL lookups may initialize their cache directory. Keep
        # this mutable cache inside the guarded workspace, like extracted text.
        section["data_path"] = str(root / "data")
        (root / "data").mkdir()
        section["pdf_text_path"] = str(root / "pdf_text")
        section["search_db_filename"] = str(root / "search.db")
        # Intake stores extracted pages here. Simulation does not run full-text
        # searches, so it needs neither the live index nor its FTS tables.
        with closing(sqlite3.connect(root / "search.db")) as search:
            search.execute(
                "CREATE TABLE pages (article_id INTEGER NOT NULL, "
                "page_num INTEGER NOT NULL, year INTEGER, text TEXT, "
                "PRIMARY KEY (article_id, page_num))"
            )
        temporary = root / "tmp"
        temporary.mkdir()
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
            TMPDIR=str(temporary),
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
    pdftotext = shutil.which("pdftotext")

    def inside(path: Any) -> bool:
        if isinstance(path, int):
            return False
        return Path(os.fsdecode(path)).resolve().is_relative_to(root)

    def reject(event: str, detail: Any) -> None:
        message = f"simulation blocked {event}: {detail!r}"
        blocked.append(message)
        raise PermissionError(message)

    def is_pdf_extraction(args: tuple[Any, ...]) -> bool:
        executable, command, _cwd, env = args
        if pdftotext is None or not isinstance(command, (list, tuple)):
            return False
        # Permit only the PDFSource command, with a private output file. Other
        # subprocesses remain prohibited, including shells and PDF renderers.
        if env is not None or shutil.which(os.fsdecode(executable)) != pdftotext:
            return False
        if len(command) < 5:
            return False
        flags = list(command[1:-2])
        if flags[-1:] == ["-layout"]:
            flags.pop()
        if len(flags) not in {2, 4} or flags[0] != "-f":
            return False
        if len(flags) == 4 and flags[2] != "-l":
            return False
        if not all(str(value).isdigit() and int(value) > 0 for value in flags[1::2]):
            return False
        return Path(command[-2]).is_file() and inside(command[-1])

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
        elif event == "subprocess.Popen" and is_pdf_extraction(args):
            return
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


@contextmanager
def isolated_intake(
    plans: AnyRecommendationPlans, root: Path
) -> Iterator[AnyRecommendationPlans]:
    """Run ordinary intake on copies, resolving installed files inside the worker."""
    from scripts.apply_recommendations import UnifiedRecommendationPlan
    from taxonomy.db.models import Article, ItemFile

    if not isinstance(plans, UnifiedRecommendationPlan):
        yield plans
        return

    paths: dict[Path, Path] = {}

    def copy_path(path: Path | None) -> Path | None:
        if path is None:
            return None
        key = path.resolve()
        if key not in paths:
            target = root / "files" / str(len(paths)) / path.name
            target.parent.mkdir(parents=True)
            if path.exists():
                shutil.copy2(path, target)
            paths[key] = target
        return paths[key]

    article_plan = replace(
        plans.article,
        actions=tuple(
            replace(
                action,
                source_path=copy_path(action.source_path),
                destination_path=copy_path(action.destination_path),
            )
            for action in plans.article.actions
        ),
    )
    item_actions = []
    for action in plans.item_file.actions:
        source = copy_path(action.source_path)
        destination = copy_path(action.destination_path)
        assert source is not None and destination is not None
        item_actions.append(
            replace(action, source_path=source, destination_path=destination)
        )
    item_plan = replace(plans.item_file, actions=tuple(item_actions))
    article_path = Article.get_path
    item_path = ItemFile.get_path

    def get_article_path(article: Article) -> Path:
        original = article_path(article)
        return paths.get(original.resolve(), original)

    def get_item_path(item: ItemFile) -> Path:
        original = item_path(item)
        return paths.get(original.resolve(), original)

    # Planning used the real, read-only filesystem, including its stale-state
    # checks. Only execution and subsequent lint see these private file copies.
    with (
        patch.object(Article, "get_path", get_article_path),
        patch.object(ItemFile, "get_path", get_item_path),
    ):
        yield replace(plans, article=article_plan, item_file=item_plan)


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
    from taxonomy.config import get_options

    if get_options().db_filename.resolve() != expected_database:
        raise ValueError("worker configuration does not point to the snapshot")
    recommendations = app.read_recommendations(root / "recommendations.jsonl")
    if recommendations.staged_file_rows:
        raise ValueError("simulation does not support file replacement or discard")
    plans = app.build_plans(recommendations)
    with isolated_intake(plans, root) as private_plans:
        return execute_and_lint(private_plans, blocked)


def execute_and_lint(plans: AnyRecommendationPlans, blocked: list[str]) -> int:
    from scripts import apply_recommendations as app
    from taxonomy.applicator.proposals import ProposedModel, get_skipped_lints
    from taxonomy.db.models.base import LintConfig, LintResource
    from taxonomy.db.models.lint import count_lint_codes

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
