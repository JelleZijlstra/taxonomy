import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
import sys
from contextlib import closing
from pathlib import Path
from typing import Any

import pymupdf
import pytest

from scripts import apply_recommendations as app
from taxonomy import config
from taxonomy.applicator import simulation
from taxonomy.db.constants import (
    AgeClass,
    ArticleKind,
    ArticleType,
    Group,
    NomenclatureStatus,
    Rank,
    Status,
)
from taxonomy.db.models import Article, Name, Taxon
from taxonomy.library.cache import Cache
from taxonomy.library.catalog import Catalog, migrate
from taxonomy.library.references import FileRef


def test_snapshot_includes_committed_wal_and_leaves_source_unchanged(
    tmp_path: Path,
) -> None:
    source = tmp_path / "source.db"
    with sqlite3.connect(source) as connection:
        connection.execute("PRAGMA journal_mode=WAL")
        connection.execute("CREATE TABLE example (value)")
        connection.execute("INSERT INTO example VALUES (1)")
        connection.commit()
        simulation.snapshot_database(source, tmp_path / "copy.db")
        with sqlite3.connect(tmp_path / "copy.db") as copy:
            assert copy.execute("SELECT value FROM example").fetchall() == [(1,)]
            copy.execute("INSERT INTO example VALUES (2)")
        assert connection.execute("SELECT value FROM example").fetchall() == [(1,)]
    with pytest.raises(ValueError, match="must differ"):
        simulation.snapshot_database(source, source)


def test_worker_guards_block_source_writes_network_and_processes(
    tmp_path: Path,
) -> None:
    root = tmp_path / "worker"
    root.mkdir()
    source = tmp_path / "source.txt"
    source.write_text("unchanged")
    database = tmp_path / "source.db"
    with sqlite3.connect(database) as connection:
        connection.execute("CREATE TABLE example (value)")
    script = r"""
import os, pathlib, runpy, socket, sqlite3, subprocess, sys
api = runpy.run_path(sys.argv[1])
root, source, database = map(pathlib.Path, sys.argv[2:])
blocked = api['install_worker_guards'](root)
for operation in [
    lambda: source.write_text('bad'),
    lambda: source.unlink(),
    lambda: source.rename(root / 'moved'),
    lambda: os.symlink(source, root / 'alias'),
    lambda: subprocess.run([sys.executable, '-c', 'pass']),
    lambda: socket.getaddrinfo('example.org', 80),
]:
    try:
        operation()
    except PermissionError:
        pass
    else:
        raise AssertionError('unguarded mutation')
with sqlite3.connect(database) as connection:
    assert connection.execute('SELECT * FROM example').fetchall() == []
    try:
        connection.execute('INSERT INTO example VALUES (1)')
    except sqlite3.OperationalError as exc:
        assert 'readonly' in str(exc)
    else:
        raise AssertionError('wrote source database')
(root / 'allowed.txt').write_text('scratch')
assert len(blocked) == 6
with sqlite3.connect(root / 'private.db') as connection:
    try:
        connection.execute('ATTACH DATABASE ? AS source', (str(database),))
    except sqlite3.DatabaseError as exc:
        assert 'authorized' in str(exc)
    else:
        raise AssertionError('attached external database writable')
assert len(blocked) == 7
"""
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            script,
            str(simulation.__file__),
            str(root),
            str(source),
            str(database),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert source.read_text() == "unchanged"


def _fixture_database(path: Path) -> None:
    with sqlite3.connect(path) as connection:
        for model in app.AppliedObjectRecorder._all_model_classes():
            if not hasattr(model, "clirm_table_name"):
                continue
            fields = {field.name for field in model.clirm_fields.values()} - {"id"}
            columns = ", ".join(f'"{name}"' for name in sorted(fields))
            connection.execute(
                f'CREATE TABLE IF NOT EXISTS "{model.clirm_table_name}" '
                f'(id INTEGER PRIMARY KEY{", " if columns else ""}{columns})'
            )

        def insert(model: Any, **values: Any) -> None:
            columns = [
                "id" if key == "id" else model.clirm_fields[key].name for key in values
            ]
            quoted = ", ".join(f'"{name}"' for name in columns)
            connection.execute(
                f'INSERT INTO "{model.clirm_table_name}" ({quoted}) '
                f'VALUES ({", ".join("?" for _ in columns)})',
                tuple(values.values()),
            )

        for identity, year in [(10, "1800"), (11, "1900")]:
            insert(
                Article,
                id=identity,
                name=f"Source {year}",
                year=year,
                kind=ArticleKind.no_copy,
                type=ArticleType.JOURNAL,
                author_tags="[]",
            )
        for identity, name, rank in [
            (1, "Mus testus", Rank.species),
            (2, "Mus", Rank.genus),
            (3, "Rattus", Rank.genus),
        ]:
            insert(
                Taxon,
                id=identity,
                valid_name=name,
                rank=rank,
                age=AgeClass.extant,
                base_name=identity,
                parent=2 if identity == 1 else None,
            )
            insert(
                Name,
                id=identity,
                root_name=name.split()[-1],
                original_name=name,
                corrected_original_name=name,
                group=Group.species if identity == 1 else Group.genus,
                status=Status.valid,
                nomenclature_status=NomenclatureStatus.available,
                taxon=identity,
                original_citation=10,
                year="1800",
                page_described="1",
                original_rank=rank,
                original_parent=2 if identity == 1 else None,
                author_tags="[]",
                tags="[]",
                type_tags="[]",
            )


def test_snapshot_cleanup_sees_new_ces_creates_variant_and_transfers_details(
    tmp_path: Path,
) -> None:
    source = tmp_path / "source.db"
    _fixture_database(source)
    before = hashlib.sha256(source.read_bytes()).hexdigest()
    root = tmp_path / "simulation"
    root.mkdir()
    simulation.snapshot_database(source, root / "taxonomy.db")
    config = root / "taxonomy.ini"
    config.write_text(
        f"[taxonomy]\nuse_sqlite=true\ndb_filename={root / 'taxonomy.db'}\n"
    )
    rows = []
    for ref, name, rank, article, mapped_name, parent, locality in [
        ("genus", "Rattus", "genus", 11, 3, None, None),
        (
            "combination",
            "Rattus testus",
            "species",
            11,
            1,
            {"model": "ClassificationEntry", "ref": "genus"},
            None,
        ),
        ("original", "Mus testus", "species", 10, 1, None, "Quoted type locality"),
    ]:
        rows.append(
            {
                "schema_version": 2,
                "action": "create_object",
                "confidence": "high",
                "reason": "Regression fixture",
                "evidence": [{"kind": "source", "text": "Fixture"}],
                "object": {"model": "ClassificationEntry", "ref": ref, "label": name},
                "match": {
                    "article": {
                        "model": "Article",
                        "id": article,
                        "label": f"Source {1800 if article == 10 else 1900}",
                    },
                    "name": name,
                    "rank": rank,
                    "page": "1",
                    "parent": parent,
                },
                "values": {
                    "article": {
                        "model": "Article",
                        "id": article,
                        "label": f"Source {1800 if article == 10 else 1900}",
                    },
                    "mapped_name": {
                        "model": "Name",
                        "id": mapped_name,
                        "label": "Mus testus" if mapped_name == 1 else "Rattus",
                    },
                    "name": name,
                    "rank": rank,
                    "page": "1",
                    "parent": parent,
                    "type_locality": locality,
                },
            }
        )
    (root / "recommendations.jsonl").write_text(
        "".join(json.dumps(row) + "\n" for row in rows)
    )
    # Use real CE/Name inference and structured creation against actual SQLite.
    # Unrelated taxonomy lints need a complete biological fixture and are excluded.
    code = r"""
import sys
from pathlib import Path
from taxonomy.applicator.simulation import worker
from taxonomy.db.models import Name, ClassificationEntry
from taxonomy.db.models.name.lint.variants import infer_name_variants
from taxonomy.db.models.name.lint.ce_mapping import infer_tags_from_mapped_entries
from taxonomy.db.models.classification_entry.lint import check_mapped_name
def name_lint(self, cfg):
    yield from self._process_lint_results(infer_name_variants.linter(self, cfg), cfg)
    yield from self._process_lint_results(infer_tags_from_mapped_entries.linter(self, cfg), cfg)
def ce_lint(self, cfg):
    yield from self._process_lint_results(check_mapped_name.linter(self, cfg), cfg)
Name.general_lint = name_lint
ClassificationEntry.general_lint = ce_lint
raise SystemExit(worker(Path(sys.argv[1])))
"""
    env = dict(
        os.environ,
        CLIRM_READONLY="0",
        TAXONOMY_CONFIG_FILE=str(config),
        TAXONOMY_NO_NETWORK="1",
        PYTHONDONTWRITEBYTECODE="1",
    )
    env.pop("TAXONOMY_DB_FILENAME", None)
    result = subprocess.run(
        [sys.executable, "-c", code, str(root)],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    summary = json.loads(
        next(
            line.removeprefix("SIMULATION_SUMMARY ")
            for line in result.stdout.splitlines()
            if line.startswith("SIMULATION_SUMMARY ")
        )
    )
    assert summary["created_by_cleanup"] == {"Name": 1}
    assert summary["remaining_messages"] == 0
    with sqlite3.connect(root / "taxonomy.db") as connection:
        (variant,) = connection.execute(
            "SELECT id FROM name WHERE corrected_original_name='Rattus testus'"
        ).fetchone()
        assert connection.execute(
            "SELECT mapped_name_id FROM classification_entry WHERE name='Rattus testus'"
        ).fetchone() == (variant,)
        (tags,) = connection.execute("SELECT type_tags FROM name WHERE id=1").fetchone()
        assert "Quoted type locality" in tags
    assert hashlib.sha256(source.read_bytes()).hexdigest() == before


@pytest.mark.parametrize("invalid", [False, True])
def test_simulation_launcher_keeps_parent_readonly_and_discards_snapshot(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capfd: pytest.CaptureFixture[str],
    *,
    invalid: bool,
) -> None:
    source = tmp_path / "source.db"
    _fixture_database(source)
    before = hashlib.sha256(source.read_bytes()).hexdigest()
    manifest = tmp_path / "recommendations.jsonl"
    manifest.write_text(
        ""
        if invalid
        else json.dumps(
            {
                "schema_version": 2,
                "action": "manual_review",
                "confidence": "high",
                "reason": "Fixture manual decision",
                "evidence": [{"kind": "source", "text": "Fixture"}],
                "object": {"model": "Name", "id": 1, "label": "Mus testus"},
            }
        )
        + "\n"
    )
    monkeypatch.setattr(
        config,
        "get_options",
        lambda: config.Options(
            db_filename=source,
            use_sqlite=True,
            derived_data_filename=tmp_path / "absent",
        ),
    )
    monkeypatch.setenv("CLIRM_READONLY", "1")
    # A conflicting inherited override must not point the worker at the source.
    monkeypatch.setenv("TAXONOMY_DB_FILENAME", str(source))
    real_run = subprocess.run
    roots = []

    def run(*args: Any, **kwargs: Any) -> Any:
        root = Path(kwargs["cwd"])
        roots.append(root)
        worker_options = config.parse_config_file(root / "taxonomy.ini")
        assert worker_options.data_path == root / "data"
        assert worker_options.data_path.is_dir()
        return real_run(*args, **kwargs)

    monkeypatch.setattr(subprocess, "run", run)
    if invalid:
        with pytest.raises(ValueError, match="snapshot discarded"):
            simulation.run_simulation(manifest)
    else:
        simulation.run_simulation(manifest)
    assert all(not root.exists() for root in roots)
    assert os.environ["CLIRM_READONLY"] == "1"
    assert hashlib.sha256(source.read_bytes()).hexdigest() == before
    output = capfd.readouterr().out
    if not invalid:
        assert '"live_database_writes": 0' in output
        assert "SIMULATION_END snapshot discarded" in output


@pytest.mark.skipif(shutil.which("pdftotext") is None, reason="requires pdftotext")
@pytest.mark.parametrize("source_kind", ["cache", "staging", "registered", "index"])
def test_simulation_reads_shared_item_pdf_and_indexes_privately(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, source_kind: str
) -> None:
    with pymupdf.open() as document:
        document.new_page().insert_text((72, 72), "Shared cache test text")
        pdf = document.tobytes()
    reference = FileRef(hashlib.sha256(pdf).hexdigest(), len(pdf))
    source = tmp_path / "source.db"
    _fixture_database(source)
    with closing(sqlite3.connect(source)) as connection:
        migrate(connection, bucket="test-bucket", region="test-region")
        with connection:
            connection.execute(
                "INSERT INTO citation_group (id, name, type, deleted, tags) "
                "VALUES (1, 'Test Journal', ?, 0, '[]')",
                (ArticleType.JOURNAL,),
            )
            connection.execute(
                "INSERT INTO item_file (id, filename, volume, citation_group_id, tags) "
                "VALUES (1, 'volume.pdf', '1', 1, '[]')"
            )
        catalog = Catalog(connection, writable=True)
        registered = catalog.register(reference)
        catalog.promote("item_file", 1, registered, expected=None, reason="Test PDF")
    source_before = source.read_bytes()
    shared = Cache(tmp_path / "shared", min_free_bytes=0)
    if source_kind == "cache":
        with shared.acquire(
            reference, lambda path: path.write_bytes(pdf), use=False
        ) as path:
            backing = path
    elif source_kind == "staging":
        with shared.locked():
            backing = shared.staging_path(reference)
            backing.parent.mkdir()
            backing.write_bytes(pdf)
    else:
        backing = tmp_path / "original.pdf"
        backing.write_bytes(pdf)
        shared.register_source(reference, backing)
        if source_kind == "index":
            (shared.root / "intent.json").unlink()
    backing_before = (backing.stat().st_mtime_ns, backing.read_bytes())
    shared_before = {
        path: (path.stat().st_mtime_ns, path.read_bytes())
        for path in shared.root.rglob("*")
        if path.is_file()
    }

    manifest = tmp_path / "recommendations.jsonl"
    manifest.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "action": "create_article",
                "confidence": "high",
                "reason": "The paper is contained in the volume.",
                "evidence": [{"kind": "first_page", "text": "Shared cache test text"}],
                "article": {
                    "name": "Shared cache test",
                    "type": "JOURNAL",
                    "fields": {
                        "year": "1900",
                        "title": "Shared cache test",
                        "volume": "1",
                        "start_page": "1",
                        "end_page": "1",
                    },
                    "authors": [{"family_name": "Smith", "given_names": "John"}],
                    "citation_group": {"id": 1, "name": "Test Journal"},
                    "backing": {
                        "item_file": {"id": 1, "filename": "volume.pdf"},
                        "start_page": 1,
                        "end_page": 1,
                    },
                },
            }
        )
        + "\n"
    )
    monkeypatch.setattr(
        config,
        "get_options",
        lambda: config.Options(
            db_filename=source,
            parserdata_path=Path(__file__).parents[1] / "db/models/article/parserdata",
            library_state_path=shared.root,
            library_bucket="test-bucket",
            library_region="test-region",
        ),
    )
    real_run = subprocess.run
    roots = []

    def run(command: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        root = kwargs["cwd"]
        roots.append(root)
        result = real_run(command, **kwargs)
        if result.returncode == 0:
            assert not list(root.rglob("*.pdf"))
            with closing(sqlite3.connect(root / "taxonomy.db")) as connection:
                row = connection.execute(
                    "SELECT id FROM article WHERE name='Shared cache test'"
                ).fetchone()
                assert row is not None
                article_id = row[0]
            extracted = root / "pdf_text" / f"{article_id}.txt"
            assert "Shared cache test text" in extracted.read_text()
            with closing(sqlite3.connect(root / "search.db")) as connection:
                row = connection.execute(
                    "SELECT text FROM pages WHERE article_id=? AND page_num=1",
                    (article_id,),
                ).fetchone()
                assert row is not None and "Shared cache test text" in row[0]
        return result

    monkeypatch.setattr(subprocess, "run", run)
    simulation.run_simulation(manifest)
    assert roots and all(not root.exists() for root in roots)
    assert source.read_bytes() == source_before
    assert (backing.stat().st_mtime_ns, backing.read_bytes()) == backing_before
    assert {
        path: (path.stat().st_mtime_ns, path.read_bytes())
        for path in shared.root.rglob("*")
        if path.is_file()
    } == shared_before


@pytest.mark.parametrize(
    "flag",
    [
        "--apply",
        "--review-each",
        "--edit-manual",
        "--edit-applied",
        "--edit-each",
        "--skip-invalid",
    ],
)
def test_simulation_rejects_mutating_flags(
    flag: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "apply_recommendations.py",
            str(tmp_path / "absent"),
            "--simulate-apply",
            flag,
        ],
    )
    with pytest.raises(SystemExit) as error:
        app.main()
    assert error.value.code == 2


def test_simulation_cli_routes_without_applying_live(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "recommendations.jsonl"
    monkeypatch.setattr(
        app, "read_recommendations", lambda _: app.Recommendations((), (), (), ())
    )
    monkeypatch.setattr(app, "build_plans", lambda _: object())
    monkeypatch.setattr(
        app,
        "execute_plans",
        lambda *args, **kwargs: pytest.fail("live executor called"),
    )
    calls: list[Path] = []
    monkeypatch.setattr(simulation, "run_simulation", calls.append)
    monkeypatch.setattr(
        sys, "argv", ["apply_recommendations.py", str(path), "--simulate-apply"]
    )
    app.main()
    assert calls == [path]
