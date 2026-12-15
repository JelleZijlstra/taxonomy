"""Metadata checkpoints and recovery, exclusively with temporary/local fixtures."""

import json
import sqlite3
from pathlib import Path
from unittest.mock import Mock

import pytest

from . import checkpoints
from .cache import Cache
from .catalog import Catalog
from .checkpoints import FORMAT, recover_catalog, validate_checkpoint, write_checkpoint
from .references import ConflictError, FileRef, PDFReference, digest
from .service import Library, restore_checkpoint
from .test_library import FakeArchive, FakeBackup, reference
from .test_library import catalog as catalog


def populated(catalog: Catalog) -> FileRef:
    catalog.connection.executescript("""
        ALTER TABLE article ADD COLUMN tags TEXT;
        ALTER TABLE article ADD COLUMN title TEXT;
        INSERT INTO article(id,name,path,kind,tags) VALUES
            (2,'child','papers',7,'[[11]]'), (3,'unrelated',NULL,1,NULL);
        UPDATE article SET title='Keep bibliography',tags='[[11]]' WHERE id=1;
        CREATE TABLE private_data(value BLOB);
        INSERT INTO private_data VALUES (zeroblob(2000000));
    """)
    old = catalog.register(reference(b"old"))
    new = catalog.register(reference(b"new"))
    catalog.promote("article", 1, old, expected=None, reason="intake")
    catalog.promote("article", 1, new, expected=old.file_id, reason="new scan")
    catalog.bind(2, PDFReference(old, 2, 3, ((5, 5),)), "original scan")
    catalog.save_backup(old, {"id": "old backup"})
    return new


def test_checkpoint_excludes_unrelated_data_and_retains_recovery(
    catalog: Catalog, tmp_path: Path
) -> None:
    new = populated(catalog)
    recovery = {
        "intent": {"source": [[new.sha256, "/local/source.pdf"]]},
        "operations": {"edit": {"owner": "article", "owner_id": 3, "state": "editing"}},
    }
    path = tmp_path / "metadata.sqlite3"
    write_checkpoint(Catalog(catalog.connection), path, recovery)
    restored = Catalog.open(path)
    try:
        assert validate_checkpoint(restored) == FORMAT
        assert restored.primary("article", 1) == new
        assert restored.backing(2) == catalog.backing(2)
        assert restored.connection.execute(
            "SELECT count(*) FROM library_history"
        ).fetchone() == (2,)
        assert restored.connection.execute(
            "SELECT count(*) FROM item_file"
        ).fetchone() == (0,)
        assert restored.connection.execute(
            "SELECT id FROM article ORDER BY id"
        ).fetchall() == [(1,), (2,), (3,)]
        assert not restored.connection.execute(
            "SELECT 1 FROM sqlite_master WHERE name='private_data'"
        ).fetchall()
        assert "title" not in {
            row[1] for row in restored.connection.execute("PRAGMA table_info(article)")
        }
        tags = json.loads(
            restored.connection.execute(
                "SELECT tags FROM article WHERE id=1"
            ).fetchone()[0]
        )
        assert len(tags) == 1 and tags[0][0] == 38
        assert (
            json.loads(
                restored.connection.execute(
                    "SELECT value FROM library_recovery"
                ).fetchone()[0]
            )
            == recovery
        )
        assert path.stat().st_size < 150_000
    finally:
        restored.close()
    with pytest.raises(FileExistsError):
        write_checkpoint(catalog, path, {})


@pytest.mark.parametrize("provider", ["s3", "dropbox"])
def test_checkpoint_upload_restore_and_recover_full_database(
    catalog: Catalog, tmp_path: Path, provider: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Snapshot the old full DB before intake, but after bibliographic setup.
    catalog.connection.executescript(
        "ALTER TABLE article ADD COLUMN tags TEXT; CREATE TABLE private_data(value TEXT); INSERT INTO private_data VALUES ('keep');"
    )
    base = tmp_path / "full-backup.sqlite3"
    catalog.snapshot(base)
    old = catalog.register(reference(b"old"))
    new = catalog.register(reference(b"new"))
    catalog.promote("article", 1, old, expected=None, reason="intake")
    catalog.promote("article", 1, new, expected=old.file_id, reason="replacement")
    archive, backup = FakeArchive(), FakeBackup()
    library = Library(
        catalog,
        Cache(tmp_path / "state", min_free_bytes=0),
        archive=archive,
        backup=backup,
    )
    receipt = library.checkpoint()
    assert receipt["format"] == FORMAT and receipt["format_version"] == 1
    downloaded = tmp_path / "download.sqlite3"
    restore_checkpoint(
        receipt,
        downloaded,
        from_dropbox=provider == "dropbox",
        archive=archive,
        backup=backup,
    )
    output = tmp_path / "review.sqlite3"
    before = digest(base)
    if provider == "s3":
        from . import cli

        backend = Mock(
            side_effect=AssertionError("Recovery must not open the live library")
        )
        monkeypatch.setattr(cli, "configured_library", backend)
        cli.main(["recover-catalog", str(downloaded), str(base), str(output)])
        backend.assert_not_called()
    else:
        recover_catalog(downloaded, base, output)
    recovered = Catalog.open(output)
    try:
        assert recovered.primary("article", 1) == new
        assert recovered.connection.execute(
            "SELECT value FROM private_data"
        ).fetchone() == ("keep",)
        assert (
            len(
                json.loads(
                    recovered.connection.execute(
                        "SELECT tags FROM article WHERE id=1"
                    ).fetchone()[0]
                )
            )
            == 1
        )
        assert not recovered.connection.execute(
            "SELECT 1 FROM sqlite_master WHERE name='library_checkpoint'"
        ).fetchone()
        assert recovered.connection.execute(
            "SELECT count(*) FROM sqlite_master WHERE type='trigger' AND name LIKE 'library_%'"
        ).fetchone() == (2,)
        assert recovered.connection.execute(
            "SELECT value FROM library_recovery"
        ).fetchone()
    finally:
        recovered.close()
    assert digest(base) == before
    with pytest.raises(FileExistsError):
        recover_catalog(downloaded, base, output)


def test_recovery_into_pre_library_backup(catalog: Catalog, tmp_path: Path) -> None:
    populated(catalog)
    export = tmp_path / "metadata.sqlite3"
    write_checkpoint(catalog, export, {})
    base = tmp_path / "legacy.sqlite3"
    with sqlite3.connect(base) as db:
        db.executescript(
            """CREATE TABLE article(id INTEGER PRIMARY KEY,name TEXT,path TEXT,kind INTEGER,tags TEXT,title TEXT);
            INSERT INTO article VALUES(1,'paper.pdf','papers',1,'[[11]]','Original bibliography'),(2,'child','papers',7,'[[11]]','Child');
            CREATE TABLE item_file(id INTEGER PRIMARY KEY,filename TEXT);
        """
        )
    output = tmp_path / "review.sqlite3"
    recover_catalog(export, base, output)
    recovered = Catalog.open(output)
    try:
        assert recovered.backing(2) == catalog.backing(2)
        row = recovered.connection.execute(
            "SELECT title,tags FROM article WHERE id=1"
        ).fetchone()
        assert row[0] == "Original bibliography" and json.loads(row[1])[0] == [11]
        assert recovered.settings == catalog.settings
    finally:
        recovered.close()


@pytest.mark.parametrize(
    "conflict", ["owner", "missing_owner", "uuid", "reused_file", "newer_file", "tags"]
)
def test_recovery_refuses_conflicts_without_creating_output(
    catalog: Catalog, tmp_path: Path, conflict: str
) -> None:
    base = tmp_path / "base.sqlite3"
    catalog.snapshot(base)
    populated(catalog)
    exported = tmp_path / "metadata.sqlite3"
    write_checkpoint(catalog, exported, {})
    with sqlite3.connect(base) as db:
        if conflict != "tags":
            db.execute("ALTER TABLE article ADD COLUMN tags TEXT")
        db.execute(
            "INSERT INTO article(id,name,path,kind) VALUES(2,'child','papers',7)"
        )
        if conflict == "owner":
            db.execute("UPDATE article SET path='different' WHERE id=1")
        elif conflict == "missing_owner":
            db.execute("DELETE FROM article WHERE id=1")
        elif conflict == "uuid":
            db.execute(
                "UPDATE library_settings SET value='other' WHERE key='catalog_uuid'"
            )
        elif conflict in ("reused_file", "newer_file"):
            changed = Catalog(db, writable=True)
            if conflict == "newer_file":
                for ref in catalog.files():
                    changed.register(ref)
            changed.register(reference(b"unrelated"))
    before = digest(base)
    output = tmp_path / "review.sqlite3"
    with pytest.raises(ConflictError):
        recover_catalog(exported, base, output)
    assert not output.exists() and digest(base) == before


@pytest.mark.parametrize(
    "damage", ["format", "primary", "backing", "backup", "history"]
)
def test_invalid_metadata_never_published_as_a_restore(
    catalog: Catalog, tmp_path: Path, damage: str
) -> None:
    populated(catalog)
    path = tmp_path / "metadata.sqlite3"
    write_checkpoint(catalog, path, {})
    with sqlite3.connect(path) as db:
        sql = {
            "format": "UPDATE library_checkpoint SET version=999",
            "primary": "UPDATE article SET primary_file_id=999 WHERE id=1",
            "backing": "UPDATE library_backing SET article_id=999",
            "backup": "UPDATE library_backup SET file_id=999",
            "history": "UPDATE library_history SET new_file=999",
        }[damage]
        db.execute(sql)
    sha, size = digest(path)
    archive = FakeArchive()
    archive.data[sha] = path.read_bytes()
    output = tmp_path / "restore.sqlite3"
    with pytest.raises(ConflictError):
        restore_checkpoint(
            {"sha256": sha, "size_bytes": size, "version_id": "v1"},
            output,
            archive=archive,
        )
    assert not output.exists()


def test_old_full_checkpoint_remains_downloadable(
    catalog: Catalog, tmp_path: Path
) -> None:
    full = tmp_path / "old.sqlite3"
    catalog.snapshot(full)
    sha, size = digest(full)
    archive = FakeArchive()
    archive.data[sha] = full.read_bytes()
    output = tmp_path / "restored.sqlite3"
    restore_checkpoint(
        {"sha256": sha, "size_bytes": size, "version_id": "v1"}, output, archive=archive
    )
    assert digest(output) == digest(full)
    with pytest.raises(ConflictError, match="already a full database"):
        recover_catalog(output, full, tmp_path / "unused.sqlite3")


def test_metadata_export_uses_one_read_snapshot(
    catalog: Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "base.sqlite3"
    catalog.snapshot(path)
    writer = sqlite3.connect(path)
    writer.execute("PRAGMA journal_mode=WAL")
    reader = Catalog.open(path)
    original_copy = checkpoints.copy_rows

    def concurrent_change(
        source: sqlite3.Connection, target: sqlite3.Connection, table: str
    ) -> None:
        original_copy(source, target, table)
        if table == "library_settings":
            other = Catalog(writer, writable=True)
            ref = other.register(reference(b"arrived later"))
            other.promote("article", 1, ref, expected=None, reason="concurrent intake")

    monkeypatch.setattr(checkpoints, "copy_rows", concurrent_change)
    exported = tmp_path / "checkpoint.sqlite3"
    try:
        write_checkpoint(reader, exported, {})
        restored = Catalog.open(exported)
        try:
            assert restored.files() == []
            assert restored.connection.execute(
                "SELECT count(*) FROM article"
            ).fetchone() == (0,)
        finally:
            restored.close()
        assert len(reader.files()) == 1
    finally:
        reader.close()
        writer.close()


@pytest.mark.parametrize("legacy", [False, True])
def test_pdf_facts_checkpoint_and_recovery_compatibility(
    catalog: Catalog, tmp_path: Path, *, legacy: bool
) -> None:
    ref = populated(catalog)
    facts = json.dumps(
        {"version": 1, "readable": True, "page_count": 2, "first_page_link": None}
    )
    with catalog.transaction():
        catalog.save_pdf_facts(ref.sha256, facts)
    if legacy:
        catalog.connection.execute("ALTER TABLE library_file DROP COLUMN pdf_facts")
    base = tmp_path / "base.sqlite3"
    catalog.snapshot(base)
    checkpoint = tmp_path / "checkpoint.sqlite3"
    write_checkpoint(catalog, checkpoint, {})
    # Also exercise recovery from a checkpoint created before this extension.
    if legacy:
        with sqlite3.connect(checkpoint) as db:
            db.execute("ALTER TABLE library_file DROP COLUMN pdf_facts")
    recovered = tmp_path / "recovered.sqlite3"
    recover_catalog(checkpoint, base, recovered)
    restored = Catalog.open(recovered)
    try:
        assert restored.pdf_facts(ref.sha256) == (None if legacy else facts)
        assert restored.primary("article", 1) == ref
    finally:
        restored.close()
