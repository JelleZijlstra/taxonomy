"""Small, self-contained library exports; recovery always produces a new file."""

import json
import os
import sqlite3
import tempfile
from pathlib import Path
from typing import Any

from .catalog import SCHEMA, Catalog, migrate
from .references import ConflictError, decode_pdf_backing

FORMAT = "taxonomy-library-metadata"
VERSION = 1
TABLES = (
    "library_settings",
    "library_file",
    "library_association",
    "library_history",
    "library_backing",
    "library_backup",
)
OWNER_COLUMNS = {
    "article": ("id", "name", "path", "kind", "primary_file_id"),
    "item_file": ("id", "filename", "primary_file_id"),
}


def library_tags(owner: str, raw: str | None) -> list[list[Any]]:
    tag_id = 38 if owner == "article" else 4
    return [tag for tag in json.loads(raw or "[]") if tag[0] == tag_id]


def copy_rows(
    source: sqlite3.Connection, target: sqlite3.Connection, table: str
) -> None:
    cursor = source.execute(f"SELECT * FROM {table}")
    placeholders = ",".join("?" for _ in cursor.description)
    columns = ",".join(f'"{column[0]}"' for column in cursor.description)
    target.executemany(
        f"INSERT INTO {table} ({columns}) VALUES ({placeholders})", cursor
    )


def write_checkpoint(catalog: Catalog, target: Path, recovery: dict[str, Any]) -> None:
    """Export a consistent read transaction, excluding unrelated taxonomy data."""
    if target.exists():
        raise FileExistsError(target)
    source = catalog.connection
    with tempfile.TemporaryDirectory(dir=target.parent) as directory:
        path = Path(directory) / "metadata.sqlite3"
        with sqlite3.connect(path) as db:
            for statement in SCHEMA:
                db.execute(statement)
            db.execute("CREATE TABLE library_checkpoint(format TEXT, version INTEGER)")
            db.execute("INSERT INTO library_checkpoint VALUES (?,?)", (FORMAT, VERSION))
            db.execute(
                "CREATE TABLE library_recovery(key TEXT PRIMARY KEY,value TEXT NOT NULL)"
            )
            db.execute(
                "INSERT INTO library_recovery VALUES ('local_intent',?)",
                (json.dumps(recovery),),
            )
            source.execute("SAVEPOINT library_checkpoint_read")
            try:
                for table in TABLES:
                    copy_rows(source, db, table)
                for owner, columns in OWNER_COLUMNS.items():
                    definitions = [
                        "id INTEGER PRIMARY KEY" if column == "id" else column
                        for column in columns
                    ]
                    db.execute(
                        f"CREATE TABLE {owner} ({','.join(definitions)}, tags TEXT)"
                    )
                    identities = {
                        row[0]
                        for table in ("library_association", "library_history")
                        for row in source.execute(
                            f"SELECT owner_id FROM {table} WHERE owner_type=?", (owner,)
                        )
                    }
                    identities.update(
                        row[0]
                        for row in source.execute(
                            f"SELECT id FROM {owner} WHERE primary_file_id IS NOT NULL"
                        )
                    )
                    if owner == "article":
                        identities.update(
                            row[0]
                            for row in source.execute(
                                "SELECT article_id FROM library_backing"
                            )
                        )
                    identities.update(
                        op["owner_id"]
                        for op in recovery.get("operations", {}).values()
                        if op.get("owner") == owner
                    )
                    has_tags = any(
                        row[1] == "tags"
                        for row in source.execute(f"PRAGMA table_info({owner})")
                    )
                    fields = ",".join(columns) + (",tags" if has_tags else ",NULL")
                    for identity in sorted(identities):
                        row = source.execute(
                            f"SELECT {fields} FROM {owner} WHERE id=?", (identity,)
                        ).fetchone()
                        if row is None:
                            raise ConflictError(
                                f"Missing checkpoint owner {owner} {identity}"
                            )
                        placeholders = ",".join("?" for _ in row)
                        db.execute(
                            f"INSERT INTO {owner} VALUES ({placeholders})",
                            (*row[:-1], json.dumps(library_tags(owner, row[-1]))),
                        )
            finally:
                source.execute("RELEASE library_checkpoint_read")
        exported = Catalog.open(path)
        try:
            validate_checkpoint(exported)
        finally:
            exported.close()
        os.link(path, target)


def validate_checkpoint(catalog: Catalog) -> str:
    """Accept legacy full backups for download, but distinguish metadata exports."""
    db = catalog.connection
    if db.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
        raise ConflictError("Invalid checkpoint SQLite database")
    settings = catalog.settings
    if settings.get("schema_version") != "1" or not all(
        settings.get(key) for key in ("catalog_uuid", "bucket", "region")
    ):
        raise ConflictError("Unsupported checkpoint library settings")
    marker = db.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='library_checkpoint'"
    ).fetchone()
    if marker is None:
        return "full-database"
    if db.execute("SELECT format,version FROM library_checkpoint").fetchall() != [
        (FORMAT, VERSION)
    ]:
        raise ConflictError("Unsupported library checkpoint format")
    files = {ref.file_id: ref for ref in catalog.files()}
    for owner in OWNER_COLUMNS:
        for identity, primary, raw_tags in db.execute(
            f"SELECT id,primary_file_id,tags FROM {owner}"
        ):
            if primary is not None and (
                primary not in files
                or not db.execute(
                    "SELECT 1 FROM library_association WHERE owner_type=? AND owner_id=? AND file_id=? AND role='primary'",
                    (owner, identity, primary),
                ).fetchone()
            ):
                raise ConflictError(
                    "Checkpoint primary is missing its file or association"
                )
            for tag in library_tags(owner, raw_tags):
                if tag[1] not in files:
                    raise ConflictError("Checkpoint secondary tag has no file")
    for owner, identity, file_id, role in db.execute(
        "SELECT owner_type,owner_id,file_id,role FROM library_association"
    ):
        catalog.owner_state(owner, identity)
        if file_id not in files or role not in ("primary", "secondary"):
            raise ConflictError("Invalid checkpoint association")
        if role == "primary" and catalog.primary(owner, identity) != files[file_id]:
            raise ConflictError("Checkpoint association differs from primary")
    for identity, raw in db.execute("SELECT article_id,reference FROM library_backing"):
        catalog.owner_state("article", identity)
        for file in decode_pdf_backing(raw).files():
            catalog.refresh(file)
    for (file_id,) in db.execute("SELECT file_id FROM library_backup"):
        if file_id not in files:
            raise ConflictError("Checkpoint backup receipt has no file")
    for owner, identity, old, new in db.execute(
        "SELECT owner_type,owner_id,old_file,new_file FROM library_history"
    ):
        catalog.owner_state(owner, identity)
        if any(value is not None and value not in files for value in (old, new)):
            raise ConflictError("Checkpoint history has no file")
    recovery = db.execute(
        "SELECT value FROM library_recovery WHERE key='local_intent'"
    ).fetchone()
    if recovery is None or not isinstance(json.loads(recovery[0]), dict):
        raise ConflictError("Missing checkpoint recovery intent")
    return FORMAT


def recover_catalog(checkpoint: Path, base: Path, target: Path) -> None:
    """Combine metadata with a separately restored full DB; never alter either input."""
    if target.exists():
        raise FileExistsError(target)
    exported, original = Catalog.open(checkpoint), Catalog.open(base)
    try:
        exported.connection.execute("SAVEPOINT recovery_read")
        original.connection.execute("SAVEPOINT recovery_read")
        if validate_checkpoint(exported) != FORMAT:
            raise ConflictError(
                "Legacy checkpoint is already a full database; review it directly"
            )
        if original.connection.execute(
            "SELECT 1 FROM sqlite_master WHERE name='library_checkpoint'"
        ).fetchone():
            raise ConflictError("Recovery base must be a full taxonomy database")
        for owner in OWNER_COLUMNS:
            has_tags = any(
                row[1] == "tags"
                for row in original.connection.execute(f"PRAGMA table_info({owner})")
            )
            if not has_tags and any(
                library_tags(owner, row[0])
                for row in exported.connection.execute(f"SELECT tags FROM {owner}")
            ):
                raise ConflictError(f"Recovery base lacks {owner} secondary tags")
            for (identity,) in exported.connection.execute(f"SELECT id FROM {owner}"):
                if exported.owner_state(owner, identity) != original.owner_state(
                    owner, identity
                ):
                    raise ConflictError(f"Recovery owner changed: {owner} {identity}")
        has_library = original.connection.execute(
            "SELECT 1 FROM sqlite_master WHERE name='library_settings'"
        ).fetchone()
        if has_library:
            if original.settings != exported.settings:
                raise ConflictError("Recovery catalog identity/configuration differs")
            for ref in original.files():
                exported.refresh(ref)
        with tempfile.TemporaryDirectory(dir=target.parent) as directory:
            path = Path(directory) / "recovered.sqlite3"
            original.snapshot(path)
            with sqlite3.connect(path) as db:
                settings = exported.settings
                migrate(db, bucket=settings["bucket"], region=settings["region"])
                db.execute("BEGIN IMMEDIATE")
                # Work only on this new review copy. Rebuild library metadata from
                # the selected checkpoint; preserve every unrelated table/field.
                for table in reversed(TABLES):
                    db.execute(f"DROP TABLE {table}")
                for statement in SCHEMA:
                    db.execute(statement)
                for table in TABLES:
                    copy_rows(exported.connection, db, table)
                for owner in OWNER_COLUMNS:
                    tag_id = 38 if owner == "article" else 4
                    db.execute(f"UPDATE {owner} SET primary_file_id=NULL")
                    has_tags = any(
                        row[1] == "tags"
                        for row in db.execute(f"PRAGMA table_info({owner})")
                    )
                    if has_tags:
                        for identity, raw in db.execute(
                            f"SELECT id,tags FROM {owner}"
                        ).fetchall():
                            tags = json.loads(raw or "[]")
                            kept = [tag for tag in tags if tag[0] != tag_id]
                            if kept != tags:
                                db.execute(
                                    f"UPDATE {owner} SET tags=? WHERE id=?",
                                    (json.dumps(kept), identity),
                                )
                    for identity, primary, raw in exported.connection.execute(
                        f"SELECT id,primary_file_id,tags FROM {owner}"
                    ):
                        db.execute(
                            f"UPDATE {owner} SET primary_file_id=? WHERE id=?",
                            (primary, identity),
                        )
                        if has_tags:
                            old = db.execute(
                                f"SELECT tags FROM {owner} WHERE id=?", (identity,)
                            ).fetchone()[0]
                            db.execute(
                                f"UPDATE {owner} SET tags=? WHERE id=?",
                                (
                                    json.dumps(
                                        json.loads(old or "[]")
                                        + library_tags(owner, raw)
                                    ),
                                    identity,
                                ),
                            )
                db.execute(
                    "CREATE TABLE IF NOT EXISTS library_recovery(key TEXT PRIMARY KEY,value TEXT NOT NULL)"
                )
                db.execute("DELETE FROM library_recovery")
                copy_rows(exported.connection, db, "library_recovery")
                db.commit()
                # Reinstall immutable-file guards dropped with the old table.
                migrate(db, bucket=settings["bucket"], region=settings["region"])
                if db.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
                    raise ConflictError("Invalid recovered database")
            os.link(path, target)
    finally:
        exported.close()
        original.close()
