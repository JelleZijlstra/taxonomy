"""Additive library schema in the taxonomy database; never migrated on import."""

import json
import os
import sqlite3
import time
import uuid
from collections.abc import Callable, Generator
from contextlib import contextmanager
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path

from taxonomy.db.constants import ArticleKind

from .references import (
    ConflictError,
    FileRef,
    PDFBacking,
    PDFReference,
    decode_pdf_backing,
    verify,
)

LOCK_WAIT_SECONDS = 120
LOCK_RETRY_SECONDS = 5

IDENTITY_TRIGGER = """CREATE TRIGGER library_identity_immutable
    BEFORE UPDATE OF sha256,size_bytes,media_type ON library_file
    WHEN OLD.sha256 != NEW.sha256 OR OLD.size_bytes != NEW.size_bytes OR OLD.media_type != NEW.media_type
    BEGIN SELECT RAISE(ABORT,'LibraryFile identity is immutable'); END"""

SCHEMA = (
    "CREATE TABLE IF NOT EXISTS library_settings (key TEXT PRIMARY KEY, value TEXT NOT NULL)",
    """CREATE TABLE IF NOT EXISTS library_file (
        id INTEGER PRIMARY KEY, sha256 TEXT NOT NULL UNIQUE,
        size_bytes INTEGER NOT NULL CHECK(size_bytes >= 0), media_type TEXT NOT NULL,
        created_at TEXT NOT NULL, archive_version_id TEXT, archive_verified_at TEXT,
        pdf_facts TEXT)""",
    """CREATE TABLE IF NOT EXISTS library_association (
        owner_type TEXT NOT NULL, owner_id INTEGER NOT NULL, file_id INTEGER NOT NULL,
        role TEXT NOT NULL, provenance TEXT NOT NULL,
        PRIMARY KEY(owner_type, owner_id, file_id))""",
    """CREATE TABLE IF NOT EXISTS library_history (
        id INTEGER PRIMARY KEY, owner_type TEXT NOT NULL, owner_id INTEGER NOT NULL,
        old_file INTEGER, new_file INTEGER, reason TEXT NOT NULL, created_at TEXT NOT NULL)""",
    """CREATE TABLE IF NOT EXISTS library_backing (
        article_id INTEGER PRIMARY KEY, reference TEXT NOT NULL, provenance TEXT NOT NULL)""",
    """CREATE TABLE IF NOT EXISTS library_backup (
        file_id INTEGER PRIMARY KEY, receipt TEXT NOT NULL, verified_at TEXT NOT NULL)""",
)


def now() -> str:
    return datetime.now(UTC).isoformat()


def migrate(connection: sqlite3.Connection, *, bucket: str, region: str) -> None:
    """Explicit, transactional and idempotent; caller owns write authorization."""
    with connection:
        connection.execute("BEGIN IMMEDIATE")
        for statement in SCHEMA:
            connection.execute(statement)
        if "pdf_facts" not in {
            row[1] for row in connection.execute("PRAGMA table_info(library_file)")
        }:
            connection.execute("ALTER TABLE library_file ADD COLUMN pdf_facts TEXT")
        for table in ("article", "item_file"):
            columns = {
                row[1] for row in connection.execute(f"PRAGMA table_info({table})")
            }
            if not columns:
                raise ValueError(f"Missing taxonomy table {table}")
            if "primary_file_id" not in columns:
                connection.execute(
                    f"ALTER TABLE {table} ADD COLUMN primary_file_id INTEGER REFERENCES library_file(id)"
                )
        connection.execute("""CREATE TRIGGER IF NOT EXISTS library_identity_immutable
            BEFORE UPDATE OF sha256,size_bytes,media_type ON library_file
            WHEN OLD.sha256 != NEW.sha256 OR OLD.size_bytes != NEW.size_bytes OR OLD.media_type != NEW.media_type
            BEGIN SELECT RAISE(ABORT,'LibraryFile identity is immutable'); END""")
        connection.execute(
            """CREATE TRIGGER IF NOT EXISTS library_file_no_delete
            BEFORE DELETE ON library_file BEGIN SELECT RAISE(ABORT,'Archived history is retained'); END"""
        )
        defaults = {
            "catalog_uuid": str(uuid.uuid4()),
            "schema_version": "1",
            "bucket": bucket,
            "region": region,
        }
        for key, value in defaults.items():
            connection.execute(
                "INSERT OR IGNORE INTO library_settings VALUES (?, ?)", (key, value)
            )
        settings = dict(connection.execute("SELECT key, value FROM library_settings"))
        if (
            settings["bucket"] != bucket
            or settings["region"] != region
            or settings["schema_version"] != "1"
        ):
            raise ConflictError(
                "Library archive configuration differs from existing catalog"
            )


class Catalog:
    def __init__(
        self, connection: sqlite3.Connection, *, writable: bool = False
    ) -> None:
        self.connection = connection
        self.writable = writable
        self.progress: Callable[[str], None] | None = None

    @classmethod
    def open(cls, path: Path, *, writable: bool = False) -> Catalog:
        if writable and os.environ.get("CLIRM_READONLY", "0") != "0":
            raise PermissionError("Library catalog writes require CLIRM_READONLY=0")
        mode = "rw" if writable else "ro"
        connection = sqlite3.connect(f"{path.resolve().as_uri()}?mode={mode}", uri=True)
        if not writable:
            connection.execute("PRAGMA query_only=ON")
        return cls(connection, writable=writable)

    def close(self) -> None:
        self.connection.close()

    def has_pdf_facts(self) -> bool:
        return any(
            row[1] == "pdf_facts"
            for row in self.connection.execute("PRAGMA table_info(library_file)")
        )

    def pdf_facts(self, sha256: str) -> str | None:
        # Older catalogs remain readable until the explicit schema migration.
        if not self.has_pdf_facts():
            return None
        row = self.connection.execute(
            "SELECT pdf_facts FROM library_file WHERE sha256=?", (sha256,)
        ).fetchone()
        return row[0] if row else None

    def save_pdf_facts(self, sha256: str, facts: str) -> None:
        self.connection.execute(
            "UPDATE library_file SET pdf_facts=? WHERE sha256=?", (facts, sha256)
        )

    def _execute_with_lock_retry(self, statement: str) -> None:
        """Retry transaction boundaries, never replay the body or remote I/O."""
        started = time.monotonic()
        deadline = started + LOCK_WAIT_SECONDS
        timeout = self.connection.execute("PRAGMA busy_timeout").fetchone()[0]
        retried = False
        try:
            while True:
                attempt = time.monotonic()
                wait = max(0, min(LOCK_RETRY_SECONDS, deadline - attempt))
                self.connection.execute(f"PRAGMA busy_timeout={int(wait * 1000)}")
                try:
                    self.connection.execute(statement)
                    break
                except sqlite3.OperationalError as exc:
                    # Extended BUSY errors (e.g. BUSY_SNAPSHOT) require restarting
                    # a transaction, which is not safe to do automatically here.
                    if exc.sqlite_errorcode != sqlite3.SQLITE_BUSY:
                        raise
                    elapsed = time.monotonic() - started
                    expired = time.monotonic() >= deadline
                    if self.progress is not None:
                        status = "lock wait expired" if expired else "retrying"
                        self.progress(
                            f"Database locked during {statement}; {status} "
                            f"({elapsed:.0f}s / {LOCK_WAIT_SECONDS:g}s)"
                        )
                    if expired:
                        raise
                    retried = True
                    # Avoid spinning if SQLite returns BUSY without waiting.
                    time.sleep(max(0, wait - (time.monotonic() - attempt)))
            if retried and self.progress is not None:
                self.progress(f"Database lock cleared; {statement} succeeded")
        finally:
            self.connection.execute(f"PRAGMA busy_timeout={timeout}")

    @contextmanager
    def transaction(self) -> Generator[None]:
        if not self.writable:
            raise PermissionError("Read-only library catalog")
        if self.connection.in_transaction:
            savepoint = "library_" + uuid.uuid4().hex
            self.connection.execute(f"SAVEPOINT {savepoint}")
            try:
                yield
            except BaseException:
                self.connection.execute(f"ROLLBACK TO {savepoint}")
                raise
            finally:
                self.connection.execute(f"RELEASE {savepoint}")
        else:
            try:
                self._execute_with_lock_retry("BEGIN IMMEDIATE")
                yield
                self._execute_with_lock_retry("COMMIT")
            except BaseException:
                self.connection.rollback()
                raise

    @property
    def settings(self) -> dict[str, str]:
        return dict(self.connection.execute("SELECT key, value FROM library_settings"))

    def file(self, file_id: int) -> FileRef:
        row = self.connection.execute(
            "SELECT sha256, size_bytes, media_type, archive_version_id, id FROM library_file WHERE id=?",
            (file_id,),
        ).fetchone()
        if row is None:
            raise ValueError(f"Unknown LibraryFile {file_id}")
        return FileRef(*row)

    def refresh(self, reference: FileRef) -> FileRef:
        if reference.file_id is None:
            raise ConflictError("No catalog file ID")
        try:
            current = self.file(reference.file_id)
        except ValueError as exc:
            raise ConflictError(
                "Indexed file is absent; reindex before opening"
            ) from exc
        if current.identity() != reference.identity():
            raise ConflictError("Indexed file identity changed; reindex before opening")
        return current

    def owner_state(self, owner: str, owner_id: int) -> dict[str, object]:
        table = self.table(owner)
        fields = ("name", "path", "kind") if table == "article" else ("filename",)
        row = self.connection.execute(
            f"SELECT {','.join(fields)} FROM {table} WHERE id=?", (owner_id,)
        ).fetchone()
        if row is None:
            raise ConflictError(f"Missing {owner} {owner_id}")
        return dict(zip(fields, row, strict=True))

    def files(self) -> list[FileRef]:
        return [
            FileRef(*row)
            for row in self.connection.execute(
                "SELECT sha256, size_bytes, media_type, archive_version_id, id FROM library_file ORDER BY id"
            )
        ]

    def register(self, reference: FileRef) -> FileRef:
        with self.transaction():
            self.connection.execute(
                "INSERT OR IGNORE INTO library_file (sha256,size_bytes,media_type,created_at) VALUES (?,?,?,?)",
                (reference.sha256, reference.size_bytes, reference.media_type, now()),
            )
            row = self.connection.execute(
                "SELECT id,size_bytes,media_type FROM library_file WHERE sha256=?",
                (reference.sha256,),
            ).fetchone()
            assert row is not None
            if row[1:] != (reference.size_bytes, reference.media_type):
                raise ConflictError(
                    "Existing file identity has different size or media type"
                )
        return self.file(row[0])

    def check_pdf_media_type_repair(
        self, article_id: int, expected: FileRef
    ) -> FileRef:
        """Only repair an unarchived, exclusively owned binary registration."""
        if (
            expected.media_type != "application/octet-stream"
            or expected.file_id is None
        ):
            raise ConflictError("PDF repair requires a registered generic binary file")
        current = self.primary("article", article_id)
        if current not in (expected, replace(expected, media_type="application/pdf")):
            raise ConflictError("PDF repair primary file changed")
        assert current is not None
        if (
            current.version_id is not None
            or self.connection.execute(
                "SELECT 1 FROM library_backup WHERE file_id=?", (current.file_id,)
            ).fetchone()
        ):
            raise ConflictError(
                "PDF repair requires an unarchived file without a backup receipt"
            )
        owners: set[tuple[str, int]] = set()
        for owner in ("article", "item_file"):
            owners.update(
                (owner, row[0])
                for row in self.connection.execute(
                    f"SELECT id FROM {owner} WHERE primary_file_id=?",
                    (current.file_id,),
                )
            )
        for table, condition, args in (
            ("library_association", "file_id=?", (current.file_id,)),
            (
                "library_history",
                "old_file=? OR new_file=?",
                (current.file_id, current.file_id),
            ),
        ):
            owners.update(
                self.connection.execute(
                    f"SELECT owner_type,owner_id FROM {table} WHERE {condition}", args
                )
            )
        if (
            owners != {("article", article_id)}
            or self.connection.execute(
                "SELECT 1 FROM library_backing WHERE reference LIKE ?",
                (f"%{current.sha256}%",),
            ).fetchone()
        ):
            raise ConflictError(
                "PDF repair file is shared or used in a reading backing"
            )
        trigger = self.connection.execute(
            "SELECT sql FROM sqlite_master WHERE type='trigger' AND name='library_identity_immutable'"
        ).fetchone()
        if trigger is None or " ".join(trigger[0].split()) != " ".join(
            IDENTITY_TRIGGER.split()
        ):
            raise ConflictError(
                "PDF repair refuses an unknown or absent identity trigger"
            )
        return current

    def correct_pdf_media_type(
        self, article_id: int, expected: FileRef, path: Path, *, reason: str
    ) -> FileRef:
        """Audited correction; byte identity and the ordinary immutable guard remain.

        SQLite's transactional DDL and write lock keep the temporary trigger removal
        private. A failure restores both the old registration and its trigger.
        """
        import pymupdf

        if not reason.strip():
            raise ValueError("PDF repair requires a reason")
        with self.transaction():
            current = self.check_pdf_media_type_repair(article_id, expected)
            verify(path, current)
            with pymupdf.open(path) as pdf:
                if not pdf.is_pdf or pdf.needs_pass or not pdf.page_count:
                    raise ConflictError("PDF repair requires a readable, nonempty PDF")
                for page in pdf:
                    page.get_text()
            if current.media_type == "application/pdf":
                return current
            self.connection.execute("DROP TRIGGER library_identity_immutable")
            self.connection.execute(
                "UPDATE library_file SET media_type='application/pdf',pdf_facts=NULL WHERE id=?",
                (current.file_id,),
            )
            self.connection.execute(IDENTITY_TRIGGER)
            self.connection.execute(
                "INSERT INTO library_history(owner_type,owner_id,old_file,new_file,reason,created_at) VALUES ('article',?,?,?,?,?)",
                (
                    article_id,
                    current.file_id,
                    current.file_id,
                    json.dumps(
                        {
                            "operation": "correct_pdf_media_type",
                            "old": current.identity(),
                            "new": (
                                replace(
                                    current, media_type="application/pdf"
                                ).identity()
                            ),
                            "reason": reason,
                        }
                    ),
                    now(),
                ),
            )
        assert expected.file_id is not None
        return self.file(expected.file_id)

    @staticmethod
    def table(owner: str) -> str:
        if owner not in ("article", "item_file"):
            raise ValueError("Invalid library owner")
        return owner

    def primary(self, owner: str, owner_id: int) -> FileRef | None:
        table = self.table(owner)
        row = self.connection.execute(
            f"SELECT primary_file_id FROM {table} WHERE id=?", (owner_id,)
        ).fetchone()
        if row is None:
            raise ValueError(f"Unknown {owner} {owner_id}")
        return None if row[0] is None else self.file(row[0])

    def promote(
        self,
        owner: str,
        owner_id: int,
        reference: FileRef,
        *,
        expected: int | None,
        reason: str,
    ) -> None:
        table = self.table(owner)
        if reference.file_id is None:
            raise ValueError("Register the file before associating it")
        registered = self.file(reference.file_id)
        if (registered.sha256, registered.size_bytes, registered.media_type) != (
            reference.sha256,
            reference.size_bytes,
            reference.media_type,
        ):
            raise ConflictError("Registered file identity differs")
        with self.transaction():
            old = self.primary(owner, owner_id)
            if (old.file_id if old else None) != expected:
                raise ConflictError("Primary changed since operation was planned")
            if old is not None and old.file_id == reference.file_id:
                return
            columns = {
                row[1] for row in self.connection.execute(f"PRAGMA table_info({table})")
            }
            if "tags" in columns:
                # These IDs are append-only ADT variants in ArticleTag/ItemFileTag.
                tag_id = 38 if owner == "article" else 4
                raw = self.connection.execute(
                    f"SELECT tags FROM {table} WHERE id=?", (owner_id,)
                ).fetchone()[0]
                tags = json.loads(raw) if raw else []
                tags = [
                    tag
                    for tag in tags
                    if not (
                        tag[0] == tag_id and tag[1] in (expected, reference.file_id)
                    )
                ]
                if old:
                    tags.append([tag_id, old.file_id, "previous primary", "", reason])
                self.connection.execute(
                    f"UPDATE {table} SET tags=? WHERE id=?",
                    (json.dumps(tags), owner_id),
                )
            for value, role in ((old, "secondary"), (reference, "primary")):
                if value is not None:
                    self.connection.execute(
                        "INSERT INTO library_association VALUES (?,?,?,?,?) ON CONFLICT(owner_type,owner_id,file_id) DO UPDATE SET role=excluded.role",
                        (owner, owner_id, value.file_id, role, reason),
                    )
            self.connection.execute(
                f"UPDATE {table} SET primary_file_id=? WHERE id=?",
                (reference.file_id, owner_id),
            )
            self.connection.execute(
                "INSERT INTO library_history(owner_type,owner_id,old_file,new_file,reason,created_at) VALUES (?,?,?,?,?,?)",
                (owner, owner_id, expected, reference.file_id, reason, now()),
            )

    def attach_article_pdf(
        self,
        article_id: int,
        reference: FileRef,
        *,
        name: str,
        folder: str,
        reason: str,
        expected_kind: ArticleKind,
    ) -> None:
        """Install the first PDF and convert its unfiled Article in one transaction."""
        from taxonomy.db.models.article import ArticleTag

        if expected_kind not in (ArticleKind.reference, ArticleKind.no_copy):
            raise ValueError("Expected an unfiled Article kind")
        with self.transaction():
            state = self.owner_state("article", article_id)
            current = self.primary("article", article_id)
            if reference.media_type != "application/pdf":
                raise ConflictError("Article file must be a PDF")
            if (
                state == {
                    "name": name + ".pdf",
                    "path": folder,
                    "kind": ArticleKind.electronic,
                }
                and current is not None
                and current.identity() == reference.identity()
            ):
                return
            if state != {"name": name, "path": None, "kind": expected_kind} or current:
                raise ConflictError("Reference Article or primary file changed")
            (tags,) = self.connection.execute(
                "SELECT tags FROM article WHERE id=?", (article_id,)
            ).fetchone()
            if self.backing(article_id) is not None or any(
                tag[0] == ArticleTag.ItemFile._tag for tag in json.loads(tags or "[]")
            ):
                raise ConflictError("Reference Article already has PDF backing")
            if self.connection.execute(
                "SELECT id FROM article WHERE name IN (?, ?) AND id <> ?",
                (name, name + ".pdf", article_id),
            ).fetchone():
                raise ConflictError(
                    "Article filename or original name is already in use"
                )
            self.promote("article", article_id, reference, expected=None, reason=reason)
            self.connection.execute(
                "UPDATE article SET name=?, path=?, kind=? WHERE id=?",
                (name + ".pdf", folder, ArticleKind.electronic, article_id),
            )

    def bind(self, article_id: int, reference: PDFBacking, provenance: str) -> None:
        with self.transaction():
            row = self.connection.execute(
                "SELECT reference FROM library_backing WHERE article_id=?",
                (article_id,),
            ).fetchone()
            if (
                row is not None
                and decode_pdf_backing(row[0]).cache_key() != reference.cache_key()
            ):
                raise ConflictError(
                    "Existing immutable backing differs; retain it and review a new primary"
                )
            self.connection.execute(
                "INSERT OR IGNORE INTO library_backing VALUES (?,?,?)",
                (article_id, reference.to_json(), provenance),
            )

    def backing(self, article_id: int) -> PDFBacking | None:
        row = self.connection.execute(
            "SELECT reference FROM library_backing WHERE article_id=?", (article_id,)
        ).fetchone()
        if row is None:
            return None
        return decode_pdf_backing(row[0]).map_files(
            lambda file: self.refresh(file) if file.file_id is not None else file
        )

    def rebind(
        self,
        article_id: int,
        reference: PDFBacking,
        *,
        expected: PDFBacking | None,
        reason: str,
    ) -> None:
        """Deliberate range/scan correction with a complete previous-source receipt."""
        with self.transaction():
            if any(
                file.file_id is None or self.file(file.file_id) != file
                for file in reference.files()
            ):
                raise ConflictError("Use the current registered file reference")
            if self.primary("article", article_id) is not None:
                raise ConflictError(
                    "Article has its own primary file; rebind only reference Articles"
                )
            old = self.backing(article_id)
            if (old.cache_key() if old else None) != (
                expected.cache_key() if expected else None
            ):
                raise ConflictError("Backing changed since review")
            self.connection.execute(
                "INSERT INTO library_history(owner_type,owner_id,old_file,new_file,reason,created_at) VALUES ('article',?,?,?,?,?)",
                (
                    article_id,
                    old.file.file_id if isinstance(old, PDFReference) else None,
                    (
                        reference.file.file_id
                        if isinstance(reference, PDFReference)
                        else None
                    ),
                    json.dumps(
                        {
                            "reason": reason,
                            "old_backing": old.to_json() if old else None,
                            "new_backing": reference.to_json(),
                        }
                    ),
                    now(),
                ),
            )
            self.connection.execute(
                "INSERT INTO library_backing VALUES (?,?,?) ON CONFLICT(article_id) DO UPDATE SET reference=excluded.reference,provenance=excluded.provenance",
                (article_id, reference.to_json(), reason),
            )

    def archive_receipt(self, reference: FileRef, version: str) -> FileRef:
        if reference.file_id is None:
            raise ValueError("Unregistered file")
        with self.transaction():
            current = (
                self.file(reference.file_id) if reference.file_id is not None else None
            )
            if current is None or (current.sha256, current.size_bytes) != (
                reference.sha256,
                reference.size_bytes,
            ):
                raise ConflictError("File identity changed")
            if current.version_id not in (None, version):
                raise ConflictError("Archive version differs from existing receipt")
            self.connection.execute(
                "UPDATE library_file SET archive_version_id=?,archive_verified_at=? WHERE id=?",
                (version, now(), reference.file_id),
            )
        return self.file(reference.file_id)

    def save_backup(self, reference: FileRef, receipt: dict[str, str]) -> None:
        with self.transaction():
            self.connection.execute(
                "INSERT INTO library_backup VALUES (?,?,?) ON CONFLICT(file_id) DO UPDATE SET receipt=excluded.receipt,verified_at=excluded.verified_at",
                (reference.file_id, json.dumps(receipt), now()),
            )

    def backup(self, reference: FileRef) -> dict[str, str] | None:
        row = self.connection.execute(
            "SELECT receipt FROM library_backup WHERE file_id=?", (reference.file_id,)
        ).fetchone()
        return json.loads(row[0]) if row else None

    def snapshot(self, target: Path) -> None:
        """SQLite backup captures a consistent entire catalog, including WAL data."""
        if target.exists():
            raise FileExistsError(target)
        with sqlite3.connect(target) as destination:
            self.connection.backup(destination)
