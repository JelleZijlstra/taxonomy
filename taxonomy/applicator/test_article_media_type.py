import hashlib
import json
import sqlite3
from contextlib import nullcontext
from dataclasses import replace
from pathlib import Path
from typing import Any

import pymupdf
import pytest

from scripts import apply_recommendations as cli
from taxonomy.applicator import article_media_type, generic
from taxonomy.applicator.proposals import ProposalBuilder
from taxonomy.db.constants import ArticleKind, ArticleType
from taxonomy.db.models import Article
from taxonomy.library.cache import Cache
from taxonomy.library.catalog import Catalog, migrate
from taxonomy.library.references import (
    ConflictError,
    FileRef,
    IntegrityError,
    PDFReference,
)
from taxonomy.library.service import Library

type Setup = tuple[Library, Article, FileRef, Path, dict[str, Any]]


@pytest.fixture
def setup(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Setup:
    db = sqlite3.connect(":memory:")
    db.executescript("""
        CREATE TABLE article(id INTEGER PRIMARY KEY,name TEXT,path TEXT,kind INTEGER);
        CREATE TABLE item_file(id INTEGER PRIMARY KEY,filename TEXT);
        INSERT INTO article VALUES (1,'Mammalia Europe-review.pdf','papers',1);
    """)
    migrate(db, bucket="test", region="test")
    catalog = Catalog(db, writable=True)
    cache = Cache(tmp_path / "cache", min_free_bytes=0)
    with pymupdf.open() as pdf:
        pdf.new_page().insert_text((72, 72), "PDF registered as binary")
        content = pdf.tobytes()
    file = catalog.register(
        FileRef(
            hashlib.sha256(content).hexdigest(),
            len(content),
            media_type="application/octet-stream",
        )
    )
    catalog.promote("article", 1, file, expected=None, reason="fixture")
    with cache.locked():
        path = cache.staging_path(file)
        path.parent.mkdir()
        path.write_bytes(content)
    library = Library(catalog, cache)
    monkeypatch.setattr(
        article_media_type, "configured_library", lambda **kwargs: nullcontext(library)
    )
    article = Article.virtual(
        name="Mammalia Europe-review.pdf",
        path="papers",
        kind=ArticleKind.electronic,
        type=ArticleType.JOURNAL,
    )
    article._clirm_virtual_values["id"] = 1
    data = {
        "schema_version": 2,
        "action": article_media_type.ACTION,
        "object": {"model": "Article", "id": 1, "label": article.name},
        "match": dict(file_id=file.file_id, **file.identity()),
        "values": {"media_type": "application/pdf"},
        "confidence": "high",
        "reason": "Verified PDF bytes were imported without an extension.",
        "evidence": [{"kind": "source", "text": "Verified PDF"}],
    }
    return library, article, file, path, data


def build(setup: Setup) -> generic.RecommendationPlan:
    _library, article, _file, _path, data = setup
    row = generic.parse_recommendation(data, 1)
    return generic.build_plan([row], get_object=lambda *_: article)


def test_repair_dry_run_apply_preview_and_retry(
    setup: Setup, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    library, article, file, path, data = setup
    manifest = tmp_path / "repair.jsonl"
    manifest.write_text(json.dumps(data) + "\n")
    cli.print_review(cli.read_recommendations(manifest))
    assert "application/octet-stream -> application/pdf" in capsys.readouterr().out
    before = library.catalog.connection.serialize()
    files = {p: p.read_bytes() for p in library.cache.root.rglob("*") if p.is_file()}
    content = path.read_bytes()
    plan = build(setup)
    generic.execute_plan(plan, apply=False)
    assert library.catalog.connection.serialize() == before
    assert all(p.read_bytes() == b for p, b in files.items())
    assert {p for p in library.cache.root.rglob("*") if p.is_file()} == files.keys()
    builder = ProposalBuilder()
    generic.add_virtual_models(plan, builder)
    proposed = builder.replacement(article)
    source = proposed.get_pdf_source()
    assert source is not None and source.reference is not None
    assert proposed._virtual_pdf_backing is not None
    assert proposed._virtual_pdf_backing == PDFReference(
        replace(file, media_type="application/pdf")
    )
    generic.execute_plan(plan, apply=True)
    current = library.catalog.primary("article", 1)
    assert current == replace(file, media_type="application/pdf")
    with library.cache.acquire(current, use=False) as readable:
        assert readable == path
        assert readable.read_bytes() == content
    history = library.catalog.connection.execute(
        "SELECT old_file,new_file,reason FROM library_history ORDER BY id DESC"
    ).fetchone()
    assert history[:2] == (file.file_id, file.file_id)
    assert json.loads(history[2])["operation"] == "correct_pdf_media_type"
    assert path.read_bytes() == content
    count = library.catalog.connection.execute(
        "SELECT count(*) FROM library_history"
    ).fetchone()[0]
    retry = build(setup)
    assert retry.actions[0].already_applied
    generic.execute_plan(retry, apply=True)
    assert (
        library.catalog.connection.execute(
            "SELECT count(*) FROM library_history"
        ).fetchone()[0]
        == count
    )
    for field, value in [
        ("sha256", "0" * 64),
        ("size_bytes", 1),
        ("media_type", "text/plain"),
    ]:
        with pytest.raises(sqlite3.IntegrityError, match="immutable"):
            library.catalog.connection.execute(
                f"UPDATE library_file SET {field}=? WHERE id=?", (value, file.file_id)
            )
        library.catalog.connection.rollback()


def test_repair_rolls_back_trigger_and_metadata_if_history_fails(setup: Setup) -> None:
    library, _article, file, _path, _data = setup
    library.catalog.connection.execute(
        "CREATE TRIGGER fail_history BEFORE INSERT ON library_history BEGIN SELECT RAISE(ABORT,'history failure'); END"
    )
    with pytest.raises(sqlite3.IntegrityError, match="history failure"):
        generic.execute_plan(build(setup), apply=True)
    assert file.file_id is not None
    assert library.catalog.file(file.file_id) == file
    with pytest.raises(sqlite3.IntegrityError, match="immutable"):
        library.catalog.connection.execute(
            "UPDATE library_file SET media_type='application/pdf'"
        )


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("file_id", False),
        ("file_id", 0),
        ("sha256", "bad"),
        ("size_bytes", -1),
        ("media_type", "text/plain"),
    ],
)
def test_reject_bad_guard(setup: Setup, field: str, value: Any) -> None:
    setup[-1]["match"][field] = value
    with pytest.raises(generic.RecommendationError):
        build(setup)


@pytest.mark.parametrize(
    "change",
    [
        "primary",
        "shared",
        "archive",
        "backup",
        "pending",
        "label",
        "trigger",
        "content",
    ],
)
def test_reject_changed_or_unsupported_state(setup: Setup, change: str) -> None:
    library, _article, file, path, _data = setup
    plan = build(setup)
    db = library.catalog.connection
    if change == "primary":
        db.execute("UPDATE article SET primary_file_id=NULL")
    if change == "shared":
        db.execute(
            "INSERT INTO library_association VALUES (?,?,?,?,?)",
            ("item_file", 2, file.file_id, "secondary", "fixture"),
        )
    if change == "archive":
        db.execute("UPDATE library_file SET archive_version_id='version'")
    if change == "backup":
        db.execute(
            "INSERT INTO library_backup VALUES (?, '{}', 'now')", (file.file_id,)
        )
    if change == "pending":
        folder = library.cache.root / "operations"
        folder.mkdir()
        (folder / "test.json").write_text(
            json.dumps({"state": "pending", "file": file.identity()})
        )
    if change == "label":
        db.execute("UPDATE article SET name='Changed.pdf'")
    if change == "trigger":
        db.execute("DROP TRIGGER library_identity_immutable")
    if change == "content":
        path.write_bytes(b"changed bytes")
    db.commit()
    with pytest.raises((generic.RecommendationError, ConflictError, IntegrityError)):
        generic.execute_plan(plan, apply=True)
    assert file.file_id is not None
    assert library.catalog.file(file.file_id).media_type == "application/octet-stream"


def test_reject_nonpdf_bytes_even_with_matching_checksum(setup: Setup) -> None:
    library, _article, file, path, data = setup
    content = b"not a PDF"
    other = library.catalog.register(
        FileRef(
            hashlib.sha256(content).hexdigest(),
            len(content),
            media_type="application/octet-stream",
        )
    )
    library.catalog.promote(
        "article", 1, other, expected=file.file_id, reason="new fixture"
    )
    path = library.cache.staging_path(other)
    path.write_bytes(content)
    data["match"] = dict(file_id=other.file_id, **other.identity())
    with pytest.raises(generic.RecommendationError, match="Cannot repair PDF"):
        build(setup)


def test_reject_duplicate_and_interacting_recommendations(setup: Setup) -> None:
    data = setup[-1]
    row = generic.parse_recommendation(data, 1)
    with pytest.raises(generic.RecommendationError, match="duplicate"):
        generic.build_plan([row, row])
    update = {
        **data,
        "action": "update_object",
        "changes": [
            {
                "operation": "set",
                "field": "title",
                "old_value": None,
                "new_value": "new title",
            }
        ],
    }
    with pytest.raises(generic.RecommendationError, match="conflicts"):
        generic.build_plan([row, generic.parse_recommendation(update, 2)])
