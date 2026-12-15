"""Failure/recovery contracts, using only memory databases and temporary files."""

import hashlib
import json
import sqlite3
import subprocess
import sys
from collections.abc import Iterator
from contextlib import nullcontext
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import Mock

import pytest

from taxonomy.db.constants import ArticleKind
from taxonomy.db.models.article import Article, ArticleTag
from taxonomy.db.models.article.pdf import PDFSource

from . import integration
from .cache import Cache
from .catalog import Catalog
from .io import receive, write_json
from .references import (
    CapacityError,
    ConflictError,
    DownloadPolicy,
    FileRef,
    IntegrityError,
    PDFBacking,
    PDFReference,
)
from .service import Library
from .test_library import FakeArchive, FakeBackup, make_manifest, reference
from .test_library import catalog as catalog


def test_migration_reports_progress_without_checkpoint(
    catalog: Catalog, tmp_path: Path
) -> None:
    from .migration import apply_manifest

    messages: list[str] = []
    library = Library(
        catalog,
        Cache(tmp_path / "state", min_free_bytes=0),
        archive=FakeArchive(),
        backup=FakeBackup(),
        progress=messages.append,
    )
    rows = []
    for identity in range(1, 12):
        name = f"paper-{identity}.pdf"
        catalog.connection.execute(
            "INSERT OR REPLACE INTO article(id,name,path) VALUES(?,?,'papers')",
            (identity, name),
        )
        source = tmp_path / name
        source.write_bytes(f"document {identity}".encode())
        row = make_manifest(source)["files"][0]
        row.update(id=identity, name=name, launcher=f"papers/{name}.taxonomy")
        row["owner_state"]["name"] = name
        rows.append(row)
    catalog.connection.commit()
    apply_manifest(
        library,
        {"format": "taxonomy-library-manifest", "version": 2, "files": rows},
        tmp_path / "launchers",
        upload=True,
        freeze_ranges=lambda _: None,
    )

    assert messages[0] == "Preflight: validating and hashing 11 source files"
    assert "Preflight: validated 10/11 files" in messages
    assert "Preflight: validated 11/11 files" in messages
    assert sum(message.startswith("S3 upload:") for message in messages) == 11
    assert sum(message.startswith("Dropbox verified:") for message in messages) == 11
    assert any(message.startswith("Completed 10/11 files;") for message in messages)
    assert any(message.startswith("Completed 11/11 files;") for message in messages)
    assert messages[-2:] == [
        "Binding dependent Article page ranges",
        "Migration complete: 11 files",
    ]
    assert not any(
        "Checkpoint" in message or "checkpoint" in message for message in messages
    )
    assert not list((library.cache.root / "checkpoints").glob("*"))


def test_migration_progress_identifies_failed_provider(
    catalog: Catalog, tmp_path: Path
) -> None:
    from .migration import apply_manifest

    source = tmp_path / "paper.pdf"
    source.write_bytes(b"document")
    backup = FakeBackup()
    backup.fail = True
    messages: list[str] = []
    library = Library(
        catalog,
        Cache(tmp_path / "state", min_free_bytes=0),
        archive=FakeArchive(),
        backup=backup,
        progress=messages.append,
    )
    with pytest.raises(RuntimeError, match="quota"):
        apply_manifest(
            library,
            make_manifest(source),
            tmp_path / "launchers",
            upload=True,
            freeze_ranges=lambda _: None,
        )
    assert messages[-1] == "S3 verified; Dropbox backup: paper.pdf"
    assert not any(message.startswith("Completed") for message in messages)
    assert not any("Migration complete" in message for message in messages)


def test_cli_progress_flushes_stderr(monkeypatch: pytest.MonkeyPatch) -> None:
    from . import cli

    stderr = Mock()
    monkeypatch.setattr(sys, "stderr", stderr)
    cli.report_progress("Uploading")
    assert "Uploading" in "".join(call.args[0] for call in stderr.write.call_args_list)
    stderr.flush.assert_called_once_with()


def article(
    identity: int, *, parent: Any = None, location: tuple[int, int] | None = None
) -> Any:
    obj = SimpleNamespace(
        id=identity,
        name=f"paper-{identity}.pdf",
        is_virtual=False,
        clirm_table_name="article",
        kind=ArticleKind.part if parent else ArticleKind.reference,
        parent=parent,
        tags=(),
        clirm=Mock(),
        load=Mock(),
        get_children=list,
        isfile=lambda: False,
    )
    obj.get_tags = lambda tags, cls: [tag for tag in tags if isinstance(tag, cls)]
    if location:
        obj.tags = (ArticleTag.PartLocation(parent, *location),)
    return obj


def bridge(
    monkeypatch: pytest.MonkeyPatch, catalog: Catalog, tmp_path: Path
) -> Library:
    library = Library(catalog, Cache(tmp_path / "state", min_free_bytes=0))
    monkeypatch.setattr(
        integration, "configured_library", lambda **kw: nullcontext(library)
    )
    monkeypatch.setattr(
        integration, "configured_catalog", lambda **kw: nullcontext(catalog)
    )
    return library


def test_open_secondary_uses_the_selected_association(
    catalog: Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from taxonomy import getinput

    library = bridge(monkeypatch, catalog, tmp_path)
    preferred = catalog.register(reference(b"final"))
    proof = catalog.register(reference(b"proof"))
    pages = PDFReference(catalog.register(reference(b"shared scan")), 2, 4)
    catalog.promote("article", 1, preferred, expected=None, reason="final")
    catalog.connection.executemany(
        "INSERT INTO library_association VALUES ('article',1,?,'secondary',?)",
        [(proof.file_id, "old proof"), (pages.file.file_id, pages.to_json())],
    )
    obj = article(1)
    obj.is_invalid = lambda: False
    opened = Mock()
    monkeypatch.setattr(library, "open", opened)
    monkeypatch.setattr(getinput, "choose_one", lambda choices, **_: choices[0])
    integration.open_secondary_document(obj)
    assert opened.call_args.args == (proof,)
    monkeypatch.setattr(getinput, "choose_one", lambda choices, **_: choices[1])
    integration.open_secondary_document(obj)
    assert opened.call_args.args == (pages.file,)
    assert opened.call_args.kwargs["selection"] == pages


@pytest.mark.parametrize("fail", [False, True])
def test_rebind_freezes_descendants_atomically(
    catalog: Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *, fail: bool
) -> None:
    library = bridge(monkeypatch, catalog, tmp_path)
    catalog.connection.executescript(
        "INSERT INTO article(id,name) VALUES(2,'child'),(3,'grandchild');"
    )
    old = PDFReference(catalog.register(reference(b"old")), 2, 5)
    new = PDFReference(catalog.register(reference(b"new")), 10, 13)
    catalog.bind(1, old, "original")
    parent = article(1)
    child = article(2, parent=parent, location=(2, 2))
    grandchild = article(3, parent=child, location=(1, 1))
    parent.get_children = lambda: [child]
    child.get_children = lambda: [grandchild]
    if fail:
        monkeypatch.setattr(
            catalog, "rebind", Mock(side_effect=RuntimeError("interrupted"))
        )
        with pytest.raises(RuntimeError):
            integration.rebind(parent, new, expected=old, reason="correction")
        assert catalog.backing(1) == old
        assert catalog.backing(2) is catalog.backing(3) is None
    else:
        integration.rebind(parent, new, expected=old, reason="correction")
        assert catalog.backing(1) == new
        assert integration.pdf_reference(child) == PDFReference(old.file, 3, 3)
        assert integration.pdf_reference(grandchild) == PDFReference(old.file, 3, 3)
    assert library.catalog.connection.in_transaction is False


def test_index_loss_preserves_staging(catalog: Catalog, tmp_path: Path) -> None:
    library = Library(catalog, Cache(tmp_path / "state", min_free_bytes=0))
    source = tmp_path / "input.pdf"
    source.write_bytes(b"staged")
    ref = library.stage(source)
    (library.cache.root / "cache.sqlite3").unlink()
    library.cache.rebuild(catalog.files())
    with library.local_file(ref) as recovered:
        assert recovered.read_bytes() == b"staged"


def test_prefetch_evicts_lru_and_becomes_most_recent(
    catalog: Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cache = Cache(tmp_path, max_bytes=4, min_free_bytes=0)
    warm, cold = reference(b"warm"), reference(b"cold")
    with cache.acquire(warm, lambda p: p.write_bytes(b"warm")):
        pass
    archive = FakeArchive()
    archive.data[cold.sha256] = b"cold"
    monkeypatch.setattr(
        "taxonomy.library.service.config.is_network_available", lambda: True
    )
    library = Library(catalog, cache, archive=archive)
    assert library.prefetch([cold], max_bytes=4) == []
    assert not cache.path(warm).exists()
    assert cache.path(cold).read_bytes() == b"cold"
    before = cache.status()["entries"][0][2]
    assert before > 0
    assert library.prefetch([cold], max_bytes=4) == []
    assert cache.status()["entries"][0][2] > before


def test_failed_open_does_not_touch(
    catalog: Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cache = Cache(tmp_path, min_free_bytes=0)
    ref = reference(b"PDF")
    with cache.acquire(ref, lambda p: p.write_bytes(b"PDF")):
        pass
    before = cache.status()
    monkeypatch.setattr(
        "taxonomy.library.service.subprocess.run",
        Mock(side_effect=subprocess.CalledProcessError(1, "open")),
    )
    with pytest.raises(subprocess.CalledProcessError):
        Library(catalog, cache).open(ref)
    assert cache.status() == before


def test_open_refreshes_lru_without_preventing_eviction(
    catalog: Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cache = Cache(tmp_path, max_bytes=8, min_free_bytes=0)
    first, second = reference(b"aaaa"), reference(b"bbbb")
    for ref, data in ((first, b"aaaa"), (second, b"bbbb")):
        with cache.acquire(ref, lambda p, data=data: p.write_bytes(data)):  # type: ignore[misc]
            pass
    monkeypatch.setattr("taxonomy.library.service.subprocess.run", Mock())
    Library(catalog, cache).open(first, policy=DownloadPolicy.LOCAL_ONLY)
    assert cache.prune(target=4) == [second.sha256]
    assert cache.prune(target=0) == [first.sha256]


@pytest.mark.parametrize("lose_index", [False, True])
def test_legacy_holds_are_ignored_and_source_intent_survives(
    tmp_path: Path, *, lose_index: bool
) -> None:
    cache = Cache(tmp_path / "state", min_free_bytes=0)
    ref = reference(b"cached")
    with cache.acquire(ref, lambda p: p.write_bytes(b"cached")):
        pass
    with cache.locked() as db:
        db.executescript("CREATE TABLE pin(sha,name); CREATE TABLE viewer(sha);")
        db.execute("INSERT INTO pin VALUES (?, 'trip')", (ref.sha256,))
        db.execute("INSERT INTO viewer VALUES (?)", (ref.sha256,))
        db.commit()
    sources = [[ref.sha256, str(tmp_path / "original.pdf")]]
    write_json(
        cache.root / "intent.json",
        {"pin": [[ref.sha256, "trip"]], "viewer": [[ref.sha256]], "source": sources},
    )
    if lose_index:
        (cache.root / "cache.sqlite3").unlink()
        cache.rebuild([ref])
    with cache.acquire(ref, evictable=True):
        pass
    assert set(cache.status()) == {"bytes", "entries"}
    with cache.locked() as db:
        assert db.execute("SELECT * FROM source").fetchall() == [tuple(sources[0])]
        cache.save_intent(db)
    assert json.loads((cache.root / "intent.json").read_text()) == {"source": sources}
    assert cache.prune(target=0) == [ref.sha256]


def test_promotion_intent_survives_failure_and_index_loss(
    catalog: Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    library = bridge(monkeypatch, catalog, tmp_path)
    old = catalog.register(reference(b"old", archived=False))
    catalog.promote("article", 1, old, expected=None, reason="original")
    source = tmp_path / "replacement.pdf"
    source.write_bytes(b"new")
    owner = article(1)
    with monkeypatch.context() as patch:
        patch.setattr(catalog, "promote", Mock(side_effect=RuntimeError("interrupted")))
        with pytest.raises(RuntimeError):
            integration.promote(owner, source, reason="better scan")
    operation = next(library.operations.pending.glob("*.json"))
    intent = json.loads(operation.read_text())
    assert (
        intent["owner"],
        intent["owner_id"],
        intent["expected"],
        intent["reason"],
    ) == ("article", 1, old.file_id, "better scan")
    source.unlink()
    (library.cache.root / "cache.sqlite3").unlink()
    monkeypatch.setattr("taxonomy.db.models.Article", lambda identity: owner)
    integration.resume_operation(operation.stem)
    primary = catalog.primary("article", 1)
    assert primary is not None and primary.sha256 == hashlib.sha256(b"new").hexdigest()
    assert (
        json.loads(library.operations.path(operation.stem).read_text())["state"]
        == "complete"
    )
    integration.resume_operation(operation.stem)  # idempotent


def test_work_copy_records_intent_before_copy_and_rejects_stale_target(
    catalog: Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    library = bridge(monkeypatch, catalog, tmp_path)
    path = tmp_path / "old.pdf"
    path.write_bytes(b"old")
    ref = library.stage(path)
    catalog.promote("article", 1, ref, expected=None, reason="original")
    with monkeypatch.context() as patch:
        patch.setattr(library, "export", Mock(side_effect=RuntimeError("disk")))
        with pytest.raises(RuntimeError):
            library.work_copy(ref, owner="article", owner_id=1, reason="annotate")
    operation = json.loads(next(library.operations.pending.glob("*.json")).read_text())
    assert (operation["source_file"], operation["expected"], operation["reason"]) == (
        ref.file_id,
        ref.file_id,
        "annotate",
    )
    copy = library.work_copy(ref, owner="article", owner_id=1, reason="annotate")
    copy.write_bytes(b"annotated")
    newer = catalog.register(reference(b"newer"))
    catalog.promote("article", 1, newer, expected=ref.file_id, reason="other edit")
    with pytest.raises(ConflictError, match="target changed"):
        integration.promote(article(1), copy, reason="annotation")
    assert copy.read_bytes() == b"annotated"


def test_archive_retry_does_not_upload_metadata_or_repeat_payloads(
    catalog: Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    archive, backup = FakeArchive(), FakeBackup()
    library = Library(
        catalog,
        Cache(tmp_path / "state", min_free_bytes=0),
        archive=archive,
        backup=backup,
    )
    source = tmp_path / "source.pdf"
    source.write_bytes(b"PDF")
    ref = library.stage(source)
    catalog.promote("article", 1, ref, expected=None, reason="intake")
    library.record_staging_owner(ref, "article", 1)
    library.archive_pending()
    assert len(archive.data) == len(backup.data) == 1
    monkeypatch.setattr(
        library, "archive_file", Mock(side_effect=AssertionError("reupload"))
    )
    assert library.archive_pending() == []
    assert not list((library.cache.root / "checkpoints").glob("*"))


def test_checkpoint_does_not_cover_later_rows(
    catalog: Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    library = Library(
        catalog,
        Cache(tmp_path / "state", min_free_bytes=0),
        archive=FakeArchive(),
        backup=FakeBackup(),
    )
    source = tmp_path / "source.pdf"
    source.write_bytes(b"late")
    ref = library.stage(source)

    def upload_snapshot(reference: FileRef, path: Path) -> str:
        archived = catalog.archive_receipt(ref, "late-version")
        catalog.save_backup(archived, {"id": "late"})
        library.journal(archived, state="receipts_committed")
        return "snapshot-version"

    monkeypatch.setattr(library.archive, "upload", upload_snapshot)
    library.checkpoint()
    job = json.loads((library.cache.root / "jobs" / f"{ref.sha256}.json").read_text())
    assert job["state"] == "receipts_committed" and "checkpoint" not in job


@pytest.mark.parametrize("conflict", [False, True])
def test_merge_retains_range_backing(
    catalog: Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *, conflict: bool
) -> None:
    bridge(monkeypatch, catalog, tmp_path)
    catalog.connection.executescript("INSERT INTO article(id,name) VALUES(2,'target');")
    source, target = article(1), article(2)
    backing = PDFReference(catalog.register(reference(b"scan")), 2, 5, ((8, 9),))
    catalog.bind(1, backing, "source")
    other = PDFReference(catalog.register(reference(b"other")), 1, 3)
    if conflict:
        catalog.bind(2, other, "target")
    integration.preserve_merge(source, target)
    assert catalog.backing(2) == (other if conflict else backing)
    row = catalog.connection.execute(
        "SELECT provenance FROM library_association WHERE owner_id=2 AND file_id=?",
        (backing.file.file_id,),
    ).fetchone()
    assert PDFReference.from_json(row[0]) == backing
    history = catalog.connection.execute(
        "SELECT reason FROM library_history WHERE new_file=?", (backing.file.file_id,)
    ).fetchone()[0]
    assert json.loads(history)["backing"] == backing.to_json()


def test_bounded_transfer_and_hashes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    data = b"x" * (4 * 1024**2 + 17)
    ref = reference(data)
    target = tmp_path / "output"
    chunks = [data[:13], data[13:-9], data[-9:]]
    from taxonomy.apis.library_dropbox import content_hash

    result = receive(chunks, ref, target)
    assert result == content_hash(target) == receive(chunks, ref)
    with pytest.raises(IntegrityError, match="exceeds"):
        receive([b"12345"], reference(b"1234"), target)
    assert target.stat().st_size == 0
    monkeypatch.setattr(
        "taxonomy.library.io.shutil.disk_usage", lambda _: SimpleNamespace(free=5)
    )
    with pytest.raises(CapacityError):
        receive([b"1234"], reference(b"1234"), target, min_free_bytes=2)
    assert target.stat().st_size == 0


def test_streaming_backup_verification_never_materializes(tmp_path: Path) -> None:
    from taxonomy.apis.library_dropbox import DropboxBackup, content_hash

    data = b"PDF"
    source = tmp_path / "input"
    source.write_bytes(data)
    metadata = SimpleNamespace(id="id", rev="rev")
    response = Mock(iter_content=lambda **kwargs: iter([data]))
    client = Mock(files_download=Mock(return_value=(metadata, response)))
    DropboxBackup(client).verify(
        reference(data),
        {"id": "id", "rev": "rev", "content_hash": content_hash(source)},
    )
    assert list(tmp_path.iterdir()) == [source]
    response.close.assert_called_once()


def test_archive_batch_does_not_download_payloads_or_upload_metadata(
    catalog: Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    archive, backup = FakeArchive(), FakeBackup()
    downloads = Mock(
        side_effect=AssertionError("Routine archiving must not read back payloads")
    )
    monkeypatch.setattr(archive, "download", downloads)
    monkeypatch.setattr(backup, "download", downloads)
    monkeypatch.setattr(backup, "verify", downloads)
    library = Library(
        catalog,
        Cache(tmp_path / "state", min_free_bytes=0),
        archive=archive,
        backup=backup,
    )
    source = tmp_path / "source.pdf"
    source.write_bytes(b"PDF")
    ref = library.stage(source)
    catalog.promote("article", 1, ref, expected=None, reason="intake")
    library.record_staging_owner(ref, "article", 1)
    assert len(library.archive_pending(max_files=1, max_bytes=3)) == 1
    assert len(archive.data) == len(backup.data) == 1  # PDF only
    assert catalog.backup(ref) is not None
    job = json.loads((library.cache.root / "jobs" / f"{ref.sha256}.json").read_text())
    assert job["state"] == "receipts_committed"
    downloads.assert_not_called()


def test_exact_file_open_and_export_after_primary_changes(
    catalog: Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    library = Library(catalog, Cache(tmp_path / "state", min_free_bytes=0))
    old, new = catalog.register(reference(b"old")), catalog.register(reference(b"new"))
    catalog.promote("article", 1, old, expected=None, reason="original")
    with library.cache.acquire(old, lambda p: p.write_bytes(b"old")):
        pass
    catalog.promote("article", 1, new, expected=old.file_id, reason="replacement")
    opener = Mock()
    monkeypatch.setattr("taxonomy.library.service.subprocess.run", opener)
    monkeypatch.setattr(
        "taxonomy.library.service.make_archive",
        Mock(side_effect=AssertionError("network")),
    )
    library.open(
        old,
        name="Readable title.pdf",
        policy=DownloadPolicy.LOCAL_ONLY,
        selection=PDFReference(old, 2, 4),
    )
    opened = Path(opener.call_args.args[0][1])
    assert (
        opened.name == "Readable title (PDF pp. 2-4).pdf"
        and opened.read_bytes() == b"old"
    )
    exported = library.export(
        old, tmp_path / "shared.pdf", policy=DownloadPolicy.LOCAL_ONLY
    )
    assert exported.read_bytes() == b"old" and not exported.is_symlink()
    assert not exported.samefile(opened)
    with pytest.raises(FileExistsError):
        library.export(new, exported)


@pytest.mark.parametrize(
    ("media_type", "name", "extension"),
    [
        ("application/pdf", "Readable title.pdf", ".pdf"),
        ("application/rtf", "supplement.rtf", ".rtf"),
        ("application/rtf", None, ".rtf"),
        ("application/octet-stream", "scan.djvu", ".djvu"),
    ],
)
def test_open_cache_preserves_document_name_and_extension(
    catalog: Catalog,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    media_type: str,
    name: str | None,
    extension: str,
) -> None:
    data = b"{\\rtf1 example}"
    ref = catalog.register(replace(reference(data), media_type=media_type))
    ref = catalog.archive_receipt(ref, "v1")
    library = Library(catalog, Cache(tmp_path / "state", min_free_bytes=0))
    with library.cache.acquire(ref, lambda p: p.write_bytes(data)) as cached:
        assert cached.suffix == ref.extension
    if media_type == "application/pdf":
        # Upgrade an existing readable symlink on the next open.
        assert name is not None
        previous = library.cache.root / "views" / ref.sha256 / name
        previous.parent.mkdir(parents=True)
        previous.symlink_to(cached)
    opener = Mock()
    monkeypatch.setattr("taxonomy.library.service.subprocess.run", opener)

    for _ in range(2):
        library.open(ref, name=name, policy=DownloadPolicy.LOCAL_ONLY)
        display = Path(opener.call_args.args[0][1])
        assert display.suffix == extension
        if name is not None:
            assert display.name == name
        assert not display.is_symlink()  # macOS must see the readable name.
        assert display.samefile(cached)
        assert display.read_bytes() == data
        assert cached.exists()  # Existing offline cache remains usable.

    assert library.cache.prune(target=0) == [ref.sha256]
    assert not cached.exists()
    assert not display.exists()


@pytest.mark.parametrize("display_bytes", [b"PDF", b"bad"])
def test_open_existing_display_with_different_inode(
    catalog: Catalog,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    display_bytes: bytes,
) -> None:
    data = b"PDF"
    ref = catalog.register(reference(data))
    library = Library(catalog, Cache(tmp_path / "state", min_free_bytes=0))
    with library.cache.acquire(ref, lambda path: path.write_bytes(data)) as cached:
        pass
    display = library.cache.root / "views" / ref.sha256 / "paper.pdf"
    display.parent.mkdir(parents=True)
    display.write_bytes(display_bytes)
    assert not display.samefile(cached)
    opener = Mock()
    monkeypatch.setattr("taxonomy.library.service.subprocess.run", opener)

    if display_bytes == data:
        library.open(ref, name=display.name, policy=DownloadPolicy.LOCAL_ONLY)
        assert display.samefile(cached)
        opener.assert_called_once_with(["open", str(display)], check=True)
    else:
        with pytest.raises(FileExistsError):
            library.open(ref, name=display.name, policy=DownloadPolicy.LOCAL_ONLY)
        assert not display.samefile(cached)
        assert display.read_bytes() == display_bytes
        opener.assert_not_called()


def test_failed_open_hardlink_does_not_prevent_eviction(
    catalog: Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    data = b"{\\rtf1 example}"
    ref = catalog.register(replace(reference(data), media_type="application/rtf"))
    ref = catalog.archive_receipt(ref, "v1")
    library = Library(catalog, Cache(tmp_path / "state", min_free_bytes=0))
    with library.cache.acquire(ref, lambda p: p.write_bytes(data)) as cached:
        pass
    opener = Mock(side_effect=subprocess.CalledProcessError(1, "open"))
    monkeypatch.setattr("taxonomy.library.service.subprocess.run", opener)
    with pytest.raises(subprocess.CalledProcessError):
        library.open(ref, name="supplement.rtf", policy=DownloadPolicy.LOCAL_ONLY)
    display = Path(opener.call_args.args[0][1])
    assert display.samefile(cached)
    assert library.cache.prune(target=0) == [ref.sha256]
    assert not display.exists()
    assert not cached.exists()


def test_old_extracted_text_survives_replacement_and_eviction(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    target = tmp_path / "paper.txt"
    old = PDFSource(tmp_path / "missing-old.pdf", immutable_key="old scan and ranges")
    new = PDFSource(tmp_path / "missing-new.pdf", immutable_key="new scan and ranges")
    monkeypatch.setattr(PDFSource, "validate", lambda self: None)
    monkeypatch.setattr(
        PDFSource,
        "extract_text",
        lambda self, output: output.write_text(self.immutable_key or ""),
    )
    assert old.read_text(target) == "old scan and ranges"
    assert new.read_text(target) == "new scan and ranges"
    monkeypatch.setattr(
        PDFSource, "extract_text", Mock(side_effect=AssertionError("PDF unavailable"))
    )
    assert old.read_text(target) == "old scan and ranges"
    assert new.text_artifact(target).read_text() == "new scan and ranges"


def test_stale_search_result_rejected_before_open(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    old, new = PDFReference(reference(b"old")), PDFReference(reference(b"new"))
    obj: Any = SimpleNamespace(id=1, name="paper.pdf")
    monkeypatch.setattr(
        "taxonomy.db.models.article.article._search.get_indexed_source", lambda _: new
    )
    backend = Mock(side_effect=AssertionError("must not open stale result"))
    monkeypatch.setattr("taxonomy.library.service.configured_library", backend)
    with pytest.raises(ConflictError, match="stale"):
        Article.open_indexed_source(obj, expected_source=old.cache_key())
    backend.assert_not_called()


def test_search_hit_keeps_source_from_the_same_query(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from taxonomy import search

    db = sqlite3.connect(":memory:")
    assert search.__doc__ is not None
    db.executescript(search.__doc__.split("Schema for the database:", 1)[1])
    monkeypatch.setattr(search, "get_database", lambda: db)
    old = PDFReference(reference(b"old scan"), 2, 4)
    new = PDFReference(reference(b"new scan"), 10, 12)
    search.replace_article_pages(
        1, pages=["searchable specimen"], year=1900, source=old
    )
    hit = search.search("specimen")[0]
    search.replace_article_pages(
        1, pages=["replacement specimen"], year=1900, source=new
    )
    assert hit.source == old
    assert search.search("specimen")[0].source == new


def test_cli_opens_exact_file_offline(
    catalog: Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from . import cli

    library = Library(catalog, Cache(tmp_path / "state", min_free_bytes=0))
    ref = catalog.register(reference(b"PDF"))
    with library.cache.acquire(ref, lambda path: path.write_bytes(b"PDF")):
        pass
    monkeypatch.setattr(cli, "configured_library", lambda **kw: nullcontext(library))
    monkeypatch.setattr(
        "taxonomy.library.cli.config.get_options", lambda: SimpleNamespace()
    )
    opener = Mock()
    monkeypatch.setattr("taxonomy.library.service.subprocess.run", opener)
    cli.main(["open-file", str(ref.file_id), "--offline", "--name", "Old scan.pdf"])
    assert Path(opener.call_args.args[0][1]).name == "Old scan.pdf"
    cli.main(["export", str(ref.file_id), str(tmp_path / "export.pdf"), "--offline"])
    assert (tmp_path / "export.pdf").read_bytes() == b"PDF"


def test_promotion_compare_and_swap_precedes_staging(
    catalog: Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    library = bridge(monkeypatch, catalog, tmp_path)
    current = catalog.register(reference(b"new primary"))
    catalog.promote("article", 1, current, expected=None, reason="another operation")
    source = tmp_path / "missing.pdf"
    with pytest.raises(ConflictError, match="reviewed"):
        integration.promote(article(1), source, reason="stale replay", expected=None)
    assert not library.cache.root.exists()


def test_prefetch_over_capacity_does_not_partially_evict(
    catalog: Catalog, tmp_path: Path
) -> None:
    cache = Cache(tmp_path, max_bytes=4, min_free_bytes=0)
    ref = catalog.register(reference(b"warm"))
    with cache.acquire(ref, lambda path: path.write_bytes(b"warm")):
        pass
    with pytest.raises(CapacityError, match="Prefetch exceeds cache capacity"):
        Library(catalog, cache).prefetch([ref, reference(b"more")], max_bytes=8)
    assert cache.path(ref).exists()


@pytest.mark.parametrize("catalog_state", ["reused", "missing", "archived"])
def test_indexed_open_checks_identity_before_refreshing_receipt(
    catalog: Catalog,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    catalog_state: str,
) -> None:
    library = bridge(monkeypatch, catalog, tmp_path)
    original = replace(reference(b"indexed scan", archived=False), file_id=1)
    indexed = PDFReference(original, 2, 4, ((6, 6),))
    monkeypatch.setattr(
        "taxonomy.db.models.article.article._search.get_indexed_source",
        lambda _: indexed,
    )
    monkeypatch.setattr(
        "taxonomy.library.service.configured_library", lambda: nullcontext(library)
    )
    opener = Mock()
    monkeypatch.setattr(library, "open", opener)
    if catalog_state == "archived":
        registered = catalog.register(original)
        archived = catalog.archive_receipt(registered, "verified-version")
        Article.open_indexed_source(article(1), expected_source=indexed.cache_key())
        opener.assert_called_once_with(archived, name="paper-1.pdf", selection=indexed)
    else:
        if catalog_state == "reused":
            assert (
                catalog.register(reference(b"unrelated scan")).file_id
                == original.file_id
            )
        with pytest.raises(ConflictError, match="Indexed file"):
            Article.open_indexed_source(article(1), expected_source=indexed.cache_key())
        opener.assert_not_called()


def test_replay_rejects_primary_id_reused_after_catalog_restore(
    catalog: Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    library = bridge(monkeypatch, catalog, tmp_path)
    snapshot = tmp_path / "before-intake.sqlite3"
    catalog.snapshot(snapshot)
    original = catalog.register(reference(b"original"))
    catalog.promote("article", 1, original, expected=None, reason="intake")
    source = tmp_path / "replacement.pdf"
    source.write_bytes(b"replacement")
    operation = library.begin_operation(
        source, owner="article", owner_id=1, expected=original.file_id, reason="edit"
    )
    with sqlite3.connect(snapshot) as connection:
        restored = Catalog(connection, writable=True)
        library.catalog = restored
        unrelated = restored.register(reference(b"unrelated"))
        assert unrelated.file_id == original.file_id
        restored.promote("article", 1, unrelated, expected=None, reason="new intake")
        staging = Mock(side_effect=AssertionError("must reject before staging"))
        monkeypatch.setattr(library, "stage", staging)
        with pytest.raises(ConflictError, match="target changed"):
            integration.resume_operation(operation.stem)
        assert restored.primary("article", 1) == unrelated
        staging.assert_not_called()
    assert json.loads(operation.read_text())["state"] == "pending"
    assert source.read_bytes() == b"replacement"


@pytest.mark.parametrize("changed", [False, True])
def test_legacy_index_uses_managed_open_after_migration(
    catalog: Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *, changed: bool
) -> None:
    library = bridge(monkeypatch, catalog, tmp_path)
    indexed = PDFReference(reference(b"indexed scan"), 2, 4)
    managed = PDFReference(
        catalog.register(reference(b"different scan") if changed else indexed.file),
        2,
        4,
    )
    obj = article(1)
    obj.get_pdf_source = lambda: integration.source(managed)
    monkeypatch.setattr(
        "taxonomy.db.models.article.article._search.get_indexed_source",
        lambda _: indexed,
    )
    monkeypatch.setattr(
        "taxonomy.library.service.configured_library", lambda: nullcontext(library)
    )
    opener = Mock()
    monkeypatch.setattr(library, "open", opener)
    if changed:
        with pytest.raises(ConflictError, match="Indexed PDF changed"):
            Article.open_indexed_source(obj, expected_source=indexed.cache_key())
        opener.assert_not_called()
    else:
        Article.open_indexed_source(obj, expected_source=indexed.cache_key())
        opener.assert_called_once_with(managed.file, name=obj.name, selection=managed)


def test_promotion_rechecks_guard_after_staging(
    catalog: Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    library = bridge(monkeypatch, catalog, tmp_path)
    original = catalog.register(reference(b"old"))
    catalog.promote("article", 1, original, expected=None, reason="intake")
    source = tmp_path / "new.pdf"
    source.write_bytes(b"new")
    stage = library.stage

    def rename_while_staging(path: Path) -> FileRef:
        staged = stage(path)
        with catalog.connection:
            catalog.connection.execute("UPDATE article SET path='moved' WHERE id=1")
        return staged

    monkeypatch.setattr(library, "stage", rename_while_staging)
    with pytest.raises(ConflictError, match="target changed"):
        integration.promote(article(1), source, reason="edit")
    assert catalog.primary("article", 1) == original


@pytest.mark.parametrize("already_complete", [False, True])
def test_replay_finishes_interrupted_edit_bookkeeping(
    catalog: Catalog,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    already_complete: bool,
) -> None:
    from . import operations

    library = bridge(monkeypatch, catalog, tmp_path)
    source = tmp_path / "original.pdf"
    source.write_bytes(b"original")
    original = library.stage(source)
    catalog.promote("article", 1, original, expected=None, reason="intake")
    working = library.work_copy(
        original, owner="article", owner_id=1, reason="annotate"
    )
    edit = next(library.operations.pending.glob("*.json"))
    working.write_bytes(b"annotated")
    operation = library.begin_operation(
        working,
        owner="article",
        owner_id=1,
        expected=original.file_id,
        reason="annotation",
    )
    new = library.stage(working)
    catalog.promote("article", 1, new, expected=original.file_id, reason="annotation")

    def interrupt_edit(path: Path, data: dict[str, Any]) -> None:
        if data["kind"] == "edit":
            raise OSError("interrupted edit completion")
        write_json(path, data)

    with monkeypatch.context() as patch:
        patch.setattr(operations, "write_json", interrupt_edit)
        with pytest.raises(OSError, match="interrupted"):
            library.finish_operation(operation, new)
    assert json.loads(operation.read_text())["state"] == "pending"
    assert json.loads(edit.read_text())["state"] == "editing"
    if already_complete:
        # Repair a partial completion written by the previous implementation too.
        data = json.loads(operation.read_text())
        data.update(state="complete", file_id=new.file_id)
        write_json(operation, data)
    integration.resume_operation(operation.stem)
    integration.resume_operation(operation.stem)
    assert (
        json.loads(library.operations.path(edit.stem).read_text())["promoted_file_id"]
        == new.file_id
    )
    assert (
        json.loads(library.operations.path(edit.stem).read_text())["state"]
        == "complete"
    )
    assert (
        json.loads(library.operations.path(operation.stem).read_text())["state"]
        == "complete"
    )
    assert catalog.primary("article", 1) == new


@pytest.mark.parametrize("change", ["catalog", "missing_guard", "receipt"])
def test_replay_requires_identity_guards_but_allows_new_receipts(
    catalog: Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, change: str
) -> None:
    library = bridge(monkeypatch, catalog, tmp_path)
    original = catalog.register(reference(b"old", archived=False))
    catalog.promote("article", 1, original, expected=None, reason="intake")
    source = tmp_path / "new.pdf"
    source.write_bytes(b"new")
    operation = library.begin_operation(
        source, owner="article", owner_id=1, expected=original.file_id, reason="edit"
    )
    data = json.loads(operation.read_text())
    if change == "catalog":
        data["catalog_uuid"] = "different catalog"
    elif change == "missing_guard":
        del data["expected_file"]
    else:
        catalog.archive_receipt(original, "new receipt")
    operation.write_text(json.dumps(data))
    monkeypatch.setattr("taxonomy.db.models.Article", lambda _: article(1))
    if change == "receipt":
        integration.resume_operation(operation.stem)
        current = catalog.primary("article", 1)
        assert current is not None and current.sha256 == reference(b"new").sha256
    else:
        with pytest.raises(ConflictError):
            integration.resume_operation(operation.stem)
        assert catalog.primary("article", 1) == original


@pytest.mark.parametrize("change", ["path", "removed", "redirect", "missing"])
def test_migration_rejects_changed_owner_before_effects(
    catalog: Catalog, tmp_path: Path, change: str
) -> None:
    from .migration import apply_manifest

    source = tmp_path / "original.pdf"
    source.write_bytes(b"PDF")
    manifest = make_manifest(source)
    library = Library(catalog, Cache(tmp_path / "state", min_free_bytes=0))
    with catalog.connection:
        if change == "path":
            catalog.connection.execute("UPDATE article SET path='elsewhere' WHERE id=1")
        elif change == "missing":
            catalog.connection.execute("DELETE FROM article WHERE id=1")
        else:
            catalog.connection.execute(
                "UPDATE article SET kind=? WHERE id=1", (ArticleKind[change].value,)
            )
    launchers = tmp_path / "launchers"
    with pytest.raises(ConflictError):
        apply_manifest(library, manifest, launchers)
    assert not library.cache.root.exists()
    assert not launchers.exists()
    assert catalog.files() == []
    assert source.read_bytes() == b"PDF"


def test_migration_rechecks_owner_after_transfer(
    catalog: Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from .migration import apply_manifest

    source = tmp_path / "original.pdf"
    source.write_bytes(b"PDF")
    library = Library(catalog, Cache(tmp_path / "state", min_free_bytes=0))

    def fake_transfer(ref: FileRef, path: Path) -> FileRef:
        with catalog.connection:
            catalog.connection.execute(
                "UPDATE article SET kind=? WHERE id=1", (ArticleKind.removed.value,)
            )
        return ref

    monkeypatch.setattr(library, "archive_file", fake_transfer)
    with pytest.raises(ConflictError, match="owner changed"):
        apply_manifest(
            library, make_manifest(source), tmp_path / "launchers", upload=True
        )
    assert catalog.primary("article", 1) is None
    operation = next(library.operations.pending.glob("*.json"))
    assert json.loads(operation.read_text())["state"] == "pending"


def test_migration_finishes_streaming_reads_before_binding_ranges(
    catalog: Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from .migration import bind_ranges

    catalog.connection.executescript(
        "INSERT INTO article(id,name) VALUES(2,'second'),(3,'third');"
    )
    ref = catalog.register(reference(b"volume"))
    path = tmp_path / "catalog.sqlite3"
    catalog.snapshot(path)
    # Match the live DELETE journal mode and clirm's streaming select, using
    # separate reader/writer connections to an isolated temporary database.
    reader = sqlite3.connect(f"{path.as_uri()}?mode=ro", uri=True)
    reader.execute("PRAGMA query_only=ON")
    writer = sqlite3.connect(path, timeout=0.05)
    library = Library(Catalog(writer, writable=True), Cache(tmp_path / "state"))

    def selected_articles() -> Iterator[Any]:
        cursor = reader.execute("SELECT id FROM article ORDER BY id")
        try:
            while rows := cursor.fetchmany():
                for (identity,) in rows:
                    yield article(identity)
        finally:
            cursor.close()

    monkeypatch.setattr(Article, "select_valid", selected_articles)
    monkeypatch.setattr(
        integration, "pdf_reference", lambda obj: PDFReference(ref, 2, 3)
    )
    try:
        assert writer.execute("PRAGMA journal_mode").fetchone() == ("delete",)
        bind_ranges(library)
        assert writer.execute(
            "SELECT article_id FROM library_backing ORDER BY article_id"
        ).fetchall() == [(1,), (2,), (3,)]
        bind_ranges(library)  # replay remains idempotent
        assert writer.execute("SELECT count(*) FROM library_backing").fetchone() == (3,)
    finally:
        reader.close()
        writer.close()


def test_migration_resolves_only_manifest_dependents(
    catalog: Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from .migration import apply_manifest

    library = bridge(monkeypatch, catalog, tmp_path)
    catalog.connection.executescript(
        "INSERT INTO article(id,name,kind) VALUES(2,'child',4),(3,'grandchild',4),(4,'item article',7),(5,'unrelated',7);"
    )
    parent = article(1)
    child = article(2, parent=parent, location=(1, 2))
    grandchild = article(3, parent=child, location=(2, 2))
    parent.get_children = lambda: [child, grandchild]  # overlapping dependency paths
    child.get_children = lambda: [grandchild]
    item_article = article(4)
    item: Any = SimpleNamespace(
        id=1,
        clirm_table_name="item_file",
        is_virtual=False,
        get_articles=lambda: [item_article],
    )
    item_article.tags = (ArticleTag.ItemFile(item, 2, 3),)
    article_model = Mock(return_value=parent)
    article_model.select_valid.side_effect = AssertionError(
        "Must not scan all Articles"
    )
    monkeypatch.setattr("taxonomy.db.models.Article", article_model)
    monkeypatch.setattr("taxonomy.db.models.ItemFile", Mock(return_value=item))
    original_resolver = integration.pdf_reference
    resolved = []

    def resolve(obj: Any, **kwargs: Any) -> PDFBacking | None:
        assert obj.id != 5
        resolved.append(obj.id)
        return original_resolver(obj, **kwargs)

    monkeypatch.setattr(integration, "pdf_reference", resolve)
    source = tmp_path / "article.pdf"
    source.write_bytes(b"article PDF")
    manifest = make_manifest(source)
    volume = tmp_path / "volume.pdf"
    volume.write_bytes(b"volume PDF")
    item_row = make_manifest(volume)["files"][0]
    item_row.update(
        owner="item_file", name="volume.pdf", owner_state={"filename": "volume.pdf"}
    )
    item_row.pop("launcher")
    manifest["files"].append(item_row)
    apply_manifest(library, manifest, tmp_path / "launchers")
    article_file, item_file = catalog.primary("article", 1), catalog.primary(
        "item_file", 1
    )
    assert article_file is not None and item_file is not None
    assert catalog.backing(2) == PDFReference(article_file, 1, 2)
    assert catalog.backing(3) == PDFReference(article_file, 2, 2)
    assert catalog.backing(4) == PDFReference(item_file, 2, 3)
    assert catalog.backing(5) is None
    article_model.select_valid.assert_not_called()
    assert set(resolved) == {1, 2, 3, 4}
