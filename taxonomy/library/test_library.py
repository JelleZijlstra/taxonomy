import base64
import fcntl
import hashlib
import json
import sqlite3
import subprocess
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from functools import partial
from pathlib import Path
from typing import Any
from unittest.mock import Mock

import pymupdf
import pytest
from botocore.exceptions import ClientError

from taxonomy import search
from taxonomy.apis.library_dropbox import content_hash
from taxonomy.apis.library_s3 import S3Archive
from taxonomy.db.models.article.pdf import PDFSource

from .audit import audit
from .cache import Cache
from .catalog import Catalog, migrate
from .launchers import Launcher, write
from .references import (
    CapacityError,
    ConflictError,
    FileRef,
    IntegrityError,
    MultiPDFReference,
    NotAvailableOffline,
    PDFReference,
    PDFSegment,
    decode_pdf_backing,
    digest,
)
from .service import Library


def write_bytes(path: Path, *, data: bytes) -> None:
    path.write_bytes(data)


def reference(data: bytes, *, archived: bool = True) -> FileRef:
    return FileRef(
        hashlib.sha256(data).hexdigest(),
        len(data),
        version_id="v1" if archived else None,
    )


@pytest.fixture
def catalog() -> Catalog:
    connection = sqlite3.connect(":memory:")
    connection.executescript("""
        CREATE TABLE article(id INTEGER PRIMARY KEY, name TEXT, path TEXT, kind INTEGER DEFAULT 1);
        CREATE TABLE item_file(id INTEGER PRIMARY KEY, filename TEXT);
        INSERT INTO article(id,name,path) VALUES (1,'paper.pdf','papers');
        INSERT INTO item_file VALUES (1,'volume.pdf');
    """)
    migrate(connection, bucket="test-bucket", region="test-region")
    return Catalog(connection, writable=True)


def test_migration_is_idempotent_and_does_not_backfill(catalog: Catalog) -> None:
    identity = catalog.settings["catalog_uuid"]
    migrate(catalog.connection, bucket="test-bucket", region="test-region")
    assert catalog.settings["catalog_uuid"] == identity
    assert catalog.primary("article", 1) is None
    with pytest.raises(ConflictError):
        migrate(catalog.connection, bucket="other", region="test-region")
    assert catalog.settings["bucket"] == "test-bucket"


def test_promote_preserves_history_and_ranges(catalog: Catalog) -> None:
    old = catalog.register(reference(b"original"))
    new = catalog.register(reference(b"replacement"))
    assert old == catalog.register(reference(b"original"))
    catalog.promote("item_file", 1, old, expected=None, reason="intake")
    backing = PDFReference(old, 2, 3, ((5, 5),))
    catalog.bind(1, backing, "original range")
    catalog.promote("item_file", 1, new, expected=old.file_id, reason="new cover")
    assert catalog.backing(1) == backing
    assert catalog.primary("item_file", 1) == new
    assert catalog.connection.execute(
        "SELECT role FROM library_association WHERE file_id=?", (old.file_id,)
    ).fetchone() == ("secondary",)
    with pytest.raises(ConflictError):
        catalog.promote("item_file", 1, old, expected=old.file_id, reason="stale")
    with pytest.raises(ConflictError):
        catalog.bind(1, PDFReference(new, 2, 3), "retarget")
    assert (
        catalog.connection.execute("SELECT count(*) FROM library_history").fetchone()[0]
        == 2
    )


def test_catalog_readonly(catalog: Catalog) -> None:
    readonly = Catalog(catalog.connection)
    with pytest.raises(PermissionError):
        readonly.register(reference(b"x"))


def test_article_export_for_sharing(
    catalog: Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from contextlib import nullcontext
    from types import SimpleNamespace

    from taxonomy import config
    from taxonomy.db.models.article import article

    from . import service

    library = Library(catalog, Cache(tmp_path / "state", min_free_bytes=0))
    monkeypatch.setattr(service, "configured_library", lambda: nullcontext(library))
    monkeypatch.setattr(article, "_options", config.Options(new_path=tmp_path))
    source = tmp_path / "volume.pdf"
    with pymupdf.open() as pdf:
        for n in range(1, 5):
            pdf.new_page().insert_text((50, 50), f"Page {n}")
        pdf.save(source)
    file = catalog.register(FileRef(*digest(source)))
    library.cache.register_source(file, source)
    ref: PDFReference | None = PDFReference(file)
    art: Any = SimpleNamespace(name="Müller (2026).pdf", get_pdf_reference=lambda: ref)
    exported = article.Article.export_for_sharing(art)
    assert exported == tmp_path / "for-sharing" / art.name
    assert exported.read_bytes() == source.read_bytes()
    assert not exported.samefile(source)
    exported.write_bytes(b"Existing copy")
    with pytest.raises(FileExistsError):
        article.Article.export_for_sharing(art)
    assert exported.read_bytes() == b"Existing copy"

    art.name = "Chapter"
    ref = PDFReference(file, 3, 4, ((1, 1),))
    chapter = article.Article.export_for_sharing(art)
    assert chapter.name == "Chapter.pdf"
    with pymupdf.open(chapter) as pdf:
        assert [p.get_text().strip() for p in pdf] == ["Page 3", "Page 4", "Page 1"]
    art.name = "../outside.pdf"
    with pytest.raises(ValueError, match="filename"):
        article.Article.export_for_sharing(art)
    art.name = "Missing.pdf"
    ref = PDFReference(file, 5)
    with pytest.raises(ValueError, match="Invalid source PDF range"):
        article.Article.export_for_sharing(art)
    assert not (tmp_path / "for-sharing" / art.name).exists()
    ref = None
    with pytest.raises(ValueError, match="no managed PDF"):
        article.Article.export_for_sharing(art)


def test_multi_pdf_backing(
    catalog: Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    library = Library(catalog, Cache(tmp_path / "state", min_free_bytes=0))

    def source(label: str) -> FileRef:
        path = tmp_path / f"{label}.pdf"
        with pymupdf.open() as pdf:
            for n in range(1, 4):
                pdf.new_page().insert_text((50, 50), f"{label} page {n}")
            pdf.save(path)
        file = catalog.register(FileRef(*digest(path)))
        library.cache.register_source(file, path)
        return file

    first, second = source("first"), source("second")
    backing = MultiPDFReference(
        (
            PDFSegment(PDFReference(first, 2, 3), "Pl. I-2"),
            PDFSegment(PDFReference(second, 3, 3), "Pl. II-3"),
            PDFSegment(PDFReference(first, 1, 1), "Letterpress"),
        )
    )
    catalog.rebind(1, backing, expected=None, reason="Bound-volume reading order")
    assert catalog.backing(1) == decode_pdf_backing(backing.to_json()) == backing
    assert decode_pdf_backing(PDFReference(first).to_json()) == PDFReference(first)
    assert backing.page_count == 4
    assert backing.page_location(3) == (backing.segments[1], 3)
    assert backing.select(2, 3).segments == (
        PDFSegment(PDFReference(first, 3, 3), "Pl. I-2"),
        backing.segments[1],
    )
    with pytest.raises(ValueError, match="Overlapping"):
        MultiPDFReference((*backing.segments, PDFSegment(PDFReference(first, 1, 2))))
    unregistered = MultiPDFReference(
        (PDFSegment(PDFReference(reference(b"unregistered"), 1, 1)),)
    )
    with pytest.raises(ConflictError, match="registered"):
        catalog.rebind(1, unregistered, expected=backing, reason="Invalid replacement")

    def check_reading_copy(path: Path) -> None:
        with pymupdf.open(path) as pdf:
            assert [page.get_text().strip() for page in pdf] == [
                "first page 2",
                "first page 3",
                "second page 3",
                "first page 1",
            ]
            assert pdf.get_toc() == [
                [1, "Pl. I-2", 1],
                [1, "Pl. II-3", 3],
                [1, "Letterpress", 4],
            ]

    with library.local_assembled_pdf(backing, use=False) as local:
        path = local.path
        check_reading_copy(path)
    assert not path.exists()
    check_reading_copy(library.export(backing, tmp_path / "combined.pdf"))

    opener = Mock()
    monkeypatch.setattr(subprocess, "run", opener)
    library.open_assembled_pdf(backing, name="Reading copy")
    args, kwargs = opener.call_args
    assert args[0][0] == "open" and kwargs == {"check": True}
    view = Path(args[0][1])
    assert view.name == "Reading copy.pdf"
    check_reading_copy(view)

    with sqlite3.connect(":memory:") as search_db:
        assert search.__doc__ is not None
        search_db.executescript(search.__doc__.split("Schema for the database:", 1)[1])
        monkeypatch.setattr(search, "get_database", lambda: search_db)
        with pymupdf.open(view) as pdf:
            pages = [page.get_text() for page in pdf]
        search.replace_article_pages(1, pages=pages, year=1900, source=backing)
        (hit,) = search.search("second")
        assert hit.source == backing and hit.page_num == 3


def test_snapshot(catalog: Catalog, tmp_path: Path) -> None:
    target = tmp_path / "snapshot.sqlite3"
    catalog.snapshot(target)
    restored = Catalog.open(target)
    assert restored.settings == catalog.settings
    with pytest.raises(FileExistsError):
        catalog.snapshot(target)
    restored.close()


def test_cache_lru_and_protections(tmp_path: Path) -> None:
    cache = Cache(tmp_path, max_bytes=8, min_free_bytes=0)
    a, b, c = [reference(data) for data in (b"aaaa", b"bbbb", b"cccc")]
    for ref, data in ((a, b"aaaa"), (b, b"bbbb")):
        with cache.acquire(ref, partial(write_bytes, data=data)):
            pass
    with cache.acquire(a):
        pass
    before = cache.status()["entries"]
    with cache.acquire(b, use=False):
        pass
    assert cache.status()["entries"] == before
    with cache.acquire(c, lambda p: p.write_bytes(b"cccc")):
        pass
    assert cache.path(a).exists() and not cache.path(b).exists()
    assert len(cache.prune(target=0)) == 2


@pytest.mark.parametrize("media_type", ["application/pdf", "application/octet-stream"])
def test_read_fallback_holds_shared_lease_without_initializing_cache(
    tmp_path: Path, media_type: str
) -> None:
    shared = Cache(tmp_path / "shared", min_free_bytes=0)
    private = Cache(tmp_path / "private", read_fallback=shared)
    ref = reference(b"shared PDF")
    ref = FileRef(ref.sha256, ref.size_bytes, media_type=media_type)
    with pytest.raises(NotAvailableOffline), private.review(ref):
        pytest.fail("A missing cache must not provide a PDF")
    assert not shared.root.exists()
    assert not private.root.exists()

    with shared.acquire(ref, partial(write_bytes, data=b"shared PDF")):
        pass
    with (shared.root / "cache.lock").open("rb") as lock:
        readers = (
            (private.review, private.acquire)
            if media_type == "application/pdf"
            else (private.review,)
        )
        for read in readers:
            with read(ref) as path:
                assert path == shared.path(ref)
                with pytest.raises(BlockingIOError):
                    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            if read == private.review:
                assert not private.root.exists()
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            fcntl.flock(lock, fcntl.LOCK_UN)
    with shared.read_cached_pdf(ref) as pdf_path:
        assert (pdf_path is not None) == (media_type == "application/pdf")

    path = shared.path(ref)
    path.chmod(0o644)
    path.write_bytes(b"corrupt")
    with pytest.raises(IntegrityError), private.review(ref):
        pytest.fail("A corrupt cache entry must not provide a PDF")


def test_cache_budget_counts_unindexed_files(tmp_path: Path) -> None:
    cache = Cache(tmp_path, max_bytes=8, min_free_bytes=0)
    unindexed = cache.root / "cache" / "aa" / "unindexed"
    unindexed.parent.mkdir(parents=True)
    unindexed.write_bytes(b"data")
    incoming = reference(b"12345")
    with (
        pytest.raises(CapacityError),
        cache.acquire(incoming, lambda path: path.write_bytes(b"12345")),
    ):
        pass
    assert unindexed.read_bytes() == b"data"
    assert not cache.path(incoming).exists()


def test_audit_is_cold_and_lru_is_clock_independent(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cache = Cache(tmp_path, max_bytes=12, min_free_bytes=0)
    a, b = reference(b"aaaa"), reference(b"bbbb")
    with cache.acquire(a, lambda p: p.write_bytes(b"aaaa"), use=False):
        pass
    assert cache.status()["entries"][0][2] == 0
    monkeypatch.setattr("taxonomy.library.cache.time.time", lambda: 100)
    with cache.acquire(b, lambda p: p.write_bytes(b"bbbb")):
        pass
    monkeypatch.setattr("taxonomy.library.cache.time.time", lambda: 1)
    with cache.acquire(a):
        pass
    cache.prune(target=4)
    assert cache.path(a).exists() and not cache.path(b).exists()


def test_corrupt_and_interrupted_downloads_never_publish(tmp_path: Path) -> None:
    cache = Cache(tmp_path, min_free_bytes=0)
    ref = reference(b"right")
    with (
        pytest.raises(IntegrityError),
        cache.acquire(ref, lambda p: p.write_bytes(b"wrong")),
    ):
        pass
    assert not cache.path(ref).exists()
    assert not list(tmp_path.rglob(".download-*"))
    with pytest.raises(NotAvailableOffline), cache.acquire(ref):
        pass
    assert cache.status()["bytes"] == 0


def test_modified_cache_is_never_evicted(tmp_path: Path) -> None:
    cache = Cache(tmp_path, min_free_bytes=0)
    ref = reference(b"original")
    with cache.acquire(ref, lambda p: p.write_bytes(b"original")) as path:
        path.chmod(0o644)
        path.write_bytes(b"edited")
    with pytest.raises(CapacityError):
        cache.prune(target=0)
    assert cache.path(ref).read_bytes() == b"edited"


def test_concurrent_requests_download_once(tmp_path: Path) -> None:
    cache = Cache(tmp_path, min_free_bytes=0)
    ref = reference(b"content")
    barrier = threading.Barrier(2)
    downloads = []

    def download(path: Path) -> None:
        downloads.append(path)
        path.write_bytes(b"content")

    def read() -> bytes:
        barrier.wait()
        with cache.acquire(ref, download) as path:
            return path.read_bytes()

    with ThreadPoolExecutor(2) as pool:
        futures = [pool.submit(read) for _ in range(2)]
        assert [future.result(timeout=10) for future in futures] == [
            b"content",
            b"content",
        ]
    assert len(downloads) == 1


def test_legacy_source_and_unarchived_cache_are_protected(tmp_path: Path) -> None:
    cache = Cache(tmp_path / "state", min_free_bytes=0)
    ref = reference(b"content", archived=False)
    original = tmp_path / "original.pdf"
    original.write_bytes(b"content")
    cache.register_source(ref, original)
    with cache.acquire(ref) as path:
        assert path == original
    cache.prune(target=0)
    assert original.exists()
    assert not cache.path(ref).exists()


def test_local_only_does_not_construct_backend(
    catalog: Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    backend = Mock(side_effect=AssertionError("network"))
    monkeypatch.setattr("taxonomy.library.service.make_archive", backend)
    library = Library(catalog, Cache(tmp_path, min_free_bytes=0))
    with pytest.raises(NotAvailableOffline), library.local_file(reference(b"x")):
        pass
    backend.assert_not_called()


def test_launchers_are_bounded_and_preserve_identity(tmp_path: Path) -> None:
    identity = str(uuid.uuid4())
    launcher = Launcher(identity, 1)
    target = write(tmp_path, Path("folder/paper.pdf.taxonomy"), launcher)
    assert Launcher.read(target, identity) == launcher
    assert write(tmp_path, Path("folder/paper.pdf.taxonomy"), launcher) == target
    with pytest.raises(ConflictError):
        write(tmp_path, Path("folder/paper.pdf.taxonomy"), Launcher(identity, 2))
    with pytest.raises(ValueError, match=r"."):
        Launcher.read(target, str(uuid.uuid4()))
    with pytest.raises(ValueError, match=r"."):
        write(tmp_path, Path("../escape.taxonomy"), launcher)
    with pytest.raises(ConflictError):
        write(tmp_path, Path("Folder/paper.pdf.taxonomy"), launcher)
    target.write_text("x" * 17000)
    with pytest.raises(ValueError, match=r"."):
        Launcher.read(target, identity)


def test_launcher_rejects_commands_and_symlinks(tmp_path: Path) -> None:
    identity = str(uuid.uuid4())
    path = tmp_path / "evil.taxonomy"
    data = json.loads(Launcher(identity, 1).encode())
    data["command"] = "do something"
    path.write_text(json.dumps(data))
    with pytest.raises(ValueError, match=r"."):
        Launcher.read(path, identity)
    (tmp_path / "link").symlink_to(tmp_path, target_is_directory=True)
    with pytest.raises(ValueError, match=r"."):
        write(tmp_path, Path("link/file.taxonomy"), Launcher(identity, 1))


def test_text_cache_survives_eviction(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ref = PDFReference(reference(b"pdf"), 2, 3)
    source = PDFSource(
        tmp_path / "absent.pdf", 2, 3, immutable_key=ref.cache_key(), reference=ref
    )
    text = tmp_path / "text.txt"
    text.write_text("persistent text")
    text.with_suffix(".source.json").write_text(ref.cache_key())
    monkeypatch.setattr(
        PDFSource, "validate", Mock(side_effect=AssertionError("must not hydrate"))
    )
    assert source.store_text(text) == text
    assert source.select(2, 2).reference == PDFReference(ref.file, 3, 3)


def test_audit_empty_cache_and_empty_launchers(
    catalog: Catalog, tmp_path: Path
) -> None:
    ref = catalog.register(reference(b"x"))
    catalog.promote("article", 1, ref, expected=None, reason="test")
    rows = list(audit(catalog, tmp_path / "absent"))
    assert {row.kind for row in rows} == {
        "unarchived",
        "backup_pending",
        "missing_launcher",
    }
    assert not (tmp_path / "absent").exists()


def test_dropbox_hash_is_not_full_file_sha(tmp_path: Path) -> None:
    path = tmp_path / "file"
    path.write_bytes(b"abc")
    assert (
        content_hash(path)
        == hashlib.sha256(hashlib.sha256(b"abc").digest()).hexdigest()
    )
    assert content_hash(path) != digest(path)[0]


def test_s3_upload_and_duplicate_adoption(tmp_path: Path) -> None:
    data = b"archive"
    ref = reference(data, archived=False)
    path = tmp_path / "file"
    path.write_bytes(data)
    client = Mock()
    client.put_object.return_value = {"VersionId": "v1"}
    client.head_object.return_value = {
        "VersionId": "v1",
        "ContentLength": len(data),
        "ObjectLockLegalHoldStatus": "ON",
        "ChecksumSHA256": base64.b64encode(hashlib.sha256(data).digest()).decode(),
    }
    client.get_object.side_effect = AssertionError("Uploads must not download payloads")
    client.head_object.side_effect = [
        ClientError({"Error": {"Code": "404"}}, "HeadObject"),
        client.head_object.return_value,
    ]
    archive = S3Archive(client, "bucket")
    assert archive.upload(ref, path) == "v1"
    args = client.put_object.call_args.kwargs
    assert args["IfNoneMatch"] == "*" and args["ObjectLockLegalHoldStatus"] == "ON"
    client.get_object.assert_not_called()
    assert client.head_object.call_args.kwargs["VersionId"] == "v1"
    assert client.head_object.call_args.kwargs["ChecksumMode"] == "ENABLED"
    client.head_object.side_effect = None
    client.put_object.side_effect = AssertionError("duplicate payload upload")
    assert archive.upload(ref, path) == "v1"
    client.get_object.assert_not_called()


class FakeArchive:
    def __init__(self) -> None:
        self.data: dict[str, bytes] = {}

    def upload(self, reference: FileRef, path: Path) -> str:
        self.data.setdefault(reference.sha256, path.read_bytes())
        assert self.data[reference.sha256] == path.read_bytes()
        return "v1"

    def download(
        self, reference: FileRef, target: Path, *, min_free_bytes: int = 0
    ) -> None:
        target.write_bytes(self.data[reference.sha256])

    def stat(self, reference: FileRef) -> None:
        assert reference.sha256 in self.data


class FakeBackup:
    def verify(self, reference: FileRef, receipt: dict[str, str]) -> None:
        assert (
            hashlib.sha256(self.data[reference.sha256]).hexdigest() == reference.sha256
        )

    def __init__(self) -> None:
        self.data: dict[str, bytes] = {}
        self.fail = False

    def stat(self, receipt: dict[str, str]) -> None:
        assert receipt["id"] in self.data

    def upload(self, reference: FileRef, path: Path) -> dict[str, str]:
        if self.fail:
            raise RuntimeError("quota")
        self.data.setdefault(reference.sha256, path.read_bytes())
        return {"id": reference.sha256, "rev": "r1", "sha256": reference.sha256}

    def download(
        self,
        reference: FileRef,
        receipt: dict[str, str],
        target: Path,
        *,
        min_free_bytes: int = 0,
    ) -> None:
        target.write_bytes(self.data[reference.sha256])


def test_archive_restart_and_independent_restore(
    catalog: Catalog, tmp_path: Path
) -> None:
    source = tmp_path / "source.pdf"
    source.write_bytes(b"fixture")
    archive, backup = FakeArchive(), FakeBackup()
    library = Library(
        catalog,
        Cache(tmp_path / "state", min_free_bytes=0),
        archive=archive,
        backup=backup,
    )
    ref = library.stage(source)
    # Failure after S3 completion must retain the staged bytes and S3 receipt.
    backup.fail = True
    with pytest.raises(RuntimeError, match="quota"):
        library.archive_file(ref, source)
    assert ref.file_id is not None
    assert catalog.file(ref.file_id).version_id == "v1"
    assert catalog.backup(ref) is None
    backup.fail = False
    archived = library.archive_file(ref, source)
    assert len(archive.data) == 1 and catalog.backup(ref) is not None
    # Restore must not need S3 or the registered staging/original path.
    unavailable_archive = Mock()
    fresh = Library(
        catalog,
        Cache(tmp_path / "fresh", min_free_bytes=0),
        archive=unavailable_archive,
        backup=backup,
    )
    fresh.restore_backup(archived)
    assert fresh.cache.path(archived).read_bytes() == b"fixture"
    unavailable_archive.download.assert_not_called()


def test_binding_identity_survives_receipt_commit(catalog: Catalog) -> None:
    ref = catalog.register(reference(b"scan", archived=False))
    catalog.bind(1, PDFReference(ref, 2, 3), "intake")
    archived = catalog.archive_receipt(ref, "version-1")
    catalog.bind(1, PDFReference(archived, 2, 3), "retry after archival")
    assert catalog.backing(1) == PDFReference(archived, 2, 3)


def test_secondary_tags_and_identity_guard(catalog: Catalog) -> None:
    from taxonomy.db.models.article import ArticleTag

    catalog.connection.execute("ALTER TABLE article ADD COLUMN tags TEXT")
    a = catalog.register(reference(b"a"))
    b = catalog.register(reference(b"b"))
    catalog.promote("article", 1, a, expected=None, reason="first")
    catalog.promote("article", 1, b, expected=a.file_id, reason="replacement")
    tags = json.loads(
        catalog.connection.execute("SELECT tags FROM article").fetchone()[0]
    )
    assert tags == [
        [
            ArticleTag.SecondaryFile._tag,
            a.file_id,
            "previous primary",
            "",
            "replacement",
        ]
    ]
    with pytest.raises(sqlite3.IntegrityError, match="immutable"), catalog.connection:
        catalog.connection.execute("UPDATE library_file SET size_bytes=100")
    with pytest.raises(sqlite3.IntegrityError, match="retained"), catalog.connection:
        catalog.connection.execute("DELETE FROM library_file")


def test_nested_lease_prevents_same_thread_eviction(tmp_path: Path) -> None:
    cache = Cache(tmp_path, max_bytes=4, min_free_bytes=0)
    a, b = reference(b"aaaa"), reference(b"bbbb")
    with cache.acquire(a, lambda p: p.write_bytes(b"aaaa")):
        with (
            cache.acquire(a),
            pytest.raises(CapacityError),
            cache.acquire(b, lambda p: p.write_bytes(b"bbbb")),
        ):
            pass
        assert cache.path(a).exists()
    cache.prune(target=0)
    assert not cache.path(a).exists()


def test_recovered_cache_is_conservative_and_symlinks_rejected(tmp_path: Path) -> None:
    cache = Cache(tmp_path / "state", min_free_bytes=0)
    ref = reference(b"data")
    path = cache.path(ref)
    path.parent.mkdir(parents=True)
    path.write_bytes(b"data")
    cache.rebuild([ref])
    with pytest.raises(CapacityError):
        cache.prune(target=0)
    with cache.acquire(ref, evictable=True):
        pass
    assert cache.prune(target=0) == [ref.sha256]
    outside = tmp_path / "outside"
    outside.mkdir()
    path.parent.rmdir()
    path.parent.symlink_to(outside, target_is_directory=True)
    with (
        pytest.raises(IntegrityError),
        cache.acquire(ref, lambda p: p.write_bytes(b"data")),
    ):
        pass
    assert list(outside.iterdir()) == []


def test_pending_backup_cache_is_protected(
    catalog: Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from .references import DownloadPolicy

    monkeypatch.setattr(
        "taxonomy.library.service.config.is_network_available", lambda: True
    )
    ref = catalog.register(reference(b"scan"))
    ref = catalog.archive_receipt(ref, "v1")
    archive = FakeArchive()
    archive.data[ref.sha256] = b"scan"
    library = Library(catalog, Cache(tmp_path, min_free_bytes=0), archive=archive)
    with library.local_file(ref, policy=DownloadPolicy.ALLOW):
        pass
    with pytest.raises(CapacityError):
        library.cache.prune(target=0)
    assert library.cache.path(ref).exists()


def test_s3_multipart_conditional_completion_and_abort(tmp_path: Path) -> None:
    data = b"x" * (6 * 1024**2)
    path = tmp_path / "large.pdf"
    path.write_bytes(data)
    ref = reference(data, archived=False)
    client = Mock()
    client.create_multipart_upload.return_value = {"UploadId": "upload"}
    client.upload_part.return_value = {"ETag": "part-etag"}
    client.complete_multipart_upload.return_value = {"VersionId": "v1"}
    checksums = b"".join(
        hashlib.sha256(chunk).digest()
        for chunk in (data[: 5 * 1024**2], data[5 * 1024**2 :])
    )
    client.head_object.return_value = {
        "VersionId": "v1",
        "ContentLength": len(data),
        "ObjectLockLegalHoldStatus": "ON",
        "ChecksumSHA256": (
            base64.b64encode(hashlib.sha256(checksums).digest()).decode() + "-2"
        ),
    }
    client.get_object.side_effect = AssertionError("Uploads must not download payloads")
    client.head_object.side_effect = [
        ClientError({"Error": {"Code": "404"}}, "HeadObject"),
        client.head_object.return_value,
    ]
    archive = S3Archive(client, "bucket")
    assert archive.upload(ref, path, part_size=5 * 1024**2) == "v1"
    assert (
        client.create_multipart_upload.call_args.kwargs["ObjectLockLegalHoldStatus"]
        == "ON"
    )
    assert client.upload_part.call_count == 2
    assert client.complete_multipart_upload.call_args.kwargs["IfNoneMatch"] == "*"
    client.head_object.side_effect = None
    client.complete_multipart_upload.side_effect = ClientError(
        {"Error": {"Code": "PreconditionFailed"}}, "CompleteMultipartUpload"
    )
    assert archive.upload(ref, path, part_size=5 * 1024**2) == "v1"
    client.get_object.assert_not_called()
    client.head_object.side_effect = ClientError(
        {"Error": {"Code": "404"}}, "HeadObject"
    )
    client.upload_part.side_effect = RuntimeError("interrupted")
    client.abort_multipart_upload.side_effect = ClientError(
        {"Error": {"Code": "NoSuchUpload"}}, "AbortMultipartUpload"
    )
    with pytest.raises(RuntimeError, match="interrupted"):
        archive.upload(ref, path, part_size=5 * 1024**2)
    assert client.abort_multipart_upload.call_args.kwargs["UploadId"] == "upload"


def test_s3_existing_wrong_bytes_and_missing_hold_rejected(tmp_path: Path) -> None:
    path = tmp_path / "file"
    path.write_bytes(b"good")
    ref = reference(b"good")
    client = Mock()
    client.put_object.side_effect = ClientError(
        {"Error": {"Code": "PreconditionFailed"}}, "PutObject"
    )
    client.head_object.return_value = {
        "VersionId": "v1",
        "ContentLength": 4,
        "ObjectLockLegalHoldStatus": "OFF",
    }
    with pytest.raises(IntegrityError):
        S3Archive(client, "bucket").upload(ref, path)
    client.get_object.assert_not_called()

    client.head_object.return_value["ObjectLockLegalHoldStatus"] = "ON"
    client.head_object.return_value["ChecksumSHA256"] = base64.b64encode(
        hashlib.sha256(b"evil").digest()
    ).decode()
    with pytest.raises(IntegrityError):
        S3Archive(client, "bucket").upload(ref, path)
    client.get_object.assert_not_called()


@pytest.mark.parametrize("size", [4, 6 * 1024**2])
@pytest.mark.parametrize("checksum", [None, "wrong"])
def test_s3_upload_rejects_missing_or_wrong_checksum_without_downloading(
    tmp_path: Path, size: int, checksum: str | None
) -> None:
    data = b"x" * size
    path = tmp_path / "source.pdf"
    path.write_bytes(data)
    client = Mock()
    client.put_object.return_value = {"VersionId": "v1"}
    client.create_multipart_upload.return_value = {"UploadId": "upload"}
    client.upload_part.return_value = {"ETag": "etag"}
    client.complete_multipart_upload.return_value = {"VersionId": "v1"}
    client.head_object.return_value = {
        "ContentLength": size,
        "ObjectLockLegalHoldStatus": "ON",
    }
    if checksum is not None:
        client.head_object.return_value["ChecksumSHA256"] = checksum
    client.head_object.side_effect = [
        ClientError({"Error": {"Code": "404"}}, "HeadObject"),
        client.head_object.return_value,
    ]
    with pytest.raises(IntegrityError, match="checksum"):
        S3Archive(client, "bucket").upload(reference(data), path, part_size=5 * 1024**2)
    client.get_object.assert_not_called()


def test_dropbox_session_and_conflict_restore(tmp_path: Path) -> None:
    from types import SimpleNamespace

    from dropbox import files
    from dropbox.exceptions import ApiError

    from taxonomy.apis.library_dropbox import DropboxBackup

    data = b"0123456789abcdef"
    path = tmp_path / "source"
    path.write_bytes(data)
    ref = reference(data)
    metadata = SimpleNamespace(
        id="id:test", rev="revision", size=len(data), content_hash=content_hash(path)
    )
    client = Mock()
    client.files_upload_session_start.return_value = SimpleNamespace(
        session_id="session"
    )
    client.files_upload_session_finish.return_value = metadata
    client.files_get_metadata.side_effect = ApiError(
        "request", files.GetMetadataError.path(files.LookupError.not_found), None, None
    )
    backup = DropboxBackup(client)
    receipt = backup.upload(ref, path, part_size=4)
    assert client.files_upload_session_append_v2.call_count == 2
    final = client.files_upload_session_finish.call_args.args
    assert final[0] == b"cdef" and final[1].offset == 12
    assert (
        final[2].strict_conflict and not final[2].autorename and final[2].mode.is_add()
    )
    conflict = files.WriteError.conflict(files.WriteConflictError.file)
    client.files_upload.side_effect = ApiError(
        "request",
        files.UploadError.path(files.UploadWriteFailed(reason=conflict)),
        None,
        None,
    )
    client.files_get_metadata.side_effect = None
    client.files_get_metadata.return_value = metadata
    assert backup.upload(ref, path) == receipt
    client.files_download.assert_not_called()
    response = Mock(iter_content=lambda **kwargs: iter([data]))
    client.files_download.return_value = (metadata, response)
    backup.download(ref, receipt, tmp_path / "restored")
    assert (tmp_path / "restored").read_bytes() == data
    client.files_download.assert_called_once_with("rev:revision")
    response.close.assert_called_once()
    metadata.content_hash = "wrong"
    with pytest.raises(IntegrityError):
        backup.upload(ref, path)


def make_manifest(source: Path) -> dict[str, Any]:
    sha, size = digest(source)
    return {
        "format": "taxonomy-library-manifest",
        "version": 2,
        "files": [
            {
                "owner": "article",
                "id": 1,
                "name": "paper.pdf",
                "owner_state": {"name": "paper.pdf", "path": "papers", "kind": 1},
                "launcher": "papers/paper.pdf.taxonomy",
                "source": str(source),
                "status": "local",
                "sha256": sha,
                "size_bytes": size,
                "media_type": "application/pdf",
            }
        ],
    }


def test_migration_resume_checkpoint_restore_and_separate_retirement(
    catalog: Catalog, tmp_path: Path
) -> None:
    from .migration import (
        apply_manifest,
        plan_manifest,
        retire_original,
        retirement_eligible,
    )
    from .service import restore_checkpoint

    original = tmp_path / "paper.pdf"
    original.write_bytes(b"fixture PDF")
    manifest = make_manifest(original)
    archive, backup = FakeArchive(), FakeBackup()
    library = Library(
        catalog,
        Cache(tmp_path / "state", min_free_bytes=0),
        archive=archive,
        backup=backup,
    )
    launchers = tmp_path / "launchers"
    plan_manifest(library, manifest, launchers)
    assert (
        not launchers.exists()
        and not library.cache.root.exists()
        and catalog.files() == []
    )
    backup.fail = True
    with pytest.raises(RuntimeError, match="quota"):
        apply_manifest(
            library, manifest, launchers, upload=True, freeze_ranges=lambda _: None
        )
    assert original.exists() and catalog.primary("article", 1) is None
    backup.fail = False
    apply_manifest(
        library, manifest, launchers, upload=True, freeze_ranges=lambda _: None
    )
    ref = catalog.primary("article", 1)
    assert ref is not None
    assert original.read_bytes() == b"fixture PDF"
    assert retirement_eligible(library, ref, original)
    # Historical checkpoints remain readable, but migration no longer creates them.
    assert not list((library.cache.root / "checkpoints").glob("*.json"))
    library.checkpoint()
    job = json.loads((library.cache.root / "jobs" / f"{ref.sha256}.json").read_text())
    restored_path = tmp_path / "restore.sqlite3"
    restore_checkpoint(
        job["checkpoint"], restored_path, from_dropbox=True, backup=backup
    )
    restored = Catalog.open(restored_path)
    assert restored.primary("article", 1) == ref and restored.backup(
        ref
    ) == catalog.backup(ref)
    restored.close()
    with pytest.raises(FileExistsError):
        restore_checkpoint(
            job["checkpoint"], restored_path, from_dropbox=True, backup=backup
        )
    retire_original(library, ref, original, launchers)
    assert (
        not original.exists() and library.cache.path(ref).read_bytes() == b"fixture PDF"
    )
    assert library.cache.prune(target=0) == [ref.sha256]
    assert len(list(launchers.rglob("*.taxonomy"))) == 1


def test_migration_changed_source_and_budget_leave_everything_untouched(
    catalog: Catalog, tmp_path: Path
) -> None:
    from .migration import apply_manifest

    original = tmp_path / "paper.pdf"
    original.write_bytes(b"a")
    manifest = make_manifest(original)
    library = Library(catalog, Cache(tmp_path / "state", min_free_bytes=0))
    original.write_bytes(b"b")
    with pytest.raises(IntegrityError):
        apply_manifest(
            library, manifest, tmp_path / "launchers", freeze_ranges=lambda _: None
        )
    original.write_bytes(b"a")
    with pytest.raises(ValueError, match="limits"):
        apply_manifest(
            library,
            manifest,
            tmp_path / "launchers",
            upload=True,
            max_bytes=0,
            freeze_ranges=lambda _: None,
        )
    assert not library.cache.root.exists() and catalog.files() == []


def test_search_keeps_indexed_scan_and_rolls_back_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from taxonomy import search

    db = sqlite3.connect(":memory:")
    db.execute(
        "CREATE TABLE pages(article_id INTEGER, page_num INTEGER, year INTEGER, text TEXT CHECK(text != 'fail'))"
    )
    monkeypatch.setattr(search, "get_database", lambda: db)
    original = PDFReference(reference(b"scan"), 2, 3)
    search.replace_article_pages(1, pages=["old text"], year=1900, source=original)
    assert search.get_indexed_source(1) == original
    with pytest.raises(sqlite3.IntegrityError):
        search.replace_article_pages(
            1, pages=["fail"], year=1901, source=PDFReference(reference(b"replacement"))
        )
    assert search.get_article_pages(1)[0].text == "old text"
    assert search.get_indexed_source(1) == original
    search.remove_article_pages(1)
    assert search.get_indexed_source(1) is None


def test_item_text_index_survives_missing_pdf(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import pymupdf

    from taxonomy.db.models.article.pdf_matching import get_pdf_text_index

    path = tmp_path / "source.pdf"
    with pymupdf.open() as document:
        document.new_page().insert_text((72, 72), "Persistent whole-volume text")
        document.save(path)
    sha, size = digest(path)
    reference = PDFReference(FileRef(sha, size))
    source = PDFSource(path, immutable_key=reference.cache_key())
    index = get_pdf_text_index(source, tmp_path / "text")
    path.unlink()
    assert get_pdf_text_index(source, tmp_path / "text") == index
    assert "Persistent whole-volume text" in index.pages[0].text


def test_model_bridge_preserves_item_ranges_and_nested_parts(
    catalog: Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from contextlib import nullcontext
    from types import SimpleNamespace

    from taxonomy.db.constants import ArticleKind
    from taxonomy.db.models.article import ArticleTag

    from . import integration

    original, replacement = tmp_path / "old.pdf", tmp_path / "new.pdf"
    original.write_bytes(b"original scan")
    replacement.write_bytes(b"new scan with an extra cover")
    library = Library(catalog, Cache(tmp_path / "state", min_free_bytes=0))
    monkeypatch.setattr(
        integration, "configured_library", lambda **kwargs: nullcontext(library)
    )
    monkeypatch.setattr(
        integration, "configured_catalog", lambda **kwargs: nullcontext(library.catalog)
    )
    catalog.connection.execute("INSERT INTO article(id,name) VALUES (2,'part')")
    catalog.connection.commit()
    item: Any = SimpleNamespace(
        id=1, is_virtual=False, clirm_table_name="item_file", clirm=Mock(), load=Mock()
    )
    article: Any = SimpleNamespace(
        id=1,
        is_virtual=False,
        clirm_table_name="article",
        kind=ArticleKind.reference,
        parent=None,
        get_tags=lambda tags, variant: [
            tag for tag in tags if isinstance(tag, variant)
        ],
    )
    article.name = "article.pdf"
    article.tags = (
        ArticleTag.ItemFile(item, 2, 4),
        ArticleTag.AuxiliaryPageRange(6, 6),
    )
    part: Any = SimpleNamespace(
        id=2,
        is_virtual=False,
        clirm_table_name="article",
        kind=ArticleKind.part,
        parent=article,
        tags=(ArticleTag.PartLocation(article, 2, 2),),
        get_tags=article.get_tags,
        get_children=list,
    )
    article.get_children = lambda: [part]
    item.get_articles = lambda: [article]
    old = library.stage(original)
    catalog.promote("item_file", 1, old, expected=None, reason="original")
    new = integration.promote(item, replacement, reason="better scan")
    assert catalog.primary("item_file", 1) == new
    bound = integration.pdf_reference(article)
    nested = integration.pdf_reference(part)
    assert isinstance(bound, PDFReference) and isinstance(nested, PDFReference)
    assert bound.file.sha256 == digest(original)[0] != new.sha256
    assert (bound.start_page, bound.end_page, bound.auxiliary_ranges) == (
        2,
        4,
        ((6, 6),),
    )
    assert (nested.start_page, nested.end_page) == (3, 3)
    assert original.read_bytes() == b"original scan"
    assert replacement.exists()
    item.load.assert_called_once()
    opener = Mock()
    monkeypatch.setattr(library, "open", opener)
    assert integration.open_document(article)
    opener.assert_called_once_with(bound.file, name=article.name, selection=bound)


def test_dry_run_cli_and_virtual_promote_never_mutate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from types import SimpleNamespace

    from .integration import promote

    with pytest.raises(ValueError, match="Virtual"):
        promote(SimpleNamespace(is_virtual=True), Path("unused"), reason="proposal")


def test_snapshot_discovery_is_bounded(tmp_path: Path) -> None:
    from datetime import UTC, datetime

    client = Mock()
    ref = FileRef(
        "a" * 64, 10, "application/vnd.sqlite3", "version", namespace="catalog"
    )
    client.list_object_versions.return_value = {
        "Versions": [
            {
                "Key": ref.key,
                "Size": 10,
                "VersionId": "version",
                "LastModified": datetime(2026, 1, 1, tzinfo=UTC),
            }
        ],
        "IsTruncated": True,
        "NextKeyMarker": ref.key,
        "NextVersionIdMarker": "version",
    }
    page = S3Archive(client, "bucket").list_checkpoints(limit=3)
    assert page["more"] and page["checkpoints"][0]["version_id"] == "version"
    client.list_object_versions.assert_called_once_with(
        Bucket="bucket", Prefix="catalog/", MaxKeys=3
    )


def test_explicit_rebinding_retains_previous_selection(catalog: Catalog) -> None:
    old = PDFReference(catalog.register(reference(b"old")), 2, 3)
    new = PDFReference(catalog.register(reference(b"new")), 3, 4)
    catalog.bind(1, old, "original selection")
    catalog.rebind(1, new, expected=old, reason="Review confirms shifted cover")
    assert catalog.backing(1) == new
    history = json.loads(
        catalog.connection.execute("SELECT reason FROM library_history").fetchone()[0]
    )
    assert PDFReference.from_json(history["old_backing"]) == old
    with pytest.raises(ConflictError):
        catalog.rebind(1, old, expected=old, reason="stale correction")


def test_merge_preserves_primary_and_secondary_tags(
    catalog: Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from contextlib import nullcontext
    from types import SimpleNamespace

    from . import integration

    catalog.connection.execute("ALTER TABLE article ADD COLUMN tags TEXT")
    catalog.connection.execute("INSERT INTO article(id,name) VALUES (2,'target.pdf')")
    catalog.connection.commit()
    old = catalog.register(reference(b"old"))
    target = catalog.register(reference(b"target"))
    catalog.promote("article", 1, old, expected=None, reason="intake")
    catalog.promote("article", 2, target, expected=None, reason="intake")
    library = Library(catalog, Cache(tmp_path, min_free_bytes=0))
    monkeypatch.setattr(
        integration, "configured_library", lambda **kwargs: nullcontext(library)
    )
    monkeypatch.setattr(
        integration, "configured_catalog", lambda **kwargs: nullcontext(library.catalog)
    )
    integration.preserve_merge(
        SimpleNamespace(id=1, is_virtual=False, clirm=Mock()),
        SimpleNamespace(id=2, load=Mock()),
    )
    assert catalog.primary("article", 2) == target
    assert catalog.primary("article", 1) == old
    tags = json.loads(
        catalog.connection.execute("SELECT tags FROM article WHERE id=2").fetchone()[0]
    )
    assert tags[0][1] == old.file_id


def test_migration_deduplicates_itemfiles_without_launchers(
    catalog: Catalog, tmp_path: Path
) -> None:
    from .migration import apply_manifest, retirement_eligible

    paper, volume = tmp_path / "paper.pdf", tmp_path / "volume.pdf"
    paper.write_bytes(b"shared bytes")
    volume.write_bytes(b"shared bytes")
    manifest = make_manifest(paper)
    row = dict(
        manifest["files"][0],
        owner="item_file",
        name="volume.pdf",
        source=str(volume),
        owner_state={"filename": "volume.pdf"},
    )
    del row["launcher"]
    manifest["files"].append(row)
    library = Library(
        catalog,
        Cache(tmp_path / "state", min_free_bytes=0),
        archive=FakeArchive(),
        backup=FakeBackup(),
    )
    apply_manifest(
        library,
        manifest,
        tmp_path / "launchers",
        upload=True,
        freeze_ranges=lambda _: None,
    )
    ref = catalog.primary("article", 1)
    assert ref is not None and ref == catalog.primary("item_file", 1)
    assert len(catalog.files()) == 1
    assert len(list((tmp_path / "launchers").rglob("*.taxonomy"))) == 1
    assert retirement_eligible(library, ref, paper) and retirement_eligible(
        library, ref, volume
    )
    with library.local_file(ref):
        pass
    assert retirement_eligible(library, ref, volume)


def test_archive_batch_budget_and_staging_retention(
    catalog: Catalog, tmp_path: Path
) -> None:
    path = tmp_path / "input.pdf"
    path.write_bytes(b"archive me")
    library = Library(
        catalog,
        Cache(tmp_path / "state", min_free_bytes=0),
        archive=FakeArchive(),
        backup=FakeBackup(),
    )
    ref = library.stage(path)
    catalog.promote("article", 1, ref, expected=None, reason="intake")
    library.record_staging_owner(ref, "article", 1)
    with pytest.raises(CapacityError):
        library.archive_pending(max_bytes=1, max_files=1)
    completed = library.archive_pending(max_bytes=100, max_files=1)
    assert len(completed) == 1 and completed[0].version_id
    assert path.exists()
    assert (library.cache.root / "staging" / (ref.sha256 + ref.extension)).exists()
    assert library.archive_pending(max_bytes=100, max_files=1) == []
