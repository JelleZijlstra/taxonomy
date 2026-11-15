"""Concurrent Dropbox reads and serialized writes, with no network access."""

import json
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import Mock

import pytest

from taxonomy.apis import library_dropbox
from taxonomy.apis.library_dropbox import DropboxBackup, content_hash

from . import transfers
from .cache import Cache
from .catalog import Catalog
from .service import Library
from .test_full_migration import manifest_for, missing
from .test_library import FakeArchive, reference
from .test_library import catalog as catalog
from .test_parallel_migration import run


class OwnedLock:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.owner: int | None = None

    def __enter__(self) -> None:
        assert self.lock.acquire(timeout=10)
        self.owner = threading.get_ident()

    def __exit__(self, *args: object) -> None:
        self.owner = None
        self.lock.release()


@pytest.mark.parametrize("mode", ["copy", "upload", "session"])
def test_hashes_and_metadata_overlap_but_every_write_holds_lock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mode: str
) -> None:
    gate = OwnedLock()
    hashes = threading.Barrier(2)
    reads = threading.Barrier(2)
    writes: list[str] = []
    original_hash = content_hash

    def parallel_hash(path: Path) -> str:
        assert gate.owner != threading.get_ident()
        hashes.wait(timeout=10)
        return original_hash(path)

    monkeypatch.setattr(library_dropbox, "content_hash", parallel_hash)

    def upload(identity: int) -> dict[str, str]:
        path = tmp_path / f"{identity}.pdf"
        path.write_bytes(f"document {identity}".encode())
        ref = reference(path.read_bytes())
        meta = SimpleNamespace(
            id=f"id:{identity}",
            rev="r1",
            size=ref.size_bytes,
            content_hash=original_hash(path),
        )
        copied = False
        app, full = Mock(), Mock()

        def metadata(target: str) -> Any:
            assert gate.owner != threading.get_ident()
            reads.wait(timeout=10)
            if copied or not target.startswith("/objects/"):
                return meta
            raise missing()

        def write(name: str, *args: Any, **kwargs: Any) -> Any:
            nonlocal copied
            assert gate.owner == threading.get_ident()
            writes.append(name)
            copied = True
            return (
                SimpleNamespace(metadata=meta, session_id=f"session-{identity}")
                if name in ("copy", "start")
                else meta
            )

        app.files_get_metadata.side_effect = metadata
        full.files_get_metadata.side_effect = metadata
        full.files_copy_v2.side_effect = lambda *a, **kw: write("copy", *a, **kw)
        app.files_upload.side_effect = lambda *a, **kw: write("upload", *a, **kw)
        app.files_upload_session_start.side_effect = lambda *a, **kw: write(
            "start", *a, **kw
        )
        app.files_upload_session_append_v2.side_effect = lambda *a, **kw: write(
            "append", *a, **kw
        )
        app.files_upload_session_finish.side_effect = lambda *a, **kw: write(
            "finish", *a, **kw
        )
        backend = DropboxBackup(
            app,
            copy_client=full if mode == "copy" else None,
            source_root=tmp_path,
            write_lock=gate,
        )
        return backend.upload(ref, path, part_size=4 if mode == "session" else 100)

    with ThreadPoolExecutor(2) as pool:
        assert len(list(pool.map(upload, (1, 2)))) == 2
    expected = (
        {"copy"}
        if mode == "copy"
        else {"upload"} if mode == "upload" else {"start", "append", "finish"}
    )
    assert set(writes) == expected
    assert gate.owner is None


@pytest.mark.parametrize(
    "failure", [None, "copy_response", "after_copy", "receipt_commit"]
)
def test_migration_parallel_dropbox_checks_and_resume(
    catalog: Catalog,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    failure: str | None,
) -> None:
    manifest = manifest_for(catalog, tmp_path, 2)
    originals = {
        row["name"]: SimpleNamespace(
            id=f"id:source-{row['id']}",
            rev="source",
            size=row["size_bytes"],
            content_hash=content_hash(Path(row["source"])),
        )
        for row in manifest["files"]
    }
    remote: dict[str, Any] = {}
    copies: list[str] = []
    backends: list[DropboxBackup] = []
    hash_barrier = threading.Barrier(2)
    read_barrier = threading.Barrier(2)
    concurrent_checks = True
    failed = False
    real_hash = content_hash
    # Spy on ownership of the actual lock that the transfer pool installs.
    monkeypatch.setattr(
        transfers, "threading", SimpleNamespace(local=threading.local, Lock=OwnedLock)
    )

    def hash_file(path: Path) -> str:
        if concurrent_checks:
            hash_barrier.wait(timeout=10)
        return real_hash(path)

    monkeypatch.setattr(library_dropbox, "content_hash", hash_file)

    def factory() -> DropboxBackup:
        app, full = Mock(), Mock()
        backend = DropboxBackup(app, copy_client=full, source_root=tmp_path)
        backends.append(backend)

        def metadata(target: str) -> Any:
            nonlocal failed
            assert isinstance(backend.write_lock, OwnedLock)
            assert backend.write_lock.owner != threading.get_ident()
            if target.startswith("rev:"):
                return next(meta for meta in remote.values() if meta.rev == target[4:])
            if target not in remote:
                if concurrent_checks:
                    read_barrier.wait(timeout=10)
                raise missing()
            if failure == "after_copy" and not failed:
                failed = True
                raise RuntimeError("lost copy response verification")
            return remote[target]

        def source_metadata(source: str) -> Any:
            assert isinstance(backend.write_lock, OwnedLock)
            assert backend.write_lock.owner != threading.get_ident()
            if concurrent_checks:
                read_barrier.wait(timeout=10)
            return originals[source.lstrip("/")]

        def copy(source: str, destination: str, *, autorename: bool) -> Any:
            nonlocal failed
            assert isinstance(backend.write_lock, OwnedLock)
            assert backend.write_lock.owner == threading.get_ident()
            assert not autorename
            target = destination.removeprefix("/Apps/Hesperomys Library Backup")
            assert target not in remote  # No copying again after a lost receipt.
            original = next(meta for meta in originals.values() if meta.id == source)
            meta = SimpleNamespace(
                id=target,
                rev=target,
                size=original.size,
                content_hash=original.content_hash,
            )
            remote[target] = meta
            copies.append(target)
            if failure == "copy_response" and not failed:
                failed = True
                raise RuntimeError("lost copy response")
            return SimpleNamespace(metadata=meta)

        app.files_get_metadata.side_effect = metadata
        full.files_get_metadata.side_effect = source_metadata
        full.files_copy_v2.side_effect = copy
        app.files_upload.side_effect = AssertionError("must use server-side copy")
        return backend

    archive = FakeArchive()
    cache = Cache(tmp_path / "state", min_free_bytes=0)
    library = Library(catalog, cache, archive=archive, backup_factory=factory)
    monkeypatch.setattr(library, "checkpoint", Mock(return_value={}))
    save_backup = catalog.save_backup

    def interrupted_commit(*args: Any) -> None:
        nonlocal failed
        if not failed:
            failed = True
            raise RuntimeError("interrupted receipt commit")
        save_backup(*args)

    with monkeypatch.context() as patch:
        if failure == "receipt_commit":
            patch.setattr(catalog, "save_backup", interrupted_commit)
        if failure is None:
            run(library, manifest, tmp_path, workers=2)
        else:
            with pytest.raises(RuntimeError, match=r"lost copy|interrupted receipt"):
                run(library, manifest, tmp_path, workers=2)
    assert len(remote) == len(copies) == 2
    assert len({id(backend.write_lock) for backend in backends}) == 1
    if failure is not None:
        concurrent_checks = False
        fresh = Library(catalog, cache, archive=archive, backup_factory=factory)
        monkeypatch.setattr(fresh, "checkpoint", Mock(return_value={}))
        run(fresh, manifest, tmp_path, workers=2)
    assert len(copies) == 2
    assert all(catalog.primary("article", i) is not None for i in (1, 2))
    for row in manifest["files"]:
        job = json.loads((cache.root / "jobs" / f"{row['sha256']}.json").read_text())
        assert job["state"] == "receipts_committed"
        assert Path(row["source"]).read_bytes() == f"document {row['id']}".encode()
