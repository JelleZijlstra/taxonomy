"""Per-entry Dropbox write contention retries with isolated fake providers."""

import json
import threading
import time
from collections import Counter
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import Mock

import pytest
from dropbox import files

from . import copy_batches
from .catalog import Catalog
from .test_copy_batches import Remote, library_for, run
from .test_full_migration import manifest_for
from .test_library import catalog as catalog


@pytest.fixture
def delays(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    waits: list[float] = []

    def sleep(delay: float) -> None:
        if delay >= 2:
            waits.append(delay)
        else:
            time.sleep(delay)

    monkeypatch.setattr(copy_batches, "POLL_INTERVAL", 0.001)
    monkeypatch.setattr(
        copy_batches, "time", SimpleNamespace(sleep=sleep, monotonic=time.monotonic)
    )
    return waits


class ContendedRemote(Remote):
    def __init__(self, root: Path, manifest: dict[str, Any]) -> None:
        super().__init__(root, manifest)
        self.failures_left = 1
        self.attempts: Counter[str] = Counter()

    def copy(self, source_id: str, destination: str) -> Any:
        self.attempts[source_id] += 1
        if source_id == "id:paper-2.pdf" and self.failures_left:
            self.failures_left -= 1
            return files.RelocationBatchResultEntry.failure(
                files.RelocationBatchErrorEntry.too_many_write_operations
            )
        return super().copy(source_id, destination)


@pytest.mark.parametrize("asynchronous", [False, True])
def test_only_contended_entries_retry(
    catalog: Catalog, tmp_path: Path, delays: list[float], *, asynchronous: bool
) -> None:
    manifest = manifest_for(catalog, tmp_path, 5)
    remote = ContendedRemote(tmp_path, manifest)
    remote.async_jobs = asynchronous
    remote.failures_left = 2
    library = library_for(catalog, tmp_path, remote)
    messages: list[str] = []
    library.progress = messages.append
    coordinator = threading.get_ident()
    sql_threads: set[int] = set()
    catalog.connection.set_trace_callback(
        lambda _: sql_threads.add(threading.get_ident())
    )
    run(library, manifest, tmp_path)
    assert [len(batch) for batch in remote.batches] == [5, 1, 1]
    assert remote.attempts == Counter(
        {f"id:paper-{i}.pdf": 3 if i == 2 else 1 for i in range(1, 6)}
    )
    assert delays == [2, 4]
    assert any(
        "write contention: retry 2/4 for 1 copies in 4s" in message
        for message in messages
    )
    assert all(catalog.primary("article", i) for i in range(1, 6))
    assert all(count == 1 for count in remote.writes.values())
    assert sql_threads == {coordinator}
    journals = [
        json.loads(path.read_text())
        for path in (library.cache.root / "dropbox-batches").glob("*.json")
    ]
    assert sorted(job["retry_attempt"] for job in journals) == [0, 1, 2]
    assert all(job["state"] == "finished" for job in journals)


def test_contention_exhaustion_retains_successes_and_resumes(
    catalog: Catalog,
    tmp_path: Path,
    delays: list[float],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    manifest = manifest_for(catalog, tmp_path, 5)
    remote = ContendedRemote(tmp_path, manifest)
    remote.failures_left = 5
    library = library_for(catalog, tmp_path, remote)
    upload = Mock(wraps=library.writer().upload)
    monkeypatch.setattr(library.writer(), "upload", upload)
    with pytest.raises(RuntimeError, match="write contention persists"):
        run(library, manifest, tmp_path)
    assert delays == [2, 4, 8, 16]
    assert [len(batch) for batch in remote.batches] == [5, 1, 1, 1, 1]
    assert sum(catalog.backup(ref) is not None for ref in catalog.files()) == 4
    assert not list((library.cache.root / "checkpoints").glob("*.json"))
    fresh = library_for(catalog, tmp_path, remote, library.writer())
    run(fresh, manifest, tmp_path)
    assert (
        len(
            [
                call
                for call in upload.call_args_list
                if call.args[0].namespace == "objects"
            ]
        )
        == 5
    )
    assert all(catalog.primary("article", i) for i in range(1, 6))
    assert all(count == 1 for count in remote.writes.values())
    assert all(remote.attempts[f"id:paper-{i}.pdf"] == 1 for i in (1, 3, 4, 5))


@pytest.mark.parametrize("stage", ["backoff", "poll"])
def test_interrupted_contention_retry_is_durable(
    catalog: Catalog,
    tmp_path: Path,
    delays: list[float],
    monkeypatch: pytest.MonkeyPatch,
    stage: str,
) -> None:
    manifest = manifest_for(catalog, tmp_path, 5)
    remote = ContendedRemote(tmp_path, manifest)
    remote.async_jobs = True
    library = library_for(catalog, tmp_path, remote)
    with monkeypatch.context() as patch:
        if stage == "backoff":

            def interrupt(delay: float) -> None:
                if delay >= 2:
                    raise KeyboardInterrupt
                time.sleep(delay)

            patch.setattr(
                copy_batches,
                "time",
                SimpleNamespace(sleep=interrupt, monotonic=time.monotonic),
            )
        else:
            original = copy_batches.CopyBatches._call

            def call(batch: copy_batches.CopyBatches, method: str, *args: Any) -> Any:
                if method == "poll_copy_batch" and args[0] == "job-2":
                    raise KeyboardInterrupt
                return original(batch, method, *args)

            patch.setattr(copy_batches.CopyBatches, "_call", call)
        with pytest.raises(KeyboardInterrupt):
            run(library, manifest, tmp_path)
    journals = [
        json.loads(path.read_text())
        for path in (library.cache.root / "dropbox-batches").glob("*.json")
    ]
    retry = next(job for job in journals if job["retry_attempt"] == 1)
    assert retry["state"] == ("prepared" if stage == "backoff" else "submitted")
    assert len(retry["requests"]) == 1
    fresh = library_for(catalog, tmp_path, remote, library.writer())
    run(fresh, manifest, tmp_path)
    assert all(catalog.primary("article", i) for i in range(1, 6))
    assert all(count == 1 for count in remote.writes.values())
    assert all(remote.attempts[f"id:paper-{i}.pdf"] == 1 for i in (1, 3, 4, 5))
