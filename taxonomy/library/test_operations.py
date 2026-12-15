"""Operation classification and completion survive interrupted filesystem writes."""

import json
import os
from pathlib import Path
from typing import Any
from unittest.mock import Mock

import pytest

from .cache import Cache
from .io import write_json
from .operations import Operations
from .references import ConflictError


@pytest.fixture
def operations(tmp_path: Path) -> Operations:
    return Operations(Cache(tmp_path / "state", min_free_bytes=0))


def test_classification_is_read_only_until_requested(operations: Operations) -> None:
    complete = operations.history / "old-complete.json"
    edit = operations.history / "old-edit.json"
    promote = operations.history / "migration-article-1.json"
    write_json(complete, {"kind": "promote", "state": "complete"})
    write_json(edit, {"kind": "edit", "state": "editing"})
    write_json(promote, {"kind": "promote", "state": "pending"})
    original = complete.stat()
    assert {path.name for path, _ in operations.records()} == {edit.name, promote.name}
    assert not operations.pending.exists()
    operations.organize()
    assert operations.marker.exists()
    assert [path.name for path in operations.history.glob("*.json")] == [complete.name]
    assert complete.stat().st_mtime_ns == original.st_mtime_ns
    assert {path.parent for path, _ in operations.records()} == {operations.pending}
    assert operations.path(complete.stem) == complete
    assert operations.path(edit.stem) == operations.pending / edit.name


def test_normal_operations_never_scan_completed_history(
    operations: Operations, monkeypatch: pytest.MonkeyPatch
) -> None:
    operations.organize()
    # Include ordinary intake/edit history, not just the old migration records.
    for identity in range(20):
        path = operations.path(str(identity))
        operations.write(path, {"kind": "edit", "state": "editing"})
        operations.complete(path, {"kind": "edit", "state": "complete"})
    glob, read_text = Path.glob, Path.read_text

    def guarded_glob(path: Path, *args: Any, **kwargs: Any) -> Any:
        assert path != operations.history, "Enumerated completed history"
        return glob(path, *args, **kwargs)

    def guarded_read(path: Path, *args: Any, **kwargs: Any) -> str:
        assert path.parent != operations.history, "Read completed history"
        return read_text(path, *args, **kwargs)

    monkeypatch.setattr(Path, "glob", guarded_glob)
    monkeypatch.setattr(Path, "read_text", guarded_read)
    fresh = Operations(operations.cache)
    assert fresh.records() == []
    fresh.organize()
    pending = fresh.path("new")
    fresh.write(pending, {"kind": "edit", "state": "editing"})
    assert len(fresh.records()) == 1
    fresh.complete(pending, {"kind": "edit", "state": "complete"})
    assert fresh.records() == []


def test_classification_recovers_after_destination_published(
    operations: Operations, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = operations.history / "legacy-edit.json"
    data = {"kind": "edit", "state": "editing"}
    write_json(source, data)
    unlink = Path.unlink

    def fail(path: Path, *args: Any, **kwargs: Any) -> None:
        if path == source:
            raise OSError("interrupted unlink")
        unlink(path, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(Path, "unlink", fail)
        with pytest.raises(OSError, match="interrupted"):
            operations.organize()
    assert not operations.marker.exists()
    assert source.exists() and (operations.pending / source.name).exists()
    fresh = Operations(operations.cache)
    assert len(fresh.records()) == 1
    fresh.organize()
    assert not source.exists()
    assert fresh.records() == [(fresh.pending / source.name, data)]


@pytest.mark.parametrize("failure", ["before_link", "after_link", "after_unlink"])
def test_completion_recovers_after_interruption(
    operations: Operations, monkeypatch: pytest.MonkeyPatch, failure: str
) -> None:
    from . import operations as module

    path = operations.path("operation")
    operations.write(path, {"kind": "promote", "state": "pending"})
    completed = {"kind": "promote", "state": "complete", "file_id": 12}
    unlink, sync = Path.unlink, module._sync

    def fail_unlink(target: Path, *args: Any, **kwargs: Any) -> None:
        if target == path:
            raise OSError("interrupted unlink")
        unlink(target, *args, **kwargs)

    def fail_sync(directory: Path) -> None:
        if directory == operations.pending:
            raise OSError("interrupted directory sync")
        sync(directory)

    with monkeypatch.context() as patch:
        if failure == "before_link":
            patch.setattr(os, "link", Mock(side_effect=OSError("interrupted link")))
        elif failure == "after_link":
            patch.setattr(Path, "unlink", fail_unlink)
        else:
            # Inject only after the durable completion write, not its fsync.
            patch.setattr(module, "_sync", fail_sync)
        with pytest.raises(OSError, match="interrupted"):
            operations.complete(path, completed)
    fresh = Operations(operations.cache)
    fresh.organize()
    assert fresh.records() == []
    assert json.loads(fresh.path(path.stem).read_text()) == completed
    fresh.complete(path, completed)  # Replaying completion by its old path is safe.


def test_conflicting_history_is_not_overwritten(operations: Operations) -> None:
    path = operations.path("operation")
    operations.write(path, {"state": "pending"})
    original = {"state": "complete", "file_id": 1}
    write_json(operations.history / path.name, original)
    with pytest.raises(ConflictError, match="Conflicting"):
        operations.complete(path, {"state": "complete", "file_id": 2})
    assert json.loads((operations.history / path.name).read_text()) == original
    assert path.exists()
