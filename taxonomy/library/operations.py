"""Pending intent is small; completed operation history is never routinely scanned."""

import json
import os
from pathlib import Path
from typing import Any

from .cache import Cache
from .io import write_json
from .references import ConflictError


def _sync(directory: Path) -> None:
    descriptor = os.open(directory, os.O_RDONLY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


class Operations:
    def __init__(self, cache: Cache) -> None:
        self.cache = cache
        # Keep existing completed records in place; only unfinished legacy
        # records need moving during the one-time classification.
        self.history = cache.root / "operations"
        self.pending = cache.root / "pending-operations"
        self.marker = self.pending / "initialized"

    def path(self, identity: str) -> Path:
        if Path(identity).name != identity or identity in ("", ".", ".."):
            raise ValueError("Invalid operation ID")
        pending = self.pending / f"{identity}.json"
        history = self.history / pending.name
        self.cache.check_path(pending)
        self.cache.check_path(history)
        return pending if pending.exists() or not history.exists() else history

    def records(self) -> list[tuple[Path, dict[str, Any]]]:
        # Read-only compatibility before explicit organization. Once initialized,
        # neither enumerating nor opening historical records is necessary.
        directories = (
            [self.pending] if self.marker.exists() else [self.history, self.pending]
        )
        records: dict[str, tuple[Path, dict[str, Any]]] = {}
        for directory in directories:
            self.cache.check_path(directory)
            for path in directory.glob("*.json"):
                self.cache.check_path(path)
                data = json.loads(path.read_text())
                if directory == self.history and data.get("state") == "complete":
                    continue
                previous = records.get(path.name)
                if previous is not None and previous[1] != data:
                    raise ConflictError(f"Conflicting operation records: {path.name}")
                records[path.name] = (path, data)
        return list(records.values())

    def _move(self, source: Path, target: Path) -> None:
        self.cache.check_path(source)
        self.cache.check_path(target)
        target.parent.mkdir(parents=True, exist_ok=True)
        try:
            os.link(source, target)  # Publish without overwriting history.
        except FileExistsError as exc:
            if json.loads(source.read_text()) != json.loads(target.read_text()):
                raise ConflictError(
                    f"Conflicting operation records: {source.name}"
                ) from exc
        _sync(target.parent)
        source.unlink()
        _sync(source.parent)

    def organize(self) -> None:
        with self.cache.locked():
            self.cache.check_path(self.history)
            self.cache.check_path(self.marker)
            if not self.marker.exists():
                self.history.mkdir(parents=True, exist_ok=True)
                self.pending.mkdir(parents=True, exist_ok=True)
                _sync(self.cache.root)
                for path in self.history.glob("*.json"):
                    self.cache.check_path(path)
                    if json.loads(path.read_text()).get("state") != "complete":
                        self._move(path, self.pending / path.name)
                # Publish only after all unfinished legacy records are durable
                # in pending/. Repeating an interrupted classification is safe.
                write_json(self.marker, {"version": 1})
            # Recover interruption between recording completion and archiving it.
            for path in self.pending.glob("*.json"):
                self.cache.check_path(path)
                if json.loads(path.read_text()).get("state") == "complete":
                    self._move(path, self.history / path.name)

    def write(self, path: Path, data: dict[str, Any]) -> None:
        with self.cache.locked():
            self.organize()
            target = self.pending / path.name
            self.cache.check_path(target)
            if (self.history / path.name).exists():
                raise ConflictError(f"Operation already completed: {path.name}")
            if target.exists() and json.loads(target.read_text()) != data:
                raise ConflictError(f"Operation intent changed: {path.name}")
            write_json(target, data)

    def complete(self, path: Path, data: dict[str, Any]) -> None:
        if data.get("state") != "complete":
            raise ValueError("Only completed operations can enter history")
        with self.cache.locked():
            target = self.path(path.stem)
            if target.parent == self.history:
                if json.loads(target.read_text()) != data:
                    raise ConflictError(f"Completed operation changed: {target.name}")
                return
            # Completion is durable before removing the pending record.
            write_json(target, data)
            self._move(target, self.history / target.name)
