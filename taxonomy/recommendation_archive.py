"""Archive completed local proposals without overwriting earlier versions."""

import os
from dataclasses import dataclass
from itertools import count
from pathlib import Path
from typing import Self

from taxonomy import getinput


@dataclass(frozen=True)
class ArchivePlan:
    source: Path
    target: Path
    original_stat: os.stat_result

    @classmethod
    def prepare(cls, path: Path, directory: Path) -> Self | None:
        """Snapshot an active file before reading it for application."""
        root = directory.resolve()
        source = path.parent.resolve() / path.name
        archive = root / "archive"
        if not source.is_relative_to(root) or source.is_relative_to(archive):
            return None
        if source.is_symlink() or not source.is_file():
            return None
        return cls(source, archive / source.relative_to(root), source.stat())

    def move(self, kind: str) -> None:
        source, target, original_stat = self.source, self.target, self.original_stat
        try:
            current_stat = source.lstat()
            if not os.path.samestat(original_stat, current_stat) or (
                original_stat.st_mtime_ns,
                original_stat.st_size,
            ) != (current_stat.st_mtime_ns, current_stat.st_size):
                raise OSError("the source changed during application")
            if target.parent.resolve() != target.parent:
                raise OSError("the archive path traverses a symbolic link")
            target.parent.mkdir(parents=True, exist_ok=True)
            for version in count(1):
                destination = (
                    target
                    if version == 1
                    else target.with_stem(f"{target.stem}.{version}")
                )
                try:
                    destination.hardlink_to(source)
                except FileExistsError:
                    # An earlier run may have linked the file before failing to unlink it.
                    if destination.is_symlink() or not destination.samefile(source):
                        continue
                source.unlink()
                break
        except OSError as exc:
            print(getinput.yellow(f"Warning: could not archive {source}: {exc}"))
        else:
            print(f"Archived {kind}: {destination}")
