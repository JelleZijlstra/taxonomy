"""Small durable writes and bounded, verified transfers."""

import hashlib
import json
import os
import shutil
import tempfile
from collections.abc import Iterable
from contextlib import nullcontext
from pathlib import Path

from .references import CapacityError, FileRef, IntegrityError


def write_json(path: Path, data: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, delete=False) as stream:
        temporary = Path(stream.name)
        try:
            json.dump(data, stream, indent=2)
            stream.flush()
            os.fsync(stream.fileno())
            temporary.replace(path)
        finally:
            temporary.unlink(missing_ok=True)
    descriptor = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def receive(
    chunks: Iterable[bytes],
    reference: FileRef,
    target: Path | None = None,
    *,
    min_free_bytes: int = 0,
) -> str:
    """Verify SHA and size; optionally materialize. Return Dropbox's block hash."""
    sha = hashlib.sha256()
    blocks = hashlib.sha256()
    block = bytearray()
    size = 0
    with target.open("wb") if target else nullcontext() as stream:
        for chunk in chunks:
            size += len(chunk)
            if size > reference.size_bytes:
                raise IntegrityError("Download exceeds expected size")
            if stream is not None:
                assert target is not None
                if shutil.disk_usage(target.parent).free < min_free_bytes + len(chunk):
                    raise CapacityError("Download would cross the free-space floor")
                stream.write(chunk)
            sha.update(chunk)
            # API chunks need not align with Dropbox's 4 MiB blocks.
            for offset in range(0, len(chunk), 1024 * 1024):
                block.extend(chunk[offset : offset + 1024 * 1024])
                while len(block) >= 4 * 1024**2:
                    blocks.update(hashlib.sha256(block[: 4 * 1024**2]).digest())
                    del block[: 4 * 1024**2]
        if block:
            blocks.update(hashlib.sha256(block).digest())
        if (size, sha.hexdigest()) != (reference.size_bytes, reference.sha256):
            raise IntegrityError("Downloaded content differs from reference")
        if stream is not None:
            stream.flush()
            os.fsync(stream.fileno())
    return blocks.hexdigest()
