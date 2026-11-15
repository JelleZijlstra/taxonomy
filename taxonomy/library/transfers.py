"""Bounded network workers; the calling thread owns every durable local write."""

import threading
import time
from collections import deque
from collections.abc import Callable, Iterable
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from contextlib import nullcontext
from dataclasses import replace
from pathlib import Path
from typing import Literal, cast

from taxonomy.apis.library_dropbox import CopyRequest, DropboxBackup

from .copy_batches import CopyBatches
from .references import FileRef, verify
from .service import Archive, Backup, Library

type Result = tuple[FileRef, dict[str, str] | CopyRequest | Literal["upload"] | None]

BATCH_FLUSH_SECONDS = 5.0


def transfer_many(
    library: Library,
    sources: Iterable[tuple[FileRef, Path]],
    complete: Callable[[FileRef], None],
    *,
    workers: int,
    batch_size: int = 1,
) -> None:
    """Drain submitted work on failure, retaining receipts without a checkpoint."""
    local = threading.local()
    dropbox_gate = threading.Lock()
    clients: list[Archive | Backup] = []
    clients_lock = threading.Lock()
    batches: CopyBatches | None = None
    if batch_size > 1:
        batch_backend = library.backup()
        if (
            isinstance(batch_backend, DropboxBackup)
            and batch_backend.copy_client is not None
        ):
            batches = CopyBatches(library, dropbox_gate)

    def client(*, backup: bool) -> Archive | Backup:
        name = "backup" if backup else "archive"
        backend = getattr(local, name, None)
        if backend is None:
            factory = library.backup_factory if backup else library.archive_factory
            backend = factory()
            if backup and isinstance(backend, DropboxBackup):
                backend.write_lock = dropbox_gate
            setattr(local, name, backend)
            with clients_lock:
                clients.append(backend)
        return backend

    def upload_s3(ref: FileRef, path: Path) -> Result:
        verify(path, ref)
        archive = cast(Archive, client(backup=False))
        if ref.version_id:
            archive.stat(ref)
            return ref, None
        version = archive.upload(ref, path)
        return replace(ref, version_id=version), None

    def upload_dropbox(
        ref: FileRef,
        path: Path,
        receipt: dict[str, str] | None,
        *,
        prepare: bool = True,
    ) -> Result:
        backup = cast(Backup, client(backup=True))
        # Dropbox locks its mutating requests individually, allowing hashes and
        # metadata reads to overlap. Other adapters remain fully serialized.
        with nullcontext() if isinstance(backup, DropboxBackup) else dropbox_gate:
            verify(path, ref)
            if receipt is None:
                if batches is not None and prepare:
                    assert isinstance(backup, DropboxBackup)
                    return ref, backup.prepare_copy(ref, path) or "upload"
                receipt = backup.upload(ref, path)
            else:
                backup.stat(receipt)
            return ref, receipt

    def verify_copy(request: CopyRequest, error: str | None) -> Result:
        backup = cast(DropboxBackup, client(backup=True))
        return request.reference, backup.verify_copy(request, error)

    pending: dict[Future[Result], Path] = {}
    remaining = iter(sources)
    exhausted = False
    failure: BaseException | None = None
    copies: deque[CopyRequest] = deque()
    checks: deque[tuple[CopyRequest, str | None]] = deque()
    uploads: deque[tuple[FileRef, Path]] = deque()
    uploading: set[Future[Result]] = set()
    in_flight: set[str] = set()
    capacity = workers + 2 * batch_size if batches is not None else workers
    copies_since = 0.0

    def failed(exc: BaseException) -> None:
        nonlocal failure
        if failure is None:
            failure = exc
            library.report("Stopping new transfers; saving results of in-flight work")

    try:
        if batches is not None:
            batches.recover()
            library.report(
                f"Dropbox batches: up to {batch_size} copies; at most {capacity} files queued or active"
            )
        with ThreadPoolExecutor(max_workers=workers) as pool:
            while (
                pending
                or checks
                or (batches is not None and batches.busy)
                or (failure is None and (not exhausted or copies or uploads))
            ):
                try:
                    if batches is not None:
                        checks.extend(batches.advance(stopping=failure is not None))
                    while checks and len(pending) < workers:
                        request, error = checks.popleft()
                        pending[pool.submit(verify_copy, request, error)] = request.path
                    while (
                        uploads
                        and failure is None
                        and len(pending) < workers
                        and not (batches is not None and batches.busy)
                    ):
                        ref, path = uploads.popleft()
                        future = pool.submit(
                            upload_dropbox, ref, path, None, prepare=False
                        )
                        pending[future] = path
                        uploading.add(future)
                    while (
                        len(pending) < workers
                        and len(in_flight) < capacity
                        and not exhausted
                        and failure is None
                    ):
                        source = next(remaining, None)
                        if source is None:
                            exhausted = True
                            break
                        ref, path = source
                        in_flight.add(ref.sha256)
                        library.journal(ref, state="pending")
                        library.report(
                            f"S3 upload: {path.name} ({ref.size_bytes / 1e6:.1f} MB)"
                        )
                        pending[pool.submit(upload_s3, ref, path)] = path
                    if (
                        batches is not None
                        and copies
                        and not batches.busy
                        and not uploading
                        and failure is None
                        and (
                            len(copies) >= batch_size
                            or (exhausted and not pending)
                            or time.monotonic() - copies_since >= BATCH_FLUSH_SECONDS
                        )
                    ):
                        batch = [
                            copies.popleft()
                            for _ in range(min(batch_size, len(copies)))
                        ]
                        batches.start(batch)
                        copies_since = time.monotonic()
                    if pending:
                        ready, _ = wait(
                            pending,
                            timeout=0.25 if batches is not None else None,
                            return_when=FIRST_COMPLETED,
                        )
                    else:
                        ready = set()
                        if batches is not None and batches.busy:
                            time.sleep(0.05)
                    for future in ready:
                        path = pending.pop(future)
                        uploading.discard(future)
                        try:
                            ref, receipt = future.result()
                            if receipt is None:
                                assert ref.version_id is not None
                                ref = library.record_archive(ref, ref.version_id)
                                if failure is None:
                                    library.report(
                                        f"S3 verified; Dropbox backup: {path.name}"
                                    )
                                    receipt = library.catalog.backup(ref)
                                    pending[
                                        pool.submit(upload_dropbox, ref, path, receipt)
                                    ] = path
                            elif isinstance(receipt, CopyRequest):
                                if not copies:
                                    copies_since = time.monotonic()
                                copies.append(receipt)
                            elif receipt == "upload":
                                uploads.append((ref, path))
                            else:
                                library.record_backup(ref, receipt)
                                library.report(f"Dropbox verified: {path.name}")
                                if failure is None:
                                    complete(ref)
                                in_flight.discard(ref.sha256)
                        except BaseException as exc:
                            exc.add_note(f"Migration file: {path}")
                            failed(exc)
                except BaseException as exc:
                    failed(exc)
        if failure is not None:
            raise failure
    finally:
        if batches is not None:
            batches.close()
        # Real factories return worker-owned clients. Injected test backends may
        # be shared with the coordinator and are not ours to close.
        for backend in clients:
            if backend is not library.archive and backend is not library.backup_backend:
                close = getattr(backend, "close", None)
                if close is not None:
                    close()
