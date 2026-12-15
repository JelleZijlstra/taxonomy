"""Durable Dropbox batch jobs. Only the coordinator writes local state."""

import json
import time
import uuid
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import AbstractContextManager
from pathlib import Path
from typing import Any

from taxonomy.apis.library_dropbox import WRITE_CONTENTION, CopyRequest, DropboxBackup

from .io import write_json
from .references import ConflictError
from .service import Library

POLL_INTERVAL = 2.0
MAX_WAIT = 300.0
MAX_CONTENTION_RETRIES = 4


class CopyBatches:
    def __init__(
        self, library: Library, write_lock: AbstractContextManager[object]
    ) -> None:
        self.library = library
        backup = library.backup()
        if not isinstance(backup, DropboxBackup) or backup.copy_client is None:
            raise ValueError("Batch copies require a Dropbox copy credential")
        self.backup_root = backup.backup_root
        self.write_lock = write_lock
        self.directory = library.cache.root / "dropbox-batches"
        self.pool = ThreadPoolExecutor(
            max_workers=1, thread_name_prefix="dropbox-batch"
        )
        self.backend: DropboxBackup | None = None
        self.current: dict[str, Any] | None = None
        self.path: Path | None = None
        self.requests: list[CopyRequest] = []
        self.future: Future[Any] | None = None
        self.started = 0.0
        self.next_poll = 0.0

    def _call(self, method: str, *args: Any) -> Any:
        if self.backend is None:
            backend = self.library.backup_factory()
            if not isinstance(backend, DropboxBackup) or backend.copy_client is None:
                raise ValueError("Batch copy backend differs")
            if backend.backup_root != self.backup_root:
                raise ConflictError("Batch copy destination differs")
            backend.write_lock = self.write_lock
            self.backend = backend
        return getattr(self.backend, method)(*args)

    @property
    def busy(self) -> bool:
        return self.current is not None

    def _save(self, **updates: Any) -> None:
        assert self.current is not None and self.path is not None
        self.current.update(updates)
        write_json(self.path, self.current)

    def _submit(self, requests: list[CopyRequest], delay: float) -> Any:
        if delay:
            time.sleep(delay)
        return self._call("start_copy_batch", requests)

    def start(self, requests: list[CopyRequest], *, retry_attempt: int = 0) -> None:
        assert not self.busy and requests
        self.requests = requests
        self.path = self.directory / f"{uuid.uuid4().hex}.json"
        self.current = {
            "format": "taxonomy-dropbox-copy-batch",
            "version": 1,
            "catalog_uuid": self.library.catalog.settings["catalog_uuid"],
            "backup_root": self.backup_root,
            "requests": [request.to_json() for request in requests],
            "retry_attempt": retry_attempt,
        }
        self._save(state="prepared")  # Must precede the remote request.
        self.started = time.monotonic()
        delay = 2**retry_attempt if retry_attempt else 0
        self.library.report(
            f"Dropbox write contention: retry {retry_attempt}/{MAX_CONTENTION_RETRIES} "
            f"for {len(requests)} copies in {delay}s"
            if retry_attempt
            else f"Dropbox batch: submitting {len(requests)} copies"
        )
        self.future = self.pool.submit(self._submit, requests, delay)

    def advance(
        self, *, stopping: bool = False
    ) -> list[tuple[CopyRequest, str | None]]:
        """Poll without blocking the coordinator or replaying an accepted job."""
        if not self.busy:
            return []
        try:
            if self.future is not None:
                if not self.future.done():
                    return []
                result = self.future.result()
                if isinstance(result, str):
                    self._save(state="submitted", job_id=result)
                    self.library.report(
                        f"Dropbox batch accepted: {len(self.requests)} files"
                    )
                elif result is not None:
                    self._save(state="finished", errors=result)
                    completed = list(zip(self.requests, result, strict=True))
                    assert self.current is not None
                    attempt = self.current.get("retry_attempt", 0)
                    self.current = None
                    self.future = None
                    retry = [
                        request
                        for request, error in completed
                        if error == WRITE_CONTENTION
                    ]
                    if retry and attempt < MAX_CONTENTION_RETRIES and not stopping:
                        # Save a new intent before submission; verified entries
                        # leave the queue now, while rejected copies retain slots.
                        self.start(retry, retry_attempt=attempt + 1)
                        completed = [
                            pair for pair in completed if pair[1] != WRITE_CONTENTION
                        ]
                    self.library.report(
                        f"Dropbox batch finished: verifying {len(completed)} destinations"
                    )
                    return completed
                self.future = None
                self.next_poll = time.monotonic() + POLL_INTERVAL
            if stopping:
                # A saved job ID is enough to resume polling on the next run.
                self.current = None
            elif self.future is None and time.monotonic() >= self.next_poll:
                if time.monotonic() - self.started >= MAX_WAIT:
                    raise TimeoutError(
                        "Dropbox batch still running; job saved for resume"
                    )
                assert self.current is not None
                self.future = self.pool.submit(
                    self._call, "poll_copy_batch", self.current["job_id"], self.requests
                )
        except BaseException:
            self.current = None
            self.future = None
            raise
        return []

    def recover(self) -> None:
        """Resolve old jobs before admitting new copies, using the narrow app too."""
        for path in sorted(self.directory.glob("*.json")):
            data = json.loads(path.read_text())
            if data.get("state") == "finished":
                continue
            if (
                data.get("format"),
                data.get("version"),
                data.get("catalog_uuid"),
                data.get("backup_root"),
            ) != (
                "taxonomy-dropbox-copy-batch",
                1,
                self.library.catalog.settings["catalog_uuid"],
                self.backup_root,
            ):
                raise ConflictError(
                    "Dropbox batch belongs to a different catalog or destination"
                )
            requests = [CopyRequest.from_json(row) for row in data["requests"]]
            for request in requests:
                current = self.library.catalog.refresh(request.reference)
                if current.version_id != request.reference.version_id:
                    raise ConflictError("Dropbox batch archive version changed")
            self.library.report(f"Recovering Dropbox batch: {len(requests)} files")
            if data.get("job_id"):
                self.path, self.current, self.requests = path, data, requests
                self.started = time.monotonic()
                self.next_poll = 0
                completed: list[tuple[CopyRequest, str | None]] = []
                while self.busy:
                    completed.extend(self.advance())
                    if self.busy:
                        time.sleep(POLL_INTERVAL)
                # Preserve every valid receipt even if another entry failed.
                error: Exception | None = None
                for request, _message in completed:
                    try:
                        receipt = self.pool.submit(
                            self._call, "existing_copy", request
                        ).result()
                        if receipt is not None:
                            self.library.record_backup(request.reference, receipt)
                    except Exception as exc:
                        error = error or exc
                if error is not None:
                    raise error
            else:
                # The submission response may have been lost. Existing targets
                # are adopted; missing targets go through normal create-only
                # processing. An older job may still finish, causing a conflict
                # that is resolved by verifying the same immutable destination.
                for request in requests:
                    receipt = self.pool.submit(
                        self._call, "existing_copy", request
                    ).result()
                    if receipt is not None:
                        self.library.record_backup(request.reference, receipt)
                data.update(state="finished", reconciled=True)
                write_json(path, data)

    def close(self) -> None:
        self.pool.shutdown(wait=True)
        if self.backend is not None and self.backend is not self.library.backup_backend:
            self.backend.close()
