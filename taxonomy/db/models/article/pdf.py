"""Read-only access to an entire PDF or an inclusive, 1-based page range."""

import fcntl
import hashlib
import json
import shutil
import subprocess
import tempfile
from collections.abc import Generator
from contextlib import contextmanager
from dataclasses import dataclass
from itertools import pairwise
from pathlib import Path

from taxonomy.library.pdf_facts import PDFFacts, inspect_pdf
from taxonomy.library.references import (
    DownloadPolicy,
    FileRef,
    MultiPDFReference,
    PDFBacking,
    PDFReference,
    digest,
    document_download_policy,
)


@dataclass(frozen=True)
class PDFSource:
    path: Path
    start_page: int = 1
    end_page: int | None = None
    auxiliary_ranges: tuple[tuple[int, int], ...] = ()
    immutable_key: str | None = None
    reference: PDFBacking | None = None
    # Keep facts keyed by file identity while a managed PDF is leased locally.
    _file_sha256: str | None = None

    @contextmanager
    def local(
        self, *, policy: DownloadPolicy | None = None, use: bool = True
    ) -> Generator[PDFSource]:
        if self.reference is None:
            yield self
        else:
            from taxonomy.library.service import configured_library

            if policy is None:
                policy = document_download_policy.get()
            with configured_library() as library:
                if isinstance(self.reference, MultiPDFReference):
                    with library.local_assembled_pdf(
                        self.reference, policy=policy, use=use
                    ) as source:
                        yield source
                else:
                    with library.local_file(
                        self.reference.file, policy=policy, use=use
                    ) as path:
                        yield PDFSource(
                            path,
                            self.start_page,
                            self.end_page,
                            self.auxiliary_ranges,
                            self.immutable_key,
                            _file_sha256=self.reference.file.sha256,
                        )

    def indexed_reference(self) -> PDFBacking:
        if self.reference is not None:
            return self.reference
        sha, size = digest(self.path)
        return PDFReference(
            FileRef(sha, size), self.start_page, self.end_page, self.auxiliary_ranges
        )

    def ranges(self) -> tuple[tuple[int, int | None], ...]:
        return ((self.start_page, self.end_page), *self.auxiliary_ranges)

    def facts(self) -> PDFFacts:
        sha = (
            self.reference.file.sha256
            if isinstance(self.reference, PDFReference)
            else self._file_sha256
        )
        if sha is not None:
            if (facts := PDFFacts.load(sha)) is not None:
                return facts
        with self.local(use=False) as source:
            facts = inspect_pdf(source.path)
            if sha is not None:
                facts.save(sha)
            return facts

    def validate(self) -> None:
        if self.auxiliary_ranges and self.end_page is None:
            raise ValueError("Auxiliary ranges require a bounded primary range")
        for start, end in self.ranges():
            if start < 1 or (end is not None and end < start):
                raise ValueError("PDF page range must be positive and ordered")
        ordered = sorted(self.ranges())
        if any(
            left[1] is None or left[1] >= right[0] for left, right in pairwise(ordered)
        ):
            raise ValueError("PDF page ranges must not overlap")
        facts = self.facts()
        if not facts.readable:
            raise ValueError(f"Not a readable PDF: {self.path}")
        if any(
            start > facts.page_count or (end is not None and end > facts.page_count)
            for start, end in self.ranges()
        ):
            raise ValueError(f"PDF page range exceeds {facts.page_count} pages")

    def page_number(self, relative_page: int) -> int:
        if isinstance(self.reference, MultiPDFReference):
            return self.reference.page_location(relative_page)[1]
        if relative_page < 1:
            raise ValueError("PDF page number must be positive")
        offset = relative_page - 1
        for start, end in self.ranges():
            if end is None or offset <= end - start:
                return start + offset
            offset -= end - start + 1
        raise ValueError("PDF page number exceeds selected range")

    def select(self, start_page: int, end_page: int) -> PDFSource:
        """Select relative pages, preserving gaps in the underlying source."""
        if isinstance(self.reference, MultiPDFReference):
            from taxonomy.library.integration import source

            return source(self.reference.select(start_page, end_page))
        if end_page < start_page:
            raise ValueError("PDF page range must be ordered")
        ranges: list[tuple[int, int]] = []
        for relative in range(start_page, end_page + 1):
            page = self.page_number(relative)
            if ranges and page == ranges[-1][1] + 1:
                ranges[-1] = (ranges[-1][0], page)
            else:
                ranges.append((page, page))
        reference = None
        key = None
        if self.reference is not None:
            reference = PDFReference(self.reference.file, *ranges[0], tuple(ranges[1:]))
            key = reference.cache_key()
        return PDFSource(self.path, *ranges[0], tuple(ranges[1:]), key, reference)

    def extract_text(self, output: Path, *, layout: bool = False) -> None:
        if self.reference is not None:
            with self.local() as source:
                source.extract_text(output, layout=layout)
            return
        if not self.auxiliary_ranges:
            subprocess.check_call(self.command(output, layout=layout))
            return
        with tempfile.TemporaryDirectory() as tmp:
            chunks = []
            for i, (start, end) in enumerate(self.ranges()):
                target = Path(tmp) / f"{i}.txt"
                subprocess.check_call(
                    PDFSource(self.path, start, end).command(target, layout=layout)
                )
                chunks.append(target.read_bytes())
            output.write_bytes(b"".join(chunks))

    def command(self, output: Path | str, *, layout: bool = False) -> list[str]:
        if self.reference is not None:
            raise ValueError("Acquire source.local() before constructing a PDF command")
        if self.auxiliary_ranges:
            raise ValueError("Use extract_text for multiple PDF ranges")
        args = ["pdftotext", "-f", str(self.start_page)]
        if self.end_page is not None:
            args += ["-l", str(self.end_page)]
        if layout:
            args.append("-layout")
        return [*args, str(self.path), str(output)]

    def cache_key(self) -> str:
        if self.immutable_key is not None:
            return self.immutable_key
        stat = self.path.stat()
        return json.dumps(
            [
                str(self.path),
                stat.st_size,
                stat.st_mtime_ns,
                stat.st_ctime_ns,
                self.start_page,
                self.end_page,
                self.auxiliary_ranges,
            ]
        )

    def text_artifact(self, target: Path) -> Path:
        if self.immutable_key is None:
            return target
        identity = hashlib.sha256(self.immutable_key.encode()).hexdigest()
        return target.parent / "sources" / f"{identity}.txt"

    @staticmethod
    def _publish_text(source: Path, target: Path, key: str) -> None:
        with tempfile.TemporaryDirectory(dir=target.parent) as directory:
            temporary = Path(directory) / "text"
            shutil.copyfile(source, temporary)
            metadata = target.with_suffix(".source.json")
            metadata.unlink(missing_ok=True)
            temporary.replace(target)
            new_metadata = Path(directory) / "metadata"
            new_metadata.write_text(key)
            new_metadata.replace(metadata)

    def store_text(self, target: Path, *, force: bool = False) -> Path:
        artifact = self.text_artifact(target)
        if artifact == target:
            return self._store_text_at(target, force=force)
        key = self.cache_key()
        artifact.parent.mkdir(parents=True, exist_ok=True)
        # Adopt existing matching text without needing its evicted PDF.
        with artifact.with_suffix(".lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            if not artifact.exists():
                with target.with_suffix(".lock").open("a") as alias_lock:
                    fcntl.flock(alias_lock, fcntl.LOCK_SH)
                    metadata = target.with_suffix(".source.json")
                    if (
                        target.exists()
                        and metadata.exists()
                        and metadata.read_text() == key
                    ):
                        self._publish_text(target, artifact, key)
        self._store_text_at(artifact, force=force)
        with (
            artifact.with_suffix(".lock").open("a") as lock,
            target.with_suffix(".lock").open("a") as alias_lock,
        ):
            fcntl.flock(lock, fcntl.LOCK_SH)
            fcntl.flock(alias_lock, fcntl.LOCK_EX)
            self._publish_text(artifact, target, key)
        return target

    def _store_text_at(self, target: Path, *, force: bool = False) -> Path:
        key = self.cache_key()
        target.parent.mkdir(parents=True, exist_ok=True)
        with target.with_suffix(".lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            metadata = target.with_suffix(".source.json")
            if (
                not force
                and target.exists()
                and metadata.exists()
                and metadata.read_text() == key
            ):
                return target
        # Always acquire the PDF lease before the text lock. Intake can already
        # hold a cache lease, so the opposite order would deadlock other workers.
        with self.local() as source, target.with_suffix(".lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            return source._store_text(target, key, force=force)

    def read_text(self, target: Path, *, force: bool = False) -> str:
        key = self.cache_key()
        self.store_text(target, force=force)
        target = self.text_artifact(target)
        with target.with_suffix(".lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_SH)
            if target.with_suffix(".source.json").read_text() != key:
                raise ValueError(
                    "Extracted text source changed concurrently; retry indexing"
                )
            return target.read_text()

    def _store_text(self, target: Path, key: str, *, force: bool) -> Path:
        metadata = target.with_suffix(".source.json")
        if not force and target.exists() and metadata.exists():
            if metadata.read_text() == key:
                return target
        target.parent.mkdir(parents=True, exist_ok=True)
        # A failed extraction must not leave a reusable partial cache.
        with tempfile.TemporaryDirectory(dir=target.parent) as tmp:
            temporary = Path(tmp) / "text.txt"
            with self.local() as source:
                source.validate()
                source.extract_text(temporary)
            # Invalidate first: a crash between the two replacements must never
            # pair new text with the old source identity.
            metadata.unlink(missing_ok=True)
            temporary.replace(target)
            new_metadata = Path(tmp) / "source.json"
            new_metadata.write_text(key)
            new_metadata.replace(metadata)
        return target


def split_pdf_text(text: str) -> list[str]:
    # pdftotext terminates every page, including the last, with a form feed.
    pages = text.split("\x0c")
    if pages and not pages[-1].strip():
        pages.pop()
    return pages
