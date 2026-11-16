"""Finish interactive intake without retiring unrelated migration originals."""

import json
from pathlib import Path

from .migration import retire_original
from .references import FileRef
from .service import Library


def intake_sources(library: Library, roots: list[Path]) -> dict[FileRef, list[Path]]:
    """Use staging as the retry queue, including after an input was removed."""
    roots = [root.resolve() for root in roots]
    sources = {}
    for staged in (library.cache.root / "staging").glob("*"):
        if staged.is_symlink() or not staged.is_file():
            continue
        journal = library.cache.root / "jobs" / f"{staged.stem}.json"
        if not journal.exists():
            continue
        job = json.loads(journal.read_text())
        if (
            job.get("catalog_uuid", job.get("checkpoint", {}).get("catalog_uuid"))
            != library.catalog.settings["catalog_uuid"]
        ):
            continue
        ref = library.catalog.file(job["file_id"])
        if staged != library.cache.staging_path(ref):
            continue
        originals = job.get("originals", {})
        inputs = [
            Path(path)
            for path, owner in originals.items()
            if Path(path).parent in roots
            and library.catalog.connection.execute(
                "SELECT 1 FROM library_association WHERE owner_type=? AND owner_id=? AND file_id=?",
                (owner["owner"], owner["owner_id"], ref.file_id),
            ).fetchone()
        ]
        if inputs and str(staged) in originals:
            sources[ref] = inputs
    return sources


def finish_intake(library: Library, roots: list[Path], launchers: Path) -> None:
    library.organize_operations()
    for ref, inputs in intake_sources(library, roots).items():
        # Remove the staging copy last: it is our durable cleanup retry queue.
        for path in [*inputs, library.cache.staging_path(ref)]:
            if path.exists():
                library.report(f"Finishing library intake: {path.name}")
                retire_original(library, ref, path, launchers)
