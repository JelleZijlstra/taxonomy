"""Finish interactive intake without retiring unrelated migration originals."""

import json
from pathlib import Path

from .migration import RetirementDeferred, RetirementSourceChanged, retire_copies
from .references import FileRef
from .service import Library


def intake_sources(
    library: Library, roots: list[Path], *, rec_staging: Path | None = None
) -> dict[FileRef, list[Path]]:
    """Use staging as the retry queue, including after an input was removed."""
    roots = [root.resolve() for root in roots]

    def in_scope(path: Path) -> bool:
        if path.parent in roots:
            return True
        # Manifest originals are journaled as resolved paths. Allow campaign
        # subdirectories only when no parent has since become a symlink.
        return (
            rec_staging is not None
            and path.parent.is_relative_to(rec_staging)
            and path.parent.resolve() == path.parent
        )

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
            if in_scope(Path(path))
            and library.catalog.connection.execute(
                "SELECT 1 FROM library_association WHERE owner_type=? AND owner_id=? AND file_id=?",
                (owner["owner"], owner["owner_id"], ref.file_id),
            ).fetchone()
        ]
        if inputs and str(staged) in originals:
            sources[ref] = inputs
    return sources


def finish_intake(
    library: Library,
    roots: list[Path],
    launchers: Path,
    *,
    rec_staging: Path | None = None,
) -> None:
    library.organize_operations()
    sources = intake_sources(library, roots, rec_staging=rec_staging)
    total = len(sources)
    noun = "file" if total == 1 else "files"
    library.report(f"Cleaning up {total} staged library {noun}...")
    for index, (ref, inputs) in enumerate(sources.items(), 1):
        prefix = f"({index}/{total})"
        # Remove the staging copy last: it is our durable cleanup retry queue.
        staged = library.cache.staging_path(ref)
        with retire_copies(library, ref, launchers) as retire:
            for path in [*inputs, staged]:
                if not path.exists():
                    continue
                try:
                    library.report(f"{prefix} Finishing library intake: {path.name}")
                    retire(path)
                except RetirementDeferred as exc:
                    library.report(
                        f"{prefix} Deferred library intake cleanup for {path.name}: {exc}"
                    )
                    break
                except RetirementSourceChanged:
                    if not path.exists():
                        continue
                    if path == staged:
                        raise
                    library.report(f"{prefix} Keeping changed intake file: {path.name}")
