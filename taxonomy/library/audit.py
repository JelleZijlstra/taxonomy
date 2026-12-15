"""Report-only reconciliation. Never downloads, repairs, or touches LRU state."""

from collections.abc import Callable, Iterable
from dataclasses import dataclass
from pathlib import Path

from .catalog import Catalog
from .launchers import Launcher
from .progress import progress_iter
from .references import IntegrityError, verify
from .service import Archive, Backup


@dataclass(frozen=True)
class Finding:
    kind: str
    subject: str
    detail: str


def audit(
    catalog: Catalog,
    launchers: Path,
    *,
    local_roots: Iterable[Path] = (),
    archive: Archive | None = None,
    backup: Backup | None = None,
    deep_local: bool = False,
    progress: Callable[[str], None] | None = None,
) -> Iterable[Finding]:
    from taxonomy.db.constants import ArticleKind

    if progress is not None:
        progress("Loading library catalog...")
    files = catalog.files()
    by_hash = {reference.sha256: reference for reference in files}
    for reference in progress_iter(
        files, "Checking archive and backup receipts", progress
    ):
        if reference.version_id is None:
            yield Finding("unarchived", reference.sha256, "Retain all local sources")
        elif archive is not None:
            try:
                archive.stat(reference)
            except IntegrityError as exc:
                yield Finding("archive_integrity", reference.sha256, str(exc))
            except Exception as exc:
                yield Finding("verification_unavailable", reference.sha256, str(exc))
        if catalog.backup(reference) is None:
            yield Finding(
                "backup_pending",
                reference.sha256,
                "No verified independent backup receipt",
            )
        elif backup is not None:
            receipt = catalog.backup(reference)
            assert receipt is not None
            try:
                backup.stat(receipt)
            except IntegrityError as exc:
                yield Finding("backup_integrity", reference.sha256, str(exc))
            except Exception as exc:
                yield Finding(
                    "backup_verification_unavailable", reference.sha256, str(exc)
                )
    seen: dict[int, Path] = {}
    settings = catalog.settings
    columns = {
        row[1] for row in catalog.connection.execute("PRAGMA table_info(article)")
    }
    kind_column = "kind" if "kind" in columns else "NULL"
    paths = sorted(
        progress_iter(launchers.rglob("*"), "Finding launcher paths", progress)
    )
    for path in progress_iter(paths, "Validating launchers", progress):
        if path.is_dir() or path.name == ".DS_Store":
            continue
        if path.suffix != ".taxonomy":
            yield Finding(
                "unexpected_launcher_payload", str(path), "Intake candidate; retained"
            )
            continue
        try:
            launcher = Launcher.read(path, settings["catalog_uuid"])
        except (ValueError, OSError, TypeError) as exc:
            yield Finding("invalid_launcher", str(path), str(exc))
            continue
        row = catalog.connection.execute(
            f"SELECT name,path,{kind_column} FROM article WHERE id=?",
            (launcher.article_id,),
        ).fetchone()
        if row is not None and row[2] == ArticleKind.redirect:
            yield Finding(
                "redirect_launcher",
                str(path),
                f"Article {launcher.article_id} is a catalog redirect",
            )
            continue
        if launcher.article_id in seen:
            yield Finding(
                "duplicate_launcher", str(path), str(seen[launcher.article_id])
            )
        seen[launcher.article_id] = path
        if row is None:
            yield Finding("unknown_article", str(path), str(launcher.article_id))
        elif path.relative_to(launchers) != Path(row[1] or "") / (row[0] + ".taxonomy"):
            yield Finding(
                "moved_launcher",
                str(path),
                "Stable Article ID remains usable; review organizational path",
            )
    active = ""
    if "kind" in columns:
        active = f" AND kind NOT IN ({ArticleKind.removed.value},{ArticleKind.redirect.value})"
    rows = catalog.connection.execute(
        "SELECT id,name,path FROM article WHERE (primary_file_id IS NOT NULL OR id IN (SELECT article_id FROM library_backing))"
        + active
    )
    for row in progress_iter(rows, "Checking for missing launchers", progress):
        if row[0] not in seen:
            yield Finding(
                "missing_launcher",
                str(row[0]),
                str(Path(row[2] or "") / (row[1] + ".taxonomy")),
            )
    from .references import digest

    for root in local_roots:
        paths = sorted(
            progress_iter(root.rglob("*"), f"Finding local paths in {root}", progress)
        )
        for path in progress_iter(paths, f"Checking local paths in {root}", progress):
            if path.is_symlink() or not path.is_file() or path.suffix == ".taxonomy":
                continue
            if getattr(path.stat(), "st_flags", 0) & 0x40000000:
                yield Finding(
                    "online_only_local",
                    str(path),
                    "Explicit materialization required before hashing",
                )
                continue
            if not deep_local:
                yield Finding(
                    "local_unverified",
                    str(path),
                    "Use --deep-local for explicit content hashing",
                )
                continue
            try:
                sha, _ = digest(path)
            except (OSError, IntegrityError) as exc:
                yield Finding("local_verification_failed", str(path), str(exc))
                continue
            if sha not in by_hash:
                yield Finding(
                    "unknown_local",
                    str(path),
                    "Not registered; retain for intake/review",
                )
            else:
                verify(path, by_hash[sha])
                if by_hash[sha].version_id is None:
                    yield Finding("local_unarchived", str(path), sha)
