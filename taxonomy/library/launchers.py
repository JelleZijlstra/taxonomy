import json
import os
import tempfile
import unicodedata
import uuid
from collections import defaultdict
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

from taxonomy import config

from .references import ConflictError
from .service import configured_library

if TYPE_CHECKING:
    from .audit import Finding
    from .catalog import Catalog

MAX_SIZE = 16_384


def _unique_fields(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("Duplicate launcher field")
        result[key] = value
    return result


@dataclass(frozen=True)
class Launcher:
    catalog_uuid: str
    article_id: int

    def encode(self) -> bytes:
        return (
            json.dumps(
                {
                    "format": "taxonomy-article",
                    "version": 1,
                    "catalog_uuid": self.catalog_uuid,
                    "article_id": self.article_id,
                },
                sort_keys=True,
            )
            + "\n"
        ).encode()

    @classmethod
    def read(cls, path: Path, expected_catalog: str) -> Launcher:
        with path.open("rb") as stream:
            raw = stream.read(MAX_SIZE + 1)
        if len(raw) > MAX_SIZE:
            raise ValueError("Launcher exceeds size limit")
        value = json.loads(raw, object_pairs_hook=_unique_fields)
        if not isinstance(value, dict) or set(value) != {
            "format",
            "version",
            "catalog_uuid",
            "article_id",
        }:
            raise ValueError("Invalid launcher fields")
        if (
            value["format"] != "taxonomy-article"
            or type(value["version"]) is not int
            or value["version"] != 1
        ):
            raise ValueError("Unsupported launcher format")
        if (
            not isinstance(value["catalog_uuid"], str)
            or str(uuid.UUID(value["catalog_uuid"])) != expected_catalog
        ):
            raise ValueError("Launcher belongs to a different catalog")
        if type(value["article_id"]) is not int or value["article_id"] <= 0:
            raise ValueError("Invalid Article ID")
        return cls(expected_catalog, value["article_id"])


def safe_path(root: Path, relative: Path) -> Path:
    if relative.is_absolute() or ".." in relative.parts or "\\" in str(relative):
        raise ValueError("Unsafe library relative path")
    target = root / relative
    if not target.resolve().is_relative_to(root.resolve()):
        raise ValueError("Launcher path escapes root through a symlink")
    current = root
    for part in relative.parts:
        if current.exists():
            folded = unicodedata.normalize("NFC", part).casefold()
            for entry in current.iterdir():
                if (
                    unicodedata.normalize("NFC", entry.name).casefold() == folded
                    and entry.name != part
                ):
                    raise ConflictError(f"Case/Unicode path collision: {entry}")
        current /= part
        if current.is_symlink():
            raise ValueError("Symlinks are not allowed in launcher destinations")
    return target


def write(root: Path, relative: Path, launcher: Launcher) -> Path:
    target = safe_path(root, relative)
    if target.exists() and Launcher.read(target, launcher.catalog_uuid) != launcher:
        raise ConflictError(f"Different Article already occupies {target}")
    target.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=target.parent, delete=False) as stream:
        temporary = Path(stream.name)
        stream.write(launcher.encode())
        stream.flush()
        os.fsync(stream.fileno())
    try:
        # Existing launchers are immutable: regeneration need not replace them.
        os.link(temporary, target)
    except FileExistsError:
        if Launcher.read(target, launcher.catalog_uuid) != launcher:
            raise ConflictError(f"Launcher collision: {target}") from None
    finally:
        temporary.unlink()
    return target


def write_article(article: Any, *, previous: Path | None = None) -> Path:
    from taxonomy.db.constants import ArticleKind

    if article.is_virtual or article.kind in (
        ArticleKind.removed,
        ArticleKind.redirect,
    ):
        raise ValueError("Only persisted, active Articles have launchers")
    if Path(article.name).name != article.name:
        raise ValueError("Article name is not a filename")
    with configured_library() as library:
        launcher = Launcher(library.catalog.settings["catalog_uuid"], article.id)
    root = config.get_options().launcher_path
    relative = article.relative_path() / (article.name + ".taxonomy")
    old = (
        safe_path(root, previous)
        if previous is not None and previous != relative
        else None
    )
    if (
        old is not None
        and old.exists()
        and Launcher.read(old, launcher.catalog_uuid) != launcher
    ):
        raise ConflictError(f"Previous launcher belongs to another Article: {old}")
    target = write(root, relative, launcher)
    if old is not None and old.exists():
        remove_duplicate(root, old, target, launcher)
    return target


def remove_duplicate(root: Path, old: Path, keep: Path, launcher: Launcher) -> None:
    """Remove only a verified launcher with another verified copy already in place."""
    for path in (old, keep):
        safe_path(root, path.relative_to(root))
        if Launcher.read(path, launcher.catalog_uuid) != launcher:
            raise ConflictError(f"Launcher changed during repair: {path}")
    if old != keep:
        old.unlink()


def repair_launchers(
    catalog: Catalog,
    root: Path,
    findings: Iterable[Finding],
    *,
    confirm: Callable[[str], bool],
) -> list[Finding]:
    """Offer catalog-authoritative repairs; ordinary Finder folder moves stay separate."""
    from taxonomy.db.constants import ArticleKind

    findings = list(findings)
    catalog_uuid = catalog.settings["catalog_uuid"]
    groups: dict[int, set[Path]] = defaultdict(set)
    for finding in findings:
        if finding.kind not in ("duplicate_launcher", "moved_launcher"):
            continue
        path = Path(finding.subject)
        launcher = Launcher.read(path, catalog_uuid)
        if finding.kind == "duplicate_launcher":
            other = Path(finding.detail)
            if Launcher.read(other, catalog_uuid) != launcher:
                raise ConflictError("Duplicate launchers changed during check")
            groups[launcher.article_id].update((path, other))
        else:
            row = catalog.connection.execute(
                "SELECT name FROM article WHERE id=?", (launcher.article_id,)
            ).fetchone()
            if row is not None and path.name != row[0] + ".taxonomy":
                groups[launcher.article_id].add(path)

    repaired: set[Path] = set()
    for identity, paths in groups.items():
        row = catalog.connection.execute(
            "SELECT name,path,kind FROM article WHERE id=?", (identity,)
        ).fetchone()
        if row is None or row[2] in (ArticleKind.removed, ArticleKind.redirect):
            continue
        relative = Path(row[1] or "") / (row[0] + ".taxonomy")
        keep = safe_path(root, relative)
        obsolete = sorted(paths - {keep})
        if not obsolete:
            continue
        print(f"Article {identity}: keep/create {keep}")
        for path in obsolete:
            print(f"  Remove launcher: {path}")
        if not confirm("Repair these launchers using the catalog name and folder?"):
            continue
        current = catalog.connection.execute(
            "SELECT name,path,kind FROM article WHERE id=?", (identity,)
        ).fetchone()
        if current != row:
            raise ConflictError(f"Article {identity} changed during launcher review")
        launcher = Launcher(catalog_uuid, identity)
        for path in paths:
            safe_path(root, path.relative_to(root))
            if Launcher.read(path, catalog_uuid) != launcher:
                raise ConflictError(f"Launcher changed during review: {path}")
        write(root, relative, launcher)
        for path in obsolete:
            remove_duplicate(root, path, keep, launcher)
        repaired.update(paths)
    return [
        finding
        for finding in findings
        if not (
            finding.kind in ("duplicate_launcher", "moved_launcher")
            and Path(finding.subject) in repaired
        )
    ]


def open_launcher(path: Path) -> None:
    from taxonomy.db.constants import ArticleKind
    from taxonomy.db.models.article import Article

    with configured_library() as library:
        launcher = Launcher.read(path, library.catalog.settings["catalog_uuid"])
    article = Article(launcher.article_id)
    seen = set()
    while article.kind is ArticleKind.redirect:
        if article.id in seen or article.parent is None:
            raise ValueError("Invalid Article redirect chain")
        seen.add(article.id)
        article = article.parent
    if article.kind is ArticleKind.removed:
        raise ValueError("Article has been removed; archived history is retained")
    article.openf()


def folder_moves(
    catalog: Catalog, root: Path, findings: Iterable[Finding]
) -> Iterator[tuple[int, str, str | None, str | None]]:
    """Propose folder-only changes for unique, unchanged Article launchers."""
    from taxonomy.db.constants import ArticleKind

    findings = list(findings)
    catalog_uuid = catalog.settings["catalog_uuid"]
    duplicates = {
        Launcher.read(Path(finding.subject), catalog_uuid).article_id
        for finding in findings
        if finding.kind == "duplicate_launcher"
    }
    for finding in findings:
        if finding.kind != "moved_launcher":
            continue
        path = Path(finding.subject)
        relative = path.relative_to(root)
        safe_path(root, relative)
        identity = Launcher.read(path, catalog_uuid).article_id
        if identity in duplicates:
            continue
        row = catalog.connection.execute(
            "SELECT name,path,kind FROM article WHERE id=?", (identity,)
        ).fetchone()
        if row is None or row[2] in (
            ArticleKind.removed.value,
            ArticleKind.redirect.value,
        ):
            continue
        name, old_path, kind = row
        if path.name != name + ".taxonomy":
            continue  # Renaming a launcher is not a bibliographic rename.
        folder = relative.parent.as_posix()
        new_path = (
            folder
            if folder != "."
            else ("" if ArticleKind(kind).is_electronic() else None)
        )
        if new_path != old_path:
            yield identity, name, old_path, new_path
