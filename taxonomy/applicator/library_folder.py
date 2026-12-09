"""Guarded creation of empty folders in the library launcher tree."""

import unicodedata
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from uuid import UUID

from taxonomy import config
from taxonomy.db.models.article.folder_validator import MIN_FILES_FOR_FOLDER
from taxonomy.library.launchers import Launcher, safe_path
from taxonomy.library.references import ConflictError
from taxonomy.library.service import configured_library

from .generic import Evidence, RecommendationError, _parse_evidence, _required_str

CREATE_LIBRARY_FOLDER = "create_library_folder"
ALLOWED_ACTIONS = {CREATE_LIBRARY_FOLDER}


@dataclass(frozen=True, slots=True)
class Witness:
    filename: str
    article_id: int


@dataclass(frozen=True, slots=True)
class Recommendation:
    line_number: int
    action: str
    confidence: str
    reason: str
    evidence: tuple[Evidence, ...]
    folder: str
    catalog_uuid: str
    launchers: tuple[Witness, ...]


@dataclass(frozen=True, slots=True)
class PlannedFolder:
    recommendation: Recommendation
    already_applied: bool


def _is_path_component(value: str) -> bool:
    return (
        bool(value.strip())
        and value not in {".", ".."}
        and not any(char in value for char in ("/", "\\", "\x00"))
    )


def parse_recommendation(data: dict[str, Any], line: int) -> Recommendation:
    if type(data.get("schema_version")) is not int or data["schema_version"] != 2:
        raise RecommendationError(
            f"line {line}: create_library_folder uses schema version 2"
        )
    folder = _required_str(data, "folder", line)
    if not all(_is_path_component(part) for part in folder.split("/")):
        raise RecommendationError(f"line {line}: folder must be a safe relative path")
    action = _required_str(data, "action", line)
    confidence = _required_str(data, "confidence", line)
    reason = _required_str(data, "reason", line)
    if (
        action != CREATE_LIBRARY_FOLDER
        or confidence not in {"high", "medium", "low"}
        or not reason.strip()
    ):
        raise RecommendationError(f"line {line}: invalid action, confidence, or reason")
    match = data.get("match")
    if not isinstance(match, dict) or set(match) != {"catalog_uuid", "launchers"}:
        raise RecommendationError(
            f"line {line}: match requires catalog_uuid and launchers"
        )
    catalog_uuid = _required_str(match, "catalog_uuid", line)
    try:
        if str(UUID(catalog_uuid)) != catalog_uuid:
            raise ValueError
    except ValueError as exc:
        raise RecommendationError(f"line {line}: invalid catalog UUID") from exc
    witnesses = match["launchers"]
    if not isinstance(witnesses, list) or len(witnesses) < MIN_FILES_FOR_FOLDER:
        raise RecommendationError(
            f"line {line}: expected at least {MIN_FILES_FOR_FOLDER} launcher guards"
        )
    launchers = []
    ids: set[int] = set()
    names: set[str] = set()
    for witness in witnesses:
        if not isinstance(witness, dict) or set(witness) != {"filename", "article_id"}:
            raise RecommendationError(
                f"line {line}: expected launcher filename and Article ID"
            )
        name = _required_str(witness, "filename", line)
        article_id = witness["article_id"]
        folded = _folded(name)
        if (
            not _is_path_component(name)
            or not name.endswith(".taxonomy")
            or type(article_id) is not int
            or article_id <= 0
            or article_id in ids
            or folded in names
        ):
            raise RecommendationError(
                f"line {line}: invalid or repeated launcher guard for {name!r}"
            )
        ids.add(article_id)
        names.add(folded)
        launchers.append(Witness(name, article_id))
    return Recommendation(
        line,
        action,
        confidence,
        reason,
        _parse_evidence(data.get("evidence"), line),
        folder,
        catalog_uuid,
        tuple(launchers),
    )


def _folded(value: str) -> str:
    return unicodedata.normalize("NFC", value).casefold()


def _inspect(
    row: Recommendation, root: Path, catalog_uuid: str
) -> tuple[Path, bool, tuple[Witness, ...]]:
    try:
        if row.catalog_uuid != catalog_uuid:
            raise ValueError("folder was reviewed against a different library catalog")
        if root == Path() or not root.is_dir():
            raise ValueError("configure an existing launcher_path")
        path = safe_path(root, Path(row.folder))
        if path.is_dir():
            return path, True, ()
        if path.exists():
            raise ValueError(f"a non-directory occupies {row.folder!r}")
        if not path.parent.is_dir():
            raise ValueError(f"the parent of {row.folder!r} no longer exists")
        witnesses = []
        for witness in row.launchers:
            source = path.parent / witness.filename
            if source.is_symlink() or not source.is_file():
                continue
            try:
                launcher = Launcher.read(source, catalog_uuid)
            except OSError, ValueError:
                continue
            if launcher.article_id == witness.article_id:
                witnesses.append(witness)
        if len(witnesses) < MIN_FILES_FOR_FOLDER:
            raise ValueError(
                f"only {len(witnesses)} guarded launchers remain directly in the parent of {row.folder!r}"
            )
        return path, False, tuple(witnesses)
    except (OSError, ValueError, ConflictError) as exc:
        raise RecommendationError(f"line {row.line_number}: {exc}") from exc


def build_plan(rows: Sequence[Recommendation]) -> tuple[PlannedFolder, ...]:
    if not rows:
        return ()
    root = config.get_options().launcher_path
    with configured_library() as library:
        catalog_uuid = library.catalog.settings["catalog_uuid"]
    seen: set[str] = set()
    plan = []
    for row in rows:
        key = _folded(row.folder)
        if key in seen:
            raise RecommendationError(
                f"line {row.line_number}: duplicate folder {row.folder!r}"
            )
        seen.add(key)
        _, already_applied, _ = _inspect(row, root, catalog_uuid)
        plan.append(PlannedFolder(row, already_applied))
    return tuple(plan)


def print_review_table(rows: Sequence[Recommendation]) -> None:
    for row in rows:
        print(f"{row.line_number}: {row.action} {row.folder!r} ({row.confidence})")
        print(f"  {row.reason}")
        for evidence in row.evidence:
            print(f"  {evidence.kind}: {evidence.text}")
        for witness in row.launchers:
            print(f"  Article {witness.article_id}: {witness.filename}")


def execute_plan(plan: Sequence[PlannedFolder], *, apply: bool) -> None:
    root = config.get_options().launcher_path
    catalog_uuid = ""
    if apply:
        with configured_library() as library:
            catalog_uuid = library.catalog.settings["catalog_uuid"]
    for item in plan:
        row = item.recommendation
        if not apply:
            status = "Already exists" if item.already_applied else "Would create"
        else:
            path, already_applied, _ = _inspect(row, root, catalog_uuid)
            status = "Already exists"
            if not already_applied:
                try:
                    path.mkdir()
                except FileExistsError as exc:
                    _, already_applied, _ = _inspect(row, root, catalog_uuid)
                    if not already_applied:
                        raise RecommendationError(
                            f"line {row.line_number}: destination changed during creation"
                        ) from exc
                except OSError as exc:
                    raise RecommendationError(f"line {row.line_number}: {exc}") from exc
                else:
                    status = "Created"
        print(f"{status} library folder {row.folder!r}")


def stage_simulation(
    rows: Sequence[Recommendation], source_root: Path, sandbox_root: Path
) -> None:
    """Reproduce the checked folder inputs inside the disposable launcher tree."""
    with configured_library() as library:
        catalog_uuid = library.catalog.settings["catalog_uuid"]
    for row in rows:
        _, already_applied, witnesses = _inspect(row, source_root, catalog_uuid)
        target = sandbox_root / row.folder
        if already_applied:
            target.mkdir(parents=True, exist_ok=True)
        else:
            target.parent.mkdir(parents=True, exist_ok=True)
            for witness in witnesses:
                (target.parent / witness.filename).write_bytes(
                    Launcher(catalog_uuid, witness.article_id).encode()
                )
