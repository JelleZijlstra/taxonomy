"""Guarded intake disposition and installation of Article PDFs."""

from __future__ import annotations

import hashlib
import shutil
from collections import Counter
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any, Protocol

from taxonomy import config
from taxonomy.applicator.article import _is_catalog_folder
from taxonomy.db.constants import ArticleKind
from taxonomy.db.models import Article
from taxonomy.db.models.article import ArticleTag
from taxonomy.db.models.article.name_parser import get_name_parser
from taxonomy.library.integration import primary
from taxonomy.library.launchers import Launcher, safe_path
from taxonomy.library.pdf_facts import inspect_pdf
from taxonomy.library.references import (
    DownloadPolicy,
    FileRef,
    LibraryError,
    document_download_policy,
)
from taxonomy.library.service import configured_library

SCHEMA_VERSION = 1
MOVE_TO_NOT_CATALOGED = "move_to_not_cataloged"
REPLACE_ARTICLE_FILE = "replace_article_file"
ATTACH_ARTICLE_FILE = "attach_article_file"
ARTICLE_FILE_ACTIONS = {ATTACH_ARTICLE_FILE, REPLACE_ARTICLE_FILE}
ALLOWED_ACTIONS = {MOVE_TO_NOT_CATALOGED, *ARTICLE_FILE_ACTIONS}
ALLOWED_CONFIDENCES = {"high", "medium", "low"}


class RecommendationError(Exception):
    pass


class OptionsLike(Protocol):
    @property
    def new_path(self) -> Path: ...

    @property
    def downloads_path(self) -> Path: ...


@dataclass(frozen=True, slots=True)
class Evidence:
    kind: str
    text: str


@dataclass(frozen=True, slots=True)
class FileSpec:
    source_path: str
    sha256: str
    size: int
    source_root: str = "new_path"
    destination_name: str | None = None


@dataclass(frozen=True, slots=True)
class ArticleFileSpec:
    article_id: int
    name: str
    path: str | None
    old_file: FileSpec | None = None
    destination_folder: str | None = None
    attachment_kind: ArticleKind = ArticleKind.reference

    @property
    def pdf_name(self) -> str:
        return self.name + ".pdf"


@dataclass(frozen=True, slots=True)
class Recommendation:
    line_number: int
    action: str
    confidence: str
    reason: str
    evidence: tuple[Evidence, ...]
    file: FileSpec
    article: ArticleFileSpec | None = None


@dataclass(frozen=True, slots=True)
class PlannedAction:
    recommendation: Recommendation
    source_path: Path
    destination_path: Path | None
    already_applied: bool
    article: Article | None = None


@dataclass(frozen=True, slots=True)
class RecommendationPlan:
    actions: tuple[PlannedAction, ...]
    action_counts: Counter[str]


def _required(data: Mapping[str, Any], key: str, line: int) -> Any:
    if key not in data:
        raise RecommendationError(f"line {line}: missing {key}")
    return data[key]


def _required_str(data: Mapping[str, Any], key: str, line: int) -> str:
    value = _required(data, key, line)
    if not isinstance(value, str) or not value:
        raise RecommendationError(f"line {line}: {key} must be a nonempty string")
    return value


def _required_int(data: Mapping[str, Any], key: str, line: int) -> int:
    value = _required(data, key, line)
    if not isinstance(value, int) or isinstance(value, bool):
        raise RecommendationError(f"line {line}: {key} must be an integer")
    return value


def _object(value: Any, label: str, line: int) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise RecommendationError(f"line {line}: {label} must be an object")
    return value


def _parse_evidence(value: Any, line: int) -> tuple[Evidence, ...]:
    if not isinstance(value, list) or not value:
        raise RecommendationError(f"line {line}: evidence must be a nonempty list")
    output: list[Evidence] = []
    for index, raw in enumerate(value, start=1):
        data = _object(raw, f"evidence[{index}]", line)
        if set(data) != {"kind", "text"}:
            raise RecommendationError(
                f"line {line}: evidence[{index}] accepts kind and text"
            )
        output.append(
            Evidence(
                _required_str(data, "kind", line), _required_str(data, "text", line)
            )
        )
    return tuple(output)


def _plain_filename(raw: str, *, label: str, line: int) -> str:
    if Path(raw).name != raw or raw in {".", ".."}:
        raise RecommendationError(f"line {line}: {label} must be a plain filename")
    return raw


def _safe_relative_path(raw: str, *, line: int) -> Path:
    path = Path(raw)
    if (
        path.is_absolute()
        or not path.parts
        or any(part in {"", ".", ".."} for part in path.parts)
    ):
        raise RecommendationError(
            f"line {line}: file.source_path must be a normalized relative path"
        )
    return path


def parse_recommendation(data: dict[str, Any], line_number: int) -> Recommendation:
    version = _required_int(data, "schema_version", line_number)
    if version != SCHEMA_VERSION:
        raise RecommendationError(
            f"line {line_number}: unsupported schema_version {version}"
        )
    action = _required_str(data, "action", line_number)
    if action not in ALLOWED_ACTIONS:
        raise RecommendationError(f"line {line_number}: unsupported action {action!r}")
    confidence = _required_str(data, "confidence", line_number)
    if confidence not in ALLOWED_CONFIDENCES:
        raise RecommendationError(
            f"line {line_number}: unsupported confidence {confidence!r}"
        )
    allowed_fields: set[str] = {
        "schema_version",
        "action",
        "confidence",
        "reason",
        "evidence",
        "file",
    }
    if action == REPLACE_ARTICLE_FILE:
        allowed_fields.update({"article", "old_file"})
    elif action == ATTACH_ARTICLE_FILE:
        allowed_fields.update({"article", "destination_folder"})
    if set(data) != allowed_fields:
        unknown = set(data) - allowed_fields
        raise RecommendationError(
            f"line {line_number}: unsupported top-level field(s): "
            + ", ".join(sorted(unknown))
        )
    file_data = _object(_required(data, "file", line_number), "file", line_number)
    if set(file_data) - {
        "source_path",
        "source_root",
        "destination_name",
        "sha256",
        "size",
    }:
        raise RecommendationError(
            f"line {line_number}: file accepts source_path, source_root, "
            "destination_name, sha256, and size"
        )
    sha256 = _required_str(file_data, "sha256", line_number).lower()
    if len(sha256) != 64 or any(char not in "0123456789abcdef" for char in sha256):
        raise RecommendationError(
            f"line {line_number}: file.sha256 must be 64 hexadecimal characters"
        )
    size = _required_int(file_data, "size", line_number)
    if size <= 0:
        raise RecommendationError(f"line {line_number}: file.size must be positive")
    source_root = file_data.get("source_root", "new_path")
    if source_root not in {"new_path", "downloads"}:
        raise RecommendationError(
            f"line {line_number}: file.source_root must be 'new_path' or 'downloads'"
        )
    destination_name = file_data.get("destination_name")
    if destination_name is not None:
        if action == REPLACE_ARTICLE_FILE:
            raise RecommendationError(
                f"line {line_number}: replacement destination comes from the Article"
            )
        if action == ATTACH_ARTICLE_FILE:
            raise RecommendationError(
                f"line {line_number}: PDF filename comes from the Article"
            )
        if not isinstance(destination_name, str) or not destination_name:
            raise RecommendationError(
                f"line {line_number}: file.destination_name must be a nonempty string"
            )
        _plain_filename(
            destination_name, label="file.destination_name", line=line_number
        )
    article_spec = None
    if action in ARTICLE_FILE_ACTIONS:
        article_data = _object(
            _required(data, "article", line_number), "article", line_number
        )
        article_id = _required_int(article_data, "id", line_number)
        path = article_data.get("path")
        name = _required_str(article_data, "name", line_number)
        article_fields = set(article_data)
        attachment_kind = ArticleKind.reference
        if action == ATTACH_ARTICLE_FILE and "kind" in article_fields:
            article_fields.remove("kind")
            kind = _required_str(article_data, "kind", line_number)
            if kind not in ("reference", "no_copy"):
                raise RecommendationError(
                    f"line {line_number}: article.kind must be 'reference' or 'no_copy'"
                )
            attachment_kind = ArticleKind[kind]
        if (
            article_fields != {"id", "name", "path"}
            or article_id <= 0
            or (path is not None and not isinstance(path, str))
        ):
            raise RecommendationError(
                f"line {line_number}: invalid Article id, name or path guard"
            )
        article_spec = ArticleFileSpec(
            article_id, name, path, attachment_kind=attachment_kind
        )
    if action == REPLACE_ARTICLE_FILE:
        assert article_spec is not None
        old_data = _object(
            _required(data, "old_file", line_number), "old_file", line_number
        )
        if set(old_data) != {"sha256", "size"}:
            raise RecommendationError(
                f"line {line_number}: replacement requires old_file sha256/size"
            )
        old_sha = _required_str(old_data, "sha256", line_number).lower()
        old_size = _required_int(old_data, "size", line_number)
        if (
            old_size <= 0
            or len(old_sha) != 64
            or any(c not in "0123456789abcdef" for c in old_sha)
        ):
            raise RecommendationError(
                f"line {line_number}: invalid old_file size or sha256"
            )
        if old_sha == sha256:
            raise RecommendationError(
                f"line {line_number}: replacement must differ from old file"
            )
        article_spec = replace(article_spec, old_file=FileSpec("", old_sha, old_size))
    elif action == ATTACH_ARTICLE_FILE:
        assert article_spec is not None
        folder = _required_str(data, "destination_folder", line_number)
        _plain_filename(article_spec.name, label="article.name", line=line_number)
        if (
            article_spec.path is not None
            or not article_spec.name.isascii()
            or "\\" in article_spec.name
            or get_name_parser(article_spec.name).extension
            or get_name_parser(article_spec.pdf_name).get_errors()
            or any(part in {"", ".", ".."} for part in folder.split("/"))
            or "\\" in folder
            or "\x00" in folder
        ):
            raise RecommendationError(
                f"line {line_number}: expected an unfiled Article and a valid catalog folder"
            )
        article_spec = replace(article_spec, destination_folder=folder)
    return Recommendation(
        line_number,
        action,
        confidence,
        _required_str(data, "reason", line_number),
        _parse_evidence(data.get("evidence"), line_number),
        FileSpec(
            _required_str(file_data, "source_path", line_number),
            sha256,
            size,
            source_root,
            destination_name,
        ),
        article_spec,
    )


def _file_digest(path: Path) -> tuple[int, str]:
    digest = hashlib.sha256()
    size = 0
    with path.open("rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            size += len(chunk)
            digest.update(chunk)
    return size, digest.hexdigest()


def _check_file(path: Path, spec: FileSpec, *, line: int, label: str) -> None:
    try:
        size, sha256 = _file_digest(path)
    except OSError as exc:
        raise RecommendationError(
            f"line {line}: could not read {label} {path}: {exc}"
        ) from exc
    if size != spec.size:
        raise RecommendationError(
            f"line {line}: {label} size changed: expected {spec.size}, found {size}"
        )
    if sha256 != spec.sha256:
        raise RecommendationError(
            f"line {line}: {label} checksum changed: expected {spec.sha256}, "
            f"found {sha256}"
        )


def build_plan(
    recommendations: Iterable[Recommendation],
    *,
    options: OptionsLike | None = None,
    get_article: Callable[[int], Article] = Article,
) -> RecommendationPlan:
    resolved_options: OptionsLike = options or config.get_options()
    destination_root = resolved_options.new_path / "Not to be cataloged"
    actions: list[PlannedAction] = []
    seen_sources: set[Path] = set()
    seen_destinations: set[Path] = set()
    changed_articles: set[int] = set()
    for recommendation in recommendations:
        line = recommendation.line_number
        source_rel = _safe_relative_path(recommendation.file.source_path, line=line)
        root = (
            resolved_options.new_path
            if recommendation.file.source_root == "new_path"
            else resolved_options.downloads_path
        )
        source = root / source_rel
        resolved_source = source.resolve(strict=False)
        if not resolved_source.is_relative_to(root.resolve()):
            raise RecommendationError(
                f"line {line}: staged file resolves outside "
                f"{recommendation.file.source_root}: {source}"
            )
        if recommendation.action in ARTICLE_FILE_ACTIONS:
            assert recommendation.article is not None
            identity = recommendation.article.article_id
            if resolved_source in seen_sources or identity in changed_articles:
                kind = (
                    "replacement"
                    if recommendation.action == REPLACE_ARTICLE_FILE
                    else "attachment"
                )
                raise RecommendationError(
                    f"line {line}: duplicate {kind} source or destination"
                )
            seen_sources.add(resolved_source)
            changed_articles.add(identity)
            action = (
                _plan_attachment(recommendation, source, get_article)
                if recommendation.action == ATTACH_ARTICLE_FILE
                else _plan_replacement(recommendation, source, get_article)
            )
            actions.append(action)
            continue
        destination_name = recommendation.file.destination_name or source.name
        _plain_filename(destination_name, label="destination filename", line=line)
        destination = destination_root / destination_name
        resolved_destination = destination.resolve(strict=False)
        if not resolved_destination.is_relative_to(destination_root.resolve()):
            raise RecommendationError(
                f"line {line}: destination resolves outside Not to be cataloged: "
                f"{destination}"
            )
        if resolved_source == resolved_destination:
            raise RecommendationError(
                f"line {line}: source is already in Not to be cataloged"
            )
        if resolved_source in seen_sources:
            raise RecommendationError(
                f"line {line}: staged file is used by more than one recommendation: "
                f"{source}"
            )
        if resolved_destination in seen_destinations:
            raise RecommendationError(
                f"line {line}: destination is used by more than one recommendation: "
                f"{destination}"
            )
        seen_sources.add(resolved_source)
        seen_destinations.add(resolved_destination)
        if source.is_symlink() or destination.is_symlink():
            raise RecommendationError(f"line {line}: symlinked files are not supported")
        if source.exists():
            _check_file(source, recommendation.file, line=line, label="source file")
        if destination.exists():
            _check_file(
                destination, recommendation.file, line=line, label="destination file"
            )
        if not source.exists() and not destination.exists():
            raise RecommendationError(
                f"line {line}: neither source nor destination file exists"
            )
        action = PlannedAction(
            recommendation, source, destination, already_applied=False
        )
        if destination.exists():
            action = replace(action, already_applied=True)
        actions.append(action)
    if seen_sources & seen_destinations:
        raise RecommendationError(
            "a staged-file destination is another action's source"
        )
    return RecommendationPlan(
        tuple(actions), Counter(row.recommendation.action for row in actions)
    )


def _installed_pdf(file: FileRef | None, spec: FileSpec) -> bool:
    return file is not None and (file.sha256, file.size_bytes, file.media_type) == (
        spec.sha256,
        spec.size,
        "application/pdf",
    )


def _plan_attachment(
    row: Recommendation, source: Path, get_article: Callable[[int], Article]
) -> PlannedAction:
    spec = row.article
    assert spec is not None and spec.destination_folder is not None
    article = get_article(spec.article_id)
    state = (article.name, article.path, article.kind)
    file = primary(article)
    installed = state == (
        spec.pdf_name,
        spec.destination_folder,
        ArticleKind.electronic,
    )
    valid = (
        _installed_pdf(file, row.file)
        if installed
        else state == (spec.name, spec.path, spec.attachment_kind)
        and file is None
        and not article.has_pdf()
        and not article.has_tag(ArticleTag.ItemFile)
    )
    if not valid:
        raise RecommendationError(
            f"line {row.line_number}: Article placement or PDF backing changed"
        )
    if not installed and not _is_catalog_folder(spec.destination_folder):
        raise RecommendationError(f"line {row.line_number}: unknown catalog folder")
    for candidate in Article.select().filter(
        Article.name.is_in((spec.name, spec.pdf_name))
    ):
        if candidate.id != article.id and not (
            candidate.name == spec.name
            and installed
            and candidate.kind is ArticleKind.redirect
            and candidate.parent == article
        ):
            raise RecommendationError(
                f"line {row.line_number}: Article name already in use: {candidate.name!r}"
            )
    if source.is_symlink():
        raise RecommendationError(
            f"line {row.line_number}: symlinked files are not supported"
        )
    if not installed or source.exists():
        _check_file(source, row.file, line=row.line_number, label="intake PDF")
        facts = inspect_pdf(source)
        if (
            source.suffix.lower() != ".pdf"
            or not facts.readable
            or facts.page_count == 0
        ):
            raise RecommendationError(
                f"line {row.line_number}: expected a readable intake PDF"
            )
    return PlannedAction(row, source, None, installed, article)


def _plan_replacement(
    row: Recommendation, source: Path, get_article: Callable[[int], Article]
) -> PlannedAction:
    spec = row.article
    assert spec is not None and spec.old_file is not None
    article = get_article(spec.article_id)
    line = row.line_number
    if article.name != spec.name or article.path != spec.path or not article.ispdf():
        raise RecommendationError(
            f"line {line}: Article identity, path or PDF kind changed"
        )
    if source.is_symlink():
        raise RecommendationError(f"line {line}: symlinked files are not supported")
    managed = primary(article)
    if managed is not None:
        installed = (
            managed.sha256 == row.file.sha256 and managed.size_bytes == row.file.size
        )
        if not installed and (managed.sha256, managed.size_bytes) != (
            spec.old_file.sha256,
            spec.old_file.size,
        ):
            raise RecommendationError(f"line {line}: preferred file changed")
        if not installed:
            _check_file(source, row.file, line=line, label="replacement source")
        return PlannedAction(row, source, None, installed, article)
    raise RecommendationError(f"line {line}: Article has no registered library file")


def _refresh_article(article: Article) -> None:
    article.index_pdf_for_search(force_extract=True)


def _execute_attachment(
    action: PlannedAction, refresh_article: Callable[[Article], None]
) -> None:
    row, article = action.recommendation, action.article
    spec = row.article
    assert (
        article is not None and spec is not None and spec.destination_folder is not None
    )
    article.clirm.check_writable()
    article.load()
    planned = _plan_attachment(row, action.source_path, lambda _: article)
    try:
        with configured_library(writable=True) as library:
            catalog = library.catalog
            expected_launcher = Launcher(catalog.settings["catalog_uuid"], article.id)
            path = Path(spec.destination_folder) / (spec.pdf_name + ".taxonomy")
            root = config.get_options().launcher_path
            previous = Path(spec.name + ".taxonomy")
            for relative in (path, previous):
                target = safe_path(root, relative)
                if (
                    target.exists()
                    and Launcher.read(target, expected_launcher.catalog_uuid)
                    != expected_launcher
                ):
                    raise RecommendationError(
                        f"Launcher already belongs to another Article: {target}"
                    )
            file = (
                catalog.primary("article", article.id)
                if planned.already_applied
                else library.stage(action.source_path)
            )
            if file is None or not _installed_pdf(file, row.file):
                raise RecommendationError("Intake PDF changed after planning")
            catalog.attach_article_pdf(
                article.id,
                file,
                name=spec.name,
                folder=spec.destination_folder,
                reason=row.reason,
                expected_kind=spec.attachment_kind,
            )
            if library.cache.staging_path(file).exists():
                library.record_staging_owner(file, "article", article.id)
            if action.source_path.exists():
                library.journal(
                    file,
                    original=str(action.source_path.resolve()),
                    owner="article",
                    owner_id=article.id,
                )
        article.load()
        article.write_launcher(previous=previous)
        alias = Article.maybe_get(spec.name)
        if alias is None:
            Article.create_redirect_static(spec.name, article)
        elif alias.kind is not ArticleKind.redirect or alias.parent != article:
            raise RecommendationError(
                f"Original Article name already in use: {spec.name!r}"
            )
        if planned.already_applied:
            with document_download_policy.set(DownloadPolicy.ALLOW):
                refresh_article(article)
        else:
            refresh_article(article)
    except (LibraryError, ValueError, OSError) as exc:
        raise RecommendationError(f"line {row.line_number}: {exc}") from exc


def _execute_replacement(
    action: PlannedAction, refresh_article: Callable[[Article], None]
) -> None:
    row = action.recommendation
    spec = row.article
    article = action.article
    assert spec is not None and spec.old_file is not None and article is not None
    if not article.is_virtual:
        article.reload()
    if article.name != spec.name or article.path != spec.path or not article.ispdf():
        raise RecommendationError("Article changed after planning")
    current = primary(article)
    if current is not None:
        if (current.sha256, current.size_bytes) == (row.file.sha256, row.file.size):
            refresh_article(article)
            return
        if (
            (current.sha256, current.size_bytes)
            != (spec.old_file.sha256, spec.old_file.size)
        ):
            raise RecommendationError("Preferred file changed after planning")
        _check_file(
            action.source_path,
            row.file,
            line=row.line_number,
            label="replacement source",
        )
        article.promote_file(
            action.source_path,
            reason=row.reason,
            expected=current.file_id,
            expected_content=(row.file.sha256, row.file.size),
        )
        refresh_article(article)
        return
    raise RecommendationError("Article has no registered library file")


def print_review_table(rows: Iterable[Recommendation]) -> None:
    for row in rows:
        if row.article is not None:
            print(
                f"line={row.line_number} action={row.action} confidence={row.confidence} Article={row.article.article_id} name={row.article.name!r} path={row.article.path!r} source={row.file.source_path!r}"
            )
            if row.article.old_file is not None:
                print(
                    f"  old sha256={row.article.old_file.sha256} size={row.article.old_file.size}; replacement sha256={row.file.sha256} size={row.file.size}"
                )
                print(
                    "  Retain the old PDF as a secondary file; refresh PDF text and search index."
                )
            else:
                print(f"  PDF sha256={row.file.sha256} size={row.file.size}")
                print(
                    f"  Attach as {row.article.destination_folder}/{row.article.pdf_name}, with a redirect from the old name."
                )
            print(f"  Reason: {row.reason}")
            for evidence in row.evidence:
                print(f"  {evidence.kind}: {evidence.text}")
            continue
        print(
            f"line={row.line_number} action={row.action} "
            f"confidence={row.confidence} source_root={row.file.source_root!r} "
            f"source={row.file.source_path!r} "
            f"destination={row.file.destination_name or Path(row.file.source_path).name!r}"
        )


def execute_plan(
    plan: RecommendationPlan,
    *,
    apply: bool,
    refresh_article: Callable[[Article], None] = _refresh_article,
) -> None:
    for action in plan.actions:
        row = action.recommendation
        attachment = row.article if row.action == ATTACH_ARTICLE_FILE else None
        status = (
            "ALREADY_APPLIED"
            if action.already_applied
            else ("APPLY" if apply else "WOULD_ATTACH" if attachment else "WOULD_MOVE")
        )
        destination = (
            f"{attachment.destination_folder}/{attachment.pdf_name}"
            if attachment is not None
            else str(action.destination_path)
        )
        print(
            f"{status} action={row.action} "
            f"source={str(action.source_path)!r} "
            f"destination={destination!r} "
            f"sha256={row.file.sha256}"
        )
        if not apply:
            continue
        if action.recommendation.action == ATTACH_ARTICLE_FILE:
            _execute_attachment(action, refresh_article)
            continue
        if action.recommendation.action == REPLACE_ARTICLE_FILE:
            _execute_replacement(action, refresh_article)
            continue
        assert action.destination_path is not None
        action.destination_path.parent.mkdir(parents=True, exist_ok=True)
        if not action.destination_path.exists():
            shutil.move(action.source_path, action.destination_path)
        elif action.source_path.exists():
            action.source_path.unlink()
    mode = "Applied" if apply else "Dry run"
    print(f"{mode}: {len(plan.actions)} staged-file recommendation(s).")
    if not apply:
        print("No database or filesystem changes made. Pass --apply to execute.")
