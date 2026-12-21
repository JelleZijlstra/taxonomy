"""Planner and executor for adding a cataloged Article and optional staged file.

``create_article`` is intentionally specialized: it validates bibliographic metadata,
an optional CitationGroup creation, an optional parent Article, and library intake
as one restartable plan. Ordinary Articles use PDFs; parented supplementary Articles
may use another catalog-supported electronic format.
The public CLI is :mod:`scripts.apply_recommendations`.
"""

from __future__ import annotations

import datetime
import hashlib
from collections import Counter
from collections.abc import Callable, Generator, Iterable, Mapping
from contextlib import ExitStack, contextmanager, nullcontext
from dataclasses import dataclass, replace
from itertools import pairwise
from pathlib import Path
from typing import Any, Protocol
from urllib.parse import urlsplit

from botocore.exceptions import BotoCoreError, ClientError

from taxonomy import config
from taxonomy.applicator import citation_group as citation_group_recommendations
from taxonomy.applicator import generic as generic_recommendations
from taxonomy.applicator.citation_group import CitationGroupSpec as CitationGroupSpec
from taxonomy.applicator.citation_group import PlannedCitationGroup as PlannedCitationGroup
from taxonomy.applicator.library_merge import retain_copy
from taxonomy.applicator.proposals import ProposalBuilder
from taxonomy.db.constants import ArticleKind, ArticleType, NamingConvention, PersonType
from taxonomy.db.helpers import trimdoi
from taxonomy.db.models import (
    Article,
    BaseModel,
    CitationGroup,
    ItemFile,
    Person,
    Region,
)
from taxonomy.db.models.article import folder_validator
from taxonomy.db.models.article.api_data import expand_doi_json
from taxonomy.db.models.article.article import ArticleTag
from taxonomy.db.models.article.lint import is_valid_doi
from taxonomy.db.models.article.name_parser import get_name_parser
from taxonomy.db.models.article.pdf import PDFSource
from taxonomy.db.models.person import AuthorTag, VirtualPerson
from taxonomy.library.integration import local_path, primary, review_local_path
from taxonomy.library.integration import source as library_source
from taxonomy.library.references import (
    DownloadPolicy,
    FileRef,
    LibraryError,
    PDFReference,
)
from taxonomy.library.service import configured_catalog, configured_library

SCHEMA_VERSION = 1
CREATE_ARTICLE = "create_article"
ALLOWED_ACTIONS = {CREATE_ARTICLE}
ALLOWED_CONFIDENCES = {"high", "medium", "low"}
SUPPORTED_ARTICLE_TYPES = {
    ArticleType.JOURNAL,
    ArticleType.CHAPTER,
    ArticleType.BOOK,
    ArticleType.THESIS,
    ArticleType.WEB,
    ArticleType.MISCELLANEOUS,
    ArticleType.PART,
    ArticleType.SUPPLEMENT,
}

SCALAR_FIELDS = {
    "year",
    "title",
    "series",
    "volume",
    "issue",
    "start_page",
    "end_page",
    "url",
    "publisher",
    "pages",
    "misc_data",
    "article_number",
}
AUTHOR_FIELDS = {"family_name", "given_names", "initials", "tussenvoegsel", "suffix"}


class RecommendationError(Exception):
    pass


class OptionsLike(Protocol):
    @property
    def new_path(self) -> Path: ...

    @property
    def launcher_path(self) -> Path: ...

    @property
    def downloads_path(self) -> Path: ...


@dataclass(frozen=True, slots=True)
class Evidence:
    kind: str
    text: str


@dataclass(frozen=True, slots=True)
class PersonSpec:
    family_name: str
    given_names: str | None = None
    initials: str | None = None
    tussenvoegsel: str | None = None
    suffix: str | None = None
    person_id: int | None = None
    ref: str | None = None

    @classmethod
    def from_virtual_person(cls, person: VirtualPerson) -> PersonSpec:
        return cls(
            family_name=person.family_name,
            given_names=person.given_names,
            initials=person.initials,
            tussenvoegsel=person.tussenvoegsel,
            suffix=person.suffix,
        )

    def as_kwargs(self) -> dict[str, str | None]:
        return {
            "family_name": self.family_name,
            "given_names": self.given_names,
            "initials": self.initials,
            "tussenvoegsel": self.tussenvoegsel,
            "suffix": self.suffix,
        }


@dataclass(frozen=True, slots=True)
class FileSpec:
    source_path: str
    destination_folder: str | None
    sha256: str
    size: int
    source_root: str = "new_path"


@dataclass(frozen=True, slots=True)
class ParentSpec:
    article_id: int | None
    name: str
    ref: str | None = None

    @property
    def is_planned(self) -> bool:
        return self.article_id is None


@dataclass(frozen=True, slots=True)
class ItemFileBacking:
    item_file: Mapping[str, Any]
    start_page: int
    end_page: int
    auxiliary_ranges: tuple[tuple[int, int], ...] = ()


@dataclass(frozen=True, slots=True)
class Recommendation:
    line_number: int
    action: str
    confidence: str
    reason: str
    evidence: tuple[Evidence, ...]
    name: str
    doi: str | None
    article_type: ArticleType | None
    fields: Mapping[str, str | None]
    authors: tuple[PersonSpec, ...] | None
    serialized_tags: tuple[Any, ...] | None
    citation_group: CitationGroupSpec | None
    parent: ParentSpec | None
    file: FileSpec | None
    ref: str | None = None
    supersedes: tuple[ParentSpec, ...] = ()
    backing: ItemFileBacking | None = None
    explicit_kind: ArticleKind | None = None
    parent_sha256: str | None = None
    superseded_sha256: str | None = None


@dataclass(frozen=True, slots=True)
class PlannedAction:
    recommendation: Recommendation
    source_path: Path | None
    destination_path: Path | None
    path: str | None
    article: Article | None
    citation_group: PlannedCitationGroup | None
    parent_article: Article | None
    planned_parent_name: str | None
    kind: ArticleKind
    article_type: ArticleType
    fields: Mapping[str, str | None]
    authors: tuple[PersonSpec, ...]
    resolved_people: tuple[Person | None, ...]
    tags: tuple[ArticleTag, ...]
    crossref_journal: str | None
    already_applied: bool
    replacement_file: FileRef | None = None
    replacement_path: str | None = None
    superseded_copies: tuple[tuple[Article, FileRef], ...] = ()
    backing_item: ItemFile | None = None
    backing_digest: tuple[int, str] | None = None
    part_pdf: PDFReference | None = None


@dataclass(frozen=True, slots=True)
class RecommendationPlan:
    actions: tuple[PlannedAction, ...]
    action_counts: Counter[str]


def _required(data: Mapping[str, Any], key: str, line: int) -> Any:
    if key not in data or data[key] is None or data[key] == "":
        raise RecommendationError(f"line {line}: {key!r} is required")
    return data[key]


def _required_str(data: Mapping[str, Any], key: str, line: int) -> str:
    value = _required(data, key, line)
    if not isinstance(value, str):
        raise RecommendationError(f"line {line}: {key!r} must be a string")
    return value


def _required_int(data: Mapping[str, Any], key: str, line: int) -> int:
    value = _required(data, key, line)
    if not isinstance(value, int) or isinstance(value, bool):
        raise RecommendationError(f"line {line}: {key!r} must be an integer")
    return value


def _object(value: Any, label: str, line: int) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise RecommendationError(f"line {line}: {label} must be an object")
    return value


def _parse_type(value: Any, label: str, line: int) -> ArticleType:
    if not isinstance(value, str):
        raise RecommendationError(f"line {line}: {label} must be an ArticleType name")
    try:
        return ArticleType[value.upper()]
    except KeyError as exc:
        raise RecommendationError(
            f"line {line}: unknown ArticleType {value!r} in {label}"
        ) from exc


def _parse_evidence(value: Any, line: int) -> tuple[Evidence, ...]:
    if not isinstance(value, list) or not value:
        raise RecommendationError(f"line {line}: evidence must be a nonempty list")
    output = []
    for item in value:
        data = _object(item, "evidence item", line)
        output.append(
            Evidence(
                _required_str(data, "kind", line), _required_str(data, "text", line)
            )
        )
    return tuple(output)


def _parse_authors(value: Any, line: int) -> tuple[PersonSpec, ...]:
    if not isinstance(value, list) or not value:
        raise RecommendationError(
            f"line {line}: article.authors must be a nonempty list"
        )
    output = []
    for item in value:
        data = _object(item, "article author", line)
        author_ref = data.get("ref")
        if author_ref is not None and (
            not isinstance(author_ref, str) or not author_ref
        ):
            raise RecommendationError(
                f"line {line}: author ref must be a nonempty string"
            )
        if "person" in data:
            if set(data) - {"person", "ref"}:
                raise RecommendationError(
                    f"line {line}: an existing author accepts only person"
                )
            person_data = _object(data["person"], "article author person", line)
            if set(person_data) != {"id", "name"}:
                raise RecommendationError(
                    f"line {line}: author person accepts only id and name"
                )
            output.append(
                PersonSpec(
                    family_name=_required_str(person_data, "name", line),
                    person_id=_required_int(person_data, "id", line),
                    ref=author_ref,
                )
            )
            continue
        unknown = set(data) - AUTHOR_FIELDS - {"ref"}
        if unknown:
            raise RecommendationError(
                f"line {line}: unsupported author field(s): {', '.join(sorted(unknown))}"
            )
        kwargs: dict[str, str | None] = {}
        for field in AUTHOR_FIELDS:
            field_value = data.get(field)
            if field_value is not None and not isinstance(field_value, str):
                raise RecommendationError(
                    f"line {line}: author {field} must be a string or null"
                )
            kwargs[field] = field_value
        family_name = kwargs.pop("family_name")
        if not family_name:
            raise RecommendationError(f"line {line}: author family_name is required")
        output.append(
            PersonSpec(
                family_name=family_name,
                given_names=kwargs["given_names"],
                initials=kwargs["initials"],
                tussenvoegsel=kwargs["tussenvoegsel"],
                suffix=kwargs["suffix"],
                ref=author_ref,
            )
        )
    return tuple(output)


def _parse_citation_group(value: Any, line: int) -> CitationGroupSpec:
    try:
        return citation_group_recommendations.parse_spec(
            value, line=line, context="article.citation_group"
        )
    except citation_group_recommendations.RecommendationError as exc:
        raise RecommendationError(str(exc)) from exc


def _parse_parent(value: Any, line: int) -> ParentSpec:
    data = _object(value, "article.parent", line)
    name_value = data.get("name") or data.get("label")
    if not isinstance(name_value, str) or not name_value:
        raise RecommendationError(f"line {line}: article.parent requires name or label")
    name = name_value
    object_id = data.get("id")
    ref = data.get("ref")
    if ref is not None:
        if not isinstance(ref, str) or not ref:
            raise RecommendationError(
                f"line {line}: article.parent.ref must be a nonempty string"
            )
        if data.get("model") != "Article":
            raise RecommendationError(
                f"line {line}: article.parent ref must declare model 'Article'"
            )
        if object_id is not None:
            raise RecommendationError(
                f"line {line}: article.parent accepts exactly one of id or ref"
            )
        if set(data) - {"model", "ref", "name", "label"}:
            raise RecommendationError(f"line {line}: unsupported planned parent fields")
        return ParentSpec(None, name, ref)
    if object_id is None:
        if set(data) != {"name"}:
            raise RecommendationError(
                f"line {line}: a planned parent accepts only name"
            )
        return ParentSpec(None, name)
    if not isinstance(object_id, int) or isinstance(object_id, bool):
        raise RecommendationError(f"line {line}: article.parent.id must be an integer")
    if set(data) != {"id", "name"}:
        raise RecommendationError(
            f"line {line}: an existing parent accepts only id and name"
        )
    return ParentSpec(object_id, name)


def _order_by_parent_refs(rows: list[Recommendation]) -> list[Recommendation]:
    producers: dict[str, Recommendation] = {}
    for row in rows:
        if row.ref is None:
            continue
        if row.ref in producers:
            raise RecommendationError(
                f"line {row.line_number}: duplicate Article ref {row.ref!r}"
            )
        producers[row.ref] = row
    pending = list(rows)
    ordered: list[Recommendation] = []
    resolved: set[str] = set()
    while pending:
        ready: list[Recommendation] = []
        for row in pending:
            parent_ref = row.parent.ref if row.parent is not None else None
            if parent_ref is None or parent_ref in resolved:
                ready.append(row)
            elif parent_ref not in producers:
                raise RecommendationError(
                    f"line {row.line_number}: unknown parent Article ref {parent_ref!r}"
                )
        if not ready:
            raise RecommendationError("Article parent reference dependency cycle")
        for row in ready:
            pending.remove(row)
            ordered.append(row)
            if row.ref is not None:
                resolved.add(row.ref)
    return ordered


def _parse_file(value: Any, line: int) -> FileSpec:
    file_data = _object(value, "file", line)
    source_path = _required_str(file_data, "source_path", line)
    destination_folder = file_data.get("destination_folder")
    if destination_folder is not None:
        if not isinstance(destination_folder, str):
            raise RecommendationError(
                f"line {line}: file.destination_folder must be a string or null"
            )
        if not destination_folder.strip():
            destination_folder = None
    sha256 = _required_str(file_data, "sha256", line).lower()
    if len(sha256) != 64 or any(char not in "0123456789abcdef" for char in sha256):
        raise RecommendationError(
            f"line {line}: file.sha256 must be 64 hexadecimal characters"
        )
    size = _required_int(file_data, "size", line)
    if size <= 0:
        raise RecommendationError(f"line {line}: file.size must be positive")
    source_root = file_data.get("source_root", "new_path")
    if source_root not in {"new_path", "downloads"}:
        raise RecommendationError(
            f"line {line}: file.source_root must be 'new_path' or 'downloads'"
        )
    if set(file_data) - {
        "source_path",
        "destination_folder",
        "sha256",
        "size",
        "source_root",
    }:
        raise RecommendationError(
            f"line {line}: file accepts source_path, destination_folder, sha256, size, and source_root"
        )
    return FileSpec(source_path, destination_folder, sha256, size, source_root)


def _parse_backing(value: Any, line: int) -> ItemFileBacking:
    data = _object(value, "article.backing", line)
    target = _object(_required(data, "item_file", line), "backing.item_file", line)
    if "ref" in target:
        if (
            set(target) - {"model", "ref", "label"}
            or target.get("model") != "ItemFile"
            or not isinstance(target.get("ref"), str)
            or not target["ref"]
        ):
            raise RecommendationError(
                f"line {line}: backing requires a typed ItemFile ref"
            )
    elif set(target) != {"id", "filename"}:
        raise RecommendationError(
            f"line {line}: backing requires ItemFile id and filename guards"
        )
    else:
        _required_int(target, "id", line)
        _required_str(target, "filename", line)
    if set(data) - {"item_file", "start_page", "end_page", "auxiliary_ranges"}:
        raise RecommendationError(f"line {line}: unsupported article.backing keys")

    def page_range(value: Any) -> tuple[int, int]:
        value = _object(value, "PDF page range", line)
        if set(value) != {"start_page", "end_page"}:
            raise RecommendationError(
                f"line {line}: PDF range requires start_page and end_page"
            )
        start, end = (
            _required_int(value, key, line) for key in ("start_page", "end_page")
        )
        if start < 1 or end < start:
            raise RecommendationError(
                f"line {line}: PDF page range must be positive and ordered"
            )
        return start, end

    start, end = page_range(
        {key: _required(data, key, line) for key in ("start_page", "end_page")}
    )
    extra = data.get("auxiliary_ranges", [])
    if not isinstance(extra, list):
        raise RecommendationError(f"line {line}: auxiliary_ranges must be a list")
    ranges = tuple(page_range(value) for value in extra)
    ordered = sorted(((start, end), *ranges))
    if any(left[1] >= right[0] for left, right in pairwise(ordered)):
        raise RecommendationError(f"line {line}: PDF ranges must not overlap")
    return ItemFileBacking(target, start, end, ranges)


def _get_item_file_by_id(item_id: int) -> ItemFile:
    try:
        return ItemFile.get(ItemFile.id == item_id)
    except ItemFile.DoesNotExist as exc:
        raise RecommendationError(f"ItemFile {item_id} does not exist") from exc


def _resolve_backing_item(
    backing: ItemFileBacking,
    line: int,
    item_file_references: Mapping[str, BaseModel],
    get_item_file_by_id: Callable[[int], ItemFile],
) -> ItemFile:
    target = backing.item_file
    if "ref" in target:
        item = item_file_references.get(target["ref"])
        if not isinstance(item, ItemFile):
            raise RecommendationError(
                f"line {line}: unknown ItemFile ref {target['ref']!r}"
            )
        if target.get("label", item.filename) != item.filename:
            raise RecommendationError(f"line {line}: ItemFile ref label mismatch")
        return item
    try:
        item = get_item_file_by_id(target["id"])
    except RecommendationError as exc:
        raise RecommendationError(f"line {line}: {exc}") from exc
    if (
        item.id != target["id"]
        or item.filename != target["filename"]
        or item.is_invalid()
    ):
        raise RecommendationError(f"line {line}: ItemFile identity guard mismatch")
    return item


@contextmanager
def prepare_item_file_backings(
    recommendations: Iterable[Recommendation],
    *,
    item_file_references: Mapping[str, BaseModel],
) -> Generator[None]:
    """Prefetch and lease archive-backed volumes through planning and application."""
    by_item: dict[ItemFile, list[int]] = {}
    for row in recommendations:
        if row.backing is None:
            continue
        item = _resolve_backing_item(
            row.backing, row.line_number, item_file_references, _get_item_file_by_id
        )
        if not item.is_virtual:
            by_item.setdefault(item, []).append(row.line_number)

    by_file: dict[FileRef, list[tuple[ItemFile, list[int]]]] = {}
    for item, lines in by_item.items():
        if (reference := primary(item)) is not None:
            by_file.setdefault(reference, []).append((item, lines))
    if not by_file:
        yield
        return

    with ExitStack() as leases:
        try:
            library = leases.enter_context(configured_library())
            leases.enter_context(library.cache.locked())
        except (LibraryError, OSError, ValueError) as exc:
            raise RecommendationError(
                f"Cannot open the library for ItemFile preflight: {exc}"
            ) from exc
        errors: list[str] = []
        # Lease existing volumes before admitting new ones so admission cannot evict
        # another backing required by the same manifest.
        for reference in sorted(
            by_file, key=lambda ref: library.cache.peek(ref) is None
        ):
            try:
                leases.enter_context(
                    library.local_file(reference, policy=DownloadPolicy.ALLOW)
                )
            except (
                BotoCoreError,
                ClientError,
                LibraryError,
                OSError,
                ValueError,
            ) as exc:
                for item, lines in by_file[reference]:
                    errors.extend(
                        f"line {line}: cannot prepare ItemFile {item.id} ({item.filename}): {exc}"
                        for line in lines
                    )
        if errors:
            raise RecommendationError(
                "ItemFile backing preflight failed:\n" + "\n".join(errors)
            )
        yield


def parse_recommendation(data: dict[str, Any], line_number: int) -> Recommendation:
    version = _required_int(data, "schema_version", line_number)
    if version != SCHEMA_VERSION:
        raise RecommendationError(
            f"line {line_number}: unsupported schema_version {version}"
        )
    action = _required_str(data, "action", line_number)
    if action != CREATE_ARTICLE:
        raise RecommendationError(f"line {line_number}: unsupported action {action!r}")
    confidence = _required_str(data, "confidence", line_number)
    if confidence not in ALLOWED_CONFIDENCES:
        raise RecommendationError(
            f"line {line_number}: unsupported confidence {confidence!r}"
        )
    article = _object(_required(data, "article", line_number), "article", line_number)
    name = _required_str(article, "name", line_number)
    ref = article.get("ref")
    if ref is not None and (not isinstance(ref, str) or not ref):
        raise RecommendationError(
            f"line {line_number}: article.ref must be a nonempty string"
        )
    file = _parse_file(data["file"], line_number) if "file" in data else None
    backing = (
        _parse_backing(article["backing"], line_number)
        if "backing" in article
        else None
    )
    if backing is not None and file is not None:
        raise RecommendationError(
            f"line {line_number}: file and article.backing are mutually exclusive"
        )
    explicit_kind = None
    if "kind" in article:
        if article["kind"] not in ("no_copy", "reference", "part"):
            raise RecommendationError(
                f"line {line_number}: unsupported explicit article.kind"
            )
        explicit_kind = ArticleKind[article["kind"]]
        if file is not None or backing is not None:
            raise RecommendationError(
                f"line {line_number}: explicit article.kind conflicts with file or article.backing"
            )
    parser = get_name_parser(name)
    if errors := parser.get_errors():
        raise RecommendationError(
            f"line {line_number}: invalid Article name {name!r}: {'; '.join(errors)}"
        )
    if file is not None and not parser.extension:
        raise RecommendationError(
            f"line {line_number}: electronic Article name must have an extension"
        )
    if file is None and parser.extension:
        raise RecommendationError(
            f"line {line_number}: non-electronic Article name must not have an extension"
        )
    doi_value = article.get("doi")
    if doi_value is not None and not isinstance(doi_value, str):
        raise RecommendationError(f"line {line_number}: article.doi must be a string")
    doi = trimdoi(doi_value) if doi_value else None
    if doi is not None and not is_valid_doi(doi):
        raise RecommendationError(f"line {line_number}: invalid DOI {doi!r}")
    type_value = article.get("type")
    article_type = (
        _parse_type(type_value, "article.type", line_number)
        if type_value is not None
        else None
    )
    fields_data = article.get("fields", {})
    if not isinstance(fields_data, dict):
        raise RecommendationError(
            f"line {line_number}: article.fields must be an object"
        )
    unknown_fields = set(fields_data) - SCALAR_FIELDS
    if unknown_fields:
        raise RecommendationError(
            f"line {line_number}: unsupported Article field(s): {', '.join(sorted(unknown_fields))}"
        )
    fields: dict[str, str | None] = {}
    for field, value in fields_data.items():
        if value is not None and not isinstance(value, str):
            raise RecommendationError(
                f"line {line_number}: article.fields.{field} must be a string or null"
            )
        fields[field] = value
    if explicit_kind is ArticleKind.reference:
        try:
            url = urlsplit(fields.get("url") or "")
        except ValueError as exc:
            raise RecommendationError(
                f"line {line_number}: invalid reference URL"
            ) from exc
        if (
            article_type is not ArticleType.WEB
            or url.scheme not in {"http", "https"}
            or not url.hostname
        ):
            raise RecommendationError(
                f"line {line_number}: explicit article.kind reference requires WEB and an HTTP(S) URL"
            )
    if explicit_kind is ArticleKind.part and article_type is not ArticleType.CHAPTER:
        raise RecommendationError(
            f"line {line_number}: explicit article.kind part requires CHAPTER"
        )
    authors = (
        _parse_authors(article["authors"], line_number)
        if "authors" in article
        else None
    )
    tags_value = article.get("tags")
    if tags_value is not None and not isinstance(tags_value, list):
        raise RecommendationError(f"line {line_number}: article.tags must be a list")
    citation_group = (
        _parse_citation_group(article["citation_group"], line_number)
        if "citation_group" in article
        else None
    )
    parent = (
        _parse_parent(article["parent"], line_number) if "parent" in article else None
    )
    parent_sha256 = None
    if "parent_sha256" in article:
        parent_sha256 = _required_str(article, "parent_sha256", line_number)
        if explicit_kind is not ArticleKind.part:
            raise RecommendationError(
                f"line {line_number}: parent_sha256 requires kind part"
            )
    supersedes_data = article.get("supersedes", [])
    if not isinstance(supersedes_data, list):
        raise RecommendationError(
            f"line {line_number}: article.supersedes must be a list"
        )
    supersedes = tuple(_parse_parent(value, line_number) for value in supersedes_data)
    if any(spec.is_planned for spec in supersedes):
        raise RecommendationError(
            f"line {line_number}: supersedes requires existing ID/name guards"
        )
    digest = None
    if "superseded_sha256" in article:
        digest = _required_str(article, "superseded_sha256", line_number).lower()
        if (
            len(digest) != 64
            or any(char not in "0123456789abcdef" for char in digest)
            or file is None
            or digest == file.sha256
            or len(supersedes) != 1
            or supersedes[0].name != name
            or article_type is not ArticleType.JOURNAL
            or set(fields)
            - {"title", "year", "volume", "issue", "start_page", "end_page"}
            or not fields.get("title")
            or not fields.get("year")
            or not (fields.get("start_page") or "").isdigit()
            or not (fields.get("end_page") or "").isdigit()
        ):
            raise RecommendationError(
                f"line {line_number}: superseded_sha256 requires a distinct prior SHA256 and one same-name journal proof with explicit final metadata"
            )
    elif supersedes and (doi is None or file is None):
        raise RecommendationError(
            f"line {line_number}: supersedes requires a DOI and an electronic file"
        )
    unknown_article = set(article) - {
        "kind",
        "parent_sha256",
        "backing",
        "name",
        "doi",
        "type",
        "fields",
        "authors",
        "tags",
        "citation_group",
        "parent",
        "ref",
        "supersedes",
        "superseded_sha256",
    }
    if unknown_article:
        raise RecommendationError(
            f"line {line_number}: unsupported article key(s): {', '.join(sorted(unknown_article))}"
        )
    if doi is None and article_type is None:
        raise RecommendationError(
            f"line {line_number}: article requires a DOI or an explicit type"
        )
    allowed_top = {
        "schema_version",
        "action",
        "confidence",
        "reason",
        "evidence",
        "article",
        "file",
    }
    if unknown_top := set(data) - allowed_top:
        raise RecommendationError(
            f"line {line_number}: unsupported top-level key(s): {', '.join(sorted(unknown_top))}"
        )
    return Recommendation(
        line_number=line_number,
        action=action,
        confidence=confidence,
        reason=_required_str(data, "reason", line_number),
        evidence=_parse_evidence(data.get("evidence"), line_number),
        name=name,
        doi=doi,
        article_type=article_type,
        fields=fields,
        authors=authors,
        serialized_tags=tuple(tags_value) if tags_value is not None else None,
        citation_group=citation_group,
        parent=parent,
        file=file,
        ref=ref,
        supersedes=supersedes,
        superseded_sha256=digest,
        backing=backing,
        explicit_kind=explicit_kind,
        parent_sha256=parent_sha256,
    )


def _safe_relative_path(raw: str, *, label: str, line: int) -> Path:
    path = Path(raw)
    if (
        path.is_absolute()
        or not path.parts
        or any(part in {"", ".", ".."} for part in path.parts)
    ):
        raise RecommendationError(
            f"line {line}: {label} must be a normalized relative path"
        )
    return path


def _file_digest(path: Path) -> tuple[int, str]:
    digest = hashlib.sha256()
    size = 0
    with path.open("rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            size += len(chunk)
            digest.update(chunk)
    return size, digest.hexdigest()


def _check_file(
    path: Path, spec: FileSpec, *, expected_extension: str, line: int, label: str
) -> None:
    try:
        actual_size, digest = _file_digest(path)
        with path.open("rb") as file:
            header = file.read(1024)
    except OSError as exc:
        raise RecommendationError(
            f"line {line}: could not read {label} {path}: {exc}"
        ) from exc
    if expected_extension == "pdf" and b"%PDF-" not in header:
        raise RecommendationError(f"line {line}: {label} {path} is not a PDF")
    if actual_size != spec.size:
        raise RecommendationError(
            f"line {line}: {label} size changed: expected {spec.size}, found {actual_size}"
        )
    if digest != spec.sha256:
        raise RecommendationError(
            f"line {line}: {label} checksum changed: expected {spec.sha256}, found {digest}"
        )


def _get_article(name: str) -> Article | None:
    try:
        return Article.get(name=name)
    except Article.DoesNotExist:
        return None


def _get_article_by_id(object_id: int) -> Article:
    try:
        return Article.get(id=object_id)
    except Article.DoesNotExist as exc:
        raise RecommendationError(f"Article {object_id} does not exist") from exc


def _get_person_by_id(object_id: int) -> Person:
    try:
        return Person.get(id=object_id)
    except Person.DoesNotExist as exc:
        raise RecommendationError(f"Person {object_id} does not exist") from exc


def _articles_with_doi(doi: str) -> Iterable[Article]:
    return Article.select_valid().filter(Article.doi == doi)


def _is_catalog_folder(path: str) -> bool:
    return any(Article.select_valid().filter(Article.path == path))


def _get_citation_group(object_id: int) -> CitationGroup:
    try:
        return CitationGroup.get(id=object_id)
    except CitationGroup.DoesNotExist as exc:
        raise RecommendationError(f"CitationGroup {object_id} does not exist") from exc


def _citation_groups_named(name: str) -> Iterable[CitationGroup]:
    return CitationGroup.select().filter(CitationGroup.name == name)


def _get_region(object_id: int) -> Region:
    try:
        return Region.get(id=object_id)
    except Region.DoesNotExist as exc:
        raise RecommendationError(f"Region {object_id} does not exist") from exc


def _decode_tags(
    serialized: tuple[Any, ...], adt_type: Any, *, context: str
) -> tuple[Any, ...]:
    try:
        return tuple(adt_type.unserialize(tag) for tag in serialized)
    except Exception as exc:
        raise RecommendationError(f"{context}: invalid serialized tag: {exc}") from exc


def _person_key(
    person: Person | PersonSpec,
) -> tuple[str, str | None, str | None, str | None, str | None]:
    return (
        person.family_name,
        person.given_names,
        person.initials,
        person.tussenvoegsel,
        person.suffix,
    )


def _check_field_snapshot(article: Article, action: PlannedAction) -> None:
    expected = {
        "kind": action.kind,
        "path": action.path,
        "doi": action.recommendation.doi,
        "type": action.article_type,
        **action.fields,
    }
    mismatches = [
        f"{field}={getattr(article, field)!r} (expected {value!r})"
        for field, value in expected.items()
        if getattr(article, field) != value
    ]
    expected_cg = (
        action.citation_group.citation_group if action.citation_group else None
    )
    actual_cg_id = (
        article.citation_group.id if article.citation_group is not None else None
    )
    expected_cg_id = expected_cg.id if expected_cg is not None else None
    if actual_cg_id != expected_cg_id:
        mismatches.append(
            f"citation_group={article.citation_group!r} (expected {expected_cg!r})"
        )
    actual_parent_id = article.parent.id if article.parent is not None else None
    expected_parent_id = (
        action.parent_article.id if action.parent_article is not None else None
    )
    if actual_parent_id != expected_parent_id:
        mismatches.append(
            f"parent={article.parent!r} (expected {action.parent_article!r})"
        )
    expected_authors = tuple(
        resolved or spec
        for spec, resolved in zip(action.authors, action.resolved_people, strict=True)
    )
    if tuple(_person_key(person) for person in article.get_authors()) != tuple(
        _person_key(person) for person in expected_authors
    ):
        mismatches.append("authors differ")
    if frozenset(article.tags or ()) != frozenset(action.tags):
        mismatches.append("tags differ")
    if mismatches:
        raise RecommendationError(
            f"line {action.recommendation.line_number}: existing Article {article.name!r} conflicts with recommendation: {'; '.join(mismatches)}"
        )


def _chapter_pdf(
    parent: Article, sha256: str | None, tags: tuple[ArticleTag, ...], line: int
) -> PDFReference | None:
    locations = [tag for tag in tags if isinstance(tag, ArticleTag.PartLocation)]
    if any(isinstance(tag, ArticleTag.ItemFile) for tag in tags):
        raise RecommendationError(f"line {line}: chapter part conflicts with ItemFile")
    if not parent.has_pdf() and not locations and sha256 is None:
        return None
    if len(locations) != 1 or locations[0].parent != parent:
        raise RecommendationError(
            f"line {line}: expected one PartLocation for the parent PDF"
        )
    location = locations[0]
    parent_pdf = parent.get_pdf_reference()
    if not isinstance(parent_pdf, PDFReference) or parent_pdf.file.sha256 != sha256:
        raise RecommendationError(f"line {line}: missing or changed parent PDF")
    try:
        selection = parent_pdf.select(location.start_page, location.end_page)
        library_source(selection).validate()
    except (ValueError, OSError, LibraryError) as exc:
        raise RecommendationError(
            f"line {line}: invalid PartLocation page range: {exc}"
        ) from exc
    return selection


def build_plan(
    recommendations: Iterable[Recommendation],
    *,
    options: OptionsLike | None = None,
    get_article: Callable[[str], Article | None] = _get_article,
    get_article_by_id: Callable[[int], Article] = _get_article_by_id,
    get_person_by_id: Callable[[int], Person] = _get_person_by_id,
    articles_with_doi: Callable[[str], Iterable[Article]] = _articles_with_doi,
    is_catalog_folder: Callable[[str], bool] = _is_catalog_folder,
    get_citation_group: Callable[[int], CitationGroup] = _get_citation_group,
    citation_groups_named: Callable[
        [str], Iterable[CitationGroup]
    ] = _citation_groups_named,
    get_region: Callable[[int], Region] = _get_region,
    expand_doi: Callable[[str], Mapping[str, Any]] = expand_doi_json,
    item_file_references: Mapping[str, BaseModel] | None = None,
    item_file_paths: Mapping[str, Path] | None = None,
    get_item_file_by_id: Callable[[int], ItemFile] = _get_item_file_by_id,
    item_file_volume_additions: Mapping[int, set[str]] | None = None,
    initial_citation_groups: Iterable[PlannedCitationGroup] = (),
) -> RecommendationPlan:
    resolved_options: OptionsLike = options or config.get_options()
    rows = _order_by_parent_refs(list(recommendations))
    actions: list[PlannedAction] = []
    seen_names: set[str] = set()
    seen_refs: set[str] = set()
    seen_dois: set[str] = set()
    seen_sources: set[Path] = set()
    seen_superseded_ids: set[int] = set()
    backing_digests: dict[Path, tuple[int, str]] = {}
    planned_new_citation_groups = {
        planned.spec.name: planned
        for planned in initial_citation_groups
        if planned.citation_group is None
    }
    planned_actions_by_name: dict[str, PlannedAction] = {}
    planned_actions_by_ref: dict[str, PlannedAction] = {}
    for recommendation in rows:
        line = recommendation.line_number
        if recommendation.name in seen_names:
            raise RecommendationError(
                f"line {line}: duplicate create_article name {recommendation.name!r}"
            )
        seen_names.add(recommendation.name)
        if recommendation.ref is not None:
            if recommendation.ref in seen_refs:
                raise RecommendationError(
                    f"line {line}: duplicate Article ref {recommendation.ref!r}"
                )
            seen_refs.add(recommendation.ref)
        if recommendation.doi is not None:
            if recommendation.doi in seen_dois:
                raise RecommendationError(
                    f"line {line}: duplicate create_article DOI {recommendation.doi!r}"
                )
            seen_dois.add(recommendation.doi)
        source: Path | None = None
        destination: Path | None = None
        file = recommendation.file
        if file is not None:
            source_rel = _safe_relative_path(
                file.source_path, label="file.source_path", line=line
            )
            source_root = (
                resolved_options.new_path
                if file.source_root == "new_path"
                else resolved_options.downloads_path
            )
            source = source_root / source_rel
            resolved_source_root = source_root.resolve()
            if not source.resolve(strict=False).is_relative_to(resolved_source_root):
                raise RecommendationError(
                    f"line {line}: staged file resolves outside "
                    f"{file.source_root}: {source}"
                )
            resolved_source = source.resolve(strict=False)
            if resolved_source in seen_sources:
                raise RecommendationError(
                    f"line {line}: staged file is used by more than one recommendation: {source}"
                )
            seen_sources.add(resolved_source)
            if source.is_symlink():
                raise RecommendationError(
                    f"line {line}: staged file may not be a symlink"
                )

        raw: Mapping[str, Any] = {}
        if recommendation.doi is not None and recommendation.superseded_sha256 is None:
            raw = expand_doi(recommendation.doi)
            if not raw and not (
                recommendation.article_type is not None
                and recommendation.authors
                and recommendation.fields.get("title")
                and recommendation.fields.get("year")
            ):
                raise RecommendationError(
                    f"line {line}: CrossRef returned no metadata for DOI {recommendation.doi}; "
                    "provide explicit article.type, authors, title, and year"
                )
        raw_type = raw.get("type")
        article_type = recommendation.article_type or (
            raw_type if isinstance(raw_type, ArticleType) else None
        )
        if article_type is None or article_type is ArticleType.ERROR:
            raise RecommendationError(
                f"line {line}: DOI metadata did not yield a usable Article type; set article.type"
            )
        if article_type not in SUPPORTED_ARTICLE_TYPES:
            raise RecommendationError(
                f"line {line}: create_article does not support {article_type.name}"
            )
        extension = get_name_parser(recommendation.name).extension
        if (
            recommendation.file is not None
            and extension != "pdf"
            and article_type is not ArticleType.SUPPLEMENT
        ):
            raise RecommendationError(
                f"line {line}: only SUPPLEMENT Articles may use non-PDF files"
            )
        kind = recommendation.explicit_kind or (
            ArticleKind.electronic
            if recommendation.file is not None
            else (
                ArticleKind.reference
                if recommendation.backing is not None
                else ArticleKind.no_copy
            )
        )
        if kind is ArticleKind.no_copy:
            if article_type is ArticleType.SUPPLEMENT:
                raise RecommendationError(f"line {line}: SUPPLEMENT requires a file")
            if (
                article_type is not ArticleType.BOOK
                and recommendation.explicit_kind is None
            ):
                raise RecommendationError(
                    f"line {line}: missing file or explicit article.kind='no_copy'"
                )
        if article_type in {
            ArticleType.CHAPTER,
            ArticleType.PART,
            ArticleType.SUPPLEMENT,
        }:
            if recommendation.parent is None:
                raise RecommendationError(
                    f"line {line}: {article_type.name} Article requires article.parent"
                )
            if recommendation.citation_group is not None:
                raise RecommendationError(
                    f"line {line}: {article_type.name} Article inherits its CitationGroup from its parent"
                )
        elif recommendation.parent is not None:
            raise RecommendationError(
                f"line {line}: article.parent is supported only for CHAPTER, PART, and SUPPLEMENT"
            )
        fields = {
            field: value
            for field, value in raw.items()
            if field in SCALAR_FIELDS and (value is None or isinstance(value, str))
        }
        fields.update(recommendation.fields)
        raw_authors = raw.get("author_tags")
        if recommendation.authors is not None:
            authors = recommendation.authors
        elif isinstance(raw_authors, list) and all(
            isinstance(author, VirtualPerson) for author in raw_authors
        ):
            authors = tuple(
                PersonSpec.from_virtual_person(author) for author in raw_authors
            )
        else:
            authors = ()
        resolved_people: list[Person | None] = []
        for author in authors:
            if author.ref is not None:
                if author.ref in seen_refs:
                    raise RecommendationError(
                        f"line {line}: duplicate Article or author ref {author.ref!r}"
                    )
                seen_refs.add(author.ref)
            if author.person_id is None:
                resolved_people.append(None)
                continue
            person = get_person_by_id(author.person_id)
            if (
                person.id != author.person_id
                or person.family_name != author.family_name
                or person.is_invalid()
            ):
                raise RecommendationError(
                    f"line {line}: Person {author.person_id} is not valid with "
                    f"family name {author.family_name!r}"
                )
            resolved_people.append(person)
        if recommendation.serialized_tags is not None:
            tags = _decode_tags(
                recommendation.serialized_tags,
                ArticleTag,
                context=f"line {line} article.tags",
            )
        else:
            raw_tags = raw.get("tags", ())
            tags = tuple(raw_tags) if isinstance(raw_tags, list) else ()
            if not all(isinstance(tag, ArticleTag) for tag in tags):
                raise RecommendationError(
                    f"line {line}: DOI expansion returned invalid Article tags"
                )
        tag_set = set(tags)
        if recommendation.doi is not None and recommendation.doi.startswith("10.2307/"):
            jstor_id = recommendation.doi.removeprefix("10.2307/")
            if jstor_id.isnumeric():
                tag_set.add(ArticleTag.JSTOR(jstor_id))
        tags = tuple(sorted(tag_set))

        planned_cg: PlannedCitationGroup | None = None
        if spec := recommendation.citation_group:
            try:
                planned_cg = citation_group_recommendations.plan_citation_group(
                    spec,
                    line=line,
                    planned_new=planned_new_citation_groups,
                    get_citation_group=get_citation_group,
                    citation_groups_named=citation_groups_named,
                    get_region=get_region,
                )
            except citation_group_recommendations.RecommendationError as exc:
                raise RecommendationError(str(exc)) from exc
        if (
            article_type in {ArticleType.JOURNAL, ArticleType.THESIS}
            and planned_cg is None
        ):
            raise RecommendationError(
                f"line {line}: {article_type.name} Article requires article.citation_group"
            )
        if planned_cg is not None:
            cg_type = (
                planned_cg.citation_group.type
                if planned_cg.citation_group
                else planned_cg.spec.article_type
            )
            if (
                article_type in {
                    ArticleType.JOURNAL,
                    ArticleType.BOOK,
                    ArticleType.THESIS,
                }
                and cg_type is not article_type
            ):
                raise RecommendationError(
                    f"line {line}: CitationGroup type {cg_type!r} does not match Article type {article_type.name}"
                )

        parent_article: Article | None = None
        planned_parent_name: str | None = None
        if parent_spec := recommendation.parent:
            if parent_spec.article_id is not None:
                parent_article = get_article_by_id(parent_spec.article_id)
                if (
                    parent_article.id != parent_spec.article_id
                    or parent_article.name != parent_spec.name
                    or parent_article.is_invalid()
                ):
                    raise RecommendationError(
                        f"line {line}: parent Article {parent_spec.article_id} is not valid with name {parent_spec.name!r}"
                    )
                parent_type = parent_article.type
            else:
                earlier_action = (
                    planned_actions_by_ref.get(parent_spec.ref)
                    if parent_spec.ref is not None
                    else planned_actions_by_name.get(parent_spec.name)
                )
                if earlier_action is None:
                    identity = (
                        f"ref {parent_spec.ref!r}"
                        if parent_spec.ref is not None
                        else repr(parent_spec.name)
                    )
                    raise RecommendationError(
                        f"line {line}: planned parent {identity} must be an earlier create_article recommendation or a declared Article ref"
                    )
                parent_article = earlier_action.article
                parent_type = earlier_action.article_type
                planned_parent_name = parent_spec.name
            if (
                article_type in {ArticleType.CHAPTER, ArticleType.PART}
                and parent_type is not ArticleType.BOOK
            ):
                raise RecommendationError(
                    f"line {line}: {article_type.name} parent must be a BOOK Article"
                )

        existing = get_article(recommendation.name)
        part_pdf = None
        if kind is ArticleKind.part:
            if parent_article is None:
                raise RecommendationError(
                    f"line {line}: part requires an existing parent"
                )
            part_pdf = _chapter_pdf(
                parent_article, recommendation.parent_sha256, tags, line
            )
            # Bind the selection once. Retaining the relative tag would duplicate it.
            tags = tuple(t for t in tags if not isinstance(t, ArticleTag.PartLocation))
            if existing is not None:
                current_pdf = existing.get_pdf_reference()
                if current_pdf is not None and (
                    part_pdf is None or current_pdf.cache_key() != part_pdf.cache_key()
                ):
                    raise RecommendationError(
                        f"line {line}: existing chapter PDF differs"
                    )
        backing_item: ItemFile | None = None
        backing_digest: tuple[int, str] | None = None
        if backing := recommendation.backing:
            item = _resolve_backing_item(
                backing, line, item_file_references or {}, get_item_file_by_id
            )
            path = (item_file_paths or {}).get(backing.item_file.get("ref", ""))
            if any(
                isinstance(tag, (ArticleTag.ItemFile, ArticleTag.AuxiliaryPageRange))
                for tag in tags
            ):
                raise RecommendationError(
                    f"line {line}: specify ItemFile ranges only through article.backing"
                )
            try:
                with (
                    nullcontext(path) if path is not None else review_local_path(item)
                ) as backing_path:
                    PDFSource(
                        backing_path,
                        backing.start_page,
                        backing.end_page,
                        backing.auxiliary_ranges,
                    ).validate()
                    if backing_path not in backing_digests:
                        backing_digests[backing_path] = _file_digest(backing_path)
                    backing_digest = backing_digests[backing_path]
            except (OSError, ValueError, RuntimeError, LibraryError) as exc:
                raise RecommendationError(
                    f"line {line}: invalid ItemFile backing: {exc}"
                ) from exc
            if (
                planned_cg is not None
                and planned_cg.spec.name != item.citation_group.name
            ):
                raise RecommendationError(
                    f"line {line}: CitationGroup mismatch with ItemFile"
                )
            added_volumes = (item_file_volume_additions or {}).get(item.id, set())
            if fields.get("series") != item.series or (
                (volume := fields.get("volume")) is not None
                and volume not in item.get_allowed_volumes()
                and volume not in added_volumes
            ):
                raise RecommendationError(
                    f"line {line}: series or volume mismatch with ItemFile"
                )
            if (
                fields.get("issue") is not None
                and item.issue is not None
                and fields["issue"] != item.issue
            ):
                raise RecommendationError(f"line {line}: issue mismatch with ItemFile")
            backing_item = item
            tags = (
                *tags,
                ArticleTag.ItemFile(item, backing.start_page, backing.end_page),
                *(
                    ArticleTag.AuxiliaryPageRange(start, end)
                    for start, end in backing.auxiliary_ranges
                ),
            )

        replacement_file = None
        superseded_copies = []
        for superseded_spec in recommendation.supersedes:
            assert superseded_spec.article_id is not None
            old = get_article_by_id(superseded_spec.article_id)
            if old.id in seen_superseded_ids:
                raise RecommendationError(
                    f"line {line}: Article {old.id} is superseded more than once"
                )
            seen_superseded_ids.add(old.id)
            if old.name != superseded_spec.name or (
                recommendation.superseded_sha256 is None
                and old.doi != recommendation.doi
            ):
                raise RecommendationError(
                    f"line {line}: superseded Article {old.id} name/DOI guard mismatch"
                )
            if old.type is not article_type or not (
                (old.kind is ArticleKind.electronic and old.parent == parent_article)
                or (
                    old.kind in (ArticleKind.alternative_version, ArticleKind.redirect)
                    and existing is not None
                    and old.parent == existing
                )
            ):
                raise RecommendationError(
                    f"line {line}: superseded Article {old.id} has a conflicting kind, type or parent"
                )
            prior_file = primary(old)
            if prior_file is None:
                raise RecommendationError(
                    f"line {line}: superseded Article {old.id} has no managed file"
                )
            if recommendation.superseded_sha256 is not None:
                if (existing is not None and existing != old) or not _matches_proof(
                    old, prior_file, recommendation
                ):
                    raise RecommendationError(
                        f"line {line}: superseded Article {old.id} proof guard mismatch"
                    )
                if (
                    not resolved_people
                    or old.get_authors() != resolved_people
                    or planned_cg is None
                    or old.citation_group != planned_cg.citation_group
                ):
                    raise RecommendationError(
                        f"line {line}: superseded Article {old.id} author or journal mismatch"
                    )
            if existing is None or old == existing:
                existing = old
                replacement_file = prior_file
            else:
                superseded_copies.append((old, prior_file))
        explicit_path = file.destination_folder if file is not None else None
        article_path = explicit_path
        if file is not None or backing_item is not None or part_pdf is not None:
            if explicit_path is None:
                if existing is not None:
                    # The inferred path is a creation default. Retries use the
                    # stored path even if the validator now suggests another one.
                    article_path = existing.path
                else:
                    candidate = Article.virtual(
                        name=recommendation.name,
                        title=fields.get("title"),
                        citation_group=(
                            planned_cg.citation_group if planned_cg else None
                        ),
                    )
                    findings = folder_validator.get_validator().validate(
                        candidate, path=()
                    )
                    suggestions = folder_validator.suggested_folders(findings)
                    if len(suggestions) == 1:
                        article_path = "/".join(suggestions[0])
            folder_rel = (
                _safe_relative_path(article_path, label="Article folder", line=line)
                if article_path
                else Path()
            )
            if explicit_path is not None and not is_catalog_folder(explicit_path):
                raise RecommendationError(
                    f"line {line}: destination is not an existing catalog folder: {explicit_path!r}"
                )
            library_root = resolved_options.launcher_path
            destination_dir = library_root / folder_rel
            if not destination_dir.resolve().is_relative_to(library_root.resolve()):
                raise RecommendationError(
                    f"line {line}: destination folder resolves outside launcher_path: {destination_dir}"
                )
            launcher_name = (
                existing.name
                if replacement_file is not None and existing is not None
                else recommendation.name
            )
            destination = destination_dir / (launcher_name + ".taxonomy")
            if destination.is_symlink():
                raise RecommendationError(
                    f"line {line}: destination may not be a symlink"
                )
        if recommendation.doi is not None:
            collisions = [
                article
                for article in articles_with_doi(recommendation.doi)
                if existing is None or article.id != existing.id
                if article.id not in {old.id for old, _ in superseded_copies}
            ]
            if collisions:
                raise RecommendationError(
                    f"line {line}: DOI {recommendation.doi} is already used by {collisions[0]}"
                )
        action = PlannedAction(
            recommendation=recommendation,
            source_path=source,
            destination_path=destination,
            path=article_path,
            article=existing,
            citation_group=planned_cg,
            parent_article=parent_article,
            planned_parent_name=planned_parent_name,
            kind=kind,
            article_type=article_type,
            fields=fields,
            authors=authors,
            resolved_people=tuple(resolved_people),
            tags=tags,
            crossref_journal=(
                raw.get("journal") if isinstance(raw.get("journal"), str) else None
            ),
            already_applied=False,
            replacement_file=replacement_file,
            replacement_path=(
                existing.path
                if replacement_file is not None and existing is not None
                else None
            ),
            superseded_copies=tuple(superseded_copies),
            backing_item=backing_item,
            backing_digest=backing_digest,
            part_pdf=part_pdf,
        )
        if existing is not None and replacement_file is None:
            _check_field_snapshot(existing, action)
        if recommendation.file is None:
            if existing is not None:
                action = replace(action, already_applied=True)
        else:
            assert source is not None and destination is not None
            managed = primary(existing) if existing is not None else None
            matching_file = managed is not None and (
                managed.sha256,
                managed.size_bytes,
            ) == (recommendation.file.sha256, recommendation.file.size)
            if managed is not None and replacement_file is None:
                if not matching_file:
                    raise RecommendationError(
                        f"line {line}: existing preferred file differs"
                    )
                action = replace(action, already_applied=True)
            if source.exists():
                _check_file(
                    source,
                    recommendation.file,
                    expected_extension=extension,
                    line=line,
                    label="staged file",
                )
            elif not matching_file:
                raise RecommendationError(
                    f"line {line}: staged file does not exist: {source}"
                )
        actions.append(action)
        planned_actions_by_name[recommendation.name] = action
        if recommendation.ref is not None:
            planned_actions_by_ref[recommendation.ref] = action
    return RecommendationPlan(
        tuple(actions), Counter(action.recommendation.action for action in actions)
    )


def print_review_table(rows: Iterable[Recommendation]) -> None:
    for row in rows:
        cg = row.citation_group.name if row.citation_group else "-"
        parent = row.parent.name if row.parent else "-"
        destination = row.file.destination_folder if row.file else None
        if destination is None:
            destination = "infer" if row.file or row.backing else "-"
        print(
            f"line={row.line_number} action={row.action} confidence={row.confidence} ref={row.ref!r} name={row.name!r} doi={row.doi!r} citation_group={cg!r} parent={parent!r} destination={destination!r}"
        )
        generic_recommendations._print_review_detail(
            "article type",
            "None" if row.article_type is None else row.article_type.name,
        )
        if row.parent_sha256 is not None:
            generic_recommendations._print_review_detail(
                "parent PDF SHA256", row.parent_sha256
            )
        if row.explicit_kind is not None:
            generic_recommendations._print_review_detail(
                "article kind", row.explicit_kind.name
            )
        for field_name, value in row.fields.items():
            generic_recommendations._print_review_detail(
                "field", f"{field_name}={value!r}"
            )
        if row.authors is not None:
            for index, author in enumerate(row.authors, start=1):
                if author.person_id is not None:
                    author_fields = (
                        f"Person:{author.person_id} family_name={author.family_name!r}"
                    )
                else:
                    author_fields = ", ".join(
                        f"{name}={value!r}"
                        for name, value in author.as_kwargs().items()
                        if value is not None
                    )
                if author.ref is not None:
                    author_fields += f" ref={author.ref!r}"
                generic_recommendations._print_review_detail(
                    f"author {index}", author_fields
                )
        if row.serialized_tags is not None:
            for tag in row.serialized_tags:
                generic_recommendations._print_review_detail(
                    "tag",
                    generic_recommendations._format_serialized_tag(Article.tags, tag),
                )
        if row.citation_group is not None:
            generic_recommendations._print_review_detail(
                "citation group", repr(row.citation_group)
            )
        if row.parent is not None:
            generic_recommendations._print_review_detail("parent", repr(row.parent))
        if row.superseded_sha256 is not None:
            generic_recommendations._print_review_detail(
                "proof SHA256", row.superseded_sha256
            )
        for spec in row.supersedes:
            generic_recommendations._print_review_detail("supersedes", repr(spec))
        if row.file is not None:
            generic_recommendations._print_review_detail("file", repr(row.file))
        if row.backing is not None:
            generic_recommendations._print_review_detail(
                "ItemFile backing", repr(row.backing)
            )


def _matches_proof(article: Article, current: FileRef, row: Recommendation) -> bool:
    assert row.file is not None
    if article.title != row.fields["title"] or article.year != row.fields["year"]:
        return False
    # A failed attempt can have promoted the PDF before updating the citation.
    promoted = current.sha256 == row.file.sha256
    if any(
        getattr(article, key) not in (None, row.fields[key])
        for key in ("volume", "issue", "end_page")
        if key in row.fields
    ):
        return False
    if article.doi is None and article.start_page == "in press":
        return promoted or current.sha256 == row.superseded_sha256
    return (
        promoted
        and article.doi == row.doi
        and all(getattr(article, field) == value for field, value in row.fields.items())
    )


def _replacement_fields(
    action: PlannedAction, article: Article, tags: tuple[ArticleTag, ...]
) -> dict[str, Any]:
    fields: dict[str, Any] = dict(action.fields)
    if action.recommendation.superseded_sha256 is not None:
        fields["doi"] = action.recommendation.doi
    retained = set(article.tags or ())
    final_start = fields.get("start_page")
    if (final_start and final_start != "in press") or fields.get("article_number"):
        retained = {tag for tag in retained if not isinstance(tag, ArticleTag.InPress)}
        if "start_page" not in fields and article.start_page == "in press":
            fields["start_page"] = None
    fields["tags"] = tuple(sorted(retained | set(tags)))
    return fields


def _project_superseded_copies(
    action: PlannedAction, article: Article, builder: ProposalBuilder, *, context: str
) -> None:
    for old, _ in action.superseded_copies:
        alias = builder.copy(old, context=context)
        alias.kind = ArticleKind.redirect
        alias.parent = article
        alias.path = None


def add_virtual_models(
    plan: RecommendationPlan,
    builder: ProposalBuilder,
    *,
    new_citation_groups: dict[str, CitationGroup] | None = None,
) -> Mapping[str, BaseModel]:
    now = datetime.datetime.now(tz=datetime.UTC)
    if new_citation_groups is None:
        new_citation_groups = {}
    planned_articles: dict[str, Article] = {}
    references: dict[str, BaseModel] = {}
    for action in plan.actions:
        context = f"line {action.recommendation.line_number} create_article"
        if action.article is not None and action.replacement_file is None:
            article = builder.copy(action.article, context=context)
            planned_articles[action.recommendation.name] = article
            if action.recommendation.ref is not None:
                # Retry guards compare these references to persisted field values.
                # Keep their identity; builder.build() remaps the final proposal.
                references[action.recommendation.ref] = action.article
            if any(spec.ref is not None for spec in action.authors):
                for spec, person in zip(
                    action.authors, action.article.get_authors(), strict=True
                ):
                    if spec.ref is not None:
                        builder.copy(person, context=context)
                        references[spec.ref] = person
            _project_superseded_copies(action, article, builder, context=context)
            continue
        cg: CitationGroup | None = None
        if action.citation_group is not None:
            cg = citation_group_recommendations.add_virtual_model(
                action.citation_group,
                builder,
                context=context,
                new_citation_groups=new_citation_groups,
            )
        virtual_people = [
            (
                builder.copy(resolved, context=context)
                if resolved is not None
                else builder.create(
                    Person,
                    context=context,
                    family_name=person.family_name,
                    given_names=person.given_names,
                    initials=person.initials,
                    tussenvoegsel=person.tussenvoegsel,
                    suffix=person.suffix,
                    type=PersonType.unchecked,
                    naming_convention=NamingConvention.unspecified,
                )
            )
            for person, resolved in zip(
                action.authors, action.resolved_people, strict=True
            )
        ]
        for spec, person in zip(action.authors, virtual_people, strict=True):
            if spec.ref is not None:
                references[spec.ref] = person
        parent: Article | None = None
        if action.planned_parent_name is not None:
            parent = planned_articles[action.planned_parent_name]
        elif action.parent_article is not None:
            parent = builder.copy(action.parent_article, context=context)
        author_tags = tuple(
            AuthorTag.Author(person=person) for person in virtual_people
        )
        if action.article is None:
            article = builder.create(
                Article,
                context=context,
                name=action.recommendation.name,
                kind=action.kind,
                path=action.path,
                doi=action.recommendation.doi,
                type=action.article_type,
                citation_group=cg,
                parent=parent,
                author_tags=author_tags,
                tags=action.tags,
                _location="None",
                misc_data="None",
                addmonth=str(now.month),
                addday=str(now.day),
                addyear=str(now.year),
            )
            fields: Mapping[str, Any] = action.fields
        else:
            article = builder.copy(action.article, context=context)
            article.path = action.path
            article.citation_group = cg
            if author_tags:
                article.author_tags = author_tags  # type: ignore[assignment]
            fields = _replacement_fields(action, article, action.tags)
        article._virtual_source_path = action.source_path
        if action.part_pdf is not None:
            article._virtual_pdf_backing = action.part_pdf
        for field, value in fields.items():
            setattr(article, field, value)
        planned_articles[action.recommendation.name] = article
        if action.recommendation.ref is not None:
            references[action.recommendation.ref] = action.article or article
        _project_superseded_copies(action, article, builder, context=context)
    return references


def _create_article(name: str, values: Mapping[str, Any]) -> Article:
    return Article.make(name, **values)


def _run_auxiliary(article: Article, *, add_history: bool) -> None:
    if article.has_pdf():
        article.store_pdf_content()
        article.index_pdf_for_search()
    if add_history:
        article.add_to_history()
        article.add_to_history("name")


def _add_article_history(article: Article) -> None:
    article.add_to_history()
    article.add_to_history("name")


def _retain_superseded_copies(action: PlannedAction, article: Article) -> None:
    if not action.superseded_copies:
        return
    file = action.recommendation.file
    assert file is not None
    with configured_catalog(writable=True) as catalog, catalog.transaction():
        preferred = catalog.primary("article", article.id)
        if preferred is None or (preferred.sha256, preferred.size_bytes) != (
            file.sha256,
            file.size,
        ):
            raise RecommendationError(
                "Preferred final PDF changed before retaining earlier copies"
            )
        for old, expected in action.superseded_copies:
            old.load()
            if (
                old.doi != article.doi
                or old.type is not article.type
                or not (
                    (
                        old.kind is ArticleKind.electronic
                        and old.parent == article.parent
                    )
                    or (
                        old.kind in (
                            ArticleKind.alternative_version,
                            ArticleKind.redirect,
                        )
                        and old.parent == article
                    )
                )
            ):
                raise RecommendationError(
                    f"Superseded Article {old.id} changed after planning"
                )
            current = catalog.primary("article", old.id)
            if current is None or current.identity() != expected.identity():
                raise RecommendationError(
                    f"Superseded Article {old.id} file changed after planning"
                )
            if not old.isredirect():
                retain_copy(catalog, old, article, reason=action.recommendation.reason)
    for old, _ in action.superseded_copies:
        old.load()


def execute_plan(
    plan: RecommendationPlan,
    *,
    apply: bool,
    create_citation_group: Callable[
        [PlannedCitationGroup], CitationGroup
    ] = citation_group_recommendations.create_citation_group,
    get_or_create_person: Callable[..., Person] = Person.get_or_create_unchecked,
    create_article: Callable[[str, Mapping[str, Any]], Article] = _create_article,
    run_auxiliary: Callable[..., None] = _run_auxiliary,
    add_article_history: Callable[[Article], None] = _add_article_history,
    created_citation_groups: dict[str, CitationGroup] | None = None,
    replacements: Mapping[int, BaseModel] | None = None,
) -> Mapping[str, BaseModel]:
    if created_citation_groups is None:
        created_citation_groups = {}
    resolved_articles: dict[str, Article] = {}
    backing_digests: dict[Path, tuple[int, str]] = {}
    for action in plan.actions:
        status = (
            "ALREADY_APPLIED"
            if action.already_applied
            else (
                "APPLY"
                if apply
                else ("WOULD_REPLACE" if action.replacement_file else "WOULD_CREATE")
            )
        )
        cg_name = action.citation_group.spec.name if action.citation_group else None
        parent_name = (
            action.recommendation.parent.name if action.recommendation.parent else None
        )
        file = action.recommendation.file
        print(
            f"{status} action=create_article name={action.recommendation.name!r} "
            f"doi={action.recommendation.doi!r} type={action.article_type.name} "
            f"kind={action.kind.name} citation_group={cg_name!r} "
            f"parent={parent_name!r} source={str(action.source_path) if action.source_path else None!r} "
            f"destination={str(action.destination_path) if action.destination_path else None!r} "
            f"sha256={file.sha256 if file else None}"
        )
        if action.crossref_journal is not None:
            print(f"  CrossRef journal: {action.crossref_journal}")
        if action.replacement_file is not None and action.article is not None:
            print(
                f"  Update Article {action.article.id} {action.article.name!r}; retain its previous PDF as a secondary file"
            )
        for old, _ in action.superseded_copies:
            print(
                f"  Redirect Article {old.id} {old.name!r}; retain its PDF as a secondary file"
            )
        if not apply:
            continue
        tags = generic_recommendations._replace_created_models(
            action.tags, replacements or {}
        )
        if action.backing_item is not None:
            item = generic_recommendations._replace_created_models(
                action.backing_item, replacements or {}
            )
            if item.is_virtual and item._clirm_virtual_origin is None:
                raise RecommendationError(
                    "ItemFile backing must be installed before creating its Article"
                )
            with local_path(item, use=False) as path:
                if path not in backing_digests:
                    backing_digests[path] = _file_digest(path)
                if backing_digests[path] != action.backing_digest:
                    raise RecommendationError("ItemFile backing changed after planning")
        cg = action.citation_group.citation_group if action.citation_group else None
        if action.citation_group is not None and cg is None:
            cg = created_citation_groups.get(action.citation_group.spec.name)
            if cg is None:
                cg = create_citation_group(action.citation_group)
                created_citation_groups[action.citation_group.spec.name] = cg
        parent = action.parent_article
        if action.planned_parent_name is not None:
            parent = resolved_articles[action.planned_parent_name]
        article = action.article
        people = []
        if article is None or action.replacement_file is not None:
            prior_authors = (
                {_person_key(person): person for person in article.get_authors()}
                if article is not None
                else {}
            )
            people = [
                (
                    resolved
                    if resolved is not None
                    else prior_authors.get(_person_key(person))
                    or get_or_create_person(**person.as_kwargs())
                )
                for person, resolved in zip(
                    action.authors, action.resolved_people, strict=True
                )
            ]
            values: dict[str, Any] = {
                "kind": action.kind,
                "path": action.path,
                "doi": action.recommendation.doi,
                "type": action.article_type,
                "citation_group": cg,
                "parent": parent,
                "author_tags": tuple(
                    AuthorTag.Author(person=person) for person in people
                ),
                "tags": tags,
                **action.fields,
            }
            if article is None:
                article = create_article(action.recommendation.name, values)
        resolved_articles[action.recommendation.name] = article
        if file is None:
            from taxonomy.library.integration import bind_article

            if action.part_pdf is not None and not article.is_virtual:
                with configured_catalog(writable=True) as catalog:
                    catalog.bind(
                        article.id, action.part_pdf, action.recommendation.reason
                    )
            bind_article(article)
            if action.backing_item is not None or action.part_pdf is not None:
                run_auxiliary(article, add_history=True)
            elif action.article is None:
                add_article_history(article)
            continue
        assert action.source_path is not None and action.destination_path is not None
        current = primary(article)
        expected_content = (file.sha256, file.size)
        if action.replacement_file is not None:
            if not article.is_virtual:
                article.load()
            if action.recommendation.superseded_sha256 is not None:
                matches = (
                    current is not None
                    and _matches_proof(article, current, action.recommendation)
                    and article.get_authors() == people
                    and article.citation_group == cg
                )
            else:
                matches = article.doi == action.recommendation.doi
            if (
                article.kind is not ArticleKind.electronic
                or not matches
                or article.type is not action.article_type
                or article.parent != parent
                or article.path not in (action.replacement_path, action.path)
                or article.name != action.destination_path.name.removesuffix(
                    ".taxonomy"
                )
            ):
                raise RecommendationError(
                    "Article changed after PDF replacement was planned"
                )
            if (
                current is None
                or (current.sha256, current.size_bytes) != expected_content
            ):
                if (
                    current is None
                    or current.identity() != action.replacement_file.identity()
                ):
                    raise RecommendationError(
                        "Preferred file changed after PDF replacement was planned"
                    )
                article.promote_file(
                    action.source_path,
                    reason=action.recommendation.reason,
                    expected=current.file_id,
                    expected_content=expected_content,
                )
            else:
                article.write_launcher()
            if article.path != action.path:
                article.change_folder(
                    folder=action.path.split("/") if action.path else None
                )
            article.citation_group = cg
            if people:
                article.author_tags = tuple(  # type: ignore[assignment]
                    AuthorTag.Author(person=person) for person in people
                )
            for field, value in _replacement_fields(action, article, tags).items():
                setattr(article, field, value)
        elif current is None:
            article.promote_file(action.source_path, reason="Reviewed Article intake")
        elif (current.sha256, current.size_bytes) != expected_content:
            raise RecommendationError(
                "Preferred file changed since Article intake planning"
            )
        run_auxiliary(article, add_history=True)
        _retain_superseded_copies(action, article)
    mode = "Applied" if apply else "Dry run"
    print(f"{mode}: {len(plan.actions)} create_article recommendation(s).")
    if not apply:
        print("No database or filesystem changes made. Pass --apply to execute.")
    references: dict[str, BaseModel] = {
        action.recommendation.ref: resolved_articles[action.recommendation.name]
        for action in plan.actions
        if action.recommendation.ref is not None
        and action.recommendation.name in resolved_articles
    }
    for action in plan.actions:
        article = resolved_articles.get(action.recommendation.name)
        if article is not None and any(spec.ref is not None for spec in action.authors):
            for spec, person in zip(action.authors, article.get_authors(), strict=True):
                if spec.ref is not None:
                    references[spec.ref] = person
    return references
