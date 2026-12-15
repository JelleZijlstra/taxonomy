"""Model bridge with storage-independent metadata reads and explicit file access."""

import json
from collections.abc import Generator, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Literal

from .catalog import Catalog
from .references import (
    ConflictError,
    DownloadPolicy,
    FileRef,
    MultiPDFReference,
    PDFBacking,
    PDFReference,
    decode_pdf_backing,
    verify,
)
from .service import configured_catalog, configured_library


def primary(obj: Any) -> FileRef | None:
    if obj.is_virtual:
        return None
    with configured_catalog() as catalog:
        return catalog.primary(obj.clirm_table_name, obj.id)


@contextmanager
def local_path(
    obj: Any, *, policy: DownloadPolicy = DownloadPolicy.LOCAL_ONLY, use: bool = True
) -> Generator[Path]:
    reference = primary(obj)
    if reference is None:
        yield obj.get_path()
        return
    with (
        configured_library() as library,
        library.local_file(reference, policy=policy, use=use) as path,
    ):
        yield path


def review_path(obj: Any) -> Path:
    """Return a verified path without retaining any cache lease."""
    with review_local_path(obj) as path:
        return path


@contextmanager
def review_local_path(obj: Any) -> Generator[Path]:
    """Read for planning without initializing the cache or recording usage."""
    reference = primary(obj)
    if reference is None:
        yield obj.get_path()
        return
    with configured_library() as library, library.cache.review(reference) as path:
        yield path


def backing(article: Any) -> PDFBacking | None:
    if article.is_virtual:
        return None
    with configured_catalog() as catalog:
        return catalog.backing(article.id)


def open_secondary_document(article: Any) -> None:
    from taxonomy import getinput
    from taxonomy.db.models.article.article import ArticleTag

    if article.is_virtual or article.is_invalid():
        print("No secondary files associated with this Article")
        return
    tags = {
        tag.file.id: tag
        for tag in article.get_tags(article.tags, ArticleTag.SecondaryFile)
    }
    with configured_library() as library:
        catalog = library.catalog
        preferred = catalog.primary("article", article.id)
        rows = catalog.connection.execute(
            "SELECT file_id,provenance FROM library_association "
            "WHERE owner_type='article' AND owner_id=? AND role='secondary' ORDER BY file_id",
            (article.id,),
        )
        choices: list[tuple[str, FileRef | PDFBacking]] = []
        seen_ranges: set[str] = set()
        for file_id, provenance in rows:
            if preferred is not None and preferred.file_id == file_id:
                continue
            label = provenance
            reference: FileRef | PDFBacking
            data = json.loads(provenance) if provenance.startswith('{"') else None
            if isinstance(data, dict) and ("file" in data or "segments" in data):
                reference = decode_pdf_backing(provenance).map_files(catalog.refresh)
                key = reference.cache_key()
                if key in seen_ranges:
                    continue
                seen_ranges.add(key)
                label = "Retained PDF selection"
            else:
                reference = catalog.file(file_id)
            if (tag := tags.get(file_id)) is not None:
                label = " · ".join(value for value in (tag.role, tag.comment) if value)
            choices.append((f"LibraryFile {file_id} · {label}", reference))
        if not choices:
            print("No secondary files associated with this Article")
            return
        choice = getinput.choose_one(
            choices, message="Open secondary file: ", display_fn=lambda item: item[0]
        )
        if choice is None:
            return
        _, reference = choice
        if isinstance(reference, MultiPDFReference):
            library.open_assembled_pdf(reference, name=article.name)
        elif isinstance(reference, PDFReference):
            library.open(reference.file, name=article.name, selection=reference)
        else:
            library.open(reference, name=f"{article.name} (copy {reference.file_id})")


def source(reference: PDFBacking) -> Any:
    from taxonomy.db.models.article.pdf import PDFSource

    if isinstance(reference, MultiPDFReference):
        return PDFSource(
            Path(),
            end_page=reference.page_count,
            immutable_key=reference.cache_key(),
            reference=reference,
        )
    return PDFSource(
        Path(),
        reference.start_page,
        reference.end_page,
        reference.auxiliary_ranges,
        reference.cache_key(),
        reference,
    )


def pdf_reference(
    article: Any, *, seen: frozenset[int] = frozenset()
) -> PDFBacking | None:
    if article.is_virtual:
        return None
    from taxonomy.db.constants import ArticleKind
    from taxonomy.db.models.article.article import ArticleTag

    if article.id in seen:
        raise ValueError("Cycle in Article backing")
    if article.kind in (ArticleKind.removed, ArticleKind.redirect):
        return None
    file = primary(article)
    if file:
        return PDFReference(file) if file.media_type == "application/pdf" else None
    bound = backing(article)
    if bound:
        return bound
    if article.kind.is_electronic():
        return None
    item_tags = list(article.get_tags(article.tags, ArticleTag.ItemFile))
    if len(item_tags) > 1:
        raise ValueError("Multiple ItemFile ranges on Article")
    if item_tags:
        tag = item_tags[0]
        file = primary(tag.item_file)
        if file:
            extra = tuple(
                sorted(
                    (value.start_page, value.end_page)
                    for value in article.get_tags(
                        article.tags, ArticleTag.AuxiliaryPageRange
                    )
                )
            )
            return PDFReference(file, tag.start_page, tag.end_page, extra)
    if article.kind is ArticleKind.part and article.parent:
        locations = list(article.get_tags(article.tags, ArticleTag.PartLocation))
        if locations:
            if len(locations) != 1 or locations[0].parent != article.parent:
                raise ValueError("Ambiguous PartLocation")
            parent = pdf_reference(article.parent, seen=seen | {article.id})
            if parent is not None:
                return parent.select(locations[0].start_page, locations[0].end_page)
    return None


def open_document(obj: Any) -> bool:
    from taxonomy.db.constants import ArticleKind

    if obj.clirm_table_name == "article" and obj.kind is ArticleKind.redirect:
        return False
    file = primary(obj)
    selection = None
    if obj.clirm_table_name == "article":
        if obj.kind is ArticleKind.removed:
            raise ValueError("Article has been removed")
        reference = pdf_reference(obj)
        if isinstance(reference, MultiPDFReference):
            with configured_library() as library:
                library.open_assembled_pdf(reference, name=obj.name)
            return True
        if reference is not None:
            file = reference.file
            selection = reference
    if file is None:
        return False
    with configured_library() as library:
        library.open(
            file,
            name=obj.name if obj.clirm_table_name == "article" else obj.filename,
            selection=selection,
        )
    return True


def promote(
    obj: Any,
    path: Path,
    *,
    reason: str,
    expected: int | Literal["current"] | None = "current",
    expected_content: tuple[str, int] | None = None,
    guard: dict[str, object] | None = None,
) -> FileRef:
    """Explicit offline intake/promotion; freeze dependent ranges before replacement."""
    if obj.is_virtual:
        raise ValueError("Virtual proposals cannot mutate the library")
    obj.clirm.check_writable()
    if guard is not None:
        with configured_library(writable=True) as library:
            library.check_operation(guard)
    old = primary(obj)
    if expected not in ("current", old.file_id if old else None):
        raise ConflictError("Primary changed since operation was reviewed")
    with configured_library(writable=True) as library:
        operation = library.begin_operation(
            path,
            owner=obj.clirm_table_name,
            owner_id=obj.id,
            expected=old.file_id if old else None,
            reason=reason,
            expected_content=expected_content,
        )
        intent = json.loads(operation.read_text())
        new = library.stage(path)
        if (new.sha256, new.size_bytes) != (intent["sha256"], intent["size_bytes"]):
            raise ConflictError("Source changed since promotion was planned")
        with library.catalog.transaction():
            library.check_operation(guard if guard is not None else intent)
            freeze_dependents(library.catalog, obj)
            library.catalog.promote(
                obj.clirm_table_name,
                obj.id,
                new,
                expected=old.file_id if old else None,
                reason=reason,
            )
        library.record_staging_owner(new, obj.clirm_table_name, obj.id)
        library.journal(
            new,
            original=str(path.resolve()),
            owner=obj.clirm_table_name,
            owner_id=obj.id,
        )
        library.finish_operation(operation, new)

    obj.load()
    return new


def resume_operation(identity: str) -> None:
    import re

    from taxonomy.db.models import Article, ItemFile

    if not re.fullmatch(r"[a-f0-9]{32}", identity):
        raise ValueError("Expected an operation ID from the operations command")
    with configured_library(writable=True) as library:
        library.organize_operations()
        path = library.operations.path(identity)
        data = json.loads(path.read_text())
        if data["kind"] != "promote":
            raise ValueError("Review edits and use promote explicitly")
        library.check_operation_owner(data)
        current = library.catalog.primary(data["owner"], data["owner_id"])
        if current and current.identity() == {
            key: data[key] for key in ("sha256", "size_bytes", "media_type")
        }:
            if data["state"] == "complete":
                library.finish_operation(path, current)
                return
            if library.cache.staging_path(current).exists():
                library.record_staging_owner(current, data["owner"], data["owner_id"])
            original = Path(data["source"])
            if original.exists():
                verify(original, current)
                library.journal(
                    current,
                    original=str(original),
                    owner=data["owner"],
                    owner_id=data["owner_id"],
                )
            library.finish_operation(path, current)
            return
        if data["state"] == "complete":
            raise ConflictError("Completed operation no longer matches the primary")
        library.check_operation(data)
        reference = FileRef(data["sha256"], data["size_bytes"], data["media_type"])
        source_path = Path(data["source"])
        if not source_path.exists():
            source_path = library.cache.staging_path(reference)
        verify(source_path, reference)
    obj = (
        Article(data["owner_id"])
        if data["owner"] == "article"
        else ItemFile(data["owner_id"])
    )
    promoted = promote(
        obj, source_path, reason=data["reason"], expected=data["expected"], guard=data
    )
    with configured_library(writable=True) as library:
        library.finish_operation(path, promoted)


def freeze_dependents(catalog: Catalog, obj: Any) -> None:
    for article in dependents(obj):
        reference = pdf_reference(article)
        if reference is not None:
            catalog.bind(article.id, reference, "Frozen before source change")


def rebind(
    article: Any, reference: PDFBacking, *, expected: PDFBacking | None, reason: str
) -> None:
    article.clirm.check_writable()
    with configured_library(writable=True) as library, library.catalog.transaction():
        current = pdf_reference(article)
        if (current.cache_key() if current else None) != (
            expected.cache_key() if expected else None
        ):
            raise ConflictError("Backing changed since review")
        freeze_dependents(library.catalog, article)
        if expected is not None and library.catalog.backing(article.id) is None:
            library.catalog.bind(
                article.id, expected, "Retain source before correction"
            )
        library.catalog.rebind(article.id, reference, expected=expected, reason=reason)


def dependents(obj: Any) -> Iterator[Any]:
    """Only page selections that can inherit this owner's preferred file."""
    pending = list(
        obj.get_articles()
        if obj.clirm_table_name == "item_file"
        else obj.get_children()
    )
    seen = set()
    while pending:
        article = pending.pop()
        if article.id in seen:
            continue
        seen.add(article.id)
        if primary(article) is not None:
            continue
        yield article
        pending.extend(article.get_children())


def bind_article(article: Any) -> None:
    if article.is_virtual:
        return
    reference = pdf_reference(article)
    if reference is not None and primary(article) is None:
        with configured_catalog(writable=True) as catalog:
            catalog.bind(article.id, reference, "Article intake")
    if reference is not None:
        article.write_launcher()


def preserve_merge(source_obj: Any, target: Any) -> None:
    if source_obj.is_virtual:
        return
    source_obj.clirm.check_writable()
    with configured_catalog(writable=True) as catalog, catalog.transaction():
        db = catalog.connection
        frozen = None
        if catalog.primary("article", source_obj.id) is None:
            frozen = catalog.backing(source_obj.id) or pdf_reference(source_obj)
        if frozen is not None:
            freeze_dependents(catalog, source_obj)
            # Keep ranges even when the target already has another preferred scan.
            for file in frozen.files():
                db.execute(
                    "INSERT OR IGNORE INTO library_association VALUES ('article',?,?,'secondary',?)",
                    (target.id, file.file_id, frozen.to_json()),
                )
            if primary(target) is None and pdf_reference(target) is None:
                catalog.bind(target.id, frozen, f"Merged from Article {source_obj.id}")
            db.execute(
                "INSERT INTO library_history(owner_type,owner_id,old_file,new_file,reason,created_at) VALUES ('article',?,NULL,?,?,datetime('now'))",
                (
                    target.id,
                    frozen.file.file_id if isinstance(frozen, PDFReference) else None,
                    json.dumps(
                        {"merged_article": source_obj.id, "backing": frozen.to_json()}
                    ),
                ),
            )
        db.execute(
            """INSERT OR IGNORE INTO library_association
                SELECT owner_type,?,file_id,'secondary',provenance FROM library_association
                WHERE owner_type='article' AND owner_id=?""",
            (target.id, source_obj.id),
        )
        columns = {row[1] for row in db.execute("PRAGMA table_info(article)")}
        if "tags" in columns:
            raw, preferred = db.execute(
                "SELECT tags,primary_file_id FROM article WHERE id=?", (target.id,)
            ).fetchone()
            tags = json.loads(raw) if raw else []
            existing = {tag[1] for tag in tags if tag[0] == 38}
            for (identity,) in db.execute(
                "SELECT file_id FROM library_association WHERE owner_type='article' AND owner_id=?",
                (target.id,),
            ):
                if identity != preferred and identity not in existing:
                    tags.append(
                        [38, identity, "merged source", "", f"Article {source_obj.id}"]
                    )
            db.execute(
                "UPDATE article SET tags=? WHERE id=?", (json.dumps(tags), target.id)
            )
        db.execute(
            "INSERT INTO library_history(owner_type,owner_id,old_file,new_file,reason,created_at) VALUES ('article',?,NULL,NULL,?,datetime('now'))",
            (
                target.id,
                f"Merged associations from Article {source_obj.id}; source retained",
            ),
        )
    target.load()
