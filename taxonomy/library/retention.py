"""Stored citation counts and deterministic initial cache selection."""

import json
import sqlite3
from collections import Counter, defaultdict
from typing import Any

from .references import ConflictError, decode_pdf_backing


def contributions(
    db: sqlite3.Connection, derived: dict[str, Any]
) -> dict[tuple[str, int], dict[int, int]]:
    """One contribution per Article, including descendants and volume contents.

    Do not evaluate derived fields: their stored tag backlinks are sufficient.
    ordered_new_names/root_classification_entries repeat direct SQL backlinks.
    """
    from taxonomy.db.models import Article, ItemFile

    tables = {
        row[0]
        for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")
    }
    base: Counter[int] = Counter()
    for field in Article.clirm_backrefs:
        table = field.model_cls.clirm_table_name
        if table in tables and field.name in {
            row[1] for row in db.execute(f'PRAGMA table_info("{table}")')
        }:
            for identity, count in db.execute(
                f'SELECT "{field.name}",count(*) FROM "{table}" '
                f'WHERE "{field.name}" IS NOT NULL GROUP BY "{field.name}"'
            ):
                base[identity] += count
    fields = (
        {field.name for field in Article.derived_fields}
        - {"ordered_new_names", "root_classification_entries"}
    )
    for identity, values in derived.get(Article.call_sign, {}).items():
        base[identity] += sum(len(values.get(field) or []) for field in fields)
    columns = {row[1] for row in db.execute("PRAGMA table_info(article)")}
    parent_column = "parent_id" if "parent_id" in columns else "NULL"
    tags_column = "tags" if "tags" in columns else "NULL"
    children: dict[int, list[int]] = defaultdict(list)
    contained: dict[int, set[int]] = defaultdict(set)
    identities = []
    from taxonomy.db.models.article import ArticleTag

    for identity, parent, tags in db.execute(
        f"SELECT id,{parent_column},{tags_column} FROM article"
    ):
        identities.append(identity)
        if parent is not None:
            children[parent].append(identity)
        for tag in json.loads(tags or "[]"):
            if tag[0] == ArticleTag.ItemFile._tag:
                contained[tag[1]].add(identity)
    # Explicit range bindings may exist without a legacy ItemFile tag.
    if "library_backing" in tables:
        item_files: dict[int, list[int]] = defaultdict(list)
        for identity, file_id in db.execute("SELECT id,primary_file_id FROM item_file"):
            if file_id is not None:
                item_files[file_id].append(identity)
        for article, raw in db.execute(
            "SELECT article_id,reference FROM library_backing"
        ):
            for file in decode_pdf_backing(raw).files():
                if file.file_id is not None:
                    for item in item_files[file.file_id]:
                        contained[item].add(article)
    members: dict[int, dict[int, int]] = {}
    visiting: set[int] = set()

    def descendants(identity: int) -> dict[int, int]:
        if identity in visiting:
            raise ConflictError("Article parent cycle prevents retention scoring")
        if identity not in members:
            visiting.add(identity)
            values = {identity: base[identity]}
            for child in children[identity]:
                values.update(descendants(child))
            visiting.remove(identity)
            members[identity] = values
        return members[identity]

    result = {("article", identity): descendants(identity) for identity in identities}
    for (identity,) in db.execute(f"SELECT id FROM {ItemFile.clirm_table_name}"):
        item_values: dict[int, int] = {}
        for article in contained[identity]:
            item_values.update(descendants(article))
        result["item_file", identity] = item_values
    return result
