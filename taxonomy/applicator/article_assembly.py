"""Reconstruct separately issued PARTs and retain their former component citations."""

from __future__ import annotations

import datetime
from collections.abc import Mapping, Sequence
from typing import Any

from taxonomy.applicator import (
    article_part,
    article_pdf_backing,
    article_placement,
    generic,
    library_merge,
)
from taxonomy.applicator.proposals import ProposalBuilder
from taxonomy.db.constants import ArticleKind, ArticleType
from taxonomy.db.models import Article, ClassificationEntry, Name
from taxonomy.db.models.article import ArticleTag
from taxonomy.db.models.article.name_parser import get_name_parser
from taxonomy.library import integration
from taxonomy.library.service import configured_catalog

ACTION = "assemble_article_part"
_FIELDS = {
    "title",
    "author_tags",
    "parent",
    "year",
    "start_page",
    "end_page",
    "url",
    "doi",
    "pages",
    "tags",
}
_MUTABLE = ("year", "start_page", "end_page", "url", "doi", "pages", "tags")


def snapshot(article: Article) -> dict[str, Any]:
    backing = integration.backing(article)
    return {
        "id": article.id,
        **library_merge._state(article),
        "selection": backing.cache_key() if backing else None,
    }


def component(article: Article) -> dict[str, Any]:
    children = list(Article.select().filter(Article.clirm_fields["parent"] == article))
    if any(x.kind is not ArticleKind.redirect for x in children):
        raise generic.RecommendationError("component has non-redirect children")
    return {
        **snapshot(article),
        "aliases": {str(x.id): x.name for x in children},
        "names": sorted(
            x.id
            for x in Name.select().filter(
                Name.clirm_fields["original_citation"] == article
            )
        ),
        "ces": sorted(
            x.id
            for x in ClassificationEntry.select().filter(
                ClassificationEntry.clirm_fields["article"] == article
            )
        ),
    }


def parse(
    data: Mapping[str, Any], obj: generic.ObjectSpec
) -> tuple[dict[str, Any], dict[str, Any]]:
    match, values = data.get("match"), data.get("values")
    if (
        not isinstance(match, dict)
        or set(match) != {"part", "components"}
        or not isinstance(match["components"], list)
    ):
        raise generic.RecommendationError("expected part and component guards")
    if (
        not isinstance(values, dict)
        or set(values) != {"fields", "path", "sources", "segments"}
        or not isinstance(values["fields"], dict)
        or set(values["fields"]) != _FIELDS
    ):
        raise generic.RecommendationError(
            "expected complete part fields, folder and PDF selection"
        )
    article_placement._path(values["path"])
    if (
        not values["path"]
        or values["path"].partition("/")[0] == "NOFILE"
        or get_name_parser(obj.label).extension
        or not obj.label.isascii()
        or not obj.label.isprintable()
        or get_name_parser(obj.label).get_errors()
    ):
        raise generic.RecommendationError("invalid assembled part name or path")
    article_pdf_backing.parse({
        "match": {"backing": None},
        "values": {k: values[k] for k in ("sources", "segments")},
    })
    parent = values["fields"]["parent"]
    if (
        not isinstance(parent, dict)
        or parent.get("model") != "Article"
        or type(parent.get("id")) is not int
        or not parent.get("label")
    ):
        raise generic.RecommendationError("expected guarded book parent")
    if (match["part"] is None) != (obj.ref is not None):
        raise generic.RecommendationError("only new parts require a null part guard")
    for is_part, item in [
        (True, match["part"]),
        *((False, x) for x in match["components"]),
    ]:
        if is_part and item is None:
            continue
        keys = {"id", "fields", "file", "selection"}
        if not is_part:
            keys.update(("aliases", "names", "ces"))
        if (
            not isinstance(item, dict)
            or set(item) != keys
            or type(item["id"]) is not int
            or not isinstance(item["fields"], dict)
            or set(item["fields"]) != set(Article.clirm_fields)
            or (is_part and item["id"] != obj.object_id)
            or (
                not is_part
                and (
                    not isinstance(item["aliases"], dict)
                    or any(
                        not isinstance(item[k], list)
                        or any(type(n) is not int for n in item[k])
                        for k in ("names", "ces")
                    )
                    or any(not k.isdigit() for k in item["aliases"])
                )
            )
        ):
            raise generic.RecommendationError("invalid part or component snapshot")
    return match, values


def _writes(row: generic.Recommendation) -> list[int]:
    assert row.match is not None
    ids = [] if row.object.object_id is None else [row.object.object_id]
    for item in row.match["components"]:
        ids.append(item["id"])
        ids.extend(map(int, item["aliases"]))
    return ids


def _retained(row: generic.Recommendation) -> frozenset[int]:
    assert row.match is not None
    return frozenset(
        item["id"]
        for item in row.match["components"]
        if item["fields"]["kind"] == ArticleKind.electronic and item["file"]
    )


def _reads(row: generic.Recommendation) -> set[int]:
    assert row.values is not None
    return {row.values["fields"]["parent"]["id"]} | {
        i
        for model, i in article_pdf_backing.source_objects(row)
        if model == "Article" and i not in _retained(row)
    }


def protected_ids(row: generic.Recommendation) -> set[int]:
    return set(_writes(row)) | _reads(row)


def validate_rows(rows: Sequence[generic.Recommendation]) -> None:
    writes: set[int] = set()
    reads: set[int] = set()
    item_files: set[int] = set()
    labels: set[str] = set()
    titles: set[tuple[int, str]] = set()
    for row in rows:
        if row.action != ACTION:
            continue
        ids = _writes(row)
        assert row.values is not None
        fields = row.values["fields"]
        pair = fields["parent"]["id"], fields["title"]
        if not isinstance(fields["title"], str) or pair in titles:
            raise generic.RecommendationError("invalid or duplicate part title")
        titles.add(pair)
        if (
            len(set(ids)) != len(ids)
            or writes.intersection(ids)
            or row.object.label in labels
        ):
            raise generic.RecommendationError("duplicate part, component or alias")
        writes.update(ids)
        reads.update(_reads(row))
        item_files.update(
            i
            for model, i in article_pdf_backing.source_objects(row)
            if model == "ItemFile"
        )
        labels.add(row.object.label)
    if not labels:
        return
    if writes & reads:
        raise generic.RecommendationError(
            "part or component also used as parent or PDF source"
        )
    for row in rows:
        if row.action in (ACTION, generic.MANUAL_REVIEW):
            continue
        if (
            row.action == generic.RELOCATE_ARTICLE
            and row.values
            and row.values["name"] in labels
        ):
            raise generic.RecommendationError(
                "relocation conflicts with assembled part"
            )
        if row.action == generic.ATTACH_ARTICLE_PDF_BACKING and any(
            model == "Article" and i in writes
            for model, i in article_pdf_backing.source_objects(row)
        ):
            raise generic.RecommendationError("assembled part also used as backing")
        for spec in (row.object, row.target):
            if spec and spec.model == "ItemFile" and spec.object_id in item_files:
                raise generic.RecommendationError(
                    "mutation overlaps part ItemFile source"
                )
            if (
                spec
                and spec.model == "Article"
                and (spec.object_id in writes | reads or spec.label in labels)
            ):
                raise generic.RecommendationError("mutation overlaps assembled part")


def _article(identity: int) -> Article:
    try:
        obj = Article.get(id=identity)
    except Article.DoesNotExist as exc:
        raise generic.RecommendationError(f"missing Article {identity}") from exc
    obj.load()
    return obj


def _components(row: generic.Recommendation, target: Article) -> list[Article]:
    assert row.match is not None
    pending = []
    for guard in row.match["components"]:
        source = _article(guard["id"])
        fields = guard["fields"]
        # A new ref may resolve to a persisted object when retrying. Comparing
        # the declared write IDs alone cannot exclude that object as a source.
        if source == target:
            raise generic.RecommendationError("part cannot redirect to itself")
        if (
            fields["kind"] not in (ArticleKind.part, ArticleKind.electronic)
            or fields["type"] != ArticleType.PART
            or not fields["parent"]
            or fields["doi"]
            or (fields["kind"] == ArticleKind.electronic) != bool(guard["file"])
            or not isinstance(fields["start_page"], str)
            or not fields["start_page"].startswith("pl. ")
            or fields["end_page"] != fields["start_page"]
        ):
            raise generic.RecommendationError(
                "expected a single-plate PART without DOI and with consistent file ownership"
            )
        done = source.kind is ArticleKind.redirect
        actual = component(source)
        if done:
            if actual["aliases"] or source.parent != target or source.path is not None:
                raise generic.RecommendationError(
                    "component already redirected elsewhere"
                )
            actual["fields"].update({k: fields[k] for k in ("kind", "parent", "path")})
            actual["aliases"] = guard["aliases"]
            for k in ("names", "ces"):
                if set(actual[k]) <= set(guard[k]):
                    actual[k] = guard[k]
            if guard["file"]:
                primary = integration.primary(source)
                if primary is None:
                    raise generic.RecommendationError("missing retained primary file")
                with configured_catalog() as catalog:
                    if not catalog.connection.execute(
                        "SELECT 1 FROM library_association WHERE owner_type='article' AND owner_id=? AND file_id=? AND role='secondary'",
                        (target.id, primary.file_id),
                    ).fetchone():
                        raise generic.RecommendationError("missing retained component")
        if actual != guard:
            raise generic.RecommendationError(f"stale component Article {source.id}")
        if not done:
            pending.append(source)
        for number, label in guard["aliases"].items():
            alias = _article(int(number))
            if (
                alias.kind is not ArticleKind.redirect
                or alias.name != label
                or alias.parent != (target if done else source)
            ):
                raise generic.RecommendationError("component alias changed")
            if not done:
                pending.append(alias)
    return pending


def plan(
    row: generic.Recommendation, *, check_pages: bool = True
) -> generic.PlannedAction:
    assert row.match is not None and row.values is not None
    fields = generic._decode_create_values(
        Article,
        row.values["fields"],
        context=ACTION,
        references={},
        require_label=False,
    )
    parent = fields["parent"]
    if (
        parent.is_invalid()
        or parent.type is not ArticleType.BOOK
        or parent.parent is not None
        or not fields["author_tags"]
        or not fields["title"]
        or not fields["pages"]
    ):
        raise generic.RecommendationError("expected described PART of a root book")
    if any(
        isinstance(
            t,
            (
                ArticleTag.ItemFile,
                ArticleTag.PartLocation,
                ArticleTag.AuxiliaryPageRange,
                ArticleTag.SecondaryFile,
            ),
        )
        for t in fields["tags"]
    ):
        raise generic.RecommendationError("conflicting part file tags")
    fields.update(
        name=row.object.label,
        path=row.values["path"],
        kind=ArticleKind.part,
        type=ArticleType.PART,
    )
    old = row.match["part"]
    matches = list(Article.select().filter(Article.name == row.object.label))
    if len(matches) > 1 or (old and (not matches or matches[0].id != old["id"])):
        raise generic.RecommendationError("part identity changed")
    siblings = Article.select_valid().filter(
        Article.clirm_fields["parent"] == parent, Article.title == fields["title"]
    )
    if any(not matches or other.id != matches[0].id for other in siblings):
        raise generic.RecommendationError("duplicate part title in this book")
    if matches:
        obj = matches[0]
        obj.load()
    else:
        obj = Article.virtual(**fields)
    with configured_catalog() as catalog:
        article_part._launcher(row, catalog, obj.id if matches else -1)
    backing = article_pdf_backing.resolve_segments(
        row,
        obj.id if matches else None,
        check_pages=check_pages,
        retained=_retained(row),
    )
    done = False
    if matches:
        current = snapshot(obj)
        if current["file"] or any(
            getattr(obj, k) != v for k, v in fields.items() if k not in _MUTABLE
        ):
            raise generic.RecommendationError(
                "unexpected existing part or altered identity"
            )
        if old and current != old:
            allowed = dict(old["fields"])
            for k in _MUTABLE:
                if getattr(obj, k) == fields[k]:
                    allowed[k] = current["fields"][k]
            if current["fields"] != allowed or current["selection"] not in (
                old["selection"],
                backing.cache_key(),
            ):
                raise generic.RecommendationError("stale part snapshot")
        complete = all(getattr(obj, k) == v for k, v in fields.items())
        if not old and (
            not complete or current["selection"] not in (None, backing.cache_key())
        ):
            raise generic.RecommendationError("conflicting same-name part")
        done = complete and current["selection"] == backing.cache_key()
    components = _components(row, obj)
    return generic.PlannedAction(
        row,
        obj,
        old,
        {"fields": fields, "backing": backing, "components": components},
        done and not components,
    )


def add_virtual(action: generic.PlannedAction, builder: ProposalBuilder) -> None:
    context = f"assembled part line {action.recommendation.line_number}"
    values = action.new_value
    if action.object.is_virtual:
        now = datetime.datetime.now(tz=datetime.UTC)
        part = builder.create(
            Article,
            context=context,
            proposal_source=action.object,
            addyear=str(now.year),
            addmonth=str(now.month),
            addday=str(now.day),
            misc_data="",
            _location="",
            **values["fields"],
        )
    else:
        part = builder.copy(action.object, context=context)
        for key in _MUTABLE:
            setattr(part, key, values["fields"][key])
    part._virtual_pdf_backing = values["backing"]
    for obj in values["components"]:
        copy = builder.copy(obj, context=context)
        copy.kind = ArticleKind.redirect
        copy.parent = part
        copy.path = None


def execute(action: generic.PlannedAction, *, apply: bool) -> Article | None:
    row = action.recommendation
    print(
        f"{'ASSEMBLE_PART' if apply else 'WOULD_ASSEMBLE_PART'} {row.object.label} components={[x.id for x in action.new_value['components']]} already_applied={action.already_applied}"
    )
    if not apply:
        return None
    fresh = plan(row, check_pages=False)
    target: Article = fresh.object
    fields = fresh.new_value["fields"]
    if target.is_virtual:
        target = Article.make(**fields)
    else:
        for key in _MUTABLE:
            if getattr(target, key) != fields[key]:
                setattr(target, key, fields[key])
    target.clirm.check_writable()
    with configured_catalog(writable=True) as catalog, catalog.transaction():
        checked = plan(row, check_pages=False)
        if checked.object.id != target.id:
            raise generic.RecommendationError("part changed during application")
        backing = checked.new_value["backing"]
        current = catalog.backing(target.id)
        if current is None or current.cache_key() != backing.cache_key():
            catalog.rebind(target.id, backing, expected=current, reason=row.reason)
        for source in checked.new_value["components"]:
            if source.kind is ArticleKind.electronic:
                library_merge.retain_copy(catalog, source, target, reason=row.reason)
            else:
                catalog.connection.execute(
                    "UPDATE article SET kind=?,parent_id=?,path=NULL WHERE id=?",
                    (ArticleKind.redirect, target.id, source.id),
                )
    for source in action.new_value["components"]:
        source.load()
        if source.get_redirect_target() != target:
            raise generic.RecommendationError("component redirect failed")
    target.load()
    if not plan(row, check_pages=False).already_applied:
        raise generic.RecommendationError("part assembly verification failed")
    target.write_launcher()
    target.index_pdf_for_search()
    return target
