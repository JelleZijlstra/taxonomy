"""Lint steps for classification entries."""

import itertools
import re
import subprocess
from collections import Counter, defaultdict
from collections.abc import Collection, Container, Iterable
from dataclasses import dataclass
from dataclasses import field as dataclass_field
from itertools import takewhile
from typing import assert_never

from taxonomy import getinput, urlparse
from taxonomy.apis import bhl
from taxonomy.apis.zoobank import clean_lsid, is_valid_lsid
from taxonomy.db import detail_pages, helpers, models
from taxonomy.db.constants import (
    SYNONYM_RANKS,
    AgeClass,
    Group,
    NomenclatureStatus,
    Rank,
    Status,
)
from taxonomy.db.models import detail as detail_lint
from taxonomy.db.models.article import online_pages
from taxonomy.db.models.article.article import Article, ArticleTag
from taxonomy.db.models.base import LintConfig, LintResource
from taxonomy.db.models.lint import (
    IgnoreLint,
    Lint,
    LintFix,
    LintFixError,
    add_tag_fix,
    add_tag_issue,
    field_fix,
    field_issue,
    fixes_issue,
    remove_tag_issue,
    replace_tag_fix,
)
from taxonomy.db.models.lint_types import LintIssue, LintResult
from taxonomy.db.models.name import Name, NameTag, TypeTag
from taxonomy.db.models.name.lint.page_link import (
    BHL_ITEM_MISMATCH_HINT,
    BHL_MISSING_URL_HINT,
    infer_bhl_page_id,
    maybe_infer_page_from_other_name,
)
from taxonomy.db.models.name.lint.variants import name_combination_name_sort_key
from taxonomy.db.models.name.name import (
    DETAIL_TAG_TO_CE_TAG,
    SOURCE_ABSENCE_TAG_TO_CE_TAG,
    SOURCE_ABSENCE_TAG_TO_DETAIL_TAG,
    clean_original_name,
)
from taxonomy.db.models.person import AuthorTag, Person
from taxonomy.db.models.taxon import Taxon

from .ce import (
    DETAIL_METADATA_FIELDS,
    DETAIL_TAGS,
    ClassificationEntry,
    ClassificationEntryStatus,
    ClassificationEntryTag,
)


def get_ignores(ce: ClassificationEntry) -> Iterable[IgnoreLint]:
    return ce.get_tags(ce.tags, ClassificationEntryTag.IgnoreLint)


def add_ignore(ce: ClassificationEntry, label: str, comment: str) -> None:
    ce.add_tag(ClassificationEntryTag.IgnoreLint(label, comment=comment))


LINT = Lint(ClassificationEntry, get_ignores, add_ignore)


@LINT.add("rank")
def check_rank(ce: ClassificationEntry, cfg: LintConfig) -> Iterable[LintResult]:
    if ce.rank.needs_textual_rank and not any(
        ce.get_tags(ce.tags, ClassificationEntryTag.TextualRank)
    ):
        yield "missing TextualRank tag"
    if ce.rank is Rank.synonym:
        group = ce.get_group()
        new_rank = helpers.GROUP_TO_SYNONYM_RANK[group]
        message = f"change rank to {new_rank!r}"
        yield field_issue(message, ce, "rank", new_rank)


@LINT.add("tags")
def check_tags(ce: ClassificationEntry, cfg: LintConfig) -> Iterable[LintResult]:
    counts = Counter(type(tag) for tag in ce.tags)
    if counts[ClassificationEntryTag.TextualRank] > 1:
        yield "multiple TextualRank tags"
    elif (
        counts[ClassificationEntryTag.TextualRank] == 1
        and not ce.rank.needs_textual_rank
    ):
        yield "unexpected TextualRank tag"
    if counts[ClassificationEntryTag.NormalizedName] > 1:
        yield "multiple NormalizedName tags"
    elif (
        counts[ClassificationEntryTag.NormalizedName] == 1
        and ce.get_corrected_name_without_tags() == ce.get_corrected_name()
    ):
        yield "unnecessary NormalizedName tag"
    # A synonym account can cite several earlier usages. Validate each link
    # below rather than requiring the source to have only one citation.
    if counts[type(ClassificationEntryTag.AuxiliaryName)] > 1:
        yield "multiple AuxiliaryName tags"
    if counts[ClassificationEntryTag.VerbatimParent] > 1:
        yield "multiple VerbatimParent tags"
    if counts[ClassificationEntryTag.Materialize] > 1:
        yield "multiple Materialize tags"
    if counts[type(ClassificationEntryTag.OriginalCitation)] > 1:
        yield "multiple OriginalCitation tags"
    base_name_author_tags = list(
        ce.get_tags(ce.tags, ClassificationEntryTag.MaterializeBaseNameAuthor)
    )
    materialization_detail_types = (
        ClassificationEntryTag.MaterializeBaseName,
        ClassificationEntryTag.MaterializeBaseNameAuthor,
        ClassificationEntryTag.MaterializeParent,
    )
    has_materialization_details = any(
        counts[tag_type] for tag_type in materialization_detail_types
    )
    if (
        ce.mapped_name is not None
        and counts[ClassificationEntryTag.Materialize] == 0
        and has_materialization_details
    ):
        new_materialization_tags = tuple(
            tag for tag in ce.tags if not isinstance(tag, materialization_detail_types)
        )
        yield field_issue(
            f"remove satisfied materialization detail tags from {ce}",
            ce,
            "tags",
            new_materialization_tags,
        )
    else:
        if counts[ClassificationEntryTag.MaterializeBaseName] > 1:
            yield "multiple MaterializeBaseName tags"
        elif (
            counts[ClassificationEntryTag.MaterializeBaseName] == 1
            and counts[ClassificationEntryTag.Materialize] == 0
        ):
            yield "MaterializeBaseName requires Materialize"
        if (
            base_name_author_tags
            and counts[ClassificationEntryTag.MaterializeBaseName] == 0
        ):
            yield "MaterializeBaseNameAuthor requires MaterializeBaseName"
        author_orders = [tag.order for tag in base_name_author_tags]
        if len(author_orders) != len(set(author_orders)):
            yield "MaterializeBaseNameAuthor orders must be unique"
        elif author_orders and sorted(author_orders) != list(
            range(1, len(author_orders) + 1)
        ):
            yield "MaterializeBaseNameAuthor orders must be contiguous starting at 1"
        if counts[ClassificationEntryTag.MaterializeParent] > 1:
            yield "multiple MaterializeParent tags"
        elif (
            counts[ClassificationEntryTag.MaterializeParent] == 1
            and counts[ClassificationEntryTag.Materialize] == 0
        ):
            yield "MaterializeParent requires Materialize"
    new_tags = []
    for tag in ce.tags:
        if isinstance(tag, ClassificationEntryTag.ReferencedUsage):
            if (
                ce.mapped_name is not None
                and tag.ce == ce.mapped_name.get_mapped_classification_entry()
            ):
                yield "removing redundant ReferencedUsage tag"
            else:
                if ce.mapped_name is not None and tag.ce.mapped_name is not None:
                    referenced = tag.ce.mapped_name.resolve_variant(
                        misidentification=True
                    )
                    mapped = ce.mapped_name.resolve_variant(misidentification=True)
                    if referenced != mapped:
                        yield f"ReferencedUsage tag {tag} (resolving to {referenced}) does not match mapped_name {mapped}"
                new_tags.append(tag)
        elif isinstance(tag, ClassificationEntryTag.PageLink):
            new_url = yield from models.name.page.check_page_link(
                tag_url=tag.url, tag_page=tag.page, page_described=ce.page
            )
            new_tags.append(
                ClassificationEntryTag.PageLink(
                    url=new_url, page=tag.page if tag.page is not None else "NA"
                )
            )
        elif isinstance(tag, DETAIL_TAGS):
            tag = yield from models.name.lint.type_tags.check_tag_with_page(
                tag, ce.article, cfg, ce, allow_missing_page=True
            )
            new_tags.append(tag)
        elif isinstance(tag, ClassificationEntryTag.NormalizedName):
            if ce.get_corrected_name_without_tags() == tag.text:
                yield "removing redundant NormalizedName tag"
            else:
                new_tags.append(tag)

        elif isinstance(tag, ClassificationEntryTag.LSID):
            lsid = clean_lsid(tag.text)
            tag = ClassificationEntryTag.LSID(lsid)
            if not is_valid_lsid(lsid):
                yield f"invalid LSID {lsid}"
            new_tags.append(tag)

        else:
            new_tags.append(tag)
    new_tags_tuple = tuple(sorted(set(new_tags)))
    if ce.tags != new_tags_tuple:
        getinput.print_diff(ce.tags, new_tags_tuple)
        yield field_issue("change tags", ce, "tags", new_tags_tuple)


@LINT.add("parent")
def check_parent(ce: ClassificationEntry, cfg: LintConfig) -> Iterable[str]:
    if ce.parent is not None and not articles_match(ce.article, ce.parent.article):
        yield "parent from different article"


@LINT.add("parent_cycle")
def check_parent_cycle(ce: ClassificationEntry, cfg: LintConfig) -> Iterable[str]:
    current: ClassificationEntry | None = ce
    seen: set[int] = set()
    while current is not None:
        current_id = getattr(current, "id", None)
        key = current_id if current_id is not None else id(current)
        if key in seen:
            yield "parent cycle detected"
            return
        seen.add(key)
        current = current.parent


@LINT.add("verbatim_parent")
def check_verbatim_parent(ce: ClassificationEntry, cfg: LintConfig) -> Iterable[str]:
    for tag in ce.get_tags(ce.tags, ClassificationEntryTag.VerbatimParent):
        if not tag.ce.has_tag(ClassificationEntryTag.AuxiliaryName):
            yield f"VerbatimParent target {tag.ce} is not an AuxiliaryName CE"
        if tag.ce.parent != ce.parent:
            yield f"VerbatimParent target {tag.ce} does not have the same parent"


@LINT.add("auxiliary_name")
def check_auxiliary_name(ce: ClassificationEntry, cfg: LintConfig) -> Iterable[str]:
    if not ce.has_tag(ClassificationEntryTag.AuxiliaryName):
        return
    if ce.parent is None:
        yield "AuxiliaryName CE has no parent"
        return
    if ce.parent.rank is not ce.rank:
        yield f"AuxiliaryName CE has parent of different rank {ce.parent.rank.name}"
    if ce.mapped_name is None:
        yield "AuxiliaryName CE has no mapped name"
        return
    if ce.parent.mapped_name is None:
        yield "AuxiliaryName parent has no mapped name"
        return
    if ce.mapped_name == ce.parent.mapped_name:
        yield "AuxiliaryName CE and its parent have the same mapped name"
    elif not _is_misspelling_of(ce.mapped_name, ce.parent.mapped_name):
        yield "AuxiliaryName CE does not map to a misspelling of its parent name"


MISSPELLING_TAGS = (
    NameTag.IncorrectOriginalSpellingOf,
    NameTag.IncorrectSubsequentSpellingOf,
    NameTag.VariantOf,
    NameTag.UnjustifiedEmendationOf,
    NameTag.JustifiedEmendationOf,
)


def _is_misspelling_of(misspelling: Name, correct: Name) -> bool:
    # The principal account may map to a later combination of the target.
    # Still require a spelling relationship; taxonomic synonymy is insufficient.
    return any(
        target.resolve_variant(unavailable_version=False)
        == correct.resolve_variant(unavailable_version=False)
        for target in _get_misspelling_targets(misspelling)
    )


def _get_misspelling_targets(misspelling: Name) -> set[Name]:
    targets = set()
    seen_tag_types = set()
    for tag in misspelling.tags or ():
        if isinstance(tag, MISSPELLING_TAGS) and type(tag) not in seen_tag_types:
            seen_tag_types.add(type(tag))
            targets.add(tag.name)
    return targets


def _get_same_level_ces(ce: ClassificationEntry) -> Iterable[ClassificationEntry]:
    if ce.parent is not None:
        siblings = ce.parent.get_children()
    else:
        siblings = ClassificationEntry.select_valid().filter(
            article=ce.article, parent=None
        )
    for sibling in siblings:
        if ce.is_virtual:
            if not sibling.is_virtual:
                sibling = ClassificationEntry.resolve_reference(sibling.id)
            if (
                sibling.is_invalid()
                or sibling.article != ce.article
                or sibling.parent != ce.parent
            ):
                continue
        yield sibling


@LINT.add("needs_auxiliary_name", required_resources={LintResource.SLOW})
def check_needs_auxiliary_name(
    ce: ClassificationEntry, cfg: LintConfig
) -> Iterable[LintResult]:
    if (
        ce.mapped_name is None
        or ce.rank.is_synonym
        or ce.has_tag(ClassificationEntryTag.AuxiliaryName)
    ):
        return
    misspelling_targets = _get_misspelling_targets(ce.mapped_name)
    if not misspelling_targets:
        return
    correct_ces = [
        other_ce
        for other_ce in _get_same_level_ces(ce)
        if other_ce != ce
        and other_ce.rank is ce.rank
        and other_ce.mapped_name is not None
        and not other_ce.has_tag(ClassificationEntryTag.AuxiliaryName)
        and other_ce.mapped_name in misspelling_targets
    ]
    if not correct_ces:
        return
    if len(correct_ces) > 1:
        yield f"mapped name is a misspelling of multiple sibling CEs: {correct_ces}"
        return

    correct_ce = correct_ces[0]
    if ce.authority and correct_ce.authority and ce.authority != correct_ce.authority:
        yield f"review different attributions before treating this as an auxiliary spelling of {correct_ce}"
        return
    if ce.has_tag(
        ClassificationEntryTag.OriginalCitation
    ) and ce.mapped_name.nomenclature_status in {
        NomenclatureStatus.justified_emendation,
        NomenclatureStatus.unjustified_emendation,
    }:
        yield f"review original emendation of sibling CE {correct_ce} before treating it as an auxiliary spelling"
        return
    children = list(ce.get_children())
    conflicting_children = [
        child
        for child in children
        if any(
            tag.ce != ce
            for tag in child.get_tags(child.tags, ClassificationEntryTag.VerbatimParent)
        )
    ]
    if conflicting_children:
        yield f"mapped name is a misspelling of sibling CE {correct_ce}, but children have conflicting VerbatimParent tags: {conflicting_children}"
        return

    message = f"convert to AuxiliaryName under sibling CE {correct_ce}"
    fixes = [
        add_tag_fix(ce, ClassificationEntryTag.AuxiliaryName),
        field_fix(ce, "parent", correct_ce),
    ]
    for child in children:
        new_tag = ClassificationEntryTag.VerbatimParent(ce)
        fixes.extend(
            [add_tag_fix(child, new_tag), field_fix(child, "parent", correct_ce)]
        )
    yield fixes_issue(message, *fixes)


def articles_match(child_art: Article, parent_art: Article) -> bool:
    if child_art == parent_art:
        return True
    if child_art.parent is not None:
        if child_art.parent == parent_art:
            return True
        if child_art.parent == parent_art.parent:
            return True
    return False


@LINT.add("move_to_child")
def check_move_to_child(
    ce: ClassificationEntry, cfg: LintConfig
) -> Iterable[LintResult]:
    if ce.parent is None:
        return
    if ce.article == ce.parent.article.parent:
        message = f"move to child citation {ce.parent.article}"
        yield field_issue(message, ce, "article", ce.parent.article)


@LINT.add("missing_mapped_name")
def check_missing_mapped_name(
    ce: ClassificationEntry, cfg: LintConfig
) -> Iterable[LintResult]:
    if ce.mapped_name is not None:
        return
    if ce.has_tag(ClassificationEntryTag.Materialize):
        # Materialize owns creation and assignment of the mapped Name. Its fix is
        # deliberately deferred during virtual lint because it creates persistent
        # Taxon/Name objects, but that must not turn the derived missing mapping into
        # a second, non-autofixable manifest issue.
        return
    if not must_have_mapped_name(ce):
        return
    candidates = list(get_filtered_possible_mapped_names(ce))
    if len(candidates) == 1:
        inferred = candidates[0]
        if reason := _mapping_needs_review(ce, inferred):
            yield LintIssue(
                f"candidate {inferred} {reason}; leaving mapping unresolved",
                hint=(
                    "Check the cited authority and date. If the same animal is meant, accept the mapping. "
                    "If the cited usages still conflict, leave the mapping open."
                ),
            )
            return
        message = f"inferred mapped_name: {inferred}"
        yield field_issue(message, ce, "mapped_name", inferred)
    elif cfg.verbose and candidates:
        print(f"{ce}: missing mapped_name (candidates: {candidates})")


def _get_materialize_tag(
    ce: ClassificationEntry,
) -> ClassificationEntryTag.Materialize | None:  # type: ignore[name-defined]
    tags = list(ce.get_tags(ce.tags, ClassificationEntryTag.Materialize))
    return tags[0] if len(tags) == 1 else None


def _get_materialize_parent_tag(
    ce: ClassificationEntry,
) -> ClassificationEntryTag.MaterializeParent | None:  # type: ignore[name-defined]
    tags = list(ce.get_tags(ce.tags, ClassificationEntryTag.MaterializeParent))
    return tags[0] if len(tags) == 1 else None


def _materialization_parent_taxon(ce: ClassificationEntry) -> Taxon:
    tag = _get_materialize_tag(ce)
    if tag is None:
        raise LintFixError(f"{ce}: Materialize tag is no longer present")
    reconciliation_parent = _get_materialize_parent_tag(ce)
    if reconciliation_parent is not None:
        if ce.rank.is_synonym:
            raise LintFixError(f"{ce}: synonym cannot use MaterializeParent")
        if ce.parent is not None:
            raise LintFixError(
                f"{ce}: MaterializeParent cannot be combined with a source-local parent"
            )
        if tag.parent_taxon_id is not None:
            raise LintFixError(
                f"{ce}: MaterializeParent cannot be combined with parent_taxon_id"
            )
        parent_name = reconciliation_parent.ce.mapped_name
        if parent_name is None:
            raise LintFixError(f"{ce}: reconciliation parent has not been materialized")
        return parent_name.taxon
    if ce.rank.is_synonym:
        if tag.parent_taxon_id is not None:
            raise LintFixError(
                f"{ce}: synonym Materialize tag cannot specify parent_taxon_id"
            )
        if ce.parent is None or ce.parent.mapped_name is None:
            raise LintFixError(f"{ce}: synonym parent has not been materialized")
        return ce.parent.mapped_name.taxon
    if ce.parent is None:
        if tag.parent_taxon_id is None:
            raise LintFixError(
                f"{ce}: root accepted entry requires Materialize.parent_taxon_id"
            )
        try:
            return Taxon.get(id=tag.parent_taxon_id)
        except Taxon.DoesNotExist as exc:
            raise LintFixError(
                f"{ce}: parent Taxon {tag.parent_taxon_id} no longer exists"
            ) from exc
    if tag.parent_taxon_id is not None:
        raise LintFixError(
            f"{ce}: non-root accepted entry cannot specify parent_taxon_id"
        )
    if ce.parent.mapped_name is None:
        raise LintFixError(f"{ce}: accepted parent has not been materialized")
    return ce.parent.mapped_name.taxon


def _materialized_root_name(ce: ClassificationEntry, corrected_name: str) -> str:
    match ce.get_group():
        case Group.species:
            return corrected_name.rsplit(maxsplit=1)[-1]
        case Group.family:
            return helpers.strip_standard_suffixes(corrected_name)
        case Group.genus | Group.high:
            return corrected_name
        case _ as unreachable:
            assert_never(unreachable)


def _materialized_age(ce: ClassificationEntry, parent: Taxon) -> AgeClass:
    age_tags = list(ce.get_tags(ce.tags, ClassificationEntryTag.AgeClass))
    return age_tags[0].age if len(age_tags) == 1 else parent.age


def _materialized_nomenclature_status(ce: ClassificationEntry) -> NomenclatureStatus:
    statuses = set(get_applicable_nomenclature_statuses(ce))
    if not statuses:
        return NomenclatureStatus.available
    return min(statuses, key=models.name.lint.tags.nomenclature_status_priority)


def _citation_values_for_materialized_name(
    ce: ClassificationEntry, article: Article, authority: str | None
) -> dict[str, object]:
    author_source = (
        article.parent
        if article.issupplement() and article.parent is not None
        else article
    )
    article_authors = author_source.get_authors()
    if not article_authors:
        raise LintFixError(
            f"{ce}: original-citation materialization requires Article authors"
        )
    if authority is None:
        selected_authors = article_authors
    else:
        authority_names = re.split(r", | & ", authority)
        authors_by_name = {
            author.taxonomic_authority(): author for author in article_authors
        }
        try:
            selected_authors = [authors_by_name[name] for name in authority_names]
        except KeyError as exc:
            raise LintFixError(
                f"{ce}: authority author {exc.args[0]!r} is not an Article author"
            ) from exc
        if Person.join_authors(selected_authors) != authority:
            raise LintFixError(
                f"{ce}: cannot reproduce authority {authority!r} from Article authors"
            )
    return {
        "original_citation": article,
        "author_tags": tuple(
            AuthorTag.Author(person=author) for author in selected_authors
        ),
    }


def _materialized_original_citation_values(
    ce: ClassificationEntry,
) -> dict[str, object]:
    if not ce.has_tag(ClassificationEntryTag.OriginalCitation):
        return {}
    return {
        **_citation_values_for_materialized_name(ce, ce.article, ce.authority),
        "year": ce.article.year,
    }


def _materialize_base_name_author_tags(
    ce: ClassificationEntry,
) -> list[ClassificationEntryTag.MaterializeBaseNameAuthor]:  # type: ignore[name-defined]
    return sorted(
        ce.get_tags(ce.tags, ClassificationEntryTag.MaterializeBaseNameAuthor),
        key=lambda tag: tag.order,
    )


def _materialized_base_name_citation_values(
    ce: ClassificationEntry,
    tag: ClassificationEntryTag.MaterializeBaseName,  # type: ignore[name-defined]
) -> dict[str, object]:
    explicit_authors = _materialize_base_name_author_tags(ce)
    if tag.original_citation is not None:
        if explicit_authors:
            raise LintFixError(
                f"{ce}: MaterializeBaseNameAuthor is only allowed without an original-citation Article"
            )
        if tag.verbatim_citation is not None or tag.citation_group is not None:
            raise LintFixError(
                f"{ce}: verbatim_citation and citation_group are only allowed when original_citation is blank"
            )
        return {
            **_citation_values_for_materialized_name(
                ce, tag.original_citation, ce.authority
            ),
            "year": tag.original_citation.year,
        }
    if tag.verbatim_citation is None:
        raise LintFixError(
            f"{ce}: MaterializeBaseName without an Article requires verbatim_citation"
        )
    if tag.citation_group is None:
        raise LintFixError(
            f"{ce}: MaterializeBaseName without an Article requires citation_group"
        )
    if not explicit_authors:
        raise LintFixError(
            f"{ce}: MaterializeBaseName without an Article requires explicit authors"
        )
    orders = [author.order for author in explicit_authors]
    if orders != list(range(1, len(explicit_authors) + 1)):
        raise LintFixError(
            f"{ce}: MaterializeBaseNameAuthor orders must be contiguous starting at 1"
        )
    people = [author.person for author in explicit_authors]
    if len(people) != len(set(people)):
        raise LintFixError(f"{ce}: MaterializeBaseName authors must be unique")
    if ce.authority is None or Person.join_authors(people) != ce.authority:
        raise LintFixError(
            f"{ce}: explicit authors do not reproduce authority {ce.authority!r}"
        )
    return {
        "original_citation": None,
        "verbatim_citation": tag.verbatim_citation,
        "citation_group": tag.citation_group,
        "author_tags": tuple(AuthorTag.Author(person=person) for person in people),
    }


def _get_materialize_base_name_tag(
    ce: ClassificationEntry,
) -> ClassificationEntryTag.MaterializeBaseName | None:  # type: ignore[name-defined]
    tags = list(ce.get_tags(ce.tags, ClassificationEntryTag.MaterializeBaseName))
    return tags[0] if len(tags) == 1 else None


def _materialized_base_name_candidates(
    tag: ClassificationEntryTag.MaterializeBaseName,  # type: ignore[name-defined]
) -> Iterable[Name]:
    corrected_name = clean_original_name(tag.original_name)
    return Name.select_valid().filter(Name.corrected_original_name == corrected_name)


@dataclass(frozen=True)
class MaterializeClassificationEntry:
    """Guarded, persistent-only creation of the database objects requested by a CE."""

    target: ClassificationEntry
    tag: ClassificationEntryTag.Materialize  # type: ignore[name-defined]

    @property
    def is_virtual_safe(self) -> bool:
        return False

    def validate(self) -> bool:
        if self.tag not in self.target.tags:
            if self.target.mapped_name is not None:
                return False
            raise LintFixError(
                f"{self.target}: Materialize tag changed before object creation"
            )
        if self.target.mapped_name is not None:
            raise LintFixError(
                f"{self.target}: mapped_name was set before object creation"
            )
        base_name_tags = list(
            self.target.get_tags(
                self.target.tags, ClassificationEntryTag.MaterializeBaseName
            )
        )
        if len(base_name_tags) > 1:
            raise LintFixError(
                f"{self.target}: multiple MaterializeBaseName tags before object creation"
            )
        candidates = list(get_filtered_possible_mapped_names(self.target))
        if candidates:
            raise LintFixError(
                f"{self.target}: mapping candidates appeared before object creation: {candidates}"
            )
        if base_name_tag := _get_materialize_base_name_tag(self.target):
            base_candidates = list(_materialized_base_name_candidates(base_name_tag))
            if base_candidates:
                raise LintFixError(
                    f"{self.target}: base-Name candidates appeared before object creation: {base_candidates}"
                )
        _materialization_parent_taxon(self.target)
        return True

    def apply(self) -> None:
        ce = self.target
        parent_taxon = _materialization_parent_taxon(ce)
        corrected_name = ce.get_name_to_use_as_normalized_original_name()
        if corrected_name is None:
            raise LintFixError(f"{ce}: cannot infer a normalized name")
        common_name_values = {
            "taxon": parent_taxon,
            "group": ce.get_group(),
            "root_name": _materialized_root_name(ce, corrected_name),
            "status": Status.synonym,
            "nomenclature_status": _materialized_nomenclature_status(ce),
            "original_name": ce.name,
            "corrected_original_name": corrected_name,
            "year": ce.year,
            "page_described": ce.page,
            "original_rank": ce.rank,
            "verbatim_citation": ce.citation,
            **_materialized_original_citation_values(ce),
        }
        if ce.rank.is_synonym:
            name = Name.create(**common_name_values)
        else:
            taxon = Taxon.create(
                valid_name=corrected_name,
                rank=ce.rank,
                age=_materialized_age(ce, parent_taxon),
                parent=parent_taxon,
            )
            base_name_tag = _get_materialize_base_name_tag(ce)
            if base_name_tag is None:
                common_name_values["taxon"] = taxon
                common_name_values["status"] = Status.valid
                name = Name.create(**common_name_values)
                taxon.base_name = name
            else:
                base_corrected_name = clean_original_name(base_name_tag.original_name)
                base_name = Name.create(
                    taxon=taxon,
                    group=ce.get_group(),
                    root_name=_materialized_root_name(ce, base_corrected_name),
                    status=Status.valid,
                    nomenclature_status=NomenclatureStatus.available,
                    original_name=base_name_tag.original_name,
                    corrected_original_name=base_corrected_name,
                    year=ce.year,
                    page_described=base_name_tag.page,
                    original_rank=base_name_tag.original_rank or ce.rank,
                    **_materialized_base_name_citation_values(ce, base_name_tag),
                )
                taxon.base_name = base_name
                current_article_values = _citation_values_for_materialized_name(
                    ce, ce.article, None
                )
                name = Name.create(
                    taxon=taxon,
                    group=ce.get_group(),
                    root_name=_materialized_root_name(ce, corrected_name),
                    status=Status.synonym,
                    nomenclature_status=NomenclatureStatus.name_combination,
                    original_name=ce.name,
                    corrected_original_name=corrected_name,
                    year=ce.article.year,
                    page_described=ce.page,
                    original_rank=ce.rank,
                    verbatim_citation=ce.citation,
                    tags=(NameTag.NameCombinationOf(base_name),),
                    **current_article_values,
                )
        ce.mapped_name = name
        ce.tags = tuple(  # type: ignore[assignment]
            tag
            for tag in ce.tags
            if tag != self.tag
            and not isinstance(tag, ClassificationEntryTag.MaterializeBaseName)
            and not isinstance(tag, ClassificationEntryTag.MaterializeBaseNameAuthor)
            and not isinstance(tag, ClassificationEntryTag.MaterializeParent)
        )


def _materialize_fix(ce: ClassificationEntry) -> LintFix:
    tag = _get_materialize_tag(ce)
    assert tag is not None
    return LintFix((MaterializeClassificationEntry(ce, tag),))


@LINT.add("materialize")
def materialize_classification_entry(
    ce: ClassificationEntry, cfg: LintConfig
) -> Iterable[LintResult]:
    tag = _get_materialize_tag(ce)
    if tag is None:
        return
    if ce.mapped_name is not None:
        satisfied_types = (
            ClassificationEntryTag.MaterializeBaseName,
            ClassificationEntryTag.MaterializeBaseNameAuthor,
            ClassificationEntryTag.MaterializeParent,
        )
        new_tags = tuple(
            existing
            for existing in ce.tags
            if existing != tag and not isinstance(existing, satisfied_types)
        )
        yield field_issue(
            f"remove satisfied materialization tags from {ce}", ce, "tags", new_tags
        )
        return
    if not must_have_mapped_name(ce):
        yield "Materialize tag is not allowed on an informal entry"
        return
    if ce.has_tag(ClassificationEntryTag.AuxiliaryName):
        yield "Materialize tag is not allowed on an AuxiliaryName entry"
        return
    base_name_tag = _get_materialize_base_name_tag(ce)
    if (
        ce.has_tag(ClassificationEntryTag.OriginalCitation)
        and base_name_tag is not None
    ):
        yield "MaterializeBaseName cannot be combined with OriginalCitation"
        return
    if base_name_tag is not None:
        if ce.rank.is_synonym:
            yield "MaterializeBaseName requires an accepted entry"
            return
        base_corrected_name = clean_original_name(base_name_tag.original_name)
        corrected_name = ce.get_name_to_use_as_normalized_original_name()
        if base_corrected_name == corrected_name:
            yield "MaterializeBaseName requires a different original spelling"
            return
        base_candidates = list(_materialized_base_name_candidates(base_name_tag))
        if base_candidates:
            yield f"MaterializeBaseName is blocked until original-name candidates are resolved: {base_candidates}"
            return
        try:
            _materialized_base_name_citation_values(ce, base_name_tag)
            _citation_values_for_materialized_name(ce, ce.article, None)
        except LintFixError as exc:
            yield str(exc)
            return
    if not ce.rank.is_synonym and not ce.rank.is_allowed_for_taxon:
        yield f"cannot materialize accepted Taxon at rank {ce.rank.name}"
        return
    candidates = list(get_filtered_possible_mapped_names(ce))
    if candidates:
        yield f"Materialize is blocked until mapping candidates are resolved: {candidates}"
        return
    reconciliation_parent = _get_materialize_parent_tag(ce)
    if reconciliation_parent is not None:
        if ce.rank.is_synonym:
            yield "synonym Materialize entry cannot use MaterializeParent"
            return
        if ce.parent is not None:
            yield "MaterializeParent cannot be combined with a source-local parent"
            return
        if tag.parent_taxon_id is not None:
            yield "MaterializeParent cannot be combined with parent_taxon_id"
            return
        if reconciliation_parent.ce == ce:
            yield "MaterializeParent cannot reference the same entry"
            return
        seen_parents = {ce}
        parent_entry = reconciliation_parent.ce
        while True:
            if parent_entry in seen_parents:
                yield "MaterializeParent cycle"
                return
            seen_parents.add(parent_entry)
            parent_instruction = _get_materialize_parent_tag(parent_entry)
            if parent_instruction is None:
                break
            parent_entry = parent_instruction.ce
        if reconciliation_parent.ce.rank.is_synonym:
            yield "MaterializeParent must reference an accepted entry"
            return
        if (
            reconciliation_parent.ce.mapped_name is None
            and _get_materialize_tag(reconciliation_parent.ce) is None
        ):
            yield "MaterializeParent entry must be mapped or carry its own Materialize tag"
            return
    if ce.rank.is_synonym:
        if tag.parent_taxon_id is not None:
            yield "synonym Materialize tag cannot specify parent_taxon_id"
            return
        if ce.parent is None:
            yield "synonym Materialize entry requires a source-local parent"
            return
    elif ce.parent is None and reconciliation_parent is None:
        if tag.parent_taxon_id is None:
            yield "root accepted Materialize entry requires parent_taxon_id"
            return
        try:
            Taxon.get(id=tag.parent_taxon_id)
        except Taxon.DoesNotExist:
            yield f"Materialize parent Taxon {tag.parent_taxon_id} does not exist"
            return
    elif ce.parent is not None and tag.parent_taxon_id is not None:
        yield "non-root accepted Materialize entry cannot specify parent_taxon_id"
        return
    parent = ce.parent
    if (
        parent is not None
        and parent.mapped_name is None
        and _get_materialize_tag(parent) is None
    ):
        yield "Materialize parent must be mapped or carry its own Materialize tag"
        return
    kind = "Name" if ce.rank.is_synonym else "Taxon and base Name"
    yield fixes_issue(f"materialize {kind} from {ce}", _materialize_fix(ce))


def must_have_mapped_name(ce: ClassificationEntry) -> bool:
    if ce.rank is Rank.informal:
        return False
    if ClassificationEntryTag.Informal in ce.tags:
        return False
    return True


def _expand_candidates(candidates: Iterable[Name]) -> Iterable[Name]:
    for nam in candidates:
        yield nam
        for tag in (
            models.name.NameTag.UnavailableVersionOf,
            models.name.NameTag.SubsequentUsageOf,
        ):
            target = nam.get_tag_target(tag)
            if target is not None:
                yield target


@LINT.add("mapped_name_inference", required_resources={LintResource.SLOW})
def check_mapped_name_inference(
    ce: ClassificationEntry, cfg: LintConfig, *, conservative: bool = False
) -> Iterable[LintResult]:
    if ce.mapped_name is None:
        return
    if not conservative:
        candidates = list(
            get_filtered_possible_mapped_names(ce, resolve_variants=False)
        )
    else:
        candidates = []
        for nam_or_pair in get_possible_mapped_names(ce):
            if isinstance(nam_or_pair, tuple):
                nam, _ = nam_or_pair
            else:
                nam = nam_or_pair
            candidates.append(nam)
    candidates = list(_expand_candidates(candidates))
    usages = list(ce.get_tags(ce.tags, ClassificationEntryTag.ReferencedUsage))
    if (
        usages
        and ce.get_group() is Group.species
        and (corrected_name := ce.get_corrected_name()) is not None
        and _matches_species_root_name(ce.mapped_name, corrected_name.split()[-1])
        and all(
            not tag.ce.is_invalid()
            and tag.ce.mapped_name is not None
            and tag.ce.mapped_name.resolve_variant(unavailable_version=False)
            == ce.mapped_name.resolve_variant(unavailable_version=False)
            for tag in usages
        )
    ):
        # An explicit, consistent earlier-usage link establishes nominal identity
        # more directly than heuristic matches to other homonyms. Tag lint still
        # checks the links themselves; this does not excuse spelling mismatches.
        return
    if (
        ce.rank.is_synonym
        and ce.get_group() is Group.species
        and (corrected_name := ce.get_corrected_name()) is not None
        and _matches_species_root_name(ce.mapped_name, corrected_name.split()[-1])
        and any(
            candidate.resolve_variant(unavailable_version=False)
            == ce.mapped_name.resolve_variant(unavailable_version=False)
            for candidate in candidates
        )
    ):
        # A synonym need not map to its exact combination. Keep spelling and
        # availability distinctions, and never equate taxonomic synonyms here.
        return
    if candidates and ce.mapped_name not in candidates:
        yield LintIssue(
            f"mapped_name {ce.mapped_name} not in inferred candidates {candidates}",
            hint=(
                "Double-check that the current mapped_name is correct. If it is, add an IgnoreLint tag."
            ),
        )
        if ce.rank.is_synonym and not LINT.is_ignoring_lint(
            ce, "mapped_name_inference"
        ):
            filtered_cands = list(
                get_filtered_possible_mapped_names(ce, resolve_variants=False)
            )
            if len(filtered_cands) == 1:
                best_cand = filtered_cands[0]
                if best_cand.resolve_variant() == ce.mapped_name.resolve_variant():
                    message = f"change mapped_name to inferred candidate {best_cand}"
                    yield field_issue(message, ce, "mapped_name", best_cand)


def get_allowed_family_group_names(nam: Name) -> Container[str]:
    allowed = []
    if nam.original_name is not None:
        allowed.append(nam.original_name)
        allowed.append(clean_original_name(nam.original_name))
    if nam.corrected_original_name is not None:
        allowed.append(nam.corrected_original_name)
    return allowed


@LINT.add("predates_mapped_name", required_resources={LintResource.SLOW})
def check_predates_mapped_name(
    ce: ClassificationEntry, cfg: LintConfig
) -> Iterable[LintResult]:
    if ce.mapped_name is None:
        return
    if ce.rank.is_synonym:
        return  # ignore synonyms for now
    if ce.article == ce.mapped_name.original_citation:
        # Different date precision on the Article and Name cannot make an
        # occurrence predate its own original publication.
        return
    if (ce.article.is_unpublished(), ce.article.get_date_object()) < (
        (
            ce.mapped_name.original_citation.is_unpublished()
            if ce.mapped_name.original_citation is not None
            else False
        ),
        ce.mapped_name.get_date_object(),
    ) and ce.article.get_date_object() < ce.mapped_name.get_date_object():
        yield LintIssue(
            f"predates mapped name {ce.mapped_name}",
            hint=(
                "Verify the nomenclature and dates. If this entry really predates the mapped name, "
                "is available, and refers to the same name, update the authorship of the linked name. "
                "Ensure there is also a ClassificationEntry for the previously attributed author, so the "
                "link remains preserved."
            ),
        )


@LINT.add("mapped_name")
def check_mapped_name(ce: ClassificationEntry, cfg: LintConfig) -> Iterable[LintResult]:
    if ce.mapped_name is not None:
        if (
            ce.page is None
            and ce.mapped_name.original_citation == ce.article
            and ce.mapped_name.page_described is not None
        ):
            yield field_issue(
                "mapped_name has page, but name has no page",
                ce,
                "page",
                ce.mapped_name.page_described,
            )
        # Don't worry about synonyms; if the source puts them in the "high" bucket but we decide
        # it's actually a family-group name, it's still correctly marked "synonym_high" in the source.
        if not ce.rank.is_synonym:
            if ce.get_group() is not ce.mapped_name.group:
                yield f"mapped_name group does not match: {ce.get_group()!r} vs {ce.mapped_name.group!r}"
            if target := ce.mapped_name.get_tag_target(
                models.name.NameTag.UnavailableVersionOf
            ):
                if _postdates_available_version(ce, ce.mapped_name, target):
                    message = (
                        f"mapped to unavailable version of {target}, but postdates it"
                    )
                    yield field_issue(message, ce, "mapped_name", target)

        corrected_name = ce.get_corrected_name()
        if corrected_name is None:
            return
        match ce.mapped_name.group:
            case Group.high | Group.genus:
                # root name and corrected original name are different in the case of justified emendations
                if corrected_name != ce.mapped_name.corrected_original_name:
                    yield f"mapped_name corrected_original_name does not match: {corrected_name} (CE) vs {ce.mapped_name.root_name} (name)"
                    if corrected_name == ce.mapped_name.root_name:
                        # Justified emendation; replace with emended version
                        emended_version = ce.mapped_name.get_tag_target(
                            models.name.NameTag.AsEmendedBy
                        )
                        if emended_version is not None:
                            message = f"mapped_name corrected_original_name does not match; change to emended version {emended_version}"
                            yield field_issue(
                                message, ce, "mapped_name", emended_version
                            )
            case Group.family:
                if corrected_name != ce.mapped_name.corrected_original_name:
                    yield f"mapped_name original_name does not match: {corrected_name} vs {ce.mapped_name.corrected_original_name}"
                    if cfg.interactive and getinput.yes_no(
                        f"Add new synonym for {ce}?"
                    ):
                        new_name = ce.add_family_group_synonym(ce.mapped_name.type)
                        if new_name is not None:
                            ce.mapped_name = new_name
            case Group.species:
                root_name = corrected_name.split()[-1]
                if not _matches_species_root_name(ce.mapped_name, root_name):
                    yield f"mapped_name root_name does not match: {root_name} vs {ce.mapped_name.root_name}"
                    if cfg.interactive and getinput.yes_no(
                        f"Add incorrect subsequent spelling for {ce}?"
                    ):
                        new_name = ce.add_incorrect_subsequent_spelling(ce.mapped_name)
                        if new_name is not None:
                            ce.mapped_name = new_name
                if (
                    ce.mapped_name.corrected_original_name != corrected_name
                    and not ce.rank.is_synonym
                ):
                    yield f"mapped_name corrected_original_name does not match: {corrected_name} vs {ce.mapped_name.corrected_original_name}"
                    mapped_root = ce.mapped_name.resolve_variant()
                    candidates = (
                        nam if nam.is_virtual else Name.resolve_reference(nam.id)
                        for nam in Name.select_valid().filter(
                            Name.taxon == ce.mapped_name.taxon,
                            Name.corrected_original_name == corrected_name,
                        )
                    )
                    alternatives = [
                        nam
                        for nam in candidates
                        if not nam.is_invalid()
                        and nam.taxon == ce.mapped_name.taxon
                        and nam.corrected_original_name == corrected_name
                        and nam.resolve_variant() == mapped_root
                        and not _emendation_postdates_source(ce, nam)
                        # Do not select an unavailable exact combination that
                        # this same lint would immediately replace again.
                        and not (
                            (
                                available := nam.get_tag_target(
                                    models.name.NameTag.UnavailableVersionOf
                                )
                            )
                            and _postdates_available_version(ce, nam, available)
                        )
                    ]
                    if alternatives:
                        alternatives = sorted(
                            alternatives, key=name_combination_name_sort_key
                        )
                        new_name = alternatives[0]
                        message = f"mapped_name corrected_original_name does not match; change to {new_name}"
                        yield field_issue(message, ce, "mapped_name", new_name)
    elif ce.has_tag(ClassificationEntryTag.Materialize):
        # The mapped Name is the declared output of the Materialize fix. Virtual
        # lint cannot safely create that persistent object, so do not reclassify
        # the derived absence as an unresolved issue.
        return
    elif must_have_mapped_name(ce):
        yield LintIssue(
            "missing mapped_name",
            hint=(
                "Determine whether the source uses a scientific name or a "
                "descriptive phrase. Use informal rank or the Informal tag for "
                "such an informal usage. An incidental name outside database "
                "coverage can warrant a documented IgnoreLint. Otherwise, consider creating "
                "a new Name."
            ),
        )


def _emendation_postdates_source(ce: ClassificationEntry, nam: Name) -> bool:
    # An ordinary combination or misspelling can be taken over by an earlier CE.
    # An emendation is a distinct act and cannot explain an earlier occurrence.
    return (
        nam.nomenclature_status in (
            NomenclatureStatus.justified_emendation,
            NomenclatureStatus.unjustified_emendation,
        )
        and nam.year is not None
        and ce.article.year is not None
        and nam.get_date_object() > ce.article.get_date_object()
    )


def _postdates_available_version(
    ce: ClassificationEntry, unavailable: Name, available: Name
) -> bool:
    source_year = ce.article.year
    available_year = available.year
    return (
        source_year is not None
        and available_year is not None
        and source_year >= available_year
        and ce.article != unavailable.original_citation
    )


def infer_mapped_name(ce: ClassificationEntry) -> Name | None:
    nams = list(get_filtered_possible_mapped_names(ce))
    if len(nams) == 1 and _mapping_needs_review(ce, nams[0]) is None:
        return nams[0]
    return None


def _mapping_needs_review(ce: ClassificationEntry, nam: Name) -> str | None:
    # A lone candidate may be only an epithet match. Do not apply a mapping
    # that would immediately conflict with an explicit citation in tag lint.
    for usage in ce.get_tags(ce.tags, ClassificationEntryTag.ReferencedUsage):
        cited = usage.ce.mapped_name
        if (
            cited is not None
            and not usage.ce.is_invalid()
            and cited.resolve_variant(misidentification=True)
            != nam.resolve_variant(misidentification=True)
        ):
            return f"conflicts with referenced usage {usage.ce}"
    # A sole spelling match is not sufficient to overwrite an explicit conflicting
    # attribution. Include the original nominal author for ordinary combinations.
    if ce.authority is not None and ce.authority.replace(" and ", " & ") not in {
        nam.taxonomic_authority(),
        nam.resolve_variant().taxonomic_authority(),
    }:
        return f"does not match stated authority {ce.authority!r}"
    # A sole homonym can win without ever being scored, even when only
    # the epithet matches. A later combination can document an earlier
    # name, but not if the underlying nominal name is also later.
    if (
        nam.year
        and ce.article.year
        and nam.original_citation != ce.article
        and nam.numeric_year() > ce.article.numeric_year() > 0
    ):
        nominal = nam.resolve_variant(unavailable_version=False)
        if (
            nominal.year
            and nominal.original_citation != ce.article
            and nominal.numeric_year() > ce.article.numeric_year()
        ):
            return "was published after the source and has no earlier nominal basis"
    # The fallback to names of the enclosing taxon can match just an epithet,
    # e.g. a food plant listed in a mammal account. Keep the candidate visible
    # but require evidence for an otherwise unknown generic combination.
    if (
        ce.rank is Rank.synonym_species
        and ce.authority is None
        and ce.year is None
        and ce.parent is not None
        and ce.parent.mapped_name is not None
        and (corrected := ce.get_corrected_name())
        and " " in corrected
    ):
        genus = corrected.split()[0]
        if not (nam.corrected_original_name or "").startswith(genus + " ") and not any(
            Name.select_valid().filter(
                Name.group == Group.genus, Name.root_name == genus
            )
        ):
            return f"matches an epithet under unrecognized genus {genus!r}"
    return None


def _matches_species_root_name(nam: Name, root_name: str) -> bool:
    return root_name in nam.get_root_name_forms() or (
        nam.corrected_original_name is not None
        and root_name == nam.corrected_original_name.split()[-1]
    )


def get_genera_with_shared_species(genera: Iterable[Name]) -> Iterable[Taxon]:
    taxa = set()
    for genus in genera:
        try:
            taxa.add(genus.taxon.parent_of_rank(Rank.genus))
        except ValueError:
            pass
        for nam in Name.select_valid().filter(
            Name.group == Group.species, Name.original_parent == genus
        ):
            try:
                taxa.add(nam.taxon.parent_of_rank(Rank.genus))
            except ValueError:
                pass
    return taxa


def _get_child_and_grandchild_genera(taxon: Taxon) -> Iterable[Taxon]:
    # A genus can be placed directly under a very broad taxon, even Animalia.
    # Keep the fallback local rather than traversing that entire subtree.
    for child in taxon.get_children():
        if child.rank is Rank.genus:
            yield child
        for grandchild in child.get_children():
            if grandchild.rank is Rank.genus:
                yield grandchild


def get_filtered_possible_mapped_names(
    ce: ClassificationEntry, *, resolve_variants: bool = True
) -> Iterable[Name]:
    seen_names = set()
    candidates: list[CandidateName] = []
    for nam_or_pair in get_possible_mapped_names(ce):
        if isinstance(nam_or_pair, tuple):
            nam, metadata = nam_or_pair
        else:
            nam = nam_or_pair
            metadata = CandidateMetadata()
        if ce.is_virtual and not nam.is_virtual:
            nam = Name.resolve_reference(nam.id)
        if nam in seen_names or _emendation_postdates_source(ce, nam):
            continue
        seen_names.add(nam)
        candidates.append(CandidateName(ce, nam, metadata))
    if not candidates:
        return []
    if len(candidates) == 1:
        return [candidates[0].name]
    candidates = sorted(candidates, key=lambda c: c.get_score())
    best_score = candidates[0].get_score()
    matching = list(takewhile(lambda c: c.get_score() == best_score, candidates))
    synonym_root_name = None
    if ce.rank.is_synonym and ce.get_group() is Group.species:
        corrected_name = ce.get_corrected_name()
        if corrected_name is not None:
            synonym_root_name = corrected_name.split()[-1]
            matching = _prefer_synonym_spellings(
                matching, candidates, synonym_root_name
            )
    if len(matching) > 1 and resolve_variants:
        resolved: set[Name] = set()
        for candidate in matching:
            nam = candidate.name.resolve_variant()
            # Resolving tied spellings must not reintroduce the spelling mismatch
            # that selecting an existing variant just avoided.
            if (
                synonym_root_name is not None
                and _matches_species_root_name(candidate.name, synonym_root_name)
                and not _matches_species_root_name(nam, synonym_root_name)
            ):
                nam = candidate.name
            resolved.add(nam)
        return list(resolved)
    return [c.name for c in matching]


def _prefer_synonym_spellings(
    matching: list[CandidateName], candidates: list[CandidateName], root_name: str
) -> list[CandidateName]:
    # Synonyms can reuse an existing spelling in another combination. Preserve
    # the inferred nominal identity: an unrelated exact epithet must not displace
    # it merely because the original name has a different spelling.
    preferred: dict[Name, CandidateName] = {}
    for candidate in matching:
        alternatives = []
        if not _matches_species_root_name(candidate.name, root_name):
            nominal_name = candidate.name.resolve_variant()
            alternatives = [
                other
                for other in candidates
                if other.name.group is Group.species
                and _matches_species_root_name(other.name, root_name)
                and other.name.resolve_variant() == nominal_name
            ]
        if alternatives:
            best_score = alternatives[0].get_score()
            for other in alternatives:
                if other.get_score() != best_score:
                    break
                preferred[other.name] = other
        else:
            preferred[candidate.name] = candidate
    return list(preferred.values())


def print_candidate_report(ce: ClassificationEntry) -> None:
    candidates = []
    for nam_or_pair in get_possible_mapped_names(ce):
        if isinstance(nam_or_pair, tuple):
            nam, metadata = nam_or_pair
        else:
            nam = nam_or_pair
            metadata = CandidateMetadata()
        candidates.append(CandidateName(ce, nam, metadata))
    if not candidates:
        print(f"{ce}: no candidates found")
        return
    candidates = sorted(candidates, key=lambda c: c.get_score())
    print(f"{ce}: candidate mapped names:")
    for candidate in candidates:
        print(
            f"  Score {candidate.get_score():3}: {candidate.name} (metadata: {candidate.metadata})"
        )


@dataclass
class CandidateMetadata:
    is_direct_match: bool = False
    is_shared_genus: bool = False
    is_sister_genus: bool = False


@dataclass
class CandidateName:
    ce: ClassificationEntry
    name: Name
    metadata: CandidateMetadata
    _score: int | None = dataclass_field(init=False, default=None)

    def get_score(self) -> int:
        """Possible improvements:

        - Better homonym differentiation. A couple of genera with homonymous names get
          wrong scores because their parent taxon is informal (e.g., _Spectrum_ and some
          others in {Mammalia (Daudin 1802)}). We could perhaps look at the species in
          the genus (though that risks circularity), or at sister genera.
        - Better handling of cases where the same name is assigned to different authorities.
          It's a bit questionable what do here anyway. Example: {Carnivora Africa (Setzer 1971).pdf}
          has "_Vulpes_ Oken, 1816", but we map it to _Vulpes_ Frisch, 1775 (a valid name), not
          _Vulpes_ Oken, 1816 (which is unavailable). Maybe we should map it to the Oken name anyway?
        """
        if self._score is not None:
            return self._score
        score = 0
        corrected_name = self.ce.get_corrected_name()
        if corrected_name is None:
            corrected_name = self.ce.name
        ce_group = self.ce.get_group()
        if self.name.corrected_original_name != corrected_name:
            # Synonym entries can map to another combination of the same name.
            # An exact combination must not overwhelm authorship and context
            # when it belongs to a different homonym.
            score += 10 if self.ce.rank.is_synonym else 20

        if self.name.original_citation != self.ce.article or (
            self.ce.rank.is_synonym
            and self.name.corrected_original_name != corrected_name
        ):
            # A combination established by the enclosing account is not thereby
            # the name cited in an older synonym entry in that account.
            score += 50
        else:
            mapped_ce = self.name.get_mapped_classification_entry()
            if mapped_ce is not None and mapped_ce != self.ce:
                score += 50

        if self.name.group is not ce_group:
            score += 15
        associated_taxa = Taxon.select_valid().filter(Taxon.base_name == self.name)
        if not any(t.valid_name == corrected_name for t in associated_taxa):
            score += 2
        if self.ce.year is not None and self.ce.year not in [
            str(self.name.numeric_year()),
            str(self.name.resolve_variant().numeric_year()),
        ]:
            score += 10
        if self.ce.authority is not None and self.ce.authority.replace(
            " and ", " & "
        ) not in [
            self.name.taxonomic_authority(),
            self.name.resolve_variant().taxonomic_authority(),
        ]:
            score += 10

        # Should help distinguish homonyms
        associated_ces = [
            _get_parent_with_mapped_name(self.ce),
            _get_child_with_mapped_name(self.ce),
        ]
        for ce in associated_ces:
            if ce is not None and ce.mapped_name is not None:
                mapped_parent = ce.mapped_name.taxon
                for derived_field in ("class_", "order", "family"):
                    parent_parent = mapped_parent.get_derived_field(derived_field)
                    my_parent = self.name.taxon.get_derived_field(derived_field)
                    if my_parent != parent_parent:
                        score += 5
        if (
            self.name.group is not Group.family
            and self.name.nomenclature_status not in (
                NomenclatureStatus.name_combination,
                NomenclatureStatus.incorrect_subsequent_spelling,
            )
            and self.name.get_date_object() > self.ce.article.get_date_object()
        ):
            score += 10
        if (
            self.name.group is Group.family
            and self.name.original_rank is not self.ce.rank
        ):
            score += 5
        if self.name.nomenclature_status is NomenclatureStatus.misidentification:
            score += 5
        elif self.name.nomenclature_status is NomenclatureStatus.subsequent_usage:
            score += 3
        elif self.name.nomenclature_status in (
            NomenclatureStatus.name_combination,
            NomenclatureStatus.preoccupied,
            NomenclatureStatus.incorrect_subsequent_spelling,
            NomenclatureStatus.variant,
            NomenclatureStatus.unjustified_emendation,
        ):
            score += 1
        elif not self.name.nomenclature_status.can_preoccupy():
            score += 2
        if self.name.group is Group.species:
            if " " in corrected_name:
                genus_name, *_, root_name = corrected_name.split()
                if root_name != self.name.root_name:
                    score += 2
                if (
                    self.name.original_parent is None
                    or self.name.original_parent.corrected_original_name != genus_name
                ):
                    score += 2
                if (
                    not self.metadata.is_direct_match
                    and not self.metadata.is_shared_genus
                ):
                    score += 2
                name_genus_name, *_ = self.name.taxon.valid_name.split()
                if genus_name != name_genus_name:
                    score += 2
                name_original_parent = self.name.original_parent
                ce_parent = self.ce.parent_of_rank(Rank.genus)
                if (
                    name_original_parent is not None
                    and ce_parent is not None
                    and ce_parent.mapped_name is not None
                ):
                    if name_original_parent != ce_parent.mapped_name:
                        score += 10
            elif self.name.root_name != corrected_name:
                score += 2

        if ce_group is Group.species and " " not in corrected_name:  # bare synonym
            if self.ce.parent is not None and self.ce.parent.mapped_name is not None:
                try:
                    ce_parent_species = self.ce.parent.mapped_name.taxon.parent_of_rank(
                        Rank.species
                    )
                except ValueError:
                    ce_parent_species = None
            else:
                ce_parent_species = None
            try:
                name_species = self.name.taxon.parent_of_rank(Rank.species)
            except ValueError:
                name_species = None
            if ce_parent_species is not None and name_species is not None:
                if ce_parent_species != name_species:
                    score += 5

        self._score = score
        return score


def _get_parent_with_mapped_name(ce: ClassificationEntry) -> ClassificationEntry | None:
    parent = ce.parent
    seen = {ce}
    while parent is not None:
        if parent in seen:
            break
        seen.add(parent)
        if parent.mapped_name is not None:
            return parent
        parent = parent.parent
    return None


def _get_child_with_mapped_name(ce: ClassificationEntry) -> ClassificationEntry | None:
    for child in ce.get_children():
        if child.mapped_name is not None:
            return child
    return None


def yield_family_names(possibilities: Iterable[Name]) -> Iterable[Name]:
    by_type: dict[Name, list[Name]] = defaultdict(list)
    for name in possibilities:
        if name.type is None:
            yield name
        else:
            by_type[name.type].append(name)
    for names in by_type.values():
        yield min(names, key=lambda n: n.get_date_object())


def get_possible_mapped_names(
    ce: ClassificationEntry,
) -> Iterable[Name | tuple[Name, CandidateMetadata]]:
    group = ce.get_group()
    corrected_name = ce.get_corrected_name()
    if corrected_name is None:
        return
    # SQL cannot return newly proposed Names. Score an explicit higher-group
    # or family-group match alongside persisted homonyms, as for species below.
    if (
        group in (Group.high, Group.family)
        and (mapped := ce.mapped_name) is not None
        and mapped.is_virtual
        and mapped.virtual_origin is None
        and mapped.group is group
        and not mapped.is_invalid()
        and mapped.corrected_original_name == corrected_name
    ):
        yield mapped
    if group is Group.high:
        yield from Name.select_valid().filter(
            Name.group == Group.high, Name.corrected_original_name == corrected_name
        )
        yield from Name.select_valid().filter(
            Name.group == Group.family, Name.corrected_original_name == corrected_name
        )
    elif group is Group.family:
        options = (ce.name, corrected_name)
        possibilies = Name.select_valid().filter(
            Name.group == Group.family,
            (
                Name.original_name.is_in(options)
                | Name.corrected_original_name.is_in(options)
            ),
        )
        names = list(possibilies)
        if names:
            yield from names
        else:
            root_name = helpers.strip_standard_suffixes(ce.name)
            possibilies = Name.select_valid().filter(
                Name.group == Group.family, Name.root_name == root_name
            )
            yield from possibilies
        yield from Name.select_valid().filter(
            Name.group == Group.high, Name.corrected_original_name == corrected_name
        )
    elif group is Group.genus:
        yield from Name.select_valid().filter(
            Name.group == Group.genus, Name.corrected_original_name == corrected_name
        )
    elif group is Group.species:
        if " " in corrected_name:
            yield from get_species_group_mapped_names(ce, corrected_name)
        else:
            yield from bare_synonym_mapped_names(ce, corrected_name)


def bare_synonym_mapped_names(
    ce: ClassificationEntry, corrected_name: str
) -> Iterable[Name]:
    if ce.parent is None or ce.parent.mapped_name is None:
        return
    try:
        taxon = ce.parent.mapped_name.taxon.parent_of_rank(Rank.species)
    except ValueError:
        return
    nams = taxon.all_names()
    direct_candidates = list(
        get_candidates_from_names_for_bare_synonym(
            nams, ce, corrected_name, check_year=False
        )
    )
    yield from direct_candidates
    if taxon.parent is not None and taxon.parent.parent is not None:
        parent_nams = taxon.parent.parent.all_names()
        parent_candidates = list(
            get_candidates_from_names_for_bare_synonym(parent_nams, ce, corrected_name)
        )
        yield from parent_candidates
    else:
        parent_candidates = []
    if ce.year and ce.authority:
        matching_year_candidates = [
            nam
            for nam in Name.select_valid().filter(
                Name.group == Group.species,
                Name.root_name == corrected_name,
                Name.year.startswith(ce.year),
            )
            if ce.authority in nam.taxonomic_authority()
        ]
        yield from matching_year_candidates
    else:
        matching_year_candidates = []
    if direct_candidates or parent_candidates or matching_year_candidates:
        return
    yield from get_candidates_from_names_for_bare_synonym(
        nams, ce, corrected_name, fuzzy=True
    )


def get_candidates_from_names_for_bare_synonym(
    nams: Iterable[Name],
    ce: ClassificationEntry,
    corrected_name: str,
    *,
    fuzzy: bool = False,
    check_year: bool = True,
) -> Iterable[Name]:
    for nam in nams:
        if fuzzy:
            condition = (
                models.name_complex.normalize_root_name_for_homonymy(
                    corrected_name, nam.species_name_complex
                )
                == nam.get_normalized_root_name_for_homonymy()
            )
        else:
            condition = corrected_name in nam.get_root_name_forms()
        if not condition:
            continue
        if check_year and ce.year is not None:
            try:
                ce_year = int(ce.year)
            except ValueError:
                pass
            else:
                nam_year = nam.numeric_year()
                nam_origin_year = nam.resolve_variant().numeric_year()
                if abs(ce_year - nam_year) > 10 or abs(ce_year - nam_origin_year) > 10:
                    continue
        yield nam


def get_species_group_mapped_names(
    ce: ClassificationEntry, corrected_name: str
) -> Iterable[tuple[Name, CandidateMetadata]]:
    count = 0
    # New proposal Names are absent from database queries. Include an explicitly
    # mapped, exact-spelling proposal in the usual candidate scoring; persisted
    # Names (including virtual copies of them) are already returned below.
    mapped = ce.mapped_name
    if (
        mapped is not None
        and mapped.is_virtual
        and mapped.virtual_origin is None
        and mapped.group is Group.species
        and not mapped.is_invalid()
        and mapped.corrected_original_name == corrected_name
    ):
        count += 1
        yield mapped, CandidateMetadata(is_direct_match=True)
    for nam in Name.select_valid().filter(
        Name.group == Group.species, Name.corrected_original_name == corrected_name
    ):
        count += 1
        yield nam, CandidateMetadata(is_direct_match=True)
    for taxon in Taxon.select_valid().filter(Taxon.valid_name == corrected_name):
        count += 1
        yield taxon.base_name, CandidateMetadata(is_direct_match=True)
    if count == 0:
        genus_name, *_, root_name = corrected_name.split()
        normalized_root_name = models.name_complex.normalize_root_name_for_homonymy(
            root_name, None
        )
        genus_candidates = Name.select_valid().filter(
            Name.group == Group.genus, Name.root_name == genus_name
        )
        shared_genera = list(get_genera_with_shared_species(genus_candidates))
        for genus in shared_genera:
            for nam in genus.all_names():
                if nam.group == Group.species and _root_name_matches(
                    nam, normalized_root_name
                ):
                    count += 1
                    yield nam, CandidateMetadata(is_shared_genus=True)
        if count == 0:
            parents = {
                genus.parent for genus in shared_genera if genus.parent is not None
            }
            sister_genera = {
                genus
                for parent in parents
                for genus in _get_child_and_grandchild_genera(parent)
            }
            for genus in sister_genera:
                if genus in shared_genera:
                    continue
                for nam in genus.all_names():
                    if nam.group == Group.species and _root_name_matches(
                        nam, normalized_root_name
                    ):
                        count += 1
                        yield nam, CandidateMetadata(is_sister_genus=True)

    if ce.rank is not None and ce.rank.is_synonym:
        root_name = corrected_name.rsplit(maxsplit=1)[-1]
        normalized_root_name = models.name_complex.normalize_root_name_for_homonymy(
            root_name, None
        )
        # Exact combinations can be homonyms. Consider the existing mapping,
        # subject to normal scoring, even when a direct match exists.
        if (
            mapped is not None
            and not mapped.is_invalid()
            and mapped.group is Group.species
            and _root_name_matches(mapped, normalized_root_name)
        ):
            yield mapped, CandidateMetadata()
        if (
            ce.parent is not None
            and ce.parent.mapped_name is not None
            and (mapped is None or ce.authority is not None or ce.year is not None)
        ):
            # Help infer missing mappings or disambiguate explicit citations.
            # A historical account may lump distinct nominal names: without
            # citation metadata, its modern taxon should not displace an
            # existing synonym mapping merely because it contains this epithet.
            try:
                taxon = ce.parent.mapped_name.taxon.parent_of_rank(Rank.species)
            except ValueError:
                pass
            else:
                for nam in taxon.all_names():
                    if nam.group is Group.species and _root_name_matches(
                        nam, normalized_root_name
                    ):
                        yield nam, CandidateMetadata()


def _root_name_matches(nam: Name, root_name: str) -> bool:
    if nam.root_name == root_name:
        return True
    if nam.get_normalized_root_name_for_homonymy() == root_name:
        return True
    normalized_without_sc = models.name_complex.normalize_root_name_for_homonymy(
        nam.root_name, None
    )
    return normalized_without_sc == root_name


@LINT.add("corrected_name")
def check_corrected_name(
    ce: ClassificationEntry, cfg: LintConfig
) -> Iterable[LintResult]:
    if ce.rank is Rank.informal or ClassificationEntryTag.Informal in ce.tags:
        return
    corrected_name = ce.get_corrected_name()
    if corrected_name is None:
        if not re.search(r"^[A-Z]\. ", ce.name):
            others = list(
                ClassificationEntry.select_valid().filter(
                    ClassificationEntry.name == ce.name,
                    ClassificationEntry.rank == ce.rank,
                    ClassificationEntry.id != ce.id,
                )
            )
            if others:
                corrected_names_list = [other.get_corrected_name() for other in others]
                corrected_names = {cn for cn in corrected_names_list if cn is not None}
                if len(corrected_names) == 1:
                    other_corrected_name = corrected_names.pop()
                    message = (
                        f"infer corrected name from other CE: {other_corrected_name}"
                    )
                    tag = ClassificationEntryTag.NormalizedName(other_corrected_name)
                    yield add_tag_issue(message, ce, tag)
                    return
        yield "cannot infer corrected name; add NormalizedName tag"
        return
    if ce.get_corrected_name_without_tags() is None and not re.search(
        r"^[A-Z]\. ", ce.name
    ):
        earliest_other = list(
            ClassificationEntry.select_valid()
            .filter(
                ClassificationEntry.name == ce.name, ClassificationEntry.rank == ce.rank
            )
            .order_by(ClassificationEntry.id)
            .limit(1)
        )
        if earliest_other and earliest_other[0].id != ce.id:
            if corrected_name != earliest_other[0].get_corrected_name():
                yield f"corrected name {corrected_name} differs from earlier CE {earliest_other[0]}: {earliest_other[0].get_corrected_name()}"

    if ce.rank is Rank.division:
        if not re.fullmatch(r"[A-Z][a-z]+ Division", corrected_name):
            yield f"incorrect division name format: {corrected_name}"
    else:
        group = ce.get_group()
        match group:
            case Group.species:
                if ce.rank.is_synonym and re.fullmatch(r"[a-z]+", corrected_name):
                    return
                max_epithets = 4 if ce.rank is Rank.infrasubspecific else 3
                if not re.fullmatch(
                    rf"[A-Z][a-z]+( (?:[a-z]+|[a-z]-[a-z]+)){{1,{max_epithets}}}",
                    corrected_name,
                ):
                    yield f"incorrect species name format: {corrected_name}"
            case Group.high:
                if not re.fullmatch(
                    models.name.lint.original_name.CON_HIGH_REGEX, corrected_name
                ):
                    yield f"incorrect name format: {corrected_name}"
            case Group.family | Group.genus:
                if not re.fullmatch(
                    models.name.lint.original_name.CON_REGEX, corrected_name
                ):
                    yield f"incorrect name format: {corrected_name}"
            case _:
                assert_never(group)


@LINT.add("page_link", requires_network=True)
def check_must_have_page_link(
    ce: ClassificationEntry, cfg: LintConfig
) -> Iterable[str]:
    if not ce.article.has_bhl_link_with_pages():
        return
    pages_with_links = _get_existing_page_links(ce)
    for page in models.name.page.get_unique_page_text(ce.page):
        if page not in pages_with_links:
            yield f"must have authority page link for {page}"


@LINT.add("check_bhl_page", requires_network=True)
def check_bhl_page(ce: ClassificationEntry, cfg: LintConfig) -> Iterable[LintResult]:
    wrong_bhl_pages = ce.article.has_tag(ArticleTag.BHLWrongPageNumbers)
    for tag in ce.get_tags(ce.tags, ClassificationEntryTag.PageLink):
        parsed = urlparse.parse_url(tag.url)
        if not isinstance(parsed, urlparse.BhlPage):
            continue
        if wrong_bhl_pages:
            page_metadata = bhl.get_page_metadata(parsed.page_id)
            try:
                page_number = page_metadata["PageNumbers"][0]["Number"]
            except LookupError:
                pass
            else:
                if page_number == tag.page:
                    yield f"page number {tag.page} matches BHL data for {tag.url}, but {ce.article} is marked as having wrong page numbers"
        if ce.article.url is None:
            yield LintIssue(
                f"name has BHL page, but original citation has no URL: {ce.article}",
                hint=BHL_MISSING_URL_HINT,
            )
            continue
        parsed_url = urlparse.parse_url(ce.article.url)
        if not isinstance(parsed_url, urlparse.BhlUrl):
            yield f"name has BHL page, but citation has non-BHL URL {ce.article.url}"
            continue
        yield from _check_bhl_item_matches(ce, tag)
        yield from _check_bhl_bibliography_matches(ce, tag)


def _check_bhl_item_matches(
    ce: ClassificationEntry,
    tag: ClassificationEntryTag.PageLink,  # type: ignore[name-defined]
) -> Iterable[LintResult]:
    item_id = bhl.get_bhl_item_from_url(tag.url)
    if item_id is None:
        yield f"cannot find BHL item for {tag.url}"
        return
    if ce.article.url is None:
        return
    citation_item_ids = list(ce.article.get_possible_bhl_item_ids())
    if not citation_item_ids:
        return
    if item_id not in citation_item_ids:
        yield LintIssue(
            f"BHL item mismatch: {item_id} (name) not in {citation_item_ids} (citation)",
            hint=BHL_ITEM_MISMATCH_HINT,
        )


def _check_bhl_bibliography_matches(
    ce: ClassificationEntry,
    tag: ClassificationEntryTag.PageLink,  # type: ignore[name-defined]
) -> Iterable[str]:
    bibliography_id = bhl.get_bhl_bibliography_from_url(tag.url)
    if bibliography_id is None:
        if not bhl.is_item_missing_bibliography(tag.url):
            yield f"cannot find BHL bibliography for {tag.url}"
        return
    if ce.article.url is None:
        return
    citation_biblio_ids = list(ce.article.get_possible_bhl_bibliography_ids())
    if bibliography_id not in citation_biblio_ids:
        yield f"BHL item mismatch: {bibliography_id} (name) not in {citation_biblio_ids} (citation)"


def _should_look_for_page_links(ce: ClassificationEntry) -> bool:
    if not ce.page:
        return False
    pages = models.name.page.get_unique_page_text(ce.page)
    pages_with_links = _get_existing_page_links(ce)
    return not all(page in pages_with_links for page in pages)


def _maybe_add_bhl_page(
    ce: ClassificationEntry, cfg: LintConfig, page_obj: bhl.PossiblePage
) -> Iterable[LintResult]:
    message = f"inferred BHL page {page_obj}"
    tag = ClassificationEntryTag.PageLink(
        url=page_obj.page_url, page=str(page_obj.page_number)
    )
    yield add_tag_issue(message, ce, tag)
    print(page_obj.page_url)


@LINT.add("infer_bhl_page", requires_network=True)
def infer_bhl_page(ce: ClassificationEntry, cfg: LintConfig) -> Iterable[LintResult]:
    if not _should_look_for_page_links(ce):
        if cfg.verbose:
            print(f"{ce}: Skip because no page or enough tags")
        return
    confident_candidates = [
        page
        for page in get_candidate_bhl_pages(ce, verbose=cfg.verbose)
        if page.is_confident
    ]
    for _, group_iter in itertools.groupby(
        confident_candidates, lambda page: page.page_number
    ):
        group = list(group_iter)
        if len(group) == 1:
            yield from _maybe_add_bhl_page(ce, cfg, group[0])
        else:
            if cfg.verbose or cfg.manual_mode:
                print(f"Reject for {ce} because multiple pages with name:")
                for page_obj in group:
                    print(page_obj.page_url)
            if cfg.manual_mode:
                ce.display()
                ce.article.display()
                for page_obj in group:
                    if not _should_look_for_page_links(ce):
                        break
                    print(page_obj.page_url)
                    subprocess.check_call(["open", page_obj.page_url])
                    if getinput.yes_no(
                        "confirm? ", callbacks=ce.get_wrapped_adt_callbacks()
                    ):
                        yield from _maybe_add_bhl_page(ce, cfg, page_obj)
                        break


def get_candidate_bhl_pages(
    ce: ClassificationEntry, *, verbose: bool = False
) -> Iterable[bhl.PossiblePage]:
    tags = list(ce.get_tags(ce.tags, ClassificationEntryTag.PageLink))
    known_pages = [
        parsed_url.page_id
        for tag in tags
        if isinstance((parsed_url := urlparse.parse_url(tag.url)), urlparse.BhlPage)
    ]
    year = ce.article.numeric_year()
    contains_text: list[str] = [ce.name]
    known_item_id = ce.article.get_bhl_item_id()
    if known_item_id is None:
        if verbose:
            print(f"{ce}: Skip because no BHL item on article")
        return

    for page in models.name.page.get_unique_page_text(ce.page):
        possible_pages = list(
            bhl.find_possible_pages(
                [],
                year=year,
                start_page=page,
                contains_text=contains_text,
                known_item_id=known_item_id,
            )
        )
        possible_pages = [
            page for page in possible_pages if page.page_id not in known_pages
        ]
        confident_pages = [page for page in possible_pages if page.is_confident]
        if not confident_pages:
            if verbose:
                print(f"Reject for {ce} because no confident pages")
                for page_obj in possible_pages:
                    print(page_obj.page_url)
            yield from possible_pages
        else:
            yield from confident_pages


@LINT.add("infer_page_from_mapped_name")
def infer_page_from_mapped_name(
    ce: ClassificationEntry, cfg: LintConfig
) -> Iterable[LintResult]:
    if not _should_look_for_page_links(ce):
        return
    if ce.mapped_name is None:
        return
    if ce.article != ce.mapped_name.original_citation:
        return
    new_tags = [
        ClassificationEntryTag.PageLink(url=tag.url, page=tag.page)
        for tag in ce.mapped_name.type_tags
        if isinstance(tag, TypeTag.AuthorityPageLink)
        and tag.page in models.name.page.get_unique_page_text(ce.page)
    ]
    new_tags = [tag for tag in new_tags if tag not in ce.tags]
    if not new_tags:
        return
    for tag in new_tags:
        message = f"inferred page from mapped name {ce.mapped_name}: {tag}"
        yield add_tag_issue(message, ce, tag)


@LINT.add(
    "infer_page_from_other_names",
    clear_caches=online_pages.article_page_anchors.cache_clear,
)
def infer_page_from_other_names(
    ce: ClassificationEntry, cfg: LintConfig
) -> Iterable[LintResult]:
    if not _should_look_for_page_links(ce):
        if cfg.verbose:
            print(f"{ce}: not looking for BHL URL")
        return
    if ce.page is None:
        if cfg.verbose:
            print(f"{ce}: no page")
        return
    pages = sorted(
        set(models.name.page.get_unique_page_text(ce.page))
        - _get_existing_page_links(ce)
    )
    anchors = online_pages.anchored_pages(ce.article)
    for page in pages:
        other_ces = [
            ce
            for ce in ce.article.get_classification_entries().filter(
                ClassificationEntry.page.contains(page)
            )
            if ce.has_tag(ClassificationEntryTag.PageLink)
        ]
        inferred_pages = set(anchors.get(page, ()))
        for other_ce in other_ces:
            for tag in other_ce.get_tags(
                other_ce.tags, ClassificationEntryTag.PageLink
            ):
                if tag.page == page:
                    inferred_pages.add(online_pages.canonical_page_url(tag.url))
        if len(inferred_pages) != 1:
            if cfg.verbose:
                print(
                    f"{ce}: no single inferred page from other names ({inferred_pages})"
                )
            continue
        (url,) = inferred_pages
        tag = ClassificationEntryTag.PageLink(url=url, page=page)
        message = f"inferred URL {url} from another record in the same work (add {tag})"
        yield add_tag_issue(message, ce, tag)


@LINT.add("bhl_page_from_article", requires_network=True)
def infer_bhl_page_from_article(
    ce: ClassificationEntry, cfg: LintConfig
) -> Iterable[LintResult]:
    if not _should_look_for_page_links(ce):
        if cfg.verbose:
            print(f"{ce}: not looking for BHL URL")
        return
    if ce.page is None:
        if cfg.verbose:
            print(f"{ce}: no page described")
        return
    art = ce.article
    if art is None or art.url is None:
        if cfg.verbose:
            print(f"{ce}: no original citation or URL")
        return
    page_links = _get_existing_page_links(ce)
    for page_described in models.name.page.get_unique_page_text(ce.page):
        if page_described in page_links:
            continue
        maybe_pair = infer_bhl_page_id(page_described, ce, art, cfg)
        if maybe_pair is not None:
            page_id, message = maybe_pair
            tag = ClassificationEntryTag.PageLink(
                url=f"https://www.biodiversitylibrary.org/page/{page_id}",
                page=page_described,
            )
            message = f"inferred BHL page {page_id} from {message} (add {tag})"
            yield add_tag_issue(message, ce, tag)


@LINT.add("page_link_from_scan", requires_network=True)
def infer_page_link_from_scan(
    ce: ClassificationEntry, cfg: LintConfig
) -> Iterable[LintResult]:
    pages = sorted(
        set(models.name.page.get_unique_page_text(ce.page))
        - _get_existing_page_links(ce)
    )
    for page, url in online_pages.infer_scan_pages(
        pages, article=ce.article, verbose=cfg.verbose
    ):
        yield add_tag_issue(
            f"inferred scan page {page}: {url}",
            ce,
            ClassificationEntryTag.PageLink(url=url, page=page),
        )


@LINT.add("infer_bhl_page_from_other_names", requires_network=True)
def infer_bhl_page_from_other_names(
    ce: ClassificationEntry, cfg: LintConfig
) -> Iterable[LintResult]:
    if not _should_look_for_page_links(ce):
        if cfg.verbose:
            print(f"{ce}: not looking for BHL URL")
        return
    if ce.page is None:
        if cfg.verbose:
            print(f"{ce}: no page")
        return
    # Just so we don't waste effort adding incorrect pages before the link has been
    # confirmed on the article.
    if not ce.article.has_bhl_link():
        if cfg.verbose:
            print(f"{ce}: original citation has no BHL link")
        return
    pages = models.name.page.get_unique_page_text(ce.page)
    for page in pages:
        other_names = [
            ce
            for ce in ce.article.get_classification_entries().filter(
                ClassificationEntry.page.contains(page)
            )
            if ce.has_tag(ClassificationEntryTag.PageLink)
        ]
        if not other_names:
            if cfg.verbose:
                print(f"{ce}: no other new names")
            return
        inferred_pages: set[int] = set()
        for other_nam in other_names:
            for tag in other_nam.get_tags(
                other_nam.tags, ClassificationEntryTag.PageLink
            ):
                inferred_page_id = maybe_infer_page_from_other_name(
                    cfg=cfg,
                    other_nam=other_nam,
                    url=tag.url,
                    my_page=page,
                    their_page=tag.page,
                    is_same_page=tag.page == page,
                )
                if inferred_page_id is not None:
                    inferred_pages.add(inferred_page_id)
        if len(inferred_pages) != 1:
            if cfg.verbose:
                print(
                    f"{ce}: no single inferred page from other names ({inferred_pages})"
                )
            continue
        (inferred_page_id,) = inferred_pages
        tag = ClassificationEntryTag.PageLink(
            url=f"https://www.biodiversitylibrary.org/page/{inferred_page_id}",
            page=page,
        )
        if tag in ce.tags:
            if cfg.verbose:
                print(f"{ce}: already has inferred tag {tag}")
            continue
        message = f"inferred BHL page {inferred_page_id} from other names (add {tag})"
        yield add_tag_issue(message, ce, tag)


def _get_existing_page_links(ce: ClassificationEntry) -> set[str]:
    return {tag.page for tag in ce.get_tags(ce.tags, ClassificationEntryTag.PageLink)}


@LINT.add("infer_page_from_name")
def infer_page_from_name(
    ce: ClassificationEntry, cfg: LintConfig
) -> Iterable[LintResult]:
    if ce.page is not None:
        return
    if ce.mapped_name is None:
        return
    if ce.mapped_name.page_described is None:
        return
    if ce.mapped_name.original_citation != ce.article:
        return
    message = f"inferred page from mapped name: {ce.mapped_name.page_described}"
    yield field_issue(message, ce, "page", ce.mapped_name.page_described)


_EXCLUDED_RANKS = [Rank.informal, Rank.informal_species, *SYNONYM_RANKS]


def _resolve_name(
    nam: Name,
    tags: tuple[type[models.name.NameTag], ...] = (
        models.name.NameTag.UnavailableVersionOf,
    ),
) -> Name:
    nam = nam.resolve_redirect()
    for tag in tags:
        if target := nam.get_tag_target(tag):
            return _resolve_name(target)
    return nam


def _get_ce_key(ce: ClassificationEntry) -> tuple[Rank, str] | None:
    corrected_name = ce.get_corrected_name()
    if corrected_name is None:
        return None
    group = ce.get_group()
    match group:
        case Group.family:
            grouped_rank = helpers.get_grouped_family_group_rank(
                ce.rank, corrected_name
            )
            return grouped_rank, corrected_name
        case Group.high:
            return Rank.unranked, corrected_name
        case Group.genus:
            return Rank.genus, corrected_name
        case Group.species:
            return Rank.species, corrected_name
        case _:
            assert_never(group)


@LINT.add("mapped_name_matches_other_ces", required_resources={LintResource.SLOW})
def check_mapped_name_matches_other_ces(
    ce: ClassificationEntry, cfg: LintConfig
) -> Iterable[LintResult]:
    if ce.mapped_name is None or ce.rank is Rank.informal or ce.rank.is_synonym:
        return
    group = ce.get_group()
    corrected_name = ce.get_corrected_name()
    if corrected_name is None:
        return
    ce_key = _get_ce_key(ce)
    if ce_key is None:
        return
    query = ClassificationEntry.select_valid().filter(
        ClassificationEntry.name == ce.name
    )
    if ce.is_virtual:
        # Queries return persisted rows even during virtual lint. Resolve peers
        # before comparing fields that may have changed in the proposal.
        peers: Iterable[ClassificationEntry] = (
            ClassificationEntry.resolve_reference(other_ce.id) for other_ce in query
        )
    else:
        # Keep the database-side filters for ordinary maintenance runs.
        # static analysis: ignore[incompatible_argument]
        peers = query.filter(
            ClassificationEntry.id != ce.id,
            ClassificationEntry.mapped_name != ce.mapped_name,
            ~ClassificationEntry.rank.is_in(_EXCLUDED_RANKS),
        )
    others = [
        other_ce
        for other_ce in peers
        if other_ce != ce
        and not other_ce.is_invalid()
        and other_ce.name == ce.name
        and other_ce.rank not in _EXCLUDED_RANKS
        and not LINT.is_ignoring_lint(other_ce, "mapped_name_matches_other_ces")
        and other_ce.mapped_name is not None
        and _resolve_name(other_ce.mapped_name) != _resolve_name(ce.mapped_name)
        and _get_ce_key(other_ce) == ce_key
    ]
    if others:
        yield LintIssue(
            f"mapped to {ce.mapped_name}, but other names are mapped differently:\n{'\n'.join(f' - {other!r}' for other in others)}",
            hint=(
                "Compare the authorities and taxa to check for homonyms. "
                "If the different mapping is correct for this usage, add an IgnoreLint tag explaining why."
            ),
        )
    if group != ce.mapped_name.group:
        possibilities = [
            nam
            for nam in ce.mapped_name.taxon.get_names()
            if nam.group == group and nam.corrected_original_name == corrected_name
        ]
        if len(possibilities) == 1:
            message = f"change to map to {possibilities[0]}"
            yield field_issue(message, ce, "mapped_name", possibilities[0])


def get_applicable_nomenclature_statuses(
    ce: ClassificationEntry,
) -> Iterable[NomenclatureStatus]:
    for tag in ce.tags:
        if isinstance(tag, ClassificationEntryTag.CECondition):
            yield tag.status
    if ce.rank is Rank.infrasubspecific:
        yield NomenclatureStatus.infrasubspecific
    yield from models.name.lint.tags.get_inherent_nomenclature_statuses_from_article(
        ce.article
    )


UNAVAILABLE_NAME_HINT = (
    "Check whether the reason for unavailability applies to this particular usage. "
    "Add CECondition only when supported here. A later usage may need a different "
    "Name."
)


@LINT.add("maps_to_unavailable")
def check_maps_to_unavailable(
    ce: ClassificationEntry, cfg: LintConfig
) -> Iterable[LintResult]:
    if ce.mapped_name is None or ce.rank.is_synonym:
        return
    mapped = ce.mapped_name.resolve_variant()
    if mapped.group is Group.high:
        return
    if not mapped.is_unavailable():
        return
    status = mapped.nomenclature_status
    if status in (
        NomenclatureStatus.fully_suppressed,
        NomenclatureStatus.misidentification,
        NomenclatureStatus.not_based_on_a_generic_name,
        NomenclatureStatus.based_on_homonym,
    ):
        return
    applicable_statuses = set(get_applicable_nomenclature_statuses(ce))
    if not applicable_statuses:
        yield LintIssue(
            f"mapped to unavailable name {mapped} (via {ce.mapped_name}), but lacks CECondition tag",
            hint=UNAVAILABLE_NAME_HINT,
        )
        return
    most_serious = min(
        applicable_statuses, key=models.name.lint.tags.nomenclature_status_priority
    )
    if models.name.lint.tags.nomenclature_status_priority(
        most_serious
    ) > models.name.lint.tags.nomenclature_status_priority(status):
        yield LintIssue(
            f"mapped to unavailable name {mapped} (via {ce.mapped_name}) of status {status}, but has less serious CECondition tag for status {most_serious}",
            hint=UNAVAILABLE_NAME_HINT,
        )


@LINT.add("condition_from_mapped")
def infer_condition_from_mapped(
    ce: ClassificationEntry, cfg: LintConfig
) -> Iterable[LintResult]:
    if ce.mapped_name is None or ce.mapped_name.original_citation != ce.article:
        return
    applicable_statuses = set(get_applicable_nomenclature_statuses(ce))
    name_tags = list(
        ce.mapped_name.get_tags(ce.mapped_name.tags, models.name.NameTag.Condition)
    )
    for tag in name_tags:
        if tag.status in applicable_statuses:
            continue
        new_tag = ClassificationEntryTag.CECondition(tag.status, comment=tag.comment)
        message = f"inferred CECondition tag from mapped name: {new_tag}"
        yield add_tag_issue(message, ce, new_tag)


# disabled for now because the ZooBank website is down and some of the entries
# seem dubious (e.g. Sorex minutus minutus); we may want to do this only manually,
# in cases where the ZooBank entry was manually verified to match the CE
@LINT.add("lsid_from_mapped", disabled=True)
def infer_lsid_from_mapped(
    ce: ClassificationEntry, cfg: LintConfig
) -> Iterable[LintResult]:
    if ce.mapped_name is None or ce.mapped_name.original_citation != ce.article:
        return
    for tag in ce.mapped_name.type_tags:
        if isinstance(tag, models.name.TypeTag.LSID):
            new_tag = ClassificationEntryTag.LSID(tag.text)
            if new_tag in ce.tags:
                continue
            message = f"inferred LSID from mapped name: {new_tag}"
            yield add_tag_issue(message, ce, new_tag)


def _needs_quote_review(text: str) -> bool:
    # Older Name records include entire editorial summaries in brackets.
    # A bracketed passage might be original, but don't infer a quotation
    # without review. Allow inline glosses and source-original markings.
    return (
        re.fullmatch(r"\[[^\[\]]+\]", text.strip()) is not None
        or detail_lint.paraphrase_signal(text) is not None
    )


@LINT.add("from_mapped")
def infer_data_from_mapped(
    ce: ClassificationEntry, cfg: LintConfig
) -> Iterable[LintResult]:
    if ce.mapped_name is None:
        return
    tag_name = ce.mapped_name.resolve_variant(unavailable_version=False)
    for tag_type, ce_tag in SOURCE_ABSENCE_TAG_TO_CE_TAG.items():
        if any(
            tag.source == ce.article
            for tag in tag_name.get_tags(
                tag_name.type_tags, SOURCE_ABSENCE_TAG_TO_DETAIL_TAG[tag_type]
            )
        ):
            if ce_tag in ce.tags:
                yield remove_tag_issue(
                    f"{ce_tag} is contradicted by mapped name source data", ce, ce_tag
                )
            continue
        if ce_tag not in ce.tags and any(
            tag.source == ce.article
            for tag in tag_name.get_tags(tag_name.type_tags, tag_type)
        ):
            yield add_tag_issue(
                f"inferred source absence from mapped name: {ce_tag}", ce, ce_tag
            )
    if ce.mapped_name.get_mapped_classification_entry() != ce:
        return
    if ce.type_locality is None:
        tags = [
            tag
            for tag in ce.mapped_name.get_tags(
                ce.mapped_name.type_tags, models.name.TypeTag.LocationDetail
            )
            if tag.source == ce.article
        ]
        if len(tags) == 1:
            tag = tags[0]
            if _needs_quote_review(tag.text):
                yield f"verify locality quotation before copying from mapped name: {tag.text!r}"
            else:
                message = f"inferred type locality from mapped name: {tag}"
                yield field_issue(message, ce, "type_locality", tag.text)
        elif tags:
            message = f"multiple possible type localities from mapped name: {', '.join(f'"{tag.text}"' for tag in tags)}"
            yield message
    for tag_type, ce_tag_type in DETAIL_TAG_TO_CE_TAG.items():
        for detail in ce.mapped_name.get_tags(ce.mapped_name.type_tags, tag_type):
            if detail.source != ce.article or detail.classification_entry not in (
                None,
                ce,
            ):
                continue
            matching = [
                tag
                for tag in ce.get_tags(ce.tags, ce_tag_type)
                if detail_lint.normalized_text(tag)
                == detail_lint.normalized_text(detail)
            ]
            if not matching:
                if _needs_quote_review(detail.text):
                    yield f"verify {ce_tag_type.__name__} quotation before copying from mapped name: {detail.text!r}"
                    continue
                new_tag = ce_tag_type(
                    text=detail_lint.normalized_text(detail),
                    **{
                        field: getattr(detail, field)
                        for field in DETAIL_METADATA_FIELDS
                    },
                )
                message = f"inferred {ce_tag_type.__name__} from mapped name: {detail}"
                yield add_tag_issue(message, ce, new_tag)
            else:
                for tag in matching:
                    updated = tag
                    for field in DETAIL_METADATA_FIELDS:
                        value = getattr(detail, field)
                        current = getattr(tag, field)
                        if value is not None:
                            if current is None:
                                updated = updated.replace(**{field: value})
                            elif current != value:
                                yield f"{tag} has {field} {current!r} that does not match mapped name detail: {value!r}"
                    if updated != tag:
                        yield fixes_issue(
                            f"inferred detail metadata from mapped name: {detail}",
                            replace_tag_fix(ce, tag, updated),
                        )


@LINT.add("vacuous_type_locality")
def check_vacuous_type_locality(
    ce: ClassificationEntry, cfg: LintConfig
) -> Iterable[LintResult]:
    if ce.type_locality is None:
        return
    if models.name.lint.type_tags.is_empty_location_detail(ce.type_locality):
        message = f"type locality is vacuous: {ce.type_locality!r}"
        yield field_issue(message, ce, "type_locality", None)


@LINT.add("infer_duplicate")
def infer_duplicate(ce: ClassificationEntry, cfg: LintConfig) -> Iterable[LintResult]:
    possible_dupes = list(
        # Wrong type inference for <
        ClassificationEntry.select_valid().filter(  # static analysis: ignore[incompatible_argument]
            ClassificationEntry.id < ce.id,
            ClassificationEntry.article == ce.article,
            ClassificationEntry.name == ce.name,
            ClassificationEntry.parent == ce.parent,
            ClassificationEntry.mapped_name == ce.mapped_name,
            ClassificationEntry.rank == ce.rank,
        )
    )
    if not possible_dupes:
        return
    is_synonym = ce.rank.is_synonym
    possible_dupes = [
        other for other in possible_dupes if other.rank.is_synonym == is_synonym
    ]
    if ce.authority is not None:
        possible_dupes = [
            other for other in possible_dupes if other.authority == ce.authority
        ]
    if ce.year is not None:
        possible_dupes = [other for other in possible_dupes if other.year == ce.year]
    if len(possible_dupes) != 1:
        return
    dupe = possible_dupes[0]
    # A redirect copies tags, but it cannot preserve two independent source
    # records or distinguish cited usages. Report the pair for review instead.
    if (
        ce.raw_data != dupe.raw_data
        or ce.authority != dupe.authority
        or ce.year != dupe.year
    ):
        yield LintIssue(
            f"possible duplicate of {dupe} with different source data or attribution",
            hint=(
                "Compare the two passages, including attribution and how the author "
                "treats each usage. If they are separate substantive usages, keep "
                "both and use IgnoreLint with a comment identifying the distinction. "
                "Differences in transcription alone do not establish separate "
                "usages."
            ),
        )
        return
    message = f"merge into {dupe}"
    parts = []
    if dupe.page is not None:
        parts.append(dupe.page)
    if ce.page is not None and ce.page != dupe.page:
        parts.append(ce.page)
    yield fixes_issue(
        message,
        field_fix(dupe, "page", ", ".join(parts)),
        *(add_tag_fix(dupe, tag) for tag in ce.tags),
        field_fix(ce, "parent", dupe),
        field_fix(ce, "status", ClassificationEntryStatus.redirect),
    )


@LINT.add("check_page")
def check_page(ce: ClassificationEntry, cfg: LintConfig) -> Iterable[LintResult]:
    if ce.page is not None:
        new_page = yield from models.name.page.check_page(
            ce.page, get_raw_page_regex=ce.article.get_raw_page_regex
        )
        assert new_page is not None
        if new_page != ce.page:
            fixes = [field_fix(ce, "page", new_page)]
            for tag in ce.get_tags(ce.tags, ClassificationEntryTag.PageLink):
                if tag.page == ce.page:
                    fixes.append(
                        replace_tag_fix(
                            ce,
                            tag,
                            ClassificationEntryTag.PageLink(url=tag.url, page=new_page),
                        )
                    )
            yield fixes_issue(f"fixed page {ce.page!r} -> {new_page!r}", *fixes)


@LINT.add("matches_citation")
def check_matches_citation(ce: ClassificationEntry, cfg: LintConfig) -> Iterable[str]:
    if ce.page is None:
        return
    yield from models.name.lint.page_described.check_page_matches_citation(
        ce.article, ce.page
    )


@LINT.add("parent_rank")
def check_parent_rank(ce: ClassificationEntry, cfg: LintConfig) -> Iterable[LintResult]:
    if ce.parent is None:
        return
    if ce.has_tag(ClassificationEntryTag.AuxiliaryName):
        # Auxiliary CEs intentionally use a same-rank parent to point to the
        # primary CE that the source apparently intended. check_auxiliary_name
        # validates that relationship.
        return
    parent = ce.parent
    seen = set()
    while parent.rank is Rank.informal and parent.parent is not None:
        if parent.id in seen:
            return  # The parent_cycle lint reports this independently.
        seen.add(parent.id)
        parent = parent.parent
    match ce.rank:
        case Rank.subspecies | Rank.variety:
            if parent.rank is not Rank.species and not (
                ce.rank is Rank.variety and parent.rank is Rank.subspecies
            ):
                message = f"parent rank {ce.parent.rank.name} does not match child rank {ce.rank.name}"
                corrected_name = ce.get_corrected_name()
                new_parent = None
                if corrected_name is not None:
                    gen, sp, *_ = corrected_name.split()
                    expected_species = f"{gen} {sp}"
                    possible_parents = [
                        ce
                        for ce in ce.parent.get_children()
                        if ce.rank is Rank.species
                        and ce.get_corrected_name() == expected_species
                    ]
                    if len(possible_parents) == 1:
                        new_parent = possible_parents[0]
                        message += f"; change parent to {new_parent}"
                if new_parent is not None:
                    yield field_issue(message, ce, "parent", new_parent)
                else:
                    yield message


def find_referenced_usage(ce: ClassificationEntry) -> ClassificationEntry | None:
    if ce.mapped_name is None:
        return None
    possibilities = []
    resolved_mapped = ce.mapped_name.resolve_variant()
    for nam in ce.mapped_name.taxon.get_names():
        if nam.resolve_variant() != resolved_mapped:
            continue
        for mapped_ce in nam.get_classification_entries():
            author, year = mapped_ce.article.taxonomic_authority()
            if ce.year == year and ce.authority == author:
                possibilities.append(mapped_ce)
    if len(possibilities) == 1:
        return possibilities[0]
    return None


def get_possible_years(*objs: Article | Name) -> Iterable[int]:
    for obj in objs:
        match obj:
            case Article() as art:
                yield art.numeric_year()
                for tag in art.get_tags(art.tags, ArticleTag.KnownAlternativeYear):
                    yield int(tag.year)
            case Name() as nam:
                yield nam.numeric_year()
                if nam.original_citation is not None:
                    yield from get_possible_years(nam.original_citation)


def is_acceptable_year(
    my_year: int, alternatives: Collection[Article | Name]
) -> str | None:
    possible_years = set(get_possible_years(*alternatives))
    if not any(abs(my_year - possible_year) <= 2 for possible_year in possible_years):
        return f"year {my_year} does not match {possible_years} (from {alternatives})"
    return None


@LINT.add("needs_referenced_usage")
def check_needs_referenced_usage(
    ce: ClassificationEntry, cfg: LintConfig
) -> Iterable[LintResult]:
    usages = list(ce.get_tags(ce.tags, ClassificationEntryTag.ReferencedUsage))
    if usages:
        if ce.year is not None and ce.year.isnumeric():
            message = is_acceptable_year(
                int(ce.year), [tag.ce.article for tag in usages]
            )
            if message is not None:
                yield f"{message} for referenced usages {[tag.ce for tag in usages]}"
    else:
        if ce.mapped_name is None:
            return
        if _should_ignore_referenced_usage_check(ce, cfg):
            return
        if ce.year is not None and ce.year.isnumeric():
            my_year = int(ce.year)
            possible_names = {ce.mapped_name, ce.mapped_name.resolve_variant()}
            message = is_acceptable_year(my_year, possible_names)
            if message is not None:
                referenced_usage = find_referenced_usage(ce)
                if referenced_usage is not None:
                    message += f" (maybe {referenced_usage}?)"
                    yield add_tag_issue(
                        message,
                        ce,
                        ClassificationEntryTag.ReferencedUsage(referenced_usage),
                    )
                else:
                    yield message


def _should_ignore_referenced_usage_check(
    ce: ClassificationEntry, cfg: LintConfig
) -> bool:
    if cfg.enable_all:
        return False
    # TODO: make this return False more often
    if LINT.is_ignoring_lint(ce, "needs_referenced_usage"):
        return False
    if ce.get_group() is Group.family:
        return True
    return False


@LINT.add("original_parent_matches")
def original_parent_matches(ce: ClassificationEntry, cfg: LintConfig) -> Iterable[str]:
    if ce.mapped_name is None:
        return
    if ce.mapped_name.group is not Group.species:
        return
    if ce.rank.is_synonym:
        return
    mapped_original_parent = ce.mapped_name.original_parent
    if mapped_original_parent is None:
        return
    ce_parent_genus = ce.get_original_parent_ce()
    if ce_parent_genus is None or ce_parent_genus.mapped_name is None:
        return
    tag_classes = (
        models.name.NameTag.UnavailableVersionOf,
        models.name.NameTag.MisidentificationOf,
        models.name.NameTag.SubsequentUsageOf,
    )
    # Historical generic spellings and emendations may differ between the
    # species combination and its source heading without changing identity.
    source_parent = _resolve_name(ce_parent_genus.mapped_name, tag_classes)
    original_parent = _resolve_name(mapped_original_parent, tag_classes)
    if source_parent.resolve_variant(
        tags=MISSPELLING_TAGS
    ) != original_parent.resolve_variant(tags=MISSPELLING_TAGS):
        message = f"original parent genus {mapped_original_parent} does not match CE parent genus {ce_parent_genus.mapped_name}"
        yield message


@LINT.add("detail_pages")
def infer_detail_pages(
    obj: ClassificationEntry, cfg: LintConfig
) -> Iterable[LintResult]:
    yield from detail_lint.infer_detail_pages(obj)


@LINT.add("detail_paraphrase")
def check_detail_paraphrase(obj: ClassificationEntry, cfg: LintConfig) -> Iterable[str]:
    yield from detail_lint.check_detail_paraphrase(obj)


@LINT.add("duplicate_details")
def check_duplicate_details(
    obj: ClassificationEntry, cfg: LintConfig
) -> Iterable[LintResult]:
    yield from detail_lint.clean_duplicate_details(obj)


@LINT.add(
    "detail_pages_from_text",
    required_resources={LintResource.SLOW},
    clear_caches=detail_pages.clear_caches,
)
def infer_detail_pages_from_text(
    obj: ClassificationEntry, cfg: LintConfig
) -> Iterable[LintResult]:
    yield from detail_lint.infer_detail_pages_from_text(obj, cfg)
