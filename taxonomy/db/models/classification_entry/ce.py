"""Entries in a published classification."""

import datetime
import enum
import re
from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
from types import MappingProxyType
from typing import (
    TYPE_CHECKING,
    Any,
    ClassVar,
    Literal,
    NotRequired,
    Self,
    TypeAlias,
    Union,
)

from clirm import DoesNotExist, Field, Query

from taxonomy import command_set, events, getinput
from taxonomy.adt import ADT
from taxonomy.db import constants, helpers, models
from taxonomy.db.constants import (
    URL,
    Group,
    Managed,
    Markdown,
    NomenclatureStatus,
    Rank,
    SourceDetailText,
    SourceLanguage,
    SpecimenDetailText,
)
from taxonomy.db.models.article import Article
from taxonomy.db.models.article.article import ArticleTag
from taxonomy.db.models.base import ADTField, BaseModel, LintConfig, TextOrNullField
from taxonomy.db.models.citation_group import CitationGroup
from taxonomy.db.models.lint_types import LintResult
from taxonomy.db.models.person import Person


class ClassificationEntryStatus(enum.Enum):
    valid = 0
    removed = 6
    redirect = 7


class ClassificationEntry(BaseModel):
    creation_event = events.Event["ClassificationEntry"]()
    save_event = events.Event["ClassificationEntry"]()
    call_sign = "CE"
    label_field = "name"
    clirm_table_name = "classification_entry"
    fields_without_completers: ClassVar[set[str]] = {"raw_data"}

    article = Field[Article]("article_id", related_name="classification_entries")
    name = Field[str]()
    rank = Field[Rank]()
    status = Field[ClassificationEntryStatus](default=ClassificationEntryStatus.valid)
    parent = Field[Self | None]("parent_id", related_name="children")
    page = Field[str | None]()
    mapped_name = Field["models.Name | None"](
        "mapped_name_id", related_name="classification_entries"
    )
    authority = Field[str | None]()
    year = Field[str | None]()
    citation = Field[str | None]()
    type_locality = Field[str | None]()
    raw_data = TextOrNullField()
    tags = ADTField["ClassificationEntryTag"](is_ordered=False)

    @classmethod
    def add_validity_check(cls, query: Any) -> Any:
        return query.filter(
            ClassificationEntry.status != ClassificationEntryStatus.removed,
            ClassificationEntry.status != ClassificationEntryStatus.redirect,
        )

    def get_redirect_target(self) -> ClassificationEntry | None:
        if self.status is not ClassificationEntryStatus.redirect:
            return None
        return self.parent

    def is_invalid(self) -> bool:
        return self.status in (
            ClassificationEntryStatus.removed,
            ClassificationEntryStatus.redirect,
        )

    def should_skip(self) -> bool:
        return self.status in (
            ClassificationEntryStatus.removed,
            ClassificationEntryStatus.redirect,
        )

    def edit(self) -> None:
        self.fill_field("tags")

    def merge(self, other: ClassificationEntry | None = None) -> None:
        if other is None:
            other = ClassificationEntry.getter(None).get_one("target> ")
            if other is None:
                return
        if self == other:
            print("Cannot merge with self.")
            return
        self.parent = other
        self.status = ClassificationEntryStatus.redirect

    def numeric_page(self) -> int:
        return helpers.to_int(self.page)

    def set_page(self, page: str | None = None) -> None:
        existing = self.page
        if page is None:
            page = self.getter("page").get_one_key("page> ", default=existing or "")
            if page is None:
                return
        if existing is not None:

            def adjust_tag(tag: ADT) -> ADT:
                if (
                    isinstance(tag, ClassificationEntryTag.PageLink)
                    and tag.page == existing
                ):
                    print(f"adjust page in {tag}")
                    return ClassificationEntryTag.PageLink(url=tag.url, page=page)
                return tag

            self.map_tags_field(ClassificationEntry.tags, adjust_tag)
        self.page = page
        print(f"{self}: set page {existing} -> {page}")

    def get_corrected_name(self) -> str | None:
        for tag in self.get_tags(self.tags, ClassificationEntryTag.NormalizedName):
            return tag.text
        if corrected_name := self.get_corrected_name_without_tags():
            return corrected_name
        return None

    def get_corrected_name_without_tags(self) -> str | None:
        group = self.get_group()
        if group is Group.family:
            return self.name.replace("æ", "ae").replace("œ", "oe")
        name = self.name
        if self.rank.is_synonym:
            if self.name.isascii() and re.fullmatch(r"[A-Za-z\-]+", self.name):
                return self.name.replace("-", "")
            if "[" in name:
                name = re.sub(r"\[(?!sic)([^\]]+)\]", r"\1", name)
        elif self.rank is Rank.division and re.match(r"[A-Z][a-z]+ Division", name):
            return name
        corrected_name = models.name.name.infer_corrected_original_name(name, group)
        if corrected_name is not None:
            return corrected_name
        return None

    def get_original_parent_ce(self) -> ClassificationEntry | None:
        corrected_name = self.get_corrected_name()
        if corrected_name is None:
            return None
        if " " not in corrected_name:
            return None
        genus_name, *_ = corrected_name.split()
        genus_parent = self.parent_of_rank(Rank.genus)
        if genus_parent is None:
            return None
        if genus_parent.get_corrected_name() != genus_name:
            return None
        return genus_parent

    def get_group(self) -> Group:
        if self.rank is Rank.synonym:
            if self.parent is not None:
                return self.parent.get_group()
        return helpers.group_of_rank(self.rank)

    def get_date_object(self) -> datetime.date:
        return self.article.get_date_object()

    def get_name_to_use_as_normalized_original_name(
        self, *, enhanced: bool = False
    ) -> str | None:
        if self.is_synonym_without_full_name():
            root = self.get_corrected_name()
            parent = self.parent_of_rank(Rank.genus)
            if parent is None:
                return None
            if enhanced:
                return f"[{parent.name}] {root}"
            return f"{parent.name} {root}"
        else:
            return self.get_corrected_name()

    def is_synonym_without_full_name(self) -> bool:
        if self.rank is not Rank.synonym_species:
            return False
        name = self.get_corrected_name()
        if name is None:
            return True
        return " " not in name

    def lint(self, cfg: LintConfig) -> Iterable[LintResult]:
        yield from models.classification_entry.lint.LINT.run(self, cfg)

    @classmethod
    def clear_lint_caches(cls) -> None:
        models.classification_entry.lint.LINT.clear_caches()

    def has_tag(self, tag_cls: ClassificationEntry._Constructors) -> bool:  # type: ignore[name-defined]
        tag_id = tag_cls._tag
        return any(tag[0] == tag_id for tag in self.get_raw_tags_field("tags"))

    def add_tag(self, tag: ClassificationEntryTag) -> None:
        self.tags = (*self.tags, tag)  # type: ignore[assignment]

    @classmethod
    def create_for_article(
        cls, art: Article, fields: Sequence[Field[Any]], *, format_each: bool = False
    ) -> list[ClassificationEntry]:
        entries: list[ClassificationEntry] = []
        next_page = ""
        next_name = ""
        _parent_stack: list[ClassificationEntry] = []
        is_genus_only = art.has_tag(ArticleTag.GenusOnlyClassification)
        while True:
            entry = cls.create_one(
                art,
                fields,
                defaults={"page": next_page, "name": next_name},
                _parent_stack=_parent_stack,
                is_genus_only=is_genus_only,
            )
            if entry is None:
                break
            if format_each:
                entry.format(format_mapped=False)
            entry.edit()
            if format_each:
                entry.format(format_mapped=True)
            if entry.page is not None:
                next_page = entry.page
            if is_genus_only:
                next_name = ""
            elif entry.rank is Rank.genus:
                next_name = entry.name
            elif entry.rank in (Rank.species, Rank.subspecies):
                next_name = entry.name.split()[0]
            elif entry.rank > Rank.genus:
                genus = entry.parent_of_rank(Rank.genus)
                if genus is not None:
                    next_name = genus.name
                else:
                    next_name = ""
            entries.append(entry)
            if (
                not entry.rank.is_synonym
                and helpers.group_of_rank(entry.rank) is not Group.species
            ):
                _parent_stack.append(entry)
        return entries

    @classmethod
    def create_one(
        cls,
        art: Article,
        fields: Sequence[Field[Any]],
        defaults: Mapping[str, str] = MappingProxyType({}),
        _parent_stack: list[ClassificationEntry] = [],
        prefilled_values: Mapping[str, Any] = MappingProxyType({}),
        *,
        is_genus_only: bool = False,
    ) -> ClassificationEntry | None:
        fields = [
            ClassificationEntry.name,
            ClassificationEntry.rank,
            ClassificationEntry.parent,
            ClassificationEntry.page,
            *fields,
        ]
        values: dict[str, Any] = {"article": art}
        ce_name: str | None = None
        is_syn = "rank" in prefilled_values and prefilled_values["rank"].is_synonym
        for field in fields:
            name = field.name.removesuffix("_id")
            if name in prefilled_values:
                values[name] = prefilled_values[name]
                continue
            if name == "rank" and ce_name is not None:
                if (rank := _infer_rank_from_name(ce_name)) is not None:
                    print(f"Inferred rank as {rank.name}.")
                    values[name] = rank
                    continue
            if name == "parent":
                while _parent_stack and _parent_stack[-1].rank <= values["rank"]:
                    _parent_stack.pop()
                if ce_name is not None and not is_genus_only:
                    if values["rank"] == Rank.species:
                        genus_name = ce_name.split()[0]
                        if parent_ce := _get_genus_ce(genus_name, art):
                            print(f"Inferred parent as genus {parent_ce}.")
                            values["parent"] = parent_ce
                            continue
                    elif values["rank"] == Rank.subspecies:
                        species_name = " ".join(ce_name.split()[:2])
                        if parent_ce := _get_species_ce(species_name, art):
                            print(f"Inferred parent as species {parent_ce}.")
                            values["parent"] = parent_ce
                            continue
                parent: ClassificationEntry | None
                if _parent_stack:
                    print(f"Parent is {_parent_stack[-1]}")
                    parent = _parent_stack[-1]
                else:
                    parent = cls.get_parent_completion(art)
                values["parent"] = parent
            else:
                if is_syn:
                    prompt = f"{name} (synonym)> "
                else:
                    prompt = f"{name}> "
                try:
                    value = cls.get_value_for_field_on_class(
                        name,
                        default=defaults.get(name, ""),
                        callbacks={":clear": _parent_stack.clear},
                        prompt=prompt,
                    )
                    if value is None and not field.allow_none:
                        return None
                    values[name] = value
                    if field.name == "name":
                        ce_name = value
                except getinput.StopException:
                    return None
        return cls.create(**values)

    def _format_title(self, article_title: str) -> str:
        parts = [f"{self.name} ({self.rank.name})"]
        if self.authority is not None:
            parts.append(f" {self.authority}")
            if self.year is not None:
                parts.append(f", {self.year}")
        parts.append(f" ({article_title}")
        if self.page is not None:
            parts.append(f": {self.page}")
        parts.append(")")
        parts.append(f" (#{self.id})")
        return "".join(parts)

    def get_page_title(self) -> str:
        """Return a public title without exposing the Article's internal filename."""
        try:
            return self._format_title(self.article.get_page_title())
        except DoesNotExist:
            return f"<invalid CE #{self.id}>"

    def __str__(self) -> str:
        try:
            return self._format_title(str(self.article))
        except DoesNotExist:
            return f"<invalid CE #{self.id}>"

    def __repr__(self) -> str:
        base = str(self)
        if self.mapped_name is not None:
            return f"{base} -> {self.mapped_name}"
        return base

    def all_children(self) -> Iterable[ClassificationEntry]:
        yield self
        for child in self.get_children():
            yield from child.all_children()

    def diversity(self) -> None:
        by_rank: Counter[tuple[Rank, bool]] = Counter()
        for child in self.all_children():
            is_dubious = child.has_tag(ClassificationEntryTag.TreatedAsDubious)
            by_rank[(child.rank, is_dubious)] += 1
        for (rank, is_dubious), count in by_rank.most_common():
            print(f"{rank.display_name}{' (dubious)' if is_dubious else ''}: {count}")

    def display(
        self,
        *,
        full: bool = False,
        depth: int = 0,
        max_depth: int = 2,
        show_parent: bool = True,
    ) -> None:
        line = str(self)
        if show_parent and self.parent is not None:
            line += f" (parent: {self.parent})"
        print("  " * depth + line)
        if not full:
            max_depth -= 1
        if max_depth <= 0:
            return
        for child in sorted(self.get_children(), key=lambda ce: ce.numeric_page()):
            child.display(
                full=full, depth=depth + 4, max_depth=max_depth, show_parent=False
            )

    def get_children(self) -> Query[Self]:
        return self.add_validity_check(self.children)

    def is_bare_synonym(self) -> bool:
        if self.rank is not Rank.synonym_species:
            return False
        name = self.get_corrected_name()
        if name is None:
            return False
        return " " not in name

    def ensure_page_set(self) -> None:
        if self.page is None:
            self.display()
            self.page = getinput.get_line(
                "page> ", callbacks=self.get_wrapped_adt_callbacks()
            )

    def add_incorrect_subsequent_spelling_for_genus(self) -> models.Name | None:
        name = self.get_corrected_name()
        if name is None:
            return None
        genus_name, *_ = name.split()
        print(f"Adding incorrect subsequent spelling for genus {genus_name!r}...")
        target = models.Name.getter(None).get_one("genus> ")
        if target is None:
            return None
        self.ensure_page_set()
        nam = target.add_variant(
            genus_name,
            status=NomenclatureStatus.incorrect_subsequent_spelling,
            paper=self.article,
            page_described=self.page,
            original_name=genus_name,
            interactive=False,
        )
        if nam is None:
            return None
        nam.original_rank = Rank.genus
        nam.format()
        nam.edit_until_clean()
        return nam

    def add_incorrect_subsequent_spelling(
        self, target: models.Name | None = None
    ) -> models.Name | None:
        print(f"Adding incorrect subsequent spelling for {self.name!r}...")
        name = self.get_corrected_name()
        if name is None:
            return None
        if target is None:
            target = models.Name.getter(None).get_one("name> ")
        if target is None:
            return None
        self.ensure_page_set()
        nam = target.add_variant(
            name.split()[-1],
            status=NomenclatureStatus.incorrect_subsequent_spelling,
            paper=self.article,
            page_described=self.page,
            original_name=self.name,
            interactive=False,
        )
        if nam is None:
            return None
        nam.original_rank = self.rank
        nam.corrected_original_name = self.get_name_to_use_as_normalized_original_name()
        self.mapped_name = nam
        nam.format()
        nam.edit_until_clean()
        return nam

    def syn_from_paper(self) -> models.Name | None:
        print(f"Adding synonym for {self.name!r}...")
        taxon = models.Taxon.getter(None).get_one("taxon> ")
        if taxon is None:
            return None
        self.ensure_page_set()
        group = self.get_group()
        corrected_name = self.get_corrected_name()
        if corrected_name is None:
            root_name = None
        elif group is Group.species:
            root_name = corrected_name.split()[-1]
        else:
            root_name = corrected_name
        nam = taxon.syn_from_paper(
            paper=self.article,
            page_described=self.page,
            group=group,
            original_name=self.name,
            corrected_original_name=self.get_name_to_use_as_normalized_original_name(),
            original_rank=self.rank,
            root_name=root_name,
        )
        if nam is None:
            return None
        self.mapped_name = nam
        nam.format()
        nam.edit_until_clean()
        return nam

    def add_family_group_synonym(
        self, type: models.Name | None = None
    ) -> models.Name | None:
        print(f"Adding family-group synonym for {self.name!r}...")
        if type is None:
            type = models.Name.getter(None).get_one("type> ")
        if type is None:
            return None
        self.ensure_page_set()
        corrected_name = self.get_corrected_name()
        stem = type.get_stem()
        if stem is None:
            stem = getinput.get_line("stem> ")
        taxon = type.taxon.parent_of_rank(Rank.genus).parent
        if taxon is None:
            print("No taxon found.")
            return None
        nam = taxon.add_syn(
            root_name=stem,
            year=self.article.year,
            original_name=self.name,
            original_citation=self.article,
            page_described=self.page,
            interactive=False,
            type=type,
            corrected_original_name=corrected_name,
        )
        if nam is None:
            return None
        nam.author_tags = self.article.author_tags
        self.mapped_name = nam
        nam.format()
        nam.edit_until_clean()
        return nam

    def add_syns(self) -> None:
        defaults = {"page": self.page or ""}
        prefilled_values = {
            "rank": helpers.GROUP_TO_SYNONYM_RANK[self.get_group()],
            "parent": self,
        }
        while True:
            entry = self.create_one(
                self.article, [], defaults=defaults, prefilled_values=prefilled_values
            )
            if entry is None:
                break
            defaults["page"] = entry.page or ""
            entry.format(format_mapped=False)
            entry.edit()
            entry.format()

    def add_taxon(self) -> None:
        taxon = models.Taxon.getter(None).get_one("taxon> ")
        if taxon is None:
            return
        self.ensure_page_set()
        taxon.from_paper(
            self.rank,
            name=self.name,
            paper=self.article,
            page_described=self.page,
            original_rank=self.rank,
        )

    def add_occurrence_record(self) -> models.OccurrenceRecord | None:
        record = models.OccurrenceRecord.create_interactively(classification_entry=self)
        if record is not None:
            record.edit()
        return record

    def display_occurrence_records(self) -> None:
        for record in self.occurrence_records:
            print(record)

    def get_adt_callbacks(self) -> getinput.CallbackMap:
        article_callbacks = self.article.get_shareable_adt_callbacks()
        return {
            **super().get_adt_callbacks(),
            **article_callbacks,
            "add_incorrect_subsequent_spelling": self.add_incorrect_subsequent_spelling,
            "add_family_group_synonym": self.add_family_group_synonym,
            "syn_from_paper": self.syn_from_paper,
            "edit_parent": self.edit_parent,
            "take_over_mapped_name": self.take_over_mapped_name,
            "add_syns": self.add_syns,
            "add_taxon": self.add_taxon,
            "add_occurrence_record": self.add_occurrence_record,
            "display_occurrence_records": self.display_occurrence_records,
            "set_page": self.set_page,
            "merge": self.merge,
            "kerr_subgeneric": self._kerr_subgeneric,
            "diversity": self.diversity,
            "print_candidate_report": lambda: models.classification_entry.lint.print_candidate_report(
                self
            ),
        }

    def _kerr_subgeneric(self) -> None:
        words = self.name.split()
        if len(words) == 3:
            self.add_tag(
                ClassificationEntryTag.NormalizedName(f"{words[0]} {words[2].lower()}")
            )
        else:
            print("Cannot add Kerr subgeneric tag to this name.")

    def take_over_mapped_name(self) -> None:
        if self.mapped_name is None:
            print("No mapped name.")
            return
        self.mapped_name.display()
        mapped_ce = self.mapped_name.get_mapped_classification_entry()
        if mapped_ce is not None:
            mapped_ce.display()
        else:
            print("No mapped classification entry.")
        if not getinput.yes_no("Take over mapped name?"):
            return
        issue = models.name.lint.variants.take_over_name_issue(
            f"changing original citation of {self.mapped_name} to {self.article}",
            self.mapped_name,
            self,
        )
        assert issue.fix is not None
        issue.fix.apply()

    @classmethod
    def get_parent_completion(
        cls,
        art: Article,
        *,
        callbacks: getinput.CallbackMap = {},
        default: Self | None = None,
        prompt: str = "parent> ",
    ) -> Self | None:
        siblings = list(cls.select_valid().filter(cls.article == art))
        return getinput.choose_one_by_name(
            siblings,
            callbacks=callbacks,
            message=prompt,
            print_choices=False,
            history_key=("parent", art.id),
            default=default,
            decode_fn=cls.get_from_key,
        )

    def edit_parent(self) -> None:
        print(f"Current parent: {self.parent}")
        parent = self.get_parent_completion(
            self.article, callbacks=self.get_wrapped_adt_callbacks()
        )
        if parent is not None:
            self.parent = parent

    def should_exempt_from_string_cleaning(self, field: str) -> bool:
        return field == "raw_data"

    def get_rank_string(self) -> str:
        if self.rank.needs_textual_rank:
            for tag in self.tags:
                if isinstance(tag, ClassificationEntryTag.TextualRank):
                    return tag.text
        return self.rank.display_name

    def get_children_of_rank(self, rank: Rank) -> Iterable[ClassificationEntry]:
        for child in self.get_children():
            if child.rank is rank:
                yield child
            yield from child.get_children_of_rank(rank)

    def parent_of_rank(self, rank: Rank) -> ClassificationEntry | None:
        if self.rank is rank:
            return self
        if self.parent is None:
            return None
        return self.parent.parent_of_rank(rank)

    def format(
        self,
        *,
        quiet: bool = False,
        cfg: LintConfig = LintConfig(),
        format_mapped: bool = True,
    ) -> bool:
        result = super().format(quiet=quiet, cfg=cfg)
        if format_mapped and self.mapped_name is not None:
            self.mapped_name.format(quiet=quiet, cfg=cfg)
            return super().format(quiet=quiet, cfg=cfg)
        return result


class ClassificationEntryTag(ADT):
    CommentFromSource(text=Markdown, tag=1)  # type: ignore[name-defined]
    TextualRank(text=Managed, tag=2)  # type: ignore[name-defined]
    NormalizedName(text=Managed, tag=3)  # type: ignore[name-defined]
    PageLink(url=URL, page=Managed, tag=4)  # type: ignore[name-defined]
    TypeSpecimenData(  # type: ignore[name-defined]
        text=SpecimenDetailText,
        comment=NotRequired[Markdown],
        page=NotRequired[Managed],
        translation=NotRequired[Markdown],
        page_link=NotRequired[URL],
        tag=5,
    )
    OriginalCombination(text=Managed, tag=6)  # type: ignore[name-defined]
    OriginalPageDescribed(text=Managed, tag=7)  # type: ignore[name-defined]
    IgnoreLint(label=Managed, comment=NotRequired[Markdown], tag=8)  # type: ignore[name-defined]
    AgeClass(age=constants.AgeClass, tag=9)  # type: ignore[name-defined]
    CommonName(name=Managed, language=SourceLanguage, tag=10)  # type: ignore[name-defined]
    # Indicates we should not look for a mapped name
    Informal(tag=11)  # type: ignore[name-defined]
    CommentFromDatabase(text=Markdown, tag=12)  # type: ignore[name-defined]
    # Should not be included in species counts
    TreatedAsDubious(tag=13)  # type: ignore[name-defined]
    CECondition(tag=14, status=NomenclatureStatus, comment=NotRequired[Markdown])  # type: ignore[name-defined]

    # Structured data from the source
    StructuredData(label=Managed, text=Markdown, tag=15)  # type: ignore[name-defined]

    ReferencedUsage(ce=ClassificationEntry, comment=NotRequired[Markdown], tag=16)  # type: ignore[name-defined]
    LSID(text=Managed, tag=17)  # type: ignore[name-defined]
    # A name used by the source only as a mistake for another name. Its parent is the
    # primary CE that the source apparently intended.
    AuxiliaryName(tag=18)  # type: ignore[name-defined]
    # The parent implied by the spelling of this CE, when it differs from the
    # primary classification represented by parent.
    VerbatimParent(ce=ClassificationEntry, tag=19)  # type: ignore[name-defined]
    # Reconciliation instruction: create a Name for this CE and, for an accepted
    # rank, a Taxon/base-Name pair. Non-root accepted entries derive their Taxon
    # parent from the source-local CE parent after it has been reconciled. A root
    # entry may instead name an explicit existing/proposed parent Taxon.
    Materialize(parent_taxon_id=NotRequired[int], tag=20)  # type: ignore[name-defined]
    # Source-backed etymology text. Name lint copies this to an EtymologyDetail
    # whose source is the CE's Article after the CE has been mapped.
    EtymologyDetail(  # type: ignore[name-defined]
        text=SourceDetailText,
        comment=NotRequired[Markdown],
        page=NotRequired[Managed],
        translation=NotRequired[Markdown],
        page_link=NotRequired[URL],
        tag=21,
    )
    # The CE is the original description of the mapped Name. Materialize uses the
    # CE's Article as original_citation and its authority to select the applicable
    # authors from that Article (some nomenclatural acts have a subset of authors).
    OriginalCitation(tag=22)  # type: ignore[name-defined]
    # Materialize an accepted Taxon from a later name combination. The Taxon's base
    # Name is created from the original spelling and citation below; the CE itself is
    # mapped to a separate name-combination Name sourced to the CE's Article.
    MaterializeBaseName(  # type: ignore[name-defined]
        original_name=Managed,
        page=Managed,
        original_citation=NotRequired[Article],
        verbatim_citation=NotRequired[Markdown],
        citation_group=NotRequired[CitationGroup],
        original_rank=NotRequired[Rank],
        tag=23,
    )
    # Explicit authors for a MaterializeBaseName instruction whose original
    # description is not represented by an Article. The order makes this safe on
    # ClassificationEntry.tags, which is intentionally unordered.
    MaterializeBaseNameAuthor(person=Person, order=int, tag=24)  # type: ignore[name-defined]
    # Reconciliation-only parent for a root CE whose accepted database parent is
    # materialized from another source. Unlike ClassificationEntry.parent, this may
    # cross Article boundaries and does not claim a source-local hierarchy.
    MaterializeParent(ce=ClassificationEntry, tag=25)  # type: ignore[name-defined]

    TypeSpeciesDetail(  # type: ignore[name-defined]
        text=SourceDetailText,
        comment=NotRequired[Markdown],
        page=NotRequired[Managed],
        translation=NotRequired[Markdown],
        page_link=NotRequired[URL],
        tag=26,
    )
    CollectionDetail(  # type: ignore[name-defined]
        text=SourceDetailText,
        comment=NotRequired[Markdown],
        page=NotRequired[Managed],
        translation=NotRequired[Markdown],
        page_link=NotRequired[URL],
        tag=27,
    )
    CitationDetail(  # type: ignore[name-defined]
        text=SourceDetailText,
        comment=NotRequired[Markdown],
        page=NotRequired[Managed],
        translation=NotRequired[Markdown],
        page_link=NotRequired[URL],
        tag=28,
    )
    DefinitionDetail(  # type: ignore[name-defined]
        text=SourceDetailText,
        comment=NotRequired[Markdown],
        page=NotRequired[Managed],
        translation=NotRequired[Markdown],
        page_link=NotRequired[URL],
        tag=29,
    )
    NomenclatureDetail(  # type: ignore[name-defined]
        text=SourceDetailText,
        comment=NotRequired[Markdown],
        page=NotRequired[Managed],
        translation=NotRequired[Markdown],
        page_link=NotRequired[URL],
        tag=30,
    )
    SourceDetail(  # type: ignore[name-defined]
        text=SourceDetailText,
        comment=NotRequired[Markdown],
        page=NotRequired[Managed],
        translation=NotRequired[Markdown],
        page_link=NotRequired[URL],
        tag=31,
    )
    DescriptionDetail(  # type: ignore[name-defined]
        text=SourceDetailText,
        comment=NotRequired[Markdown],
        page=NotRequired[Managed],
        translation=NotRequired[Markdown],
        page_link=NotRequired[URL],
        tag=32,
    )

    # Absence of information in this entry's Article, normally recorded for an
    # original citation. Name equivalents carry the Article explicitly.
    NoLocation(tag=33)  # type: ignore[name-defined]
    NoSpecimen(tag=34)  # type: ignore[name-defined]
    NoEtymology(tag=35)  # type: ignore[name-defined]


DETAIL_TAGS = (
    ClassificationEntryTag.TypeSpecimenData,
    ClassificationEntryTag.EtymologyDetail,
    ClassificationEntryTag.TypeSpeciesDetail,
    ClassificationEntryTag.CollectionDetail,
    ClassificationEntryTag.CitationDetail,
    ClassificationEntryTag.DefinitionDetail,
    ClassificationEntryTag.NomenclatureDetail,
    ClassificationEntryTag.SourceDetail,
    ClassificationEntryTag.DescriptionDetail,
)

if TYPE_CHECKING:
    DetailTag: TypeAlias = Any
    DetailTagCons: TypeAlias = Any
else:
    DetailTag = Union[*DETAIL_TAGS]
    DetailTagCons = Literal[*DETAIL_TAGS]


DETAIL_METADATA_FIELDS = ("comment", "page", "translation", "page_link")

_NAME_CHARS = r"[a-zæüöïœ]+"


def _infer_rank_from_name(ce_name: str) -> Rank | None:
    if " " in ce_name and ce_name[0].islower():
        ce_name = ce_name[0].upper() + ce_name[1:]
    ce_name = models.name.name.clean_original_name(ce_name)
    if re.fullmatch(rf"[A-ZÆ]{_NAME_CHARS} [A-Z]?{_NAME_CHARS}", ce_name):
        return Rank.species
    elif re.fullmatch(rf"[A-ZÆ]{_NAME_CHARS} {_NAME_CHARS} {_NAME_CHARS}", ce_name):
        return Rank.subspecies
    if " " not in ce_name:
        if ce_name.endswith("idae"):
            return Rank.family
        elif ce_name.endswith("inae"):
            return Rank.subfamily
        elif ce_name.endswith("ini"):
            return Rank.tribe
    return None


def _get_genus_ce(genus: str, art: Article) -> ClassificationEntry | None:
    ces = list(
        ClassificationEntry.select_valid().filter(
            ClassificationEntry.article == art,
            ClassificationEntry.rank == Rank.genus,
            ClassificationEntry.name == genus,
        )
    )
    if len(ces) != 1:
        return None
    ce = ces[0]
    # If there are subgenera, they should probably be the parent instead
    if any(child.rank is Rank.subgenus for child in ce.get_children()):
        return None
    return ce


def _get_species_ce(species: str, art: Article) -> ClassificationEntry | None:
    ces = list(
        ClassificationEntry.select_valid().filter(
            ClassificationEntry.article == art,
            ClassificationEntry.rank == Rank.species,
            ClassificationEntry.name == species,
        )
    )
    if len(ces) != 1:
        return None
    return ces[0]


CS = command_set.CommandSet("ce", "Commands related to classification entries.")


@CS.register
def classification_entries_for_article(art: Article | None = None) -> None:
    if art is None:
        art = Article.getter(None).get_one("article> ")
    if art is None:
        return
    extra_fields: list[Field[Any]] = []
    for field in (
        ClassificationEntry.authority,
        ClassificationEntry.year,
        ClassificationEntry.citation,
        ClassificationEntry.type_locality,
    ):
        if getinput.yes_no(f"Add {field.name}?"):
            extra_fields.append(field)
    format_each = getinput.yes_no("Format each entry?")
    create_for_article(art, extra_fields=extra_fields, format_each=format_each)


def create_for_article(
    art: Article, *, extra_fields: Sequence[Field[Any]] = [], format_each: bool = True
) -> None:
    art.display_classification_entries()
    entries = ClassificationEntry.create_for_article(
        art, extra_fields, format_each=format_each
    )
    for entry in entries:
        entry.format()
        entry.edit_until_clean()
