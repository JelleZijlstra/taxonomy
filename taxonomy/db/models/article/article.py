import builtins
import datetime
import enum
import pprint
import re
import subprocess
import time
import urllib.parse
from collections import Counter
from collections.abc import Callable, Iterable, Iterator, Sequence
from pathlib import Path
from typing import (
    Any,
    ClassVar,
    Literal,
    NamedTuple,
    NotRequired,
    Self,
    TypeVar,
    assert_never,
    cast,
)

import httpx
from clirm import Field, Query

from taxonomy import adt, config, events, getinput, urlparse
from taxonomy import search as _search
from taxonomy.apis import bhl, zoobank
from taxonomy.apis.cloud_search import SearchField, SearchFieldType
from taxonomy.db import models
from taxonomy.db.constants import (
    URL,
    ArticleCommentKind,
    ArticleIdentifier,
    ArticleKind,
    ArticleType,
    Calendar,
    DateSource,
    Managed,
    Markdown,
    Rank,
    Regex,
    SourceLanguage,
)
from taxonomy.db.derived_data import DerivedField, LazyType
from taxonomy.db.helpers import (
    clean_strings_recursively,
    get_date_object,
    is_valid_date,
    split_iterable,
    to_int,
)
from taxonomy.db.models.base import (
    ADTField,
    BaseModel,
    LintConfig,
    TextField,
    get_tag_based_derived_field,
)
from taxonomy.db.models.citation_group import CitationGroup
from taxonomy.db.models.item_file import ItemFile as ItemFileModel
from taxonomy.db.models.library_file import LibraryFile
from taxonomy.db.models.lint_types import LintResult
from taxonomy.db.models.person import (
    AuthorTag,
    Person,
    PersonLevel,
    get_new_authors_list,
)
from taxonomy.library import integration as library_integration
from taxonomy.library.references import (
    MultiPDFReference,
    NotAvailableOffline,
    PDFBacking,
    PDFReference,
)

from . import jstor_db
from .folder_tree import FolderTree
from .pdf import PDFSource, split_pdf_text

T = TypeVar("T", bound="Article")

_options = config.get_options()
_TYPE_TO_FIELDS = {
    ArticleType.JOURNAL: [
        "author_tags",
        "year",
        "title",
        "citation_group",
        "volume",
        "issue",
        "start_page",
        "end_page",
        "url",
    ],
    ArticleType.CHAPTER: [
        "author_tags",
        "year",
        "title",
        "start_page",
        "end_page",
        "parent",
        "url",
    ],
    ArticleType.BOOK: [
        "author_tags",
        "year",
        "title",
        "publisher",
        "citation_group",
        "url",
        "pages",
    ],
    ArticleType.THESIS: [
        "author_tags",
        "year",
        "title",
        "pages",
        "citation_group",
        "series",
    ],
    ArticleType.SUPPLEMENT: ["title", "parent"],
    ArticleType.WEB: ["author_tags", "year", "title", "url"],
    ArticleType.MISCELLANEOUS: ["author_tags", "year", "title", "url"],
}
_TYPE_TO_FIELDS[ArticleType.PART] = _TYPE_TO_FIELDS[ArticleType.CHAPTER]


class LsFile(NamedTuple):
    name: str
    path: list[str]


class Article(BaseModel):
    creation_event = events.Event["Article"]()
    save_event = events.Event["Article"]()
    label_field = "name"
    call_sign = "A"
    excluded_fields: ClassVar[set[str]] = {
        "path",
        "addmonth",
        "addday",
        "addyear",
        "kind",
        "tags",
    }
    clirm_table_name = "article"

    # Properties that have a one-to-one correspondence with the database.
    addmonth = Field[str]()  # month added to catalog
    addday = Field[str]()  # day added to catalog
    addyear = Field[str]()  # year added to catalog
    name = Field[str]()  # name of file (or handle of citation)
    author_tags = ADTField["AuthorTag"]()
    year = Field[str | None]()  # year published
    # title (chapter title for book chapter; book title for full book or thesis)
    title = Field[str | None]()
    series = Field[str | None]()  # journal series
    volume = Field[str | None]()  # journal volume
    issue = Field[str | None]()  # journal issue
    start_page = Field[str | None]()
    end_page = Field[str | None]()
    url = Field[str | None]()
    doi = Field[str | None]()
    type = Field[ArticleType | None]()  # type of file
    publisher = Field[str | None]()
    _location = Field[str](
        "location"
    )  # geographical location published (deprecated; use citation_group)

    # For chapters/parts, may be used for a fuller indication of the contents.
    pages = Field[str | None]()  # number of pages in book
    misc_data = Field[str]()  # miscellaneous data

    path = Field[str | None]()  # path to file (contains None if "file" is not a file)
    ids = Field[str | None]()  # array of properties for various less-common identifiers
    bools = Field[str | None]()  # array of boolean flags
    kind = Field[ArticleKind]()
    parent = Field[Self | None]("parent_id")
    tags = ADTField["ArticleTag"](is_ordered=False)
    citation_group = Field[CitationGroup | None]("citation_group_id")
    article_number = Field[str | None]()  # article number (for electronic articles)

    folder_tree: ClassVar[FolderTree | None] = None
    derived_fields: ClassVar[list[DerivedField[Any]]] = [
        DerivedField(
            "ordered_new_names",
            LazyType(lambda: list[models.Name]),
            lambda art: models.name.name.get_ordered_names(art.get_new_names()),
        ),
        DerivedField(
            "root_classification_entries",
            LazyType(lambda: list[models.ClassificationEntry]),
            lambda art: art.get_root_classification_entries(),
        ),
        get_tag_based_derived_field(
            "partially_suppressed_names",
            lambda: models.Name,
            "tags",
            lambda: models.NameTag.PartiallySuppressedBy,
            1,
        ),
        get_tag_based_derived_field(
            "fully_suppressed_names",
            lambda: models.Name,
            "tags",
            lambda: models.NameTag.FullySuppressedBy,
            1,
        ),
        get_tag_based_derived_field(
            "conserved_names",
            lambda: models.Name,
            "tags",
            lambda: models.NameTag.Conserved,
            1,
        ),
        get_tag_based_derived_field(
            "spelling_selections",
            lambda: models.Name,
            "tags",
            lambda: models.NameTag.SelectionOfSpelling,
            1,
        ),
        get_tag_based_derived_field(
            "priority_selections",
            lambda: models.Name,
            "tags",
            lambda: models.NameTag.SelectionOfPriority,
            2,
        ),
        get_tag_based_derived_field(
            "priority_reversals",
            lambda: models.Name,
            "tags",
            lambda: models.NameTag.ReversalOfPriority,
            1,
        ),
        get_tag_based_derived_field(
            "type_designations",
            lambda: models.Name,
            "type_tags",
            lambda: models.TypeTag.TypeDesignation,
            1,
        ),
        get_tag_based_derived_field(
            "commission_type_designations",
            lambda: models.Name,
            "type_tags",
            lambda: models.TypeTag.CommissionTypeDesignation,
            1,
        ),
        get_tag_based_derived_field(
            "lectotype_designations",
            lambda: models.Name,
            "type_tags",
            lambda: models.TypeTag.LectotypeDesignation,
            1,
        ),
        get_tag_based_derived_field(
            "neotype_designations",
            lambda: models.Name,
            "type_tags",
            lambda: models.TypeTag.NeotypeDesignation,
            1,
        ),
        get_tag_based_derived_field(
            "specimen_details",
            lambda: models.Name,
            "type_tags",
            lambda: models.TypeTag.SpecimenDetail,
            2,
        ),
        get_tag_based_derived_field(
            "location_details",
            lambda: models.Name,
            "type_tags",
            lambda: models.TypeTag.LocationDetail,
            2,
        ),
        get_tag_based_derived_field(
            "collection_details",
            lambda: models.Name,
            "type_tags",
            lambda: models.TypeTag.CollectionDetail,
            2,
        ),
        get_tag_based_derived_field(
            "citation_details",
            lambda: models.Name,
            "type_tags",
            lambda: models.TypeTag.CitationDetail,
            2,
        ),
        get_tag_based_derived_field(
            "definition_details",
            lambda: models.Name,
            "type_tags",
            lambda: models.TypeTag.DefinitionDetail,
            2,
        ),
        get_tag_based_derived_field(
            "etymology_details",
            lambda: models.Name,
            "type_tags",
            lambda: models.TypeTag.EtymologyDetail,
            2,
        ),
        get_tag_based_derived_field(
            "type_species_details",
            lambda: models.Name,
            "type_tags",
            lambda: models.TypeTag.TypeSpeciesDetail,
            2,
        ),
        get_tag_based_derived_field(
            "biographies",
            lambda: models.Person,
            "tags",
            lambda: models.tags.PersonTag.Biography,
            1,
        ),
    ]
    search_fields: ClassVar[list[SearchField]] = [
        SearchField(SearchFieldType.text, "name"),
        SearchField(SearchFieldType.text_array, "authors"),
        SearchField(SearchFieldType.text, "year"),
        SearchField(SearchFieldType.text, "title", highlight_enabled=True),
        SearchField(SearchFieldType.text, "citation_group"),
        SearchField(SearchFieldType.literal, "series"),
        SearchField(SearchFieldType.literal, "volume"),
        SearchField(SearchFieldType.literal, "issue"),
        SearchField(SearchFieldType.literal, "start_page"),
        SearchField(SearchFieldType.literal, "end_page"),
        SearchField(SearchFieldType.literal, "pages"),
        SearchField(SearchFieldType.literal, "doi"),
        SearchField(SearchFieldType.text, "url"),
        SearchField(SearchFieldType.literal, "kind"),
        SearchField(SearchFieldType.literal, "type"),
        SearchField(SearchFieldType.text, "publisher"),
        SearchField(SearchFieldType.text_array, "tags", highlight_enabled=True),
        # for PDF content
        SearchField(SearchFieldType.text, "text", highlight_enabled=True),
    ]

    def get_search_dicts(self) -> list[dict[str, Any]]:
        tags = []
        for tag in self.tags or ():
            if isinstance(tag, ArticleTag.ISBN):
                tags.append(f"ISBN {tag.text}")
            elif isinstance(tag, ArticleTag.HDL):
                tags.append(f"HDL {tag.text}")
            elif isinstance(tag, ArticleTag.JSTOR):
                tags.append(f"JSTOR {tag.text}")
            elif isinstance(tag, ArticleTag.PMID):
                tags.append(f"PMID {tag.text}")
            elif isinstance(tag, ArticleTag.PMC):
                tags.append(f"PMC {tag.text}")
            elif isinstance(tag, ArticleTag.LSID):
                tags.append(f"LSID {tag.text}")
            elif isinstance(tag, ArticleTag.PublicationDate):
                calendar = f", {tag.calendar.name}" if tag.calendar else ""
                tags.append(
                    f"Publication date ({tag.source.name}{calendar}): {tag.date}, {tag.comment}"
                )
            elif isinstance(tag, ArticleTag.PublishedBefore):
                tags.append(f"Published before: {tag.article.name}, {tag.comment}")

        data = {
            "name": self.name,
            "authors": [author.get_full_name() for author in self.get_authors()],
            "year": self.year,
            "title": self.title,
            "citation_group": self.citation_group.name if self.citation_group else None,
            "series": self.series,
            "volume": self.volume,
            "issue": self.issue,
            "start_page": self.start_page,
            "end_page": self.end_page,
            "pages": self.pages,
            "doi": self.doi,
            "url": self.url,
            "kind": self.kind.name,
            "type": self.type.name if self.type is not None else None,
            "publisher": self.publisher,
            "tags": tags,
        }
        dicts = [data]
        for i, page in enumerate(self.get_all_pdf_pages(), start=1):
            dicts.append({"call_sign": "a/p", "id": f"a/{self.id}/{i}", "text": page})
        return dicts

    @property
    def place_of_publication(self) -> str | None:
        if self.type not in (ArticleType.BOOK, ArticleType.WEB):
            return None
        if self.citation_group is not None:
            return self.citation_group.name
        else:
            return None

    @property
    def institution(self) -> str | None:
        if self.type != ArticleType.THESIS:
            return None
        if self.citation_group is not None:
            return self.citation_group.name
        else:
            return None

    @classmethod
    def add_validity_check(cls, query: Any) -> Any:
        return query.filter(
            cls.kind != ArticleKind.redirect, cls.kind != ArticleKind.removed
        )

    def get_redirect_target(self) -> Article | None:
        if (
            self.kind is ArticleKind.redirect
            or self.kind is ArticleKind.alternative_version
        ):
            return self.parent
        return None

    def is_invalid(self) -> bool:
        return self.kind in (ArticleKind.redirect, ArticleKind.removed)

    def should_skip(self) -> bool:
        return self.kind is ArticleKind.redirect

    def get_effective_kind(self) -> ArticleKind:
        if self.kind is ArticleKind.part and self.has_pdf():
            return ArticleKind.electronic
        if self.kind is ArticleKind.reference and (
            self.has_tag(ArticleTag.ItemFile)
            or self._virtual_pdf_backing is not None
            or isinstance(library_integration.backing(self), MultiPDFReference)
        ):
            return ArticleKind.electronic
        return self.kind

    def edit(self) -> None:
        self.fill_field("tags")

    def edittitle(self) -> None:
        def save_handler(new_title: str) -> None:
            self.title = new_title

        new_title = getinput.edit_by_word(
            self.title or "",
            save_handler=save_handler,
            callbacks=self.get_wrapped_adt_callbacks(),
        )
        self.title = new_title

        self.format()
        print("New title:", self.title)
        self.edit_until_clean()

    def edit_all_at_page(self) -> None:
        page = getinput.get_line("Edit all at page: ")
        if page is None:
            return
        remove_links = getinput.yes_no("Remove all page links? ")
        for ce in self.get_classification_entries().filter(
            models.ClassificationEntry.page == page
        ):
            if remove_links:
                ce.tags = [
                    tag
                    for tag in ce.tags
                    if not isinstance(
                        tag, models.classification_entry.ClassificationEntryTag.PageLink
                    )
                ]
            ce.display()
            ce.edit()
        for nam in self.get_new_names().filter(models.Name.page_described == page):
            if remove_links:
                nam.type_tags = [
                    tag
                    for tag in nam.type_tags
                    if not isinstance(tag, models.name.TypeTag.AuthorityPageLink)
                ]
            nam.display()
            nam.edit()

    @classmethod
    def bfind(
        cls,
        *args: Any,
        quiet: bool = False,
        sort_key: Callable[[Article], Any] | None = None,
        journal: str | None = None,
        **kwargs: Any,
    ) -> list[Self]:
        if journal is not None:
            args = (*args, cls.citation_group == CitationGroup.get(name=journal))
        return super().bfind(*args, quiet=quiet, sort_key=sort_key, **kwargs)

    def get_shareable_adt_callbacks(self) -> getinput.CallbackMap:
        return {
            "o": self.openf,
            "openf": self.openf,
            "open_parent": self.open_parent,
            "open_secondary": self.open_secondary,
            "display_classification_entries": self.display_classification_entries,
            "display_names": self.display_names,
            "open_url": self.openurl,
            "open_cg_url": self.open_cg_url,
            "cite": self.cite_interactive,
            "ce_add": lambda: models.classification_entry.ce.create_for_article(self),
            "ce_edit": self.ce_edit,
            "missing_ce_pages": self.missing_ce_pages,
            "edit_all_at_page": self.edit_all_at_page,
        }

    def get_adt_callbacks(self) -> getinput.CallbackMap:
        callbacks = super().get_adt_callbacks()
        return {
            **callbacks,
            "reverse": self.reverse_authors,
            "specify_authors": self.specify_authors,
            "recompute_authors_from_doi": self.recompute_authors_from_doi,
            "recompute_authors_from_jstor": self.recompute_authors_from_jstor,
            "print_doi_information": self.print_doi_information,
            "print_jstor_information": self.print_jstor_information,
            "print_pubmed_information": self.print_pubmed_esummary,
            "print_pmc_information": self.print_pmc_information,
            "print_pubmed_esummary": self.print_pubmed_esummary,
            "print_zoobank_data": self.print_zoobank_data,
            "expand_doi": lambda: self.expand_doi(verbose=True, set_fields=True),
            "expand_doi_force": lambda: self.expand_doi(
                verbose=True, set_fields=True, clear_cache=True
            ),
            "expand_bhl_part": lambda: self.expand_bhl_part(
                verbose=True, set_fields=True
            ),
            "display_type_localities": self.display_type_localities,
            "display_children": self.display_children,
            "copy_year_for_names": self.copy_year_for_names,
            "modernize_in_press": self.modernize_in_press,
            "remove": self.remove,
            "merge": self.merge,
            "consolidate_copy": self.consolidate_copy,
            "add_child": self.add_child,
            "edittitle": self.edittitle,
            "change_folder": self.change_folder,
            "move": self.move,
            "add_to_clipboard": self.add_to_clipboard,
            "removefirstpage": self.removefirstpage,
            "add_comment": self.add_comment,
            "infer_year": self.infer_year,
            "try_to_find_bhl_links": self.try_to_find_bhl_links,
            "remove_all_author_page_links": self.remove_all_author_page_links,
            "clear_bhl_caches": self.clear_bhl_caches,
            "clear_zoobank_caches": self.clear_zoobank_caches,
            "set_or_replace_url": self.set_or_replace_url,
            "add_bibliography_url": self.add_bibliography_url,
            "classification_entries_for_article": lambda: models.classification_entry.ce.classification_entries_for_article(
                self
            ),
            "display_raw_pages": self.display_raw_pages,
            "find_earlier_usages": self.find_earlier_usages,
            "edit_item_file": self.edit_item_file,
            "open_item_file": self.open_item_file,
            "index_pdf_for_search": self.index_pdf_for_search,
            "auto_download_item_file": self.auto_download_item_file,
            "burst": self.burst,
        }

    def ce_edit(self) -> None:
        while True:
            sibling = models.classification_entry.ce.ClassificationEntry.get_parent_completion(
                self, prompt="ce> "
            )
            if sibling is None:
                break
            sibling.edit()

    def missing_ce_pages(self) -> None:
        pages = set()
        for ce in self.get_classification_entries():
            if ce.page:
                for page in models.name.page.parse_page_text(ce.page):
                    if not page.is_raw and page.text.isnumeric():
                        pages.add(int(page.text))
        # Print all ranges that do not have any CEs
        if not pages:
            print("No pages with classification entries.")
            return
        min_page = min(pages)
        max_page = max(pages)
        missing_pages = []
        for page_num in range(min_page, max_page + 1):
            if page_num not in pages:
                missing_pages.append(page_num)
        if not missing_pages:
            print("No missing pages.")
            return
        # Join missing pages into ranges, so we print "100-110" instead of "100, 101, 102, ..., 110"
        ranges = []
        start = missing_pages[0]
        end = missing_pages[0]
        for page_num in missing_pages[1:]:
            if page_num == end + 1:
                end = page_num
            else:
                if start == end:
                    ranges.append(f"{start}")
                else:
                    ranges.append(f"{start}-{end}")
                start = page_num
                end = page_num
        if start == end:
            ranges.append(f"{start}")
        else:
            ranges.append(f"{start}-{end}")

        print("Pages with no classification entries:")
        if min_page != 1:
            print(f"    before {min_page}")
        for page_range in ranges:
            print(f"    {page_range}")
        print(f"    after {max_page}")

    def open_cg_url(self) -> None:
        cg = self.get_citation_group()
        if cg is not None:
            cg.open_url()

    def clear_bhl_caches(self) -> None:
        if self.url is not None:
            bhl.clear_caches_related_to_url(self.url)
        for tag in self.tags:
            if isinstance(tag, ArticleTag.AlternativeURL):
                bhl.clear_caches_related_to_url(tag.url)

    def clear_zoobank_caches(self) -> None:
        for tag in self.get_tags(self.tags, ArticleTag.LSID):
            zoobank.clear_zoobank_publication_cache(tag.text)

    def get_new_names(self) -> Query[models.Name]:
        return models.Name.add_validity_check(self.new_names)

    def get_new_names_with_children(self) -> Iterable[models.Name]:
        yield from self.get_new_names()
        for art in self.get_children():
            yield from art.get_new_names()

    def display_raw_pages(self) -> None:
        for nam in self.get_new_names_with_children():
            for page in models.name.page.parse_page_text(nam.page_described):
                print(f"{nam}: {page}")
        for ce in self.get_classification_entries_with_children():
            for page in models.name.page.parse_page_text(ce.page):
                if page.is_raw:
                    print(f"{ce}: {page}")

    def get_classification_entries(self) -> Query[models.ClassificationEntry]:
        return models.ClassificationEntry.add_validity_check(
            self.classification_entries
        )

    def get_classification_entries_with_children(
        self,
    ) -> Iterable[models.ClassificationEntry]:
        yield from self.get_classification_entries()
        for art in self.get_children():
            yield from art.get_classification_entries()

    def get_root_classification_entries(self) -> list[models.ClassificationEntry]:
        return [
            ce
            for ce in self.get_classification_entries()
            if ce.parent is None or ce.parent.article != self
        ]

    def get_possible_bhl_item_ids(self) -> Iterable[int]:
        if self.url is not None:
            item_id = bhl.get_bhl_item_from_url(self.url)
            if item_id is not None:
                yield item_id
        for tag in self.tags:
            if isinstance(tag, ArticleTag.AlternativeURL):
                item_id = bhl.get_bhl_item_from_url(tag.url)
                if item_id is not None:
                    yield item_id

    def get_possible_bhl_bibliography_ids(self) -> Iterable[int]:
        if self.url is not None:
            bibliography_id = bhl.get_bhl_bibliography_from_url(self.url)
            if bibliography_id is not None:
                yield bibliography_id
        for tag in self.tags:
            if isinstance(tag, ArticleTag.AlternativeURL):
                bibliography_id = bhl.get_bhl_bibliography_from_url(tag.url)
                if bibliography_id is not None:
                    yield bibliography_id

    def try_to_find_bhl_links(self) -> None:
        for nam in self.get_new_names():
            nam.try_to_find_bhl_links()

    def remove_all_author_page_links(self) -> None:
        for nam in self.get_new_names():
            author_links, other_tags = split_iterable(
                nam.type_tags,
                lambda tag: isinstance(tag, models.TypeTag.AuthorityPageLink),
            )
            if author_links:
                print(f"{nam}: removing tags: {author_links}")
                nam.type_tags = other_tags

    def infer_year(self) -> None:
        inferred, _, _ = models.article.lint.infer_publication_date(self)
        if inferred is None or inferred == self.year:
            return
        print(f"Changing year: {self.year} -> {inferred}")
        self.year = inferred

    def modernize_in_press(self) -> None:
        self.year = None
        self.volume = None
        self.issue = None
        self.start_page = None
        self.end_page = None
        self.expand_doi(verbose=True, set_fields=True)

    def full_data(self) -> None:
        """Provide information for a file."""
        super().full_data()
        if self.kind == ArticleKind.electronic:
            if reference := library_integration.primary(self):
                print(
                    f"Library file: {reference.sha256}; {reference.size_bytes} bytes; archived={reference.version_id is not None}"
                )
            else:
                print("No library file associated")

    def add_to_clipboard(self) -> None:
        getinput.add_to_clipboard(self.name)

    def remove(self, *, force: bool = False) -> None:
        """Remove a file. If force is True, do not ask for confirmation."""
        if not force:
            if not getinput.yes_no(
                f"Are you sure you want to remove file {self.name}?"
            ):
                return
        print(f"File {self.name} removed.")
        self.kind = ArticleKind.removed

    def merge(self, target: Article | None = None, *, force: bool = False) -> None:
        """Merges this file into another file."""
        if target is None:
            target = self.getter(None).get_one("merge target> ")
        if target is None:
            return
        if self == target:
            print("Can't merge into yourself")
            return
        library_integration.preserve_merge(self, target)
        self.kind = ArticleKind.redirect
        self.path = None
        self.parent = target
        if self.doi is not None and target.doi is None:
            target.doi = self.doi
        if self.url is not None:
            target.add_tag(ArticleTag.AlternativeURL(self.url))
        for tag in self.tags:
            if isinstance(tag, (ArticleTag.Incomplete, ArticleTag.NonOriginal)):
                continue
            target.add_tag(tag)

    def consolidate_copy(self, target: Article | None = None) -> None:
        """Retain this file as another copy of a reviewed publication and redirect."""
        from taxonomy.applicator import generic, library_merge

        if target is None:
            if self.kind is ArticleKind.alternative_version:
                target = self.parent
            if target is None:
                target = self.getter(None).get_one("Preferred Article> ")
        if target is None:
            return
        guard = library_merge.snapshot(self, target)
        if not getinput.yes_no(
            f"Retain {self.name!r} as another copy of {target.name!r} and redirect its Article?",
            default=False,
        ):
            return
        reason = (
            "Confirmed in the Article shell as another copy of the same publication."
        )
        row = generic.Recommendation(
            line_number=1,
            action=generic.CONSOLIDATE_ARTICLE_COPY,
            confidence="high",
            reason=reason,
            evidence=(generic.Evidence("review", reason),),
            object=generic.ObjectSpec("Article", self.id, None, self.name),
            field=None,
            match=guard,
            target=generic.ObjectSpec("Article", target.id, None, target.name),
            schema_version=2,
        )
        try:
            library_merge.consolidate_copy(row, self, target)
        except generic.RecommendationError as exc:
            print(f"Copy consolidation skipped: {exc}")

    def change_folder(self, *, folder: Sequence[str] | None = None) -> None:
        if self.kind is not ArticleKind.electronic and not self.has_pdf():
            print("Article has no library file or PDF backing.")
            return
        old_folder = self.path
        previous = self.relative_path() / (self.name + ".taxonomy")
        try:
            if folder is None:
                models.article.set_path.folder_suggestions(self, allow_skip=True)
            else:
                models.article.set_path.set_path(self, folder)
            self.write_launcher(previous=previous)
        except Exception:
            self.path = old_folder
            raise
        return

    def move(self, newname: str | None = None) -> None:
        while newname is None:
            newname = self.getter("name").get_one_key(
                default=self.name, prompt="New name: "
            )
            if newname is None:
                return
            if self.has(newname):
                print(f"New name already exists: {newname}")
                newname = None
        assert newname is not None, "help the type checker"
        oldname = self.name
        if oldname == newname:
            return
        previous = self.relative_path() / (oldname + ".taxonomy")
        self.name = newname
        try:
            self.write_launcher(previous=previous)
        except Exception:
            self.name = oldname
            raise
        self.create_redirect_static(oldname, self)
        return

    def get_raw_page_regex(self) -> str | None:
        for tag in self.get_tags(self.tags, ArticleTag.RawPageRegex):
            return tag.regex
        if self.parent is not None:
            return self.parent.get_raw_page_regex()
        return None

    def get_matching_item_files(self) -> Iterable[models.ItemFile]:
        explicit = {
            tag.item_file for tag in self.get_tags(self.tags, ArticleTag.ItemFile)
        }
        yield from explicit
        for item in self._get_url_matching_item_files():
            if item not in explicit:
                explicit.add(item)
                yield item

    def _get_url_matching_item_files(self) -> Iterable[models.ItemFile]:
        hdl = self.get_identifier(ArticleTag.HDL)
        if hdl is not None:
            yield from models.item_file.get_matching_item_files(
                f"https://hdl.handle.net/{hdl}"
            )
        if self.url is None:
            return
        yield from models.item_file.get_matching_item_files(self.url)

    def edit_item_file(self) -> None:
        for itf in self.get_matching_item_files():
            itf.edit()

    def open_item_file(self) -> None:
        found_any = False
        for itf in self.get_matching_item_files():
            itf.open()
            found_any = True
        if not found_any:
            print("No matching ItemFile found.")

    def auto_download_item_file(self, *, edit: bool = False) -> None:
        """Download a BHL item PDF and create an ItemFile for this Article.

        - Exits early if a matching ItemFile already exists.
        - Requires a BHL URL resolvable to an item id; otherwise, does nothing.
        - Creates the ItemFile using this Article's citation_group, volume, series, and issue.
        - Opens the ItemFile editor for quick fix-ups.
        """
        # If an ItemFile already exists for this Article's URL, do nothing.
        for _ in self.get_matching_item_files():
            return

        if self.url is None:
            return
        item_id = bhl.get_bhl_item_from_url(self.url)
        if item_id is None:
            return

        # Need a citation group to create an ItemFile
        if self.citation_group is None:
            print(f"Skipping ItemFile creation: {self} has no citation_group")
            return

        pdf_url = f"https://www.biodiversitylibrary.org/itempdf/{item_id}"
        print("Downloading:")
        print(pdf_url)
        resp = httpx.get(pdf_url, follow_redirects=True)
        resp.raise_for_status()

        # Save to intake before registering the ItemFile
        filename = f"{item_id}.pdf"
        target_dir = _options.new_path
        target_dir.mkdir(parents=True, exist_ok=True)
        path = target_dir / filename
        with path.open("xb") as stream:
            stream.write(resp.content)

        # Create ItemFile with fields derived from this Article
        item_url = f"https://www.biodiversitylibrary.org/item/{item_id}"
        itf = models.ItemFile.create(
            filename=filename,
            citation_group=self.citation_group,
            series=self.series,
            volume=self.volume,
            url=item_url,
        )
        print(f"Created {itf}")
        itf.promote_file(path, reason="BHL ItemFile download")
        if edit:
            print("Opening editor to fix fields…")
            itf.edit()

    def dump_pdf_text(self) -> None:
        source = self.get_pdf_source()
        if source is None:
            print("Not a PDF file")
            return
        output_file = (
            re.sub(r"[^a-z\d]+", "-", self.name.lower().removesuffix(".pdf")) + ".txt"
        )
        output_path = Path(
            config.get_options().taxonomy_repo / "data_import" / "data" / output_file
        )
        if output_path.exists():
            print(f"File {output_file} already exists")
            return
        source.validate()
        source.extract_text(output_path, layout=True)
        print(f"Text dumped to {output_path}")

    def get_mac_ocr_text(self) -> str | None:
        if not self.ispdf():
            print("Not a PDF file")
            return None
        # https://blog.greg.technology/2024/01/02/how-do-you-ocr-on-a-mac.html
        with library_integration.local_path(self) as path:
            subprocess.check_call(["shortcuts", "run", "ocr-text", "-i", path])
        return subprocess.check_output(["pbpaste"], text=True)

    def removefirstpage(self) -> bool:
        from taxonomy.library.service import configured_library

        reference = library_integration.primary(self)
        if reference is None:
            raise ValueError("An owned PDF is required")
        reason = "Removed first page from a working copy"
        with configured_library() as library:
            replacement = library.work_copy(
                reference, owner="article", owner_id=self.id, reason=reason
            )
            with library.local_file(reference) as original:
                subprocess.check_call([
                    "gs",
                    "-dBATCH",
                    "-dNOPAUSE",
                    "-q",
                    "-sDEVICE=pdfwrite",
                    "-dFirstPage=2",
                    f"-sOUTPUTFILE={replacement}",
                    str(original),
                ])
        subprocess.check_call(["open", str(replacement)])
        if getinput.yes_no("Promote this replacement, retaining the original?"):
            self.promote_file(replacement, reason=reason)
            return True
        print(f"Working copy retained for review: {replacement}")
        return False

    def get_value_to_show_for_field(self, field: str | None) -> str:
        if field is None:
            return self.name
        return getattr(self, field)

    def get_value_for_field(self, field: str, default: str | None = None) -> Any:
        if field == "author_tags" and not self.author_tags:
            return get_new_authors_list()
        else:
            return super().get_value_for_field(field, default=default)

    def get_required_fields(self) -> Iterable[str]:
        yield "kind"
        yield "type"
        yield "addmonth"
        yield "addday"
        yield "addyear"
        if self.kind == ArticleKind.electronic:
            yield "path"
        yield "name"
        if self.type is not None:
            try:
                yield from _TYPE_TO_FIELDS[self.type]
            except KeyError:
                pass

    def trymanual(self) -> bool:
        if self.type is None:
            return False
        try:
            fields = _TYPE_TO_FIELDS[self.type]
        except KeyError:
            return False
        for field in fields:
            if getattr(self, field, None):
                continue
            if field == "year":
                date = getinput.get_line(
                    "internal publication date> ", history_key="date"
                )
                if date is not None:
                    self.add_tag(
                        ArticleTag.PublicationDate(
                            date=date, source=DateSource.internal, comment=""
                        )
                    )
            else:
                self.fill_field(field)
        return True

    def get_citation_group(self) -> CitationGroup | None:
        """Return a citation group to use for this work."""
        if self.citation_group is not None:
            return self.citation_group
        if self.parent is not None:
            return self.parent.get_citation_group()
        if self.type is ArticleType.BOOK:
            return CitationGroup.getter("name")("book")
        return None

    def get_bhl_item_id(self) -> int | None:
        if self.url is None:
            return None
        return bhl.get_bhl_item_from_url(self.url)

    _virtual_source_path: Path | None = None
    _virtual_pdf_backing: PDFBacking | None = None

    def get_path(self) -> Path:
        """Only virtual proposals have a directly addressable source file."""
        if self.is_virtual and self._virtual_source_path is not None:
            return self._virtual_source_path
        raise ValueError(
            "Use get_pdf_source().local() or openf(); no direct document path"
        )

    @property
    def primary_file(self) -> models.LibraryFile | None:
        reference = library_integration.primary(self)
        return (
            models.LibraryFile(reference.file_id)
            if reference is not None and reference.file_id is not None
            else None
        )

    def get_pdf_reference(self) -> PDFBacking | None:
        return library_integration.pdf_reference(self)

    def export_for_sharing(self) -> Path:
        """Export this Article's PDF to for-sharing without replacing an existing copy."""
        from taxonomy.library.service import configured_library
        from taxonomy.library.sharing import download_name

        reference = self.get_pdf_reference()
        if reference is None:
            raise ValueError("Article has no managed PDF to export")
        target = _options.new_path / "for-sharing" / download_name(self.name, ".pdf")
        with configured_library() as library:
            return library.export(reference, target)

    def share_link(self, *, expires_in: int = 604800, whole_file: bool = False) -> str:
        """Return a download URL; page-backed Articles must opt into sharing the source."""
        from taxonomy.library.sharing import share_link

        reference = self.get_pdf_reference()
        if reference is None:
            raise ValueError("Article has no managed PDF to share")
        if isinstance(reference, MultiPDFReference):
            raise TypeError(
                "The Article is assembled from source PDF ranges with no archived copy of its own"
            )
        selected = (
            reference.start_page != 1
            or reference.end_page is not None
            or bool(reference.auxiliary_ranges)
        )
        if selected and not whole_file:
            raise ValueError(
                "This Article uses selected pages. share_link(whole_file=True) "
                "shares the entire backing PDF, not just the Article's pages."
            )
        name = self.name
        if selected:
            name = f"{name.removesuffix('.pdf')} (whole source).pdf"
        return share_link(reference.file, name=name, expires_in=expires_in)

    def promote_file(
        self,
        path: Path,
        *,
        reason: str,
        expected: int | Literal["current"] | None = "current",
        expected_content: tuple[str, int] | None = None,
    ) -> None:
        library_integration.promote(
            self,
            path,
            reason=reason,
            expected=expected,
            expected_content=expected_content,
        )
        self.write_launcher()

    def write_launcher(self, *, previous: Path | None = None) -> None:
        from taxonomy.library.launchers import write_article

        if (
            not self.is_virtual
            and config.get_options().launcher_path != Path()
            and self.isfile()
        ):
            write_article(self, previous=previous)

    def path_list(self) -> list[str]:
        if self.path is None:
            return []
        else:
            return self.path.split("/")

    def relative_path(self) -> Path:
        """Returns the path relative to the library root."""
        path = self.path_list()
        if not path:
            return Path()
        out = Path(path[0])
        for part in path[1:]:
            out = out / part
        return out

    def burst(self) -> None:
        """Invoke the article burst workflow for this file's name in the burst folder."""
        from .check import LsFile, burst

        with library_integration.local_path(self) as path:
            burst(LsFile(path.parent, path.name), archive_original=False)

    def openf(
        self, place: str = "catalog", *, _seen: frozenset[int] = frozenset()
    ) -> None:
        if place == "temp":
            subprocess.call(["open", str(_options.new_path / self.name)])
            return
        if place != "catalog":
            raise ValueError(f"invalid place {place}")
        if self.id in _seen:
            raise ValueError("Cycle in Article open target")
        if self.kind is ArticleKind.redirect and self.parent is not None:
            self.parent.openf(_seen=_seen | {self.id})
            return
        try:
            if library_integration.open_document(self):
                return
        except NotAvailableOffline as e:
            print(f"Cannot open {self} offline: {e}")
            return
        if self.is_virtual:
            source = self.get_pdf_source()
            if source is not None:
                source.validate()
                print(
                    f"PDF pages {source.start_page}–{source.end_page or 'end'} in {source.path.name}"
                )
                subprocess.call(["open", str(source.path)])
                return
        if not self.is_invalid() and self.parent is not None:
            print(
                "No library file associated with this Article. Use open_parent to open its parent."
            )
        else:
            print("No library file associated with this Article")

    def open_parent(self) -> None:
        """Open the linked parent as a separate document."""
        if self.parent is None or self.is_invalid():
            print("No bibliographic parent associated with this Article")
        else:
            self.parent.openf()

    def open_secondary(self) -> None:
        """Choose and open another copy associated with this Article."""
        library_integration.open_secondary_document(self)

    def isfile(self) -> bool:
        """Whether this Article has a document of its own or selected PDF pages."""
        return self.kind.is_electronic() or self.has_pdf()

    def isnofile(self) -> bool:
        return not self.isfile()

    def issupplement(self) -> bool:
        return self.type == ArticleType.SUPPLEMENT

    def isredirect(self) -> bool:
        return self.kind == ArticleKind.redirect

    def is_in_press(self) -> bool:
        return self.start_page == "in press"

    def is_full_issue(self) -> bool:
        return any(self.get_tags(self.tags, ArticleTag.FullIssue))

    def lacks_full_text(self) -> bool:
        return (
            self.kind is ArticleKind.no_copy
            or self.has_tag(ArticleTag.NonOriginal)
            or self.has_tag(ArticleTag.Incomplete)
        )

    def numeric_year(self) -> int:
        return self.get_date_object().year

    def get_year_only(self) -> str | None:
        if self.year is None:
            return None
        if re.fullmatch(r"\d{4}-\d{4}", self.year):
            return self.year
        return self.year.split("-")[0]

    def get_date_object(self) -> datetime.date:
        if self.type is ArticleType.SUPPLEMENT and self.parent is not None:
            return self.parent.get_date_object()
        return get_date_object(self.year)

    def is_unpublished(self) -> bool:
        year = self.valid_numeric_year()
        if year is not None and year < 1758:
            return True
        if self.has_tag(ArticleTag.UnavailableElectronic):
            return True
        if self.has_tag(ArticleTag.InPress):
            return True
        if self.has_tag(ArticleTag.PlacedOnIndex):
            return True
        if self.type in (ArticleType.THESIS, ArticleType.WEB):
            return True
        return False

    def valid_numeric_year(self) -> int | None:
        if self.year is not None and is_valid_date(self.year):
            return self.numeric_year()
        else:
            return None

    def numeric_start_page(self) -> int:
        return to_int(self.start_page)

    def numeric_end_page(self) -> int:
        return to_int(self.end_page)

    def ispdf(self) -> bool:
        return self.kind is ArticleKind.electronic and self.name.endswith(".pdf")

    def is_page_in_range(self, page: int) -> bool:
        if self.pages:
            try:
                pages = int(self.pages)
            except ValueError:
                return False
            return page <= pages
        elif self.start_page and self.end_page:
            try:
                start_page = int(self.start_page)
                end_page = int(self.end_page)
            except ValueError:
                return False
            return page in range(start_page, end_page + 1)
        else:
            return False

    def get_pdf_source(
        self, *, _seen: frozenset[int] = frozenset()
    ) -> PDFSource | None:
        """Resolve readable content without changing file-ownership semantics.

        PartLocation offsets are relative to the parent's selected PDF pages.
        """
        reference = library_integration.pdf_reference(self)
        if reference is not None:
            return library_integration.source(reference)
        if not self.is_virtual:
            return None
        if self._virtual_pdf_backing is not None:
            return library_integration.source(self._virtual_pdf_backing)
        identity = self.id
        if identity in _seen:
            raise ValueError("Cycle in Article PDF parent chain")
        seen = _seen | {identity}
        if self.kind in (ArticleKind.removed, ArticleKind.redirect):
            return None
        if self.kind.is_electronic():
            if self.name.lower().endswith(".pdf"):
                return PDFSource(self.get_path())
            return None
        tags = list(self.get_tags(self.tags, ArticleTag.ItemFile))
        if len(tags) > 1:
            raise ValueError("Multiple ItemFile ranges on Article")
        if tags:
            tag = tags[0]
            extra = sorted(
                (tag.start_page, tag.end_page)
                for tag in self.get_tags(self.tags, ArticleTag.AuxiliaryPageRange)
            )
            # A proposed Article can refer to an already catalogued ItemFile.
            if file := library_integration.primary(tag.item_file):
                return library_integration.source(
                    PDFReference(file, tag.start_page, tag.end_page, tuple(extra))
                )
            return PDFSource(
                tag.item_file.get_path(), tag.start_page, tag.end_page, tuple(extra)
            )
        if self.kind is ArticleKind.part and self.parent is not None:
            locations = list(self.get_tags(self.tags, ArticleTag.PartLocation))
            if locations:
                if len(locations) != 1 or locations[0].parent != self.parent:
                    raise ValueError("Ambiguous PartLocation for PDF access")
                source = self.parent.get_pdf_source(_seen=seen)
                if source is not None:
                    return source.select(locations[0].start_page, locations[0].end_page)
        return None

    def has_pdf(self) -> bool:
        """Whether PDF content is configured, without accessing local storage."""
        if self.is_virtual:
            return self.get_pdf_source() is not None
        return self.get_pdf_reference() is not None

    def get_pdf_page_label(self, page: int) -> str:
        try:
            source = self.get_pdf_source()
            if source is not None and not self.kind.is_electronic():
                if isinstance(source.reference, MultiPDFReference):
                    return f"Page {page} ({_source_page_label(source.reference, page)})"
                return f"Page {page} (source PDF page {source.page_number(page)})"
        except ValueError:
            # Search results may outlive an edited range until the next reindex.
            return f"Page {page} (PDF backing changed; reindex needed)"
        return f"Page {page}"

    def get_indexed_page_label(
        self, page: int, *, reference: PDFBacking | None = None
    ) -> str:
        reference = reference or _search.get_indexed_source(self.id)
        if reference is None:
            return self.get_pdf_page_label(page)
        current = self.get_pdf_reference()
        changed = current is not None and reference.cache_key() != current.cache_key()
        suffix = "; earlier scan" if changed else ""
        return f"Page {page} ({_source_page_label(reference, page)}{suffix})"

    def open_indexed_source(self, *, expected_source: str) -> None:
        from taxonomy.library.references import ConflictError, verify

        reference = _search.get_indexed_source(self.id)
        if reference is None or reference.cache_key() != expected_source:
            raise ConflictError("Search result is stale; search again before opening")
        if isinstance(reference, MultiPDFReference):
            from taxonomy.library.service import configured_library

            with configured_library() as library:
                library.open_assembled_pdf(
                    reference.map_files(library.catalog.refresh), name=self.name
                )
            return
        if reference.file.file_id is None:
            # Legacy indexes also bind bytes and ranges, without requiring the
            # remote-library schema or trusting a path supplied by the client.
            source = self.get_pdf_source()
            if source is None:
                raise ConflictError("Indexed PDF is no longer available")
            if isinstance(source.reference, MultiPDFReference):
                raise ConflictError("Indexed PDF changed; reindex before opening")
            if source.reference is not None:
                if (
                    source.reference.file.identity() != reference.file.identity()
                    or source.reference.cache_key() != reference.cache_key()
                ):
                    raise ConflictError("Indexed PDF changed; reindex before opening")
                # Migration may have happened since indexing. Use managed opening
                # so the cache retains a viewer hold for the newly managed file.
                reference = source.reference
            else:
                selected = PDFReference(
                    reference.file,
                    source.start_page,
                    source.end_page,
                    source.auxiliary_ranges,
                )
                if selected.cache_key() != reference.cache_key():
                    raise ConflictError(
                        "Indexed page selection changed; reindex before opening"
                    )
                verify(source.path, reference.file)
                subprocess.run(["open", str(source.path)], check=True)
                return
        from taxonomy.library.service import configured_library

        with configured_library() as library:
            # Receipts may advance, but an ID must never resolve to other bytes.
            file = library.catalog.refresh(reference.file)
            library.open(file, name=self.name, selection=reference)

    def getpdfcontent(self) -> str:
        source = self.get_pdf_source()
        if source is None:
            raise ValueError(f"attempt to get PDF content for non-file {self}")
        with source.local() as local:
            local.validate()
            first_page = PDFSource(local.path, local.start_page, local.start_page)
            return subprocess.check_output(first_page.command("-")).decode(
                "utf-8", "replace"
            )

    def get_all_pdf_pages(self) -> list[str]:
        source = self.get_pdf_source()
        if source is None:
            return []
        return split_pdf_text(
            source.read_text(_options.pdf_text_path / f"{self.id}.txt")
        )

    def store_pdf_content(self, *, force: bool = False) -> Path | None:
        source = self.get_pdf_source()
        if source is None:
            return None
        expected_path = _options.pdf_text_path / f"{self.id}.txt"
        return source.store_text(expected_path, force=force)

    def index_pdf_for_search(self, *, force_extract: bool = False) -> int:
        """Replace indexed pages with the current selection, numbered from one."""
        from taxonomy.library.references import verify

        source = self.get_pdf_source()
        reference = source.indexed_reference() if source is not None else None
        pages = (
            []
            if source is None
            else split_pdf_text(
                source.read_text(
                    _options.pdf_text_path / f"{self.id}.txt", force=force_extract
                )
            )
        )
        if source is not None and source.reference is None:
            assert isinstance(reference, PDFReference)
            verify(source.path, reference.file)
        _search.replace_article_pages(
            self.id, pages=pages, year=self.valid_numeric_year(), source=reference
        )
        return len(pages)

    def find_earlier_usages(self) -> None:
        for nam in models.name.name.get_ordered_names(self.get_new_names()):
            if nam.original_citation != self:
                continue
            nam.find_older_usages_auto()

    # Authors

    def get_authors(self) -> list[Person]:
        if self.type is ArticleType.SUPPLEMENT and self.parent is not None:
            return self.parent.get_authors()
        if self.author_tags is None:
            return []
        return [author.person for author in self.author_tags]

    def reverse_authors(self) -> None:
        authors = self.get_authors()
        self.author_tags = [  # type: ignore[assignment]
            AuthorTag.Author(person=person) for person in reversed(authors)
        ]

    def taxonomic_authority(self) -> tuple[str, str]:
        return (Person.join_authors(self.get_authors()), self.get_year_only() or "")

    def romanized_taxonomic_authority(self) -> tuple[str, str]:
        return (
            Person.join_authors(self.get_authors(), romanize=True),
            self.get_year_only() or "",
        )

    def author_set(self) -> set[int]:
        return {pair[1] for pair in self.get_raw_tags_field("author_tags")}

    def add_comment(
        self, kind: ArticleCommentKind | None = None, text: str | None = None
    ) -> ArticleComment | None:
        return ArticleComment.create_interactively(article=self, kind=kind, text=text)

    def add_misc_data(self, text: str) -> None:
        if self.misc_data is None:
            self.misc_data = text
        else:
            self.misc_data = f"{self.misc_data} {text}"

    def add_tag(self, tag: adt.ADT) -> None:
        if self.tags is None:
            self.tags = [tag]
        else:
            self.tags = (*self.tags, tag)  # type: ignore[assignment]

    def add_bibliography_url(self) -> None:
        biblio = getinput.get_line("Bibliography> ")
        if not biblio:
            return
        if not biblio.isnumeric():
            print("Bibliography must be a number")
            return
        url = f"https://www.biodiversitylibrary.org/bibliography/{biblio}"
        self.set_or_replace_url(url)

    def set_or_replace_url(self, url: str | None = None) -> None:
        if url is None:
            url = getinput.get_line("url> ")
            if url is None:
                return
        if self.url:
            self.add_tag(ArticleTag.AlternativeURL(self.url))
        self.url = url

    @classmethod
    def with_tag(cls, tag_cls: ArticleTag._Constructor) -> Query[Self]:  # type: ignore[name-defined]
        return cls.select_valid().filter(Article.tags.contains(f"[{tag_cls._tag},"))

    def has_tag(self, tag_cls: ArticleTag._Constructor) -> bool:  # type: ignore[name-defined]
        tag_id = tag_cls._tag
        return any(tag[0] == tag_id for tag in self.get_raw_tags_field("tags"))

    def geturl(self) -> str | None:
        # get the URL for this file from the data given. Preferences:
        # 1. BHL URL
        if self.url:
            parsed = urlparse.parse_url(self.url)
            if isinstance(parsed, urlparse.BhlUrl):
                return self.url
        # 2. DOI
        if self.doi:
            return f"https://doi.org/{self.doi}"
        # 3. Other identifiers
        tries = {
            ArticleTag.JSTOR: "https://www.jstor.org/stable/",
            ArticleTag.PMID: "https://www.ncbi.nlm.nih.gov/pubmed/",
            ArticleTag.PMC: "https://www.ncbi.nlm.nih.gov/pmc/articles/",
        }
        for identifier, url in tries.items():
            value = self.get_identifier(identifier)
            if value:
                return url + value
        # 4. HDL
        for tag in self.get_tags(self.tags, ArticleTag.HDL):
            url = f"https://hdl.handle.net/{tag.text}"
            if tag.urlappend:
                url += f"?urlappend={urllib.parse.quote(tag.urlappend)}"
            return url
        # 5. Other URL
        if self.url:
            return self.url
        # 6. Parent URL
        if self.parent is not None:
            return self.parent.geturl()
        return None

    def has_bhl_link(self) -> bool:
        if not self.url:
            return False
        return isinstance(urlparse.parse_url(self.url), urlparse.BhlUrl)

    def has_bhl_link_with_pages(self) -> bool:
        if not self.url:
            return False
        match urlparse.parse_url(self.url):
            case urlparse.BhlItem(item_id):
                return not bhl.is_external_item(item_id)
            case urlparse.BhlPart() | urlparse.BhlPage() | urlparse.BhlBibliography():
                return True
        return False

    def openurl(self) -> bool:
        # open the URL associated with the file
        url = self.geturl()
        if not url:
            print("No URL to open")
            return False
        else:
            subprocess.check_call(["open", url])
            return True

    def get_identifier(self, identifier: builtins.type[adt.ADT]) -> str | None:
        for tag in self.get_tags(self.tags, identifier):
            if hasattr(tag, "text"):
                return tag.text
        return None

    def get_article_identifier(
        self, article_identifier: ArticleIdentifier
    ) -> str | None:
        match article_identifier:
            case ArticleIdentifier.doi:
                return self.doi
            case ArticleIdentifier.jstor:
                return self.get_identifier(ArticleTag.JSTOR)
            case ArticleIdentifier.hdl:
                return self.get_identifier(ArticleTag.HDL)
            case ArticleIdentifier.pmid:
                return self.get_identifier(ArticleTag.PMID)
            case ArticleIdentifier.pmc:
                return self.get_identifier(ArticleTag.PMC)
            case _:
                assert_never(article_identifier)
        return None

    def get_title(self) -> str:
        if self.title is None:
            return "[Untitled]"
        else:
            return self.title.replace(r"\ ", " ")

    def get_enclosing(self) -> Self | None:
        if self.parent is not None:
            return cast(Self, self.parent)
        else:
            return None

    def concise_author_year(self) -> tuple[str, str]:
        authors_list = self.get_authors()
        if len(authors_list) > 2:
            authors = f"{authors_list[0].taxonomic_authority()} et al."
        else:
            authors, _ = self.taxonomic_authority()
        year = str(self.valid_numeric_year() or self.year or "")
        return authors, year

    def concise_citation(self) -> str:
        authors, year = self.concise_author_year()
        return f"{authors} ({year})"

    def concise_markdown_link(self) -> str:
        return f"[{self.concise_citation()}](/a/{self.id})"

    def markdown_link(self) -> str:
        cite = self.cite()
        return f"[{cite}](/a/{self.id})"

    def format(
        self,
        *,
        quiet: bool = False,
        cfg: LintConfig = LintConfig(
            autofix=True, interactive=True, verbose=False, manual_mode=False
        ),
    ) -> bool:
        self.specify_authors()
        return super().format(quiet=quiet, cfg=cfg)

    def lint(self, cfg: LintConfig) -> Iterable[LintResult]:
        yield from models.article.lint.LINT.run(self, cfg)

    def lint_invalid(self, cfg: LintConfig) -> Iterable[LintResult]:
        if self.kind is ArticleKind.redirect and self.path not in (None, "", "NOFILE"):
            yield "redirect Article has an unused library folder"

    @classmethod
    def clear_lint_caches(cls) -> None:
        models.article.lint.LINT.clear_caches()

    def lint_all_associated(self, cfg: LintConfig = LintConfig()) -> None:
        super().lint_all_associated(cfg=cfg)
        taxa = {nam.taxon for nam in self.get_new_names()}
        taxon_list = sorted(taxa, key=lambda t: t.valid_name)
        self.lint_object_list(taxon_list, cfg=cfg)

    def cite_interactive(self) -> None:
        citetype = getinput.get_with_completion(
            _CITE_FUNCTIONS, "cite type> ", disallow_other=True
        )
        if not citetype:
            return
        print(self.cite(citetype))

    def cite(self, citetype: str = "paper") -> str:
        if self.issupplement() and self.parent is not None:
            return self.parent.cite(citetype=citetype)
        if citetype in _CITE_FUNCTIONS:
            return _CITE_FUNCTIONS[citetype](self)
        else:
            raise ValueError(f"unknown citetype {citetype}")

    def finddoi(self) -> bool:
        if self.doi:
            return True
        if (
            self.type is ArticleType.JOURNAL
            and self.citation_group
            and self.volume
            and self.start_page
        ):
            print(f"Trying to find DOI for file {self.name}... ")
            doi = models.article.api_data.get_doi_from_crossref(self)
            if doi is None:
                print("nothing found")
                return False
            else:
                print(f"found doi {doi}")
                self.doi = doi
                return True
        return False

    def print_doi_information(self) -> None:
        if not self.doi:
            return
        result = models.article.api_data.get_doi_json(self.doi)
        if result and result.get("message"):
            data = {
                key: value
                for key, value in result["message"].items()
                # Filter out list of references, really long and not that interesting to us
                if key != "reference"
            }
            pprint.pprint(data, sort_dicts=False)

    def print_pubmed_esummary(self) -> None:
        pmid = self.get_identifier(ArticleTag.PMID)
        if not pmid:
            return
        data = models.article.api_data.get_pubmed_esummary(pmid)
        pprint.pprint(data, sort_dicts=False)

    def print_pmc_information(self) -> None:
        pmc = self.get_identifier(ArticleTag.PMC)
        if not pmc:
            return
        rec = models.article.api_data.get_europe_pmc_record(pmc)
        if rec is None:
            print("No Europe PMC record found for", pmc)
            return
        pprint.pprint(rec, sort_dicts=False)

    def print_zoobank_data(self) -> None:
        for lsid in self.get_tags(self.tags, ArticleTag.LSID):
            data = zoobank.get_zoobank_data_for_article(lsid.text)
            pprint.pprint(data, sort_dicts=False)

    def print_jstor_information(self) -> None:
        # Prefer explicit JSTOR tag; fall back to DOI if it's a JSTOR DOI
        jstor_id = self.get_identifier(ArticleTag.JSTOR)
        row = None
        used = None
        if jstor_id:
            doi = f"10.2307/{jstor_id}"
            row = jstor_db.get_by_ithaka_doi(doi)
            used = doi
        elif self.doi and self.doi.startswith("10.2307/"):
            row = jstor_db.get_by_ithaka_doi(self.doi)
            used = self.doi
        if row is None and self.citation_group is not None and self.title:
            cand = jstor_db.find_best_jstor_match(
                journal_name=self.citation_group.name,
                volume=self.volume,
                title=self.title,
            )
            if cand is not None:
                print(f"Best JSTOR candidate (sim={cand.similarity:.2f}):")
                row = cand.row
        if row is None:
            print("No JSTOR information found in local database")
            return
        if used:
            print(f"JSTOR record for {used}:")
        pprint.pprint(row, sort_dicts=False)

    def maybe_remove_corrupt_doi(self) -> None:
        if self.doi is None:
            return
        if not models.article.api_data.is_doi_valid(self.doi):
            print(f"{self}: remove invalid DOI: {self.doi}")
            self.add_misc_data(f"Removed invalid doi: {self.doi}.")
            self.doi = None

    def expand_doi(
        self,
        *,
        overwrite: bool = False,
        verbose: bool = False,
        set_fields: bool = True,
        clear_cache: bool = False,
    ) -> dict[str, Any]:
        if not self.doi:
            return {}
        if clear_cache:
            models.article.api_data.clear_doi_cache(self.doi)
        data = models.article.api_data.expand_doi_json(self.doi)
        if set_fields:
            models.article.add_data.set_multi(
                self, data, only_new=not overwrite, verbose=verbose
            )
        return data

    def expand_bhl_part(
        self,
        *,
        url: str | None = None,
        overwrite: bool = False,
        verbose: bool = False,
        set_fields: bool = True,
    ) -> dict[str, Any]:
        if url is None:
            url = self.url
        if not url:
            return {}
        match urlparse.parse_url(url):
            case urlparse.BhlPart(part_id):
                data = models.article.add_data.get_bhl_part_data_from_part_id(part_id)
                if set_fields:
                    models.article.add_data.set_multi(
                        self, data, only_new=not overwrite, verbose=verbose
                    )
            case _:
                data = {}
        return data  # static analysis: ignore[possibly_undefined_name]

    def set_multi(self, data: dict[str, Any]) -> None:
        defer_year = models.article.add_data.has_machine_publication_date(data)
        for key, value in clean_strings_recursively(data).items():
            if key == "year" and defer_year:
                continue
            if key == "tags" and defer_year:
                value = tuple(dict.fromkeys((*self.tags, *value)))
            self.set_from_raw(key, value)
        if defer_year:
            models.article.add_data.set_publication_date_from_metadata(
                self, only_new=False
            )
        # Somehow this doesn't always autosave
        self.save()

    def set_from_raw(self, attr: str, value: Any) -> None:
        if attr == "author_tags":
            self.set_author_tags_from_raw(value)
        elif attr == "journal":
            self.citation_group = CitationGroup.get_or_prompt(value)
        elif attr in self.fields():
            setattr(self, attr, value)

    def set_author_tags_from_raw(
        self,
        value: Any,
        *,
        confirm_creation: bool = False,
        confirm_replacement: bool = False,
    ) -> None:
        for params in value:
            if params["family_name"].isupper():
                params["family_name"] = params["family_name"].title()
        if confirm_creation:
            for params in value:
                print(params)
            if not getinput.yes_no("Change authors? "):
                return
        new_tags = [
            AuthorTag.Author(person=Person.get_or_create_unchecked(**params))
            for params in value
        ]
        if self.author_tags is not None:
            if len(self.author_tags) == len(new_tags):
                new_tags = [
                    (
                        existing
                        if existing.person.is_more_specific_than(new.person)
                        else new
                    )
                    for existing, new in zip(self.author_tags, new_tags, strict=True)
                ]
            getinput.print_diff(self.author_tags, new_tags)
        if confirm_replacement:
            if not getinput.yes_no("Replace authors? "):
                self.fill_field("author_tags")
                return
        self.author_tags = new_tags  # type: ignore[assignment]

    def has_initials_only_authors(self) -> bool:
        return any(
            author.get_level() is PersonLevel.initials_only
            for author in self.get_authors()
        )

    def specify_authors(
        self,
        level: PersonLevel | None = PersonLevel.initials_only,
        *,
        should_open: bool = True,
    ) -> None:
        if self.has_tag(ArticleTag.InitialsOnly) or not self.author_tags:
            return
        opened = False
        for author in self.get_authors():
            if level is not None and author.get_level() is not level:
                continue
            if not opened and should_open:
                self.openf()
                opened = True
            author.edit_tag_sequence_on_object(
                self, "author_tags", AuthorTag.Author, "articles"
            )
        if level is not None:
            bad_authors = [
                author for author in self.get_authors() if author.get_level() is level
            ]
            if bad_authors:
                print(f"Remaining authors at level {level}: {bad_authors}")
                if getinput.yes_no("Add InitialsOnly tag? "):
                    self.add_tag(ArticleTag.InitialsOnly)
                else:
                    self.edit()

    def recompute_authors_from_jstor(
        self, *, confirm: bool = True, force: bool = False
    ) -> None:
        if not self.doi:
            return
        if not force and all(
            author.get_level() > PersonLevel.initials_only
            for author in self.get_authors()
        ):
            return
        data = models.article.add_data.get_jstor_data(self)
        self._recompute_authors_from_data(data, confirm=confirm)

    def recompute_authors_from_doi(
        self, *, confirm: bool = True, force: bool = False
    ) -> None:
        if not self.doi:
            return
        if not force and not all(
            author.get_level() >= PersonLevel.initials_only
            for author in self.get_authors()
        ):
            return
        data = models.article.api_data.expand_doi_json(self.doi)
        self._recompute_authors_from_data(data, confirm=confirm)

    def _recompute_authors_from_data(
        self, data: dict[str, Any], *, confirm: bool
    ) -> None:
        if not data or "author_tags" not in data:
            print(f"Skipping because of no authors in {data}")
            return
        if not confirm and len(data["author_tags"]) != len(
            self.get_raw_tags_field("author_tags")
        ):
            print(f"Skipping because of length mismatch in {data}")
            return
        models.article.add_data.set_author_tags_from_raw(
            self, data["author_tags"], only_new=False, interactive=confirm
        )

    @classmethod
    def recompute_all_incomplete_authors(cls, limit: int | None = None) -> None:
        for art in (
            cls.select_valid().filter(cls.doi != None, cls.doi != "").limit(limit)
        ):
            if art.doi is not None and art.doi.startswith("10.2307/"):
                continue  # JSTOR dois aren't real
            authors = art.get_authors()
            if authors and all(
                author.get_level() is PersonLevel.initials_only for author in authors
            ):
                print(art)
                print(art.get_authors())
                art.recompute_authors_from_doi(confirm=False)
                getinput.flush()

    def ce_diversity(self) -> None:
        by_rank: Counter[tuple[Rank, bool]] = Counter()
        for ce in self.get_classification_entries():
            is_dubious = ce.has_tag(
                models.classification_entry.ClassificationEntryTag.TreatedAsDubious
            )
            by_rank[ce.rank, is_dubious] += 1
        for (rank, is_dubious), count in by_rank.most_common():
            print(f"{rank.display_name}{' (dubious)' if is_dubious else ''}: {count}")

    def display(self, *, full: bool = False) -> None:
        print(self.cite())

    def display_names(self, *, full: bool = False, organized: bool = True) -> None:
        print(repr(self))
        new_names = sorted(
            self.get_new_names(), key=lambda nam: nam.numeric_page_described()
        )
        if new_names:
            print(f"New names ({len(new_names)}):")
            if full or not organized:
                for nam in new_names:
                    nam.display(full=full)
            else:
                pairs = [(nam.get_description(), nam.taxon) for nam in new_names]
                models.taxon.display_organized(pairs)

    def display_classification_entries(self, max_depth: int = 2) -> None:
        ces = self.get_classification_entries().filter(
            models.classification_entry.ClassificationEntry.parent == None
        )
        print(repr(self))
        for ce in sorted(ces, key=lambda ce: ce.numeric_page()):
            ce.display(depth=2, max_depth=max_depth)

    def display_type_localities(self) -> None:
        print(repr(self))
        new_names = sorted(
            self.get_new_names().filter(models.Name.type_locality != None),
            key=lambda nam: nam.type_locality.name,
        )
        if new_names:
            print(f"New names ({len(new_names)}):")
            current_tl: models.Location | None = None
            for nam in new_names:
                if nam.type_locality != current_tl:
                    print(f"    {nam.type_locality!r}")
                    current_tl = nam.type_locality
                print(f"{' ' * 8}{nam.get_description()}", end="")

    def get_children(self) -> "Query[Article]":
        return Article.select_valid().filter(
            Article.parent == self,
            Article.kind != ArticleKind.redirect,
            Article.kind != ArticleKind.alternative_version,
        )

    def display_children(self, indent: int = 4) -> None:
        children = sorted(self.get_children(), key=lambda art: art.numeric_start_page())
        for child in children:
            print(
                f"{' ' * indent}{child.start_page}–{child.end_page}"
                f" {{{child.name}}} {child.cite()}"
            )
            child.display_children(indent=indent + 4)

    def copy_year_for_names(self, *, force: bool = False) -> None:
        new_names = list(self.get_new_names())
        issue = None
        for nam in new_names:
            for issue in models.name.lint.other.check_year_matches(nam, LintConfig()):
                print(issue)
        if issue is None:
            return
        if not force and not getinput.yes_no("Change names? "):
            return
        for nam in new_names:
            nam.copy_year(quiet=True)

    def get_page_title(self) -> str:
        return self.cite()

    def __str__(self) -> str:
        return f"{{{self.name}}}"

    def __repr__(self) -> str:
        return f"{{{self.name}: {self.cite()}}}"

    def add_child(self) -> Article | None:
        return self.create_interactively(
            kind=ArticleKind.part, type=ArticleType.CHAPTER, parent=self
        )

    @classmethod
    def has(cls, file: str) -> bool:
        """Returns whether an entry of this name exists."""
        return cls.select().filter(name=file).count() > 0

    @classmethod
    def maybe_get(cls, file: str) -> Article | None:
        try:
            return cls.get(name=file)
        except cls.DoesNotExist:
            return None

    @classmethod
    def create_interactively(
        cls, name: str | None = None, **kwargs: Any
    ) -> Article | None:
        if name is None:
            name = cls.getter("name").get_one_key("name> ")
        if name is None:
            return None

        article = cls.create_nofile_static(name, **kwargs)
        if article is None:
            return None
        models.article.add_data.add_data_for_new_file(article)
        return article

    @classmethod
    def create_redirect(
        cls, name: str | None = None, target: Article | None = None
    ) -> Article | None:
        if name is None:
            name = cls.getter("name").get_one_key("name> ")
        if name is None:
            return None
        if cls.has(name):
            print(f"{name} already exists")
            return None
        if target is None:
            target = cls.getter("name").get_one("redirect target> ")
        if target is None:
            return None
        return cls.create_redirect_static(name, target)

    @classmethod
    def create_redirect_static(cls, name: str, target: Article) -> Article:
        return cls.make(
            name, kind=ArticleKind.redirect, type=ArticleType.REDIRECT, parent=target
        )

    @classmethod
    def create_nofile_static(cls, name: str, **kwargs: Any) -> Article | None:
        if cls.has(name):
            print(f"{name} already exists")
            return None
        suffix = Path(name).suffix
        if suffix and suffix.isalnum() and not suffix.isnumeric():
            print(f"{name}: NOFILE path may not have a suffix")
            return None
        kwargs.setdefault("kind", ArticleKind.no_copy)
        return cls.make(name, **kwargs)

    @classmethod
    def make(cls, name: str, **values: Any) -> Article:
        dt = datetime.datetime.now(tz=datetime.UTC)
        return cls.create(
            name=name,
            addmonth=str(dt.month),
            addday=str(dt.day),
            addyear=str(dt.year),
            **values,
        )

    @classmethod
    def iter_library_articles(cls) -> Iterator[Article]:
        """Read catalog placements, including backed Articles filed at the root."""
        for article in cls.select_valid():
            if article.path:
                if article.path.partition("/")[0] != "NOFILE":
                    yield article
            elif article.kind.is_electronic() or article.has_pdf():
                yield article

    @classmethod
    def rebuild_folder_cache(cls) -> FolderTree:
        cls.folder_tree = FolderTree(cls.iter_library_articles())
        return cls.folder_tree

    @classmethod
    def get_foldertree(cls) -> FolderTree:
        if cls.folder_tree is None:
            return cls.rebuild_folder_cache()
        return cls.folder_tree


class ArticleComment(BaseModel):
    article = Field[Article]("article_id", related_name="comments")
    kind = Field[ArticleCommentKind]()
    date = Field[int]()
    text = TextField()

    call_sign = "AC"
    clirm_table_name = "article_comment"

    search_fields: ClassVar[list[SearchField]] = [
        SearchField(SearchFieldType.literal, "kind"),
        SearchField(SearchFieldType.text, "text", highlight_enabled=True),
    ]

    def get_page_title(self) -> str:
        """Return a public title without exposing the Article's internal filename."""
        return f"Comment on {self.article.get_page_title()}"

    def get_search_dicts(self) -> list[dict[str, Any]]:
        return [{"kind": self.kind.name, "text": self.text}]

    @classmethod
    def make(
        cls, article: Article, kind: ArticleCommentKind, text: str, **kwargs: Any
    ) -> ArticleComment:
        return cls.create(
            article=article, kind=kind, text=text, date=int(time.time()), **kwargs
        )

    @classmethod
    def create_interactively(
        cls,
        article: Article | None = None,
        kind: ArticleCommentKind | None = None,
        text: str | None = None,
        **kwargs: Any,
    ) -> ArticleComment:
        if article is None:
            article = cls.get_value_for_foreign_key_field_on_class(
                "article", allow_none=False
            )
        assert article is not None
        if kind is None:
            kind = getinput.get_enum_member(
                ArticleCommentKind, prompt="kind> ", allow_empty=False
            )
        if text is None:
            text = getinput.get_line(prompt="text> ")
        assert text is not None
        return cls.make(article=article, kind=kind, text=text, **kwargs)

    def get_description(self) -> str:
        components = [
            self.kind.name,
            datetime.datetime.fromtimestamp(self.date, tz=datetime.UTC).strftime(
                "%b %d, %Y %H:%M:%S"
            ),
        ]
        return f'{self.text} ({"; ".join(components)})'


Citer = Callable[[Article], str]
CiterT = TypeVar("CiterT", bound=Citer)
_CITE_FUNCTIONS: dict[str, Citer] = {}


def register_cite_function(name: str) -> Callable[[CiterT], CiterT]:
    def decorator(citer: CiterT) -> CiterT:
        _CITE_FUNCTIONS[name] = citer
        return citer

    return decorator


class PresenceStatus(enum.IntEnum):
    absent = 0
    to_be_determined = 1
    probably_absent = 2
    present = 3
    inferred = 4  # absent in the article, but the article contains an LSID for a name


class ArticleTag(adt.ADT):
    # identifiers
    ISBN(text=Managed, tag=1)  # type: ignore[name-defined]
    Eurobats(text=Managed, tag=2)  # type: ignore[name-defined]
    HDL(text=Managed, urlappend=NotRequired[Managed], tag=3)  # type: ignore[name-defined]
    JSTOR(text=Managed, tag=4)  # type: ignore[name-defined]
    PMID(text=Managed, tag=5)  # type: ignore[name-defined]
    # TODO: Why does this exist? Should be on the CitationGroup
    ISSN(text=Managed, tag=6)  # type: ignore[name-defined]
    PMC(text=Managed, tag=7)  # type: ignore[name-defined]

    # other
    Edition(text=Managed, tag=8)  # type: ignore[name-defined]
    FullIssue(comment=NotRequired[Markdown], tag=9)  # type: ignore[name-defined]
    NonOriginal(comment=NotRequired[Markdown], tag=10)  # type: ignore[name-defined]
    # The article doesn't give full names for the authors
    InitialsOnly(tag=11)  # type: ignore[name-defined]
    # We can't fill_data_from_paper() because the article is in a language
    # I don't understand.
    NeedsTranslation(language=SourceLanguage, tag=12)  # type: ignore[name-defined]
    # Ignore lints with a specific label
    IgnoreLint(label=Managed, comment=NotRequired[Markdown], tag=13)  # type: ignore[name-defined]

    PublicationDate(source=DateSource, date=Managed, comment=NotRequired[Markdown], calendar=NotRequired[Calendar], tag=14)  # type: ignore[name-defined]
    LSID(text=Managed, present_in_article=PresenceStatus, tag=15)  # type: ignore[name-defined]

    # All references must be moved to children
    MustUseChildren(tag=16)  # type: ignore[name-defined]

    # Electronic-only publication that is not available according to the ICZN
    # (e.g., it doesn't have an LSID present in the article)
    UnavailableElectronic(comment=NotRequired[Markdown], tag=17)  # type: ignore[name-defined]
    # Like UnavailableElectronic, but expected to be available in the future
    InPress(comment=NotRequired[Markdown], tag=18)  # type: ignore[name-defined]

    # Link to a relevant page in docs/biblio/
    BiblioNote(text=Managed, tag=19)  # type: ignore[name-defined]

    AlternativeURL(url=URL, tag=20)  # type: ignore[name-defined]

    Incomplete(comment=NotRequired[Markdown], tag=21)  # type: ignore[name-defined]

    # Indicates there are multiple articles on a single page
    PartialPage(tag=22)  # type: ignore[name-defined]

    # DOI is for a more general work (e.g., the entire "Notes" section)
    GeneralDOI(comment=NotRequired[Markdown], tag=23)  # type: ignore[name-defined]

    BHLWrongPageNumbers(comment=NotRequired[Markdown], tag=24)  # type: ignore[name-defined]

    # Indicates that ClassificationEntries are present only for some of the names in this work
    PartialClassification(comment=NotRequired[Markdown], tag=25)  # type: ignore[name-defined]

    # Placed on the Official Index by the Commission
    PlacedOnIndex(source=Article, comment=Markdown, tag=26)  # type: ignore[name-defined]

    # ICZN Art. 11.4: Names published in a work that is not consistently binominal are
    # unavailable.
    InconsistentlyBinominal(comment=NotRequired[Markdown], tag=27)  # type: ignore[name-defined]

    RawPageRegex(regex=Regex, comment=NotRequired[Markdown], tag=28)  # type: ignore[name-defined]

    # Set this if a work has a known alternative date. Interacts with CE linting.
    KnownAlternativeYear(year=Managed, comment=NotRequired[Markdown], tag=29)  # type: ignore[name-defined]

    PartLocation(  # type: ignore[name-defined]
        parent=Article,
        start_page=int,
        end_page=int,
        comment=NotRequired[Markdown],
        tag=30,
    )

    # Internal: Indicates that the classification in the article doesn't include species.
    GenusOnlyClassification(tag=31)  # type: ignore[name-defined]

    BatLit(zotero_id=str, zenodo_doi=NotRequired[str], tag=32)  # type: ignore[name-defined]

    # DOI that doesn't apply to this article
    RejectedDOI(doi=Managed, tag=33)  # type: ignore[name-defined]

    # A reviewed ORCID profile that claims this Article's DOI as its own work even
    # though the profile belongs to none of the Article's authors.
    IgnoreORCIDProfile(  # type: ignore[name-defined]
        orcid=Managed, comment=NotRequired[Markdown], tag=34
    )

    PublishedBefore(article=Article, comment=Markdown, tag=35)  # type: ignore[name-defined]

    # Inclusive, 1-based physical PDF positions, not printed page numbers.
    ItemFile(item_file=ItemFileModel, start_page=int, end_page=int, tag=36)  # type: ignore[name-defined]

    # Supporting pages (usually plates) in the primary ItemFile, not installments.
    AuxiliaryPageRange(start_page=int, end_page=int, tag=37)  # type: ignore[name-defined]

    SecondaryFile(file=LibraryFile, role=str, source_url=str, comment=str, tag=38)  # type: ignore[name-defined]

    # A verified Google Books section, optionally bounded by inclusive scan links.
    GoogleBooksSection(start_url=URL, end_url=NotRequired[URL], tag=39)  # type: ignore[name-defined]


def _source_page_label(reference: PDFBacking, page: int) -> str:
    if isinstance(reference, MultiPDFReference):
        segment, source_page = reference.page_location(page)
        locator = f"{segment.locator}, " if segment.locator else ""
        return (
            f"{locator}source file {segment.reference.file.file_id}, "
            f"PDF page {source_page}"
        )
    source_page = PDFSource(
        Path(), reference.start_page, reference.end_page, reference.auxiliary_ranges
    ).page_number(page)
    return f"source PDF page {source_page}"


def citation_order_sort_key(art: Article) -> tuple[object, ...]:
    return (
        art.get_date_object(),
        tuple(author.family_name for author in art.get_authors()),
        art.numeric_start_page(),
    )


def volume_sort_key(art: Article) -> tuple[object, ...]:
    return (
        _make_sortable(art.series),
        _make_sortable(art.volume),
        _make_sortable(art.issue),
        art.numeric_start_page(),
        art.numeric_end_page(),
        art.title or "",
    )


def _make_sortable(val: str | None) -> tuple[object, ...]:
    if val is None:
        return (0,)
    elif val.isnumeric():
        return (1, int(val))
    else:
        return (2, val)


def get_ordered_articles(arts: Iterable[Article] | None) -> list[Article]:
    if arts is None:
        return []
    return sorted(arts, key=citation_order_sort_key)
