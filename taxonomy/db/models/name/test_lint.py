from collections.abc import Iterator
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import Mock, patch

import pytest
from clirm import VirtualReferenceError

from taxonomy.apis import bhl
from taxonomy.db import coordinate_lint, models
from taxonomy.db.constants import (
    AgeClass,
    ArticleKind,
    ArticleType,
    Group,
    NamingConvention,
    NomenclatureStatus,
    OccurrenceValidity,
    PersonType,
    Rank,
    SpeciesGroupType,
    SpeciesNameKind,
    SpecimenOrgan,
    Status,
)
from taxonomy.db.models.base import LintConfig, LintResource
from taxonomy.db.models.classification_entry.ce import ClassificationEntryTag
from taxonomy.db.models.location import Location
from taxonomy.db.models.person import AuthorTag

from .lint.base import LINT
from .lint.ce_mapping import infer_included_species, infer_tags_from_mapped_entries
from .lint.original_name import check_corrected_original_name
from .lint.other import duplicate_name, parse_date
from .lint.page_link import infer_bhl_page_id
from .lint.type_locality import (
    check_coordinates,
    check_general_type_locality,
    check_location_detail_coordinates,
    check_location_detail_plss,
    check_partial_type_locality,
    check_type_locality_age,
    check_type_locality_distribution_rules,
    check_type_locality_validity,
    check_unique_type_locality,
)
from .lint.type_tags import (
    check_collector_lifespan,
    check_type_specimen_date,
    check_type_tags_for_name,
    infer_named_after,
)
from .lint.variants import (
    _create_name_variant_issue,
    _infer_name_variants_of_status,
    _redirect_name_issue,
    take_over_name_issue,
)
from .name import Name, NameTag, TypeTag
from .required_fields import Requiredness, get_type_tag_requiredness


@pytest.mark.parametrize("page", ["106", "108", None])
def test_original_entry_on_recorded_page_with_repeated_usage(page: str | None) -> None:
    source = models.Article.virtual(name="source")
    name = Name.virtual(
        original_name="Lepus flavigularis",
        original_citation=source,
        page_described=page,
    )
    original = models.ClassificationEntry.virtual(
        article=source,
        name=name.original_name,
        rank=Rank.synonym_species,
        page="106",
        tags=(ClassificationEntryTag.OriginalCitation,),
    )
    repeats = [
        models.ClassificationEntry.virtual(
            article=source, name=name.original_name, rank=Rank.species, page="107"
        )
        for _ in range(2)
    ]
    with patch.object(
        Name,
        "get_possible_mapped_classification_entries",
        return_value=[*repeats, original],
    ):
        assert name.get_mapped_classification_entry() is (
            original if page == "106" else None
        )


@pytest.mark.parametrize(
    ("name", "rank", "valid"),
    [
        ("Equus caballus", Rank.species, True),
        ("Equus caballus domesticus", Rank.variety, True),
        ("Equus caballus domesticus arabicus", Rank.subvariety, True),
        ("Equus caballus domesticus arabicus nobilis", Rank.infrasubspecific, True),
        ("Equus caballus domesticus arabicus nobilis", Rank.species, False),
        ("Equus caballus domesticus arabicus nobilis", Rank.subvariety, False),
        (
            "Equus caballus domesticus arabicus nobilis minor",
            Rank.infrasubspecific,
            False,
        ),
        ("Equus caballus domesticus arabicus Nobilis", Rank.infrasubspecific, False),
    ],
)
@pytest.mark.parametrize(
    "status", [NomenclatureStatus.infrasubspecific, NomenclatureStatus.name_combination]
)
def test_corrected_original_name_infrasubspecific(
    name: str, rank: Rank, status: NomenclatureStatus, *, valid: bool
) -> None:
    nam = Name.virtual(
        group=Group.species,
        original_name=name,
        corrected_original_name=name,
        original_rank=rank,
        root_name=name.rsplit(maxsplit=1)[-1],
        nomenclature_status=status,
    )
    issues = list(check_corrected_original_name(nam, LintConfig()))
    assert bool(issues) is not valid


def test_five_word_name_checks_root_name() -> None:
    nam = Name.virtual(
        group=Group.species,
        corrected_original_name="Equus caballus domesticus arabicus nobilis",
        original_rank=Rank.infrasubspecific,
        root_name="vulgaris",
        nomenclature_status=NomenclatureStatus.infrasubspecific,
    )
    assert list(check_corrected_original_name.linter(nam, LintConfig())) == [
        "corrected original name 'Equus caballus domesticus arabicus nobilis'"
        " does not match root_name 'vulgaris'"
    ]


def test_infer_bhl_page_from_name_and_classification_anchors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:

    article = models.Article.virtual(
        name="Unnumbered book",
        url="https://www.biodiversitylibrary.org/item/1",
        start_page=None,
        tags=(),
    )
    name = Name.virtual(
        type_tags=(
            TypeTag.AuthorityPageLink(
                "https://www.biodiversitylibrary.org/page/100",
                confirmed=True,
                page="10",
            ),
        )
    )
    entry = models.ClassificationEntry.virtual(
        tags=(
            ClassificationEntryTag.PageLink(
                "https://www.biodiversitylibrary.org/page/80", "12"
            ),
        )
    )
    monkeypatch.setattr(models.Article, "get_new_names", lambda _: [name])
    monkeypatch.setattr(models.Article, "get_classification_entries", lambda _: [entry])
    pages: list[dict[str, Any]] = [
        {"PageID": page_id, "PageNumbers": [], "PageTypes": []}
        for page_id in (100, 90, 80)
    ]
    monkeypatch.setattr(bhl, "get_item_metadata", lambda _: {"Pages": pages})
    cfg = LintConfig(
        autofix=False, available_resources=frozenset({LintResource.NETWORK})
    )
    assert infer_bhl_page_id("11", name, article, cfg) == (
        90,
        "interpolated between known page links",
    )
    assert infer_bhl_page_id("11", entry, article, cfg) == (
        90,
        "interpolated between known page links",
    )
    assert infer_bhl_page_id("13", name, article, cfg) is None
    assert infer_bhl_page_id("xi", name, article, cfg) is None
    monkeypatch.setattr(bhl, "get_item_metadata", Mock(side_effect=AssertionError))
    assert (
        infer_bhl_page_id(
            "11", name, article, LintConfig(available_resources=frozenset())
        )
        is None
    )


@pytest.mark.parametrize("second_text", ["At the river", "In the mountains"])
def test_unique_type_locality_compares_text_not_provenance(second_text: str) -> None:
    article = models.Article.virtual(name="source.pdf")
    name = Mock(spec=Name)
    name.type_locality = Location.virtual(name="Test locality")
    name.original_citation = article
    name.status = Status.valid
    name.taxon = models.Taxon.virtual(age=AgeClass.extant)
    name.has_type_tag.return_value = False
    name.type_tags = (
        TypeTag.LocationDetail("At the river", article),
        TypeTag.LocationDetail(second_text, article, page="10"),
    )

    issues = list(
        check_unique_type_locality.linter(
            name, LintConfig(autofix=False, interactive=False)
        )
    )

    assert len(issues) == (0 if second_text == "At the river" else 1)
    assert len(name.type_tags) == 2


def test_parse_date() -> None:
    assert parse_date("Feb 2013") == "2013-02"
    assert parse_date("1 Feb 2013") == "2013-02-01"
    assert parse_date("23 Feb 2013") == "2013-02-23"
    assert parse_date("July 2013") == "2013-07"
    assert parse_date("7 July 2013") == "2013-07-07"


def test_generic_string_cleanup_normalizes_safe_input_shortcuts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(Name, "__str__", lambda _: "test name")
    article = models.Article.virtual(name="source.pdf", kind=ArticleKind.electronic)
    specimen_detail = TypeTag.SpecimenDetail("Adult [M], skin and skull.", article)
    etymology_detail = TypeTag.EtymologyDetail(
        "[M]agnus, from a speci®c epithet.", article
    )
    location_detail = TypeTag.LocationDetail("at 23*29'N, 68*54'W", article)
    name = Name.virtual(
        group=Group.species,
        root_name="example",
        status=Status.valid,
        taxon=models.Taxon.virtual(age=AgeClass.extant),
        original_name=None,
        corrected_original_name=None,
        nomenclature_status=NomenclatureStatus.available,
        target=None,
        author_tags=(),
        original_citation=None,
        page_described=None,
        verbatim_citation=None,
        citation_group=None,
        year=None,
        name_complex=None,
        species_name_complex=None,
        type=None,
        type_locality=None,
        type_specimen=None,
        collection=None,
        genus_type_kind=None,
        species_type_kind=None,
        type_tags=(specimen_detail, etymology_detail, location_detail),
        original_rank=None,
        original_parent=None,
        data=None,
        tags=(),
    )

    issues = list(name.check_all_fields(LintConfig(autofix=False, interactive=False)))
    assert len(issues) == 3
    for issue in issues:
        assert not isinstance(issue, str)
        assert issue.fix is not None
        assert issue.fix.apply() is True
    assert TypeTag.SpecimenDetail("Adult ♂, skin and skull.", article) in name.type_tags
    assert TypeTag.LocationDetail("at 23°29'N, 68°54'W", article) in name.type_tags
    assert (
        TypeTag.EtymologyDetail("[M]agnus, from a specific epithet.", article)
        in name.type_tags
    )


def test_redirect_name_issue_changes_only_redirect_fields() -> None:
    target = cast(Name, SimpleNamespace())
    name = cast(Name, SimpleNamespace(status=Status.synonym, target=None))

    issue = _redirect_name_issue("redirect", name, target)

    assert issue.fix is not None
    assert issue.fix.apply() is True
    assert name.status is Status.redirect
    assert name.target is target


def test_take_over_name_issue_uses_explicit_fields_and_tag_removal() -> None:
    author = AuthorTag.Author(person=models.Person.virtual(family_name="Author"))
    citation = models.Article.virtual(
        name="citation",
        parent=None,
        author_tags=(author,),
        year="1900",
        type=ArticleType.JOURNAL,
    )
    ce = SimpleNamespace(article=citation, page="12", name="Original name")
    page_link = TypeTag.AuthorityPageLink(
        "https://example.com/page", confirmed=True, page="12"
    )
    name = cast(
        Name,
        SimpleNamespace(
            original_citation=None,
            page_described=None,
            original_name=None,
            author_tags=(),
            year=None,
            type_tags=(page_link,),
            get_tags=lambda tags, tag_cls: (
                tag for tag in tags if isinstance(tag, tag_cls)
            ),
        ),
    )

    issue = take_over_name_issue("take over", name, cast(Any, ce))

    assert issue.fix is not None
    assert issue.fix.apply() is True
    assert name.original_citation is citation
    assert name.page_described == "12"
    assert name.original_name == "Original name"
    assert name.author_tags == (author,)
    assert name.year == "1900"
    assert name.type_tags == ()


@pytest.mark.parametrize("year", ["1843", "1844", "1845"])
def test_variant_takeover_requires_earlier_date(year: str) -> None:
    status = NomenclatureStatus.incorrect_subsequent_spelling
    source = models.Article.virtual(name="source", year="1844")
    other = models.Article.virtual(name="candidate", year=year)
    spelling = Name.virtual(
        root_name="antisiensis",
        corrected_original_name="Cervus antisiensis",
        taxon=models.Taxon.virtual(rank=Rank.species),
        nomenclature_status=status,
        original_citation=source,
        tags=(),
    )
    ce = models.ClassificationEntry.virtual(
        name="Cervus antisiensis", rank=Rank.species, tags=(), article=other
    )
    with (
        patch.object(Name, "select_valid") as query,
        patch.object(Name, "__str__", return_value=ce.name),
        patch.object(models.Article, "is_unpublished", return_value=False),
        patch.object(models.Article, "__str__", return_value="article"),
        patch(
            "taxonomy.db.models.name.lint.variants.maybe_take_over_name",
            return_value=["take over"],
        ) as takeover,
    ):
        query.return_value.filter.return_value = [spelling]
        issues = list(
            _infer_name_variants_of_status(
                spelling, LintConfig(autofix=False), [ce], status
            )
        )
    assert takeover.called == (year == "1843")
    if year == "1844":
        assert len(issues) == 1 and "review priority" in str(issues[0])
        assert isinstance(issues[0], str)
    elif year == "1845":
        assert not issues


def test_infer_combination_uses_projected_status() -> None:
    source = models.Article.virtual(name="later citation")
    base = Name.virtual(root_name="hasseltii", tags=())
    spelling = Name.virtual(
        root_name="hasselti",
        corrected_original_name="Trilatitus hasselti",
        nomenclature_status=NomenclatureStatus.incorrect_subsequent_spelling,
        tags=(NameTag.IncorrectSubsequentSpellingOf(base),),
    )
    combination = Name.virtual(
        root_name="hasselti",
        corrected_original_name="Myotis hasselti",
        taxon=models.Taxon.virtual(rank=Rank.species),
        group=Group.species,
        status=Status.synonym,
        nomenclature_status=NomenclatureStatus.name_combination,
        tags=(*spelling.tags, NameTag.NameCombinationOf(spelling)),
        original_citation=source,
    )
    ce = models.ClassificationEntry.virtual(
        name="Myotis hasselti", rank=Rank.species, tags=(), article=source
    )
    persisted = Mock(
        id=1,
        is_virtual=False,
        nomenclature_status=NomenclatureStatus.incorrect_subsequent_spelling,
    )
    persisted.resolve_variant.return_value = combination.resolve_variant()
    with (
        patch.object(Name, "select_valid") as query,
        patch.object(Name, "resolve_reference", return_value=combination),
        patch.object(models.ClassificationEntry, "__str__", return_value=ce.name),
    ):
        query.return_value.filter.return_value = [persisted]
        assert not list(
            _infer_name_variants_of_status(
                combination,
                LintConfig(autofix=False),
                [ce],
                NomenclatureStatus.name_combination,
            )
        )


@pytest.mark.parametrize("related", [True, False])
def test_combination_does_not_recreate_an_existing_misspelling(
    *, related: bool
) -> None:
    base = Name.virtual(root_name="hircus", tags=())
    spelling = Name.virtual(
        root_name="capra",
        corrected_original_name="Aegoceros capra",
        nomenclature_status=NomenclatureStatus.incorrect_subsequent_spelling,
        tags=(
            NameTag.IncorrectSubsequentSpellingOf(
                base if related else Name.virtual(root_name="other", tags=())
            ),
        ),
    )
    combination = Name.virtual(
        root_name="capra",
        corrected_original_name="Aegocerus capra",
        taxon=models.Taxon.virtual(rank=Rank.species),
        nomenclature_status=NomenclatureStatus.name_combination,
        tags=(NameTag.NameCombinationOf(base),),
    )
    ce = models.ClassificationEntry.virtual(
        name="Aegoceros Capra", rank=Rank.species, tags=(), mapped_name=combination
    )
    with (
        patch.object(Name, "select_valid") as query,
        patch.object(models.ClassificationEntry, "__str__", return_value=ce.name),
    ):
        query.return_value.filter.return_value = [spelling]
        (issue,) = _infer_name_variants_of_status(
            combination,
            LintConfig(autofix=False),
            [ce],
            NomenclatureStatus.name_combination,
        )
    if related:
        assert "existing incorrect spelling" in str(issue)
        assert isinstance(issue, str)
    else:
        assert not isinstance(issue, str)
        assert issue.fix is not None


def test_create_name_variant_issue_creates_without_interactive_cleanup() -> None:
    created = Name.virtual()
    add_variant = Mock(return_value=created)
    base_name = cast(Name, SimpleNamespace(add_variant=add_variant))
    article = object()
    ce = SimpleNamespace(
        article=article,
        page="12",
        name="Original name",
        rank=Rank.species,
        mapped_name=base_name,
    )

    issue = _create_name_variant_issue(
        "create variant",
        base_name,
        NomenclatureStatus.name_combination,
        cast(Any, ce),
        "Genus species",
    )

    assert issue.fix is not None
    assert issue.fix.apply() is True
    add_variant.assert_called_once_with(
        "species",
        status=NomenclatureStatus.name_combination,
        paper=article,
        page_described="12",
        original_name="Original name",
        interactive=False,
    )
    assert created.corrected_original_name == "Genus species"
    assert created.original_rank is Rank.species
    assert ce.mapped_name is created


@pytest.fixture
def duplicate_names(monkeypatch: pytest.MonkeyPatch) -> Iterator[list[Name]]:
    article = models.Article.virtual(name="source.pdf")
    taxon = models.Taxon.virtual(rank=Rank.species, valid_name="Genus species")
    names = [
        Name.virtual(
            root_name="species",
            group=Group.species,
            status=Status.synonym,
            nomenclature_status=NomenclatureStatus.available,
            taxon=taxon,
            original_citation=article,
            original_name="Genus species",
            corrected_original_name="Genus species",
            page_described="10",
            original_rank=Rank.species,
            type_tags=(),
        )
        for _ in range(2)
    ]
    names.sort(key=lambda name: name.id)
    monkeypatch.setattr(Name, "select_valid", lambda: names)
    monkeypatch.setattr(Name, "__repr__", lambda name: f"Name({name.id})")
    monkeypatch.setattr(Name, "__str__", lambda name: f"Name({name.id})")
    LINT.clear_caches()
    yield names
    LINT.clear_caches()


@pytest.mark.parametrize(
    "changes",
    [
        {"original_name": "Genus Species"},
        {"corrected_original_name": "Genus Species"},
        {"page_described": "11", "original_rank": Rank.subspecies},
        {"group": Group.genus},
        {"nomenclature_status": NomenclatureStatus.misidentification},
    ],
)
def test_duplicate_name_reports_without_autofix(
    duplicate_names: list[Name], changes: dict[str, Any]
) -> None:
    first, second = duplicate_names
    for field, value in changes.items():
        setattr(second, field, value)
    cfg = LintConfig(autofix=True, structured_autofix=True, interactive=False)

    assert list(duplicate_name(first, cfg)) == []
    issues = list(duplicate_name(second, cfg))

    assert len(issues) == 1
    assert issues[0].code == "duplicate_name"
    assert issues[0].fix is None
    assert second.status is Status.synonym
    assert second.target is None

    second.type_tags = (  # type: ignore[assignment]
        TypeTag.IgnoreLint("duplicate_name", comment="Distinct homonyms"),
    )
    assert list(duplicate_name(second, cfg)) == []
    assert second.status is Status.synonym


@pytest.mark.parametrize(
    "changes",
    [
        {"original_citation": None},
        {"corrected_original_name": None},
        {"corrected_original_name": ""},
        {"corrected_original_name": "Genus different"},
        {"status": Status.redirect},
    ],
)
def test_duplicate_name_excludes_ineligible_or_distinct_names(
    duplicate_names: list[Name], changes: dict[str, Any]
) -> None:
    for field, value in changes.items():
        setattr(duplicate_names[1], field, value)
    cfg = LintConfig(autofix=False, interactive=False)
    assert list(duplicate_name(duplicate_names[1], cfg)) == []


def test_duplicate_name_distinguishes_articles(duplicate_names: list[Name]) -> None:
    duplicate_names[1].original_citation = models.Article.virtual(name="another.pdf")
    assert (
        list(
            duplicate_name(
                duplicate_names[1], LintConfig(autofix=False, interactive=False)
            )
        )
        == []
    )


@pytest.mark.parametrize(
    ("collection", "publication", "expected"),
    [
        ("1899", "1890", True),
        ("1889", "1890", False),
        ("2 March 1890", "1890-03-01", True),
        ("1 March 1890", "1890-03-01", False),
        ("March 1890", "1890-02", True),
        ("March 1890", "1890-03-01", False),
        ("1890", "1890-01-01", False),
        ("31 December 1890", "1890", False),
        ("1899", "1890-1900", False),
        ("1901", "1890-1900", True),
        ("<1899", "1890", False),
        ("unknown date", "1890", False),
        ("31 February 1899", "1890", False),
        ("1899", None, False),
        ("1899", "invalid", False),
        ("1899", "1890-13", False),
        ("1890-03-02", "1890-03-01", True),
        ("1890-03", "1890-03-01", False),
        ("1890/1900", "1895", False),
        ("1900/1901", "1895", True),
        ("1890–1900", "1895", False),
        ("1900–1901", "1895", True),
        ("~1900", "1895", False),
        ("?1900-01-01", "1895", False),
        ("<1900-01-01", "1895", False),
    ],
)
def test_type_specimen_date(
    collection: str, publication: str | None, *, expected: bool
) -> None:
    nam = Name.virtual(
        year=publication,
        species_type_kind=SpeciesGroupType.holotype,
        type_tags=(TypeTag.Date(collection),),
    )
    issues = list(check_type_specimen_date(nam, LintConfig()))
    assert bool(issues) is expected
    if expected:
        assert len(issues) == 1
        assert "postdates" in str(issues[0])
        assert issues[0].fix is None


@pytest.mark.parametrize(
    "kind",
    [SpeciesGroupType.holotype, SpeciesGroupType.lectotype, SpeciesGroupType.syntypes],
)
def test_type_specimen_date_checks_original_types(kind: SpeciesGroupType) -> None:
    nam = Name.virtual(
        year="1890", species_type_kind=kind, type_tags=(TypeTag.Date("1899"),)
    )
    assert len(list(check_type_specimen_date(nam, LintConfig()))) == 1


def test_type_specimen_date_allows_neotype_and_ignore() -> None:
    nam = Name.virtual(
        year="1890",
        species_type_kind=SpeciesGroupType.neotype,
        type_tags=(TypeTag.Date("1899"),),
    )
    assert list(check_type_specimen_date(nam, LintConfig())) == []
    nam.species_type_kind = SpeciesGroupType.holotype
    nam.type_tags = (*nam.type_tags, TypeTag.IgnoreLint("type_specimen_date"))
    assert list(check_type_specimen_date(nam, LintConfig())) == []


def _patronym_with_collectors(root: str, *families: str) -> Name:
    return Name.virtual(
        root_name=root,
        group=Group.species,
        nomenclature_status=NomenclatureStatus.available,
        species_name_complex=models.SpeciesNameComplex.virtual(
            kind=SpeciesNameKind.patronym_masculine
        ),
        tags=(),
        type_tags=(
            TypeTag.NoEtymology(models.Article.virtual(name="original.pdf")),
            *(
                TypeTag.CollectedBy(
                    models.Person.virtual(
                        family_name=family,
                        naming_convention=NamingConvention.general,
                        type=PersonType.checked,
                    )
                )
                for family in families
            ),
        ),
    )


@pytest.mark.parametrize(
    ("root", "family"),
    [
        ("nelsoni", "Nelson"),
        ("Douglasii", "Douglas"),
        ("smithi", "SMITH"),
        ("mariae", "Mari"),
        ("mülleri", "Muller"),
        ("mulleri", "Müller"),
        ("mulleri", "Mu\u0308ller"),
        ("schousboeii", "Schousbœ"),
        ("doeæ", "Doe"),
        ("smithorum", "Smith"),
        ("smitharum", "Smith"),
    ],
)
def test_infer_named_after_normalizes_and_checks_all_collectors(
    root: str, family: str
) -> None:
    nam = _patronym_with_collectors(root, "Unrelated", family)
    collectors = list(nam.get_tags(nam.type_tags, TypeTag.CollectedBy))
    issues = list(infer_named_after(nam, LintConfig(autofix=False, interactive=False)))
    assert len(issues) == 1
    issue = issues[0]
    assert not isinstance(issue, str)
    assert issue.fix is not None
    assert issue.fix.apply() is True
    assert list(nam.get_tags(nam.type_tags, TypeTag.NamedAfter)) == [
        TypeTag.NamedAfter(collectors[1].person)
    ]
    assert (
        list(infer_named_after(nam, LintConfig(autofix=False, interactive=False))) == []
    )


@pytest.mark.parametrize(
    ("root", "family"),
    [("murii", "Murie"), ("shawi", "Shaw Mayer"), ("i", ""), ("smith", "Smith")],
)
def test_infer_named_after_does_not_guess_surname_changes(
    root: str, family: str
) -> None:
    nam = _patronym_with_collectors(root, family)
    assert (
        list(infer_named_after(nam, LintConfig(autofix=False, interactive=False))) == []
    )


@pytest.mark.parametrize(
    "case",
    ["no_evidence", "already_named", "non_patronym", "genus", "variant", "linked"],
)
def test_infer_named_after_preserves_scope(case: str) -> None:
    nam = _patronym_with_collectors("smithi", "Smith")
    if case == "no_evidence":
        nam.type_tags = tuple(  # type: ignore[assignment]
            tag for tag in nam.type_tags if not isinstance(tag, TypeTag.NoEtymology)
        )
    elif case == "already_named":
        nam.type_tags = (  # type: ignore[assignment]
            *nam.type_tags,
            TypeTag.NamedAfter(models.Person.virtual(family_name="Other")),
        )
    elif case == "non_patronym":
        nam.species_name_complex = models.SpeciesNameComplex.virtual(
            kind=SpeciesNameKind.genitive
        )
    elif case == "genus":
        nam.group = Group.genus
    elif case == "variant":
        nam.nomenclature_status = NomenclatureStatus.name_combination
    else:
        nam.nomenclature_status = NomenclatureStatus.nomen_nudum
        nam.tags = (NameTag.UnavailableVersionOf(Name.virtual()),)  # type: ignore[assignment]
    assert (
        list(infer_named_after(nam, LintConfig(autofix=False, interactive=False))) == []
    )


def test_infer_named_after_reports_ambiguous_collectors_without_a_fix() -> None:
    nam = _patronym_with_collectors("mulleri", "Müller", "Muller")
    issues = list(infer_named_after(nam, LintConfig(autofix=False, interactive=False)))
    assert len(issues) == 1
    assert not isinstance(issues[0], str)
    assert issues[0].fix is None
    assert "multiple collectors match patronym" in str(issues[0])
    assert not nam.has_type_tag(TypeTag.NamedAfter)


def test_infer_named_after_deduplicates_collector_tags() -> None:
    nam = _patronym_with_collectors("smithi", "Smith")
    nam.type_tags = (*nam.type_tags, nam.type_tags[-1])  # type: ignore[assignment]
    assert (
        len(list(infer_named_after(nam, LintConfig(autofix=False, interactive=False))))
        == 1
    )


def _name_with_collector_dates(
    *, death: str | None, dates: tuple[str, ...], additional_collector: bool = False
) -> Name:
    def make_person(person_death: str | None) -> models.Person:
        return models.Person.virtual(
            family_name="Collector",
            death=person_death,
            naming_convention=NamingConvention.general,
            type=PersonType.checked,
        )

    person = make_person(death)
    tags = (
        TypeTag.CollectedBy(person),
        *((TypeTag.CollectedBy(make_person(None)),) if additional_collector else ()),
        *(TypeTag.Date(date) for date in dates),
    )
    return Name.virtual(type_tags=tags)


def test_collector_lifespan_flags_collection_after_death() -> None:
    name = _name_with_collector_dates(death="1900", dates=("2 January 1901",))

    messages = list(check_collector_lifespan(name, LintConfig()))

    assert len(messages) == 1
    assert str(messages[0]).startswith("collector Collector")
    assert "died in 1900, before collection date 2 January 1901" in str(messages[0])


@pytest.mark.parametrize(
    "date", ["2 January 1899", "2 January 1900", "<2 January 1901"]
)
def test_collector_lifespan_allows_possible_lifetime_dates(date: str) -> None:
    name = _name_with_collector_dates(death="1900", dates=(date,))

    assert list(check_collector_lifespan(name, LintConfig())) == []


@pytest.mark.parametrize(
    ("date", "expected"),
    [
        ("1901-01-02", True),
        ("1900-12-31", False),
        ("1899/1901", False),
        ("1901/1902", True),
        ("1899–1901", False),
        ("1901–1902", True),
        ("~1901", False),
        ("?1901", False),
        ("<1901-01-02", False),
    ],
)
def test_collector_lifespan_iso_and_qualified_dates(
    date: str, *, expected: bool
) -> None:
    name = _name_with_collector_dates(death="1900", dates=(date,))
    assert bool(list(check_collector_lifespan(name, LintConfig()))) is expected


@pytest.mark.parametrize(
    ("old", "new"),
    [
        ("20 July 1944", "1944-07-20"),
        ("July 1944", "1944-07"),
        ("<20 July 1944", "<1944-07-20"),
    ],
)
def test_collection_date_autofix(
    old: str, new: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(Name, "__str__", lambda _: "test name")
    source = models.Article.virtual(
        name="source.pdf", kind=ArticleKind.electronic, tags=()
    )
    detail = TypeTag.SpecimenDetail("Collected 20 July 1944.", source)
    nam = Name.virtual(type_tags=(TypeTag.Date(old), detail))
    cfg = LintConfig(autofix=False, interactive=False, available_resources=frozenset())
    issues = list(check_type_tags_for_name(nam, cfg))
    fixes = [issue.fix for issue in issues if issue.fix is not None]
    assert len(fixes) == 1
    assert TypeTag.Date(old) in nam.type_tags
    assert fixes[0].apply()
    assert TypeTag.Date(new) in nam.type_tags
    assert detail in nam.type_tags
    assert list(check_type_tags_for_name(nam, cfg)) == []


@pytest.mark.parametrize(
    "date", ["1944-07-20", "~1870", "?1889", "1903/1904", "1850–1855"]
)
def test_collection_date_lint_accepts_canonical_syntax(date: str) -> None:
    source = models.Article.virtual(
        name="source.pdf", kind=ArticleKind.electronic, tags=()
    )
    detail = TypeTag.SpecimenDetail("Type specimen.", source)
    nam = Name.virtual(type_tags=(TypeTag.Date(date), detail))
    assert list(check_type_tags_for_name(nam, LintConfig())) == []


@pytest.mark.parametrize(
    ("date", "comment", "expected"),
    [
        ("2024-02-29", "Checked the BHL volume and its index.", []),
        ("2025-02-29", "Checked the BHL volume.", ["valid YYYY-MM-DD date"]),
        ("2025-02", "Checked the BHL volume.", ["valid YYYY-MM-DD date"]),
        ("2025-02-14", " ", ["comment must describe the search"]),
    ],
)
def test_original_citation_search_tag(
    date: str, comment: str, expected: list[str]
) -> None:
    tag = TypeTag.OriginalCitationSearch(date=date, comment=comment)
    assert TypeTag.unserialize(tag.serialize()) == tag
    nam = Name.virtual(type_tags=(tag,))
    assert (
        get_type_tag_requiredness(nam, TypeTag.OriginalCitationSearch).requiredness
        is Requiredness.optional
    )
    issues = list(check_type_tags_for_name(nam, LintConfig()))
    assert len(issues) == len(expected)
    for issue, message in zip(issues, expected, strict=True):
        assert message in str(issue)


def test_collector_lifespan_requires_known_death() -> None:
    name = _name_with_collector_dates(death=None, dates=("2 January 1901",))

    assert list(check_collector_lifespan(name, LintConfig())) == []


def test_collector_lifespan_checks_all_collectors() -> None:
    name = _name_with_collector_dates(
        death="1900", dates=("2 January 1901",), additional_collector=True
    )

    assert len(list(check_collector_lifespan(name, LintConfig()))) == 1


def test_virtual_adt_field_preserves_and_protects_model_references() -> None:
    name = _name_with_collector_dates(death="1900", dates=("2 January 1901",))
    (collector,) = name.get_tags(name.type_tags, TypeTag.CollectedBy)

    assert collector.person.is_virtual
    with pytest.raises(VirtualReferenceError):
        Name.type_tags.validate_persistent(name.type_tags)


def _name_with_coordinates(
    name_coordinates: tuple[str, str], location_coordinates: tuple[str, str] | None
) -> Name:
    tag = TypeTag.Coordinates(*name_coordinates)
    if location_coordinates is None:
        location = None
    else:
        location = SimpleNamespace(
            latitude=location_coordinates[0],
            longitude=location_coordinates[1],
            region=object(),
        )
    name = SimpleNamespace(
        type_locality=location,
        type_tags=(tag,),
        get_tags=lambda tags, tag_type: (
            candidate for candidate in tags if isinstance(candidate, tag_type)
        ),
    )
    return cast(Name, name)


def test_name_coordinates_require_type_locality() -> None:
    name = _name_with_coordinates(("40.5°N", "74.25°W"), None)

    messages = list(check_coordinates(name, LintConfig()))

    assert len(messages) == 1
    assert "Coordinates('40.5°N', '74.25°W') is present" in str(messages[0])
    assert "type locality is not set" in str(messages[0])


def test_name_coordinates_allow_five_kilometres(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    name = _name_with_coordinates(("40°30'N", "74°15'W"), ("40°31'N", "74°15'W"))
    monkeypatch.setattr(coordinate_lint, "check_extent_in_region", lambda *_: ())

    assert list(check_coordinates(name, LintConfig())) == []


def test_name_coordinates_must_match_location(monkeypatch: pytest.MonkeyPatch) -> None:
    name = _name_with_coordinates(("40°30'N", "74°15'W"), ("41°N", "74°15'W"))
    monkeypatch.setattr(coordinate_lint, "check_extent_in_region", lambda *_: ())

    messages = list(check_coordinates(name, LintConfig()))

    assert len(messages) == 1
    assert "55.6 km from Location" in str(messages[0])


def test_name_coordinate_range_matches_location(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    name = _name_with_coordinates(("40°N-41°N", "75°W-74°W"), ("40.5°N", "74.5°W"))
    monkeypatch.setattr(coordinate_lint, "check_extent_in_region", lambda *_: ())

    assert list(check_coordinates(name, LintConfig())) == []


def test_name_coordinates_report_exact_location_duplicate() -> None:
    name = _name_with_coordinates(("40.5°N", "74.25°W"), ("40.5°N", "74.25°W"))

    messages = list(check_coordinates(name, LintConfig(autofix=False)))

    assert len(messages) == 1
    assert "coordinates exactly match Location" in str(messages[0])
    assert TypeTag.Coordinates("40.5°N", "74.25°W") in name.type_tags


def test_name_coordinates_drop_exact_location_duplicate() -> None:
    name = _name_with_coordinates(("40.5°N", "74.25°W"), ("40.5°N", "74.25°W"))

    assert list(check_coordinates(name, LintConfig(autofix=True))) == []
    assert not any(isinstance(tag, TypeTag.Coordinates) for tag in name.type_tags)


def test_name_coordinates_respect_ignore_lint_during_autofix() -> None:
    name = _name_with_coordinates(("40.5°N", "74.25°W"), ("40.5°N", "74.25°W"))
    coordinates = name.type_tags[0]
    name.type_tags = (  # type: ignore[assignment]
        coordinates,
        TypeTag.IgnoreLint("coordinates", comment="retain source coordinates"),
    )

    assert list(check_coordinates(name, LintConfig(autofix=True))) == []
    assert coordinates in name.type_tags


def test_name_coordinates_keep_equivalent_different_representation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    name = _name_with_coordinates(("40°30'N", "74°15'W"), ("40.5°N", "74.25°W"))
    monkeypatch.setattr(coordinate_lint, "check_extent_in_region", lambda *_: ())

    assert list(check_coordinates(name, LintConfig(autofix=True))) == []
    assert TypeTag.Coordinates("40°30'N", "74°15'W") in name.type_tags


def _name_with_location_details(
    texts: tuple[str, ...],
    *,
    location_coordinates: tuple[str | None, str | None] | None,
    location_tags: tuple[object, ...] = (),
) -> Name:
    source = cast(models.Article, object())
    tags = tuple(TypeTag.LocationDetail(text, source) for text in texts)
    if location_coordinates is None:
        location = None
    else:
        location = SimpleNamespace(
            name="Example locality",
            latitude=location_coordinates[0],
            longitude=location_coordinates[1],
            tags=location_tags,
            get_tags=lambda values, tag_type: (
                tag for tag in values if isinstance(tag, tag_type)
            ),
        )
    return cast(
        Name,
        SimpleNamespace(
            type_locality=location,
            type_tags=tags,
            species_type_kind=None,
            has_lint_ignore=lambda label: False,
            has_conflicting_type_data=lambda field: False,
            get_tags=lambda values, tag_type: (
                tag for tag in values if isinstance(tag, tag_type)
            ),
        ),
    )


def test_location_detail_does_not_duplicate_location_coordinates() -> None:
    name = _name_with_location_details(
        ("Collected at 40°30'N, 74°15'W.",), location_coordinates=("40.5°N", "74.25°W")
    )

    assert list(check_location_detail_coordinates(name, LintConfig(autofix=True))) == []
    assert not any(isinstance(tag, TypeTag.Coordinates) for tag in name.type_tags)


def test_location_detail_coordinates_must_match_location() -> None:
    name = _name_with_location_details(
        ("Collected at 40°30'N, 74°15'W.",), location_coordinates=("41°N", "74.25°W")
    )

    messages = list(check_location_detail_coordinates(name, LintConfig()))

    assert len(messages) == 1
    assert "55.6 km from Location" in str(messages[0])


def test_neotype_location_detail_coordinates_ignore_original_locality() -> None:
    original_source = cast(models.Article, SimpleNamespace(id=98))
    neotype_source = cast(models.Article, SimpleNamespace(id=99))
    tags = (
        TypeTag.NeotypeDesignation(
            optional_source=neotype_source, neotype="USNM 1", valid=True
        ),
        TypeTag.LocationDetail("original locality at 10°N, 20°E", original_source),
        TypeTag.LocationDetail("neotype locality at 11°N, 21°E", neotype_source),
    )
    name = cast(
        Name,
        SimpleNamespace(
            species_type_kind=SpeciesGroupType.neotype,
            type_locality=SimpleNamespace(
                name="Neotype locality", latitude="11°N", longitude="21°E"
            ),
            type_tags=tags,
            has_conflicting_type_data=lambda field: False,
            get_tags=lambda values, tag_type: (
                tag for tag in values if isinstance(tag, tag_type)
            ),
        ),
    )

    assert list(check_location_detail_coordinates(name, LintConfig())) == []


def test_location_detail_infers_coordinates_when_location_has_none() -> None:
    name = _name_with_location_details(
        ("Collected at 40°30'N, 74°15'W.",), location_coordinates=(None, None)
    )

    assert list(check_location_detail_coordinates(name, LintConfig(autofix=True))) == []
    assert TypeTag.Coordinates("40°30'N", "74°15'W") in name.type_tags


def test_conflicting_location_detail_coordinates_are_not_inferred() -> None:
    name = _name_with_location_details(
        ("Collected at 40°30'N, 74°15'W.", "Locality reported as 41°N, 74°15'W."),
        location_coordinates=(None, None),
    )

    messages = list(check_location_detail_coordinates(name, LintConfig(autofix=True)))

    assert len(messages) == 1
    assert "cannot infer Coordinates tag" in str(messages[0])
    assert not any(isinstance(tag, TypeTag.Coordinates) for tag in name.type_tags)


def test_distinct_nearby_location_detail_coordinates_are_not_combined() -> None:
    name = _name_with_location_details(
        ("Collected at 40°30'N, 74°15'W.", "Locality reported as 40°31'N, 74°15'W."),
        location_coordinates=(None, None),
    )

    messages = list(check_location_detail_coordinates(name, LintConfig(autofix=True)))

    assert len(messages) == 1
    assert "multiple coordinate pairs within 5 km" in str(messages[0])
    assert not any(isinstance(tag, TypeTag.Coordinates) for tag in name.type_tags)


def test_location_detail_plss_reports_name_local_conflict() -> None:
    name = _name_with_location_details(
        ("T27S R31E Sec. 3", "T27S R31W Sec. 3"), location_coordinates=(None, None)
    )

    messages = list(check_location_detail_plss(name, LintConfig()))

    assert len(messages) == 1
    assert "incompatible PLSS descriptions" in str(messages[0])


def test_location_detail_plss_allows_compatible_precision() -> None:
    name = _name_with_location_details(
        ("T27S R31E", "T27S R31E Sec. 3"), location_coordinates=(None, None)
    )

    assert list(check_location_detail_plss(name, LintConfig())) == []


def test_location_detail_plss_reports_conflict_with_reviewed_location() -> None:
    name = _name_with_location_details(
        ("T33S R25W Sec. 21 NW1/4 NE1/4",),
        location_coordinates=(None, None),
        location_tags=(
            models.tags.LocationTag.PLSS(
                "T33S R28W Sec. 21, 6th Meridian", "KS060330S0280W0"
            ),
        ),
    )

    messages = list(check_location_detail_plss(name, LintConfig()))

    assert len(messages) == 1
    assert "conflicts with type locality" in str(messages[0])
    assert "T33S R25W Sec. 21 NW¼NE¼" in str(messages[0])


def test_location_detail_plss_allows_narrower_reviewed_location_evidence() -> None:
    name = _name_with_location_details(
        ("T33S R28W Sec. 21 NW1/4 NE1/4",),
        location_coordinates=(None, None),
        location_tags=(
            models.tags.LocationTag.PLSS(
                "T33S R28W Sec. 21, 6th Meridian", "KS060330S0280W0"
            ),
        ),
    )

    assert list(check_location_detail_plss(name, LintConfig())) == []


def test_location_detail_plss_allows_reviewed_section_from_explicit_alternative() -> (
    None
):
    name = _name_with_location_details(
        ("Sections 30-31, T6N R3E",),
        location_coordinates=(None, None),
        location_tags=(
            models.tags.LocationTag.PLSS(
                "T6N R3E Sec. 31, Wind River Meridian", "WY340060N0030E0"
            ),
        ),
    )

    assert list(check_location_detail_plss(name, LintConfig())) == []


def test_location_detail_coordinates_must_match_existing_tag() -> None:
    name = _name_with_location_details(
        ("Collected at 40°30'N, 74°15'W.",), location_coordinates=(None, None)
    )
    name.type_tags = [*name.type_tags, TypeTag.Coordinates("41°N", "74°15'W")]  # type: ignore[assignment]

    messages = list(check_location_detail_coordinates(name, LintConfig()))

    assert len(messages) == 1
    assert "conflict with all Coordinates tags" in str(messages[0])


def test_nominate_subspecies_does_not_readd_merged_location_detail() -> None:
    source = models.Article.virtual(name="source")
    parent_ce = models.ClassificationEntry.virtual(article=source, rank=Rank.species)
    combination_name = Name.virtual(group=Group.species)
    child_ce = models.ClassificationEntry.virtual(
        rank=Rank.subspecies,
        parent=parent_ce,
        article=source,
        type_locality="Pantar",
        tags=(),
        citation=None,
        mapped_name=combination_name,
    )
    location_tag = TypeTag.LocationDetail(
        "Pantar", source, classification_entry=parent_ce
    )
    tag_name = Name.virtual(type_tags=(location_tag,), original_citation=None)
    with (
        patch.object(Name, "get_classification_entries", return_value=[child_ce]),
        patch.object(Name, "resolve_variant", return_value=tag_name),
        patch.object(Name, "get_mapped_classification_entry", return_value=None),
    ):
        messages = list(
            infer_tags_from_mapped_entries(combination_name, LintConfig(autofix=False))
        )

    assert messages == []


class _VariantName:
    def __init__(self, combination_of: Name | None = None) -> None:
        self.combination_of = combination_of

    def get_tag_target(self, tag_type: object) -> Name | None:
        if tag_type is NameTag.NameCombinationOf:
            return self.combination_of
        return None


def test_included_species_does_not_readd_original_preempted_by_combination() -> None:
    original_name = cast(Name, _VariantName())
    combination_name = cast(Name, _VariantName(original_name))
    combination_ce = cast(models.ClassificationEntry, object())
    existing_tag = TypeTag.IncludedSpecies(
        combination_name, classification_entry=combination_ce
    )
    genus_ce = SimpleNamespace(rank=Rank.genus)
    child_ce = cast(
        models.ClassificationEntry,
        SimpleNamespace(mapped_name=original_name, parent=genus_ce, page="28"),
    )
    genus_ce.get_children_of_rank = lambda rank: [child_ce]
    genus_name = SimpleNamespace(
        group=Group.genus,
        original_citation=object(),
        type_tags=(existing_tag,),
        get_mapped_classification_entry=lambda: genus_ce,
    )

    messages = list(
        infer_included_species(cast(Name, genus_name), LintConfig(autofix=False))
    )

    assert messages == []


def _location_with_age(period_name: str, youngest_age: int) -> Location:
    period = SimpleNamespace(name=period_name, get_min_age=lambda: youngest_age)
    return cast(
        Location, SimpleNamespace(min_period=period, max_period=period, min_age=None)
    )


def _name_with_age(
    taxon_age: AgeClass, location: Location, *, organs: tuple[SpecimenOrgan, ...] = ()
) -> Name:
    tags = tuple(TypeTag.Organ(organ) for organ in organs)
    name = SimpleNamespace(
        type_locality=location,
        taxon=SimpleNamespace(age=taxon_age),
        type_tags=tags,
        get_tags=lambda tags, tag_type: (
            tag for tag in tags if isinstance(tag, tag_type)
        ),
    )
    return cast(Name, name)


def test_name_recent_type_locality_requires_recent_taxon() -> None:
    location = _location_with_age("Recent", 0)

    assert (
        list(
            check_type_locality_age(
                _name_with_age(AgeClass.extant, location), LintConfig()
            )
        )
        == []
    )
    messages = list(
        check_type_locality_age(_name_with_age(AgeClass.fossil, location), LintConfig())
    )

    assert len(messages) == 1
    assert "is Recent" in str(messages[0])
    assert "has age fossil" in str(messages[0])


@pytest.mark.parametrize("organ", [SpecimenOrgan.skin, SpecimenOrgan.in_alcohol])
def test_name_recent_organ_conflicts_with_fossil_locality(organ: SpecimenOrgan) -> None:
    name = _name_with_age(
        AgeClass.extant, _location_with_age("Pleistocene", 11_700), organs=(organ,)
    )

    messages = list(check_type_locality_age(name, LintConfig()))

    assert len(messages) == 1
    assert organ.name.replace("_", " ") in str(messages[0])
    assert "indicate a Recent type specimen" in str(messages[0])


def test_name_extant_taxon_may_have_pleistocene_type_locality() -> None:
    name = _name_with_age(AgeClass.extant, _location_with_age("Pleistocene", 11_700))

    assert list(check_type_locality_age(name, LintConfig())) == []


def test_name_mixed_recent_fossil_locality_is_left_alone() -> None:
    recent = SimpleNamespace(name="Recent", get_min_age=lambda: 0)
    pleistocene = SimpleNamespace(name="Pleistocene", get_min_age=lambda: 11_700)
    location = cast(
        Location,
        SimpleNamespace(min_period=recent, max_period=pleistocene, min_age=None),
    )
    name = _name_with_age(AgeClass.extant, location, organs=(SpecimenOrgan.skin,))

    assert list(check_type_locality_age(name, LintConfig())) == []


def test_name_extant_taxon_conflicts_with_pre_pleistocene_type_locality() -> None:
    name = _name_with_age(
        AgeClass.recently_extinct, _location_with_age("Pliocene", 2_590_000)
    )

    messages = list(check_type_locality_age(name, LintConfig()))

    assert len(messages) == 1
    assert "is pre-Pleistocene" in str(messages[0])
    assert "recently extinct taxon" in str(messages[0])


def test_name_fossil_taxon_allows_pre_pleistocene_type_locality() -> None:
    name = _name_with_age(AgeClass.fossil, _location_with_age("Pliocene", 2_590_000))

    assert list(check_type_locality_age(name, LintConfig())) == []


def _name_with_general_type_locality(
    *,
    location_name: str = "Example Region",
    region_tagged: bool = False,
    parent_tagged: bool = False,
    imprecise: bool = False,
    partial: bool = False,
) -> Name:
    parent = SimpleNamespace(name="Parent Region", has_tag=lambda tag: parent_tagged)
    region = SimpleNamespace(
        name="Example Region",
        has_tag=lambda tag: region_tagged,
        all_parents=lambda: iter((parent,)),
    )
    return cast(
        Name,
        SimpleNamespace(
            type_locality=SimpleNamespace(name=location_name, region=region),
            has_type_tag=lambda tag: (
                imprecise
                if tag is TypeTag.ImpreciseLocality
                else partial and tag is TypeTag.PartialTypeLocality
            ),
        ),
    )


def test_general_type_locality_lint_reports_tagged_region() -> None:
    name = _name_with_general_type_locality(region_tagged=True)

    assert list(check_general_type_locality.linter(name, LintConfig())) == [
        "type locality 'Example Region' matches its Region name, and Region "
        "'Example Region' is tagged MustHavePreciseTypeLocality; use a more "
        "precise Location or add the ImpreciseLocality tag"
    ]


def test_general_type_locality_lint_inherits_tag_from_parent() -> None:
    name = _name_with_general_type_locality(parent_tagged=True)

    messages = list(check_general_type_locality.linter(name, LintConfig()))

    assert len(messages) == 1
    assert "Region 'Parent Region' is tagged MustHavePreciseTypeLocality" in str(
        messages[0]
    )


def test_general_type_locality_lint_allows_more_precise_location() -> None:
    name = _name_with_general_type_locality(
        location_name="Precise site", region_tagged=True
    )

    assert list(check_general_type_locality.linter(name, LintConfig())) == []


def test_general_type_locality_lint_requires_region_tag() -> None:
    name = _name_with_general_type_locality()

    assert list(check_general_type_locality.linter(name, LintConfig())) == []


def test_general_type_locality_lint_allows_imprecise_locality_tag() -> None:
    name = _name_with_general_type_locality(region_tagged=True, imprecise=True)

    assert list(check_general_type_locality.linter(name, LintConfig())) == []


def test_general_type_locality_lint_allows_partial_type_locality_tag() -> None:
    name = _name_with_general_type_locality(region_tagged=True, partial=True)

    assert list(check_general_type_locality.linter(name, LintConfig())) == []


def _partial_type_locality_name(
    *,
    species_type_kind: SpeciesGroupType | None = SpeciesGroupType.syntypes,
    partial_count: int = 2,
    has_type_locality: bool = True,
    container_name: str = "Example Region fossil",
    container_period: str = "Phanerozoic",
    outside_region: bool = False,
) -> Name:
    parent_region = SimpleNamespace(id=1, name="Example Region", parent=None)
    other_region = SimpleNamespace(id=2, name="Other Region", parent=None)
    period = SimpleNamespace(name=container_period)
    container = SimpleNamespace(
        id=100,
        name=container_name,
        region=parent_region,
        min_period=period,
        max_period=period,
    )
    partials = []
    for index in range(partial_count):
        region = other_region if outside_region and index == 0 else parent_region
        location = cast(
            Location,
            SimpleNamespace(id=200 + index, name=f"Partial {index + 1}", region=region),
        )
        partials.append(TypeTag.PartialTypeLocality(location))
    name = SimpleNamespace(
        species_type_kind=species_type_kind,
        type_locality=container if has_type_locality else None,
        type_tags=tuple(partials),
    )
    name.get_tags = lambda values, tag_type: (
        tag for tag in values if isinstance(tag, tag_type)
    )
    return cast(Name, name)


@pytest.mark.parametrize("species_type_kind", [None, SpeciesGroupType.syntypes])
def test_partial_type_locality_lint_accepts_supported_type_kinds(
    species_type_kind: SpeciesGroupType | None,
) -> None:
    name = _partial_type_locality_name(species_type_kind=species_type_kind)

    assert list(check_partial_type_locality.linter(name, LintConfig())) == []


def test_partial_type_locality_lint_rejects_holotype() -> None:
    name = _partial_type_locality_name(species_type_kind=SpeciesGroupType.holotype)

    messages = list(check_partial_type_locality.linter(name, LintConfig()))

    assert len(messages) == 1
    assert isinstance(messages[0], str)
    assert "not syntypes or unset" in messages[0]


def test_partial_type_locality_lint_requires_multiple_locations() -> None:
    name = _partial_type_locality_name(partial_count=1)

    messages = list(check_partial_type_locality.linter(name, LintConfig()))

    assert len(messages) == 1
    assert isinstance(messages[0], str)
    assert "more than one distinct PartialTypeLocality" in messages[0]


def test_partial_type_locality_lint_requires_type_locality() -> None:
    name = _partial_type_locality_name(has_type_locality=False)

    messages = list(check_partial_type_locality.linter(name, LintConfig()))

    assert messages == ["has PartialTypeLocality tags but no type locality"]


def test_partial_type_locality_lint_requires_regionwide_container() -> None:
    name = _partial_type_locality_name(container_name="Example Region Pleistocene")

    messages = list(check_partial_type_locality.linter(name, LintConfig()))

    assert len(messages) == 1
    assert isinstance(messages[0], str)
    assert "must be either the Recent Location" in messages[0]


def test_partial_type_locality_lint_accepts_recent_container() -> None:
    name = _partial_type_locality_name(
        container_name="Example Region", container_period="Recent"
    )

    assert list(check_partial_type_locality.linter(name, LintConfig())) == []


def test_partial_type_locality_lint_requires_contained_locations() -> None:
    name = _partial_type_locality_name(outside_region=True)

    messages = list(check_partial_type_locality.linter(name, LintConfig()))

    assert len(messages) == 1
    assert isinstance(messages[0], str)
    assert "is outside type-locality Region 'Example Region'" in messages[0]


@pytest.mark.parametrize("fossil", [False, True])
@pytest.mark.parametrize("nested", [False, True])
def test_partial_type_locality_lint_fixes_smallest_enclosing_region(
    monkeypatch: pytest.MonkeyPatch, *, fossil: bool, nested: bool
) -> None:
    continent = models.Region.virtual(name="Continent", parent=None)
    country = models.Region.virtual(name="Country", parent=continent)
    first_region = models.Region.virtual(name="First province", parent=country)
    second_region = models.Region.virtual(name="Second province", parent=country)
    period = models.Period.virtual(name="Phanerozoic" if fossil else "Recent")
    suffix = " fossil" if fossil else ""
    container = Location.virtual(
        name=f"Continent{suffix}",
        region=continent,
        min_period=period,
        max_period=period,
    )
    expected = Location.virtual(
        name=f"Country{suffix}", region=country, min_period=period, max_period=period
    )
    first = Location.virtual(
        name="First site", region=first_region if nested else country
    )
    second = Location.virtual(
        name="Second site", region=second_region if nested else country
    )
    tags = (TypeTag.PartialTypeLocality(first), TypeTag.PartialTypeLocality(second))
    name = Name.virtual(
        type_locality=container,
        species_type_kind=SpeciesGroupType.syntypes,
        type_tags=tags,
    )
    get_period = Mock(return_value=period)
    get_container = Mock(return_value=expected)
    monkeypatch.setattr(models.Period, "get", get_period)
    monkeypatch.setattr(Location, "get_or_create_general", get_container)

    issues = list(check_partial_type_locality.linter(name, LintConfig()))

    assert len(issues) == 1
    issue = issues[0]
    assert not isinstance(issue, str)
    assert "smallest enclosing Region 'Country'" in issue.message
    assert name.type_locality == container
    get_period.assert_not_called()
    get_container.assert_not_called()
    assert issue.fix is not None
    assert issue.fix.apply() is True
    get_period.assert_called_once_with(name="Phanerozoic" if fossil else "Recent")
    get_container.assert_called_once_with(country, period)
    assert name.type_locality == expected
    assert name.type_tags == tags
    assert issue.fix.apply() is False
    assert list(check_partial_type_locality.linter(name, LintConfig())) == []


def test_partial_type_locality_lint_accepts_lowest_common_ancestor() -> None:
    root = models.Region.virtual(name="Root", parent=None)
    first_region = models.Region.virtual(name="First region", parent=root)
    second_region = models.Region.virtual(name="Second region", parent=root)
    period = models.Period.virtual(name="Recent")
    container = Location.virtual(
        name="Root", region=root, min_period=period, max_period=period
    )
    name = Name.virtual(
        type_locality=container,
        species_type_kind=SpeciesGroupType.syntypes,
        type_tags=(
            TypeTag.PartialTypeLocality(
                Location.virtual(name="First", region=first_region)
            ),
            TypeTag.PartialTypeLocality(
                Location.virtual(name="Second", region=second_region)
            ),
            TypeTag.PartialTypeLocality(
                Location.virtual(name="Third", region=first_region)
            ),
        ),
    )

    assert list(check_partial_type_locality.linter(name, LintConfig())) == []


def _tagged_name(tags: tuple[object, ...]) -> Name:
    name = SimpleNamespace(type_tags=tags)
    name.get_tags = lambda values, tag_type: (
        tag for tag in values if isinstance(tag, tag_type)
    )
    return cast(Name, name)


def test_type_locality_validity_rejects_valid_tag() -> None:
    name = _tagged_name((TypeTag.TypeLocalityValidity(OccurrenceValidity.valid),))

    messages = list(check_type_locality_validity(name, LintConfig()))

    assert len(messages) == 1
    assert "only allows occurrence_dubious or classification_dubious" in str(
        messages[0]
    )


def test_redirect_rule_flags_name_type_locality() -> None:
    region_data = SimpleNamespace()
    region_data.all_parents = lambda: iter(())
    region = cast(models.Region, region_data)
    target = cast(models.Taxon, SimpleNamespace())
    source = cast(models.Article, SimpleNamespace())
    rule = models.tags.TaxonTag.RedirectOccurrences(region, target, source)
    taxon = SimpleNamespace(tags=(rule,))
    taxon.get_tags = lambda values, tag_type: (
        tag for tag in values if isinstance(tag, tag_type)
    )
    name = SimpleNamespace(
        type_locality=SimpleNamespace(region=region), taxon=taxon, type_tags=()
    )
    name.get_tags = lambda values, tag_type: (
        tag for tag in values if isinstance(tag, tag_type)
    )

    messages = list(
        check_type_locality_distribution_rules(cast(Name, name), LintConfig())
    )

    assert len(messages) == 1
    assert "where RedirectOccurrences says" in str(messages[0])


@pytest.mark.parametrize("group", list(Group))
@pytest.mark.parametrize(
    ("tag", "allowed"),
    [
        (
            TypeTag.InterpretedTypeTaxon("Evidence for the type taxon."),
            {Group.genus, Group.family},
        ),
        (
            TypeTag.InterpretedTypeSpecimen("Evidence for the specimen."),
            {Group.species},
        ),
        (
            TypeTag.InterpretedTypeLocality("Evidence for the locality."),
            {Group.species},
        ),
        (TypeTag.GenusCoelebs(), {Group.genus}),
        (TypeTag.NoOriginalParent, {Group.genus}),
        (
            TypeTag.SpecimenDetail(
                "Original specimen.", models.Article.virtual(name="test.pdf")
            ),
            {Group.species},
        ),
        (
            TypeTag.TypeSpeciesDetail(
                "Type species evidence.", models.Article.virtual(name="test.pdf")
            ),
            {Group.genus},
        ),
        (
            TypeTag.DescriptionDetail(
                "Description valid at any rank.",
                models.Article.virtual(name="test.pdf"),
            ),
            set(Group),
        ),
    ],
)
def test_type_tag_group_restrictions(
    group: Group, tag: TypeTag, allowed: set[Group]
) -> None:
    from .required_fields import Requiredness, get_type_tag_status

    name = Name.virtual(group=group, type_tags=(tag,))
    tag_cls = TypeTag._tag_to_member[tag._tag]
    status = get_type_tag_status(name, tag_cls)
    assert status.is_nonempty
    assert (status.requiredness is Requiredness.disallowed) == (group not in allowed)
    if status.requiredness is Requiredness.disallowed:
        assert status.message is not None
        assert type(tag).__name__ in status.message
    assert name.type_tags == (tag,)


def test_identical_combinations_remain_warning_only(
    duplicate_names: list[Name],
) -> None:
    base = Name.virtual(root_name="species")
    for name in duplicate_names:
        name.nomenclature_status = NomenclatureStatus.name_combination
        name.tags = (NameTag.NameCombinationOf(base),)  # type: ignore[assignment]
    second = duplicate_names[1]
    issues = list(
        duplicate_name(
            second, LintConfig(autofix=True, structured_autofix=True, interactive=False)
        )
    )
    assert len(issues) == 1
    assert issues[0].fix is None
    assert second.status is Status.synonym
    assert second.target is None
