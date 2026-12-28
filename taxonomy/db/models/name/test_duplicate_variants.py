"""Retain evidence-bearing repeated combinations as subsequent usages."""

from unittest.mock import patch

import pytest

from taxonomy.db.constants import Group, NomenclatureStatus, Rank, Status
from taxonomy.db.models import (
    Article,
    ClassificationEntry,
    Name,
    NameTag,
    Taxon,
    TypeTag,
)
from taxonomy.db.models.base import LintConfig
from taxonomy.db.models.name.lint.variants import (
    check_duplicate_variants,
    mark_incorrect_subsequent_spelling_as_name_combination,
    remove_redundant_name,
)


class _Query(list[Name]):
    def filter(self, *args: object, **kwargs: object) -> _Query:
        return self


@pytest.mark.parametrize("year", ["1841", "1900"])
def test_virtual_misspelling_compared_with_persisted_usages(year: str) -> None:
    taxon = Taxon.virtual(valid_name="Genus lalandi")
    base = Name.virtual(root_name="lalandi", tags=())

    def spelling(genus: str, date: str) -> Name:
        return Name.virtual(
            root_name="lalandii",
            group=Group.species,
            taxon=taxon,
            status=Status.synonym,
            nomenclature_status=NomenclatureStatus.incorrect_subsequent_spelling,
            original_rank=Rank.species,
            corrected_original_name=f"{genus} lalandii",
            year=date,
            tags=(NameTag.IncorrectSubsequentSpellingOf(base),),
        )

    first = spelling("First", "1865")
    later = spelling("Later", "1869")
    later.tags = (*later.tags, NameTag.NameCombinationOf(first))  # type: ignore[assignment]
    proposal = spelling("Proposed", year)
    with (
        patch.object(Name, "select_valid", return_value=_Query([first, later])),
        patch.object(Name, "__str__", lambda n: f"Name({n.id})"),
    ):
        issues = list(
            mark_incorrect_subsequent_spelling_as_name_combination(
                proposal, LintConfig(autofix=False, interactive=False)
            )
        )
        if year == "1841":
            assert issues == []
        else:
            assert len(issues) == 1
            assert issues[0].fix is not None
            assert issues[0].fix.apply()
            assert NameTag.NameCombinationOf(first) in proposal.tags


@pytest.mark.parametrize(
    "scenario",
    [
        "retained",
        "no_ce",
        "different_base",
        "same_date",
        "same_usage",
        "same_usage_conflict",
        "replaceable",
        "ignored",
    ],
)
def test_repeated_combination(
    scenario: str, replaceable_name: tuple[Name, ClassificationEntry]
) -> None:
    taxon = Taxon.virtual(valid_name="Genus species")
    base = Name.virtual(root_name="species", tags=())
    names = [
        Name.virtual(
            root_name="species",
            group=Group.species,
            taxon=taxon,
            status=Status.synonym,
            nomenclature_status=NomenclatureStatus.name_combination,
            original_rank=Rank.species,
            corrected_original_name="Genus species",
            year=year,
            tags=(NameTag.NameCombinationOf(base, comment="Preserved evidence"),),
        )
        for year in ("1832", "1859")
    ]
    older, younger = names
    detail = TypeTag.StructuredVerbatimCitation(start_page="85", end_page="144")
    younger.type_tags = (detail,)
    if scenario in ("replaceable", "no_ce"):
        younger.type_tags = ()
    elif scenario == "different_base":
        younger.tags = (
            NameTag.NameCombinationOf(Name.virtual(root_name="species", tags=())),
        )
    elif scenario == "same_date":
        older.year = younger.year
    elif scenario == "ignored":
        younger.type_tags = (
            *younger.type_tags,
            TypeTag.IgnoreLint("duplicate_variants", comment="Reviewed"),
        )
    _, ce = replaceable_name
    if scenario == "replaceable":
        younger.original_citation = ce.article
        younger.tags = (NameTag.NameCombinationOf(base),)
    elif scenario in ("same_usage", "same_usage_conflict"):
        older.year = younger.year
        older.original_citation = younger.original_citation = ce.article
        older.page_described = younger.page_described = ce.page
        if scenario == "same_usage":
            older.type_tags = younger.type_tags
            names.append(
                older.virtual_copy(
                    year="1832", original_citation=None, page_described=None
                )
            )
    with (
        patch.object(Name, "select_valid", return_value=_Query(names)),
        patch.object(
            Name,
            "get_mapped_classification_entry",
            return_value=ce if scenario == "replaceable" else None,
        ),
        patch.object(Name, "__str__", lambda n: f"Name({n.id})"),
    ):
        issues = list(
            check_duplicate_variants(
                younger, LintConfig(autofix=False, interactive=False)
            )
        )
        if scenario in ("different_base", "same_date", "ignored"):
            assert issues == []
            return
        assert len(issues) == 1
        if scenario == "same_usage_conflict":
            assert issues[0].fix is None
            assert "StructuredVerbatimCitation" in issues[0].message
            return
        assert issues[0].fix is not None
        assert issues[0].fix.apply()
        if scenario in ("replaceable", "same_usage"):
            assert younger.status is Status.redirect
            assert younger.target == older
        else:
            assert younger.status is Status.synonym
            assert younger.target is None
            assert younger.nomenclature_status is NomenclatureStatus.subsequent_usage
            assert younger.tags == (
                NameTag.SubsequentUsageOf(older, comment="Preserved evidence"),
            )
            assert younger.type_tags == (() if scenario == "no_ce" else (detail,))
            assert younger.original_citation is None
            assert list(check_duplicate_variants(younger, LintConfig())) == []


@pytest.fixture
def replaceable_name(
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[Name, ClassificationEntry]:
    from types import SimpleNamespace

    from taxonomy.db.constants import ArticleType
    from taxonomy.db.models.name.name import NameComment

    article = Article.virtual(name="source", year="1859", type=ArticleType.JOURNAL)
    taxon = Taxon.virtual(valid_name="Genus species")
    base = Name.virtual(
        root_name="species", group=Group.species, status=Status.valid, taxon=taxon
    )
    name = Name.virtual(
        group=Group.species,
        root_name="species",
        status=Status.synonym,
        taxon=taxon,
        nomenclature_status=NomenclatureStatus.name_combination,
        original_citation=article,
        original_name="Genus species",
        corrected_original_name="Genus species",
        page_described="55",
        original_rank=Rank.species,
        year="1859",
        tags=(NameTag.NameCombinationOf(base),),
    )
    ce = ClassificationEntry.virtual(
        article=article,
        name="Genus species",
        rank=Rank.species,
        page="55",
        mapped_name=name,
    )
    monkeypatch.setattr(Name, "get_mapped_classification_entry", lambda _: ce)
    monkeypatch.setattr(
        NameComment, "select", lambda: SimpleNamespace(filter=lambda *args: [])
    )
    monkeypatch.setattr(
        Taxon, "select_valid", lambda: SimpleNamespace(filter=lambda *args: [])
    )
    return name, ce


def test_can_replace_ce_backed_name_and_legacy_data(
    replaceable_name: tuple[Name, ClassificationEntry],
) -> None:
    from taxonomy.db.models.name.lint.variants import can_replace_name

    name, _ = replaceable_name
    target = name.resolve_variant()
    assert can_replace_name(name, target) is None
    name.data = '{"unused": "legacy"}'  # type: ignore[assignment]
    assert can_replace_name(name, target) is None


@pytest.mark.parametrize("target_type", ["matching", "missing", "different"])
def test_remove_redundant_name_checks_redirect_target_type(
    replaceable_name: tuple[Name, ClassificationEntry],
    monkeypatch: pytest.MonkeyPatch,
    target_type: str,
) -> None:
    name, _ = replaceable_name
    type_name = Name.virtual(root_name="Type")
    base = name.resolve_variant()
    base.type = type_name
    target = Name.virtual(
        root_name="species",
        group=name.group,
        taxon=name.taxon,
        status=Status.synonym,
        tags=(NameTag.SubsequentUsageOf(base),),
    )
    if target_type == "matching":
        target.type = type_name
    elif target_type == "different":
        target.type = Name.virtual(root_name="Other")
    name.nomenclature_status = NomenclatureStatus.subsequent_usage
    name.tags = (NameTag.SubsequentUsageOf(target),)  # type: ignore[assignment]
    name.type = type_name
    monkeypatch.setattr(Name, "__str__", lambda n: f"Name({n.id})")

    (issue,) = remove_redundant_name(name, LintConfig(autofix=False, interactive=False))
    if target_type == "matching":
        assert issue.fix is not None
        assert issue.fix.apply()
        assert name.status is Status.redirect
        assert name.target == target
    else:
        assert issue.fix is None
        assert "extra field type" in issue.message


@pytest.mark.parametrize(
    ("field", "match_on_target_is_enough"),
    [
        ("type_specimen", True),
        ("verbatim_citation", False),
        ("type", True),
        ("type_locality", True),
        ("collection", True),
        ("genus_type_kind", True),
        ("species_type_kind", True),
        ("target", False),
        ("page_described", False),
        ("original_name", False),
        ("corrected_original_name", False),
        ("year", False),
        ("original_rank", False),
        ("author_tags", False),
        ("original_citation", False),
        ("citation_group", False),
        ("name_complex", True),
        ("species_name_complex", True),
        ("original_parent", False),
    ],
)
def test_can_replace_requires_fields_to_be_preserved(
    replaceable_name: tuple[Name, ClassificationEntry],
    field: str,
    *,
    match_on_target_is_enough: bool,
) -> None:
    from taxonomy.db.constants import SpeciesGroupType, TypeSpeciesDesignation
    from taxonomy.db.models import (
        Article,
        CitationGroup,
        Collection,
        Location,
        NameComplex,
        Person,
        SpeciesNameComplex,
    )
    from taxonomy.db.models.name.lint.variants import can_replace_name
    from taxonomy.db.models.person import AuthorTag

    name, _ = replaceable_name
    values = {
        "type_specimen": "ABC 1",
        "verbatim_citation": "Extra citation",
        "type": Name.virtual(root_name="other"),
        "target": Name.virtual(root_name="other"),
        "type_locality": Location.virtual(name="Place"),
        "collection": Collection.virtual(label="Museum"),
        "genus_type_kind": TypeSpeciesDesignation.monotypy,
        "species_type_kind": SpeciesGroupType.holotype,
        "page_described": "55, 60",
        "original_name": "Genus Species",
        "corrected_original_name": "Other species",
        "year": "1860",
        "original_rank": Rank.subspecies,
        "author_tags": (AuthorTag.Author(Person.virtual(family_name="Different")),),
        "original_citation": Article.virtual(name="Other"),
        "citation_group": CitationGroup.virtual(name="Other"),
        "name_complex": NameComplex.virtual(label="Other"),
        "species_name_complex": SpeciesNameComplex.virtual(label="Other"),
        "original_parent": Name.virtual(root_name="Genus"),
    }
    setattr(name, field, values[field])
    target = Name.virtual(group=name.group, taxon=name.taxon, status=Status.valid)
    reason = can_replace_name(name, target)
    assert reason is not None and field in reason
    setattr(target, field, values[field])
    assert (can_replace_name(name, target) is None) is match_on_target_is_enough


@pytest.mark.parametrize(
    "blocker", ["comment", "tag_comment", "page_link", "base_name"]
)
def test_can_replace_rejects_unpreserved_tags_and_comments(
    replaceable_name: tuple[Name, ClassificationEntry],
    monkeypatch: pytest.MonkeyPatch,
    blocker: str,
) -> None:
    from types import SimpleNamespace

    from taxonomy.db.models.name.lint.variants import can_replace_name
    from taxonomy.db.models.name.name import NameComment

    name, _ = replaceable_name
    if blocker == "comment":
        monkeypatch.setattr(
            NameComment,
            "select",
            lambda: SimpleNamespace(filter=lambda *args: [object()]),
        )
    elif blocker == "tag_comment":
        name.tags = (  # type: ignore[assignment]
            NameTag.NameCombinationOf(name.resolve_variant(), comment="Evidence"),
        )
    elif blocker == "page_link":
        name.type_tags = (  # type: ignore[assignment]
            TypeTag.AuthorityPageLink(
                "https://example.com/55", confirmed=True, page="55"
            ),
        )
    else:
        monkeypatch.setattr(
            Taxon,
            "select_valid",
            lambda: SimpleNamespace(filter=lambda *args: [name.taxon]),
        )
    assert can_replace_name(name, name.resolve_variant()) is not None


def test_can_replace_preserved_page_link(
    replaceable_name: tuple[Name, ClassificationEntry],
) -> None:
    from taxonomy.db.models.classification_entry.ce import ClassificationEntryTag
    from taxonomy.db.models.name.lint.variants import can_replace_name

    name, ce = replaceable_name
    name.type_tags = (  # type: ignore[assignment]
        TypeTag.AuthorityPageLink("https://example.com/55", confirmed=True, page="55"),
    )
    ce.tags = (ClassificationEntryTag.PageLink("https://example.com/55", "55"),)  # type: ignore[assignment]
    assert can_replace_name(name, name.resolve_variant()) is None


@pytest.mark.parametrize(
    "preserved_by",
    ["target", "target_without_page", "ce", "different_source", "no_page"],
)
def test_can_replace_preserved_source_detail(
    replaceable_name: tuple[Name, ClassificationEntry], preserved_by: str
) -> None:
    from taxonomy.db.models.classification_entry.ce import ClassificationEntryTag
    from taxonomy.db.models.name.lint.variants import can_replace_name

    name, ce = replaceable_name
    target = name.resolve_variant()
    source = (
        Article.virtual(name="Other source")
        if preserved_by == "different_source"
        else ce.article
    )
    detail = TypeTag.EtymologyDetail(
        "Named for a river",
        source,
        page=None if preserved_by == "target_without_page" else "55",
    )
    name.type_tags = (detail,)  # type: ignore[assignment]
    if preserved_by in ("target", "target_without_page"):
        target.type_tags = (detail,)  # type: ignore[assignment]
    else:
        ce.tags = (  # type: ignore[assignment]
            ClassificationEntryTag.EtymologyDetail(
                detail.text, page=None if preserved_by == "no_page" else detail.page
            ),
        )
    assert (can_replace_name(name, target) is None) == (
        preserved_by in ("target", "ce")
    )


def test_can_replace_preserved_ce_assertions(
    replaceable_name: tuple[Name, ClassificationEntry],
) -> None:
    from taxonomy.db.models.classification_entry.ce import ClassificationEntryTag
    from taxonomy.db.models.name.lint.variants import can_replace_name

    name, ce = replaceable_name
    target = name.resolve_variant()
    condition = NomenclatureStatus.not_used_as_valid
    name.tags = (*name.tags, NameTag.Condition(condition, comment="In synonymy"))  # type: ignore[assignment]
    name.type_tags = (  # type: ignore[assignment]
        TypeTag.NoSpecimen(ce.article),
        TypeTag.LocationDetail("Near the river", ce.article, classification_entry=ce),
    )
    ce.type_locality = "Near the river"
    ce.tags = (  # type: ignore[assignment]
        ClassificationEntryTag.NoSpecimen,
        ClassificationEntryTag.CECondition(condition),
    )
    assert can_replace_name(name, target) is not None
    ce.tags = (  # type: ignore[assignment]
        ClassificationEntryTag.NoSpecimen,
        ClassificationEntryTag.CECondition(condition, comment="In synonymy"),
    )
    assert can_replace_name(name, target) is None
