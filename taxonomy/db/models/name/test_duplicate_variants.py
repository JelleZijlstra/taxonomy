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
from taxonomy.db.models.name.lint.variants import check_duplicate_variants


class _Query(list[Name]):
    def filter(self, *args: object, **kwargs: object) -> _Query:
        return self


@pytest.mark.parametrize(
    "scenario",
    ["retained", "no_ce", "different_base", "same_date", "replaceable", "ignored"],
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
        assert issues[0].fix is not None
        assert issues[0].fix.apply()
        if scenario == "replaceable":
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
    base = Name.virtual(root_name="species", tags=())
    name = Name.virtual(
        group=Group.species,
        root_name="species",
        status=Status.synonym,
        taxon=Taxon.virtual(valid_name="Genus species"),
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
    assert can_replace_name(name) is None
    name.data = '{"unused": "legacy"}'  # type: ignore[assignment]
    assert can_replace_name(name) is None


@pytest.mark.parametrize(
    "field",
    [
        "type_specimen",
        "verbatim_citation",
        "type",
        "type_locality",
        "collection",
        "genus_type_kind",
        "species_type_kind",
        "target",
        "page_described",
        "original_name",
        "corrected_original_name",
        "year",
        "original_rank",
        "author_tags",
        "original_citation",
        "citation_group",
        "name_complex",
        "species_name_complex",
        "original_parent",
    ],
)
def test_can_replace_rejects_unpreserved_fields(
    replaceable_name: tuple[Name, ClassificationEntry], field: str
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
    reason = can_replace_name(name)
    assert reason is not None and field in reason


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
    assert can_replace_name(name) is not None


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
    assert can_replace_name(name) is None
