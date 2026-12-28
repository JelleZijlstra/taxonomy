from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import patch

import pytest
from clirm import substitute_virtual_models

from taxonomy.db.constants import AgeClass, Group, NomenclatureStatus, Rank, Status
from taxonomy.db.models import Article, CitationGroup, Person, Taxon
from taxonomy.db.models.base import LintConfig
from taxonomy.db.models.classification_entry.ce import (
    ClassificationEntry,
    ClassificationEntryStatus,
    ClassificationEntryTag,
)
from taxonomy.db.models.classification_entry.lint import (
    _is_misspelling_of,
    check_auxiliary_name,
    check_corrected_name,
    check_mapped_name,
    check_mapped_name_inference,
    check_mapped_name_matches_other_ces,
    check_missing_mapped_name,
    check_needs_auxiliary_name,
    check_needs_referenced_usage,
    check_parent_cycle,
    check_parent_rank,
    check_predates_mapped_name,
    check_tags,
    check_verbatim_parent,
    get_candidates_from_names_for_bare_synonym,
    get_filtered_possible_mapped_names,
    get_species_group_mapped_names,
    infer_data_from_mapped,
    infer_duplicate,
    infer_mapped_name,
    materialize_classification_entry,
    original_parent_matches,
)
from taxonomy.db.models.lint_types import LintIssue
from taxonomy.db.models.name import Name, NameTag, TypeTag
from taxonomy.db.models.name.lint.ce_mapping import infer_tags_from_mapped_entries
from taxonomy.db.models.person import AuthorTag

_ARTICLE = Article.virtual(name="classification source")


@pytest.mark.parametrize("same_source", [True, False])
def test_predates_mapped_name_respects_original_source(*, same_source: bool) -> None:
    source = Article.virtual(name="source", year="1894-04")
    original = source if same_source else Article.virtual(name="other", year="1894")
    name = Name.virtual(original_citation=original, year="1894")
    ce = ClassificationEntry.virtual(
        article=source, mapped_name=name, rank=Rank.species
    )
    with (
        patch.object(Article, "is_unpublished", return_value=False),
        patch.object(Name, "__str__", return_value="test name"),
    ):
        issues = list(check_predates_mapped_name.linter(ce, LintConfig()))
    assert bool(issues) is not same_source


class _FakeQuery(list[Any]):
    def filter(self, *conditions: object) -> _FakeQuery:
        return self


def test_candidate_search_includes_new_exact_spelling_proposal() -> None:
    base = _make_name("gracilis")
    combination = _make_name("gracilis", NameTag.NameCombinationOf(base))
    combination.corrected_original_name = "Dopasia gracilis"
    ce = ClassificationEntry.virtual(mapped_name=combination, rank=Rank.species)
    taxon = Taxon.virtual(base_name=base)
    with (
        patch.object(Name, "select_valid", return_value=_FakeQuery()),
        patch.object(Taxon, "select_valid", return_value=_FakeQuery([taxon])),
    ):
        candidates = list(get_species_group_mapped_names(ce, "Dopasia gracilis"))
        assert [name for name, _ in candidates] == [combination, base]
        assert all(metadata.is_direct_match for _, metadata in candidates)
        # An explicitly mapped but differently spelled proposal is not made a
        # candidate merely because it is virtual.
        candidates = list(get_species_group_mapped_names(ce, "Dopasia harti"))
        assert [name for name, _ in candidates] == [base]


@pytest.mark.parametrize("parent_rank", [Rank.family, Rank.kingdom])
def test_candidate_search_limits_sister_genera_to_two_levels(parent_rank: Rank) -> None:
    parent = Taxon.virtual(rank=parent_rank)
    source_genus = Taxon.virtual(rank=Rank.genus, parent=parent)
    direct = Taxon.virtual(rank=Rank.genus, parent=parent)
    intermediate = Taxon.virtual(rank=Rank.informal, parent=parent)
    grandchild = Taxon.virtual(rank=Rank.genus, parent=intermediate)
    deeper_group = Taxon.virtual(rank=Rank.informal, parent=intermediate)
    too_deep = Taxon.virtual(rank=Rank.genus, parent=deeper_group)
    children = {
        parent: [source_genus, direct, intermediate],
        intermediate: [grandchild, deeper_group],
        deeper_group: [too_deep],
    }
    direct_name = _make_name("longipes")
    grandchild_name = _make_name("longipes")
    deep_name = _make_name("longipes")
    names = {
        source_genus: [],
        direct: [direct_name],
        grandchild: [grandchild_name],
        too_deep: [deep_name],
    }
    ce = ClassificationEntry.virtual(
        name="Triton longipes", rank=Rank.species, mapped_name=None
    )
    with (
        patch.object(Name, "select_valid", return_value=_FakeQuery()),
        patch.object(Taxon, "select_valid", return_value=_FakeQuery()),
        patch(
            "taxonomy.db.models.classification_entry.lint.get_genera_with_shared_species",
            return_value=[source_genus],
        ),
        patch.object(
            Taxon,
            "get_children",
            autospec=True,
            side_effect=lambda taxon: children.get(taxon, []),
        ) as get_children,
        patch.object(
            Taxon, "all_names", autospec=True, side_effect=lambda taxon: names[taxon]
        ) as all_names,
    ):
        candidates = list(get_species_group_mapped_names(ce, ce.name))
    assert {name for name, _ in candidates} == {direct_name, grandchild_name}
    assert all(metadata.is_sister_genus for _, metadata in candidates)
    assert all(call.args[0] != deeper_group for call in get_children.call_args_list)
    assert all(call.args[0] != too_deep for call in all_names.call_args_list)


def _make_ce(
    *, parent: ClassificationEntry | None, auxiliary: bool
) -> ClassificationEntry:
    tags = (ClassificationEntryTag.AuxiliaryName,) if auxiliary else ()
    return ClassificationEntry.virtual(
        article=_ARTICLE,
        name="classification entry",
        rank=Rank.genus,
        parent=parent,
        tags=tags,
    )


def _make_source_ce(
    *, parent: ClassificationEntry, verbatim_parent: ClassificationEntry
) -> ClassificationEntry:
    return ClassificationEntry.virtual(
        article=_ARTICLE,
        name="source entry",
        rank=Rank.genus,
        parent=parent,
        tags=(ClassificationEntryTag.VerbatimParent(verbatim_parent),),
    )


def _make_name(root_name: str, *tags: NameTag) -> Name:
    taxon = Taxon.virtual(rank=Rank.species, valid_name=root_name)
    return Name.virtual(
        group=Group.species,
        root_name=root_name,
        status=Status.valid,
        taxon=taxon,
        author_tags=(),
        tags=tags,
    )


@pytest.mark.parametrize("separator", [" and ", " & "])
def test_candidate_search_matches_source_author_separator(separator: str) -> None:
    available = _make_name("lasiura")
    available.corrected_original_name = "Crocidura lasiura"
    available.nomenclature_status = NomenclatureStatus.available
    available.year = "1890"
    available.author_tags = (AuthorTag.Author(Person.virtual(family_name="Dobson")),)  # type: ignore[assignment]
    nudum = _make_name("lasiura", NameTag.UnavailableVersionOf(available))
    nudum.corrected_original_name = "Crocidura lasiura"
    nudum.nomenclature_status = NomenclatureStatus.nomen_nudum
    nudum.year = "1888"
    nudum.author_tags = tuple(  # type: ignore[assignment]
        AuthorTag.Author(Person.virtual(family_name=author))
        for author in ("Giglioli", "Salvadori")
    )
    ce = ClassificationEntry.virtual(
        article=Article.virtual(name="source", year="2005"),
        name="lasiura",
        rank=Rank.synonym_species,
        authority=f"Giglioli{separator}Salvadori",
        year="1887",
        mapped_name=nudum,
        tags=(),
    )
    with (
        patch(
            "taxonomy.db.models.classification_entry.lint.get_possible_mapped_names",
            return_value=[available, nudum],
        ),
        patch.object(Taxon, "select_valid", return_value=_FakeQuery()),
        patch.object(ClassificationEntry, "get_children", return_value=_FakeQuery()),
    ):
        # The source explicitly cites the unavailable name's authors. Its printed
        # year differs from both candidates and must not be silently rewritten.
        assert list(get_filtered_possible_mapped_names(ce)) == [nudum]
        assert ce.authority == f"Giglioli{separator}Salvadori"
        assert ce.year == "1887"
        ce.authority = "Dobson"
        assert list(get_filtered_possible_mapped_names(ce)) == [available]


@pytest.mark.parametrize("rank", [Rank.synonym_species, Rank.species])
@pytest.mark.parametrize("spelling_count", [0, 1, 2])
def test_candidate_search_preserves_synonym_spelling_within_nominal_name(
    rank: Rank, spelling_count: int
) -> None:
    original = _make_name("sonneratii")
    original.corrected_original_name = "Sorex sonneratii"
    original.nomenclature_status = NomenclatureStatus.available
    original.year = "1827"
    original.original_parent = Name.virtual(corrected_original_name="Sorex")
    spelling = _make_name("sonnerati", NameTag.IncorrectSubsequentSpellingOf(original))
    spelling.corrected_original_name = "Galemys sonnerati"
    spelling.nomenclature_status = NomenclatureStatus.incorrect_subsequent_spelling
    spelling.year = "1848"
    unrelated = _make_name("sonnerati")
    unrelated.corrected_original_name = "Diplomesodon sonnerati"
    unrelated.nomenclature_status = NomenclatureStatus.available
    unrelated.year = "2018"
    ce = ClassificationEntry.virtual(
        article=Article.virtual(name="Jentink", year="1888"),
        name="Sorex sonnerati",
        rank=rank,
        mapped_name=original,
        tags=(),
    )
    candidates = [original, unrelated]
    spellings = [spelling]
    if spelling_count == 2:
        spellings.append(
            spelling.virtual_copy(corrected_original_name="Blarina sonnerati")
        )
    candidates.extend(spellings[:spelling_count])
    with (
        patch(
            "taxonomy.db.models.classification_entry.lint.get_possible_mapped_names",
            return_value=candidates,
        ),
        patch.object(Taxon, "select_valid", return_value=_FakeQuery()),
        patch.object(ClassificationEntry, "get_children", return_value=_FakeQuery()),
    ):
        expected = (
            spellings[:spelling_count]
            if spelling_count and rank.is_synonym
            else [original]
        )
        assert set(get_filtered_possible_mapped_names(ce)) == set(expected)
        if spelling in expected:
            cfg = LintConfig(autofix=False, interactive=False)
            if spelling_count == 1:
                issues = list(check_mapped_name_inference(ce, cfg))
                assert any(
                    isinstance(issue, LintIssue) and issue.fix for issue in issues
                )
            ce.mapped_name = spelling
            assert list(check_mapped_name_inference(ce, cfg)) == []
            assert list(check_mapped_name(ce, cfg)) == []


@pytest.mark.parametrize("rank", [Rank.species, Rank.synonym_species])
@pytest.mark.parametrize("same_nominal", [False, True])
def test_inference_accepts_equivalent_synonym_combination_only(
    rank: Rank, *, same_nominal: bool
) -> None:
    base = _make_name("torridus")
    candidate = _make_name(
        "torridus", *([NameTag.NameCombinationOf(base)] if same_nominal else [])
    )
    # Sharing a taxon is insufficient: taxonomic synonyms are distinct Names.
    candidate.taxon = base.taxon
    ce = ClassificationEntry.virtual(
        article=_ARTICLE,
        name="Onychomys torridus",
        rank=rank,
        mapped_name=base,
        tags=(),
    )
    with patch(
        "taxonomy.db.models.classification_entry.lint.get_filtered_possible_mapped_names",
        return_value=[candidate],
    ):
        issues = list(
            check_mapped_name_inference(
                ce, LintConfig(autofix=False, interactive=False)
            )
        )
    assert bool(issues) == (not same_nominal or not rank.is_synonym)


@pytest.mark.parametrize("initially_correct", [False, True])
def test_synonym_inference_considers_context_despite_exact_homonym(
    *, initially_correct: bool
) -> None:
    correct = _make_name("leucogaster")
    correct.corrected_original_name = "Hypudaeus leucogaster"
    correct.taxon.valid_name = "Onychomys leucogaster"
    wrong = _make_name("leucogaster")
    wrong.corrected_original_name = "Hesperomys leucogaster"
    wrong.taxon.valid_name = "Sooretamys angouya"
    for name in (correct, wrong):
        name.year = "1841"
        name.nomenclature_status = NomenclatureStatus.available
    wrong.year = "1845"
    correct.author_tags = (AuthorTag.Author(Person.virtual(family_name="Wied")),)  # type: ignore[assignment]
    wrong.author_tags = (AuthorTag.Author(Person.virtual(family_name="Wagner")),)  # type: ignore[assignment]
    article = Article.virtual(name="Onychomys revision", year="1914")
    parent = ClassificationEntry.virtual(
        article=article,
        name="Onychomys leucogaster",
        rank=Rank.species,
        mapped_name=correct,
    )
    ce = ClassificationEntry.virtual(
        article=article,
        name="Hesperomys leucogaster",
        year="1841",
        authority="Wied",
        rank=Rank.synonym_species,
        parent=parent,
        mapped_name=correct if initially_correct else wrong,
        tags=(),
    )
    with (
        patch.object(Name, "select_valid", return_value=_FakeQuery([wrong])),
        patch.object(Taxon, "select_valid", return_value=_FakeQuery()),
        patch.object(Taxon, "all_names", return_value=[correct]),
        patch.object(Taxon, "get_derived_field", return_value=None),
        patch.object(ClassificationEntry, "get_children", return_value=_FakeQuery()),
    ):
        candidates = list(get_species_group_mapped_names(ce, ce.name))
        assert correct in [name for name, _ in candidates]
        assert list(get_filtered_possible_mapped_names(ce)) == [correct]
        issues = list(
            check_mapped_name_inference(
                ce, LintConfig(autofix=False, interactive=False)
            )
        )
        assert bool(issues) is not initially_correct


def test_synonym_account_taxon_does_not_override_an_uncited_nominal_mapping() -> None:
    nominal = _make_name("abrasus")
    nominal.corrected_original_name = "Dysopes abrasus"
    nominal.year = "1826"
    nominal.nomenclature_status = NomenclatureStatus.available
    other = _make_name("abrasus")
    other.corrected_original_name = "Eumops abrasus"
    parent = ClassificationEntry.virtual(rank=Rank.species, mapped_name=other)
    ce = ClassificationEntry.virtual(
        article=Article.virtual(year="1932"),
        name="Dysopes abrasus",
        rank=Rank.synonym_species,
        mapped_name=nominal,
        parent=parent,
        tags=(),
    )
    with (
        patch.object(Name, "select_valid", return_value=_FakeQuery([nominal])),
        patch.object(Taxon, "select_valid", return_value=_FakeQuery()),
        patch.object(Taxon, "all_names", return_value=[other]) as all_names,
    ):
        candidates = list(get_species_group_mapped_names(ce, ce.name))
        assert {name for name, _ in candidates} == {nominal}
        all_names.assert_not_called()


@pytest.mark.parametrize(
    ("name", "valid"),
    [
        ("Somateria v-nigra", True),
        ("Polygonia c-album", True),
        ("Somateria v--nigra", False),
        ("Somateria V-nigra", False),
    ],
)
def test_corrected_name_single_letter_prefix(name: str, *, valid: bool) -> None:
    ce = ClassificationEntry.virtual(
        name=name, rank=Rank.species, tags=(), article=_ARTICLE
    )
    with patch.object(
        ClassificationEntry, "get_corrected_name_without_tags", return_value=name
    ):
        issues = list(
            check_corrected_name(ce, LintConfig(autofix=False, interactive=False))
        )
    assert bool(issues) is not valid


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
def test_corrected_name_infrasubspecific(name: str, rank: Rank, *, valid: bool) -> None:
    ce = ClassificationEntry.virtual(
        name=name,
        rank=rank,
        tags=(ClassificationEntryTag.NormalizedName(name),),
        article=_ARTICLE,
    )
    with substitute_virtual_models([ce]):
        issues = list(check_corrected_name(ce, LintConfig()))
    assert bool(issues) is not valid


def test_referenced_usage_year_considers_all_cited_sources() -> None:
    usages = [
        ClassificationEntry.virtual(article=Article.virtual(year=str(year)))
        for year in (1830, 1850)
    ]
    ce = ClassificationEntry.virtual(
        year="1850",
        tags=tuple(ClassificationEntryTag.ReferencedUsage(usage) for usage in usages),
    )
    cfg = LintConfig(autofix=False, interactive=False)
    assert list(check_needs_referenced_usage(ce, cfg)) == []
    ce.year = "1900"
    assert len(list(check_needs_referenced_usage(ce, cfg))) == 1


def test_tags_allow_distinct_referenced_usages() -> None:
    usages = [
        ClassificationEntry.virtual(
            name="Mus musculus", rank=Rank.species, article=_ARTICLE
        )
        for _ in range(2)
    ]
    ce = ClassificationEntry.virtual(
        article=_ARTICLE,
        name="Mus musculus",
        rank=Rank.synonym_species,
        tags=tuple(sorted(ClassificationEntryTag.ReferencedUsage(u) for u in usages)),
    )
    assert list(check_tags(ce, LintConfig(autofix=False, interactive=False))) == []


@pytest.mark.parametrize(("year", "matches"), [(None, True), ("1877", False)])
def test_bare_synonym_without_year_can_match_context(
    year: str | None, *, matches: bool
) -> None:
    name = _make_name("albus")
    name.year = "1777"
    ce = ClassificationEntry.virtual(year=year)
    assert list(get_candidates_from_names_for_bare_synonym([name], ce, "albus")) == (
        [name] if matches else []
    )
    assert list(get_candidates_from_names_for_bare_synonym([name], ce, "ater")) == []


@pytest.mark.parametrize(
    ("old_same", "new_same"), [(False, True), (True, False), (False, False)]
)
def test_mapped_name_consistency_uses_proposed_peers(
    *, old_same: bool, new_same: bool
) -> None:
    first_name = _make_name("arizonensis")
    second_name = _make_name("arizonensis")
    first = ClassificationEntry.virtual(
        article=_ARTICLE,
        name="Mustela arizonensis",
        rank=Rank.species,
        mapped_name=first_name,
        tags=(),
    )
    second = first.virtual_copy(mapped_name=first_name if old_same else second_name)
    proposed_first = first.virtual_copy(mapped_name=second_name)
    proposed_second = second.virtual_copy(
        mapped_name=second_name if new_same else first_name
    )
    # Give the copies origins without creating database rows.
    proposed_first._clirm_virtual_origin = first
    proposed_second._clirm_virtual_origin = second
    with (
        substitute_virtual_models([proposed_first, proposed_second]),
        patch.object(
            ClassificationEntry,
            "select_valid",
            return_value=_FakeQuery([first, second]),
        ),
    ):
        messages = list(
            check_mapped_name_matches_other_ces(proposed_first, LintConfig())
        )
    assert len(messages) == (0 if new_same else 1)
    if messages:
        assert "other names are mapped differently" in str(messages[0])
        assert messages[0].hint and "homonyms" in messages[0].hint
    assert first.mapped_name is first_name
    assert second.mapped_name is (first_name if old_same else second_name)


@pytest.mark.parametrize(("page", "merged"), [("2", "1, 2"), ("1", "1")])
def test_infer_duplicate_uses_structured_merge_fix(page: str, merged: str) -> None:
    article = object()
    parent = object()
    mapped_name = object()
    tag = ClassificationEntryTag.PageLink("https://example.com", page)
    dupe = SimpleNamespace(
        id=1,
        article=article,
        name="Example",
        parent=parent,
        mapped_name=mapped_name,
        rank=Rank.genus,
        authority=None,
        year=None,
        raw_data=None,
        page="1",
        tags=(),
    )
    ce = SimpleNamespace(
        id=2,
        article=article,
        name="Example",
        parent=parent,
        mapped_name=mapped_name,
        rank=Rank.genus,
        authority=None,
        year=None,
        raw_data=None,
        page=page,
        tags=(tag,),
        status=ClassificationEntryStatus.valid,
    )
    with patch.object(
        ClassificationEntry, "select_valid", return_value=_FakeQuery([dupe])
    ):
        (issue,) = infer_duplicate.linter(
            cast(ClassificationEntry, ce), LintConfig(autofix=False)
        )

    assert isinstance(issue, LintIssue)
    assert issue.fix is not None
    assert issue.fix.apply() is True
    assert dupe.page == merged
    assert dupe.tags == (tag,)
    assert ce.parent is dupe
    assert ce.status is ClassificationEntryStatus.redirect


@pytest.mark.parametrize("difference", ["raw_data", "authority", "year"])
def test_duplicate_preserves_distinct_source_usages(difference: str) -> None:
    first = _make_ce(parent=None, auxiliary=False)
    second = _make_ce(parent=None, auxiliary=False)
    first.status = second.status = ClassificationEntryStatus.valid
    first.page = second.page = "207"
    if difference == "raw_data":
        first.raw_data = '{"treatment":"questioned"}'  # type: ignore[assignment]
        second.raw_data = '{"treatment":"rejected"}'  # type: ignore[assignment]
    elif difference == "authority":
        first.authority = "Linn."
    else:
        first.year = "1758"
    with patch.object(
        ClassificationEntry, "select_valid", return_value=_FakeQuery([first])
    ):
        (issue,) = infer_duplicate(second, LintConfig(autofix=True, interactive=False))
    assert "possible duplicate" in str(issue)
    assert issue.hint and "separate substantive usages" in issue.hint
    assert issue.fix is None
    assert first.page == "207"
    assert second.status is ClassificationEntryStatus.valid
    assert second.parent is None


def test_verbatim_parent_is_valid() -> None:
    parent = _make_ce(parent=None, auxiliary=False)
    auxiliary = _make_ce(parent=parent, auxiliary=True)
    ce = _make_source_ce(parent=parent, verbatim_parent=auxiliary)

    assert list(check_verbatim_parent(ce, LintConfig())) == []


def test_verbatim_parent_must_be_auxiliary() -> None:
    parent = _make_ce(parent=None, auxiliary=False)
    target = _make_ce(parent=parent, auxiliary=False)
    ce = _make_source_ce(parent=parent, verbatim_parent=target)

    messages = list(check_verbatim_parent(ce, LintConfig()))

    assert len(messages) == 1
    assert str(messages[0]).endswith(
        f"VerbatimParent target {target} is not an AuxiliaryName CE [verbatim_parent]"
    )


def test_verbatim_parent_must_have_same_parent() -> None:
    auxiliary = _make_ce(parent=_make_ce(parent=None, auxiliary=False), auxiliary=True)
    ce = _make_source_ce(
        parent=_make_ce(parent=None, auxiliary=False), verbatim_parent=auxiliary
    )

    messages = list(check_verbatim_parent(ce, LintConfig()))

    assert len(messages) == 1
    assert str(messages[0]).endswith(
        f"VerbatimParent target {auxiliary} does not have the same parent [verbatim_parent]"
    )


def test_auxiliary_name_requires_same_rank_parent() -> None:
    correct_name = _make_name("correct")
    misspelling = _make_name(
        "misspelling", NameTag.IncorrectSubsequentSpellingOf(correct_name)
    )
    parent = _make_ce(parent=None, auxiliary=False)
    parent.mapped_name = correct_name
    auxiliary = _make_ce(parent=parent, auxiliary=True)
    auxiliary.rank = Rank.species
    auxiliary.mapped_name = misspelling

    messages = list(check_auxiliary_name(auxiliary, LintConfig()))

    assert len(messages) == 1
    assert str(messages[0]).endswith(
        "AuxiliaryName CE has parent of different rank genus [auxiliary_name]"
    )


def test_auxiliary_name_requires_misspelling_mapping() -> None:
    parent = _make_ce(parent=None, auxiliary=False)
    parent.mapped_name = _make_name("correct")
    auxiliary = _make_ce(parent=parent, auxiliary=True)
    auxiliary.rank = Rank.genus
    auxiliary.mapped_name = _make_name("not a misspelling")

    messages = list(check_auxiliary_name(auxiliary, LintConfig()))

    assert len(messages) == 1
    assert str(messages[0]).endswith(
        "AuxiliaryName CE does not map to a misspelling of its parent name [auxiliary_name]"
    )


def test_auxiliary_name_accepts_misspelling_mapping() -> None:
    correct_name = _make_name("correct")
    misspelling = _make_name(
        "misspelling", NameTag.IncorrectOriginalSpellingOf(correct_name)
    )
    parent = _make_ce(parent=None, auxiliary=False)
    parent.mapped_name = correct_name
    auxiliary = _make_ce(parent=parent, auxiliary=True)
    auxiliary.rank = Rank.genus
    auxiliary.mapped_name = misspelling

    assert list(check_auxiliary_name(auxiliary, LintConfig())) == []


def test_parent_rank_allows_same_rank_auxiliary_subspecies() -> None:
    parent = _make_ce(parent=None, auxiliary=False)
    parent.rank = Rank.subspecies
    auxiliary = _make_ce(parent=parent, auxiliary=True)
    auxiliary.rank = Rank.subspecies

    assert list(check_parent_rank(auxiliary, LintConfig())) == []


def test_parent_cycle_lint() -> None:
    first = _make_ce(parent=None, auxiliary=False)
    second = _make_ce(parent=first, auxiliary=False)
    first.parent = second

    assert list(check_parent_cycle.linter(first, LintConfig())) == [
        "parent cycle detected"
    ]


def test_parent_cycle_lint_accepts_acyclic_tree() -> None:
    root = _make_ce(parent=None, auxiliary=False)
    child = _make_ce(parent=root, auxiliary=False)

    assert list(check_parent_cycle.linter(child, LintConfig())) == []


def test_is_misspelling_of() -> None:
    correct = _make_name("correct")
    misspelling = _make_name(
        "misspelling", NameTag.IncorrectSubsequentSpellingOf(correct)
    )

    assert _is_misspelling_of(misspelling, correct)


def test_auxiliary_spelling_target_accepts_combination_not_taxonomic_synonym() -> None:
    base = _make_name("correct")
    combination = _make_name("correct", NameTag.NameCombinationOf(base))
    misspelling = _make_name("corect", NameTag.IncorrectSubsequentSpellingOf(base))
    unrelated = _make_name("correct")
    unrelated.taxon = base.taxon
    assert _is_misspelling_of(misspelling, combination)
    assert not _is_misspelling_of(misspelling, unrelated)
    assert not _is_misspelling_of(combination, base)


@pytest.mark.parametrize("same_identity", [False, True])
def test_original_parent_accepts_spelling_variant_not_homonym(
    *, same_identity: bool
) -> None:
    base = _make_name("Genus")
    base.group = Group.genus
    original = _make_name("Genus", NameTag.IncorrectSubsequentSpellingOf(base))
    source = _make_name(
        "Genus", *([NameTag.UnjustifiedEmendationOf(base)] if same_identity else [])
    )
    original.group = source.group = Group.genus
    source.taxon = base.taxon
    species = _make_name("species")
    species.original_parent = original
    parent = ClassificationEntry.virtual(
        article=_ARTICLE, name="Genus", rank=Rank.genus, mapped_name=source, tags=()
    )
    ce = ClassificationEntry.virtual(
        article=_ARTICLE,
        name="Genus species",
        rank=Rank.species,
        mapped_name=species,
        parent=parent,
        tags=(),
    )
    assert bool(list(original_parent_matches(ce, LintConfig()))) == (not same_identity)


@pytest.mark.parametrize(
    "case", ["consistent", "conflicting", "unmapped", "removed", "spelling"]
)
def test_inference_respects_consistent_explicit_usage(case: str) -> None:
    base = _make_name("albus")
    homonym = _make_name("albus")
    homonym.taxon = base.taxon
    usage = ClassificationEntry.virtual(
        article=_ARTICLE,
        name="Canis albus",
        rank=Rank.species,
        mapped_name=base,
        tags=(),
        status=ClassificationEntryStatus.valid,
    )
    if case == "conflicting":
        usage.mapped_name = homonym
    elif case == "unmapped":
        usage.mapped_name = None
    elif case == "removed":
        usage.status = ClassificationEntryStatus.removed
    ce = ClassificationEntry.virtual(
        article=_ARTICLE,
        name="albi" if case == "spelling" else "albus",
        rank=Rank.synonym_species,
        mapped_name=base,
        tags=(ClassificationEntryTag.ReferencedUsage(usage),),
    )
    with patch(
        "taxonomy.db.models.classification_entry.lint.get_filtered_possible_mapped_names",
        return_value=[homonym],
    ):
        assert bool(list(check_mapped_name_inference(ce, LintConfig()))) == (
            case != "consistent"
        )


@pytest.mark.parametrize("conflicting", [True, False])
def test_missing_mapping_checks_all_cited_usages(*, conflicting: bool) -> None:
    original = _make_name("albus")
    combination = _make_name("albus", NameTag.NameCombinationOf(original))
    combination.nomenclature_status = NomenclatureStatus.name_combination
    other = _make_name("albus") if conflicting else original
    usages = [
        ClassificationEntry.virtual(
            article=_ARTICLE,
            rank=Rank.species,
            name="Canis albus",
            status=ClassificationEntryStatus.valid,
            mapped_name=name,
            tags=(),
        )
        for name in (original, other)
    ]
    ce = ClassificationEntry.virtual(
        article=_ARTICLE,
        name="Vulpes alba",
        rank=Rank.species,
        tags=tuple(ClassificationEntryTag.ReferencedUsage(u) for u in usages),
    )
    with patch(
        "taxonomy.db.models.classification_entry.lint.get_filtered_possible_mapped_names",
        return_value=[combination],
    ):
        assert infer_mapped_name(ce) is (None if conflicting else combination)
        (issue,) = check_missing_mapped_name(ce, LintConfig(autofix=False))
    assert (issue.fix is None) == conflicting
    if conflicting:
        assert "conflicts with referenced usage" in str(issue)
        assert issue.hint and "leave the mapping open" in issue.hint
    else:
        assert issue.hint is None


def test_missing_mapped_name_exposes_structured_fix_and_decorator_code() -> None:
    ce = _make_ce(parent=None, auxiliary=False)
    ce.mapped_name = None
    inferred = _make_name("inferred")

    with patch(
        "taxonomy.db.models.classification_entry.lint.get_filtered_possible_mapped_names",
        return_value=[inferred],
    ):
        (issue,) = check_missing_mapped_name(
            ce, LintConfig(autofix=False, interactive=False)
        )

    assert issue.code == "missing_mapped_name"
    assert issue.fix is not None
    assert ce.mapped_name is None

    with patch(
        "taxonomy.db.models.classification_entry.lint.get_filtered_possible_mapped_names",
        return_value=[inferred],
    ):
        assert (
            list(
                check_missing_mapped_name(
                    ce, LintConfig(autofix=True, interactive=False)
                )
            )
            == []
        )

    assert ce.mapped_name is inferred


def test_missing_mapped_name_is_owned_by_materialize() -> None:
    ce = _make_ce(parent=None, auxiliary=False)
    ce.mapped_name = None
    ce.tags = (ClassificationEntryTag.Materialize(parent_taxon_id=1),)  # type: ignore[assignment]

    assert (
        list(
            check_missing_mapped_name(ce, LintConfig(autofix=False, interactive=False))
        )
        == []
    )
    assert list(check_mapped_name(ce, LintConfig())) == []


@pytest.mark.parametrize("known", [True, False])
def test_synonym_epithet_only_fallback_requires_known_genus(*, known: bool) -> None:
    name = _make_name("alpinus")
    name.corrected_original_name = "Lepus alpinus"
    article = Article.virtual(name="source", year="1792")
    parent = ClassificationEntry.virtual(
        article=article, rank=Rank.species, mapped_name=name
    )
    ce = ClassificationEntry.virtual(
        article=article,
        parent=parent,
        rank=Rank.synonym_species,
        name="Serratula alpina",
        tags=(),
    )
    with (
        patch(
            "taxonomy.db.models.classification_entry.lint.get_filtered_possible_mapped_names",
            return_value=[name],
        ),
        patch.object(
            Name, "select_valid", return_value=_FakeQuery([name] if known else [])
        ),
    ):
        assert infer_mapped_name(ce) is (name if known else None)
        (issue,) = check_missing_mapped_name(ce, LintConfig(autofix=False))
    assert (issue.fix is not None) == known
    if not known:
        assert "unrecognized genus" in str(issue)


@pytest.mark.parametrize("year", ["1799", "1833"])
@pytest.mark.parametrize(
    ("group", "rank", "status"),
    [
        (Group.genus, Rank.genus, NomenclatureStatus.available),
        (Group.high, Rank.unranked, NomenclatureStatus.available),
        (Group.family, Rank.unranked, NomenclatureStatus.not_based_on_a_generic_name),
        (Group.species, Rank.synonym_species, NomenclatureStatus.available),
    ],
)
def test_missing_mapping_later_homonym_requires_review(
    year: str, group: Group, rank: Rank, status: NomenclatureStatus
) -> None:
    article = Article.virtual(name="source", year="1804")
    ce = ClassificationEntry.virtual(
        article=article, rank=rank, name="Alopecurus", tags=()
    )
    name = Name.virtual(
        group=group,
        root_name="Alopecurus",
        taxon=Taxon.virtual(rank=Rank.genus, valid_name="Alopecurus"),
        status=Status.valid,
        author_tags=(),
        year=year,
        nomenclature_status=status,
        tags=(),
    )
    with patch(
        "taxonomy.db.models.classification_entry.lint.get_filtered_possible_mapped_names",
        return_value=[name],
    ):
        assert infer_mapped_name(ce) is (name if year == "1799" else None)
        (issue,) = check_missing_mapped_name(ce, LintConfig(autofix=False))
    assert (issue.fix is not None) == (year == "1799")


@pytest.mark.parametrize("base_year", ["1760", "1910"])
def test_mapping_later_combination_checks_nominal_date(base_year: str) -> None:
    ce = ClassificationEntry.virtual(
        article=Article.virtual(name="source", year="1774"),
        rank=Rank.species,
        name="Mus ponticus",
        tags=(),
    )
    base = _make_name("ponticus")
    base.year = base_year
    combination = _make_name("ponticus", NameTag.NameCombinationOf(base))
    combination.year = "1920"
    with patch(
        "taxonomy.db.models.classification_entry.lint.get_filtered_possible_mapped_names",
        return_value=[combination],
    ):
        assert infer_mapped_name(ce) is (combination if base_year == "1760" else None)


def test_materialize_accepted_entry_creates_taxon_and_base_name() -> None:
    parent_taxon = Taxon.virtual(
        valid_name="Punctoidea", rank=Rank.superfamily, age=AgeClass.extant
    )
    parent_name = Name.virtual(
        taxon=parent_taxon, group=Group.family, root_name="Punct", status=Status.valid
    )
    parent_ce = ClassificationEntry.virtual(
        article=_ARTICLE,
        name="Punctoidea",
        rank=Rank.superfamily,
        mapped_name=parent_name,
        tags=(),
    )
    materialize_tag = ClassificationEntryTag.Materialize()
    ce = ClassificationEntry.virtual(
        article=_ARTICLE,
        name="Endodontidae",
        rank=Rank.family,
        parent=parent_ce,
        page="12",
        year="1895",
        tags=(materialize_tag,),
    )
    created_taxon = Taxon.virtual(
        valid_name="Endodontidae",
        rank=Rank.family,
        age=AgeClass.extant,
        parent=parent_taxon,
    )
    created_name = Name.virtual(
        taxon=created_taxon,
        group=Group.family,
        root_name="Endodont",
        status=Status.valid,
    )
    taxon_values: dict[str, object] = {}
    name_values: dict[str, object] = {}

    def create_taxon(**kwargs: object) -> Taxon:
        taxon_values.update(kwargs)
        return created_taxon

    def create_name(**kwargs: object) -> Name:
        name_values.update(kwargs)
        return created_name

    with (
        patch(
            "taxonomy.db.models.classification_entry.lint.get_filtered_possible_mapped_names",
            return_value=[],
        ),
        patch.object(Taxon, "create", side_effect=create_taxon),
        patch.object(Name, "create", side_effect=create_name),
    ):
        (issue,) = materialize_classification_entry(
            ce, LintConfig(autofix=False, interactive=False)
        )
        assert issue.fix is not None
        assert issue.fix.is_virtual_safe is False
        assert issue.fix.apply() is True

    assert taxon_values == {
        "valid_name": "Endodontidae",
        "rank": Rank.family,
        "age": AgeClass.extant,
        "parent": parent_taxon,
    }
    assert name_values["taxon"] is created_taxon
    assert name_values["root_name"] == "Endodont"
    assert name_values["status"] is Status.valid
    assert ce.mapped_name is created_name
    assert materialize_tag not in ce.tags


def test_materialize_synonym_creates_name_on_parent_taxon_only() -> None:
    accepted_taxon = Taxon.virtual(
        valid_name="Endodonta minor", rank=Rank.species, age=AgeClass.extant
    )
    accepted_name = Name.virtual(
        taxon=accepted_taxon,
        group=Group.species,
        root_name="minor",
        status=Status.valid,
    )
    parent_ce = ClassificationEntry.virtual(
        article=_ARTICLE,
        name="Endodonta minor",
        rank=Rank.species,
        mapped_name=accepted_name,
        tags=(),
    )
    ce = ClassificationEntry.virtual(
        article=_ARTICLE,
        name="Endodonta parva",
        rank=Rank.synonym_species,
        parent=parent_ce,
        page="14",
        tags=(ClassificationEntryTag.Materialize(),),
    )
    created_name = Name.virtual(
        taxon=accepted_taxon,
        group=Group.species,
        root_name="parva",
        status=Status.synonym,
    )
    name_values: dict[str, object] = {}

    def create_name(**kwargs: object) -> Name:
        name_values.update(kwargs)
        return created_name

    with (
        patch(
            "taxonomy.db.models.classification_entry.lint.get_filtered_possible_mapped_names",
            return_value=[],
        ),
        patch.object(Taxon, "create") as create_taxon,
        patch.object(Name, "create", side_effect=create_name),
    ):
        (issue,) = materialize_classification_entry(
            ce, LintConfig(autofix=False, interactive=False)
        )
        assert issue.fix is not None
        assert issue.fix.apply() is True

    create_taxon.assert_not_called()
    assert name_values["taxon"] is accepted_taxon
    assert name_values["status"] is Status.synonym
    assert name_values["root_name"] == "parva"


def test_materialize_original_citation_uses_exact_act_authors() -> None:
    sitthivong = Person.virtual(family_name="Sitthivong")
    brakels = Person.virtual(family_name="Brakels")
    wang = Person.virtual(family_name="Wang")
    poyarkov = Person.virtual(family_name="Poyarkov")
    article = Article.virtual(
        name="Laodracon nov.pdf",
        year="2023-10-10",
        author_tags=tuple(
            AuthorTag.Author(person=person)
            for person in (sitthivong, brakels, wang, poyarkov)
        ),
    )
    parent_taxon = Taxon.virtual(
        valid_name="Agamidae", rank=Rank.family, age=AgeClass.extant
    )
    ce = ClassificationEntry.virtual(
        article=article,
        name="Laodracon",
        rank=Rank.genus,
        page="1044",
        authority="Brakels, Sitthivong, Wang & Poyarkov",
        year="2023",
        tags=(
            ClassificationEntryTag.Materialize(parent_taxon_id=1),
            ClassificationEntryTag.OriginalCitation,
        ),
    )
    created_taxon = Taxon.virtual(
        valid_name="Laodracon",
        rank=Rank.genus,
        age=AgeClass.extant,
        parent=parent_taxon,
    )
    created_name = Name.virtual(
        taxon=created_taxon,
        group=Group.genus,
        root_name="Laodracon",
        status=Status.valid,
    )
    name_values: dict[str, object] = {}

    def create_name(**kwargs: object) -> Name:
        name_values.update(kwargs)
        return created_name

    with (
        patch(
            "taxonomy.db.models.classification_entry.lint.get_filtered_possible_mapped_names",
            return_value=[],
        ),
        patch(
            "taxonomy.db.models.classification_entry.lint._materialization_parent_taxon",
            return_value=parent_taxon,
        ),
        patch.object(Taxon, "get", return_value=parent_taxon),
        patch.object(Taxon, "create", return_value=created_taxon),
        patch.object(Name, "create", side_effect=create_name),
    ):
        (issue,) = materialize_classification_entry(
            ce, LintConfig(autofix=False, interactive=False)
        )
        assert issue.fix is not None
        assert issue.fix.apply() is True

    assert name_values["original_citation"] is article
    assert name_values["year"] == "2023-10-10"
    assert name_values["author_tags"] == (
        AuthorTag.Author(person=brakels),
        AuthorTag.Author(person=sitthivong),
        AuthorTag.Author(person=wang),
        AuthorTag.Author(person=poyarkov),
    )


def test_materialize_later_combination_creates_base_and_combination_names() -> None:
    goin = Person.virtual(family_name="Goin")
    woodley = Person.virtual(family_name="Woodley")
    citation_group = CitationGroup.virtual(name="Zoological Journal")
    pinheiro = Person.virtual(family_name="Pinheiro")
    kok = Person.virtual(family_name="Kok")
    revision = Article.virtual(
        name="Nesorohyla nov.pdf",
        year="2018-07-06",
        author_tags=(AuthorTag.Author(person=pinheiro), AuthorTag.Author(person=kok)),
    )
    genus_taxon = Taxon.virtual(
        valid_name="Nesorohyla", rank=Rank.genus, age=AgeClass.extant
    )
    genus_name = Name.virtual(
        taxon=genus_taxon,
        group=Group.genus,
        root_name="Nesorohyla",
        status=Status.valid,
    )
    parent_ce = ClassificationEntry.virtual(
        article=revision,
        name="Nesorohyla",
        rank=Rank.genus,
        mapped_name=genus_name,
        tags=(),
    )
    materialize_tag = ClassificationEntryTag.Materialize()
    base_name_tag = ClassificationEntryTag.MaterializeBaseName(
        original_name="Hyla kanaima",
        page="135",
        verbatim_citation=(
            "Goin, C. J. & Woodley, J. D. 1969. A new tree-frog from Guyana. Zoological Journal 48: 135–140."
        ),
        citation_group=citation_group,
    )
    base_author_tags = (
        ClassificationEntryTag.MaterializeBaseNameAuthor(person=goin, order=1),
        ClassificationEntryTag.MaterializeBaseNameAuthor(person=woodley, order=2),
    )
    ce = ClassificationEntry.virtual(
        article=revision,
        name="Nesorohyla kanaima",
        rank=Rank.species,
        parent=parent_ce,
        page="231",
        authority="Goin & Woodley",
        year="1969",
        tags=(materialize_tag, base_name_tag, *base_author_tags),
    )
    created_taxon = Taxon.virtual(
        valid_name="Nesorohyla kanaima",
        rank=Rank.species,
        age=AgeClass.extant,
        parent=genus_taxon,
    )
    base_name = Name.virtual(
        taxon=created_taxon,
        group=Group.species,
        root_name="kanaima",
        status=Status.valid,
    )
    combination_name = Name.virtual(
        taxon=created_taxon,
        group=Group.species,
        root_name="kanaima",
        status=Status.synonym,
    )
    created_name_values: list[dict[str, object]] = []

    def create_name(**kwargs: object) -> Name:
        created_name_values.append(kwargs)
        return base_name if len(created_name_values) == 1 else combination_name

    with (
        patch(
            "taxonomy.db.models.classification_entry.lint.get_filtered_possible_mapped_names",
            return_value=[],
        ),
        patch(
            "taxonomy.db.models.classification_entry.lint._materialized_base_name_candidates",
            return_value=[],
        ),
        patch.object(Taxon, "create", return_value=created_taxon),
        patch.object(Name, "create", side_effect=create_name),
    ):
        (issue,) = materialize_classification_entry(
            ce, LintConfig(autofix=False, interactive=False)
        )
        assert issue.fix is not None
        assert issue.fix.apply() is True

    assert len(created_name_values) == 2
    base_values, combination_values = created_name_values
    assert base_values["original_name"] == "Hyla kanaima"
    assert base_values["original_citation"] is None
    assert base_values["verbatim_citation"] == base_name_tag.verbatim_citation
    assert base_values["citation_group"] is citation_group
    assert base_values["author_tags"] == (
        AuthorTag.Author(person=goin),
        AuthorTag.Author(person=woodley),
    )
    assert base_values["status"] is Status.valid
    assert combination_values["original_name"] == "Nesorohyla kanaima"
    assert combination_values["original_citation"] is revision
    assert combination_values["author_tags"] == (
        AuthorTag.Author(person=pinheiro),
        AuthorTag.Author(person=kok),
    )
    assert combination_values["year"] == "2018-07-06"
    assert combination_values["status"] is Status.synonym
    assert (
        combination_values["nomenclature_status"] is NomenclatureStatus.name_combination
    )
    assert combination_values["tags"] == (NameTag.NameCombinationOf(base_name),)
    assert "type_tags" not in combination_values
    assert created_taxon.base_name is base_name
    assert ce.mapped_name is combination_name
    assert materialize_tag not in ce.tags
    assert base_name_tag not in ce.tags
    assert not any(tag in ce.tags for tag in base_author_tags)


def test_materialize_parent_chain_is_deferred_without_becoming_unresolved() -> None:
    parent = ClassificationEntry.virtual(
        article=_ARTICLE,
        name="Endodontidae",
        rank=Rank.family,
        mapped_name=None,
        tags=(ClassificationEntryTag.Materialize(parent_taxon_id=1),),
    )
    ce = ClassificationEntry.virtual(
        article=_ARTICLE,
        name="Endodonta",
        rank=Rank.genus,
        parent=parent,
        mapped_name=None,
        tags=(ClassificationEntryTag.Materialize(),),
    )
    with patch(
        "taxonomy.db.models.classification_entry.lint.get_filtered_possible_mapped_names",
        return_value=[],
    ):
        (issue,) = materialize_classification_entry(
            ce, LintConfig(autofix=False, interactive=False)
        )

    assert issue.fix is not None
    assert issue.fix.is_virtual_safe is False


def test_materialize_cross_source_parent_uses_reconciled_taxon() -> None:
    parent_taxon = Taxon.virtual(
        valid_name="Atlantihyla", rank=Rank.genus, age=AgeClass.extant
    )
    parent_name = Name.virtual(
        taxon=parent_taxon,
        group=Group.genus,
        root_name="Atlantihyla",
        status=Status.valid,
    )
    parent_ce = ClassificationEntry.virtual(
        article=Article.virtual(name="Hylini revision.pdf"),
        name="Atlantihyla",
        rank=Rank.genus,
        mapped_name=parent_name,
        tags=(),
    )
    materialize = ClassificationEntryTag.Materialize()
    materialize_parent = ClassificationEntryTag.MaterializeParent(ce=parent_ce)
    ce = ClassificationEntry.virtual(
        article=_ARTICLE,
        name="Atlantihyla melissa",
        rank=Rank.species,
        parent=None,
        page="739",
        year="2020",
        tags=(materialize, materialize_parent),
    )
    created_taxon = Taxon.virtual(
        valid_name="Atlantihyla melissa",
        rank=Rank.species,
        age=AgeClass.extant,
        parent=parent_taxon,
    )
    created_name = Name.virtual(
        taxon=created_taxon,
        group=Group.species,
        root_name="melissa",
        status=Status.valid,
    )

    with (
        patch(
            "taxonomy.db.models.classification_entry.lint.get_filtered_possible_mapped_names",
            return_value=[],
        ),
        patch.object(Taxon, "create", return_value=created_taxon) as create_taxon,
        patch.object(Name, "create", return_value=created_name),
    ):
        (issue,) = materialize_classification_entry(
            ce, LintConfig(autofix=False, interactive=False)
        )
        assert issue.fix is not None
        assert issue.fix.apply() is True

    assert create_taxon.call_args.kwargs["parent"] is parent_taxon
    assert ce.mapped_name is created_name
    assert materialize not in ce.tags
    assert materialize_parent not in ce.tags


def test_materialize_tag_is_removed_when_mapping_already_exists() -> None:
    ce = _make_ce(parent=None, auxiliary=False)
    ce.mapped_name = _make_name("existing")
    tag = ClassificationEntryTag.Materialize(parent_taxon_id=1)
    ce.tags = (tag,)  # type: ignore[assignment]

    (issue,) = materialize_classification_entry(
        ce, LintConfig(autofix=False, interactive=False)
    )
    assert issue.fix is not None
    assert issue.fix.apply() is True
    assert ce.tags == ()


def test_satisfied_materialize_removes_base_name_instructions_atomically() -> None:
    ce = _make_ce(parent=None, auxiliary=False)
    ce.mapped_name = _make_name("Nesorohyla kanaima")
    goin = Person.virtual(family_name="Goin")
    retained = ClassificationEntryTag.OriginalCombination("Hyla kanaima")
    materialize = ClassificationEntryTag.Materialize()
    base_name = ClassificationEntryTag.MaterializeBaseName(
        original_name="Hyla kanaima",
        page="135",
        verbatim_citation="Goin & Woodley, 1969: 135–140.",
        citation_group=CitationGroup.virtual(name="Zoological Journal"),
    )
    author = ClassificationEntryTag.MaterializeBaseNameAuthor(person=goin, order=1)
    ce.tags = (retained, materialize, base_name, author)  # type: ignore[assignment]

    (issue,) = materialize_classification_entry(
        ce, LintConfig(autofix=False, interactive=False)
    )

    assert issue.fix is not None
    assert issue.fix.apply() is True
    assert ce.tags == (retained,)


def test_mapped_entry_removes_orphaned_base_name_instructions() -> None:
    ce = _make_ce(parent=None, auxiliary=False)
    ce.mapped_name = _make_name("Nesorohyla kanaima")
    goin = Person.virtual(family_name="Goin")
    retained = ClassificationEntryTag.OriginalCombination("Hyla kanaima")
    base_name = ClassificationEntryTag.MaterializeBaseName(
        original_name="Hyla kanaima",
        page="135",
        verbatim_citation="Goin & Woodley, 1969: 135–140.",
        citation_group=CitationGroup.virtual(name="Zoological Journal"),
    )
    author = ClassificationEntryTag.MaterializeBaseNameAuthor(person=goin, order=1)
    ce.tags = (retained, base_name, author)  # type: ignore[assignment]

    issues = list(check_tags(ce, LintConfig(autofix=False, interactive=False)))
    cleanup_issues = [
        issue for issue in issues if "remove satisfied materialization" in str(issue)
    ]

    assert len(cleanup_issues) == 1
    assert cleanup_issues[0].fix is not None
    assert cleanup_issues[0].fix.apply() is True
    assert ce.tags == (retained,)


def test_check_tags_counts_parameterless_tags() -> None:
    ce = _make_ce(parent=None, auxiliary=False)

    for tag, expected in (
        (ClassificationEntryTag.AuxiliaryName, "multiple AuxiliaryName tags"),
        (ClassificationEntryTag.OriginalCitation, "multiple OriginalCitation tags"),
    ):
        ce.tags = (tag, tag)  # type: ignore[assignment]

        assert any(
            expected in str(issue)
            for issue in check_tags(ce, LintConfig(autofix=False, interactive=False))
        )


@pytest.mark.parametrize(
    ("text", "review"),
    [
        ("[Based on a specimen in Munich.]", True),
        ("The account lists two specimens.", True),
        ("das Exemplar aus [dem] Museum", False),
        ("[Mexico] @", False),
    ],
)
def test_review_inferred_quotes_from_mapped_name(text: str, *, review: bool) -> None:
    name = _make_name("bicolor")
    name.type_tags = (  # type: ignore[assignment]
        TypeTag.LocationDetail(text, _ARTICLE),
        TypeTag.SpecimenDetail(text, _ARTICLE),
    )
    ce = ClassificationEntry.virtual(
        article=_ARTICLE,
        name="Phyllostoma bicolor",
        rank=Rank.species,
        mapped_name=name,
    )
    with (
        patch.object(Name, "get_mapped_classification_entry", return_value=ce),
        patch.object(Name, "resolve_variant", return_value=name),
        patch.object(Article, "__repr__", return_value="source"),
    ):
        issues = list(infer_data_from_mapped.linter(ce, LintConfig()))
    assert len(issues) == 2
    if review:
        assert all(isinstance(issue, str) and "verify" in issue for issue in issues)
    else:
        assert all(isinstance(issue, LintIssue) and issue.fix for issue in issues)


def test_etymology_detail_is_transferred_to_mapped_name() -> None:
    taxon = Taxon.virtual(valid_name="Endodonta", rank=Rank.genus, age=AgeClass.extant)
    name = Name.virtual(
        taxon=taxon,
        group=Group.genus,
        root_name="Endodonta",
        status=Status.valid,
        original_citation=None,
        type_tags=(),
    )
    ce = ClassificationEntry.virtual(
        article=_ARTICLE,
        name="Endodonta",
        rank=Rank.genus,
        mapped_name=name,
        citation=None,
        tags=(ClassificationEntryTag.EtymologyDetail("Named for its teeth."),),
    )
    with (
        patch.object(Name, "get_classification_entries", return_value=[ce]),
        patch.object(Name, "resolve_variant", return_value=name),
    ):
        (issue,) = infer_tags_from_mapped_entries(
            name, LintConfig(autofix=False, interactive=False)
        )

    assert issue.fix is not None
    assert issue.fix.apply() is True
    (tag,) = name.type_tags
    assert tag.text == "Named for its teeth."
    assert tag.source is _ARTICLE


def test_needs_auxiliary_name_finds_misspelled_sibling() -> None:
    parent = _make_ce(parent=None, auxiliary=False)
    correct_name = _make_name("correct")
    misspelling = _make_name(
        "misspelling", NameTag.IncorrectSubsequentSpellingOf(correct_name)
    )
    correct_ce = _make_ce(parent=parent, auxiliary=False)
    correct_ce.rank = Rank.genus
    correct_ce.mapped_name = correct_name
    misspelled_ce = _make_ce(parent=parent, auxiliary=False)
    misspelled_ce.rank = Rank.genus
    misspelled_ce.mapped_name = misspelling

    with patch(
        "taxonomy.db.models.classification_entry.lint._get_same_level_ces",
        return_value=[misspelled_ce, correct_ce],
    ):
        messages = list(
            check_needs_auxiliary_name(misspelled_ce, LintConfig(autofix=False))
        )

    assert len(messages) == 1
    assert "convert to AuxiliaryName under sibling CE" in str(messages[0])


def test_needs_auxiliary_name_preserves_distinct_attributions() -> None:
    parent = _make_ce(parent=None, auxiliary=False)
    original = _make_name("macrotus")
    sibling = _make_ce(parent=parent, auxiliary=False)
    sibling.mapped_name = original
    sibling.authority = "Poeppig"
    ce = _make_ce(parent=parent, auxiliary=False)
    ce.mapped_name = _make_name(
        "macrotis", NameTag.IncorrectSubsequentSpellingOf(original)
    )
    ce.authority = "Gay"
    with patch(
        "taxonomy.db.models.classification_entry.lint._get_same_level_ces",
        return_value=[ce, sibling],
    ):
        (issue,) = check_needs_auxiliary_name(ce, LintConfig(autofix=True))
    assert "different attributions" in str(issue)
    assert issue.fix is None
    assert ce.parent is parent
    assert not ce.has_tag(ClassificationEntryTag.AuxiliaryName)


def test_needs_auxiliary_name_preserves_original_emendation() -> None:
    parent = _make_ce(parent=None, auxiliary=False)
    original = _make_name("guy")
    emendation = _make_name("guyi", NameTag.UnjustifiedEmendationOf(original))
    emendation.nomenclature_status = NomenclatureStatus.unjustified_emendation
    sibling = _make_ce(parent=parent, auxiliary=False)
    sibling.mapped_name = original
    ce = _make_ce(parent=parent, auxiliary=False)
    ce.mapped_name = emendation
    ce.tags = (ClassificationEntryTag.OriginalCitation,)  # type: ignore[assignment]
    with patch(
        "taxonomy.db.models.classification_entry.lint._get_same_level_ces",
        return_value=[ce, sibling],
    ):
        (issue,) = check_needs_auxiliary_name(ce, LintConfig(autofix=True))
    assert "original emendation" in str(issue)
    assert issue.fix is None
    assert ce.parent is parent
    assert not ce.has_tag(ClassificationEntryTag.AuxiliaryName)


def test_needs_auxiliary_name_skips_sibling_query_for_non_misspelling() -> None:
    ce = _make_ce(parent=_make_ce(parent=None, auxiliary=False), auxiliary=False)
    ce.rank = Rank.genus
    ce.mapped_name = _make_name("valid")

    with patch(
        "taxonomy.db.models.classification_entry.lint._get_same_level_ces"
    ) as get_same_level_ces:
        messages = list(check_needs_auxiliary_name(ce, LintConfig(autofix=False)))

    assert messages == []
    get_same_level_ces.assert_not_called()


def test_needs_auxiliary_name_autofix() -> None:
    original_parent = _make_ce(parent=None, auxiliary=False)
    correct_name = _make_name("correct")
    misspelling = _make_name(
        "misspelling", NameTag.IncorrectSubsequentSpellingOf(correct_name)
    )
    correct_ce = _make_ce(parent=original_parent, auxiliary=False)
    correct_ce.rank = Rank.genus
    correct_ce.mapped_name = correct_name
    misspelled_ce = _make_ce(parent=original_parent, auxiliary=False)
    misspelled_ce.rank = Rank.genus
    misspelled_ce.mapped_name = misspelling
    child = _make_ce(parent=misspelled_ce, auxiliary=False)

    with (
        patch(
            "taxonomy.db.models.classification_entry.lint._get_same_level_ces",
            return_value=[misspelled_ce, correct_ce],
        ),
        patch.object(misspelled_ce, "get_children", return_value=[child]),
    ):
        messages = list(check_needs_auxiliary_name(misspelled_ce, LintConfig()))

    assert messages == []
    assert misspelled_ce.has_tag(ClassificationEntryTag.AuxiliaryName)
    assert misspelled_ce.parent is correct_ce
    assert child.parent is correct_ce
    assert [
        tag.ce
        for tag in child.get_tags(child.tags, ClassificationEntryTag.VerbatimParent)
    ] == [misspelled_ce]


@pytest.mark.parametrize(
    ("source_year", "expect_fix"), [("1850", False), ("1820", True)]
)
def test_exact_combination_does_not_cycle_to_unavailable_name(
    source_year: str, *, expect_fix: bool
) -> None:
    available = _make_name("example")
    available.corrected_original_name = "Vulpes example"
    available.year = "1830"
    unavailable = _make_name("example", NameTag.UnavailableVersionOf(available))
    unavailable.corrected_original_name = "Canis example"
    unavailable.taxon = available.taxon
    unavailable.original_citation = Article.virtual(name="earlier source", year="1820")
    ce = ClassificationEntry.virtual(
        name="Canis example",
        rank=Rank.species,
        page="1",
        mapped_name=available,
        article=Article.virtual(name="source", year=source_year),
        tags=(),
    )
    with (
        patch.object(Name, "select_valid", return_value=_FakeQuery([unavailable])),
        patch.object(Name, "__str__", return_value="example name"),
        patch.object(Name, "get_root_name_forms", return_value={"example"}),
    ):
        issues = list(check_mapped_name.linter(ce, LintConfig()))
    fixes = [issue for issue in issues if isinstance(issue, LintIssue) and issue.fix]
    assert bool(fixes) is expect_fix
