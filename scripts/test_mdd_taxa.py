import csv
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import Mock

import gspread
import pytest

from scripts import mdd_higher_taxa, mdd_refs_match, mdd_taxa
from taxonomy import getinput
from taxonomy.db.constants import (
    AgeClass,
    DistributionOrigin,
    DistributionPresence,
    OccurrenceBasis,
    OccurrenceValidity,
    Rank,
    RegionKind,
    Status,
)
from taxonomy.db.models import Region
from taxonomy.db.models.article import Article
from taxonomy.db.models.name import Name, NameTag, TypeTag
from taxonomy.db.models.occurrence_record import OccurrenceRecordTag
from taxonomy.db.models.tags import TaxonTag
from taxonomy.db.models.taxon import Taxon
from taxonomy.recommendation_archive import ArchivePlan


def _species(row_idx: int, sci_name: str, mdd_id: str) -> mdd_taxa.MDDSpecies:
    return mdd_taxa.MDDSpecies(
        row_idx, cast(mdd_taxa.MDDSpeciesRow, {"sciName": sci_name, "id": mdd_id})
    )


def _accepted(sci_name: str, mdd_id: str, status: str = "available") -> mdd_taxa.Syn:
    return {
        "MDD_species": sci_name,
        "MDD_species_id": mdd_id,
        "MDD_validity": "species",
        "MDD_nomenclature_status": status,
    }


def test_species_match_keeps_stable_id_across_rename() -> None:
    old = _species(2, "Sminthopsis_murina", "1000213")
    base_name = _accepted("Parasminthopsis murina", "1000213")
    synonym = {**base_name, "MDD_validity": "synonym"}
    matches = mdd_taxa.generate_match([old], [base_name, synonym], [])

    rename = next(matches)
    assert (
        (rename.row_idx, rename.mdd_id, rename.mdd_column, rename.suggested_change)
        == (2, "1000213", "sciName", "Parasminthopsis_murina")
    )
    with pytest.raises(StopIteration) as exc:
        next(matches)
    [match] = exc.value.value
    assert match.species is old
    assert match.base_name is base_name
    assert match.syns == [base_name, synonym]


def test_species_match_refuses_conflicting_ids() -> None:
    sheet = [_species(2, "Example_old", "100"), _species(3, "Example_new", "200")]
    base_name = _accepted("Example new", "100")

    first, second = mdd_taxa.generate_match(sheet, [base_name], [])

    assert "already has a species row" in first.description
    assert "conflicting species ID" in second.description
    assert not any(
        issue.suggested_change or issue.suggested_row for issue in (first, second)
    )


def test_species_match_preserves_reserved_ids_and_adds_pending_species(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        mdd_taxa.SpeciesWithSyns,
        "get_expected_new_row",
        lambda self, headings: {"id": self.species.row["id"]},
    )
    existing = [_species(2, "Example_matched", ""), _species(3, "Example_other", "102")]
    syns = [
        _accepted("Example matched", ""),
        _accepted("Example other", "102"),
        _accepted("Example assigned", "104"),
        _accepted("Example new", ""),
        _accepted("Example pending", "", "unpublished_pending"),
    ]

    issues = list(mdd_taxa.generate_match(existing, syns, []))

    assert {issue.sci_name: issue.suggested_row for issue in issues} == {
        "Example_matched": None,
        "Example_assigned": {"id": "104"},
        "Example_new": {"id": "106"},
        "Example_pending": {"id": "107"},
    }
    assert issues[0].suggested_change == "105"


@pytest.mark.parametrize("module", [mdd_taxa, mdd_higher_taxa])
def test_csv_review_is_read_only(
    module: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    snapshot = tmp_path / "taxa.csv"
    snapshot.write_text("id,sciName,rank,authority\n11,Test_name,genus,Old author\n")
    synonyms = tmp_path / "synonyms.csv"
    synonyms.write_text("MDD_species\n")
    get_sheet = Mock(side_effect=AssertionError("CSV review should not open the sheet"))
    monkeypatch.setattr(module, "get_sheet", get_sheet)
    monkeypatch.setattr(
        module, "get_options", lambda: SimpleNamespace(data_path=tmp_path)
    )
    lint = "lint_species" if module is mdd_taxa else "lint_taxa"
    issue = module.Issue(
        2, "11", "Test_name", "authority", "Old author", "Test", "New author"
    )
    monkeypatch.setattr(module, lint, lambda taxa: [issue])
    taxon = SimpleNamespace(
        base_name=SimpleNamespace(status=Status.valid),
        rank=Rank.species,
        valid_name="Test name",
        tags=[TaxonTag.MDD("22")],
    )
    monkeypatch.setattr(
        Taxon,
        "select_valid",
        Mock(return_value=Mock(**{"filter.return_value": [taxon]})),
    )
    monkeypatch.setattr(getinput, "choose_one_by_name", lambda *args, **kwargs: "edit")
    export = Mock()
    if module is mdd_taxa:

        def match_species(
            taxa: list[mdd_taxa.MDDSpecies],
            *args: Any,
            matched_output: list[mdd_taxa.SpeciesWithSyns],
        ) -> list[mdd_taxa.Issue]:
            matched_output.append(
                mdd_taxa.SpeciesWithSyns(taxa[0], _accepted("Test name", "11"), [])
            )
            return []

        monkeypatch.setattr(module, "check_with_syns_match", match_species)
        monkeypatch.setattr(module, "write_distribution_problems", Mock())
        monkeypatch.setattr(module, "export_bibliography", export)
    else:
        monkeypatch.setattr(module, "check_with_syns_match", Mock(return_value=[]))

    module.run(input_csv=str(snapshot), syn_sheet_csv=str(synonyms), dry_run=False)

    get_sheet.assert_not_called()
    if module is mdd_taxa:
        export.assert_called_once_with(input_csv=str(snapshot))
    assert taxon.tags == [TaxonTag.MDD("22")]


@pytest.mark.parametrize("module", [mdd_taxa, mdd_higher_taxa])
def test_individual_review_displays_the_row_being_edited(
    module: Any, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    worksheet = Mock()
    first = module.Issue(2, "11", "First", "authority", "Old A", "Test", "New A")
    second = module.Issue(3, "12", "Second", "authority", "Old B", "Test", "New B")
    choices = iter(["ask_individually", "edit", "skip"])
    displayed_rows = []

    def choose(*args: Any, **kwargs: Any) -> str:
        displayed_rows.append(capsys.readouterr().out)
        return next(choices)

    monkeypatch.setattr(getinput, "choose_one_by_name", choose)
    module.maybe_fix_issues(
        [first, second], {"authority": 1}, ["authority"], worksheet, dry_run=False
    )

    assert first.describe() in displayed_rows[1]
    assert second.describe() in displayed_rows[2]
    [cell] = worksheet.update_cells.call_args.args[0]
    assert (cell.row, cell.value) == (2, "New A")


def test_species_projection_preserves_wrapped_type_longitude(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    base_name = dict.fromkeys((syn_col for _, syn_col in mdd_taxa.SIMPLE_COLUMNS), "")
    base_name.update(
        MDD_type_latitude="(-20 to -16)",
        MDD_type_longitude="(177 to -178)",
        MDD_authority_page_link="",
        MDD_authority_link="",
        MDD_authority_citation="",
        MDD_unchecked_authority_citation="",
    )
    monkeypatch.setattr(mdd_taxa.SpeciesWithSyns, "get_hesp_taxon", lambda self: None)
    species = mdd_taxa.MDDSpecies(2, cast(mdd_taxa.MDDSpeciesRow, {}))
    expected = mdd_taxa.SpeciesWithSyns(species, base_name, []).get_expected_row()

    assert expected["typeLocalityLatitude"] == "(-20 to -16)"
    assert expected["typeLocalityLongitude"] == "(177 to -178)"


@pytest.mark.parametrize(
    ("rank", "is_dubious", "expected"),
    [
        (Rank.species, False, True),
        (Rank.species, True, False),
        (Rank.subspecies, False, False),
    ],
)
def test_is_counted_msw3_species_entry(
    rank: Rank, is_dubious: bool, expected: bool  # noqa: FBT001
) -> None:
    entry = SimpleNamespace(rank=rank, has_tag=lambda tag: is_dubious)

    assert mdd_taxa.is_counted_msw3_species_entry(cast(Any, entry)) is expected


def _location(country: str, name: str = "precise locality") -> SimpleNamespace:
    return _location_with_regions(name, country)


def _location_with_regions(*region_names: str) -> SimpleNamespace:
    regions = [SimpleNamespace(name=name) for name in region_names]
    for index, region in enumerate(regions):
        region.all_parents = lambda index=index: iter(regions[index + 1 :])
    return SimpleNamespace(
        name=region_names[0],
        region=regions[0],
        min_age=None,
        min_period=None,
        max_period=None,
    )


def _taxon_with_occurrence_record() -> Taxon:
    location = _location("Venezuela")
    article = SimpleNamespace(name="source.pdf")
    record = SimpleNamespace(
        id=12,
        is_invalid=lambda: False,
        location=location,
        tags=(),
        classification_entry=SimpleNamespace(article=article),
        basis=OccurrenceBasis.voucher,
        locality_text="locality from source",
        get_page=lambda: "3",
        get_absolute_url=lambda: "https://hesperomys.com/or/12",
    )
    return cast(
        Taxon,
        SimpleNamespace(
            id=13,
            age=AgeClass.extant,
            tags=(),
            occurrence_records=[record],
            children_of_rank=lambda rank: [],
        ),
    )


@pytest.mark.parametrize(
    ("region", "country", "code"),
    [
        ("Ashmore and Cartier Islands", "Ashmore and Cartier Islands", "ACI"),
        ("Baker Island", "Baker Island", "UM-81"),
        ("British Indian Ocean Territory", "Chagos Archipelago", "IO"),
        ("Clipperton", "Clipperton Island", "CP"),
        ("Coral Sea Islands", "Coral Sea Islands", "CSI"),
        (
            "Heard Island and McDonald Islands",
            "Heard Island and McDonald Islands",
            "HM",
        ),
        ("Howland Island", "Howland Island", "UM-84"),
        ("Jan Mayen", "Jan Mayen", "NO-22"),
        ("Jarvis Island", "Jarvis Island", "UM-86"),
        ("Johnston Atoll", "Johnston Atoll", "UM-67"),
        ("Kingman Reef", "Kingman Reef", "UM-89"),
        ("Midway Atoll", "Midway Atoll", "UM-71"),
        ("Navassa Island", "Navassa Island", "UM-76"),
        ("Palmyra Atoll", "Palmyra Atoll", "UM-95"),
        ("Saint Pierre and Miquelon", "Saint Pierre and Miquelon", "PM"),
        ("Svalbard", "Svalbard", "NO-21"),
        ("Tristan da Cunha", "Tristan da Cunha", "TA"),
        ("Wake Island", "Wake Island", "UM-79"),
    ],
)
def test_outlying_regions(region: str, country: str, code: str) -> None:
    assert mdd_taxa._country_for_location(_location(region)) == country
    assert mdd_taxa.COUNTRIES[country].code == code
    assert mdd_taxa.COUNTRY_BY_CODE[code].name == country
    assert not mdd_taxa._mdd_distribution_has_country(
        country, {"United States", "Australia", "Norway", "Saint Helena", "France"}
    )


def test_subspecies_occurrence_contributes_to_species_distribution() -> None:
    child = _taxon_with_occurrence_record()
    record = cast(Any, child).occurrence_records[0]
    record.location = _location_with_regions("Navassa Island", "Caribbean")
    parent = cast(
        Taxon,
        SimpleNamespace(
            occurrence_records=[],
            children_of_rank=lambda rank: [child] if rank is Rank.subspecies else [],
        ),
    )
    species = mdd_taxa.SpeciesWithSyns(
        mdd_taxa.MDDSpecies(
            2, cast(mdd_taxa.MDDSpeciesRow, {"sciName": "Macrotus_waterhousii"})
        ),
        {},
        [],
    )
    evidence = species.get_distribution_evidence(parent, {"United States"})
    assert [(e.country, e.record) for e in evidence] == [("Navassa Island", "OR:12")]
    assert not species.get_distribution_evidence(parent, {"Navassa Island"})
    cast(Any, child).tags = (
        TaxonTag.RegionalOrigin(
            record.location.region, DistributionOrigin.introduced, SimpleNamespace()
        ),
    )
    assert not species.get_distribution_evidence(parent, set())
    cast(Any, child).tags = ()
    record.is_invalid = lambda: True
    assert not species.get_distribution_evidence(parent, set())


def test_taxon_distribution_evidence_includes_occurrence_records() -> None:
    evidence = mdd_taxa.get_taxon_distribution_evidence(_taxon_with_occurrence_record())

    assert (
        [(item.kind, item.country) for item in evidence]
        == [("OccurrenceRecord", "Venezuela")]
    )
    assert evidence[0].record == "OR:12"
    assert evidence[0].source == "source.pdf"


def test_rejected_occurrence_record_is_not_distribution_evidence() -> None:
    taxon = _taxon_with_occurrence_record()
    record = cast(Any, taxon).occurrence_records[0]
    record.tags = (OccurrenceRecordTag.ValidityAssessment(OccurrenceValidity.rejected),)

    assert mdd_taxa.get_taxon_distribution_evidence(taxon) == []


@pytest.mark.parametrize(
    "tag",
    [
        OccurrenceRecordTag.ValidityAssessment(OccurrenceValidity.rejected),
        OccurrenceRecordTag.ValidityFromSource(OccurrenceValidity.occurrence_dubious),
        OccurrenceRecordTag.ValidityAssessment(OccurrenceValidity.incidental),
    ],
)
def test_status_tag_excludes_occurrence_record_from_distribution(tag: object) -> None:
    taxon = _taxon_with_occurrence_record()
    record = cast(Any, taxon).occurrence_records[0]
    record.tags = (tag,)

    assert mdd_taxa.get_taxon_distribution_evidence(taxon) == []


@pytest.mark.parametrize(
    "tag",
    [
        OccurrenceRecordTag.OriginFromSource(DistributionOrigin.introduced),
        OccurrenceRecordTag.PresenceFromSource(DistributionPresence.vagrant),
    ],
)
def test_nonnative_and_vagrant_records_are_distribution_evidence(tag: object) -> None:
    taxon = _taxon_with_occurrence_record()
    record = cast(Any, taxon).occurrence_records[0]
    record.tags = (tag,)

    assert len(mdd_taxa.get_taxon_distribution_evidence(taxon)) == 1


@pytest.mark.parametrize(
    ("origin", "expected"),
    [
        (DistributionOrigin.introduced, 0),
        (DistributionOrigin.ancient_introduction, 1),
        (DistributionOrigin.possibly_introduced, 1),
    ],
)
def test_regional_origin_controls_occurrence_distribution_evidence(
    origin: DistributionOrigin, expected: int
) -> None:
    taxon = _taxon_with_occurrence_record()
    record = cast(Any, taxon).occurrence_records[0]
    region = record.location.region
    cast(Any, taxon).tags = (
        TaxonTag.RegionalOrigin(region, origin, SimpleNamespace()),
    )

    assert len(mdd_taxa.get_taxon_distribution_evidence(taxon)) == expected


def test_regional_extirpation_excludes_living_taxon() -> None:
    taxon = _taxon_with_occurrence_record()
    record = cast(Any, taxon).occurrence_records[0]
    region = record.location.region
    cast(Any, taxon).tags = (
        TaxonTag.RegionalPresence(
            region, DistributionPresence.extirpated, SimpleNamespace()
        ),
    )

    assert mdd_taxa.get_taxon_distribution_evidence(taxon) == []


def test_regional_extirpation_keeps_globally_extinct_taxon() -> None:
    taxon = _taxon_with_occurrence_record()
    taxon.age = AgeClass.recently_extinct
    record = cast(Any, taxon).occurrence_records[0]
    region = record.location.region
    cast(Any, taxon).tags = (
        TaxonTag.RegionalPresence(
            region, DistributionPresence.extirpated, SimpleNamespace()
        ),
    )

    assert len(mdd_taxa.get_taxon_distribution_evidence(taxon)) == 1


@pytest.mark.parametrize(
    ("taxon_age", "location_age", "expected"),
    [
        (AgeClass.extant, 3_000, 0),
        (AgeClass.extant, 450, 1),
        (AgeClass.extant, 0, 1),
        (AgeClass.recently_extinct, 3_000, 1),
    ],
)
def test_occurrence_distribution_uses_youngest_possible_age(
    taxon_age: AgeClass, location_age: int, expected: int
) -> None:
    taxon = _taxon_with_occurrence_record()
    taxon.age = taxon_age
    record = cast(Any, taxon).occurrence_records[0]
    record.location.min_period = SimpleNamespace(get_min_age=lambda: location_age)

    assert len(mdd_taxa.get_taxon_distribution_evidence(taxon)) == expected


@pytest.mark.parametrize(
    ("regions", "expected"),
    [
        (("Galápagos Islands", "Ecuador", "South America"), "Galápagos Islands"),
        (("Galápagos Province", "Ecuador", "South America"), "Galápagos Islands"),
        (("Christmas Island", "Australia", "Oceania"), "Christmas Island"),
        (("Pitcairn Islands", "Oceania"), "Pitcairn"),
        (("Bolívar", "Venezuela", "South America"), "Venezuela"),
    ],
)
def test_country_for_location_uses_most_specific_mdd_unit(
    regions: tuple[str, ...], expected: str
) -> None:
    assert mdd_taxa._country_for_location(_location_with_regions(*regions)) == expected


@pytest.mark.parametrize(
    ("regions", "mdd_country", "expected"),
    [
        (("Galápagos Islands", "Ecuador"), "Galápagos Islands", []),
        (("Galápagos Province", "Ecuador"), "Galápagos Islands", []),
        (("Ecuador",), "Galápagos Islands", ["Ecuador"]),
        (("Galápagos Province", "Ecuador"), "Ecuador", ["Galápagos Islands"]),
        (("Galápagos Islands", "Ecuador"), "Ecuador", ["Galápagos Islands"]),
        (("Christmas Island", "Australia"), "Christmas Island", []),
        (("Australia",), "Christmas Island", ["Australia"]),
    ],
)
def test_type_locality_country_comparison_keeps_mdd_units_independent(
    monkeypatch: pytest.MonkeyPatch,
    regions: tuple[str, ...],
    mdd_country: str,
    expected: list[str],
) -> None:
    species = mdd_taxa.MDDSpecies(
        2,
        cast(
            mdd_taxa.MDDSpeciesRow,
            {
                "id": "1234",
                "sciName": "Aegialomys_galapagoensis",
                "countryDistribution": mdd_country,
            },
        ),
    )
    syn = {
        "MDD_type_country": "Ecuador",
        "MDD_syn_ID": "1",
        "MDD_original_type_locality": regions[0],
        "MDD_authority_citation": "source.pdf",
        "MDD_root_name": "galapagoensis",
        "MDD_authority_parentheses": "0",
        "MDD_year": "1839",
        "MDD_nomenclature_status": "available",
        "MDD_author": "Waterhouse",
    }
    species_with_syns = mdd_taxa.SpeciesWithSyns(species, {}, [syn])
    name = cast(
        Name,
        SimpleNamespace(
            id=1,
            taxon=SimpleNamespace(age=AgeClass.extant, tags=()),
            type_locality=_location_with_regions(*regions),
            type_tags=(),
            get_absolute_url=lambda: "https://hesperomys.com/n/1",
        ),
    )
    monkeypatch.setattr(mdd_taxa, "_get_hesp_name", lambda syn: name)

    evidence = species_with_syns.get_distribution_evidence(None, {mdd_country})

    assert [item.country for item in evidence] == expected


def test_nomen_novum_inherits_type_locality_for_distribution(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    species = mdd_taxa.MDDSpecies(
        2,
        cast(
            mdd_taxa.MDDSpeciesRow,
            {"id": "1234", "sciName": "Example_species", "countryDistribution": "Peru"},
        ),
    )
    syn = {
        "MDD_type_country": "Peru",
        "MDD_syn_ID": "1",
        "MDD_original_type_locality": "Ecuador",
        "MDD_authority_citation": "source.pdf",
        "MDD_root_name": "replacement",
        "MDD_authority_parentheses": "0",
        "MDD_year": "1900",
        "MDD_nomenclature_status": "available",
        "MDD_author": "Author",
    }
    species_with_syns = mdd_taxa.SpeciesWithSyns(species, {}, [syn])
    replaced_name = cast(
        Name,
        SimpleNamespace(
            id=2,
            taxon=SimpleNamespace(age=AgeClass.extant, tags=()),
            type_locality=_location("Ecuador"),
            type_tags=(),
        ),
    )
    replacement_name = cast(
        Name,
        SimpleNamespace(
            id=1,
            type_locality=None,
            get_tag_target=lambda tag: (
                replaced_name if tag is NameTag.NomenNovumFor else None
            ),
            get_absolute_url=lambda: "https://hesperomys.com/n/1",
        ),
    )
    monkeypatch.setattr(mdd_taxa, "_get_hesp_name", lambda syn: replacement_name)

    evidence = species_with_syns.get_distribution_evidence(None, {"Peru"})

    assert [item.country for item in evidence] == ["Ecuador"]
    assert evidence[0].record == "N:1 / MDD synonym:1"


@pytest.mark.parametrize("hesp_has_name", [False, True])
def test_mdd_synonym_country_alone_is_not_hesp_distribution_evidence(
    monkeypatch: pytest.MonkeyPatch, *, hesp_has_name: bool
) -> None:
    species = mdd_taxa.MDDSpecies(
        2, cast(mdd_taxa.MDDSpeciesRow, {"id": "1234", "sciName": "Example_species"})
    )
    species_with_syns = mdd_taxa.SpeciesWithSyns(
        species, {}, [{"MDD_type_country": "Ecuador"}]
    )
    name = SimpleNamespace(id=1, type_locality=None, get_tag_target=lambda tag: None)
    monkeypatch.setattr(
        mdd_taxa, "_get_hesp_name", lambda syn: name if hesp_has_name else None
    )

    assert species_with_syns.get_distribution_evidence(None, set()) == []


def test_nomen_novum_inherits_type_locality_validity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    replaced_name = cast(
        Name,
        SimpleNamespace(
            id=2,
            taxon=SimpleNamespace(age=AgeClass.extant, tags=()),
            type_locality=_location("Ecuador"),
            type_tags=(TypeTag.TypeLocalityValidity(OccurrenceValidity.incidental),),
        ),
    )
    replacement_name = cast(
        Name,
        SimpleNamespace(
            id=1,
            type_locality=None,
            get_tag_target=lambda tag: (
                replaced_name if tag is NameTag.NomenNovumFor else None
            ),
            get_absolute_url=lambda: "https://hesperomys.com/n/1",
        ),
    )
    species = mdd_taxa.MDDSpecies(
        2,
        cast(
            mdd_taxa.MDDSpeciesRow,
            {"id": "1234", "sciName": "Example_species", "countryDistribution": "Peru"},
        ),
    )
    species_with_syns = mdd_taxa.SpeciesWithSyns(
        species,
        {},
        [{
            "MDD_type_country": "Ecuador",
            "MDD_syn_ID": "1",
            "MDD_original_type_locality": "Ecuador",
            "MDD_authority_citation": "source.pdf",
            "MDD_root_name": "replacement",
            "MDD_authority_parentheses": "0",
            "MDD_year": "1900",
            "MDD_nomenclature_status": "available",
            "MDD_author": "Author",
        }],
    )
    monkeypatch.setattr(mdd_taxa, "_get_hesp_name", lambda syn: replacement_name)

    assert species_with_syns.get_distribution_evidence(None, {"Peru"}) == []


def test_nomen_novum_type_locality_resolution_is_cycle_safe() -> None:
    first = SimpleNamespace(id=1, type_locality=None)
    second = SimpleNamespace(id=2, type_locality=None)
    first.get_tag_target = lambda tag: second
    second.get_tag_target = lambda tag: first
    first_name = cast(Name, first)

    assert mdd_taxa._get_name_with_type_locality(first_name) is first_name


@pytest.mark.parametrize(
    ("age", "tags", "period_name", "youngest_age", "expected"),
    [
        (AgeClass.extant, (), None, None, 1),
        (AgeClass.extant, (), "Recent", 0, 1),
        (AgeClass.extant, (), "Quaternary", 0, 0),
        (AgeClass.extant, (), "Pleistocene", 11_700, 0),
        (AgeClass.fossil, (), None, None, 0),
        (
            AgeClass.extant,
            (TypeTag.TypeLocalityValidity(OccurrenceValidity.occurrence_dubious),),
            None,
            None,
            0,
        ),
        (AgeClass.recently_extinct, (), None, None, 1),
    ],
)
def test_name_type_locality_distribution_evidence(
    age: AgeClass,
    tags: tuple[object, ...],
    period_name: str | None,
    youngest_age: int | None,
    expected: int,
) -> None:
    period = (
        None
        if period_name is None
        else SimpleNamespace(name=period_name, min_age=youngest_age)
    )
    location = SimpleNamespace(min_age=None, min_period=period, max_period=period)
    name = SimpleNamespace(
        taxon=SimpleNamespace(age=age, tags=()), type_locality=location, type_tags=tags
    )

    assert mdd_taxa._name_type_locality_is_distribution_evidence(
        cast(Name, name)
    ) is bool(expected)


def test_name_extirpation_uses_species_age() -> None:
    location = _location("Japan")
    species = SimpleNamespace(
        age=AgeClass.extant,
        tags=(
            TaxonTag.RegionalPresence(
                location.region, DistributionPresence.extirpated, SimpleNamespace()
            ),
        ),
    )
    subspecies = SimpleNamespace(
        age=AgeClass.recently_extinct, tags=(), parent_of_rank=lambda rank: species
    )
    name = SimpleNamespace(taxon=subspecies, type_locality=location, type_tags=())

    assert not mdd_taxa._name_type_locality_is_distribution_evidence(cast(Name, name))


@pytest.mark.parametrize(
    ("origin", "expected"),
    [
        (DistributionOrigin.introduced, 0),
        (DistributionOrigin.ancient_introduction, 1),
        (DistributionOrigin.possibly_introduced, 1),
    ],
)
def test_regional_origin_controls_type_locality_distribution_evidence(
    origin: DistributionOrigin, expected: int
) -> None:
    location = _location("Venezuela")
    taxon = SimpleNamespace(
        age=AgeClass.extant,
        tags=(TaxonTag.RegionalOrigin(location.region, origin, SimpleNamespace()),),
    )
    name = SimpleNamespace(taxon=taxon, type_locality=location, type_tags=())

    assert mdd_taxa._name_type_locality_is_distribution_evidence(
        cast(Name, name)
    ) is bool(expected)


def test_distribution_lists_are_sorted_with_uncertain_countries_last() -> None:
    species = mdd_taxa.MDDSpecies(
        2,
        cast(
            mdd_taxa.MDDSpeciesRow,
            {
                "id": "1234",
                "sciName": "Example_species",
                "subregionDistribution": "Wyoming|Alabama|California",
                "countryDistribution": "Venezuela|Argentina?|Brazil|Bolivia?",
                "continentDistribution": "South America|Africa|Asia",
                "biogeographicRealm": "Neotropic|Afrotropic|Nearctic",
            },
        ),
    )

    issues = {
        issue.mdd_column: issue.suggested_change
        for issue in species.lint_distribution_order()
    }

    assert issues == {
        "subregionDistribution": "Alabama|California|Wyoming",
        "countryDistribution": "Brazil|Venezuela|Argentina?|Bolivia?",
        "continentDistribution": "Africa|Asia|South America",
        "biogeographicRealm": "Afrotropic|Nearctic|Neotropic",
    }


def test_subregions_within_geographic_range_are_sorted() -> None:
    species = mdd_taxa.MDDSpecies(
        2,
        cast(
            mdd_taxa.MDDSpeciesRow,
            {
                "id": "1234",
                "sciName": "Example_species",
                "subregionDistribution": (
                    "USA(KY,AL,MS,MD,FL,GA,WV,IL,AR,VA,LA,NC,IN,SC,MO,OK,TN)"
                ),
            },
        ),
    )

    issues = list(species.lint_distribution_order())

    assert len(issues) == 1
    assert issues[0].mdd_column == "subregionDistribution"
    assert issues[0].suggested_change == (
        "USA(AL,AR,FL,GA,IL,IN,KY,LA,MD,MO,MS,NC,OK,SC,TN,VA,WV)"
    )


def test_uncertain_subregions_are_sorted_last() -> None:
    assert mdd_taxa._sort_subregions("USA(MS?,AL,KY?)?") == "USA(AL,KY?,MS?)?"


@pytest.mark.parametrize(
    ("column", "value", "expected"),
    [
        (
            "taxonomyNotes",
            "split from A.  source;  recently described",
            "split from A. source; recently described",
        ),
        (
            "distributionNotes",
            "Known from the north.   Also recorded in the south.",
            "Known from the north. Also recorded in the south.",
        ),
        ("typeLocality", "East of  Lake Example", "East of Lake Example"),
        ("taxonomyNotesCitation", "Example  2026. Title.", "Example 2026. Title."),
        ("taxonomyNotes", "  split from Example_species", "split from Example_species"),
        ("distributionNotes", "Known only from here.  ", "Known only from here."),
        ("taxonomyNotesCitation", "  Example  2026. Title.  ", "Example 2026. Title."),
    ],
)
def test_repeated_spaces_in_free_form_text_are_fixable(
    column: str, value: str, expected: str
) -> None:
    species = mdd_taxa.MDDSpecies(
        2,
        cast(
            mdd_taxa.MDDSpeciesRow,
            {"id": "1234", "sciName": "Example_species", column: value},
        ),
    )

    issues = list(species.lint_repeated_spaces())

    assert len(issues) == 1
    assert issues[0].mdd_column == column
    assert issues[0].suggested_change == expected


def test_repeated_spaces_outside_free_form_text_are_not_changed() -> None:
    species = mdd_taxa.MDDSpecies(
        2,
        cast(
            mdd_taxa.MDDSpeciesRow,
            {
                "id": "1234",
                "sciName": "Example_species",
                "countryDistribution": "United  States",
            },
        ),
    )

    assert list(species.lint_repeated_spaces()) == []


@pytest.mark.parametrize(
    ("taxonomy_notes", "citation", "expects_issue"),
    [
        ("split from Example_species", "", True),
        ("split from Example_species", "NA", True),
        ("split from Example_species", "Example 2026. Revision.", False),
        ("recently extinct species", "", False),
        ("Recently Extinct Species", "NA", False),
        ("", "", False),
        ("NA", "", False),
    ],
)
def test_taxonomy_notes_require_citations_except_recently_extinct(
    taxonomy_notes: str, citation: str, expects_issue: bool  # noqa: FBT001
) -> None:
    species = mdd_taxa.MDDSpecies(
        2,
        cast(
            mdd_taxa.MDDSpeciesRow,
            {
                "id": "1234",
                "sciName": "Example_species",
                "taxonomyNotes": taxonomy_notes,
                "taxonomyNotesCitation": citation,
            },
        ),
    )

    issues = list(species.lint_taxonomy_note_citation())

    assert bool(issues) is expects_issue
    if issues:
        assert issues[0].mdd_column == "taxonomyNotesCitation"
        assert issues[0].suggested_change is None


def test_duplicate_citation_parts_are_removed_without_reordering() -> None:
    assert mdd_taxa._deduplicate_citation_parts(
        ["First citation", "Second citation", "First citation"]
    ) == ["First citation", "Second citation"]


@pytest.mark.parametrize("taxonomy_notes", ["", "NA"])
def test_new_since_msw3_requires_taxonomy_notes(taxonomy_notes: str) -> None:
    species = mdd_taxa.MDDSpecies(
        2,
        cast(
            mdd_taxa.MDDSpeciesRow,
            {
                "id": "1234",
                "sciName": "Example_species",
                "taxonomyNotes": taxonomy_notes,
                "MSW3_sciName": "NA",
                "diffSinceMSW3": "1",
            },
        ),
    )

    issues = list(species.lint_msw3_taxonomy_notes())

    assert len(issues) == 1
    assert issues[0].mdd_column == "taxonomyNotes"
    assert issues[0].suggested_change is None
    assert "not recognized at species rank in MSW3" in issues[0].description


def test_unmatched_msw3_species_requires_taxonomy_notes() -> None:
    species = mdd_taxa.MDDSpecies(
        2,
        cast(
            mdd_taxa.MDDSpeciesRow,
            {
                "id": "1234",
                "sciName": "Example_species",
                "taxonomyNotes": "NA",
                "MSW3_matchtype": "unmatched",
                "MSW3_sciName": "NA",
                "diffSinceMSW3": "0",
            },
        ),
    )

    issues = list(species.lint_msw3_taxonomy_notes())

    assert len(issues) == 1
    assert issues[0].mdd_column == "taxonomyNotes"
    assert "not recognized at species rank in MSW3" in issues[0].description


def test_changed_name_since_msw3_requires_taxonomy_notes() -> None:
    species = mdd_taxa.MDDSpecies(
        2,
        cast(
            mdd_taxa.MDDSpeciesRow,
            {
                "id": "1234",
                "sciName": "Example_emended",
                "taxonomyNotes": "NA",
                "MSW3_sciName": "Example_original",
                "diffSinceMSW3": "0",
            },
        ),
    )

    issues = list(species.lint_msw3_taxonomy_notes())

    assert len(issues) == 1
    assert "Example_original" in issues[0].description


@pytest.mark.parametrize(
    ("sci_name", "msw3_sci_name", "diff_since_msw3", "taxonomy_notes"),
    [
        ("Example_species", "Example_species", "0", "NA"),
        ("Example_species", "Example_original", "0", "spelling corrected"),
        ("Example_species", "NA", "1", "recently described"),
    ],
)
def test_msw3_taxonomy_note_requirement_is_satisfied(
    sci_name: str, msw3_sci_name: str, diff_since_msw3: str, taxonomy_notes: str
) -> None:
    species = mdd_taxa.MDDSpecies(
        2,
        cast(
            mdd_taxa.MDDSpeciesRow,
            {
                "id": "1234",
                "sciName": sci_name,
                "taxonomyNotes": taxonomy_notes,
                "MSW3_sciName": msw3_sci_name,
                "diffSinceMSW3": diff_since_msw3,
            },
        ),
    )

    assert list(species.lint_msw3_taxonomy_notes()) == []


def test_msw3_source_check_fixes_wrong_name_when_current_name_is_in_msw3() -> None:
    species = mdd_taxa.MDDSpecies(
        2,
        cast(
            mdd_taxa.MDDSpeciesRow,
            {
                "id": "1001254",
                "sciName": "Erethizon_dorsatum",
                "MSW3_sciName": "Erethizon_dorsata",
                "MSW3_matchtype": "manual",
            },
        ),
    )

    issues = {
        issue.mdd_column: issue
        for issue in mdd_taxa.lint_msw3_classification(
            [species], {"Erethizon_dorsatum"}
        )
    }

    assert issues["MSW3_sciName"].suggested_change == "Erethizon_dorsatum"
    assert "MSW3_matchtype" not in issues


def test_msw3_source_check_establishes_new_exact_match() -> None:
    species = mdd_taxa.MDDSpecies(
        2,
        cast(
            mdd_taxa.MDDSpeciesRow,
            {
                "id": "1234",
                "sciName": "Exact_species",
                "MSW3_sciName": "NA",
                "MSW3_matchtype": "unmatched",
            },
        ),
    )

    issues = {
        issue.mdd_column: issue
        for issue in mdd_taxa.lint_msw3_classification([species], {"Exact_species"})
    }

    assert issues["MSW3_sciName"].suggested_change == "Exact_species"
    assert issues["MSW3_matchtype"].suggested_change == "sciname match"


def test_unmatched_msw3_species_is_marked_new_since_msw3() -> None:
    species = mdd_taxa.MDDSpecies(
        2,
        cast(
            mdd_taxa.MDDSpeciesRow,
            {
                "id": "1234",
                "sciName": "Current_species",
                "MSW3_sciName": "NA",
                "MSW3_matchtype": "unmatched",
                "diffSinceMSW3": "0",
            },
        ),
    )

    issues = {
        issue.mdd_column: issue
        for issue in mdd_taxa.lint_msw3_classification([species], {"Other_species"})
    }

    assert issues["diffSinceMSW3"].suggested_change == "1"
    assert "no species-level MSW3 counterpart" in issues["diffSinceMSW3"].description


def _msw3_entry(
    name: str, root_name: str, *, mdd_id: str, mapped_name_is_base_name: bool = False
) -> object:
    mapped_name = SimpleNamespace(root_name=root_name)
    base_name = mapped_name if mapped_name_is_base_name else object()
    species_taxon = SimpleNamespace(base_name=base_name, tags=(TaxonTag.MDD(mdd_id),))
    mapped_name.taxon = SimpleNamespace(parent_of_rank=lambda rank: species_taxon)
    return SimpleNamespace(name=name, mapped_name=mapped_name)


def test_included_msw3_species_must_be_named_in_taxonomy_notes() -> None:
    species = mdd_taxa.MDDSpecies(
        2,
        cast(
            mdd_taxa.MDDSpeciesRow,
            {
                "id": "1234",
                "sciName": "Current_species",
                "taxonomyNotes": "discusses a different change",
                "MSW3_sciName": "Current_species",
            },
        ),
    )
    entry = _msw3_entry("Former included", "included", mdd_id="1234")

    issues = list(
        mdd_taxa.lint_msw3_included_species_comments([species], cast(Any, [entry]))
    )

    assert len(issues) == 1
    assert issues[0].mdd_column == "taxonomyNotes"
    assert "Former_included" in issues[0].description
    assert "'included'" in issues[0].description


@pytest.mark.parametrize("mention", ["included", "_included_", "_Former included_"])
def test_included_msw3_species_comment_accepts_mapped_root_name(mention: str) -> None:
    species = mdd_taxa.MDDSpecies(
        2,
        cast(
            mdd_taxa.MDDSpeciesRow,
            {
                "id": "1234",
                "sciName": "Current_species",
                "taxonomyNotes": f"includes {mention} as a synonym",
                "MSW3_sciName": "Current_species",
            },
        ),
    )
    entry = _msw3_entry("Former included", "included", mdd_id="1234")

    assert (
        list(
            mdd_taxa.lint_msw3_included_species_comments([species], cast(Any, [entry]))
        )
        == []
    )


def test_included_msw3_species_comment_requires_whole_epithet() -> None:
    species = _species(2, "Mus_minutoides", "1234")
    species.row["taxonomyNotes"] = "Includes _orangiaensis_."
    entry = _msw3_entry("Mus orangiae", "orangiae", mdd_id="1234")

    issues = list(
        mdd_taxa.lint_msw3_included_species_comments([species], cast(Any, [entry]))
    )

    assert len(issues) == 1
    assert "Mus_orangiae" in issues[0].description


def test_current_base_name_does_not_require_inclusion_note() -> None:
    species = mdd_taxa.MDDSpecies(
        2,
        cast(
            mdd_taxa.MDDSpeciesRow,
            {
                "id": "1234",
                "sciName": "Current_species",
                "taxonomyNotes": "moved from Former to Current",
                "MSW3_sciName": "Other_species",
            },
        ),
    )
    entry = _msw3_entry(
        "Former species", "species", mdd_id="1234", mapped_name_is_base_name=True
    )

    assert (
        list(
            mdd_taxa.lint_msw3_included_species_comments([species], cast(Any, [entry]))
        )
        == []
    )


def test_current_epithet_does_not_require_inclusion_note() -> None:
    species = mdd_taxa.MDDSpecies(
        2,
        cast(
            mdd_taxa.MDDSpeciesRow,
            {
                "id": "1234",
                "sciName": "Current_species",
                "specificEpithet": "species",
                "taxonomyNotes": "moved from Former to Current",
                "MSW3_sciName": "Other_species",
            },
        ),
    )
    entry = _msw3_entry("Former species", "species", mdd_id="1234")

    assert (
        list(
            mdd_taxa.lint_msw3_included_species_comments([species], cast(Any, [entry]))
        )
        == []
    )


def test_msw3_source_check_accepts_valid_manual_mapping() -> None:
    species = mdd_taxa.MDDSpecies(
        2,
        cast(
            mdd_taxa.MDDSpeciesRow,
            {
                "id": "1234",
                "sciName": "Current_species",
                "MSW3_sciName": "Former_species",
                "MSW3_matchtype": "manual",
            },
        ),
    )

    assert (
        list(
            mdd_taxa.lint_msw3_classification(
                [species], {"Former_species", "Other_species"}
            )
        )
        == []
    )


def test_msw3_source_check_preserves_historical_direct_match_provenance() -> None:
    species = mdd_taxa.MDDSpecies(
        2,
        cast(
            mdd_taxa.MDDSpeciesRow,
            {
                "id": "1234",
                "sciName": "Current_species",
                "MSW3_sciName": "Former_species",
                "MSW3_matchtype": "sciname match",
            },
        ),
    )

    assert (
        list(
            mdd_taxa.lint_msw3_classification(
                [species], {"Former_species", "Other_species"}
            )
        )
        == []
    )


def test_msw3_source_check_flags_name_absent_from_msw3() -> None:
    species = mdd_taxa.MDDSpecies(
        2,
        cast(
            mdd_taxa.MDDSpeciesRow,
            {
                "id": "1234",
                "sciName": "Current_species",
                "MSW3_sciName": "Misspelled_species",
                "MSW3_matchtype": "manual",
            },
        ),
    )

    issues = list(mdd_taxa.lint_msw3_classification([species], {"Actual_species"}))

    assert len(issues) == 1
    assert issues[0].mdd_column == "MSW3_sciName"
    assert issues[0].suggested_change is None
    assert "not found" in issues[0].description


@pytest.mark.parametrize(
    ("msw3_name", "match_type", "description_fragment"),
    [
        ("Former_species", "unmatched", "name is recorded"),
        ("NA", "manual", "no scientific name is recorded"),
    ],
)
def test_msw3_source_check_flags_inconsistent_match_type(
    msw3_name: str, match_type: str, description_fragment: str
) -> None:
    species = mdd_taxa.MDDSpecies(
        2,
        cast(
            mdd_taxa.MDDSpeciesRow,
            {
                "id": "1234",
                "sciName": "Current_species",
                "MSW3_sciName": msw3_name,
                "MSW3_matchtype": match_type,
            },
        ),
    )

    issues = list(mdd_taxa.lint_msw3_classification([species], {"Former_species"}))

    assert len(issues) == 1
    assert issues[0].mdd_column == "MSW3_matchtype"
    assert issues[0].suggested_change is None
    assert description_fragment in issues[0].description


def test_mixed_region_codes_preserve_islands(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(mdd_taxa, "USE_ISO_3166", True)
    species = mdd_taxa.MDDSpecies(
        2,
        cast(
            mdd_taxa.MDDSpeciesRow,
            {
                "id": "1234",
                "sciName": "Example_species",
                "countryDistribution": (
                    "ACI|Ascension|NO-21|Tristan da Cunha|UM-79|Navassa Island?"
                ),
            },
        ),
    )
    issues = [
        issue
        for issue in species.lint_distribution_standalone()
        if issue.mdd_column == "countryDistribution"
    ]
    assert (
        [issue.suggested_change for issue in issues]
        == ["AC|ACI|NO-21|TA|UM-79|UM-76?"]
    )
    assert mdd_taxa._mdd_distribution_has_country(
        "Wake Island", species.get_countries()
    )


def test_iso_country_conversion_sorts_uncertain_countries_last(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(mdd_taxa, "USE_ISO_3166", True)
    species = mdd_taxa.MDDSpecies(
        2,
        cast(
            mdd_taxa.MDDSpeciesRow,
            {
                "id": "1234",
                "sciName": "Example_species",
                "countryDistribution": "Venezuela|Argentina?|Brazil",
            },
        ),
    )

    issues = [
        issue
        for issue in species.lint_distribution_standalone()
        if issue.description.startswith("convert to ISO")
    ]

    assert [issue.suggested_change for issue in issues] == ["BR|VE|AR?"]


def test_missing_country_warns_in_sync_and_appears_in_report(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    taxon = _taxon_with_occurrence_record()
    species = mdd_taxa.MDDSpecies(
        2,
        cast(
            mdd_taxa.MDDSpeciesRow,
            {
                "id": "1234",
                "sciName": "Echimys_chrysurus",
                "countryDistribution": "Guyana",
            },
        ),
    )
    species_with_syns = mdd_taxa.SpeciesWithSyns(species, {}, [])
    monkeypatch.setattr(mdd_taxa.SpeciesWithSyns, "get_hesp_taxon", lambda self: taxon)
    output_path = tmp_path / "distribution_problems.csv"

    monkeypatch.setattr(mdd_taxa.SpeciesWithSyns, "get_expected_row", lambda self: {})
    (issue,) = species_with_syns.compare_against_expected()
    assert issue.mdd_column == "countryDistribution"
    assert "missing country Venezuela" in issue.description
    assert "source.pdf" in issue.description
    assert issue.suggested_change is None

    problems = mdd_taxa.write_distribution_problems(output_path, [species_with_syns])

    assert len(problems) == 1
    with output_path.open() as file:
        rows = list(csv.DictReader(file))
    assert len(rows) == 1
    assert rows[0]["species"] == "Echimys_chrysurus"
    assert rows[0]["missing_country"] == "Venezuela"
    assert rows[0]["suggested_country_distribution"] == "Guyana|Venezuela"
    assert rows[0]["evidence_count"] == "1"
    assert rows[0]["evidence_types"] == "OccurrenceRecord"


def test_missing_us_state_groups_type_and_subspecies_evidence(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    child = _taxon_with_occurrence_record()
    record = cast(Any, child).occurrence_records[0]
    record.location = _location_with_regions("Harney County", "Oregon", "United States")
    parent = SimpleNamespace(
        id=14,
        occurrence_records=[],
        children_of_rank=lambda rank: [child] if rank is Rank.subspecies else [],
    )
    name = SimpleNamespace(
        id=42,
        taxon=child,
        type_locality=_location_with_regions("Oregon", "United States"),
        type_tags=(),
        get_absolute_url=lambda: "https://hesperomys.com/n/42",
    )
    monkeypatch.setattr(mdd_taxa, "_get_hesp_name", lambda syn: name)
    monkeypatch.setattr(mdd_taxa.SpeciesWithSyns, "get_hesp_taxon", lambda self: parent)
    monkeypatch.setattr(mdd_taxa.SpeciesWithSyns, "get_expected_row", lambda self: {})
    monkeypatch.setattr(
        mdd_taxa.SpeciesWithSyns, "stringify_syn", lambda self, syn: "example"
    )
    species = mdd_taxa.MDDSpecies(
        2,
        cast(
            mdd_taxa.MDDSpeciesRow,
            {
                "id": "1234",
                "sciName": "Example_species",
                "countryDistribution": "United States",
                "subregionDistribution": "Australia(WA)|USA(CA,WA,AZ?)",
            },
        ),
    )
    matched = mdd_taxa.SpeciesWithSyns(species, {}, [{"MDD_syn_ID": "99"}])
    (issue,) = matched.compare_against_expected()
    assert issue.mdd_column == "subregionDistribution"
    assert "missing US state OR" in issue.description
    assert "source.pdf" in issue.description
    assert issue.suggested_change is None
    output_path = tmp_path / "problems.csv"
    mdd_taxa.write_distribution_problems(output_path, [matched])
    with output_path.open() as f:
        (row,) = csv.DictReader(f)
    assert row["missing_country"] == row["suggested_country_distribution"] == ""
    assert row["missing_us_state"] == "OR"
    assert row["mdd_subregion_distribution"] == "Australia(WA)|USA(CA,WA,AZ?)"
    assert row["suggested_subregion_distribution"] == "Australia(WA)|USA(CA,OR,WA,AZ?)"
    assert row["evidence_records"] == "OR:12|N:42 / MDD synonym:99"

    # A missing country and a missing state are independent problems.
    species.row["countryDistribution"] = "Australia"
    species.row["subregionDistribution"] = "Australia(WA)"
    country, state = matched.get_distribution_problems()
    assert country.suggested_country_distribution == "Australia|United States"
    assert state.suggested_subregion_distribution == "Australia(WA)|USA(OR)"


@pytest.mark.parametrize(
    ("regions", "subregions", "expected"),
    [
        (("Georgia (United States)", "United States"), "NA", "USA(GA)"),
        (("District of Columbia", "United States"), "", "USA(DC)"),
        (("Washington", "United States"), "Australia(WA)", "Australia(WA)|USA(WA)"),
        (("Oregon", "United States"), "United States(CA, OR?)", None),
        (("Oregon", "United States"), "USA(OR)?", None),
        (("Oregon", "United States"), "United States(WA)?", "United States(OR,WA)?"),
        (("United States",), "", None),
        (("Georgia",), "", None),
        (("Midway Atoll", "United States"), "", None),
    ],
)
def test_us_state_coverage(
    monkeypatch: pytest.MonkeyPatch,
    regions: tuple[str, ...],
    subregions: str,
    expected: str | None,
) -> None:
    taxon = _taxon_with_occurrence_record()
    cast(Any, taxon).occurrence_records[0].location = _location_with_regions(*regions)
    monkeypatch.setattr(mdd_taxa.SpeciesWithSyns, "get_hesp_taxon", lambda self: taxon)
    species = mdd_taxa.MDDSpecies(
        2,
        cast(
            mdd_taxa.MDDSpeciesRow,
            {
                "id": "1234",
                "sciName": "Example_species",
                "countryDistribution": "Georgia|Midway Atoll|United States",
                "subregionDistribution": subregions,
            },
        ),
    )
    matched = mdd_taxa.SpeciesWithSyns(species, {}, [])
    assert [
        p.suggested_subregion_distribution for p in matched.distribution_problems
    ] == ([] if expected is None else [expected])


@pytest.mark.parametrize("country_distribution", ["Domesticated", "NA"])
def test_distribution_problems_ignore_non_country_sentinels(
    country_distribution: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    species = mdd_taxa.MDDSpecies(
        2,
        cast(
            mdd_taxa.MDDSpeciesRow,
            {
                "id": "1234",
                "sciName": "Homo_sapiens",
                "countryDistribution": country_distribution,
            },
        ),
    )
    species_with_syns = mdd_taxa.SpeciesWithSyns(species, {}, [])
    monkeypatch.setattr(
        mdd_taxa.SpeciesWithSyns,
        "get_hesp_taxon",
        lambda self: _taxon_with_occurrence_record(),
    )

    assert species_with_syns.get_distribution_problems() == []


def test_parse_changefile_with_comments_and_manual_review(tmp_path: Path) -> None:
    path = tmp_path / "changes.jsonl"
    path.write_text(
        '{"taxon_id": 1234, "column": "taxonomyNotes", "old_text": "old", '
        '"action": "replace", '
        '"new_text": "new, text", "comment": "Fix typo #1"}\n'
        '{"taxon_id": "5678", "column": "distributionNotes", '
        '"old_text": "unclear", "action": "manual_review", '
        '"comment": "The intended wording is unclear"}\n',
        encoding="utf-8"
    )

    entries = mdd_taxa.parse_changefile(path)

    assert entries == [
        mdd_taxa.ChangefileEntry(
            1, "1234", "taxonomyNotes", "old", "new, text", "Fix typo #1"
        ),
        mdd_taxa.ChangefileEntry(
            2,
            "5678",
            "distributionNotes",
            "unclear",
            None,
            "The intended wording is unclear",
        ),
    ]


def test_parse_changefile_rejects_duplicate_target(tmp_path: Path) -> None:
    path = tmp_path / "changes.jsonl"
    path.write_text(
        '{"taxon_id": 1234, "column": "taxonomyNotes", "old_text": "old", '
        '"action": "replace", '
        '"new_text": "first"}\n'
        '{"taxon_id": 1234, "column": "taxonomyNotes", "old_text": "old", '
        '"action": "replace", '
        '"new_text": "second"}\n',
        encoding="utf-8"
    )

    with pytest.raises(ValueError, match="duplicate change"):
        mdd_taxa.parse_changefile(path)


def test_parse_changefile_requires_old_text(tmp_path: Path) -> None:
    path = tmp_path / "changes.jsonl"
    path.write_text(
        '{"taxon_id": 1234, "column": "taxonomyNotes", "action": "replace", '
        '"new_text": "new"}\n',
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match="missing required fields: old_text"):
        mdd_taxa.parse_changefile(path)


def test_parse_changefile_rejects_new_text_for_manual_review(tmp_path: Path) -> None:
    path = tmp_path / "changes.jsonl"
    path.write_text(
        '{"taxon_id": 1234, "column": "taxonomyNotes", '
        '"old_text": "old", "action": "manual_review", '
        '"new_text": "ambiguous"}\n',
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match="must not include new_text"):
        mdd_taxa.parse_changefile(path)


def test_apply_changefile_shows_comment_and_applies_confirmed_change(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    species = [
        mdd_taxa.MDDSpecies(
            7,
            cast(
                mdd_taxa.MDDSpeciesRow,
                {
                    "id": "1234",
                    "sciName": "Example_species",
                    "taxonomyNotes": "old text",
                    "distributionNotes": "unclear text",
                },
            ),
        )
    ]
    entries = [
        mdd_taxa.ChangefileEntry(
            1, "1234", "taxonomyNotes", "old text", "new text", "Correct a typo"
        ),
        mdd_taxa.ChangefileEntry(
            2,
            "1234",
            "distributionNotes",
            "unclear text",
            None,
            "Check the cited source before editing",
        ),
    ]
    choices = iter(["apply", "enter new text"])
    monkeypatch.setattr(
        getinput, "choose_one_by_name", lambda *args, **kwargs: next(choices)
    )
    monkeypatch.setattr(
        getinput, "get_line", lambda *args, **kwargs: "reviewed distribution text"
    )
    diffs: list[tuple[str, str]] = []
    monkeypatch.setattr(
        getinput, "diff_strings", lambda old, new: diffs.append((old, new))
    )
    updated_batches: list[list[object]] = []
    worksheet = SimpleNamespace(
        update_cells=lambda cells: updated_batches.append(list(cells))
    )

    updates = mdd_taxa.apply_changefile(
        entries,
        species,
        ["id", "sciName", "taxonomyNotes", "distributionNotes"],
        worksheet,
        dry_run=False,
    )

    assert len(updates) == 2
    assert (updates[0].row, updates[0].col, updates[0].value) == (7, 3, "new text")
    assert (
        (updates[1].row, updates[1].col, updates[1].value)
        == (7, 4, "reviewed distribution text")
    )
    assert updated_batches == [[updates[0]], [updates[1]]]
    assert diffs == [("old text", "new text")]
    output = capsys.readouterr().out
    assert "Comment:\nCorrect a typo" in output
    assert "Old text:\nold text" in output
    assert "New text:\nnew text" in output
    assert "Check the cited source before editing" in output
    assert "[manual review required; no suggested replacement]" in output
    assert "Character diff (^ replace, - delete, + insert):" in output
    assert "2 changes applied (1 manually edited), 0 skipped" in output


def test_apply_changefile_allows_editing_a_suggestion(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    species = [
        mdd_taxa.MDDSpecies(
            7,
            cast(
                mdd_taxa.MDDSpeciesRow,
                {
                    "id": "1234",
                    "sciName": "Example_species",
                    "taxonomyNotes": "old text",
                },
            ),
        )
    ]
    monkeypatch.setattr(getinput, "choose_one_by_name", lambda *args, **kwargs: "edit")

    def edit_suggestion(*args: object, **kwargs: object) -> str:
        assert kwargs["default"] == "suggested text"
        return "suggested text plus another correction"

    monkeypatch.setattr(getinput, "get_line", edit_suggestion)
    updated_batches: list[list[object]] = []
    worksheet = SimpleNamespace(
        update_cells=lambda cells: updated_batches.append(list(cells))
    )

    updates = mdd_taxa.apply_changefile(
        [
            mdd_taxa.ChangefileEntry(
                1, "1234", "taxonomyNotes", "old text", "suggested text"
            )
        ],
        species,
        ["id", "sciName", "taxonomyNotes"],
        worksheet,
        dry_run=False,
    )

    assert len(updates) == 1
    assert updates[0].value == "suggested text plus another correction"
    assert updated_batches == [updates]


def test_apply_changefile_writes_each_change_before_next_prompt(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    species = [
        mdd_taxa.MDDSpecies(
            7,
            cast(
                mdd_taxa.MDDSpeciesRow,
                {
                    "id": "1234",
                    "sciName": "Example_species",
                    "taxonomyNotes": "old taxonomy text",
                    "distributionNotes": "old distribution text",
                },
            ),
        )
    ]
    updated_batches: list[list[object]] = []
    worksheet = SimpleNamespace(
        update_cells=lambda cells: updated_batches.append(list(cells))
    )
    prompt_count = 0

    def choose_change(*args: object, **kwargs: object) -> str:
        nonlocal prompt_count
        prompt_count += 1
        if prompt_count == 1:
            return "apply"
        assert len(updated_batches) == 1
        first_cell = updated_batches[0][0]
        assert isinstance(first_cell, gspread.cell.Cell)
        assert first_cell.value == "new taxonomy text"
        raise KeyboardInterrupt

    monkeypatch.setattr(getinput, "choose_one_by_name", choose_change)

    with pytest.raises(KeyboardInterrupt):
        mdd_taxa.apply_changefile(
            [
                mdd_taxa.ChangefileEntry(
                    1, "1234", "taxonomyNotes", "old taxonomy text", "new taxonomy text"
                ),
                mdd_taxa.ChangefileEntry(
                    2,
                    "1234",
                    "distributionNotes",
                    "old distribution text",
                    "new distribution text",
                ),
            ],
            species,
            ["id", "sciName", "taxonomyNotes", "distributionNotes"],
            worksheet,
            dry_run=False,
        )

    assert len(updated_batches) == 1


def test_apply_changefile_requires_manual_edit_for_stale_suggestion(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    species = [
        mdd_taxa.MDDSpecies(
            7,
            cast(
                mdd_taxa.MDDSpeciesRow,
                {
                    "id": "1234",
                    "sciName": "Example_species",
                    "taxonomyNotes": "intervening live text",
                },
            ),
        )
    ]

    def choose_manual(options: list[str], **kwargs: object) -> str:
        assert options == ["enter new text", "skip", "quit"]
        return "enter new text"

    monkeypatch.setattr(getinput, "choose_one_by_name", choose_manual)

    def edit_live_text(*args: object, **kwargs: object) -> str:
        assert kwargs["default"] == "intervening live text"
        return "manually reconciled text"

    monkeypatch.setattr(getinput, "get_line", edit_live_text)
    updated_batches: list[list[object]] = []
    worksheet = SimpleNamespace(
        update_cells=lambda cells: updated_batches.append(list(cells))
    )

    updates = mdd_taxa.apply_changefile(
        [
            mdd_taxa.ChangefileEntry(
                1, "1234", "taxonomyNotes", "expected old text", "suggested text"
            )
        ],
        species,
        ["id", "sciName", "taxonomyNotes"],
        worksheet,
        dry_run=False,
    )

    assert len(updates) == 1
    assert updates[0].value == "manually reconciled text"
    assert updated_batches == [updates]
    output = capsys.readouterr().out
    assert "Expected old text:\nexpected old text" in output
    assert "Current live text:\nintervening live text" in output
    assert "stored suggestion cannot be applied directly" in output
    assert "1 stale" in output


def test_apply_changefile_drops_already_applied_suggestion(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    species = [
        mdd_taxa.MDDSpecies(
            7,
            cast(
                mdd_taxa.MDDSpeciesRow,
                {
                    "id": "1234",
                    "sciName": "Example_species",
                    "taxonomyNotes": "new text",
                },
            ),
        )
    ]

    def fail_if_called(*args: object, **kwargs: object) -> None:
        raise AssertionError("an already-applied suggestion must be dropped")

    monkeypatch.setattr(getinput, "choose_one_by_name", fail_if_called)
    monkeypatch.setattr(getinput, "get_line", fail_if_called)
    monkeypatch.setattr(getinput, "diff_strings", fail_if_called)
    updated_batches: list[list[object]] = []
    worksheet = SimpleNamespace(
        update_cells=lambda cells: updated_batches.append(list(cells))
    )

    updates = mdd_taxa.apply_changefile(
        [mdd_taxa.ChangefileEntry(1, "1234", "taxonomyNotes", "old text", "new text")],
        species,
        ["id", "sciName", "taxonomyNotes"],
        worksheet,
        dry_run=False,
    )

    assert updates == []
    assert updated_batches == []
    output = capsys.readouterr().out
    assert "1 already applied" in output
    assert "Example_species" not in output


def test_apply_changefile_can_skip_suggested_and_manual_changes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    species = [
        mdd_taxa.MDDSpecies(
            7,
            cast(
                mdd_taxa.MDDSpeciesRow,
                {
                    "id": "1234",
                    "sciName": "Example_species",
                    "taxonomyNotes": "old taxonomy text",
                    "distributionNotes": "old distribution text",
                },
            ),
        )
    ]
    choices = iter(["skip", "skip"])
    monkeypatch.setattr(
        getinput, "choose_one_by_name", lambda *args, **kwargs: next(choices)
    )

    def fail_if_text_requested(*args: object, **kwargs: object) -> None:
        raise AssertionError("manual text must not be requested after skip")

    monkeypatch.setattr(getinput, "get_line", fail_if_text_requested)
    updated_batches: list[list[object]] = []
    worksheet = SimpleNamespace(
        update_cells=lambda cells: updated_batches.append(list(cells))
    )

    updates = mdd_taxa.apply_changefile(
        [
            mdd_taxa.ChangefileEntry(
                1,
                "1234",
                "taxonomyNotes",
                "old taxonomy text",
                "suggested taxonomy text",
            ),
            mdd_taxa.ChangefileEntry(
                2,
                "1234",
                "distributionNotes",
                "old distribution text",
                None,
                "Needs source review",
            ),
        ],
        species,
        ["id", "sciName", "taxonomyNotes", "distributionNotes"],
        worksheet,
        dry_run=False,
    )

    assert updates == []
    assert updated_batches == []


def test_apply_changefile_dry_run_does_not_require_worksheet(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    species = [
        mdd_taxa.MDDSpecies(
            2,
            cast(
                mdd_taxa.MDDSpeciesRow,
                {
                    "id": "1234",
                    "sciName": "Example_species",
                    "taxonomyNotes": "old text",
                },
            ),
        )
    ]

    def fail_if_prompted(*args: object, **kwargs: object) -> None:
        raise AssertionError("dry run must not prompt")

    monkeypatch.setattr(getinput, "choose_one_by_name", fail_if_prompted)
    monkeypatch.setattr(getinput, "get_line", fail_if_prompted)

    updates = mdd_taxa.apply_changefile(
        [
            mdd_taxa.ChangefileEntry(
                1, "1234", "taxonomyNotes", "old text", "new text"
            ),
            mdd_taxa.ChangefileEntry(
                2, "1234", "taxonomyNotes", "old text", None, "Needs source review"
            ),
        ],
        species,
        ["id", "sciName", "taxonomyNotes"],
        None,
        dry_run=True,
    )

    assert updates == []
    output = capsys.readouterr().out
    assert "Old text:\nold text" in output
    assert "New text:\nnew text" in output
    assert "Needs source review" in output
    assert "[manual review required; no suggested replacement]" in output
    assert "printed 1 applicable suggested changes, 1 manual reviews" in output
    assert "no changes applied" in output


def test_all_hesperomys_countries_map_to_mdd() -> None:
    # Snapshot of valid RegionKind.country names, independent of COUNTRY_LIST.
    path = Path(__file__).parent / "test_data" / "hesperomys_countries.txt"
    for name in path.read_text(encoding="utf-8").splitlines():
        region = Region.virtual(name=name, kind=RegionKind.country, parent=None)
        country = mdd_taxa._country_for_location(SimpleNamespace(region=region))
        assert country in mdd_taxa.COUNTRIES, name
        assert mdd_taxa.get_type_locality_region_path(region) == [country], name


def test_country_registry_consistency(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(mdd_taxa, "USE_ISO_3166", True)
    assert (
        mdd_taxa._country_for_location(_location_with_regions("Bouvet"))
        == "Bouvet Island"
    )
    codes = set()
    for country in mdd_taxa.COUNTRY_LIST:
        assert country.continents <= mdd_taxa.CONTINENTS
        assert country.realms <= mdd_taxa.REALMS
        if country.name in {"NA", "Domesticated"}:
            continue
        assert country.code and country.code not in codes
        codes.add(country.code)
        assert country.code != country.containing_code
        code = mdd_taxa._distribution_code(country.name)
        assert mdd_taxa._mdd_distribution_has_country(country.name, {code})
    assert not mdd_taxa._mdd_distribution_has_country("Namibia", {"NA"})
    assert not mdd_taxa._mdd_distribution_has_country("Galápagos Islands", {"EC"})
    assert mdd_taxa._mdd_distribution_has_country("Cocos Islands", {"CC"})
    species = mdd_taxa.MDDSpecies(
        2,
        cast(
            mdd_taxa.MDDSpeciesRow,
            {
                "id": "1234",
                "sciName": "Example_species",
                "countryDistribution": (
                    "CC|Cocos Islands?|Galápagos Islands|Namibia|Andaman and Nicobar Islands"
                ),
            },
        ),
    )
    assert [
        i.suggested_change
        for i in species.lint_distribution_standalone()
        if i.description.startswith("convert to ISO")
    ] == ["COC|EC-GAL|IN-ANI|Namibia"]


@pytest.mark.parametrize(
    ("distribution", "subregions", "expected"),
    [
        ("Chile", "Argentina(ARR)|Chile(CLLL)", "absent country"),
        ("United States?", "USA(AK,MD?)", "predicted country"),
        (
            "United States",
            "USA(AK,AK)",
            "duplicate subregion codes for United States: AK",
        ),
        ("United States", "USA(AK,CA,AK?,CA?)", "United States: AK, CA"),
        ("United States", "USA(AK)|USA(AK?)", "United States: AK"),
        ("Australia", "Australia(NSW, NSW?)", "Australia: NSW"),
        ("Australia|United States", "Australia(WA)|USA(WA)", None),
        ("United States", "USA(DC,HI,AK?)", None),
        (
            "United States",
            "USA(AK,NSW?)",
            "invalid subregion codes for United States: 'NSW?'",
        ),
        (
            "United States",
            "United States(ZZ)",
            "invalid subregion codes for United States",
        ),
        (
            "United States",
            "USA(AK,,CA)",
            "invalid subregion codes for United States: ''",
        ),
        ("United States", "USA(ak)", "invalid subregion codes for United States: 'ak'"),
        ("Australia", "Australia(ACT,NSW,NT,QLD,SA,TAS,VIC,WA?)", None),
        (
            "Australia",
            "Australia(AK,NSW??)",
            "invalid subregion codes for Australia: 'AK', 'NSW??'",
        ),
        ("Argentina|Chile", "Argentina(ARR)|Chile(CLLL,CLLR)", None),
        ("United States", "USA(WA,OR", "invalid subregion list"),
        ("Nepal", "Author 2019. doi:10.123/example", "invalid subregion list"),
        ("United States?", "USA(AK?)", None),
    ],
)
def test_subregion_consistency(
    distribution: str, subregions: str, expected: str | None
) -> None:
    species = mdd_taxa.MDDSpecies(
        2,
        cast(
            mdd_taxa.MDDSpeciesRow,
            {
                "id": "1234",
                "sciName": "Example_species",
                "countryDistribution": distribution,
                "subregionDistribution": subregions,
            },
        ),
    )
    messages = [
        i.description
        for i in species.lint_distribution_standalone()
        if i.mdd_column == "subregionDistribution"
    ]
    if expected is None:
        assert not messages
    else:
        assert any(expected in message for message in messages)


def test_confirmed_country_takes_precedence() -> None:
    species = mdd_taxa.MDDSpecies(
        2,
        cast(
            mdd_taxa.MDDSpeciesRow,
            {
                "id": "1234",
                "sciName": "Example_species",
                "countryDistribution": "Iran|Iran?|Turkey?",
            },
        ),
    )
    assert [
        i.suggested_change
        for i in species.lint_distribution_standalone()
        if i.mdd_column == "countryDistribution"
    ] == ["Iran|Turkey?"]
    assert mdd_taxa._sort_subregions("USA(,CA, CO)") == "USA(CA,CO)"


@pytest.mark.parametrize(
    ("choice", "dry_run", "archived"),
    [
        ("apply", False, True),
        ("edit", False, True),
        ("already applied", False, True),
        ("skip", False, False),
        ("quit", False, False),
        ("apply", True, False),
        ("already applied", True, False),
    ],
)
def test_changefile_archive_after_live_review(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    choice: str,
    *,
    dry_run: bool,
    archived: bool,
) -> None:
    queue = tmp_path / "changefiles"
    source = queue / "batch" / "changes.jsonl"
    source.parent.mkdir(parents=True)
    source.write_text(
        '{"taxon_id":1,"column":"countryDistribution","action":"replace",'
        '"old_text":"A","new_text":"B"}\n'
        '{"taxon_id":2,"column":"countryDistribution","action":"replace",'
        '"old_text":"C","new_text":"D"}\n'
    )
    original = source.read_bytes()
    sheet = Mock()
    worksheet = sheet.get_worksheet_by_id.return_value
    worksheet.get.return_value = [
        ["id", "sciName", "countryDistribution"],
        ["1", "Mus_musculus", "B" if choice == "already applied" else "A"],
        ["2", "Mus_caroli", "D" if choice == "already applied" else "C"],
    ]
    options = SimpleNamespace(data_path=tmp_path, mdd_species_worksheet_gid=1)
    monkeypatch.setattr(mdd_taxa, "CHANGEFILE_DIRECTORY", queue)
    monkeypatch.setattr(mdd_taxa, "get_options", lambda: options)
    monkeypatch.setattr(mdd_taxa, "get_sheet", lambda: sheet)
    monkeypatch.setattr(
        getinput, "choose_one_by_name", Mock(side_effect=["apply", choice])
    )
    monkeypatch.setattr(getinput, "get_line", Mock(return_value="E"))

    mdd_taxa.run(changefile=source, dry_run=dry_run)

    target = queue / "archive" / "batch" / source.name
    assert target.exists() == archived
    assert source.exists() != archived
    assert (target if archived else source).read_bytes() == original
    if dry_run or choice == "already applied":
        worksheet.update_cells.assert_not_called()
    else:
        assert worksheet.update_cells.call_count == (2 if archived else 1)


def test_changefile_archive_leaves_revised_source_active(tmp_path: Path) -> None:
    source = tmp_path / "changes.jsonl"
    source.write_text("original")
    plan = ArchivePlan.prepare(source, tmp_path)
    assert plan is not None
    source.write_text("newer proposal")
    plan.move("changefile")
    assert source.read_text() == "newer proposal"
    assert not (tmp_path / "archive").exists()


def test_note_citation_issues_and_report(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    report = tmp_path / "mdd_refs.txt"
    monkeypatch.setattr(mdd_refs_match, "MDD_FILE", report)
    monkeypatch.setattr(mdd_refs_match, "get_article_indexes", Mock())
    monkeypatch.setattr(
        mdd_refs_match, "resolve_reference", Mock(return_value=(None, None))
    )
    article = Mock()
    article.is_invalid.return_value = False
    article.cite.return_value = "Canonical a#1"
    monkeypatch.setattr(Article, "get", Mock(return_value=article))
    sp = _species(2, "Test_species", "101")
    sp.row["taxonomyNotesCitation"] = "Old a#1| Unknown |Other"
    sp.row["distributionNotesCitation"] = "Unknown"
    issues = list(mdd_taxa.lint_note_citations([sp]))
    assert [
        (i.mdd_column, i.description) for i in issues if not i.suggested_change
    ] == [
        ("taxonomyNotesCitation", "no matching Article for citation 'Unknown'"),
        ("taxonomyNotesCitation", "no matching Article for citation 'Other'"),
        ("distributionNotesCitation", "no matching Article for citation 'Unknown'"),
    ]
    assert (
        [i.suggested_change for i in issues if i.suggested_change]
        == ["Canonical a#1|Unknown|Other"]
    )
    assert report.read_text() == "Other\nUnknown\n"
    sp.row["taxonomyNotesCitation"] = " NA "
    sp.row["distributionNotesCitation"] = "Canonical a#1"
    assert not list(mdd_taxa.lint_note_citations([sp]))
    assert report.read_text() == ""


def test_note_citation_invalid_links(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    report = tmp_path / "mdd_refs.txt"
    monkeypatch.setattr(mdd_refs_match, "MDD_FILE", report)
    monkeypatch.setattr(mdd_refs_match, "get_article_indexes", Mock())
    missing = Article.DoesNotExist
    monkeypatch.setattr(mdd_refs_match, "resolve_reference", Mock(side_effect=missing))
    invalid = Mock()
    invalid.is_invalid.return_value = True
    monkeypatch.setattr(Article, "get", Mock(side_effect=[missing, invalid]))
    monkeypatch.setattr(mdd_taxa, "_find_article_by_doi", Mock(return_value=[]))
    sp = _species(3, "Test_species", "102")
    sp.row["taxonomyNotesCitation"] = (
        "Missing a#2|Removed a#3|Bad doi:10.1/x|Stale override"
    )
    issues = list(mdd_taxa.lint_note_citations([sp]))
    assert len(issues) == 4
    assert all(i.blocking and i.suggested_change is None for i in issues)
    assert report.read_text().splitlines() == [
        "Bad doi:10.1/x",
        "Missing a#2",
        "Removed a#3",
        "Stale override",
    ]


def test_note_citation_export_includes_fallback_matches(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    sp = _species(2, "Test_species", "101")
    sp.row["distributionNotesCitation"] = "By title|Invalid a#2"
    monkeypatch.setattr(
        mdd_taxa, "get_mdd_species", Mock(return_value={"Test_species": sp})
    )
    monkeypatch.setattr(mdd_refs_match, "get_article_indexes", Mock())
    monkeypatch.setattr(
        mdd_refs_match,
        "resolve_reference",
        Mock(side_effect=[("title", 1), (None, None)]),
    )
    article = Mock(id=1)
    article.is_invalid.return_value = False
    article.cite.return_value = "Paper"
    invalid = Mock()
    invalid.is_invalid.return_value = True
    model = Mock(return_value=article)
    model.get.side_effect = [article, invalid]
    monkeypatch.setattr(mdd_taxa, "Article", model)
    output = mdd_taxa.export_cited_references_csv(tmp_path / "refs.csv")
    with output.open() as f:
        assert (
            [(r["article_id"], r["species_cited"]) for r in csv.DictReader(f)]
            == [("1", "Test_species")]
        )


def test_link_citations_after_article_creation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "changes.jsonl"
    path.write_text(
        '{"taxon_id": "23", "column": "taxonomyNotesCitation", '
        '"old_text": "First|Other", "action": "link_citations", '
        '"article_names": {"First": "Source"}}\n'
    )
    lookup = Mock(side_effect=Article.DoesNotExist)
    monkeypatch.setattr(Article, "get", lookup)
    with pytest.raises(ValueError, match="apply the catalogue manifest first"):
        mdd_taxa.parse_changefile(path)
    lookup.side_effect = None
    lookup.return_value.is_invalid.return_value = False
    lookup.return_value.cite.return_value = "First a#42"
    (entry,) = mdd_taxa.parse_changefile(path)
    assert entry.new_text == "First a#42|Other"
    lookup.assert_called_with(name="Source")
    with pytest.raises(ValueError, match="invalid citation mapping"):
        mdd_taxa._link_citations("Other", {"First": "Source"})
    lookup.return_value.is_invalid.return_value = True
    with pytest.raises(ValueError, match="invalid Article"):
        mdd_taxa.parse_changefile(path)


@pytest.mark.parametrize(
    "column", ["taxonomyNotesCitation", "distributionNotesCitation"]
)
def test_unmatched_citations_block_sync_before_writes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, column: str
) -> None:
    report = tmp_path / "refs"
    monkeypatch.setattr(mdd_refs_match, "MDD_FILE", report)
    monkeypatch.setattr(mdd_refs_match, "get_article_indexes", Mock())
    monkeypatch.setattr(
        mdd_refs_match, "resolve_reference", Mock(return_value=(None, None))
    )
    monkeypatch.setattr(
        mdd_taxa,
        "get_options",
        lambda: SimpleNamespace(
            data_path=tmp_path, mdd_species_worksheet_gid=1, mdd_worksheet_gid=2
        ),
    )
    sheet = Mock()
    sheet.get_worksheet_by_id.return_value.get.side_effect = [
        [["id", "sciName", column], ["101", "Test_species", "Unresolved|Other"]],
        [["MDD_species"]],
    ]
    monkeypatch.setattr(mdd_taxa, "get_sheet", lambda: sheet)
    monkeypatch.setattr(mdd_taxa, "lint_species", mdd_taxa.lint_note_citations)
    monkeypatch.setattr(mdd_taxa, "check_with_syns_match", Mock(return_value=[]))
    tags = Mock()
    fixes = Mock()
    export = Mock()
    monkeypatch.setattr(mdd_taxa, "check_species_tags", tags)
    monkeypatch.setattr(mdd_taxa, "maybe_fix_issues", fixes)
    monkeypatch.setattr(mdd_taxa, "export_bibliography", export)
    with pytest.raises(ValueError, match="blocked by 2 unresolved note citation"):
        mdd_taxa.run(dry_run=False)
    tags.assert_not_called()
    fixes.assert_not_called()
    export.assert_not_called()
    assert report.read_text() == "Other\nUnresolved\n"
    (differences,) = tmp_path.glob("mdd_taxa/*/differences.csv")
    with differences.open() as f:
        rows = list(csv.DictReader(f))
    assert (
        [(r["mdd_id"], r["mdd_column"], r["blocking"]) for r in rows]
        == [("101", column, "True"), ("101", column, "True")]
    )


def test_resolved_note_citation_reformat_does_not_block(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(mdd_refs_match, "MDD_FILE", tmp_path / "refs")
    monkeypatch.setattr(mdd_refs_match, "get_article_indexes", Mock())
    monkeypatch.setattr(
        mdd_refs_match, "resolve_reference", Mock(return_value=("title", 1))
    )
    article = Mock()
    article.is_invalid.return_value = False
    article.cite.return_value = "Canonical a#1"
    monkeypatch.setattr(Article, "get", Mock(return_value=article))
    sp = _species(2, "Test_species", "101")
    sp.row["taxonomyNotesCitation"] = "Old title|Old title"
    (issue,) = mdd_taxa.lint_note_citations([sp])
    assert not issue.blocking
    assert issue.suggested_change == "Canonical a#1"
