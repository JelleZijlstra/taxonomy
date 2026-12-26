from pathlib import Path
from unittest.mock import Mock, call

import gspread
import httpx
import pytest

from scripts import mdd_diff, mdd_name_diff, mdd_names
from scripts.mdd_names import (
    MAX_NAME_USAGES_LENGTH,
    _format_name_usages,
    _mdd_coordinates_match,
    get_name_for_type_locality,
    get_names_for_type_data,
    get_type_locality_coordinates,
    get_type_locality_country_and_subregion,
    stringify_name_for_mdd,
)
from taxonomy import coordinates, getinput
from taxonomy.db import coordinate_lint, export
from taxonomy.db.constants import (
    AgeClass,
    ArticleType,
    EmendationJustification,
    Group,
    NamingConvention,
    NomenclatureStatus,
    PersonType,
    Rank,
    RegionKind,
    Status,
)
from taxonomy.db.models import Article, Period, Person, Region, Taxon
from taxonomy.db.models.location import Location
from taxonomy.db.models.name import Name, NameTag, TypeTag
from taxonomy.db.models.person import AuthorTag
from taxonomy.db.models.tags import LocationTag


@pytest.mark.parametrize("dry_run", [True, False])
def test_remove_missing_names_respects_dry_run(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    *,
    dry_run: bool,
) -> None:
    worksheet = Mock()
    worksheet.get.return_value = [
        [
            "MDD_syn_ID",
            "Hesp_id",
            "MDD_nomenclature_status",
            "MDD_original_combination",
        ],
        ["1", "11", "subsequent_usage", "Arvicola emmonsii"],
        ["2", "12", "available", "Mus musculus"],
        ["1", "13", "incorrect_subsequent_spelling", "Crocidura longicauda"],
    ]
    client = Mock()
    client.open.return_value.get_worksheet_by_id.return_value = worksheet
    monkeypatch.setattr(gspread, "oauth", Mock(return_value=client))
    monkeypatch.setattr(
        mdd_names,
        "get_options",
        Mock(
            return_value=Mock(data_path=tmp_path, mdd_sheet="MDD", mdd_worksheet_gid=0)
        ),
    )
    monkeypatch.setattr(export, "get_names_for_export", Mock(return_value=[]))
    monkeypatch.setattr(mdd_names, "_get_mammalia", Taxon.virtual)
    yes_no = Mock(side_effect=[True, True])
    monkeypatch.setattr(getinput, "yes_no", yes_no)

    mdd_names.run(dry_run=dry_run)

    assert yes_no.call_args_list == [call("Remove all?"), call("Remove?")]
    assert worksheet.delete_rows.call_args_list == (
        [] if dry_run else [call(4), call(3), call(2)]
    )
    assert (
        capsys.readouterr().err
        == "Warning: duplicate MDD_syn_ID 1 in sheet rows 2, 4\n"
    )


@pytest.mark.parametrize(
    ("usages", "expected"),
    [
        ([], ""),
        (["first", "second"], "first | second"),
        (["first", "second", "first", "third", "second"], "first | second | third"),
        (["a" * 29_996, "b"], "a" * 29_996 + " | b"),
        (["a" * 29_988, "b" * 30_000], "a" * 29_988 + " | 1 omitted"),
        (["first", "b" * 29_989, "last"], "first | 2 omitted"),
        (["a" * 30_001, "last"], "2 omitted"),
        (
            ["a" * 29_987, *[f"{i:04}" + "b" * 96 for i in range(10)]],
            "a" * 29_987 + " | 10 omitted",
        ),
        (["a" * 29_987, "b" * 100, "b" * 100], "a" * 29_987 + " | 1 omitted"),
    ],
)
def test_format_name_usages(usages: list[str], expected: str) -> None:
    result = _format_name_usages(iter(usages))

    assert result == expected
    assert len(result) <= MAX_NAME_USAGES_LENGTH


@pytest.mark.parametrize(
    ("class_name", "age", "suffix"),
    [
        ("Mammalia", AgeClass.extant, ""),
        ("Mammalia", AgeClass.recently_extinct, ""),
        ("Mammalia", AgeClass.holocene, " [fossil]"),
        ("Mammalia", AgeClass.fossil, " [fossil]"),
        ("Mammalia", AgeClass.track, " [fossil]"),
        ("Insecta", AgeClass.extant, " [nonmammal]"),
        ("Gastropoda", AgeClass.fossil, " [nonmammal]"),
    ],
)
def test_stringify_name_without_mdd_id(
    class_name: str, age: AgeClass, suffix: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    mammalia = Taxon.virtual(valid_name="Mammalia", rank=Rank.class_)
    taxon_class = (
        mammalia
        if class_name == "Mammalia"
        else Taxon.virtual(valid_name=class_name, rank=Rank.class_)
    )
    name = Name.virtual(
        taxon=Taxon.virtual(rank=Rank.genus, age=age, parent=taxon_class),
        corrected_original_name="Ichneumon pharaonis",
        year="1820",
        author_tags=(),
    )
    monkeypatch.setattr(mdd_names, "_get_mammalia", Mock(return_value=mammalia))
    # Rank-qualified IDs require a persisted Name ID.
    monkeypatch.setattr(mdd_names, "combine_rank_and_id", Mock(return_value=10542))

    assert (
        stringify_name_for_mdd(name, set(), {}) == f"Ichneumon pharaonis, 1820{suffix}"
    )
    assert (
        stringify_name_for_mdd(name, set(), {name.id: "100071480"})
        == "Ichneumon pharaonis, 1820 [100071480]"
    )
    assert (
        stringify_name_for_mdd(name, set(), {10542: "2845"})
        == "Ichneumon pharaonis, 1820 [2845]"
    )


@pytest.mark.parametrize(
    "tag_type",
    [
        NameTag.NomenNovumFor,
        NameTag.JustifiedEmendationOf,
        NameTag.UnjustifiedEmendationOf,
        NameTag.IncorrectOriginalSpellingOf,
        NameTag.IncorrectSubsequentSpellingOf,
        NameTag.NameCombinationOf,
        NameTag.MandatoryChangeOf,
        NameTag.SubsequentUsageOf,
        NameTag.RerankingOf,
    ],
)
def test_replacement_type_data_follows_multiple_links(tag_type: type[NameTag]) -> None:
    country = Region.virtual(name="Sweden", kind=RegionKind.country)
    original = Name.virtual(
        tags=(),
        type_tags=(),
        type_locality=Location.virtual(
            region=country, latitude="59°N", longitude="18°E"
        ),
    )
    if tag_type is NameTag.JustifiedEmendationOf:
        tag = NameTag.JustifiedEmendationOf(
            original, justification=EmendationJustification.inadvertent_error
        )
    else:
        tag = tag_type(original)
    intermediate = Name.virtual(tags=(tag,), type_tags=())
    replacement = Name.virtual(
        nomenclature_status=NomenclatureStatus.nomen_novum,
        tags=(NameTag.NomenNovumFor(intermediate),),
        type_tags=(),
    )

    names = get_names_for_type_data(replacement)

    assert names == [replacement, intermediate, original]
    assert get_type_locality_country_and_subregion(names[-1]) == ("Sweden", "", "")
    assert get_type_locality_coordinates(names, names[-1]) == ("59", "18")


@pytest.mark.parametrize(
    "tag_type", [NameTag.MisidentificationOf, NameTag.UnavailableVersionOf]
)
def test_replacement_type_data_does_not_cross_unrelated_links(
    tag_type: type[NameTag],
) -> None:
    unrelated = _name(location_coordinates=("1", "2"))
    target = Name.virtual(tags=(tag_type(unrelated),), type_tags=(), type_locality=None)
    replacement = Name.virtual(
        nomenclature_status=NomenclatureStatus.nomen_novum,
        tags=(NameTag.NomenNovumFor(target),),
        type_tags=(),
    )

    names = get_names_for_type_data(replacement)

    assert names == [replacement, target]
    assert get_type_locality_coordinates(names, names[-1]) == ("", "")


def test_replacement_type_data_retains_intermediate_coordinates() -> None:
    original = Name.virtual(tags=(), type_tags=(), type_locality=None)
    intermediate = Name.virtual(
        tags=(NameTag.NameCombinationOf(original),),
        type_tags=(TypeTag.Coordinates("3°N", "4°E"),),
    )
    replacement = Name.virtual(
        nomenclature_status=NomenclatureStatus.nomen_novum,
        tags=(NameTag.NomenNovumFor(intermediate),),
        type_tags=(),
    )

    names = get_names_for_type_data(replacement)

    assert get_type_locality_coordinates(names, names[-1]) == ("3", "4")


def test_replacement_type_data_rejects_cycles() -> None:
    replacement = Name.virtual(
        nomenclature_status=NomenclatureStatus.nomen_novum, tags=()
    )
    intermediate = Name.virtual(tags=(NameTag.NameCombinationOf(replacement),))
    replacement.tags = (NameTag.NomenNovumFor(intermediate),)

    with pytest.raises(ValueError, match="cycle in type-data links"):
        get_names_for_type_data(replacement)


def test_replacement_type_data_follows_long_acyclic_chains() -> None:
    original = Name.virtual(tags=())
    target = original
    for _ in range(12):
        target = Name.virtual(
            nomenclature_status=NomenclatureStatus.nomen_novum,
            tags=(NameTag.NomenNovumFor(target),),
        )

    names = get_names_for_type_data(target)

    assert len(names) == 13
    assert names[-1] == original


def test_type_locality_resolution_preserves_existing_locality() -> None:
    replacement = _name()
    immediate = _name(location_coordinates=("1", "2"))
    original = _name(location_coordinates=("3", "4"))

    assert get_name_for_type_locality([replacement, immediate, original]) == immediate


def test_type_locality_resolution_prefers_original_over_intermediate_locality() -> None:
    replacement = _name()
    immediate = _name()
    intermediate = _name(location_coordinates=("1", "2"))
    original = _name(location_coordinates=("3", "4"))

    assert (
        get_name_for_type_locality([replacement, immediate, intermediate, original])
        == original
    )


def test_type_locality_resolution_retains_intermediate_if_original_is_missing() -> None:
    replacement = _name()
    immediate = _name()
    intermediate = _name(location_coordinates=("1", "2"))
    original = _name()

    assert (
        get_name_for_type_locality([replacement, immediate, intermediate, original])
        == intermediate
    )


def test_replacement_type_data_without_target_uses_own_data() -> None:
    replacement = Name.virtual(
        nomenclature_status=NomenclatureStatus.nomen_novum, tags=()
    )

    assert get_names_for_type_data(replacement) == [replacement]


def test_replacement_specimen_follows_chain_when_immediate_target_lacks_one() -> None:
    original = Name.virtual(type_specimen="BMNH:Mamm:1867.4.12.432", tags=())
    intermediate = Name.virtual(
        type_specimen=None, tags=(NameTag.IncorrectSubsequentSpellingOf(original),)
    )
    replacement = Name.virtual(
        nomenclature_status=NomenclatureStatus.nomen_novum,
        tags=(NameTag.NomenNovumFor(intermediate),),
    )
    chain = get_names_for_type_data(replacement)
    assert mdd_names.get_name_for_type_specimen(chain) == original

    intermediate.type_specimen = "BMNH:Mamm:1867.4.12.433"
    assert mdd_names.get_name_for_type_specimen(chain) == intermediate


def test_non_replacement_type_data_uses_own_data() -> None:
    original = Name.virtual(tags=())
    variant = Name.virtual(
        nomenclature_status=NomenclatureStatus.unjustified_emendation,
        tags=(NameTag.UnjustifiedEmendationOf(original),),
    )

    assert get_names_for_type_data(variant) == [variant]


def _name(
    *,
    coordinates: tuple[str, str] | None = None,
    location_coordinates: tuple[str | None, str | None] | None = None,
    partial_location_coordinates: tuple[tuple[int, str | None, str | None], ...] = (),
) -> Name:
    tags: tuple[TypeTag, ...] = (
        () if coordinates is None else (TypeTag.Coordinates(*coordinates),)
    )
    tags += tuple(
        TypeTag.PartialTypeLocality(
            Location.virtual(latitude=latitude, longitude=longitude)
        )
        for _, latitude, longitude in partial_location_coordinates
    )
    if location_coordinates is None:
        type_locality = None
    else:
        type_locality = Location.virtual(
            latitude=location_coordinates[0], longitude=location_coordinates[1]
        )
    return Name.virtual(type_tags=tags, type_locality=type_locality)


def test_type_locality_coordinates_fall_back_to_location() -> None:
    name = _name(location_coordinates=("37.9", "-122.1"))

    assert get_type_locality_coordinates([name], name) == ("37.9", "-122.1")


def test_type_locality_coordinates_fall_back_to_region_polygon(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    region = Region.virtual(name="Pernambuco")
    recent = Period.virtual(name="Recent")
    location = Location.virtual(
        name=region.name,
        region=region,
        min_period=recent,
        max_period=recent,
        latitude=None,
        longitude=None,
        tags=(),
    )
    name = Name.virtual(type_tags=(), type_locality=location)
    geometry = coordinates.parse_geojson_geometry({
        "type": "MultiPolygon",
        "coordinates": [
            [[[-41, -9], [-36, -9], [-36, -7], [-41, -9]]],
            [[[-33, -4], [-32, -4], [-32, -3], [-33, -4]]],
        ],
    })
    lookup = Mock(return_value=Mock(result=Mock(geometry=geometry)))
    monkeypatch.setattr(coordinate_lint, "get_direct_region_boundary", lookup)
    monkeypatch.setattr("scripts.mdd_names.is_network_available", lambda: False)

    assert get_type_locality_coordinates([name], name) == ("(-9 to -3)", "(-41 to -32)")
    lookup.assert_called_once_with(region, allow_network=False)

    location.latitude = "8°S"
    location.longitude = "35°W"
    assert get_type_locality_coordinates([name], name) == ("-8", "-35")
    lookup.assert_called_once()


@pytest.mark.parametrize(
    ("corners", "expected"),
    [
        (((177, -20), (-178, -16)), ("(-20 to -16)", "(177 to -178)")),
        (((-170, -20), (170, 20)), ("", "")),
        (((-20, 5), (20, 6)), ("", "")),
    ],
)
def test_region_polygon_wrap_and_size_cutoff(
    monkeypatch: pytest.MonkeyPatch,
    corners: tuple[tuple[int, int], tuple[int, int]],
    expected: tuple[str, str],
) -> None:
    (west, south), (east, north) = corners
    geometry = (
        coordinates.GeoPolygon(
            tuple(
                coordinates.Point(longitude, latitude)
                for longitude, latitude in (
                    (west, south),
                    (east, south),
                    (east, north),
                    (west, north),
                    (west, south),
                )
            )
        ),
    )
    monkeypatch.setattr(
        coordinate_lint,
        "get_direct_region_boundary",
        Mock(return_value=Mock(result=Mock(geometry=geometry))),
    )

    assert (
        mdd_names._get_region_polygon_coordinates(Region.virtual(), allow_network=False)
        == expected
    )


def test_subarea_location_does_not_fall_back_to_region_polygon(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    region = Region.virtual(name="New Brunswick")
    recent = Period.virtual(name="Recent")
    location = Location.virtual(
        name="New Brunswick: E",
        region=region,
        min_period=recent,
        max_period=recent,
        latitude=None,
        longitude=None,
        tags=(LocationTag.General,),
    )
    name = Name.virtual(type_tags=(), type_locality=location)
    lookup = Mock()
    monkeypatch.setattr(coordinate_lint, "get_direct_region_boundary", lookup)

    assert get_type_locality_coordinates([name], name) == ("", "")
    lookup.assert_not_called()


@pytest.mark.parametrize(
    "lookup_error",
    [None, httpx.ConnectError("unavailable"), ValueError("bad geometry")],
)
def test_region_polygon_unavailable(
    monkeypatch: pytest.MonkeyPatch, lookup_error: Exception | None
) -> None:
    parent = Region.virtual(name="Brazil")
    region = Region.virtual(name="Pernambuco", parent=parent)
    recent = Period.virtual(name="Recent")
    name = Name.virtual(
        type_tags=(),
        type_locality=Location.virtual(
            name=region.name,
            region=region,
            min_period=recent,
            max_period=recent,
            latitude=None,
            longitude=None,
        ),
    )
    lookup = Mock(return_value=None, side_effect=lookup_error)
    monkeypatch.setattr(coordinate_lint, "get_direct_region_boundary", lookup)
    monkeypatch.setattr("scripts.mdd_names.is_network_available", lambda: True)

    assert get_type_locality_coordinates([name], name) == ("", "")
    lookup.assert_called_once_with(region, allow_network=True)


def test_name_coordinates_take_precedence_over_location() -> None:
    name = _name(coordinates=("38°N", "123°W"), location_coordinates=("37.9", "-122.1"))

    assert get_type_locality_coordinates([name], name) == ("38", "-123")


def test_invalid_name_coordinates_fall_back_to_location() -> None:
    name = _name(
        coordinates=("not a latitude", "not a longitude"),
        location_coordinates=("37.9°N", "122.1°W"),
    )

    assert get_type_locality_coordinates([name], name) == ("37.9", "-122.1")


def test_type_locality_coordinate_ranges_are_exported_for_mdd() -> None:
    name = _name(coordinates=("12°S-10.5°S", "99°10'E-99°40'E"))

    assert get_type_locality_coordinates([name], name) == (
        "(-12 to -10.5)",
        "(99.166667 to 99.666667)",
    )


def test_wrapped_mdd_longitude_round_trips_through_hesperomys(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stored_name = Mock(spec=Name)
    monkeypatch.setattr(mdd_names, "Article", Mock(return_value=Mock(spec=Article)))
    difference = mdd_names.FixableDifference(
        row_idx=2,
        col_idx=3,
        explanation=None,
        mdd_column="MDD_type_longitude",
        hesp_value="(-178 to 177)",
        mdd_value="(177 to −178)",
        hesp_row={},
        mdd_row={
            "MDD_type_longitude": "(177 to −178)",
            "MDD_type_latitude": "(-1 to 1)",
        },
        hesp_name=stored_name,
    )

    difference.apply_to_hesp(dry_run=False)

    coordinate_tag = stored_name.add_type_tag.call_args.args[0]
    assert coordinate_tag == TypeTag.Coordinates("1°S-1°N", "177°E to 178°W")
    name = Name.virtual(type_tags=(coordinate_tag,), type_locality=None)

    assert get_type_locality_coordinates([name], name) == ("(-1 to 1)", "(177 to -178)")
    assert _mdd_coordinates_match(
        "(179.95 to 180)", "(179.9500001 to -179.9999999)", is_latitude=False
    )
    assert not _mdd_coordinates_match(
        "(177 to -178)", "(-178 to 177)", is_latitude=False
    )
    assert not _mdd_coordinates_match(
        "(179.95 to -179.95)", "(-179.99 to 179.99)", is_latitude=False
    )


def test_partial_type_locality_coordinates_are_unioned_for_mdd() -> None:
    name = _name(
        partial_location_coordinates=(
            (1, "5.2586951°N-5.3699421°N", "162.9007493°E-163.0356302°E"),
            (2, "6.784067°N-6.9898922°N", "158.1112084°E-158.3379619°E"),
        )
    )

    assert get_type_locality_coordinates([name], name) == (
        "(5.258695 to 6.989892)",
        "(158.111208 to 163.03563)",
    )


def test_partial_type_locality_union_requires_every_component() -> None:
    name = _name(
        location_coordinates=("1", "2"),
        partial_location_coordinates=((1, "5°N", "6°E"), (2, None, None)),
    )

    assert get_type_locality_coordinates([name], name) == ("", "")


def test_name_coordinates_take_precedence_over_partial_type_localities() -> None:
    name = _name(
        coordinates=("3°N", "4°E"),
        partial_location_coordinates=((1, "5°N", "6°E"), (2, "7°N", "8°E")),
    )

    assert get_type_locality_coordinates([name], name) == ("3", "4")


def test_mdd_coordinate_ranges_compare_semantically() -> None:
    assert _mdd_coordinates_match(
        "(10.2 to 10.2167)", "10.2167-10.2", is_latitude=False
    )
    assert not _mdd_coordinates_match(
        "(10.2 to 10.2167)", "(10.2167 to 10.2)", is_latitude=False
    )
    assert _mdd_coordinates_match(
        "(99.166667 to 99.666667)", "(99.1666667 to 99.6666667)", is_latitude=False
    )
    assert not _mdd_coordinates_match(
        "(99.166667 to 99.666667)", "(99.1667 to 99.6667)", is_latitude=False
    )
    assert not _mdd_coordinates_match(
        "(-12 to -10.5)", "(-10.5 to 12)", is_latitude=True
    )


def test_coordinate_update_writes_both_values_in_one_batch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    latitude, longitude = mdd_names.COORDINATE_COLUMNS
    headings = [
        "MDD_syn_ID",
        "Hesp_id",
        "MDD_original_combination",
        latitude,
        longitude,
    ]
    worksheet = Mock()
    worksheet.get.return_value = [headings, ["88", "1", "Test species", "40", "-72"]]
    client = Mock()
    client.open.return_value.get_worksheet_by_id.return_value = worksheet
    monkeypatch.setattr(gspread, "oauth", Mock(return_value=client))
    monkeypatch.setattr(
        mdd_names,
        "get_options",
        Mock(
            return_value=Mock(data_path=tmp_path, mdd_sheet="MDD", mdd_worksheet_gid=0)
        ),
    )
    monkeypatch.setattr(mdd_names, "_get_mammalia", Taxon.virtual)
    name = Mock(id=1, nomenclature_status=NomenclatureStatus.available)
    monkeypatch.setattr(export, "get_names_for_export", Mock(return_value=[name]))
    monkeypatch.setattr(mdd_diff, "get_need_initials_authors", Mock(return_value=set()))
    monkeypatch.setattr(
        mdd_names,
        "get_hesp_row",
        Mock(
            return_value={
                "Hesp_original_combination": "Test species",
                "Hesp_type_latitude": "40.0000001",
                "Hesp_type_longitude": "-73",
            }
        ),
    )
    choose = Mock(return_value="mdd_edit")
    monkeypatch.setattr(getinput, "choose_one_by_name", choose)

    mdd_names.run(dry_run=False)

    choose.assert_called_once()
    worksheet.update_cells.assert_called_once()
    cells = worksheet.update_cells.call_args.args[0]
    assert (
        [(cell.row, cell.col, cell.value) for cell in cells]
        == [(2, 4, "40.0000001"), (2, 5, "-73")]
    )


@pytest.mark.parametrize(
    ("column", "attribute"),
    [
        ("MDD_authority_page", "page_described"),
        ("MDD_unchecked_authority_citation", "verbatim_citation"),
    ],
)
def test_hesp_edit_leaves_citation_fields_untouched_in_dry_run(
    column: str, attribute: str
) -> None:
    name = Mock(spec=Name, **{attribute: "old"})
    diff = mdd_names.FixableDifference(1, 1, None, column, "old", "new", {}, {}, name)
    diff.apply_to_hesp(dry_run=True)
    assert getattr(name, attribute) == "old"
    diff.apply_to_hesp(dry_run=False)
    assert getattr(name, attribute) == "new"


def _person(
    family_name: str,
    *,
    given_names: str | None = None,
    tussenvoegsel: str | None = None,
    naming_convention: NamingConvention = NamingConvention.unspecified,
) -> Person:
    return Person.virtual(
        family_name=family_name,
        given_names=given_names,
        tussenvoegsel=tussenvoegsel,
        naming_convention=naming_convention,
        type=PersonType.checked,
        tags=(),
    )


def test_mdd_author_disambiguates_cyrillic_surnames() -> None:
    vladimir = _person(
        "Мартино",
        given_names="Владимир Эммануилович",
        naming_convention=NamingConvention.russian,
    )
    yevgeniya = _person(
        "Мартино",
        given_names="Евгения Вениаминовна",
        naming_convention=NamingConvention.russian,
    )
    name = Name.virtual(
        author_tags=(AuthorTag.Author(vladimir), AuthorTag.Author(yevgeniya))
    )

    need_initials = mdd_diff.get_need_initials_authors([name])

    assert mdd_diff.get_mdd_style_authority(name, need_initials) == (
        "V. E. Martino & E. V. Martino"
    )


def test_mdd_author_uses_native_order_for_vietnamese_names() -> None:
    vuong = _person(
        "Vuong",
        given_names="Tu",
        tussenvoegsel="Tan",
        naming_convention=NamingConvention.vietnamese,
    )
    hassanin = _person("Hassanin")
    article_authors = [vuong, _person("Cornette"), _person("Utge"), hassanin]
    article = Article.virtual(
        type=ArticleType.JOURNAL,
        author_tags=tuple(
            AuthorTag.Author(person=author) for author in article_authors
        ),
    )
    name = Name.virtual(
        author_tags=(AuthorTag.Author(person=vuong), AuthorTag.Author(person=hassanin)),
        original_citation=article,
    )

    assert (
        mdd_diff.get_mdd_style_authority(name, set())
        == "Vuong Tan Tu & Hassanin in Vuong Tan Tu, Cornette, Utge, & Hassanin"
    )
    assert list(mdd_diff.possible_mdd_authors(vuong)) == ["Vuong Tan Tu"]


@pytest.mark.parametrize(
    ("convention", "family_name", "given_names", "expected"),
    [
        (NamingConvention.pinyin, "Wu", "A-fang", "Wu Afang"),
        (NamingConvention.chinese, "Liu", "Ch'eng-Chao", "Liu Ch'engchao"),
        (NamingConvention.chinese, "Tan", "Heok Hui", "Tan Heok Hui"),
        (NamingConvention.chinese, "Lee", "Chien C.", "Lee Chien C."),
        (NamingConvention.pinyin, "Wu", None, "Wu"),
        (NamingConvention.chinese, "Liu", None, "Liu"),
    ],
)
def test_mdd_chinese_name_spelling(
    convention: NamingConvention,
    family_name: str,
    given_names: str | None,
    expected: str,
) -> None:
    person = _person(family_name, given_names=given_names, naming_convention=convention)

    assert (
        mdd_diff.get_mdd_style_authority_for_single_person(
            person, set(), Name.virtual()
        )
        == expected
    )
    assert list(mdd_diff.possible_mdd_authors(person)) == [expected]


@pytest.mark.parametrize(
    ("region_name", "kind", "parent", "expected"),
    [
        ("Svalbard", RegionKind.island, "Norway", "Svalbard"),
        ("Coral Sea Islands", RegionKind.territory, "Australia", "Coral Sea Islands"),
        (
            "British Indian Ocean Territory",
            RegionKind.country,
            "Eastern Africa",
            "Chagos Archipelago",
        ),
        ("Clipperton", RegionKind.country, "Oceania", "Clipperton Island"),
        ("Queensland", RegionKind.state, "Australia", "Australia"),
    ],
)
def test_mdd_type_country_path(
    region_name: str, kind: RegionKind, parent: str, expected: str
) -> None:
    region = Region.virtual(
        name=region_name,
        kind=kind,
        parent=Region.virtual(name=parent, kind=RegionKind.country),
    )
    site = Region.virtual(name="District", kind=RegionKind.subnational, parent=region)
    name = Name.virtual(type_locality=Location.virtual(region=site))
    parts = (
        (expected, "Queensland", "District")
        if region_name == "Queensland"
        else (expected, "District", "")
    )
    assert get_type_locality_country_and_subregion(name) == parts
    assert mdd_name_diff.get_type_locality_region(name) == ": ".join(
        filter(None, parts)
    )


@pytest.mark.parametrize(
    ("status", "expected"),
    [
        (NomenclatureStatus.name_combination, "name_combination"),
        (NomenclatureStatus.variant, "variant_spelling"),
        (NomenclatureStatus.subsequent_usage, "synonym"),
    ],
)
def test_synonym_validity(status: NomenclatureStatus, expected: str) -> None:
    taxon = Taxon.virtual(base_name=Name.virtual(status=Status.valid))
    name = Name.virtual(status=Status.synonym, taxon=taxon, nomenclature_status=status)
    assert mdd_names.get_mdd_status(name) == expected


def test_validity_preserves_rank_and_special_status() -> None:
    base = Name.virtual(status=Status.valid)
    taxon = Taxon.virtual(rank=Rank.species, base_name=base)
    name = Name.virtual(
        status=Status.valid,
        taxon=taxon,
        nomenclature_status=NomenclatureStatus.justified_emendation,
    )
    assert mdd_names.get_mdd_status(name) == "species"
    name.taxon = Taxon.virtual(rank=Rank.subspecies, parent=taxon)
    assert mdd_names.get_mdd_status(name) == "synonym"
    taxon.base_name = name
    assert mdd_names.get_mdd_status(name) == "species"
    name.status = Status.nomen_dubium
    synonym = Name.virtual(
        status=Status.synonym,
        taxon=taxon,
        nomenclature_status=NomenclatureStatus.name_combination,
    )
    assert mdd_names.get_mdd_status(synonym) == "nomen_dubium"


def test_higher_validity(monkeypatch: pytest.MonkeyPatch) -> None:
    taxon = Taxon.virtual(rank=Rank.family, base_name=Name.virtual(status=Status.valid))
    name = Name.virtual(
        group=Group.family,
        status=Status.synonym,
        taxon=taxon,
        nomenclature_status=NomenclatureStatus.reranking,
    )
    assert mdd_names.get_mdd_status(name, taxon) == "reranking"
    monkeypatch.setattr(mdd_names, "Name", Mock(return_value=name))
    for validity in (
        "synonym",
        "name_combination",
        "variant_spelling",
        "reranking",
        "misspelling",
    ):
        assert mdd_names._higher_name_rank(123, validity) is Rank.family
    assert mdd_names._higher_name_rank(123, "tribe") is Rank.tribe
    assert mdd_names._higher_name_rank(123, "unknown") is None


@pytest.mark.parametrize(
    ("sheet_ids", "current_ids", "expected"),
    [
        # The family row must stay matched even when it follows the stale row.
        (["13042", "14042"], [13542, 14042], {2: 13542}),
        (["14042", "13042"], [13542, 14042], {3: 13542}),
        (["14042"], [13542, 14042], {}),
        (["13042"], [13542, 14042], {}),
        (["13042", "14042"], [13542], {}),
        (["14042", "14042"], [13542, 14042], {}),
        (["99942", "130042", "", "13043"], [13542], {}),
        (["42"], [13542, 14042], {2: 14042}),
    ],
)
def test_higher_id_updates(
    sheet_ids: list[str], current_ids: list[int], expected: dict[int, int]
) -> None:
    name = Mock(spec=Name, id=42)
    rows = [{"Hesp_id": value, "MDD_validity": "family"} for value in sheet_ids]
    assert (
        mdd_names._higher_id_updates(rows, dict.fromkeys(current_ids, (name, None)))
        == expected
    )


def test_subgenus_reference_uses_existing_genus_until_added() -> None:
    name = Mock(
        spec=Name,
        id=18491,
        corrected_original_name="Eptesicus",
        author_tags=(),
        year="1820",
        taxon=Taxon.virtual(rank=Rank.subgenus),
    )
    ids = {12018491: "6122"}
    assert stringify_name_for_mdd(name, set(), ids) == "Eptesicus, 1820 [6122]"
    ids[11518491] = "11974"
    assert stringify_name_for_mdd(name, set(), ids) == "Eptesicus, 1820 [11974]"


@pytest.mark.parametrize("dry_run", [True, False])
def test_higher_reranking_preserves_synonym_id(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *, dry_run: bool
) -> None:
    worksheet = Mock()
    worksheet.get.return_value = [
        ["MDD_syn_ID", "Hesp_id", "MDD_original_combination", "MDD_validity"],
        ["6124", "12018496", "Amblyotus", "synonym"],
    ]
    client = Mock()
    client.open.return_value.get_worksheet_by_id.return_value = worksheet
    monkeypatch.setattr(gspread, "oauth", Mock(return_value=client))
    monkeypatch.setattr(
        mdd_names, "get_options", Mock(return_value=Mock(data_path=tmp_path))
    )
    monkeypatch.setattr(mdd_names, "_get_mammalia", Taxon.virtual)
    name = Mock(
        id=18496,
        status=Status.synonym,
        taxon=Taxon.virtual(rank=Rank.subgenus),
        nomenclature_status=NomenclatureStatus.available,
    )
    monkeypatch.setattr(
        export, "get_names_for_export", Mock(side_effect=[[], [], [name]])
    )
    monkeypatch.setattr(mdd_diff, "get_need_initials_authors", Mock(return_value=set()))
    get_row = Mock(
        return_value={
            "Hesp_original_combination": "Amblyotus",
            "Hesp_validity": "synonym",
        }
    )
    monkeypatch.setattr(mdd_names, "get_hesp_row", get_row)
    monkeypatch.setattr(getinput, "choose_one_by_name", Mock(return_value="mdd_edit"))
    yes_no = Mock(return_value=False)
    monkeypatch.setattr(getinput, "yes_no", yes_no)

    mdd_names.run(higher=True, dry_run=dry_run)

    yes_no.assert_not_called()
    assert get_row.call_args.args[2][11518496] == "6124"
    worksheet.append_rows.assert_not_called()
    worksheet.delete_rows.assert_not_called()
    if dry_run:
        worksheet.update_cells.assert_not_called()
    else:
        worksheet.update_cells.assert_called_once()
        cells = worksheet.update_cells.call_args.args[0]
        assert (
            [(cell.row, cell.col, cell.value) for cell in cells]
            == [(2, 2, 11518496)]
        )


@pytest.mark.parametrize("status", [Status.nomen_dubium, Status.species_inquirenda])
def test_doubtful_subspecies_keeps_valid_species(status: Status) -> None:
    genus = Taxon.virtual(
        rank=Rank.genus, valid_name="Cuon", base_name=Name.virtual(status=Status.valid)
    )
    species = Taxon.virtual(
        rank=Rank.species,
        valid_name="Cuon alpinus",
        base_name=Name.virtual(status=Status.valid),
        parent=genus,
    )
    doubtful = Taxon.virtual(
        rank=Rank.subspecies, base_name=Name.virtual(status=status), parent=species
    )
    assert (
        mdd_names.get_mdd_like_species_name(Name.virtual(taxon=doubtful))
        == "Cuon alpinus"
    )
    unplaced = Taxon.virtual(
        rank=Rank.species, base_name=Name.virtual(status=status), parent=genus
    )
    assert (
        mdd_names.get_mdd_like_species_name(Name.virtual(taxon=unplaced))
        == "Cuon incertae_sedis"
    )
