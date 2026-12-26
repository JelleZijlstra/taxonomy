"""Notes for auto-gsheet updating:

- Use https://pypi.org/project/gspread/
- Take a backup of the sheet before any changes
- Generate a summary file with changes applied
- For each category of changes, first show them all and ask whether to apply them all
  at once. If yes, apply them. Else, ask whether to go over them one by one.
- For new names, first get the max() of the existing MDD ids and start from there.

To set up gspread, follow the instructions in https://docs.gspread.org/en/latest/oauth2.html#oauth-client-id
to get an OAuth client id. The tokens appears to expire after a week. To refresh, delete
 ~/.config/gspread/authorized_user.json and run this script. It will open a web browser with a flow  to
 re-authorize the token. Go through the flow, and then the script should run successfully.

You can also create the whole token from scratch again:

- Go to https://console.cloud.google.com/apis/api/sheets.googleapis.com/credentials?authuser=1&project=directed-tracer-123911&supportedpurview=project
- Add an "OAuth 2.0 Client ID" credential for a desktop app
- Download the credentials and put them in ~/.config/gspread/credentials.json
- Delete ~/.config/gspread/authorized_user.json
- Run this script with --gspread-test to re-authorize. Make sure to fix cell A1 in the MDD sheet back afterwards.

"""

import argparse
import csv
import datetime
import enum
import functools
import itertools
import math
import subprocess
import sys
import time
from collections import Counter, defaultdict
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import google.auth.exceptions
import gspread
import httpx
import Levenshtein

from scripts import mdd_diff, mdd_taxa
from taxonomy import coordinates, getinput
from taxonomy.config import get_options, is_network_available
from taxonomy.db import coordinate_lint, export, helpers, models
from taxonomy.db.constants import (
    AgeClass,
    ArticleKind,
    ArticleType,
    Group,
    NomenclatureStatus,
    Rank,
    Status,
)
from taxonomy.db.models import Article, Name, Region, Taxon
from taxonomy.db.models.classification_entry.ce import (
    ClassificationEntry,
    ClassificationEntryTag,
)
from taxonomy.db.models.name import NameTag, TypeTag
from taxonomy.upsheeter import batched, pprint_nonempty

LIMIT_AUTH_LINKS = False

MDD_ARTICLE_ID = 67057
MAX_NAME_USAGES_LENGTH = 30_000
MAX_REGION_EXTENT_KM = 1_500
MDD_COORDINATE_TOLERANCE = 0.000001  # Degrees, about 11 cm of latitude.
COORDINATE_COLUMNS = ("MDD_type_latitude", "MDD_type_longitude")


@functools.cache
def resolve_hesp_id(hesp_id_str: str) -> int | None:
    if hesp_id_str:
        return int(hesp_id_str)
    return None


def _valid_species(taxon: Taxon) -> Taxon | None:
    # A dubious subspecies can still have an unambiguous species assignment.
    try:
        species = taxon.parent_of_rank(Rank.species)
    except ValueError:
        return None
    return species if species.base_name.status is Status.valid else None


def get_mdd_like_species_name(name: Name) -> str:
    if species := _valid_species(name.taxon):
        return species.valid_name
    if name.taxon.base_name.status is Status.valid:
        return ""
    try:
        genus = name.taxon.parent_of_rank(Rank.genus)
    except ValueError:
        genus = None
    if genus is not None and genus.base_name.status is Status.valid:
        return f"{genus.valid_name} incertae_sedis"
    return "incertae_sedis incertae_sedis"


SYNONYM_VALIDITIES = {"synonym", "name_combination", "variant_spelling", "reranking"}


def get_mdd_status(name: Name, maybe_taxon: Taxon | None = None) -> str:
    match name.status:
        case Status.valid:
            if maybe_taxon is not None:
                return maybe_taxon.rank.name.strip("_")
            match name.taxon.rank:
                case Rank.subspecies:
                    if name.taxon.parent.base_name == name:
                        return "species"
                    return "synonym"
                case rank:
                    return rank.name.strip("_")
        case Status.synonym:
            if name.taxon.base_name.status is not Status.valid:
                return name.taxon.base_name.status.name
            match name.nomenclature_status:
                case NomenclatureStatus.name_combination:
                    return "name_combination"
                case NomenclatureStatus.reranking:
                    return "reranking"
                case (
                    NomenclatureStatus.variant
                    | NomenclatureStatus.incorrect_original_spelling
                    | NomenclatureStatus.incorrect_subsequent_spelling
                    | NomenclatureStatus.justified_emendation
                    | NomenclatureStatus.unjustified_emendation
                    | NomenclatureStatus.as_emended
                    | NomenclatureStatus.mandatory_change
                ):
                    return "variant_spelling"
                case _:
                    return "synonym"
        case _:
            return name.status.name


def get_type_locality_country_and_subregion(nam: Name) -> tuple[str, str, str]:
    if nam.type_locality is None:
        return "", "", ""
    regions = mdd_taxa.get_type_locality_region_path(nam.type_locality.region)
    match len(regions):
        case 1:
            return regions[0], "", ""
        case 2:
            return regions[0], regions[1], ""
        case _:
            # Use the lowest-level region for the third one, as it's
            # usually more interesting than the third-level one.
            return regions[0], regions[1], regions[-1]


TYPE_DATA_TAGS = (
    NameTag.NomenNovumFor,
    NameTag.JustifiedEmendationOf,
    NameTag.UnjustifiedEmendationOf,
    NameTag.IncorrectOriginalSpellingOf,
    NameTag.IncorrectSubsequentSpellingOf,
    NameTag.NameCombinationOf,
    NameTag.MandatoryChangeOf,
    NameTag.SubsequentUsageOf,
    NameTag.RerankingOf,
)


def get_names_for_type_data(name: Name) -> list[Name]:
    """Trace a nomen novum's type sources, retaining each name's source tags.

    MisidentificationOf and UnavailableVersionOf do not establish shared types,
    so do not use the default variant resolver's broader set of relationships.
    """
    names = [name]
    if name.nomenclature_status is not NomenclatureStatus.nomen_novum:
        return names
    seen = {name}
    while (target := names[-1].get_variant_base_name(TYPE_DATA_TAGS)) is not None:
        if target in seen:
            raise ValueError(f"cycle in type-data links for Name {name.id}")
        names.append(target)
        seen.add(target)
    return names


def get_name_for_type_locality(names: Sequence[Name]) -> Name:
    """Keep an existing locality; otherwise prefer the original name's locality."""
    immediate = names[1] if len(names) > 1 else names[0]
    if immediate.type_locality is not None:
        return immediate
    return next(
        (nam for nam in reversed(names[1:]) if nam.type_locality is not None), immediate
    )


def get_name_for_type_specimen(names: Sequence[Name]) -> Name:
    immediate = names[1] if len(names) > 1 else names[0]
    if immediate.type_specimen:
        return immediate
    return next((nam for nam in reversed(names[2:]) if nam.type_specimen), immediate)


def get_authority_link(nam: Name) -> str:
    tags = nam.get_tags(nam.type_tags, TypeTag.AuthorityPageLink)
    return " | ".join(sorted({tag.url for tag in tags}))


def get_type_specimen_link(nam: Name) -> str:
    tags = nam.get_tags(nam.type_tags, TypeTag.TypeSpecimenLinkFor)
    return " | ".join(sorted({tag.url for tag in tags}))


def get_nomenclature_status_string(nam: Name) -> str:
    applicable = models.name.lint.tags.get_sorted_applicable_statuses(nam)
    if not applicable:
        return "available"
    return " | ".join(status.name for status in applicable)


VARIANT_OF_TAGS = (
    NameTag.UnjustifiedEmendationOf,
    NameTag.IncorrectSubsequentSpellingOf,
    NameTag.NomenNovumFor,
    NameTag.VariantOf,
    NameTag.MandatoryChangeOf,
    NameTag.IncorrectOriginalSpellingOf,
    NameTag.SubsequentUsageOf,
    NameTag.JustifiedEmendationOf,
    NameTag.NameCombinationOf,
    NameTag.MisidentificationOf,
    NameTag.RerankingOf,
)
HOMONYM_TAGS = (
    NameTag.PreoccupiedBy,
    NameTag.PrimaryHomonymOf,
    NameTag.SecondaryHomonymOf,
    NameTag.PermanentlyReplacedSecondaryHomonymOf,
)


def get_tag_targets(nam: Name, tags: tuple[type[NameTag], ...]) -> Iterable[Name]:
    for tag in nam.tags:
        if isinstance(tag, tags):
            yield tag.name


@functools.cache
def _get_mammalia() -> Taxon:
    return Taxon.get(rank=Rank.class_, valid_name="Mammalia")


def stringify_name_for_mdd(
    nam: Name, need_initials: set[str], hesp_id_to_mdd_id: dict[int, str]
) -> str:
    parts = []
    if nam.corrected_original_name is not None:
        parts.append(nam.corrected_original_name)
    else:
        parts.append(nam.root_name)
    if nam.author_tags:
        parts.append(" ")
        parts.append(mdd_diff.get_mdd_style_authority(nam, need_initials))
    if nam.year:
        parts.append(", ")
        parts.append(nam.year[:4])
    taxon = nam.taxon
    combined_id = combine_rank_and_id(taxon.rank, nam.id)
    if nam.id in hesp_id_to_mdd_id:
        parts.append(f" [{hesp_id_to_mdd_id[nam.id]}]")
    elif combined_id in hesp_id_to_mdd_id:
        parts.append(f" [{hesp_id_to_mdd_id[combined_id]}]")
    elif taxon.rank is Rank.subgenus and (
        genus_id := hesp_id_to_mdd_id.get(combine_rank_and_id(Rank.genus, nam.id))
    ):
        # Keep references to the same name while its nominotypical subgenus
        # is still awaiting an MDD synonym ID.
        parts.append(f" [{genus_id}]")
    elif not taxon.is_child_of(_get_mammalia()):
        parts.append(" [nonmammal]")
    elif taxon.age in (AgeClass.holocene, AgeClass.fossil) or taxon.age.is_ichno():
        parts.append(" [fossil]")
    return "".join(parts)


def get_tag_targets_string(
    nam: Name,
    tags: tuple[type[NameTag], ...],
    need_initials: set[str],
    hesp_id_to_mdd_id: dict[int, str],
) -> str:
    nams = get_tag_targets(nam, tags)
    return " | ".join(
        stringify_name_for_mdd(nam, need_initials, hesp_id_to_mdd_id) for nam in nams
    )


def get_authority_parens(nam: Name) -> str:
    match nam.should_parenthesize_authority():
        case None:
            if nam.corrected_original_name is not None:
                # probably some weird name that is not the current genus name
                return "1"
            return "?"
        case True:
            return "1"
        case False:
            return "0"
    assert False, "unreachable"


def _has_electronic_volumes(work: Article) -> bool:
    # Separately issued parts may be bound in a different order across
    # volumes. Count only books, since individual chapters can also have PDFs.
    if work.type is not ArticleType.BOOK or work.has_tag(
        models.article.ArticleTag.Incomplete
    ):
        return False
    volumes = [child for child in work.get_children() if child.type is ArticleType.BOOK]
    return len(volumes) > 1 and all(
        volume.has_pdf() and not volume.has_tag(models.article.ArticleTag.Incomplete)
        for volume in volumes
    )


def _citation_availability(article: Article) -> ArticleKind:
    """Report holdings even when the cited part has no mapped PDF pages."""
    seen: set[int] = set()
    while True:
        if article.id in seen:
            raise ValueError("Cycle in Article parent chain")
        seen.add(article.id)
        kind = article.get_effective_kind()
        if kind is not ArticleKind.part:
            return kind
        if article.parent is None:
            return ArticleKind.no_copy
        if article.type is ArticleType.PART and _has_electronic_volumes(article.parent):
            return ArticleKind.electronic
        article = article.parent


def get_citation_kind(name: Name) -> str:
    if name.original_citation is None:
        return ""
    kind = _citation_availability(name.original_citation).name
    if name.original_citation.has_tag(models.article.ArticleTag.NonOriginal):
        kind += " (non-original)"
    if name.original_citation.has_tag(models.article.ArticleTag.Incomplete):
        kind += " (incomplete)"
    return kind


def get_type_specimen(nam: Name) -> str:
    if nam.type_specimen:
        return nam.type_specimen
    elif nam.collection:
        return f"{nam.collection.label} (number not known)"
    return ""


def _parse_type_locality_coordinates(
    latitude: str, longitude: str
) -> tuple[str, str] | None:
    try:
        _, parsed_latitude = coordinate_lint.standardize_coordinate_interval(
            latitude, is_latitude=True
        )
        _, parsed_longitude = coordinate_lint.standardize_coordinate_interval(
            longitude, is_latitude=False
        )
    except helpers.InvalidCoordinates:
        return None
    return (
        _format_mdd_coordinate(parsed_latitude.minimum, parsed_latitude.maximum),
        _format_mdd_coordinate(parsed_longitude.minimum, parsed_longitude.maximum),
    )


def _format_mdd_coordinate(start: float, end: float) -> str:
    if start == end:
        return _format_mdd_coordinate_number(start)
    return (
        f"({_format_mdd_coordinate_number(start)} to "
        f"{_format_mdd_coordinate_number(end)})"
    )


def _format_mdd_coordinate_number(value: float) -> str:
    return f"{value:.6f}".rstrip("0").rstrip(".")


def _parse_mdd_coordinate(
    text: str, *, is_latitude: bool
) -> tuple[str, coordinate_lint.CoordinateInterval] | None:
    text = text.strip().replace("−", "-")
    if text.startswith("(") and text.endswith(")"):
        text = text[1:-1]
    try:
        return coordinate_lint.standardize_coordinate_interval(
            text, is_latitude=is_latitude
        )
    except helpers.InvalidCoordinates:
        return None


def _mdd_coordinates_match(first: str, second: str, *, is_latitude: bool) -> bool:
    first_parsed = _parse_mdd_coordinate(first, is_latitude=is_latitude)
    second_parsed = _parse_mdd_coordinate(second, is_latitude=is_latitude)
    if first_parsed is None or second_parsed is None:
        return False
    first_interval = first_parsed[1]
    second_interval = second_parsed[1]
    start_difference = first_interval.minimum - second_interval.minimum
    end_difference = first_interval.maximum - second_interval.maximum
    if not is_latitude:
        first_span = coordinates.longitude_span(
            first_interval.minimum, first_interval.maximum
        )
        second_span = coordinates.longitude_span(
            second_interval.minimum, second_interval.maximum
        )
        # Similar endpoints alone can describe complementary arcs.
        if abs(first_span - second_span) >= 2 * MDD_COORDINATE_TOLERANCE:
            return False
        start_difference = math.remainder(start_difference, 360)
        end_difference = math.remainder(end_difference, 360)
    return (
        abs(start_difference) < MDD_COORDINATE_TOLERANCE
        and abs(end_difference) < MDD_COORDINATE_TOLERANCE
    )


@functools.lru_cache(maxsize=256)
def _get_region_polygon_coordinates(
    region: Region, *, allow_network: bool
) -> tuple[str, str]:
    try:
        boundary = coordinate_lint.get_direct_region_boundary(
            region, allow_network=allow_network
        )
    except (httpx.HTTPError, TypeError, ValueError) as exc:
        print(f"Could not load the boundary of {region.name}: {exc}", file=sys.stderr)
        return "", ""
    if boundary is None or not (geometry := boundary.result.geometry):
        return "", ""
    west, south, east, north = coordinates.geometry_bounds(geometry)
    latitude_nearest_equator = max(south, min(0, north))
    height_km = coordinate_lint.EARTH_RADIUS_KM * math.radians(north - south)
    width_km = (
        coordinate_lint.EARTH_RADIUS_KM
        * math.radians(coordinates.longitude_span(west, east))
        * math.cos(math.radians(latitude_nearest_equator))
    )
    if max(height_km, width_km) > MAX_REGION_EXTENT_KM:
        return "", ""
    return (_format_mdd_coordinate(south, north), _format_mdd_coordinate(west, east))


def get_type_locality_coordinates(
    names_for_tags: Sequence[Name], name_for_types: Name
) -> tuple[str, str]:
    """Return type-locality coordinates, falling back to a whole Region's bounds."""
    coordinates: tuple[str, str] | None = None
    for name in names_for_tags:
        for tag in name.type_tags:
            if isinstance(tag, TypeTag.Coordinates):
                parsed = _parse_type_locality_coordinates(tag.latitude, tag.longitude)
                if parsed is not None:
                    coordinates = parsed
    if coordinates is not None:
        return coordinates

    partial_locations = {
        tag.location.id: tag.location
        for name in names_for_tags
        for tag in name.type_tags
        if isinstance(tag, TypeTag.PartialTypeLocality)
    }
    if partial_locations:
        partial_extent: coordinate_lint.CoordinateExtent | None = None
        for location in partial_locations.values():
            if location.latitude is None or location.longitude is None:
                return "", ""
            extent = coordinate_lint.make_extent(location.latitude, location.longitude)
            if extent is None:
                return "", ""
            partial_extent = (
                extent if partial_extent is None else partial_extent.union(extent)
            )
        assert partial_extent is not None
        return (
            _format_mdd_coordinate(
                partial_extent.latitude.minimum, partial_extent.latitude.maximum
            ),
            _format_mdd_coordinate(
                partial_extent.longitude.minimum, partial_extent.longitude.maximum
            ),
        )

    location = name_for_types.type_locality
    if location is None:
        return "", ""
    if location.latitude is not None and location.longitude is not None:
        return _parse_type_locality_coordinates(
            location.latitude, location.longitude
        ) or ("", "")
    if (
        location.latitude is None
        and location.longitude is None
        and location.is_region_wide()
    ):
        return _get_region_polygon_coordinates(
            location.region, allow_network=is_network_available()
        )
    return "", ""


OMITTED_COLUMNS = {
    "MDD_old_type_locality",
    "MDD_emended_type_locality",
    "MDD_comments",
    "MDD_subspecificEpithet",
    # Identifiers
    "MDD_syn_ID",
    "Hesp_id",
}


def get_hesp_row(
    name: Name,
    need_initials: set[str],
    hesp_id_to_mdd_id: dict[int, str],
    maybe_taxon: Taxon | None,
) -> dict[str, Any]:
    row = {}
    row["Hesp_species"] = get_mdd_like_species_name(name)
    row["Hesp_group"] = name.group.name
    row["Hesp_taxon"] = (
        maybe_taxon.valid_name if maybe_taxon is not None else name.taxon.valid_name
    )
    row["Hesp_root_name"] = name.root_name
    mdd_style_author = mdd_diff.get_mdd_style_authority(name, need_initials)
    row["Hesp_author"] = mdd_style_author
    row["Hesp_year"] = name.year[:4] if name.year else ""
    row["Hesp_authority_parentheses"] = get_authority_parens(name)
    row["Hesp_validity"] = get_mdd_status(name, maybe_taxon)
    row["Hesp_original_combination"] = name.original_name or ""
    row["Hesp_normalized_original_combination"] = name.corrected_original_name or ""
    row["Hesp_original_rank"] = (
        name.original_rank.name if name.original_rank is not None else ""
    )

    # Nomenclature status
    row["Hesp_nomenclature_status"] = get_nomenclature_status_string(name)
    row["Hesp_variant_of"] = get_tag_targets_string(
        name, VARIANT_OF_TAGS, need_initials, hesp_id_to_mdd_id
    )
    row["Hesp_senior_homonym"] = get_tag_targets_string(
        name, HOMONYM_TAGS, need_initials, hesp_id_to_mdd_id
    )

    # Citation
    if name.verbatim_citation is not None:
        row["Hesp_unchecked_authority_citation"] = name.verbatim_citation
    elif name.original_citation is not None:
        row["Hesp_unchecked_authority_citation"] = "NA"
    else:
        row["Hesp_unchecked_authority_citation"] = ""
    cg = name.get_citation_group()
    row["Hesp_citation_group"] = cg.name if cg else ""
    row["Hesp_authority_page"] = (
        name.page_described.replace("@", "") if name.page_described is not None else ""
    )
    authority_link = get_authority_link(name)
    row["Hesp_authority_page_link"] = authority_link
    if name.original_citation is not None:
        url = name.original_citation.geturl()
        row["Hesp_authority_citation"] = models.article.citations.citepaper(
            name.original_citation,
            include_url=False,
            romanize_authors=True,
            full_date=True,
        )
    else:
        url = None
        row["Hesp_authority_citation"] = ""
    if not url and (citation := name.get_type_tag(TypeTag.StructuredVerbatimCitation)):
        url = citation.url
    row["Hesp_authority_link"] = url or ""
    row["Hesp_citation_kind"] = get_citation_kind(name)
    if authority_link:
        row["Hesp_unchecked_authority_page_link"] = ""
    elif name.original_citation is None:
        # At most 3
        try:
            candidates = models.name.lint.page_link.get_candidate_bhl_pages(name)
            unchecked_links = " | ".join(
                sorted(page.page_url for page in candidates)[:3]
            )
        except httpx.ReadTimeout:
            # We'll fill up the cache eventually
            unchecked_links = ""
        row["Hesp_unchecked_authority_page_link"] = unchecked_links

    names_for_tags = get_names_for_type_data(name)
    name_for_types = get_name_for_type_specimen(names_for_tags)
    name_for_locality = get_name_for_type_locality(names_for_tags)

    # Type locality
    # Omit: MDD_old_type_locality
    # Omit: MDD_emended_type_locality
    verbatim_tl = []
    emended_tl = []
    citation_details = []
    row["Hesp_type_latitude"], row["Hesp_type_longitude"] = (
        get_type_locality_coordinates(names_for_tags, name_for_locality)
    )
    for nam in names_for_tags:
        for tag in nam.type_tags:
            if isinstance(tag, TypeTag.LocationDetail):
                if tag.source == nam.original_citation:
                    verbatim_tl.append(tag.text)
                elif tag.source.id == MDD_ARTICLE_ID:
                    pass  # ignore
                else:
                    citation = ", ".join(tag.source.romanized_taxonomic_authority())
                    emended_tl.append(f'"{tag.text}" ({citation})')
            elif isinstance(tag, TypeTag.CitationDetail):
                citation = ", ".join(tag.source.romanized_taxonomic_authority())
                citation_details.append(f'"{tag.text}" ({citation})')
    row["Hesp_sourced_unverified_citations"] = " | ".join(citation_details)

    if verbatim_tl:
        row["Hesp_original_type_locality"] = " | ".join(verbatim_tl)
    if emended_tl:
        row["Hesp_unchecked_type_locality"] = " | ".join(emended_tl)
    (
        row["Hesp_type_country"],
        row["Hesp_type_subregion"],
        row["Hesp_type_subregion2"],
    ) = get_type_locality_country_and_subregion(name_for_locality)

    # Type specimen
    row["Hesp_holotype"] = get_type_specimen(name_for_types)
    row["Hesp_type_kind"] = (
        name_for_types.species_type_kind.name
        if name_for_types.species_type_kind
        else ""
    )
    row["Hesp_type_specimen_link"] = get_type_specimen_link(name_for_types)

    # Higher classification
    taxon = maybe_taxon if maybe_taxon is not None else name.taxon
    order = taxon.get_derived_field("order")
    if order is not None and order.rank is Rank.order:
        row["Hesp_order"] = order.valid_name
    elif taxon.rank < Rank.order:
        row["Hesp_order"] = "incertae_sedis"
    else:
        row["Hesp_order"] = "NA"
    family = taxon.get_derived_field("family")
    if family is not None and family.rank is Rank.family:
        row["Hesp_family"] = family.valid_name
    elif taxon.rank < Rank.family:
        row["Hesp_family"] = "incertae_sedis"
    else:
        row["Hesp_family"] = "NA"
    try:
        genus = taxon.parent_of_rank(Rank.genus)
    except ValueError:
        genus = None
    if genus is not None and genus.base_name.status is Status.valid:
        row["Hesp_genus"] = genus.valid_name
    elif taxon.rank <= Rank.genus:
        row["Hesp_genus"] = "incertae_sedis"
    else:
        row["Hesp_genus"] = "NA"
    species = _valid_species(taxon)
    if species is None:
        row["Hesp_specificEpithet"] = "incertae_sedis"
    else:
        row["Hesp_specificEpithet"] = species.base_name.root_name
    # TODO
    # if nam.taxon.rank is Rank.subspecies:
    #     row["Hesp_subspecificEpithet"] = nam.taxon.valid_name.split()[-1]
    # else:
    #     row["Hesp_subspecificEpithet"] = "NA"
    row["Hesp_species_id"] = ""
    if species is not None:
        for tag in species.tags:
            if isinstance(tag, models.tags.TaxonTag.MDD):
                row["Hesp_species_id"] = tag.id
                break
    row["Hesp_name_usages"] = _format_name_usages(
        _stringify_ce(ce)
        for ce in sorted(
            name.classification_entries, key=lambda ce: ce.article.get_date_object()
        )
    )

    # Other
    # TODO: MDD_subspecificEpithet
    # TODO: MDD_comments
    return {key: value.replace("\\ ", " ") for key, value in row.items()}


def _format_name_usages(usages: Iterable[str]) -> str:
    """Keep a prefix of distinct usages, leaving room for the omitted count."""
    parts = list(dict.fromkeys(usages))
    separator = " | "
    length = sum(map(len, parts)) + len(separator) * max(0, len(parts) - 1)
    if length <= MAX_NAME_USAGES_LENGTH:
        return separator.join(parts)

    total = len(parts)
    while parts:
        length -= len(parts.pop())
        if parts:
            length -= len(separator)
        suffix = f"{total - len(parts)} omitted"
        if length + len(separator) + len(suffix) <= MAX_NAME_USAGES_LENGTH:
            break
    return separator.join([*parts, f"{total - len(parts)} omitted"])


def _stringify_ce(ce: ClassificationEntry) -> str:
    page_links = [
        tag.url for tag in ce.get_tags(ce.tags, ClassificationEntryTag.PageLink)
    ]
    author, year = ce.article.romanized_taxonomic_authority()
    if ce.page:
        year = f"{year}:{ce.page}"
    if page_links:
        year = f"{year}, {', '.join(page_links)}"
    return f"{author} ({year}) (information at {ce.article.get_absolute_url()})"


class DifferenceKind(enum.StrEnum):
    missing_in_mdd = "missing in MDD"
    missing_in_hesp = "missing in Hesp"
    differences = "differences"


@dataclass
class FixableDifference:
    row_idx: int
    col_idx: int
    explanation: str | None
    mdd_column: str
    hesp_value: str
    mdd_value: str
    hesp_row: dict[str, str] = field(repr=False)
    mdd_row: dict[str, str] = field(repr=False)
    hesp_name: Name
    paired_coordinate: FixableDifference | None = field(default=None, repr=False)

    def cells(self) -> Iterable[FixableDifference]:
        yield self
        if self.paired_coordinate is not None:
            yield self.paired_coordinate

    def is_disposable_name(self) -> bool:
        return self.hesp_name.nomenclature_status in (
            NomenclatureStatus.name_combination,
            NomenclatureStatus.incorrect_subsequent_spelling,
            NomenclatureStatus.reranking,
        )

    def summary(self) -> str:
        if self.explanation is None:
            return f"{self.hesp_value} (H) / {self.mdd_value} (M) [{self.hesp_name}]"
        return f"{self.explanation}: {self.hesp_value} (H) / {self.mdd_value} (M) [{self.hesp_name}]"

    def print(self) -> None:
        if self.mdd_column in COORDINATE_COLUMNS:
            print(f"- Type locality coordinates ({self.hesp_name})")
            for label, row, prefix in (
                ("H", self.hesp_row, "Hesp"),
                ("M", self.mdd_row, "MDD"),
            ):
                lat = row.get(f"{prefix}_type_latitude", "")
                lon = row.get(f"{prefix}_type_longitude", "")
                print(f"    - {label}: {lat} / {lon}")
            return
        expl = f": {self.explanation}" if self.explanation else ""
        print(f"- {self.mdd_column}{expl} ({self.hesp_name})")
        if self.hesp_value:
            print(f"    - H: {self.hesp_value}")
        if self.mdd_value:
            print(f"    - M: {self.mdd_value}")

    @property
    def kind(self) -> DifferenceKind:
        if not self.hesp_value:
            return DifferenceKind.missing_in_hesp
        if not self.mdd_value:
            return DifferenceKind.missing_in_mdd
        return DifferenceKind.differences

    def apply_to_hesp(self, *, dry_run: bool) -> None:
        match self.mdd_column:
            case "MDD_authority_link":
                if self.hesp_name.original_citation is None:
                    print(f"{self}: skip applying because no original citation")
                    return
                print(
                    f"{self}: set url to {self.mdd_value} for {self.hesp_name.original_citation}"
                )
                if not dry_run:
                    self.hesp_name.original_citation.url = self.mdd_value
            case "MDD_authority_page_link":
                for text in self.mdd_value.split(" | "):
                    if self.hesp_name.page_described is None:
                        tag = models.name.TypeTag.AuthorityPageLink(
                            url=text, confirmed=True, page=""
                        )
                    else:
                        pages = list(
                            models.name.page.get_unique_page_text(
                                self.hesp_name.page_described
                            )
                        )
                        if len(pages) == 1:
                            tag = models.name.TypeTag.AuthorityPageLink(
                                url=text, confirmed=True, page=pages[0]
                            )
                        else:
                            tag = models.name.TypeTag.AuthorityPageLink(
                                url=text, confirmed=True, page=""
                            )
                    print(f"{self}: add tag {tag}")
                    if not dry_run:
                        self.hesp_name.add_type_tag(tag)

            case "MDD_authority_page":
                print(
                    f"{self}: page_described {self.hesp_name.page_described!r} -> {self.mdd_value!r}"
                )
                if not dry_run:
                    self.hesp_name.page_described = self.mdd_value

            case "MDD_unchecked_authority_citation":
                print(
                    f"{self}: verbatim_citation {self.hesp_name.verbatim_citation!r} -> {self.mdd_value!r}"
                )
                if not dry_run:
                    self.hesp_name.verbatim_citation = self.mdd_value

            case "MDD_type_latitude" | "MDD_type_longitude":
                parsed_latitude = _parse_mdd_coordinate(
                    self.mdd_row.get("MDD_type_latitude", ""), is_latitude=True
                )
                parsed_longitude = _parse_mdd_coordinate(
                    self.mdd_row.get("MDD_type_longitude", ""), is_latitude=False
                )
                if parsed_latitude is not None and parsed_longitude is not None:
                    latitude = parsed_latitude[0]
                    longitude = parsed_longitude[0]

                    tags = [
                        TypeTag.LocationDetail(
                            f"[Coordinates as given in MDD: {latitude}, {longitude}]",
                            Article(MDD_ARTICLE_ID),
                        ),
                        TypeTag.Coordinates(latitude, longitude),
                    ]
                    print(f"{self}: add tags {tags}")
                    if not dry_run:
                        for tag in tags:
                            self.hesp_name.add_type_tag(tag)
                else:
                    print(f"{self}: skip applying because no valid coordinates")

            case _:
                print(
                    f"{self}: skip applying because no action defined for {self.mdd_column}"
                )

    def get_adt_callbacks(self) -> getinput.CallbackMap:
        callbacks = {**self.hesp_name.get_wrapped_adt_callbacks()}
        if self.mdd_column in ("MDD_authority_link", "MDD_authority_page_link"):
            if self.hesp_value:
                callbacks["open_hesp"] = functools.partial(_open_urls, self.hesp_value)
            if self.mdd_value:
                callbacks["open_mdd"] = functools.partial(_open_urls, self.mdd_value)
        return callbacks


def _open_urls(urls: str) -> None:
    for url in urls.split(" | "):
        subprocess.run(["open", url], check=False)


def compare_column(
    hesp_row: dict[str, str],
    mdd_row: dict[str, str],
    *,
    hesp_name: Name,
    mdd_column: str,
    compare_func: Callable[[str, str], object] | None = Levenshtein.distance,
    counts: dict[str, int],
    row_idx: int,
    col_idx: int,
) -> FixableDifference | None:
    mdd_value = mdd_row.get(mdd_column, "")
    hesp_column = mdd_column.replace("MDD", "Hesp")
    hesp_value = hesp_row.get(hesp_column, "")
    match (bool(hesp_value), bool(mdd_value)):
        case (True, False):
            counts[f"{mdd_column} missing in MDD"] += 1
            explanation: str | None = "H only"
        case (False, True):
            counts[f"{mdd_column} missing in Hesperomys"] += 1
            explanation = "M only"
        case (True, True):
            if hesp_value != mdd_value:
                if (
                    LIMIT_AUTH_LINKS
                    and mdd_column == "MDD_authority_link"
                    and "biodiversitylibrary.org" not in hesp_value
                    and "//doi.org" not in hesp_value
                ):
                    return None
                if compare_func is not None:
                    extra = compare_func(hesp_value, mdd_value)
                    explanation = f"{extra}: {hesp_value} (H) / {mdd_value} (M)"
                else:
                    explanation = None
                counts[f"{mdd_column} differences"] += 1
            else:
                return None
        case (False, False):
            return None
    return FixableDifference(
        row_idx=row_idx,
        col_idx=col_idx,
        explanation=explanation,
        mdd_column=mdd_column,
        hesp_value=hesp_value,
        mdd_value=mdd_value,
        hesp_row=hesp_row,
        mdd_row=mdd_row,
        hesp_name=hesp_name,
    )


def compare_coordinates(
    hesp_row: dict[str, str],
    mdd_row: dict[str, str],
    *,
    hesp_name: Name,
    counts: dict[str, int],
    row_idx: int,
    column_to_idx: dict[str, int],
) -> FixableDifference | None:
    if not all(column in column_to_idx for column in COORDINATE_COLUMNS):
        return None
    pairs = [
        (hesp_row.get(column.replace("MDD", "Hesp"), ""), mdd_row.get(column, ""))
        for column in COORDINATE_COLUMNS
    ]
    if all(
        hesp == mdd or _mdd_coordinates_match(hesp, mdd, is_latitude=index == 0)
        for index, (hesp, mdd) in enumerate(pairs)
    ):
        return None
    diffs = []
    for column in COORDINATE_COLUMNS:
        if diff := compare_column(
            hesp_row,
            mdd_row,
            hesp_name=hesp_name,
            mdd_column=column,
            compare_func=None,
            counts=counts,
            row_idx=row_idx,
            col_idx=column_to_idx[column],
        ):
            diffs.append(diff)
    first, *others = diffs
    if others:
        first.paired_coordinate = others[0]
    return first


def compare_year(hesp_year: str, mdd_year: str) -> int:
    try:
        return abs(int(hesp_year) - int(mdd_year))
    except ValueError:
        return 1000


COLUMN_RENAMES = {"MDD original combination": "MDD_original_combination"}
REMOVED_COLUMNS = {"citation_status", "author_status", "type_locality_status"}


def process_value_for_sheets(value: str) -> str | int:
    if value.isdigit():
        return int(value)
    return value


def run_gspread_test() -> None:
    options = get_options()
    gc = gspread.oauth()
    sheet = gc.open(options.mdd_sheet)
    worksheet = sheet.get_worksheet_by_id(options.mdd_worksheet_gid)
    worksheet.update_cell(1, 1, "MDD_syn_ID_test")


def _higher_name_rank(hesp_id: int, validity: str) -> Rank | None:
    validity = validity.lower()
    # Accept the earlier spelling while sheets are being migrated.
    if validity in SYNONYM_VALIDITIES or validity == "misspelling":
        try:
            return Name(hesp_id).taxon.rank
        except Name.DoesNotExist:
            return None
    return Rank.__members__.get(validity)


def combine_rank_and_id(rank: Rank, id: int) -> int:
    value = f"{rank.value + 100}{id}"
    return int(value)


def _higher_id_updates(
    rows: Sequence[dict[str, str]],
    hesp_id_to_name: dict[int, tuple[Name, Taxon | None]],
) -> dict[int, int]:
    """Map sheet row numbers to corrected rank-qualified Hesp IDs."""
    # A base name can occur at several ranks. Reserve exact matches across the
    # whole sheet before pairing any rows, regardless of their order.
    sheet_ids = {int(row["Hesp_id"]) for row in rows if row.get("Hesp_id")}
    remaining: defaultdict[int, set[int]] = defaultdict(set)
    for combined_id, (name, _) in hesp_id_to_name.items():
        if combined_id not in sheet_ids:
            remaining[name.id].add(combined_id)

    updates = {}
    unmatched: defaultdict[int, list[int]] = defaultdict(list)
    prefixes = {str(rank.value + 100) for rank in Rank if rank >= Rank.subgenus}
    for row_idx, row in enumerate(rows, start=2):
        hesp_id = resolve_hesp_id(row.get("Hesp_id", ""))
        if hesp_id is None or hesp_id in hesp_id_to_name:
            continue
        # Legacy sheets used bare Name IDs. Match these by validity first.
        if hesp_id in remaining:
            rank = _higher_name_rank(hesp_id, row.get("MDD_validity", ""))
            if rank is not None:
                combined_id = combine_rank_and_id(rank, hesp_id)
                if combined_id in remaining[hesp_id]:
                    updates[row_idx] = combined_id
                    remaining[hesp_id].remove(combined_id)
            continue
        # combine_rank_and_id prepends a three-digit rank to the Name ID.
        value = str(hesp_id)
        if value[:3] in prefixes and value[3:] and not value[3:].startswith("0"):
            unmatched[int(value[3:])].append(row_idx)

    for name_id, row_indices in unmatched.items():
        if len(row_indices) == 1 and len(remaining[name_id]) == 1:
            updates[row_indices[0]] = next(iter(remaining[name_id]))
    return updates


def _warn_duplicate_synonym_ids(rows: Sequence[dict[str, str]]) -> None:
    rows_by_id: defaultdict[int, list[int]] = defaultdict(list)
    for row_number, row in enumerate(rows, start=2):
        cell_value = row.get("MDD_syn_ID", "").strip()
        if cell_value.isdecimal():
            rows_by_id[int(cell_value)].append(row_number)
    for synonym_id, row_numbers in sorted(rows_by_id.items()):
        if len(row_numbers) > 1:
            locations = ", ".join(map(str, row_numbers))
            print(
                f"Warning: duplicate MDD_syn_ID {synonym_id} in sheet rows {locations}",
                file=sys.stderr,
            )


def run(
    *, dry_run: bool = True, max_names: int | None = None, higher: bool = False
) -> None:
    options = get_options()
    backup_path = (
        options.data_path
        / "mdd_names"
        / datetime.datetime.now(tz=datetime.UTC).isoformat()
    )
    backup_path.mkdir(parents=True, exist_ok=True)

    print("downloading MDD names... ")
    try:
        gc = gspread.oauth()
        sheet = gc.open(options.mdd_sheet)
    except google.auth.exceptions.RefreshError:
        print("need to refresh token")
        token_path = Path("~/.config/gspread/authorized_user.json").expanduser()
        token_path.unlink(missing_ok=True)
        gc = gspread.oauth()
        sheet = gc.open(options.mdd_sheet)

    worksheet = sheet.get_worksheet_by_id(
        options.mdd_higher_worksheet_gid if higher else options.mdd_worksheet_gid
    )
    raw_rows = worksheet.get()
    headings = raw_rows[0]
    column_to_idx = {heading: i for i, heading in enumerate(headings, start=1)}
    rows = [dict(zip(headings, row, strict=False)) for row in raw_rows[1:]]
    _warn_duplicate_synonym_ids(rows)
    print(f"done, {len(rows)} found")

    print("backing up MDD names... ")
    with (backup_path / "mdd_names.csv").open("w") as file:
        writer = csv.writer(file)
        for row in raw_rows:
            writer.writerow(row)
    print(f"done, backup at {backup_path}")

    taxon = _get_mammalia()
    higher_id_updates: dict[int, int] = {}
    if higher:
        ages = {AgeClass.extant, AgeClass.recently_extinct}
        hesp_names = [
            name
            for group in [Group.high, Group.family, Group.genus]
            for name in export.get_names_for_export(taxon, ages=ages, group=group)
        ]
        hesp_id_to_name: dict[int, tuple[Name, Taxon | None]] = {}
        for name in hesp_names:
            if name.status.is_base_name():
                for corresponding_taxon in Taxon.select_valid().filter(
                    Taxon.base_name == name
                ):
                    if corresponding_taxon.age in ages:
                        hesp_id_to_name[
                            combine_rank_and_id(corresponding_taxon.rank, name.id)
                        ] = (name, corresponding_taxon)
            else:
                hesp_id_to_name[combine_rank_and_id(name.taxon.rank, name.id)] = (
                    name,
                    name.taxon,
                )
        higher_id_updates = _higher_id_updates(rows, hesp_id_to_name)
    else:
        hesp_names = export.get_names_for_export(
            taxon,
            ages={AgeClass.extant, AgeClass.recently_extinct},
            group=Group.species,
            min_rank_for_age_filtering=Rank.species,
        )
        hesp_id_to_name = {name.id: (name, None) for name in hesp_names}
    # Resolve references to reranked names even in earlier rows.
    hesp_id_to_mdd_id = {
        higher_id_updates.get(row_idx, int(row["Hesp_id"])): row["MDD_syn_ID"]
        for row_idx, row in enumerate(rows, start=2)
        if row.get("Hesp_id")
    }
    need_initials = mdd_diff.get_need_initials_authors(hesp_names)
    unused_hesp_ids = set(hesp_id_to_name.keys())
    counts: dict[str, int] = Counter()
    missing_in_hesp: list[tuple[str, int, dict[str, str]]] = []
    fixable_differences: list[FixableDifference] = []
    max_mdd_id = 0

    for row_idx, mdd_row in getinput.print_every_n(
        enumerate(rows, start=2), label="MDD names"
    ):
        if max_names is not None and row_idx > max_names:
            break
        mdd_id = int(mdd_row["MDD_syn_ID"])
        max_mdd_id = max(max_mdd_id, mdd_id)
        if "Hesp_id" not in mdd_row:
            missing_in_hesp.append(("missing in H", row_idx, mdd_row))
            continue
        hesp_id = resolve_hesp_id(mdd_row["Hesp_id"])
        if hesp_id is None:
            missing_in_hesp.append(("missing in H", row_idx, mdd_row))
            continue
        hesp_id = higher_id_updates.get(row_idx, hesp_id)
        if hesp_id not in unused_hesp_ids:
            if hesp_id in hesp_id_to_name:
                message = "already matched"
            else:
                message = "invalid Hesp id"
            missing_in_hesp.append((message, row_idx, mdd_row))
            continue
        unused_hesp_ids.remove(hesp_id)
        name, maybe_taxon = hesp_id_to_name[hesp_id]
        hesp_row = get_hesp_row(name, need_initials, hesp_id_to_mdd_id, maybe_taxon)

        if diff := compare_coordinates(
            hesp_row,
            mdd_row,
            hesp_name=name,
            counts=counts,
            row_idx=row_idx,
            column_to_idx=column_to_idx,
        ):
            fixable_differences.append(diff)
        for column in headings:
            if column in OMITTED_COLUMNS or column in COORDINATE_COLUMNS:
                continue
            compare_func: Callable[[str, str], object] | None
            match column:
                case "MDD_year":
                    compare_func = compare_year
                case _:
                    compare_func = None
            if diff := compare_column(
                hesp_row,
                mdd_row,
                mdd_column=column,
                counts=counts,
                row_idx=row_idx,
                col_idx=column_to_idx[column],
                compare_func=compare_func,
                hesp_name=name,
            ):
                fixable_differences.append(diff)
        if mdd_row["Hesp_id"] != str(hesp_id):
            counts["Hesp_id differences"] += 1
            fixable_differences.append(
                FixableDifference(
                    row_idx=row_idx,
                    col_idx=column_to_idx["Hesp_id"],
                    explanation=(
                        "Taxon rank changed"
                        if row_idx in higher_id_updates
                        and int(mdd_row["Hesp_id"]) != name.id
                        else "Hesp id format differs"
                    ),
                    mdd_column="Hesp_id",
                    hesp_value=str(hesp_id),
                    mdd_value=mdd_row["Hesp_id"],
                    hesp_row=hesp_row,
                    mdd_row=mdd_row,
                    hesp_name=name,
                )
            )

        # Can happen if Hesp name got redirected
        if name.id != hesp_id and not higher:
            fixable_differences.append(
                FixableDifference(
                    row_idx=row_idx,
                    col_idx=column_to_idx["Hesp_id"],
                    explanation="Hesp id is different from name id",
                    mdd_column="Hesp_id",
                    hesp_value=str(name.id),
                    mdd_value=mdd_row["Hesp_id"],
                    hesp_row=hesp_row,
                    mdd_row=mdd_row,
                    hesp_name=name,
                )
            )

    missing_in_mdd = []
    if max_names is None:
        for hesp_id in unused_hesp_ids:
            name, maybe_taxon = hesp_id_to_name[hesp_id]
            hesp_row = get_hesp_row(name, need_initials, hesp_id_to_mdd_id, maybe_taxon)
            new_mdd_row = {"MDD_syn_ID": str(max_mdd_id + 1), "Hesp_id": str(hesp_id)}
            max_mdd_id += 1
            for mdd_column in headings:
                hesp_column = mdd_column.replace("MDD", "Hesp")
                if hesp_column in hesp_row:
                    new_mdd_row[mdd_column] = hesp_row[hesp_column]
            missing_in_mdd.append(new_mdd_row)

    with (backup_path / "summary.txt").open("w") as file:
        for f in (sys.stdout, file):
            print("Report:", file=f)
            if max_names is None:
                print(f"Total MDD names: {len(rows)}", file=f)
                print(f"Total Hesp names: {len(hesp_names)}", file=f)
                print(f"Missing in Hesp: {len(missing_in_hesp)}", file=f)
                print(f"Missing in MDD: {len(missing_in_mdd)}", file=f)
            for key, value in sorted(counts.items()):
                print(f"{key}: {value}", file=f)

    if max_names is None and missing_in_mdd:
        getinput.print_header(f"Missing in MDD {len(missing_in_mdd)}")
        for row in missing_in_mdd[:10]:
            pprint_nonempty(row)
        add_all = getinput.yes_no("Add all?")
        if add_all:
            for batch in batched(missing_in_mdd, 500):
                rows_to_add = [
                    [
                        process_value_for_sheets(row.get(column, ""))
                        for column in headings
                    ]
                    for row in batch
                ]
                if not dry_run:
                    worksheet.append_rows(rows_to_add)
        else:
            ask_individually = getinput.yes_no("Ask individually?")
            if ask_individually:
                for row in missing_in_mdd:
                    if not getinput.yes_no("Add?"):
                        continue
                    row_list = [
                        process_value_for_sheets(row.get(column, ""))
                        for column in headings
                    ]
                    if not dry_run:
                        worksheet.append_row(row_list)

        with (backup_path / "missing-in-mdd.csv").open("w") as file:
            writer = csv.writer(file)
            missing_in_mdd_headings = list(missing_in_mdd[0])
            writer.writerow(missing_in_mdd_headings)
            for row in missing_in_mdd:
                writer.writerow(
                    [row.get(column, "") for column in missing_in_mdd_headings]
                )

    fixable_differences = sorted(
        fixable_differences,
        key=lambda x: (
            x.mdd_column,
            x.kind,
            x.is_disposable_name(),
            x.hesp_value,
            x.mdd_value,
        ),
    )
    if fixable_differences:
        with (backup_path / "fixable-differences.csv").open("w") as file:
            dict_writer = csv.DictWriter(
                file,
                fieldnames=[
                    "row_idx",
                    "col_idx",
                    "explanation",
                    "mdd_column",
                    "hesp_value",
                    "mdd_value",
                    "hesp_id",
                    "mdd_id",
                    "MDD_species",
                    "MDD_original_combination",
                    "applied",
                ],
            )
            dict_writer.writeheader()
            for (mdd_column, kind, is_combination), group_iter in itertools.groupby(
                fixable_differences,
                key=lambda x: (x.mdd_column, x.kind, x.is_disposable_name()),
            ):
                group = list(group_iter)
                header = f"{kind.name} for {mdd_column} ({'name combinations; ' if is_combination else ''}{len(group)})"
                getinput.print_header(header)
                for diff in group:
                    diff.print()
                print(header)
                choice = getinput.choose_one_by_name(
                    ["mdd_edit", "ask_individually", "hesp_edit", "skip"],
                    allow_empty=False,
                    history_key="overall_choice",
                )
                updates_to_make: list[list[gspread.cell.Cell]] = []
                for diff in group:
                    should_add_to_mdd = False
                    should_add_to_hesp = False
                    match choice:
                        case "mdd_edit":
                            should_add_to_mdd = True
                        case "hesp_edit":
                            should_add_to_hesp = True
                        case "ask_individually":
                            diff.hesp_name.display()
                            if diff.hesp_name.original_citation:
                                diff.hesp_name.original_citation.display()
                            diff.print()
                            if diff.mdd_value.startswith("http"):
                                subprocess.check_call(["open", diff.mdd_value])
                            individual_choice = getinput.choose_one_by_name(
                                ["mdd_edit", "hesp_edit", "skip"],
                                allow_empty=False,
                                history_key="individual_choice",
                                callbacks={} if dry_run else diff.get_adt_callbacks(),
                            )
                            match individual_choice:
                                case "mdd_edit":
                                    should_add_to_mdd = True
                                case "hesp_edit":
                                    should_add_to_hesp = True
                    if should_add_to_mdd:
                        updates_to_make.append([
                            gspread.cell.Cell(
                                row=cell.row_idx,
                                col=cell.col_idx,
                                value=process_value_for_sheets(cell.hesp_value),
                            )
                            for cell in diff.cells()
                        ])
                    elif should_add_to_hesp:
                        diff.apply_to_hesp(dry_run=dry_run)
                    for cell in diff.cells():
                        dict_writer.writerow({
                            "row_idx": cell.row_idx,
                            "col_idx": cell.col_idx,
                            "explanation": cell.explanation,
                            "mdd_column": cell.mdd_column,
                            "hesp_value": cell.hesp_value,
                            "mdd_value": cell.mdd_value,
                            "hesp_id": cell.hesp_name.id,
                            "mdd_id": cell.mdd_row["MDD_syn_ID"],
                            "MDD_species": cell.mdd_row.get(
                                "MDD_species", cell.mdd_row.get("MDD_taxon", "")
                            ),
                            "MDD_original_combination": cell.mdd_row[
                                "MDD_original_combination"
                            ],
                            "applied": str(int(should_add_to_hesp and not dry_run)),
                        })

                if dry_run:
                    print(
                        "Make change:",
                        list(itertools.chain.from_iterable(updates_to_make)),
                    )
                else:
                    done = 0
                    total = sum(map(len, updates_to_make))
                    batch_size = 250 if mdd_column in COORDINATE_COLUMNS else 500
                    print("Applying changes for column", mdd_column)
                    for group_batch in batched(updates_to_make, batch_size):
                        cell_batch = list(itertools.chain.from_iterable(group_batch))
                        worksheet.update_cells(cell_batch)
                        done += len(cell_batch)
                        print(f"Done {done}/{total}")
                        if done < total:
                            time.sleep(5)

    if max_names is None and missing_in_hesp:
        getinput.print_header(f"Missing in Hesp {len(missing_in_hesp)}")
        for _, _, row in missing_in_hesp[:10]:
            pprint_nonempty(row)
        with (backup_path / "missing-in-hesp.csv").open("w") as file:
            writer = csv.writer(file)
            missing_in_hesp_headings = ["match_status", *missing_in_hesp[0][2]]
            writer.writerow(missing_in_hesp_headings)
            for match_status, _, row in missing_in_hesp:
                writer.writerow([
                    match_status,
                    *[row.get(column, "") for column in missing_in_hesp[0][2]],
                ])

        fixable, _unfixable = split_missing(missing_in_hesp)

        allow_autoremove = False

        if fixable:
            print(f"Trivial missing names: {len(fixable)}")
            for _, _, row in fixable:
                print(
                    row["MDD_original_combination"],
                    "=",
                    row.get("MDD_species", row.get("MDD_taxon", "")),
                )
            if getinput.yes_no("Remove all?"):
                allow_autoremove = True

        for match_status, row_idx, row in sorted(
            missing_in_hesp, key=lambda triple: triple[1], reverse=True
        ):
            if not (
                allow_autoremove and _is_autoremovable((match_status, row_idx, row))
            ):
                getinput.print_header(
                    f'{row["MDD_original_combination"]} = {row.get("MDD_species", row.get("MDD_taxon", ""))}'
                )
                print(match_status)
                pprint_nonempty(row)
                if not getinput.yes_no("Remove?"):
                    continue
            if not dry_run:
                worksheet.delete_rows(row_idx)

    print("Done. Data saved at", backup_path)


type MissingNames = list[tuple[str, int, dict[str, str]]]


def _is_autoremovable(item: tuple[str, int, dict[str, str]]) -> bool:
    _, _, row = item
    status = row.get("MDD_nomenclature_status", "")
    return (
        "subsequent_usage" in status
        or "reranking" in status
        or "incorrect_subsequent_spelling" in status
    )


def split_missing(missing_in_hesp: MissingNames) -> tuple[MissingNames, MissingNames]:
    fixable: MissingNames = []
    unfixable: MissingNames = []
    for item in missing_in_hesp:
        if _is_autoremovable(item):
            fixable.append(item)
        else:
            unfixable.append(item)
    return fixable, unfixable


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--dry-run", action="store_true", default=False)
    parser.add_argument("--gspread-test", action="store_true", default=False)
    parser.add_argument("--max-names", type=int, default=None)
    parser.add_argument(
        "--higher",
        action="store_true",
        default=False,
        help="Run on names above the species group",
    )
    args = parser.parse_args()
    if args.gspread_test:
        run_gspread_test()
        return
    run(dry_run=args.dry_run, max_names=args.max_names, higher=args.higher)


if __name__ == "__main__":
    main()
