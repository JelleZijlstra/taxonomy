"""Tag classes that need to defined after all models for import cycle reasons."""

from collections.abc import Iterable
from typing import NotRequired, Protocol

from taxonomy import adt
from taxonomy.db.constants import (
    URL,
    CoverageLevel,
    DistributionOrigin,
    DistributionPresence,
    Managed,
    Markdown,
    Rank,
)

from . import Article, Collection, Name, OccurrenceRecord, Region, Taxon


class PersonTag(adt.ADT):
    Wiki(text=URL, tag=1)  # type: ignore[name-defined]
    Institution(institution=Collection, tag=2)  # type: ignore[name-defined]
    ActiveRegion(region=Region, tag=3)  # type: ignore[name-defined]
    Biography(article=Article, tag=4)  # type: ignore[name-defined]
    TransliteratedFamilyName(text=Managed, tag=5)  # type: ignore[name-defined]
    ORCID(text=Managed, tag=6)  # type: ignore[name-defined]
    OnlineBio(text=URL, tag=7)  # type: ignore[name-defined]
    IgnoreLint(  # type: ignore[name-defined]
        label=Managed, comment=NotRequired[Markdown], tag=8
    )
    IgnoreORCIDWork(  # type: ignore[name-defined]
        orcid=Managed, doi=Managed, comment=NotRequired[Markdown], tag=9
    )
    Wikidata(text=Managed, tag=10)  # type: ignore[name-defined]
    OpenLibrary(text=Managed, tag=11)  # type: ignore[name-defined]
    WikidataReview(  # type: ignore[name-defined]
        field=Managed,
        local_value=Managed,
        wikidata_id=Managed,
        statement_hash=Managed,
        comment=Markdown,
        tag=12,
    )


class LocationTag(adt.ADT):
    # General locality; should be simplified if possible.
    General(tag=1)  # type: ignore[name-defined]

    # Locality identifiers in other databases

    # Paleobiology Database
    PBDB(id=Managed, tag=2)  # type: ignore[name-defined]

    # {North America Tertiary-localities.pdf}, appendix to
    # Evolution of Tertiary Mammals of North America
    ETMNA(id=Managed, tag=3)  # type: ignore[name-defined]

    # Neogene of the Old World database
    NOW(id=Managed, tag=4)  # type: ignore[name-defined]

    IgnoreLint(  # type: ignore[name-defined]
        label=Managed, comment=NotRequired[Markdown], tag=5
    )

    # Indicate that after some research, it is unclear where this place is
    Unplaced(comment=NotRequired[Markdown], tag=6)  # type: ignore[name-defined]

    # Region that is nearby and used as a base for a disambiguator
    NearbyRegion(region=Region, tag=7)  # type: ignore[name-defined]

    # Reviewed Public Land Survey System description. The text is a canonical,
    # human-readable land description; plss_id is the township-level CadNSDI
    # PLSSID and therefore also records the resolved principal meridian.
    PLSS(  # type: ignore[name-defined]
        text=Managed, plss_id=Managed, comment=NotRequired[Markdown], tag=8
    )

    # Evidence supporting the Location's latitude and longitude fields. External
    # identifiers are snapshots of the object used, not cached coordinate values.
    CoordinatesFromPLSS(plss_id=Managed, tag=9)  # type: ignore[name-defined]
    CoordinatesFromGeoNames(geoname_id=int, tag=10)  # type: ignore[name-defined]
    CoordinatesFromNominatim(  # type: ignore[name-defined]
        osm_type=Managed, osm_id=int, category=Managed, use_bounding_box=bool, tag=11
    )
    CoordinatesFromName(  # type: ignore[name-defined]
        name=Name, text=NotRequired[Markdown], tag=12
    )
    CoordinatesFromOccurrenceRecord(  # type: ignore[name-defined]
        occurrence_record=OccurrenceRecord, tag=13
    )
    CoordinatesFromLocationName(tag=14)  # type: ignore[name-defined]
    CoordinatesManual(comment=Markdown, tag=15)  # type: ignore[name-defined]


COORDINATE_PROVENANCE_TAG_TYPES = (
    LocationTag.CoordinatesFromPLSS,
    LocationTag.CoordinatesFromGeoNames,
    LocationTag.CoordinatesFromNominatim,
    LocationTag.CoordinatesFromName,
    LocationTag.CoordinatesFromOccurrenceRecord,
    LocationTag.CoordinatesManual,
)


def is_coordinate_provenance_tag(tag: adt.ADT) -> bool:
    return tag is LocationTag.CoordinatesFromLocationName or isinstance(
        tag, COORDINATE_PROVENANCE_TAG_TYPES
    )


class TaxonTag(adt.ADT):
    NominalGenus(genus=Name, tag=1)  # type: ignore[name-defined]
    MDD(id=Managed, tag=2)  # type: ignore[name-defined]
    KeyReference(article=Article, tag=3)  # type: ignore[name-defined]
    EnglishCommonName(name=Managed, tag=4)  # type: ignore[name-defined]
    IncertaeSedis(comment=NotRequired[Markdown], tag=5)  # type: ignore[name-defined]
    Basal(comment=NotRequired[Markdown], tag=6)  # type: ignore[name-defined]
    IgnoreLint(label=Managed, comment=NotRequired[Markdown], tag=7)  # type: ignore[name-defined]

    # These statuses apply in the named Region and all its descendants. A tag on
    # a species is inherited by its infraspecific taxa, while a direct infraspecific
    # tag takes precedence. Within one Taxon, a more specific Region overrides a
    # broader tag on the same axis.
    RegionalOrigin(  # type: ignore[name-defined]
        region=Region,
        origin=DistributionOrigin,
        source=Article,
        comment=NotRequired[Markdown],
        tag=8,
    )
    RegionalPresence(  # type: ignore[name-defined]
        region=Region,
        presence=DistributionPresence,
        source=Article,
        comment=NotRequired[Markdown],
        tag=9,
    )

    # cutoff_year defaults to the source's publication year. Reassessment applies
    # through that year unless all_years is set. Redirects automatically move only
    # records from before the cutoff.
    ReassessOccurrences(  # type: ignore[name-defined]
        region=Region,
        source=Article,
        cutoff_year=NotRequired[int],
        comment=NotRequired[Markdown],
        all_years=NotRequired[bool],
        tag=10,
    )
    RedirectOccurrences(  # type: ignore[name-defined]
        region=Region,
        target=Taxon,
        source=Article,
        cutoff_year=NotRequired[int],
        comment=NotRequired[Markdown],
        tag=11,
    )

    # Inherited by descendants; the nearest explicit value wins. No tag means
    # inherit, and an entirely unmarked lineage defaults to low coverage.
    Coverage(  # type: ignore[name-defined]
        level=CoverageLevel, comment=NotRequired[Markdown], tag=12
    )


def region_distance(region: Region, ancestor: Region) -> int | None:
    """Return the number of parent links from region to ancestor."""
    if region == ancestor:
        return 0
    for distance, parent in enumerate(region.all_parents(), start=1):
        if parent == ancestor:
            return distance
    return None


def is_region_within(region: Region, ancestor: Region) -> bool:
    return region_distance(region, ancestor) is not None


class _RegionalTag(Protocol):
    region: Region


def get_matching_taxon_tags[Tag: _RegionalTag](
    taxon: Taxon, region: Region, tag_type: type[Tag]
) -> list[Tag]:
    return [
        tag
        for tag in taxon.tags
        if isinstance(tag, tag_type)
        if is_region_within(region, tag.region)
    ]


def get_effective_regional_tag[Tag: _RegionalTag](
    taxon: Taxon, region: Region, tag_type: type[Tag]
) -> Tag | None:
    """Return the most specific unambiguous regional tag for a taxon.

    A matching tag directly on an infraspecific taxon takes precedence. If there is
    no direct match, inherit the matching status from its species ancestor so regional
    distribution data can remain attached to the more stable species concept.
    """
    matches = get_matching_taxon_tags(taxon, region, tag_type)
    if matches:
        return _select_effective_regional_tag(matches, region)
    try:
        species = taxon.parent_of_rank(Rank.species)
    except AttributeError, ValueError:
        return None
    if species == taxon:
        return None
    return _select_effective_regional_tag(
        get_matching_taxon_tags(species, region, tag_type), region
    )


def _select_effective_regional_tag[Tag: _RegionalTag](
    matches: Iterable[Tag], region: Region
) -> Tag | None:
    matches_with_distance = [
        (distance, tag)
        for tag in matches
        if (distance := region_distance(region, tag.region)) is not None
    ]
    if not matches_with_distance:
        return None
    closest_distance = min(distance for distance, _ in matches_with_distance)
    closest = [
        tag for distance, tag in matches_with_distance if distance == closest_distance
    ]
    statuses = {
        tag.origin if isinstance(tag, TaxonTag.RegionalOrigin) else tag.presence
        for tag in closest
        if isinstance(tag, (TaxonTag.RegionalOrigin, TaxonTag.RegionalPresence))
    }
    if len(statuses) != 1:
        return None
    return closest[0]


def iter_overlapping_region_pairs[Tag: _RegionalTag](
    tags: Iterable[Tag],
) -> Iterable[tuple[Tag, Tag]]:
    tags = list(tags)
    for index, first in enumerate(tags):
        for second in tags[index + 1 :]:
            if is_region_within(first.region, second.region) or is_region_within(
                second.region, first.region
            ):
                yield first, second
