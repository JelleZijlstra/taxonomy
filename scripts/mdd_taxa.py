"""Script to check for and fix issues in the MDD species sheet."""

import argparse
import csv
import datetime
import functools
import itertools
import json
import re
import time
from collections import Counter, defaultdict
from collections.abc import Container, Generator, Iterable, Sequence
from dataclasses import dataclass, field, fields
from pathlib import Path
from typing import Any, NoReturn, TypedDict, TypeVar, cast

import gspread
import Levenshtein

from scripts import mdd_bibliography, mdd_refs_match
from taxonomy import getinput
from taxonomy.apis import plss
from taxonomy.config import get_options
from taxonomy.db.constants import (
    AgeClass,
    ArticleKind,
    ArticleType,
    DistributionOrigin,
    DistributionPresence,
    OccurrenceValidity,
    Rank,
    RegionKind,
    Status,
)
from taxonomy.db.models import ClassificationEntry, Name, Region, Taxon
from taxonomy.db.models.article import Article
from taxonomy.db.models.classification_entry import ClassificationEntryTag
from taxonomy.db.models.location.age import get_youngest_location_age
from taxonomy.db.models.name import NameTag, TypeTag
from taxonomy.db.models.occurrence_record import OccurrenceRecordTag
from taxonomy.db.models.tags import TaxonTag, get_effective_regional_tag
from taxonomy.recommendation_archive import ArchivePlan

CHANGEFILE_DIRECTORY = Path(__file__).resolve().parents[1] / "recs" / "changefiles"

Syn = dict[str, str]
_TAXON_NOT_CACHED = object()

RANK_REGEX = r"[A-Z][a-z]+|incertae sedis|NA"
SIMPLE_LATITUDE = r"([-−]?[\d\.]+)?"
LATITUDE = rf"\({SIMPLE_LATITUDE} (to|or) {SIMPLE_LATITUDE}\)|{SIMPLE_LATITUDE}|"
PERMISSIVE_RANGES = True
CHECK_CONTINENTS_AND_REALMS = False
USE_ISO_3166 = False


RANKS = [
    "subclass",
    "infraclass",
    "magnorder",
    "superorder",
    "order",
    "suborder",
    "infraorder",
    "parvorder",
    "superfamily",
    "family",
    "subfamily",
    "tribe",
    "subtribe",
    "genus",
    "subgenus",
]
RANK_ENUMS = [Rank[rank] for rank in RANKS]
ALLOWED_EMPTY_COLUMNS = {
    "otherCommonNames",
    "distributionNotes",
    "distributionNotesCitation",
    "subregionDistribution",
    "typeVoucherURIs",
    "typeLocalityLatitude",
    "typeLocalityLongitude",
    "authoritySpeciesLink",
    "typeVoucher",
    "typeKind",
}

FREE_FORM_TEXT_COLUMNS = (
    "mainCommonName",
    "otherCommonNames",
    "originalNameCombination",
    "authoritySpeciesCitation",
    "typeVoucher",
    "typeLocality",
    "nominalNames",
    "taxonomyNotes",
    "taxonomyNotesCitation",
    "distributionNotes",
    "distributionNotesCitation",
)

MSW3_ARTICLE_NAME = "Mammalia-review (MSW3)"
UNMATCHED_MSW3_VALUES = {"", "NA"}
UNMATCHED_MSW3_MATCH_TYPES = {"NA", "unmatched"}
RECENTLY_EXTINCT_TAXONOMY_NOTE = "recently extinct species"

# Columns that map directly to a column in the synonyms sheet
SIMPLE_COLUMNS = [
    ("genus", "MDD_genus"),
    ("specificEpithet", "MDD_specificEpithet"),
    ("authoritySpeciesAuthor", "MDD_author"),
    ("authoritySpeciesYear", "MDD_year"),
    ("authorityParentheses", "MDD_authority_parentheses"),
    ("originalNameCombination", "MDD_original_combination"),
    ("typeVoucher", "MDD_holotype"),
    ("typeKind", "MDD_type_kind"),
    ("typeLocalityLatitude", "MDD_type_latitude"),
    ("typeLocalityLongitude", "MDD_type_longitude"),
    ("typeVoucherURIs", "MDD_type_specimen_link"),
    ("order", "MDD_order"),
    ("family", "MDD_family"),
]
# Species sheet is in ALL CAPS, syn sheet is not
UPPERCASED_COLUMNS: list[tuple[str, str]] = []

# If A is missing, and all the other species with the same value for B
# have the same value, use that value.
COLUMN_TO_UNIQUE_COLUMN = {
    "phylosort": "order",
    "subclass": "order",
    "infraclass": "order",
    "magnorder": "order",
    "superorder": "order",
    "suborder": "family",
    "infraorder": "family",
    "parvorder": "family",
    "superfamily": "family",
    "subfamily": "genus",
    "tribe": "genus",
    "subgenus": "genus",
}


COLUMN_TO_REGEX = {
    "sciName": r"[A-Z][a-z]+_[a-z]+",
    "id": r"\d+|",
    "phylosort": r"\d+",
    "subclass": r"NA|[A-Z][a-z]+",
    "infraclass": r"NA|[A-Z][a-z]+",
    "magnorder": r"NA|[A-Z][a-z]+",
    "superorder": RANK_REGEX,
    "order": RANK_REGEX,
    "suborder": RANK_REGEX,
    "infraorder": RANK_REGEX,
    "parvorder": RANK_REGEX,
    "superfamily": RANK_REGEX,
    "family": RANK_REGEX,
    "subfamily": RANK_REGEX,
    "tribe": RANK_REGEX,
    "genus": r"[A-Z][a-z]+",
    "subgenus": RANK_REGEX,
    "specificEpithet": r"[a-z]+",
    "authoritySpeciesYear": r"\d{4}",
    "authorityParentheses": r"[0-1]",
    "authoritySpeciesLink": r"https?://.*|",
    "typeKind": r"holotype|neotype|lectotype|syntypes|nonexistent|",
    "typeVoucherURIs": r"https?://.*|",
    "typeLocalityLatitude": LATITUDE,
    "typeLocalityLongitude": LATITUDE,
    # "subregionDistribution": r"",
    # "countryDistribution": r"",
    # "continentDistribution": r"",
    # "biogeographicRealm": r"",
    "iucnStatus": r"(NE|NT|LC|CR|VU|DD|NA|EN|EX|EW)( \(as [A-Z][a-z]+ [a-z]+\))?",
    "extinct": r"[01]",
    "domestic": r"[01]",
    "flagged": r"[01]",
    "CMW_sciName": r"[A-Z][a-z]+_[a-z]+|NA",
    "diffSinceCMW": r"[01]",
    "MSW3_matchtype": r"sciname match|oldname match|manual|unmatched|NA",
    "MSW3_sciName": r"[A-Z][a-z]+_[a-zü]+|NA",
    "diffSinceMSW3": r"[01]",
}

CONTINENTS = {
    "Africa",
    "Antarctica",
    "Asia",
    "Domesticated",
    "Europe",
    "North America",
    "Oceania (Continent)",
    "South America",
    "NA",
}
REALMS = {
    "Afrotropic",
    "Australasia",
    "Oceania (Biorealm)",
    "Domesticated",
    "Indomalaya",
    "Nearctic",
    "Neotropic",
    "Palearctic",
    "Marine",
    "NA",
}


@dataclass
class CountryInfo:
    name: str
    continents: set[str]
    realms: set[str]
    code: str | None = None
    # A parent code does not establish a distribution match.
    containing_code: str | None = None
    local_region_names: set[str] = field(default_factory=set)

    def __post_init__(self) -> None:
        if (
            self.code is None
            and self.containing_code is None
            and self.name not in {"Domesticated", "NA"}
        ):
            raise ValueError("Either code or containing_code must be set")


COUNTRY_LIST = [
    CountryInfo("Afghanistan", continents={"Asia"}, realms={"Palearctic"}, code="AF"),
    CountryInfo(
        "Akrotiri and Dhekelia",
        continents={"Asia"},
        realms={"Palearctic"},
        code="SBA",
        containing_code="GB",
    ),
    CountryInfo("Albania", continents={"Europe"}, realms={"Palearctic"}, code="AL"),
    CountryInfo(
        "Algeria", continents={"Africa"}, realms={"Afrotropic", "Palearctic"}, code="DZ"
    ),
    CountryInfo(
        "American Samoa",
        continents={"Oceania (Continent)"},
        realms={"Oceania (Biorealm)"},
        code="AS",
    ),
    CountryInfo(
        "Andaman and Nicobar Islands",
        continents={"Asia"},
        realms={"Indomalaya"},
        code="IN-ANI",
        containing_code="IN",
    ),
    CountryInfo("Andorra", continents={"Europe"}, realms={"Palearctic"}, code="AD"),
    CountryInfo("Angola", continents={"Africa"}, realms={"Afrotropic"}, code="AO"),
    CountryInfo(
        "Anguilla", continents={"North America"}, realms={"Neotropic"}, code="AI"
    ),
    CountryInfo("Antarctica", continents={"Antarctica"}, realms=set(), code="AQ"),
    CountryInfo(
        "Antigua and Barbuda",
        continents={"North America"},
        realms={"Neotropic"},
        code="AG",
    ),
    CountryInfo(
        "Argentina", continents={"South America"}, realms={"Neotropic"}, code="AR"
    ),
    CountryInfo("Armenia", continents={"Asia"}, realms={"Palearctic"}, code="AM"),
    CountryInfo("Aruba", continents={"South America"}, realms={"Neotropic"}, code="AW"),
    CountryInfo(
        "Ascension",
        continents={"Africa"},
        realms={"Afrotropic"},
        code="AC",
        containing_code="SH",
    ),
    CountryInfo(
        "Ashmore and Cartier Islands",
        continents={"Oceania (Continent)"},
        realms={"Australasia"},
        code="ACI",
        containing_code="AU",
    ),
    CountryInfo(
        "Australia",
        continents={"Oceania (Continent)"},
        realms={"Australasia"},
        code="AU",
    ),
    CountryInfo("Austria", continents={"Europe"}, realms={"Palearctic"}, code="AT"),
    CountryInfo("Azerbaijan", continents={"Asia"}, realms={"Palearctic"}, code="AZ"),
    CountryInfo(
        "Azores",
        continents={"Europe"},
        realms={"Palearctic"},
        code="AZO",
        containing_code="PT",
    ),
    CountryInfo(
        "Bahamas", continents={"North America"}, realms={"Neotropic"}, code="BS"
    ),
    CountryInfo("Bahrain", continents={"Asia"}, realms={"Afrotropic"}, code="BH"),
    CountryInfo(
        "Baker Island",
        continents={"Oceania (Continent)"},
        realms={"Oceania (Biorealm)"},
        code="UM-81",
        containing_code="UM",
    ),
    CountryInfo("Bangladesh", continents={"Asia"}, realms={"Indomalaya"}, code="BD"),
    CountryInfo(
        "Barbados", continents={"North America"}, realms={"Neotropic"}, code="BB"
    ),
    CountryInfo("Belarus", continents={"Europe"}, realms={"Palearctic"}, code="BY"),
    CountryInfo("Belgium", continents={"Europe"}, realms={"Palearctic"}, code="BE"),
    CountryInfo(
        "Belize", continents={"North America"}, realms={"Neotropic"}, code="BZ"
    ),
    CountryInfo("Benin", continents={"Africa"}, realms={"Afrotropic"}, code="BJ"),
    CountryInfo(
        "Bermuda", continents={"North America"}, realms={"Neotropic"}, code="BM"
    ),
    CountryInfo(
        "Bhutan", continents={"Asia"}, realms={"Indomalaya", "Palearctic"}, code="BT"
    ),
    CountryInfo(
        "Bolivia", continents={"South America"}, realms={"Neotropic"}, code="BO"
    ),
    CountryInfo(
        "Bonaire",
        continents={"South America"},
        realms={"Neotropic"},
        code="BON",
        containing_code="BQ",
    ),
    CountryInfo(
        "Bosnia and Herzegovina",
        continents={"Europe"},
        realms={"Palearctic"},
        code="BA",
    ),
    CountryInfo("Botswana", continents={"Africa"}, realms={"Afrotropic"}, code="BW"),
    CountryInfo(
        "Bouvet Island",
        continents=set(),
        realms=set(),
        code="BV",
        local_region_names={"Bouvet"},
    ),
    CountryInfo(
        "Brazil", continents={"South America"}, realms={"Neotropic"}, code="BR"
    ),
    CountryInfo(
        "British Virgin Islands",
        continents={"North America"},
        realms={"Neotropic"},
        code="VG",
    ),
    CountryInfo("Brunei", continents={"Asia"}, realms={"Indomalaya"}, code="BN"),
    CountryInfo("Bulgaria", continents={"Europe"}, realms={"Palearctic"}, code="BG"),
    CountryInfo(
        "Burkina Faso", continents={"Africa"}, realms={"Afrotropic"}, code="BF"
    ),
    CountryInfo("Burundi", continents={"Africa"}, realms={"Afrotropic"}, code="BI"),
    CountryInfo("Cape Verde", continents={"Africa"}, realms={"Afrotropic"}, code="CV"),
    CountryInfo("Cambodia", continents={"Asia"}, realms={"Indomalaya"}, code="KH"),
    CountryInfo("Cameroon", continents={"Africa"}, realms={"Afrotropic"}, code="CM"),
    CountryInfo("Canada", continents={"North America"}, realms={"Nearctic"}, code="CA"),
    CountryInfo(
        "Canary Islands",
        continents={"Africa"},
        realms={"Palearctic"},
        code="CNY",
        containing_code="ES",
    ),
    CountryInfo(
        "Cayman Islands", continents={"North America"}, realms={"Neotropic"}, code="KY"
    ),
    CountryInfo(
        "Central African Republic",
        continents={"Africa"},
        realms={"Afrotropic"},
        code="CF",
    ),
    CountryInfo(
        "Chagos Archipelago",
        continents={"Africa"},
        realms={"Afrotropic"},
        code="IO",
        local_region_names={"British Indian Ocean Territory"},
    ),
    CountryInfo("Chad", continents={"Africa"}, realms={"Afrotropic"}, code="TD"),
    CountryInfo("Chile", continents={"South America"}, realms={"Neotropic"}, code="CL"),
    CountryInfo(
        "China", continents={"Asia"}, realms={"Indomalaya", "Palearctic"}, code="CN"
    ),
    CountryInfo(
        "Christmas Island", continents={"Asia"}, realms={"Indomalaya"}, code="CX"
    ),
    CountryInfo(
        "Clipperton Island",
        continents={"North America"},
        realms={"Neotropic"},
        code="CP",
        containing_code="FR",
        local_region_names={"Clipperton"},
    ),
    CountryInfo(
        "Cocos Islands", continents={"Asia"}, realms={"Indomalaya"}, code="COC"
    ),
    CountryInfo(
        "Colombia", continents={"South America"}, realms={"Neotropic"}, code="CO"
    ),
    CountryInfo("Comoros", continents={"Africa"}, realms={"Afrotropic"}, code="KM"),
    CountryInfo(
        "Cook Islands",
        continents={"Oceania (Continent)"},
        realms={"Oceania (Biorealm)"},
        code="CK",
    ),
    CountryInfo(
        "Coral Sea Islands",
        continents={"Oceania (Continent)"},
        realms={"Australasia"},
        code="CSI",
        containing_code="AU",
    ),
    CountryInfo(
        "Costa Rica", continents={"North America"}, realms={"Neotropic"}, code="CR"
    ),
    CountryInfo("Croatia", continents={"Europe"}, realms={"Palearctic"}, code="HR"),
    CountryInfo("Cuba", continents={"North America"}, realms={"Neotropic"}, code="CU"),
    CountryInfo(
        "Curaçao", continents={"South America"}, realms={"Neotropic"}, code="CW"
    ),
    CountryInfo("Cyprus", continents={"Asia"}, realms={"Palearctic"}, code="CY"),
    CountryInfo(
        "Czech Republic", continents={"Europe"}, realms={"Palearctic"}, code="CZ"
    ),
    CountryInfo(
        "Cote d'Ivoire", continents={"Africa"}, realms={"Afrotropic"}, code="CI"
    ),
    CountryInfo(
        "Democratic Republic of the Congo",
        continents={"Africa"},
        realms={"Afrotropic"},
        code="CD",
    ),
    CountryInfo("Denmark", continents={"Europe"}, realms={"Palearctic"}, code="DK"),
    CountryInfo("Djibouti", continents={"Africa"}, realms={"Afrotropic"}, code="DJ"),
    CountryInfo(
        "Domesticated", continents={"Domesticated"}, realms={"Domesticated"}, code=None
    ),
    CountryInfo(
        "Dominica", continents={"North America"}, realms={"Neotropic"}, code="DM"
    ),
    CountryInfo(
        "Dominican Republic",
        continents={"North America"},
        realms={"Neotropic"},
        code="DO",
    ),
    CountryInfo("East Timor", continents={"Asia"}, realms={"Australasia"}, code="TL"),
    CountryInfo(
        "Ecuador", continents={"South America"}, realms={"Neotropic"}, code="EC"
    ),
    CountryInfo(
        "Egypt",
        continents={"Asia", "Africa"},
        realms={"Afrotropic", "Palearctic"},
        code="EG",
    ),
    CountryInfo(
        "El Salvador", continents={"North America"}, realms={"Neotropic"}, code="SV"
    ),
    CountryInfo(
        "Equatorial Guinea", continents={"Africa"}, realms={"Afrotropic"}, code="GQ"
    ),
    CountryInfo("Eritrea", continents={"Africa"}, realms={"Afrotropic"}, code="ER"),
    CountryInfo("Estonia", continents={"Europe"}, realms={"Palearctic"}, code="EE"),
    CountryInfo("Eswatini", continents={"Africa"}, realms={"Afrotropic"}, code="SZ"),
    CountryInfo("Ethiopia", continents={"Africa"}, realms={"Afrotropic"}, code="ET"),
    CountryInfo(
        "Falkland Islands",
        continents={"South America"},
        realms={"Neotropic"},
        code="FK",
    ),
    CountryInfo("Faroe", continents={"Europe"}, realms={"Palearctic"}, code="FO"),
    CountryInfo(
        "Fiji",
        continents={"Oceania (Continent)"},
        realms={"Oceania (Biorealm)"},
        code="FJ",
    ),
    CountryInfo("Finland", continents={"Europe"}, realms={"Palearctic"}, code="FI"),
    CountryInfo("France", continents={"Europe"}, realms={"Palearctic"}, code="FR"),
    CountryInfo(
        "French Guiana", continents={"South America"}, realms={"Neotropic"}, code="GF"
    ),
    CountryInfo(
        "French Polynesia",
        continents={"Oceania (Continent)"},
        realms={"Oceania (Biorealm)"},
        code="PF",
    ),
    CountryInfo("Gabon", continents={"Africa"}, realms={"Afrotropic"}, code="GA"),
    CountryInfo(
        "Galápagos Islands",
        continents={"South America"},
        realms={"Neotropic"},
        code="EC-GAL",
        containing_code="EC",
        local_region_names={"Galápagos Province"},
    ),
    CountryInfo("Gambia", continents={"Africa"}, realms={"Afrotropic"}, code="GM"),
    CountryInfo("Georgia", continents={"Asia"}, realms={"Palearctic"}, code="GE"),
    CountryInfo("Germany", continents={"Europe"}, realms={"Palearctic"}, code="DE"),
    CountryInfo("Ghana", continents={"Africa"}, realms={"Afrotropic"}, code="GH"),
    CountryInfo("Gibraltar", continents={"Europe"}, realms={"Palearctic"}, code="GI"),
    CountryInfo("Greece", continents={"Europe"}, realms={"Palearctic"}, code="GR"),
    CountryInfo(
        "Greenland", continents={"North America"}, realms={"Nearctic"}, code="GL"
    ),
    CountryInfo(
        "Grenada", continents={"North America"}, realms={"Neotropic"}, code="GD"
    ),
    CountryInfo(
        "Guadeloupe", continents={"North America"}, realms={"Neotropic"}, code="GP"
    ),
    CountryInfo(
        "Guam",
        continents={"Oceania (Continent)"},
        realms={"Oceania (Biorealm)"},
        code="GU",
    ),
    CountryInfo(
        "Guatemala", continents={"North America"}, realms={"Neotropic"}, code="GT"
    ),
    CountryInfo("Guernsey", continents={"Europe"}, realms={"Palearctic"}, code="GG"),
    CountryInfo("Guinea", continents={"Africa"}, realms={"Afrotropic"}, code="GN"),
    CountryInfo(
        "Guinea-Bissau", continents={"Africa"}, realms={"Afrotropic"}, code="GW"
    ),
    CountryInfo(
        "Guyana", continents={"South America"}, realms={"Neotropic"}, code="GY"
    ),
    CountryInfo("Haiti", continents={"North America"}, realms={"Neotropic"}, code="HT"),
    CountryInfo(
        "Heard Island and McDonald Islands",
        continents={"Antarctica"},
        realms=set(),
        code="HM",
    ),
    CountryInfo(
        "Honduras", continents={"North America"}, realms={"Neotropic"}, code="HN"
    ),
    CountryInfo(
        "Howland Island",
        continents={"Oceania (Continent)"},
        realms={"Oceania (Biorealm)"},
        code="UM-84",
        containing_code="UM",
    ),
    CountryInfo("Hungary", continents={"Europe"}, realms={"Palearctic"}, code="HU"),
    CountryInfo("Iceland", continents={"Europe"}, realms={"Palearctic"}, code="IS"),
    CountryInfo(
        "India", continents={"Asia"}, realms={"Indomalaya", "Palearctic"}, code="IN"
    ),
    CountryInfo(
        "Indonesia",
        continents={"Asia", "Oceania (Continent)"},
        realms={"Indomalaya", "Australasia"},
        code="ID",
    ),
    CountryInfo("Iran", continents={"Asia"}, realms={"Palearctic"}, code="IR"),
    CountryInfo("Iraq", continents={"Asia"}, realms={"Palearctic"}, code="IQ"),
    CountryInfo("Ireland", continents={"Europe"}, realms={"Palearctic"}, code="IE"),
    CountryInfo("Isle of Man", continents={"Europe"}, realms={"Palearctic"}, code="IM"),
    CountryInfo("Israel", continents={"Asia"}, realms={"Palearctic"}, code="IL"),
    CountryInfo("Italy", continents={"Europe"}, realms={"Palearctic"}, code="IT"),
    CountryInfo(
        "Jamaica", continents={"North America"}, realms={"Neotropic"}, code="JM"
    ),
    CountryInfo(
        "Jan Mayen",
        continents={"Europe"},
        realms={"Palearctic"},
        code="NO-22",
        containing_code="SJ",
    ),
    CountryInfo("Japan", continents={"Asia"}, realms={"Palearctic"}, code="JP"),
    CountryInfo(
        "Jarvis Island",
        continents={"Oceania (Continent)"},
        realms={"Oceania (Biorealm)"},
        code="UM-86",
        containing_code="UM",
    ),
    CountryInfo("Jersey", continents={"Europe"}, realms={"Palearctic"}, code="JE"),
    CountryInfo(
        "Johnston Atoll",
        continents={"Oceania (Continent)"},
        realms={"Oceania (Biorealm)"},
        code="UM-67",
        containing_code="UM",
    ),
    CountryInfo("Jordan", continents={"Asia"}, realms={"Palearctic"}, code="JO"),
    CountryInfo(
        "Kazakhstan", continents={"Asia", "Europe"}, realms={"Palearctic"}, code="KZ"
    ),
    CountryInfo("Kenya", continents={"Africa"}, realms={"Afrotropic"}, code="KE"),
    CountryInfo(
        "French Southern and Antarctic Lands",
        continents={"Antarctica"},
        realms=set(),
        code="TF",
    ),
    CountryInfo(
        "Kingman Reef",
        continents={"Oceania (Continent)"},
        realms={"Oceania (Biorealm)"},
        code="UM-89",
        containing_code="UM",
    ),
    CountryInfo(
        "Kiribati",
        continents={"Oceania (Continent)"},
        realms={"Oceania (Biorealm)"},
        code="KI",
    ),
    CountryInfo("Kosovo", continents={"Europe"}, realms={"Palearctic"}, code="XK"),
    CountryInfo("Kuwait", continents={"Asia"}, realms={"Palearctic"}, code="KW"),
    CountryInfo("Kyrgyzstan", continents={"Asia"}, realms={"Palearctic"}, code="KG"),
    CountryInfo("Laos", continents={"Asia"}, realms={"Indomalaya"}, code="LA"),
    CountryInfo("Latvia", continents={"Europe"}, realms={"Palearctic"}, code="LV"),
    CountryInfo("Lebanon", continents={"Asia"}, realms={"Palearctic"}, code="LB"),
    CountryInfo("Lesotho", continents={"Africa"}, realms={"Afrotropic"}, code="LS"),
    CountryInfo("Liberia", continents={"Africa"}, realms={"Afrotropic"}, code="LR"),
    CountryInfo("Libya", continents={"Africa"}, realms={"Palearctic"}, code="LY"),
    CountryInfo(
        "Liechtenstein", continents={"Europe"}, realms={"Palearctic"}, code="LI"
    ),
    CountryInfo("Lithuania", continents={"Europe"}, realms={"Palearctic"}, code="LT"),
    CountryInfo("Luxembourg", continents={"Europe"}, realms={"Palearctic"}, code="LU"),
    CountryInfo("Madagascar", continents={"Africa"}, realms={"Afrotropic"}, code="MG"),
    CountryInfo(
        "Madeira",
        continents={"Africa"},
        realms={"Palearctic"},
        code="MAD",
        containing_code="PT",
    ),
    CountryInfo("Malawi", continents={"Africa"}, realms={"Afrotropic"}, code="MW"),
    CountryInfo("Malaysia", continents={"Asia"}, realms={"Indomalaya"}, code="MY"),
    CountryInfo("Maldives", continents={"Asia"}, realms={"Indomalaya"}, code="MV"),
    CountryInfo(
        "Mali", continents={"Africa"}, realms={"Afrotropic", "Palearctic"}, code="ML"
    ),
    CountryInfo("Malta", continents={"Europe"}, realms={"Palearctic"}, code="MT"),
    CountryInfo(
        "Marshall Islands",
        continents={"Oceania (Continent)"},
        realms={"Oceania (Biorealm)"},
        code="MH",
    ),
    CountryInfo(
        "Martinique", continents={"North America"}, realms={"Neotropic"}, code="MQ"
    ),
    CountryInfo(
        "Mauritania",
        continents={"Africa"},
        realms={"Afrotropic", "Palearctic"},
        code="MR",
    ),
    CountryInfo("Mauritius", continents={"Africa"}, realms={"Afrotropic"}, code="MU"),
    CountryInfo("Mayotte", continents={"Africa"}, realms={"Afrotropic"}, code="YT"),
    CountryInfo(
        "Mexico",
        continents={"North America"},
        realms={"Nearctic", "Neotropic"},
        code="MX",
    ),
    CountryInfo(
        "Micronesia",
        continents={"Oceania (Continent)"},
        realms={"Oceania (Biorealm)"},
        code="FM",
    ),
    CountryInfo(
        "Midway Atoll",
        continents={"Oceania (Continent)"},
        realms={"Oceania (Biorealm)"},
        code="UM-71",
        containing_code="UM",
    ),
    CountryInfo("Moldova", continents={"Europe"}, realms={"Palearctic"}, code="MD"),
    CountryInfo("Monaco", continents={"Europe"}, realms={"Palearctic"}, code="MC"),
    CountryInfo("Mongolia", continents={"Asia"}, realms={"Palearctic"}, code="MN"),
    CountryInfo("Montenegro", continents={"Europe"}, realms={"Palearctic"}, code="ME"),
    CountryInfo(
        "Montserrat", continents={"North America"}, realms={"Neotropic"}, code="MS"
    ),
    CountryInfo(
        "Morocco", continents={"Africa"}, realms={"Afrotropic", "Palearctic"}, code="MA"
    ),
    CountryInfo("Mozambique", continents={"Africa"}, realms={"Afrotropic"}, code="MZ"),
    CountryInfo(
        "Myanmar", continents={"Asia"}, realms={"Indomalaya", "Palearctic"}, code="MM"
    ),
    CountryInfo("Namibia", continents={"Africa"}, realms={"Afrotropic"}, code="NA"),
    CountryInfo(
        "Nauru",
        continents={"Oceania (Continent)"},
        realms={"Oceania (Biorealm)"},
        code="NR",
    ),
    CountryInfo(
        "Navassa Island",
        continents={"North America"},
        realms={"Neotropic"},
        code="UM-76",
        containing_code="UM",
    ),
    CountryInfo(
        "Nepal", continents={"Asia"}, realms={"Indomalaya", "Palearctic"}, code="NP"
    ),
    CountryInfo("Netherlands", continents={"Europe"}, realms={"Palearctic"}, code="NL"),
    CountryInfo(
        "New Caledonia",
        continents={"Oceania (Continent)"},
        realms={"Australasia"},
        code="NC",
    ),
    CountryInfo(
        "New Zealand",
        continents={"Oceania (Continent)"},
        realms={"Australasia"},
        code="NZ",
    ),
    CountryInfo(
        "Nicaragua", continents={"North America"}, realms={"Neotropic"}, code="NI"
    ),
    CountryInfo(
        "Niger", continents={"Africa"}, realms={"Afrotropic", "Palearctic"}, code="NE"
    ),
    CountryInfo("Nigeria", continents={"Africa"}, realms={"Afrotropic"}, code="NG"),
    CountryInfo(
        "Niue",
        continents={"Oceania (Continent)"},
        realms={"Oceania (Biorealm)"},
        code="NU",
    ),
    CountryInfo(
        "Norfolk Island",
        continents={"Oceania (Continent)"},
        realms={"Australasia"},
        code="NF",
    ),
    CountryInfo("North Korea", continents={"Asia"}, realms={"Palearctic"}, code="KP"),
    CountryInfo(
        "North Macedonia", continents={"Europe"}, realms={"Palearctic"}, code="MK"
    ),
    CountryInfo(
        "Northern Marianas",
        continents={"Oceania (Continent)"},
        realms={"Oceania (Biorealm)"},
        code="MP",
    ),
    CountryInfo("Norway", continents={"Europe"}, realms={"Palearctic"}, code="NO"),
    CountryInfo(
        "Oman", continents={"Asia"}, realms={"Afrotropic", "Palearctic"}, code="OM"
    ),
    CountryInfo(
        "Pakistan", continents={"Asia"}, realms={"Indomalaya", "Palearctic"}, code="PK"
    ),
    CountryInfo(
        "Palau",
        continents={"Oceania (Continent)"},
        realms={"Oceania (Biorealm)"},
        code="PW",
    ),
    CountryInfo(
        "Palmyra Atoll",
        continents={"Oceania (Continent)"},
        realms={"Oceania (Biorealm)"},
        code="UM-95",
        containing_code="UM",
    ),
    CountryInfo("Palestine", continents={"Asia"}, realms={"Palearctic"}, code="PS"),
    CountryInfo(
        "Panama", continents={"North America"}, realms={"Neotropic"}, code="PA"
    ),
    CountryInfo(
        "Papua New Guinea",
        continents={"Oceania (Continent)"},
        realms={"Australasia"},
        code="PG",
    ),
    CountryInfo(
        "Paraguay", continents={"South America"}, realms={"Neotropic"}, code="PY"
    ),
    CountryInfo("Peru", continents={"South America"}, realms={"Neotropic"}, code="PE"),
    CountryInfo("Philippines", continents={"Asia"}, realms={"Indomalaya"}, code="PH"),
    CountryInfo(
        "Pitcairn",
        continents={"Oceania (Continent)"},
        realms={"Oceania (Biorealm)"},
        code="PN",
        local_region_names={"Pitcairn Islands"},
    ),
    CountryInfo("Poland", continents={"Europe"}, realms={"Palearctic"}, code="PL"),
    CountryInfo("Portugal", continents={"Europe"}, realms={"Palearctic"}, code="PT"),
    CountryInfo(
        "Prince Edward Islands",
        continents={"Antarctica"},
        realms=set(),
        code="PEI",
        containing_code="ZA",
    ),
    CountryInfo(
        "Puerto Rico", continents={"North America"}, realms={"Neotropic"}, code="PR"
    ),
    CountryInfo("Qatar", continents={"Asia"}, realms={"Afrotropic"}, code="QA"),
    CountryInfo(
        "Republic of the Congo", continents={"Africa"}, realms={"Afrotropic"}, code="CG"
    ),
    CountryInfo("Réunion", continents={"Africa"}, realms={"Afrotropic"}, code="RE"),
    CountryInfo("Romania", continents={"Europe"}, realms={"Palearctic"}, code="RO"),
    CountryInfo(
        "Russia", continents={"Asia", "Europe"}, realms={"Palearctic"}, code="RU"
    ),
    CountryInfo("Rwanda", continents={"Africa"}, realms={"Afrotropic"}, code="RW"),
    CountryInfo(
        "Saba",
        continents={"North America"},
        realms={"Neotropic"},
        code="SAB",
        containing_code="BQ",
    ),
    CountryInfo(
        "Saint Barthélemy",
        continents={"North America"},
        realms={"Neotropic"},
        code="BL",
    ),
    CountryInfo("Saint Helena", continents=set(), realms=set(), code="SH"),
    CountryInfo(
        "Saint Kitts and Nevis",
        continents={"North America"},
        realms={"Neotropic"},
        code="KN",
    ),
    CountryInfo(
        "Saint Lucia", continents={"North America"}, realms={"Neotropic"}, code="LC"
    ),
    CountryInfo(
        "Saint Martin", continents={"North America"}, realms={"Neotropic"}, code="MF"
    ),
    CountryInfo(
        "Saint Pierre and Miquelon",
        continents={"North America"},
        realms={"Nearctic"},
        code="PM",
    ),
    CountryInfo(
        "Saint Vincent and the Grenadines",
        continents={"North America"},
        realms={"Neotropic"},
        code="VC",
    ),
    CountryInfo(
        "Samoa",
        continents={"Oceania (Continent)"},
        realms={"Oceania (Biorealm)"},
        code="WS",
    ),
    CountryInfo("San Marino", continents={"Europe"}, realms={"Palearctic"}, code="SM"),
    CountryInfo(
        "Saudi Arabia",
        continents={"Asia"},
        realms={"Afrotropic", "Palearctic"},
        code="SA",
    ),
    CountryInfo("Senegal", continents={"Africa"}, realms={"Afrotropic"}, code="SN"),
    CountryInfo("Serbia", continents={"Europe"}, realms={"Palearctic"}, code="RS"),
    CountryInfo("Seychelles", continents={"Africa"}, realms={"Afrotropic"}, code="SC"),
    CountryInfo(
        "Sierra Leone", continents={"Africa"}, realms={"Afrotropic"}, code="SL"
    ),
    CountryInfo("Singapore", continents={"Asia"}, realms={"Indomalaya"}, code="SG"),
    CountryInfo(
        "Sint Eustatius",
        continents={"North America"},
        realms={"Neotropic"},
        code="STE",
        containing_code="BQ",
    ),
    CountryInfo(
        "Sint Maarten", continents={"North America"}, realms={"Neotropic"}, code="SX"
    ),
    CountryInfo("Slovakia", continents={"Europe"}, realms={"Palearctic"}, code="SK"),
    CountryInfo("Slovenia", continents={"Europe"}, realms={"Palearctic"}, code="SI"),
    CountryInfo(
        "Solomon Islands",
        continents={"Oceania (Continent)"},
        realms={"Australasia"},
        code="SB",
    ),
    CountryInfo("Somalia", continents={"Africa"}, realms={"Afrotropic"}, code="SO"),
    CountryInfo(
        "South Africa", continents={"Africa"}, realms={"Afrotropic"}, code="ZA"
    ),
    CountryInfo(
        "South Georgia and the South Sandwich Islands",
        continents={"Antarctica"},
        realms=set(),
        code="GS",
    ),
    CountryInfo("South Korea", continents={"Asia"}, realms={"Palearctic"}, code="KR"),
    CountryInfo("South Sudan", continents={"Africa"}, realms={"Afrotropic"}, code="SS"),
    CountryInfo("Spain", continents={"Europe"}, realms={"Palearctic"}, code="ES"),
    CountryInfo("Sri Lanka", continents={"Asia"}, realms={"Indomalaya"}, code="LK"),
    CountryInfo("Sudan", continents={"Africa"}, realms={"Afrotropic"}, code="SD"),
    CountryInfo(
        "Suriname", continents={"South America"}, realms={"Neotropic"}, code="SR"
    ),
    CountryInfo(
        "Svalbard",
        continents={"Europe"},
        realms={"Palearctic"},
        code="NO-21",
        containing_code="SJ",
    ),
    CountryInfo("Sweden", continents={"Europe"}, realms={"Palearctic"}, code="SE"),
    CountryInfo("Switzerland", continents={"Europe"}, realms={"Palearctic"}, code="CH"),
    CountryInfo("Syria", continents={"Asia"}, realms={"Palearctic"}, code="SY"),
    CountryInfo(
        "São Tomé and Príncipe", continents={"Africa"}, realms={"Afrotropic"}, code="ST"
    ),
    CountryInfo(
        "Taiwan", continents={"Asia"}, realms={"Indomalaya", "Palearctic"}, code="TW"
    ),
    CountryInfo("Tajikistan", continents={"Asia"}, realms={"Palearctic"}, code="TJ"),
    CountryInfo("Tanzania", continents={"Africa"}, realms={"Afrotropic"}, code="TZ"),
    CountryInfo("Thailand", continents={"Asia"}, realms={"Indomalaya"}, code="TH"),
    CountryInfo("Togo", continents={"Africa"}, realms={"Afrotropic"}, code="TG"),
    CountryInfo(
        "Tokelau",
        continents={"Oceania (Continent)"},
        realms={"Oceania (Biorealm)"},
        code="TK",
    ),
    CountryInfo(
        "Tonga",
        continents={"Oceania (Continent)"},
        realms={"Oceania (Biorealm)"},
        code="TO",
    ),
    CountryInfo(
        "Trinidad and Tobago",
        continents={"South America"},
        realms={"Neotropic"},
        code="TT",
    ),
    CountryInfo(
        "Tristan da Cunha",
        continents=set(),
        realms=set(),
        code="TA",
        containing_code="SH",
    ),
    CountryInfo(
        "Tunisia", continents={"Africa"}, realms={"Afrotropic", "Palearctic"}, code="TN"
    ),
    CountryInfo(
        "Turkey", continents={"Asia", "Europe"}, realms={"Palearctic"}, code="TR"
    ),
    CountryInfo("Turkmenistan", continents={"Asia"}, realms={"Palearctic"}, code="TM"),
    CountryInfo(
        "Turks and Caicos Islands",
        continents={"North America"},
        realms={"Neotropic"},
        code="TC",
    ),
    CountryInfo(
        "Tuvalu",
        continents={"Oceania (Continent)"},
        realms={"Oceania (Biorealm)"},
        code="TV",
    ),
    CountryInfo("Uganda", continents={"Africa"}, realms={"Afrotropic"}, code="UG"),
    CountryInfo("Ukraine", continents={"Europe"}, realms={"Palearctic"}, code="UA"),
    CountryInfo(
        "United Arab Emirates", continents={"Asia"}, realms={"Afrotropic"}, code="AE"
    ),
    CountryInfo(
        "United Kingdom", continents={"Europe"}, realms={"Palearctic"}, code="GB"
    ),
    CountryInfo(
        "United States",
        continents={"North America"},
        realms={"Nearctic", "Neotropic"},
        code="US",
    ),
    CountryInfo(
        "United States Virgin Islands",
        continents={"North America"},
        realms={"Neotropic"},
        code="VI",
    ),
    CountryInfo(
        "Uruguay", continents={"South America"}, realms={"Neotropic"}, code="UY"
    ),
    CountryInfo("Uzbekistan", continents={"Asia"}, realms={"Palearctic"}, code="UZ"),
    CountryInfo(
        "Vanuatu", continents={"Oceania (Continent)"}, realms={"Australasia"}, code="VU"
    ),
    CountryInfo(
        "Vatican City", continents={"Europe"}, realms={"Palearctic"}, code="VA"
    ),
    CountryInfo(
        "Venezuela", continents={"South America"}, realms={"Neotropic"}, code="VE"
    ),
    CountryInfo("Vietnam", continents={"Asia"}, realms={"Indomalaya"}, code="VN"),
    CountryInfo(
        "Wake Island",
        continents={"Oceania (Continent)"},
        realms={"Oceania (Biorealm)"},
        code="UM-79",
        containing_code="UM",
    ),
    CountryInfo(
        "Wallis and Futuna",
        continents={"Oceania (Continent)"},
        realms={"Oceania (Biorealm)"},
        code="WF",
    ),
    CountryInfo(
        "Western Sahara", continents={"Africa"}, realms={"Palearctic"}, code="EH"
    ),
    CountryInfo(
        "Yemen",
        continents={"Asia", "Africa"},
        realms={"Afrotropic", "Palearctic"},
        code="YE",
    ),
    CountryInfo("Zambia", continents={"Africa"}, realms={"Afrotropic"}, code="ZM"),
    CountryInfo("Zimbabwe", continents={"Africa"}, realms={"Afrotropic"}, code="ZW"),
    CountryInfo("NA", continents={"NA"}, realms={"NA"}, code=None),
]
COUNTRIES = {c.name: c for c in COUNTRY_LIST}
SUBREGION_CODES = {
    "United States": {code for code, _ in plss.US_STATE_CODES.values()},
    "Australia": {"ACT", "NSW", "NT", "QLD", "SA", "TAS", "VIC", "WA"},
}
# NA is a whole-field placeholder. Keep Namibia spelled out in coded output.
COUNTRY_BY_CODE = {c.code: c for c in COUNTRY_LIST if c.code and c.code != "NA"}
COUNTRY_BY_CODE["CC"] = COUNTRIES["Cocos Islands"]
MDD_COUNTRY_BY_REGION_NAME = {country.name: country.name for country in COUNTRY_LIST}
for country in COUNTRY_LIST:
    for local_region_name in country.local_region_names:
        if local_region_name in MDD_COUNTRY_BY_REGION_NAME:
            raise ValueError(f"duplicate MDD Region name {local_region_name!r}")
        MDD_COUNTRY_BY_REGION_NAME[local_region_name] = country.name

if PERMISSIVE_RANGES:
    COUNTRIES["Bhutan"].realms.add("Palearctic")
    COUNTRIES["India"].realms.add("Palearctic")
    COUNTRIES["Egypt"].realms.add("Afrotropic")
    COUNTRIES["Taiwan"].realms.add("Palearctic")
    COUNTRIES["Pakistan"].realms.add("Palearctic")
    COUNTRIES["Nepal"].realms.add("Palearctic")
    COUNTRIES["Myanmar"].realms.add("Palearctic")
    COUNTRIES["Mauritania"].realms.add("Palearctic")
    COUNTRIES["Morocco"].realms.add("Afrotropic")
    COUNTRIES["Tunisia"].realms.add("Afrotropic")
    COUNTRIES["Algeria"].realms.add("Afrotropic")
    COUNTRIES["Mali"].realms.add("Palearctic")
    COUNTRIES["Niger"].realms.add("Palearctic")
    COUNTRIES["Oman"].realms.add("Palearctic")
    COUNTRIES["Yemen"].realms.add("Palearctic")
    COUNTRIES["Saudi Arabia"].realms.add("Afrotropic")
    COUNTRIES["United States"].realms.add("Neotropic")
    COUNTRIES["Kazakhstan"].continents.add("Europe")

T = TypeVar("T")


def batched(iterable: Iterable[T], n: int) -> Iterable[list[T]]:
    it = iter(iterable)
    while chunk := list(itertools.islice(it, n)):
        yield chunk


def format_single_synonym(nam: Name) -> str:
    return f"_{nam.root_name}_ {nam.get_full_authority()}"


def get_text_for_single_subspecies(subspecies: Taxon) -> str:
    assert subspecies.rank is Rank.subspecies, subspecies
    gen, sp, ssp = subspecies.valid_name.split(" ")
    name = f"_{gen[0]}. {sp[0]}. {ssp}_ {subspecies.base_name.get_full_authority()}"
    parens = []
    if subspecies.age is not AgeClass.extant:
        parens.append(subspecies.age.name.replace("_", " "))
    nams = {nam.resolve_variant() for nam in subspecies.get_names()}
    nams = {nam for nam in nams if nam != subspecies.base_name}
    if nams:
        nams_str = ", ".join(sorted(format_single_synonym(nam) for nam in nams))
        parens.append(f"synonyms: {nams_str}")
    if parens:
        return f"{name} ({'; '.join(parens)})"
    else:
        return name


def get_subspecies_text(taxon: Taxon) -> str:
    subspecies = [
        t
        for t in taxon.get_children()
        if t.rank is Rank.subspecies and t.base_name.status is Status.valid
    ]
    if not subspecies:
        return "NA"
    subspecies = sorted(subspecies, key=lambda t: t.valid_name)
    return "; ".join(get_text_for_single_subspecies(t) for t in subspecies)


class MDDSpeciesRow(TypedDict):
    sciName: str
    id: str
    phylosort: str
    mainCommonName: str
    otherCommonNames: str
    subclass: str
    infraclass: str
    magnorder: str
    superorder: str
    order: str
    suborder: str
    infraorder: str
    parvorder: str
    superfamily: str
    family: str
    subfamily: str
    tribe: str
    genus: str
    subgenus: str
    specificEpithet: str
    authoritySpeciesAuthor: str
    authoritySpeciesYear: str
    authorityParentheses: str
    originalNameCombination: str
    authoritySpeciesCitation: str
    authoritySpeciesLink: str
    typeVoucher: str
    typeKind: str
    typeVoucherURIs: str
    typeLocality: str
    typeLocalityLatitude: str
    typeLocalityLongitude: str
    nominalNames: str
    taxonomyNotes: str
    taxonomyNotesCitation: str
    distributionNotes: str
    distributionNotesCitation: str
    subregionDistribution: str
    countryDistribution: str
    continentDistribution: str
    biogeographicRealm: str
    iucnStatus: str
    extinct: str
    domestic: str
    flagged: str
    CMW_sciName: str
    diffSinceCMW: str
    MSW3_matchtype: str
    MSW3_sciName: str
    diffSinceMSW3: str


@dataclass
class Issue:
    row_idx: int
    mdd_id: str
    sci_name: str
    mdd_column: str
    mdd_value: str
    description: str
    suggested_change: str | None = None
    extra_key: str | None = None
    suggested_row: dict[str, str] | None = None
    blocking: bool = False

    def describe(self) -> str:
        text = f"{self.sci_name} ({self.mdd_id or 'no id'}): {self.mdd_column}: {self.mdd_value!r}: {self.description}"
        if self.suggested_change is not None:
            text += f" (suggested fix: {self.suggested_change!r})"
        if self.suggested_row is not None:
            nonempty = {
                key: value for key, value in self.suggested_row.items() if value
            }
            text += f" (suggested row: {nonempty!r})"
        return text

    def group_description(self) -> str:
        if self.suggested_row is not None:
            return f"{self.mdd_column}: add rows to species sheet"
        match bool(self.mdd_value), bool(self.suggested_change):
            case True, True:
                return f"{self.mdd_column}: textual differences"
            case True, False:
                return f"{self.mdd_column}: species sheet unexpectedly has data"
            case _:
                return f"{self.mdd_column}: add data to species sheet"


@dataclass(frozen=True)
class ChangefileEntry:
    line_number: int
    mdd_id: str
    column: str
    old_text: str
    new_text: str | None
    comment: str | None = None


def _raise_changefile_error(path: Path, line_number: int, message: str) -> NoReturn:
    raise ValueError(f"{path}:{line_number}: {message}")


def _link_citations(old_text: str, article_names: object) -> str:
    """Resolve guarded citation replacements after catalogue IDs have been assigned."""
    parts = old_text.split("|")
    if not isinstance(article_names, dict) or not article_names:
        raise ValueError("link_citations requires a nonempty article_names mapping")
    citations = {}
    for original, name in article_names.items():
        if (
            not original
            or original not in parts
            or not isinstance(name, str)
            or not name
        ):
            raise ValueError(f"invalid citation mapping {original!r} to {name!r}")
        try:
            article = Article.get(name=name)
        except Article.DoesNotExist as exc:
            raise ValueError(
                f"missing Article {name!r}, apply the catalogue manifest first"
            ) from exc
        if article.is_invalid():
            raise ValueError(f"invalid Article {name!r}")
        citations[original] = article.cite("mdd")
    return "|".join(citations.get(part, part) for part in parts)


def parse_changefile(path: Path) -> list[ChangefileEntry]:
    """Parse a JSONL file of reviewed changes to the MDD species sheet."""
    entries: list[ChangefileEntry] = []
    seen_targets: set[tuple[str, str]] = set()
    for line_number, raw_line in enumerate(
        path.read_text(encoding="utf-8").splitlines(), start=1
    ):
        line = raw_line.strip()
        if not line:
            continue
        try:
            data = json.loads(line)
        except json.JSONDecodeError as exc:
            _raise_changefile_error(path, line_number, f"invalid JSON: {exc.msg}")
        if not isinstance(data, dict):
            _raise_changefile_error(
                path, line_number, "each line must be a JSON object"
            )
        allowed_keys = {
            "taxon_id",
            "column",
            "old_text",
            "action",
            "new_text",
            "comment",
        }
        if data.get("action") == "link_citations":
            allowed_keys.add("article_names")
        unknown_keys = set(data) - allowed_keys
        if unknown_keys:
            _raise_changefile_error(
                path, line_number, f"unknown fields: {', '.join(sorted(unknown_keys))}"
            )
        missing_keys = {"taxon_id", "column", "old_text", "action"} - set(data)
        if missing_keys:
            _raise_changefile_error(
                path,
                line_number,
                f"missing required fields: {', '.join(sorted(missing_keys))}",
            )
        taxon_id = data["taxon_id"]
        if isinstance(taxon_id, bool) or not isinstance(taxon_id, (int, str)):
            _raise_changefile_error(
                path, line_number, "taxon_id must be an integer or digit string"
            )
        mdd_id = str(taxon_id)
        if not mdd_id.isdigit():
            _raise_changefile_error(
                path, line_number, "taxon_id must be an integer or digit string"
            )
        column = data["column"]
        if not isinstance(column, str):
            _raise_changefile_error(path, line_number, "column must be a string")
        old_text = data["old_text"]
        if not isinstance(old_text, str):
            _raise_changefile_error(path, line_number, "old_text must be a string")
        action = data["action"]
        if not isinstance(action, str):
            _raise_changefile_error(path, line_number, "action must be a string")
        comment = data.get("comment")
        if comment is not None and not isinstance(comment, str):
            _raise_changefile_error(path, line_number, "comment must be a string")
        if action == "replace":
            if "new_text" not in data:
                _raise_changefile_error(
                    path, line_number, "replace action requires new_text"
                )
            new_text = data["new_text"]
            if not isinstance(new_text, str):
                _raise_changefile_error(path, line_number, "new_text must be a string")
        elif action == "link_citations":
            if column not in _NOTE_CITATION_COLUMNS or "new_text" in data:
                _raise_changefile_error(
                    path,
                    line_number,
                    "link_citations requires a note citation column and no new_text",
                )
            try:
                new_text = _link_citations(old_text, data.get("article_names"))
            except ValueError as exc:
                _raise_changefile_error(path, line_number, str(exc))
        elif action == "manual_review":
            if "new_text" in data:
                _raise_changefile_error(
                    path, line_number, "manual_review action must not include new_text"
                )
            new_text = None
        else:
            _raise_changefile_error(
                path,
                line_number,
                f"action must be 'replace', 'link_citations' or 'manual_review', not {action!r}",
            )
        target = (mdd_id, column)
        if target in seen_targets:
            raise ValueError(
                f"{path}:{line_number}: duplicate change for taxon ID {mdd_id}, "
                f"column {column}"
            )
        seen_targets.add(target)
        entries.append(
            ChangefileEntry(line_number, mdd_id, column, old_text, new_text, comment)
        )
    return entries


@dataclass(frozen=True)
class DistributionEvidence:
    country: str
    kind: str
    record: str
    location: str
    source: str
    detail: str
    link: str = ""
    us_state: str | None = None


def _evidence_sort_key(evidence: DistributionEvidence) -> tuple[str, str, str]:
    return evidence.kind, evidence.record, evidence.location


@dataclass(frozen=True)
class DistributionProblem:
    mdd_id: str
    species: str
    taxon_id: int | None
    country: str
    mdd_country_distribution: str
    suggested_country_distribution: str
    evidence: tuple[DistributionEvidence, ...]
    us_state: str | None = None
    mdd_subregion_distribution: str = ""
    suggested_subregion_distribution: str = ""

    def to_row(self) -> dict[str, str | int]:
        return {
            "mdd_id": self.mdd_id,
            "species": self.species,
            "taxon_id": self.taxon_id or "",
            "missing_country": self.country if self.us_state is None else "",
            "missing_us_state": self.us_state or "",
            "mdd_subregion_distribution": self.mdd_subregion_distribution,
            "suggested_subregion_distribution": self.suggested_subregion_distribution,
            "country_known_to_mdd": "yes" if self.country in COUNTRIES else "no",
            "mdd_country_distribution": self.mdd_country_distribution,
            "suggested_country_distribution": self.suggested_country_distribution,
            "evidence_count": len(self.evidence),
            "evidence_types": "|".join(
                sorted({evidence.kind for evidence in self.evidence})
            ),
            "evidence_records": "|".join(evidence.record for evidence in self.evidence),
            "evidence_locations": "|".join(
                dict.fromkeys(evidence.location for evidence in self.evidence)
            ),
            "evidence_sources": "|".join(
                dict.fromkeys(
                    evidence.source for evidence in self.evidence if evidence.source
                )
            ),
            "evidence_details": " || ".join(
                evidence.detail for evidence in self.evidence
            ),
            "evidence_links": "|".join(
                evidence.link for evidence in self.evidence if evidence.link
            ),
            "review_status": "",
            "review_comment": "",
        }


DISTRIBUTION_PROBLEM_COLUMNS = [
    "mdd_id",
    "species",
    "taxon_id",
    "missing_country",
    "country_known_to_mdd",
    "mdd_country_distribution",
    "suggested_country_distribution",
    "missing_us_state",
    "mdd_subregion_distribution",
    "suggested_subregion_distribution",
    "evidence_count",
    "evidence_types",
    "evidence_records",
    "evidence_locations",
    "evidence_sources",
    "evidence_details",
    "evidence_links",
    "review_status",
    "review_comment",
]


def get_type_locality_region_path(region: Region) -> list[str]:
    """Return the MDD country followed by its subregions, retaining non-MDD fallbacks."""
    subregions: list[str] = []
    for current in itertools.chain([region], region.all_parents()):
        if country := MDD_COUNTRY_BY_REGION_NAME.get(current.name):
            return [country, *reversed(subregions)]
        subregions.append(current.name)
        if current.kind in (
            RegionKind.planet,
            RegionKind.continent,
            RegionKind.country,
            RegionKind.sea,
        ):
            break
    return list(reversed(subregions))


def _distribution_for_location(location: Any) -> tuple[str | None, str | None]:
    child = None
    for region in itertools.chain([location.region], location.region.all_parents()):
        if country := MDD_COUNTRY_BY_REGION_NAME.get(region.name):
            # Only the direct child of the US can be a state. Stop at the
            # first MDD country so outlying territories stay separate.
            if country == "United States" and child is not None:
                state = plss.US_STATE_CODES.get(
                    child.name.removesuffix(" (United States)")
                )
                if state is not None:
                    return country, state[0]
            return country, None
        child = region
    return None, None


def _country_for_location(location: Any) -> str | None:
    return _distribution_for_location(location)[0]


def _distribution_code(country: str) -> str:
    code = COUNTRIES[country].code
    return code if code and code != "NA" else country


def _mdd_distribution_has_country(country: str, mdd_countries: Container[str]) -> bool:
    if country in mdd_countries:
        return True
    if not USE_ISO_3166:
        return False
    return _distribution_code(country) in mdd_countries or (
        country == "Cocos Islands" and "CC" in mdd_countries
    )


_NON_DISTRIBUTION_VALIDITIES = {
    OccurrenceValidity.rejected,
    OccurrenceValidity.occurrence_dubious,
    OccurrenceValidity.classification_dubious,
    OccurrenceValidity.incidental,
}
_GLOBALLY_EXTINCT_AGES = {AgeClass.recently_extinct, AgeClass.holocene}
# Location ages use years before present (1950). Archaeological evidence
# predating 1500 cannot establish current range on its own.
_MDD_HISTORICAL_CUTOFF_BP = 1950 - 1500


def _taxon_is_globally_extinct(taxon: Taxon) -> bool:
    try:
        taxon = taxon.parent_of_rank(Rank.species)
    except AttributeError, ValueError:
        pass
    return taxon.age in _GLOBALLY_EXTINCT_AGES


def _occurrence_record_validities(
    record: Any, *, assessment: bool
) -> set[OccurrenceValidity]:
    tag_type = (
        OccurrenceRecordTag.ValidityAssessment
        if assessment
        else OccurrenceRecordTag.ValidityFromSource
    )
    return {tag.validity for tag in record.tags if isinstance(tag, tag_type)}


def _occurrence_record_presence(
    record: Any, taxon: Taxon
) -> DistributionPresence | None:
    regional_tag = get_effective_regional_tag(
        taxon, record.location.region, TaxonTag.RegionalPresence
    )
    if regional_tag is not None:
        return regional_tag.presence
    source_presences = {
        tag.presence
        for tag in record.tags
        if isinstance(tag, OccurrenceRecordTag.PresenceFromSource)
    }
    if DistributionPresence.extirpated in source_presences:
        return DistributionPresence.extirpated
    if len(source_presences) == 1:
        return next(iter(source_presences))
    return None


def _regional_origin_excludes_distribution_evidence(taxon: Taxon, region: Any) -> bool:
    regional_tag = get_effective_regional_tag(taxon, region, TaxonTag.RegionalOrigin)
    return (
        regional_tag is not None
        and regional_tag.origin is DistributionOrigin.introduced
    )


def _occurrence_record_is_distribution_evidence(record: Any, taxon: Taxon) -> bool:
    assessments = _occurrence_record_validities(record, assessment=True)
    validities = assessments or _occurrence_record_validities(record, assessment=False)
    if validities & _NON_DISTRIBUTION_VALIDITIES:
        return False
    if _regional_origin_excludes_distribution_evidence(taxon, record.location.region):
        return False
    presence = _occurrence_record_presence(record, taxon)
    if not _taxon_is_globally_extinct(taxon):
        if presence is DistributionPresence.extirpated:
            return False
        youngest_age = get_youngest_location_age(record.location)
        if youngest_age is not None and youngest_age > _MDD_HISTORICAL_CUTOFF_BP:
            return False
    return True


def _distribution_status_note(record: Any, taxon: Taxon) -> str:
    parts = []
    origin_tag = get_effective_regional_tag(
        taxon, record.location.region, TaxonTag.RegionalOrigin
    )
    if origin_tag is not None and origin_tag.origin is not DistributionOrigin.native:
        parts.append(origin_tag.origin.name.replace("_", " "))
    presence = _occurrence_record_presence(record, taxon)
    if presence is not None and presence is not DistributionPresence.resident:
        parts.append(presence.name.replace("_", " "))
    if not parts:
        return ""
    return f"; regional status: {', '.join(parts)}"


def get_taxon_distribution_evidence(taxon: Taxon) -> list[DistributionEvidence]:
    """Return country and US state evidence from source-backed OccurrenceRecords."""
    evidence = []
    for record in cast(Any, taxon).occurrence_records:
        if (
            record.is_invalid()
            or record.location is None
            or not _occurrence_record_is_distribution_evidence(record, taxon)
        ):
            continue
        country, us_state = _distribution_for_location(record.location)
        if country is None:
            continue
        article = record.classification_entry.article
        page = record.get_page()
        page_detail = f", p. {page}" if page else ""
        evidence.append(
            DistributionEvidence(
                country=country,
                us_state=us_state,
                kind="OccurrenceRecord",
                record=f"OR:{record.id}",
                location=record.location.name,
                source=article.name,
                detail=(
                    f"{record.basis.name} record at {record.locality_text} "
                    f"from {article.name}{page_detail}"
                    f"{_distribution_status_note(record, taxon)}"
                ),
                link=record.get_absolute_url(),
            )
        )
    return evidence


def _get_hesp_name(syn: Syn) -> Name | None:
    hesp_id = syn.get("Hesp_id", "")
    if not hesp_id.isdigit():
        return None
    try:
        return Name.get(id=int(hesp_id))
    except Name.DoesNotExist:
        return None


def _get_name_with_type_locality(name: Name) -> Name:
    """Follow nomen-novum links to the Name that owns the type locality."""
    seen_ids: set[int] = set()
    while name.type_locality is None:
        if name.id in seen_ids:
            break
        seen_ids.add(name.id)
        replaced_name = name.get_tag_target(NameTag.NomenNovumFor)
        if replaced_name is None:
            break
        name = replaced_name
    return name


def _name_type_locality_is_distribution_evidence(name: Name) -> bool:
    if name.taxon.age not in {
        AgeClass.extant,
        AgeClass.recently_extinct,
        AgeClass.holocene,
    }:
        return False
    location = name.type_locality
    if location is not None and (
        location.min_period is not None or location.max_period is not None
    ):
        min_period = location.min_period
        max_period = location.max_period
        if (
            min_period is None
            or min_period.name != "Recent"
            or max_period is None
            or max_period.name != "Recent"
        ):
            return False
    validities = [
        tag.validity
        for tag in name.type_tags
        if isinstance(tag, TypeTag.TypeLocalityValidity)
    ]
    if any(validity is not OccurrenceValidity.valid for validity in validities):
        return False
    if (
        location is not None
        and hasattr(location, "region")
        and _regional_origin_excludes_distribution_evidence(name.taxon, location.region)
    ):
        return False
    regional_presence = (
        get_effective_regional_tag(
            name.taxon, location.region, TaxonTag.RegionalPresence
        )
        if location is not None and hasattr(location, "region")
        else None
    )
    presence = regional_presence.presence if regional_presence is not None else None
    return not (
        presence is DistributionPresence.extirpated
        and not _taxon_is_globally_extinct(name.taxon)
    )


def _distribution_sort_key(item: str) -> tuple[bool, str]:
    return "?" in item, item.replace("?", "").strip().casefold()


_SUBREGION_LIST = re.compile(
    r"(?P<country>[^()]+)\((?P<subregions>[^()]+)\)(?P<suffix>\??)"
)


def _subregion_parent(match: re.Match[str]) -> str:
    parent = match["country"].strip()
    return "United States" if parent == "USA" else parent


def _us_states(raw: str) -> set[str]:
    return {
        code.strip().removesuffix("?").strip().upper()
        for item in raw.split("|")
        if (match := _SUBREGION_LIST.fullmatch(item))
        and _subregion_parent(match) == "United States"
        for code in match["subregions"].split(",")
    }


def _with_us_state(raw: str, state: str) -> str:
    items = [] if raw in ("", "NA") else raw.split("|")
    for i, item in enumerate(items):
        match = _SUBREGION_LIST.fullmatch(item)
        if match is None:
            return ""  # Leave malformed lists for the standalone lint.
        if _subregion_parent(match) == "United States":
            items[i] = _sort_subregions(
                f"{match['country']}({match['subregions']},{state}){match['suffix']}"
            )
            break
    else:
        items.append(f"USA({state})")
    return "|".join(sorted(items, key=_distribution_sort_key))


def _sort_subregions(item: str) -> str:
    match = _SUBREGION_LIST.fullmatch(item)
    if match is None:
        return item
    subregions = sorted(
        (part.strip() for part in match["subregions"].split(",") if part.strip()),
        key=_distribution_sort_key,
    )
    if not subregions:
        return item
    return f"{match['country']}({','.join(subregions)}){match['suffix']}"


@functools.cache
def get_msw3_species_entries() -> tuple[ClassificationEntry, ...]:
    """Return classification entries recognized at species rank in MSW3."""
    article = Article.select_valid().filter(Article.name == MSW3_ARTICLE_NAME).get()
    return tuple(
        classification_entry
        for classification_entry in article.get_classification_entries_with_children()
        if is_counted_msw3_species_entry(classification_entry)
    )


def is_counted_msw3_species_entry(entry: ClassificationEntry) -> bool:
    """Return whether an MSW3 entry contributes to its accepted species count."""
    return entry.rank is Rank.species and not entry.has_tag(
        ClassificationEntryTag.TreatedAsDubious
    )


@functools.cache
def get_msw3_species_names() -> frozenset[str]:
    """Return scientific names recognized at species rank in MSW3."""
    return frozenset(
        classification_entry.name.replace(" ", "_")
        for classification_entry in get_msw3_species_entries()
    )


@dataclass
class MDDSpecies:
    row_idx: int
    row: MDDSpeciesRow

    def make_issue(
        self, col_name: str, description: str, suggested_value: str | None = None
    ) -> Issue:
        extra_key = self.row["genus"] if col_name == "subgenus" else None
        return Issue(
            self.row_idx,
            self.row["id"],
            self.row["sciName"],
            col_name,
            str(self.row.get(col_name, "")),
            description,
            suggested_value,
            extra_key=extra_key,
        )

    def lint_standalone(self) -> Iterable[Issue]:
        for column_name in MDDSpeciesRow.__annotations__:
            if column_name not in ALLOWED_EMPTY_COLUMNS and not self.row.get(
                column_name
            ):
                yield self.make_issue(column_name, "missing value")
        for col, rgx in COLUMN_TO_REGEX.items():
            if col in self.row and not re.fullmatch(rgx, self.row[col]):  # type: ignore[literal-required]
                yield self.make_issue(col, f"does not follow expected format {rgx!r}")

        if "genus" in self.row and "specificEpithet" in self.row:
            expected_sci_name = f"{self.row['genus']}_{self.row['specificEpithet']}"
            if self.row["sciName"] != expected_sci_name:
                yield self.make_issue(
                    "sciName",
                    "does not match name inferred from 'genus' and 'specificEpithet' columns",
                    expected_sci_name,
                )
        # Alert if the main common name is also listed among other common names
        main_cn = (self.row.get("mainCommonName") or "").strip()
        if main_cn:
            other_raw = self.row.get("otherCommonNames") or ""
            if other_raw:
                parts = [p.strip() for p in other_raw.split("|") if p.strip()]
                if any(p.casefold() == main_cn.casefold() for p in parts):
                    cleaned = "|".join(
                        p for p in parts if p.casefold() != main_cn.casefold()
                    )
                    yield self.make_issue(
                        "otherCommonNames",
                        "contains mainCommonName; should not duplicate the primary name",
                        cleaned,
                    )
        yield from self.lint_repeated_spaces()
        yield from self.lint_msw3_taxonomy_notes()
        yield from self.lint_taxonomy_note_citation()
        yield from self.lint_distribution_standalone()

    def lint_repeated_spaces(self) -> Iterable[Issue]:
        for column_name in FREE_FORM_TEXT_COLUMNS:
            value = self.row.get(column_name)
            if not isinstance(value, str):
                continue
            cleaned = re.sub(r" {2,}", " ", value.strip())
            if cleaned == value:
                continue
            descriptions = []
            if value != value.strip():
                descriptions.append("leading or trailing whitespace")
            if "  " in value:
                descriptions.append("repeated spaces")
            yield self.make_issue(
                column_name, f"contains {' and '.join(descriptions)}", cleaned
            )

    def lint_msw3_taxonomy_notes(self) -> Iterable[Issue]:
        taxonomy_notes = (self.row.get("taxonomyNotes") or "").strip()
        if taxonomy_notes and taxonomy_notes != "NA":
            return

        if (
            self.row.get("diffSinceMSW3") == "1"
            or self.row.get("MSW3_matchtype") == "unmatched"
        ):
            yield self.make_issue(
                "taxonomyNotes",
                "species was not recognized at species rank in MSW3, but the "
                "taxonomic change from MSW3 is not documented",
            )
            return

        msw3_sci_name = (self.row.get("MSW3_sciName") or "").strip()
        current_sci_name = (self.row.get("sciName") or "").strip()
        if (
            msw3_sci_name not in {"", "NA"}
            and current_sci_name
            and msw3_sci_name != current_sci_name
        ):
            yield self.make_issue(
                "taxonomyNotes",
                f"scientific name differs from MSW3 ({msw3_sci_name}), but the "
                "change is not documented",
            )

    def lint_taxonomy_note_citation(self) -> Iterable[Issue]:
        taxonomy_notes = (self.row.get("taxonomyNotes") or "").strip()
        citation = (self.row.get("taxonomyNotesCitation") or "").strip()
        if (
            taxonomy_notes in {"", "NA"}
            or citation not in {"", "NA"}
            or taxonomy_notes.casefold() == RECENTLY_EXTINCT_TAXONOMY_NOTE
        ):
            return
        yield self.make_issue(
            "taxonomyNotesCitation",
            "taxonomyNotes is present but taxonomyNotesCitation is missing",
        )

    def get_countries(self) -> set[str]:
        if not self.row.get("countryDistribution"):
            return set()
        else:
            return {
                c.strip()
                for c in self.row["countryDistribution"].replace("?", "").split("|")
            }

    def lint_distribution_order(self) -> Iterable[Issue]:
        for column_name in (
            "countryDistribution",
            "subregionDistribution",
            "continentDistribution",
            "biogeographicRealm",
        ):
            raw_countries = self.row.get(column_name)
            if raw_countries:
                assert isinstance(raw_countries, str)
                items = raw_countries.split("|")
                if column_name == "subregionDistribution":
                    items = [_sort_subregions(item) for item in items]
                suggested = "|".join(sorted(items, key=_distribution_sort_key))
                if suggested != raw_countries:
                    yield self.make_issue(
                        column_name,
                        "list is not sorted alphabetically with uncertain entries last",
                        suggested,
                    )

    def lint_distribution_standalone(self) -> Iterable[Issue]:
        countries = self.get_countries()
        if not countries:
            yield self.make_issue("countryDistribution", "missing country distribution")
        yield from self.lint_distribution_order()
        raw = self.row.get("countryDistribution") or ""
        entries = [part.strip() for part in raw.split("|") if part.strip()]
        if len(entries) > len(countries):
            confirmed = {part for part in entries if not part.endswith("?")}
            unique = [name if name in confirmed else name + "?" for name in countries]
            yield self.make_issue(
                "countryDistribution",
                "country listed more than once",
                "|".join(sorted(unique, key=_distribution_sort_key)),
            )
        subregions: defaultdict[str, Counter[str]] = defaultdict(Counter)
        for item in (self.row.get("subregionDistribution") or "").split("|"):
            if not item or item == "NA":
                continue
            match = _SUBREGION_LIST.fullmatch(item)
            if match is None:
                yield self.make_issue(
                    "subregionDistribution", f"invalid subregion list {item!r}"
                )
                continue
            parent = _subregion_parent(match)
            codes = [code.strip() for code in match["subregions"].split(",")]
            if parent in SUBREGION_CODES:
                invalid = sorted({
                    code
                    for code in codes
                    if code.removesuffix("?") not in SUBREGION_CODES[parent]
                })
                if invalid:
                    yield self.make_issue(
                        "subregionDistribution",
                        f"invalid subregion codes for {parent}: {', '.join(map(repr, invalid))}",
                    )
            subregions[parent].update(
                code.removesuffix("?").strip().upper() for code in codes if code
            )
            if parent in COUNTRIES and not _mdd_distribution_has_country(
                parent, countries
            ):
                yield self.make_issue(
                    "subregionDistribution",
                    f"subregions listed for absent country {parent!r}",
                )
            elif (
                parent + "?" in entries
                and parent not in entries
                and not item.endswith("?")
                and any(code and not code.endswith("?") for code in codes)
            ):
                yield self.make_issue(
                    "subregionDistribution",
                    f"confirmed subregion of predicted country {parent!r}",
                )
        for parent, counts in subregions.items():
            duplicates = sorted(code for code, n in counts.items() if code and n > 1)
            if duplicates:
                yield self.make_issue(
                    "subregionDistribution",
                    f"duplicate subregion codes for {parent}: {', '.join(duplicates)}",
                )

        if USE_ISO_3166:
            # Suggest converting country names to ISO or MDD codes, preserving
            # existing codes and dropping unrecognized entries.
            # Accept existing codes and map known names where a code is available.
            # Preserve uncertainty marker '?' per-part if present in the original.
            code_to_uncertain: dict[str, bool] = {}
            unrecognized: list[str] = []
            for p in entries:
                uncertain = "?" in p
                base = p.replace("?", "").strip()
                code: str | None = None
                if base in COUNTRY_BY_CODE:
                    code = COUNTRY_BY_CODE[base].code
                elif len(base) == 2 and base.isupper() and base.isalpha():
                    code = base
                elif base in COUNTRIES:
                    # Keep a named unit when it has no independent code.
                    code = _distribution_code(base)
                if code is None:
                    unrecognized.append(p)
                    continue
                # A confirmed record takes precedence over a prediction.
                code_to_uncertain[code] = (
                    code_to_uncertain.get(code, True) and uncertain
                )
            if code_to_uncertain:
                items = sorted(
                    code_to_uncertain.items(), key=lambda item: (item[1], item[0])
                )
                suggested = "|".join(code + ("?" if unc else "") for code, unc in items)
                # Only suggest if the field is not already exactly these codes
                # (i.e., if it contains names or differs after normalization)
                if suggested != raw:
                    desc = "convert to ISO and MDD region codes"
                    if unrecognized:
                        desc += f"; dropped unrecognized: {', '.join(sorted(set(unrecognized)))}"
                    yield self.make_issue(
                        "countryDistribution", desc, suggested_value=suggested
                    )

        if not self.row.get("continentDistribution"):
            yield self.make_issue(
                "continentDistribution", "missing continent distribution"
            )
            continents = set()
        else:
            continents = {
                c.strip()
                for c in self.row["continentDistribution"].replace("?", "").split("|")
            }
            for continent in continents:
                if continent not in CONTINENTS:
                    yield self.make_issue(
                        "continentDistribution", f"unknown continent {continent!r}"
                    )

        if not self.row.get("biogeographicRealm"):
            yield self.make_issue("biogeographicRealm", "missing biogeographic realm")
            realms = set()
        else:
            realms = {
                c.strip()
                for c in self.row["biogeographicRealm"].replace("?", "").split("|")
            }
            for realm in realms:
                if realm not in REALMS:
                    yield self.make_issue(
                        "biogeographicRealm", f"unknown realm {realm!r}"
                    )

        expected_continents = set()
        expected_cont_to_countries = defaultdict(set)
        allowed_continents = set()
        expected_realms = set()
        expected_realm_to_countries = defaultdict(set)
        allowed_realms = set()

        for country in countries:
            if USE_ISO_3166 and country not in COUNTRIES and country in COUNTRY_BY_CODE:
                country = COUNTRY_BY_CODE[country].name
            if country not in COUNTRIES:
                yield self.make_issue(
                    "countryDistribution", f"unknown country {country!r}"
                )
                continue
            country_data = COUNTRIES[country]
            if len(country_data.continents) == 1:
                expected_continents.update(country_data.continents)
                for cont in country_data.continents:
                    expected_cont_to_countries[cont].add(country)
            allowed_continents.update(country_data.continents)
            if len(country_data.realms) == 1:
                expected_realms.update(country_data.realms)
                for realm in country_data.realms:
                    expected_realm_to_countries[realm].add(country)
            allowed_realms.update(country_data.realms)

        if not CHECK_CONTINENTS_AND_REALMS:
            return

        if continents - allowed_continents:
            yield self.make_issue(
                "continentDistribution",
                f"occurs in {sorted(continents - allowed_continents)} but not in any "
                f"countries assigned to them (countries: {sorted(countries)})",
            )
        if missing_expected_cont := (expected_continents - continents):
            text = ", ".join(
                f"{cont} (based on {sorted(expected_cont_to_countries[cont])})"
                for cont in missing_expected_cont
            )
            yield self.make_issue(
                "continentDistribution", f"missing expected continents {text}"
            )
        if realms - allowed_realms - {"Marine"}:
            yield self.make_issue(
                "biogeographicRealm",
                f"occurs in {sorted(realms - allowed_realms)} but not in any countries "
                f"assigned to them (countries: {sorted(countries)})",
            )
        if "Marine" not in realms and (
            missing_expected_realm := (expected_realms - realms)
        ):
            text = ", ".join(
                f"{realm} (based on {sorted(expected_realm_to_countries[realm])})"
                for realm in sorted(missing_expected_realm)
            )
            yield self.make_issue(
                "biogeographicRealm", f"missing expected realms {text}"
            )


def syn_status_is_any(syn: Syn, statuses: Iterable[str]) -> bool:
    syn_statuses = {
        status.strip() for status in syn["MDD_nomenclature_status"].split("|")
    }
    return any(status in syn_statuses for status in statuses)


def get_ranks(taxon: Taxon) -> dict[str, str]:
    ranks: dict[str, str] = {}
    parents: list[Taxon | None] = []
    for rank in RANK_ENUMS:
        try:
            parent = taxon.parent_of_rank(rank)
        except ValueError:
            if (
                parents
                and parents[-1] is not None
                and any(
                    taxon.age in (AgeClass.extant, AgeClass.recently_extinct)
                    for taxon in parents[-1].children_of_rank(rank)
                )
            ):
                parent_name = "incertae sedis"
                parents.append(None)
            else:
                parent_name = "NA"
        else:
            if parent.is_nominate_subgenus():
                parent_name = parent.base_name.root_name
            else:
                parent_name = parent.valid_name
            parents.append(parent)
        ranks[rank.name] = parent_name
    return ranks


@dataclass
class SpeciesWithSyns:
    species: MDDSpecies
    base_name: Syn
    syns: list[Syn]
    _hesp_taxon_cache: Taxon | object | None = field(
        default=_TAXON_NOT_CACHED, init=False, repr=False
    )

    def get_expected_type_locality(self) -> str:
        type_locality = self.base_name.get("MDD_original_type_locality", "")
        return f'"{type_locality}"' if type_locality else ""

    def get_expected_nominal_names(self) -> str:
        names = [
            syn
            for syn in self.syns
            if not syn_status_is_any(
                syn, ("name_combination", "subsequent_usage", "misidentification")
            )
        ]
        names = sorted(
            names,
            key=lambda syn: (
                syn["MDD_year"],
                syn["MDD_root_name"],
                syn["MDD_nomenclature_status"],
                syn["MDD_syn_ID"],
            ),
        )
        return "|".join(self.stringify_syn(syn) for syn in names)

    def stringify_syn(self, syn: Syn) -> str:
        parens = syn["MDD_authority_parentheses"] == "1"
        year = f", {syn['MDD_year']}" if syn["MDD_year"] else ""
        status = (
            f" [{syn['MDD_nomenclature_status'].replace('_', ' ')}]"
            if syn["MDD_nomenclature_status"] != "available"
            else ""
        )
        return f"{syn['MDD_root_name']} {'(' if parens else ''}{syn['MDD_author']}{year}{')' if parens else ''}{status}"

    def get_hesp_taxon(self) -> Taxon | None:
        if self._hesp_taxon_cache is not _TAXON_NOT_CACHED:
            return cast(Taxon | None, self._hesp_taxon_cache)
        sci_name = (
            self.base_name.get("MDD_species") or self.species.row["sciName"]
        ).replace("_", " ")
        taxa = [
            t
            for t in Taxon.select_valid().filter(Taxon.valid_name == sci_name)
            if t.rank is Rank.species and t.base_name.status is Status.valid
        ]
        tagged_taxa = [
            t
            for t in taxa
            if any(
                isinstance(tag, TaxonTag.MDD) and tag.id == self.species.row["id"]
                for tag in t.tags
            )
        ]
        if len(tagged_taxa) == 1:
            result = tagged_taxa[0]
        elif len(taxa) == 1:
            result = taxa[0]
        elif tagged_taxa:
            raise ValueError(f"Multiple taxa found for species: {tagged_taxa}")
        else:
            result = None
        self._hesp_taxon_cache = result
        return result

    def get_distribution_evidence(
        self, taxon: Taxon | None, mdd_countries: set[str]
    ) -> list[DistributionEvidence]:
        evidence = []
        for syn in self.syns:
            name = _get_hesp_name(syn)
            if name is None:
                continue
            type_locality_name = _get_name_with_type_locality(name)
            if type_locality_name.type_locality is None:
                continue
            country, us_state = _distribution_for_location(
                type_locality_name.type_locality
            )
            if country is None:
                continue
            if _mdd_distribution_has_country(country, mdd_countries):
                continue
            if not _name_type_locality_is_distribution_evidence(type_locality_name):
                continue
            syn_id = syn.get("MDD_syn_ID", "")
            record = f"N:{name.id}"
            if syn_id:
                record += f" / MDD synonym:{syn_id}"
            evidence.append(
                DistributionEvidence(
                    country=country,
                    us_state=us_state,
                    kind="Type locality",
                    record=record,
                    location=syn.get("MDD_original_type_locality", ""),
                    source=syn.get("MDD_authority_citation", ""),
                    detail=f"type locality of synonym {self.stringify_syn(syn)}",
                    link=name.get_absolute_url(),
                )
            )
        if taxon is not None:
            # Evaluate regional exclusions on the taxon that owns each record.
            evidence.extend(
                item
                for owner in (taxon, *taxon.children_of_rank(Rank.subspecies))
                for item in get_taxon_distribution_evidence(owner)
                if not _mdd_distribution_has_country(item.country, mdd_countries)
            )
        return evidence

    @functools.cached_property
    def distribution_problems(self) -> list[DistributionProblem]:
        """Share the evidence scan between the sync warnings and the CSV report."""
        return self.get_distribution_problems()

    def get_distribution_problems(self) -> list[DistributionProblem]:
        mdd_countries = self.species.get_countries()
        if mdd_countries & {"Domesticated", "NA"}:
            return []
        taxon = self.get_hesp_taxon()
        by_country: dict[str, list[DistributionEvidence]] = defaultdict(list)
        by_state: dict[str, list[DistributionEvidence]] = defaultdict(list)
        subregions = self.species.row.get("subregionDistribution") or ""
        listed_states = _us_states(subregions)
        # Retain US evidence even when the country is already listed.
        for evidence in self.get_distribution_evidence(
            taxon, mdd_countries - {"United States", "US"}
        ):
            by_country[evidence.country].append(evidence)
            if evidence.us_state is not None and evidence.us_state not in listed_states:
                by_state[evidence.us_state].append(evidence)
        problems = []
        for country, country_evidence in sorted(by_country.items()):
            if _mdd_distribution_has_country(country, mdd_countries):
                continue
            mdd_country = country
            if USE_ISO_3166 and country in COUNTRIES:
                mdd_country = _distribution_code(country)
            current_distribution = self.species.row.get("countryDistribution", "")
            entries = [
                part.strip() for part in current_distribution.split("|") if part.strip()
            ]
            suggested_distribution = "|".join(
                sorted([*entries, mdd_country], key=_distribution_sort_key)
            )
            problems.append(
                DistributionProblem(
                    mdd_id=self.species.row["id"],
                    species=self.species.row["sciName"],
                    taxon_id=taxon.id if taxon is not None else None,
                    country=country,
                    mdd_country_distribution=current_distribution,
                    suggested_country_distribution=suggested_distribution,
                    evidence=tuple(sorted(country_evidence, key=_evidence_sort_key)),
                )
            )
        for state, state_evidence in sorted(by_state.items()):
            problems.append(
                DistributionProblem(
                    mdd_id=self.species.row["id"],
                    species=self.species.row["sciName"],
                    taxon_id=taxon.id if taxon is not None else None,
                    country="United States",
                    mdd_country_distribution=self.species.row.get(
                        "countryDistribution", ""
                    ),
                    suggested_country_distribution="",
                    us_state=state,
                    mdd_subregion_distribution=subregions,
                    suggested_subregion_distribution=_with_us_state(subregions, state),
                    evidence=tuple(sorted(state_evidence, key=_evidence_sort_key)),
                )
            )
        return problems

    def get_expected_row(self) -> dict[str, str]:
        simple = {sp_col: self.base_name[syn_col] for sp_col, syn_col in SIMPLE_COLUMNS}
        caps = {
            sp_col: self.base_name[syn_col].upper()
            for sp_col, syn_col in UPPERCASED_COLUMNS
        }
        if self.base_name["MDD_authority_page_link"]:
            link = self.base_name["MDD_authority_page_link"]
        elif self.base_name["MDD_authority_link"]:
            link = self.base_name["MDD_authority_link"]
        else:
            link = ""
        if self.base_name["MDD_authority_citation"]:
            citation = self.base_name["MDD_authority_citation"]
        elif self.base_name["MDD_unchecked_authority_citation"]:
            citation = self.base_name["MDD_unchecked_authority_citation"]
        else:
            citation = ""
        ranks: dict[str, str] = {}
        taxon = self.get_hesp_taxon()
        if taxon is None:
            subspecies = "NA"
        else:
            subspecies = get_subspecies_text(taxon)
            ranks = get_ranks(taxon)
        return {
            **simple,
            **caps,
            **ranks,
            "authoritySpeciesLink": link,
            "authoritySpeciesCitation": citation,
            "nominalNames": self.get_expected_nominal_names(),
            "subspecies": subspecies,
        }

    def compare_against_expected(self) -> Iterable[Issue]:
        expected_type_locality = self.get_expected_type_locality()
        if expected_type_locality and not self.species.row.get("typeLocality"):
            yield self.species.make_issue(
                "typeLocality",
                f"Expected {expected_type_locality!r}, found ''",
                expected_type_locality,
            )

        for mdd_col, expected_val in self.get_expected_row().items():
            try:
                actual_val = self.species.row[mdd_col]  # type: ignore[literal-required]
            except KeyError:
                actual_val = ""
            if expected_val != actual_val:
                description = f"Expected {expected_val!r}, found {actual_val!r}"
                if mdd_col == "authorityParentheses":
                    description += f" (original combination: {self.species.row.get('originalNameCombination', 'unknown')})"
                yield self.species.make_issue(mdd_col, description, expected_val)

        for problem in self.distribution_problems:
            evidence = "; ".join(item.detail for item in problem.evidence[:3])
            if len(problem.evidence) > 3:
                evidence += f"; {len(problem.evidence) - 3} more records"
            if problem.us_state is not None:
                yield self.species.make_issue(
                    "subregionDistribution",
                    f"missing US state {problem.us_state} ({evidence})",
                )
            else:
                yield self.species.make_issue(
                    "countryDistribution",
                    f"missing country {problem.country} ({evidence})",
                )

    def get_expected_new_row(self, headings: Iterable[str]) -> dict[str, str]:
        row = dict.fromkeys(headings, "")
        row.update(self.get_expected_row())
        row["sciName"] = self.species.row["sciName"]
        row["id"] = self.species.row["id"]
        if expected_type_locality := self.get_expected_type_locality():
            row["typeLocality"] = expected_type_locality
        taxon = self.get_hesp_taxon()
        if taxon is not None:
            row["extinct"] = "1" if taxon.age is AgeClass.recently_extinct else "0"
        else:
            row["extinct"] = "0"
        row["domestic"] = "0"
        row["flagged"] = "0"
        row["iucnStatus"] = "NE"
        row["CMW_sciName"] = "NA"
        row["diffSinceCMW"] = "1"
        row["MSW3_matchtype"] = "NA"
        row["MSW3_sciName"] = "NA"
        row["diffSinceMSW3"] = "1"
        return row


@functools.cache
def get_sheet() -> Any:
    options = get_options()
    gc = gspread.oauth()
    return gc.open(options.mdd_sheet)


def generate_match(
    species: list[MDDSpecies], syns: list[Syn], headings: Sequence[str]
) -> Generator[Issue, None, list[SpeciesWithSyns]]:
    syns_by_name: defaultdict[str, list[Syn]] = defaultdict(list)
    accepted_by_name: defaultdict[str, list[Syn]] = defaultdict(list)
    names_by_id: defaultdict[str, set[str]] = defaultdict(set)
    for syn in syns:
        sci_name = syn["MDD_species"].replace(" ", "_")
        syns_by_name[sci_name].append(syn)
        if syn["MDD_validity"] == "species":
            accepted_by_name[sci_name].append(syn)
            if mdd_id := syn.get("MDD_species_id"):
                names_by_id[mdd_id].add(sci_name)

    sheet_ids = Counter(sp.row["id"] for sp in species)
    sheet_names = Counter(sp.row["sciName"] for sp in species)
    remaining_names = accepted_by_name.keys() - sheet_names.keys()
    max_id = max(
        (
            int(mdd_id)
            for mdd_id in sheet_ids.keys() | names_by_id.keys()
            if mdd_id.isdecimal()
        ),
        default=0,
    )
    output: list[SpeciesWithSyns] = []
    for sp in species:
        mdd_id = sp.row["id"]
        old_name = sp.row["sciName"]
        id_matches = names_by_id.get(mdd_id, set())
        if len(id_matches) > 1:
            yield sp.make_issue(
                "id", "ID identifies multiple species in synonyms sheet"
            )
            continue
        sci_name = next(iter(id_matches), old_name)
        remaining_names.discard(sci_name)
        if sheet_names[old_name] > 1 or (mdd_id and sheet_ids[mdd_id] > 1):
            yield sp.make_issue("sciName", "species row has a duplicate name or ID")
            continue
        if sci_name != old_name and sci_name in sheet_names:
            yield sp.make_issue(
                "sciName", f"ID matches {sci_name}, which already has a species row"
            )
            continue
        accepted = accepted_by_name.get(sci_name, ())
        if not accepted:
            yield sp.make_issue("sciName", "cannot find species in synonyms sheet")
            if not mdd_id:
                max_id += 1
                yield sp.make_issue("id", "missing MDD id", str(max_id))
            continue
        if len(accepted) != 1:
            yield sp.make_issue(
                "sciName",
                f"found {len(accepted)} names marked as 'species' in synonyms sheet",
            )
            continue
        base_name = accepted[0]
        syn_id = base_name.get("MDD_species_id", "")
        if syn_id and (
            len(names_by_id[syn_id]) > 1
            or (mdd_id != syn_id and (mdd_id or syn_id in sheet_ids))
        ):
            yield sp.make_issue(
                "id",
                f"conflicting species ID {syn_id} in synonyms sheet for {sci_name}",
            )
            continue
        if sci_name != old_name:
            if syn_status_is_any(base_name, ("unpublished_pending",)):
                yield sp.make_issue("sciName", f"{sci_name} is pending publication")
                continue
            yield sp.make_issue(
                "sciName", f"ID matches {sci_name} in synonyms sheet", sci_name
            )
        if not mdd_id:
            if not syn_id:
                max_id += 1
                syn_id = str(max_id)
            yield sp.make_issue("id", "missing MDD id", syn_id)
        output.append(SpeciesWithSyns(sp, base_name, syns_by_name[sci_name]))

    for sci_name in sorted(remaining_names):
        accepted = accepted_by_name[sci_name]
        if len(accepted) != 1:
            yield Issue(
                0,
                "",
                sci_name,
                "sciName",
                "",
                f"Name {sci_name} has {len(accepted)} names marked as 'species' in synonyms sheet but is not in species sheet",
            )
            continue
        base_name = accepted[0]
        mdd_id = base_name.get("MDD_species_id", "")
        if mdd_id and (mdd_id in sheet_ids or len(names_by_id[mdd_id]) > 1):
            yield Issue(
                0,
                mdd_id,
                sci_name,
                "id",
                "",
                "Species ID from synonyms sheet is already in use or ambiguous",
            )
            continue
        if not mdd_id:
            max_id += 1
            mdd_id = str(max_id)
        row = cast(MDDSpeciesRow, {"sciName": sci_name, "id": mdd_id})
        sp_with_syns = SpeciesWithSyns(
            MDDSpecies(0, row), base_name, syns_by_name[sci_name]
        )
        suggested_row = sp_with_syns.get_expected_new_row(headings)
        yield Issue(
            0,
            mdd_id,
            sci_name,
            "row",
            "",
            f"Name {sci_name} in synonyms sheet but not in species sheet",
            suggested_row=suggested_row,
        )
    return output


def check_with_syns_match(
    species: list[MDDSpecies],
    syns: list[Syn],
    headings: Sequence[str],
    *,
    matched_output: list[SpeciesWithSyns] | None = None,
) -> Iterable[Issue]:
    spp_with_syns = yield from generate_match(species, syns, headings)
    if matched_output is not None:
        matched_output.extend(spp_with_syns)
    for sp in spp_with_syns:
        yield from sp.compare_against_expected()


def check_id_field(species: list[MDDSpecies]) -> Iterable[Issue]:
    species = sorted(species, key=lambda sp: sp.row["id"])
    for mdd_id, group_iter in itertools.groupby(species, lambda sp: sp.row["id"]):
        group = list(group_iter)
        if mdd_id != "" and len(group) != 1:
            description = f"multiple species with id {mdd_id}: {', '.join(sp.row['sciName'] for sp in group)}"
            for sp in group:
                yield sp.make_issue("id", description)


def lint_msw3_classification(
    species: Iterable[MDDSpecies], msw3_species_names: Container[str] | None = None
) -> Iterable[Issue]:
    """Check MSW3 mappings while preserving how each mapping was established."""
    if msw3_species_names is None:
        msw3_species_names = get_msw3_species_names()

    for sp in species:
        current_name = (sp.row.get("sciName") or "").strip()
        msw3_name = (sp.row.get("MSW3_sciName") or "").strip()
        match_type = (sp.row.get("MSW3_matchtype") or "").strip()
        current_name_is_in_msw3 = current_name in msw3_species_names
        msw3_name_is_missing = msw3_name in UNMATCHED_MSW3_VALUES
        msw3_name_is_valid = (
            not msw3_name_is_missing and msw3_name in msw3_species_names
        )

        if current_name_is_in_msw3 and msw3_name != current_name:
            if msw3_name_is_missing or not msw3_name_is_valid:
                yield sp.make_issue(
                    "MSW3_sciName",
                    "current scientific name is present as a species in the actual "
                    "MSW3 classification",
                    current_name,
                )
            else:
                yield sp.make_issue(
                    "MSW3_sciName",
                    "both the current scientific name and the recorded mapping are "
                    "species in the actual MSW3 classification; review which MSW3 "
                    "species represents the current MDD concept",
                )
        elif not msw3_name_is_missing and not msw3_name_is_valid:
            yield sp.make_issue(
                "MSW3_sciName",
                "not found among species entries in the actual MSW3 classification",
            )

        if match_type in UNMATCHED_MSW3_MATCH_TYPES:
            can_make_exact_match = current_name_is_in_msw3 and (
                msw3_name_is_missing
                or not msw3_name_is_valid
                or msw3_name == current_name
            )
            if can_make_exact_match:
                yield sp.make_issue(
                    "MSW3_matchtype",
                    "the current scientific name provides a direct species-level "
                    "match to the actual MSW3 classification",
                    "sciname match",
                )
            elif not msw3_name_is_missing:
                yield sp.make_issue(
                    "MSW3_matchtype",
                    "a scientific name is recorded for MSW3, but the match type says "
                    "that the row is unmatched or has not been evaluated",
                )
            elif match_type == "NA":
                yield sp.make_issue(
                    "MSW3_matchtype",
                    "MSW3 matching has not yet been evaluated; resolve this to a "
                    "matched category or 'unmatched' before release",
                )
        elif msw3_name_is_missing:
            yield sp.make_issue(
                "MSW3_matchtype",
                "no scientific name is recorded for MSW3, but the match provenance "
                "says that the row was matched",
            )

        if (
            match_type == "unmatched"
            and msw3_name_is_missing
            and not current_name_is_in_msw3
            and sp.row.get("diffSinceMSW3") != "1"
        ):
            yield sp.make_issue(
                "diffSinceMSW3",
                "species has no species-level MSW3 counterpart but is not marked as "
                "new since MSW3",
                "1",
            )


def lint_msw3_included_species_comments(
    species: Sequence[MDDSpecies],
    msw3_species: Iterable[ClassificationEntry] | None = None,
) -> Iterable[Issue]:
    """Require notes to name MSW3 species included in another current species."""
    if msw3_species is None:
        msw3_species = get_msw3_species_entries()

    id_to_species = {sp.row.get("id", ""): sp for sp in species}
    directly_mapped_names = {
        sp.row.get("MSW3_sciName", "") for sp in species
    } - UNMATCHED_MSW3_VALUES
    seen: set[tuple[str, str]] = set()
    for entry in msw3_species:
        msw3_name = entry.name.replace(" ", "_")
        if msw3_name in directly_mapped_names or entry.mapped_name is None:
            continue
        try:
            species_taxon = entry.mapped_name.taxon.parent_of_rank(Rank.species)
        except ValueError:
            continue
        if entry.mapped_name == species_taxon.base_name:
            # The MSW3 entry supplies the accepted name of the current species rather
            # than a second species concept included within it.
            continue
        current_mdd_ids = [
            tag.id
            for tag in species_taxon.tags
            if isinstance(tag, TaxonTag.MDD) and tag.id in id_to_species
        ]
        if len(current_mdd_ids) != 1:
            continue
        target = id_to_species[current_mdd_ids[0]]
        key = (target.row["id"], msw3_name)
        if key in seen:
            continue
        seen.add(key)

        root_names = {entry.mapped_name.root_name, entry.name.split()[-1]}
        if target.row.get("specificEpithet") in root_names:
            # This MSW3 entry supplies the current species epithet through a former
            # combination or spelling rather than naming another included species.
            continue
        # MDD uses underscores for italics, but regex word boundaries count
        # them as word characters, so "_orangiae_" would go undetected.
        taxonomy_notes = (
            (target.row.get("taxonomyNotes") or "").replace("_", " ").strip()
        )
        if taxonomy_notes != "NA" and any(
            re.search(rf"(?i)\b{re.escape(root_name)}\b", taxonomy_notes)
            for root_name in root_names
        ):
            continue
        expected_names = " or ".join(repr(name) for name in sorted(root_names))
        yield target.make_issue(
            "taxonomyNotes",
            f"MSW3 recognized {msw3_name} as a separate species now included in "
            f"this species, but taxonomyNotes does not mention {expected_names}",
        )


def check_unique_col_mapping(
    species: list[MDDSpecies],
    from_col: str,
    to_col: str,
    ignorable_values: Container[str] = frozenset(),
    fallback_columns: Sequence[str] = (),
) -> Iterable[Issue]:
    """Check that all species with the same value of from_col have the same value of to_col."""
    from_to_to_to_sp: dict[str, dict[str, list[MDDSpecies]]] = defaultdict(
        lambda: defaultdict(list)
    )
    for sp in species:
        from_val = sp.row[from_col]  # type: ignore[literal-required]
        for fallback_col in fallback_columns:
            if from_val not in ignorable_values:
                break
            from_val = sp.row[fallback_col]  # type: ignore[literal-required]
        from_to_to_to_sp[from_val][sp.row[to_col]].append(sp)  # type: ignore[literal-required]
    for from_value, to_to_sp in from_to_to_to_sp.items():
        if len(to_to_sp) != 1:
            to_vals = ", ".join(
                f"{to_val!r} ({len(spp)})" for to_val, spp in to_to_sp.items()
            )
            description = f"species with {from_col}={from_value!r} have multiple values for {to_col}: {to_vals}"
            for spp in to_to_sp.values():
                for sp in spp:
                    yield sp.make_issue(to_col, description)


def lint_missing_fields(species: list[MDDSpecies]) -> Iterable[Issue]:
    for spec in species:
        for source_col, target_col in COLUMN_TO_UNIQUE_COLUMN.items():
            if (not spec.row.get(source_col)) and spec.row.get(target_col):
                target_values = {
                    sp.row[source_col]  # type: ignore[literal-required]
                    for sp in species
                    if sp.row.get(target_col) == spec.row[target_col]  # type: ignore[literal-required]
                    if sp.row[source_col]  # type: ignore[literal-required]
                }
                if len(target_values) == 1:
                    yield spec.make_issue(
                        source_col,
                        f"missing data from {source_col!r}",
                        suggested_value=next(iter(target_values)),
                    )


def lint_species(species: list[MDDSpecies]) -> Iterable[Issue]:
    for sp in species:
        yield from sp.lint_standalone()
    yield from lint_msw3_classification(species)
    yield from lint_msw3_included_species_comments(species)
    yield from check_id_field(species)
    yield from lint_missing_fields(species)

    # Should be a 1:1 mapping
    yield from check_unique_col_mapping(species, "order", "phylosort")
    yield from check_unique_col_mapping(species, "phylosort", "order")

    # All species in the same order should be in the same superorder, etc.
    for i, from_col in enumerate(RANKS):
        if i == 0:
            continue
        to_col = RANKS[i - 1]
        if from_col == "subgenus":
            fallback_cols = ["sciName"]
        else:
            fallback_cols = RANKS[i + 1 :]
        yield from check_unique_col_mapping(
            species,
            from_col,
            to_col,
            ignorable_values=("NA", "incertae sedis"),
            fallback_columns=fallback_cols,
        )
    # Check and suggest canonical formatting for taxonomy/distribution note citations
    yield from lint_note_citations(species)


_AID_SUFFIX_RE = re.compile(r"\s+a#(\d+)\s*$", re.IGNORECASE)
_DOI_SUFFIX_RE = re.compile(r"\s+doi:(10\.\S+)\s*$", re.IGNORECASE)


def _format_citation_with_suffix(article: Article) -> str:
    # Use the new mdd citation style (no duplicate DOI; suffix appended)
    return article.cite("mdd")


def _find_article_by_doi(doi: str) -> list[Article]:
    return list(
        Article.select_valid().filter(
            Article.doi == doi,
            Article.kind != ArticleKind.alternative_version,
            Article.type != ArticleType.SUPPLEMENT,
        )
    )


def _deduplicate_citation_parts(parts: Iterable[str]) -> list[str]:
    return list(dict.fromkeys(parts))


_NOTE_CITATION_COLUMNS = ("taxonomyNotesCitation", "distributionNotesCitation")


def _citation_parts(raw: str) -> Iterable[str]:
    for part in raw.split("|"):
        part = part.strip()
        if part and part != "NA":
            yield part


class _NoteCitationResolver:
    @functools.cached_property
    def indexes(self) -> mdd_refs_match.ArticleIndexes:
        return mdd_refs_match.get_article_indexes()

    def resolve(self, part: str) -> tuple[Article | None, str | None]:
        """Return the Article and any broken explicit link, even on fallback."""
        problem = None
        if match := _AID_SUFFIX_RE.search(part):
            aid = int(match[1])
            try:
                article = Article.get(id=aid)
            except Article.DoesNotExist:
                problem = f"missing Article a#{aid}"
            else:
                if not article.is_invalid():
                    return article, None
                problem = f"invalid Article a#{aid}"
        elif match := _DOI_SUFFIX_RE.search(part):
            doi = match[1]
            articles = _find_article_by_doi(doi)
            if len(articles) == 1:
                return articles[0], None
            if articles:
                problem = f"DOI {doi!r} matches multiple articles: {', '.join(str(a) for a in articles)}"
            else:
                problem = f"DOI {doi!r} does not match any article in the database"

        try:
            _, article_id = mdd_refs_match.resolve_reference(part, self.indexes)
            if article_id is not None:
                article = Article.get(id=article_id)
                if not article.is_invalid():
                    return article, problem
        except Article.DoesNotExist:
            # An override can itself refer to a missing Article.
            pass
        return None, problem or "no matching Article"


def lint_note_citations(species: list[MDDSpecies]) -> Iterable[Issue]:
    resolve = functools.cache(_NoteCitationResolver().resolve)
    unmatched_refs: set[str] = set()
    for sp in species:
        for col in _NOTE_CITATION_COLUMNS:
            raw = sp.row.get(col, "")
            if not raw:
                continue
            assert isinstance(raw, str)
            new_parts: list[str] = []
            changed = False
            for part in _citation_parts(raw):
                art, problem = resolve(part)
                if problem:
                    issue = sp.make_issue(col, f"{problem} for citation {part!r}")
                    issue.blocking = art is None
                    yield issue
                if art is None:
                    new_parts.append(part)
                    unmatched_refs.add(part)
                    continue
                formatted = _format_citation_with_suffix(art)
                new_parts.append(formatted)
                if formatted != part:
                    changed = True
            deduplicated_parts = _deduplicate_citation_parts(new_parts)
            removed_duplicates = len(deduplicated_parts) != len(new_parts)
            new_value = "|".join(deduplicated_parts)
            if changed or removed_duplicates:
                if changed and removed_duplicates:
                    description = "reformat citations and remove duplicates"
                elif removed_duplicates:
                    description = "remove duplicate citations"
                else:
                    description = "reformat citations to canonical style"
                yield sp.make_issue(col, description, new_value)

    # Replace the previous report even when the last unmatched citation was fixed.
    report = mdd_refs_match.MDD_FILE
    report.parent.mkdir(parents=True, exist_ok=True)
    report.write_text("".join(f"{ref}\n" for ref in sorted(unmatched_refs)))


def _collect_citations(
    species: Iterable[MDDSpecies], *, require_matches: bool
) -> list[mdd_bibliography.Citation]:
    resolve = functools.cache(_NoteCitationResolver().resolve)
    links = []
    missing = []
    for sp in species:
        for col in _NOTE_CITATION_COLUMNS:
            raw = sp.row.get(col, "")
            if not raw:
                continue
            assert isinstance(raw, str)
            for part in _citation_parts(raw):
                article, _ = resolve(part)
                if article is None:
                    if require_matches:
                        missing.append(f"{sp.row['sciName']} {col}: {part}")
                    continue
                if require_matches and not sp.row.get("id"):
                    raise ValueError(
                        f"Missing MDD ID for cited species {sp.row['sciName']}"
                    )
                links.append(
                    mdd_bibliography.Citation(
                        sp.row.get("id", ""),
                        sp.row["sciName"],
                        col.removesuffix("NotesCitation"),
                        article,
                    )
                )
    if missing:
        raise ValueError(
            "Unresolved citations in MDD bibliography:\n" + "\n".join(missing)
        )
    return links


def export_bibliography(
    directory: Path = Path("notes/mdd"), *, input_csv: str | None = None
) -> None:
    """Read the post-sync sheet once for all bibliography files."""
    links = _collect_citations(_read_mdd_species(input_csv), require_matches=True)
    mdd_bibliography.write_bibliography(directory, links)
    _write_cited_references_csv(directory / "mdd_cited_refs.csv", links)


def export_cited_references_csv(
    output_path: str | Path | None = None, *, input_csv: str | None = None
) -> Path:
    """Export the legacy summary, including only references that resolve."""
    links = _collect_citations(
        get_mdd_species(input_csv).values(), require_matches=False
    )
    return _write_cited_references_csv(
        Path(output_path) if output_path else Path("notes/mdd/mdd_cited_refs.csv"),
        links,
    )


def _write_cited_references_csv(
    out_path: Path, links: Sequence[mdd_bibliography.Citation]
) -> Path:
    cited: dict[int, set[str]] = defaultdict(set)
    articles = {}
    for link in links:
        articles[link.article.id] = link.article
        cited[link.article.id].add(link.scientific_name)

    # Build rows
    rows: list[list[str]] = []
    header = [
        "article_id",
        "citation",
        "species_cited",
        "title",
        "year",
        "doi",
        "citation_group",
        "volume",
        "issue",
        "start_page",
        "end_page",
        "article_number",
        "type",
        "kind",
        "url",
        "publisher",
    ]
    for aid, sci_names in sorted(cited.items(), key=lambda kv: kv[0]):
        art = articles[aid]
        cg_name = art.citation_group.get_citable_name() if art.citation_group else ""
        rows.append([
            str(art.id),
            art.cite("paper"),
            "|".join(sorted(sci_names)),
            art.title or "",
            art.year or "",
            art.doi or "",
            cg_name or "",
            art.volume or "",
            art.issue or "",
            art.start_page or "",
            art.end_page or "",
            art.article_number or "",
            art.type.name if art.type is not None else "",
            art.get_effective_kind().name,
            art.url or "",
            art.publisher or "",
        ])

    out_path.parent.mkdir(parents=True, exist_ok=True)
    with out_path.open("w", newline="", encoding="utf-8") as f:
        cw = csv.writer(f)
        cw.writerow(header)
        cw.writerows(rows)
    print(f"Wrote cited references to {out_path}")
    return out_path


def maybe_add_rows(
    issues: list[Issue], headings: Sequence[str], worksheet: Any, *, dry_run: bool
) -> None:
    row_issues = [issue for issue in issues if issue.suggested_row is not None]
    if not row_issues:
        return

    getinput.print_header(f"Add rows to species sheet ({len(row_issues)})")
    for issue in row_issues:
        print(issue.describe())
    choice = getinput.choose_one_by_name(
        ["add", "ask_individually", "skip"],
        allow_empty=False,
        history_key="add_rows_choice",
    )
    rows_to_add: list[list[str | int]] = []
    for issue in row_issues:
        should_add = False
        match choice:
            case "add":
                should_add = True
            case "ask_individually":
                print(issue.describe())
                individual_choice = getinput.choose_one_by_name(
                    ["add", "skip"],
                    allow_empty=False,
                    history_key="individual_add_row_choice",
                )
                if individual_choice == "add":
                    should_add = True
        if should_add:
            assert issue.suggested_row is not None
            rows_to_add.append([
                process_value_for_sheets(issue.suggested_row.get(heading, ""))
                for heading in headings
            ])

    if dry_run:
        print("Add rows:", rows_to_add)
    elif rows_to_add:
        done = 0
        print(f"Adding {len(rows_to_add)} rows")
        for batch in batched(rows_to_add, 500):
            worksheet.append_rows(batch)
            done += len(batch)
            print(f"Done {done}/{len(rows_to_add)}")
            if len(batch) == 500:
                time.sleep(30)


def apply_changefile(
    entries: Sequence[ChangefileEntry],
    species: Sequence[MDDSpecies],
    headings: Sequence[str],
    worksheet: Any | None,
    *,
    dry_run: bool,
    archive: ArchivePlan | None = None,
) -> list[gspread.cell.Cell]:
    """Review changefile entries, writing each confirmed change immediately."""
    if not dry_run and worksheet is None:
        raise ValueError("applying a changefile requires the live MDD species sheet")

    id_to_species: dict[str, MDDSpecies] = {}
    duplicate_ids: set[str] = set()
    for sp in species:
        mdd_id = sp.row.get("id", "")
        if mdd_id in id_to_species:
            duplicate_ids.add(mdd_id)
        id_to_species[mdd_id] = sp
    column_to_idx = {heading: index for index, heading in enumerate(headings, start=1)}

    validation_errors: list[str] = []
    for entry in entries:
        prefix = f"changefile line {entry.line_number}"
        if entry.mdd_id in duplicate_ids:
            validation_errors.append(
                f"{prefix}: taxon ID {entry.mdd_id} occurs multiple times in the sheet"
            )
        elif entry.mdd_id not in id_to_species:
            validation_errors.append(
                f"{prefix}: taxon ID {entry.mdd_id} is not in the sheet"
            )
        if entry.column not in column_to_idx:
            validation_errors.append(
                f"{prefix}: column {entry.column!r} is not in the sheet"
            )
    if validation_errors:
        raise ValueError("Invalid changefile:\n" + "\n".join(validation_errors))

    def print_entry(entry: ChangefileEntry, sp: MDDSpecies, current_text: str) -> None:
        getinput.print_header(f"MDD {entry.mdd_id} {sp.row['sciName']}: {entry.column}")
        if entry.comment is not None:
            print(f"Comment:\n{entry.comment}")
        if current_text == entry.old_text:
            print(f"Old text:\n{entry.old_text}")
        else:
            print(f"Expected old text:\n{entry.old_text}")
            print(f"Current live text:\n{current_text}")
        if entry.new_text is None:
            print("New text:\n[manual review required; no suggested replacement]")
        else:
            print(f"New text:\n{entry.new_text}")
            print("Character diff (^ replace, - delete, + insert):")
            getinput.diff_strings(entry.old_text, entry.new_text)

    def prompt_for_manual_text(current_text: str) -> tuple[str, str | None]:
        choice = getinput.choose_one_by_name(
            ["enter new text", "skip", "quit"],
            allow_empty=False,
            history_key="changefile_manual_review_choice",
        )
        if choice != "enter new text":
            assert choice is not None
            return choice, None
        new_text = getinput.get_line(
            "New text: ",
            allow_none=False,
            default=current_text,
            history_key="changefile_manual_review_text",
        )
        assert new_text is not None
        if new_text == current_text:
            print("Text is unchanged; skipping.")
            return "skip", None
        return "apply", new_text

    already_applied = 0
    if dry_run:
        suggested_changes = 0
        manual_reviews = 0
        stale_entries = 0
        for entry in entries:
            sp = id_to_species[entry.mdd_id]
            current_text = cast(str, sp.row.get(entry.column, ""))
            if entry.new_text is not None and current_text == entry.new_text:
                already_applied += 1
                continue
            print_entry(entry, sp, current_text)
            if current_text != entry.old_text:
                print("Status: live text has changed; manual editing will be required.")
                stale_entries += 1
            elif entry.new_text is None:
                manual_reviews += 1
            else:
                suggested_changes += 1
        print(
            f"Dry run: printed {suggested_changes} applicable suggested changes, "
            f"{manual_reviews} manual reviews, and {stale_entries} stale entries; "
            f"dropped {already_applied} already-applied entries; no changes applied."
        )
        return []

    updates: list[gspread.cell.Cell] = []
    manually_edited = 0
    skipped = 0
    stale_entries = 0

    def apply_update(entry: ChangefileEntry, sp: MDDSpecies, new_text: str) -> None:
        assert worksheet is not None
        cell = gspread.cell.Cell(
            row=sp.row_idx, col=column_to_idx[entry.column], value=new_text
        )
        worksheet.update_cells([cell])
        updates.append(cell)
        print("Applied.")

    for entry in entries:
        sp = id_to_species[entry.mdd_id]
        current_text = cast(str, sp.row.get(entry.column, ""))
        if entry.new_text is not None and current_text == entry.new_text:
            already_applied += 1
            continue
        print_entry(entry, sp, current_text)
        if current_text != entry.old_text:
            print(
                "The live text has changed since this changefile was created; "
                "the stored suggestion cannot be applied directly."
            )
            stale_entries += 1
            choice, new_text = prompt_for_manual_text(current_text)
            if choice == "quit":
                break
            if choice == "skip":
                skipped += 1
                continue
            assert new_text is not None
            apply_update(entry, sp, new_text)
            manually_edited += 1
            continue
        if entry.new_text is None:
            choice, new_text = prompt_for_manual_text(current_text)
            if choice == "quit":
                break
            if choice == "skip":
                skipped += 1
                continue
            assert new_text is not None
            apply_update(entry, sp, new_text)
            manually_edited += 1
            continue
        suggestion_choice = getinput.choose_one_by_name(
            ["apply", "edit", "skip", "quit"],
            allow_empty=False,
            history_key="changefile_change_choice",
        )
        assert suggestion_choice is not None
        if suggestion_choice == "quit":
            break
        if suggestion_choice == "skip":
            skipped += 1
            continue
        new_text = entry.new_text
        if suggestion_choice == "edit":
            new_text = getinput.get_line(
                "New text: ",
                allow_none=False,
                default=entry.new_text,
                history_key="changefile_suggested_edit_text",
            )
            assert new_text is not None
            if new_text == current_text:
                print("Text is unchanged; skipping.")
                skipped += 1
                continue
            manually_edited += 1
        apply_update(entry, sp, new_text)

    if not updates:
        print("No changefile changes to apply.")
    print(
        f"Changefile review: {len(updates)} changes applied "
        f"({manually_edited} manually edited), {skipped} skipped, "
        f"{already_applied} already applied, {stale_entries} stale."
    )
    if archive is not None:
        if entries and len(updates) + already_applied == len(entries):
            archive.move("changefile")
        else:
            print(f"Kept pending changefile: {archive.source}")
    return updates


def maybe_fix_issues(
    issues: list[Issue],
    column_to_idx: dict[str, int],
    headings: Sequence[str],
    worksheet: Any | None,
    *,
    dry_run: bool,
) -> None:
    def _issue_sort_key(issue: Issue) -> tuple[int, bool, bool]:
        return (
            column_to_idx[issue.mdd_column],
            bool(issue.mdd_value),
            bool(issue.suggested_change),
        )

    if worksheet is None and not dry_run:
        raise ValueError("applying changes requires the live MDD species sheet")
    maybe_add_rows(issues, headings, worksheet, dry_run=dry_run)

    issues = [issue for issue in issues if issue.suggested_row is None]
    issues = sorted(issues, key=_issue_sort_key)

    for (_, _, fixable), group_iter in itertools.groupby(issues, _issue_sort_key):
        group = list(group_iter)
        sample = group[0]
        header = f"{sample.group_description()} ({len(group)})"
        if not fixable:
            header = f"[unfixable] {header}"
        getinput.print_header(header)
        for issue in group:
            print(issue.describe())
        print(header)
        if not fixable:
            getinput.yes_no("Acknowledge and continue: ", default=True)
            continue
        choice = getinput.choose_one_by_name(
            ["edit", "ask_individually", "skip"],
            allow_empty=False,
            history_key="overall_choice",
        )
        updates_to_make = []
        for diff in group:
            should_edit = False
            match choice:
                case "edit":
                    should_edit = True
                case "ask_individually":
                    print(diff.describe())
                    individual_choice = getinput.choose_one_by_name(
                        ["edit", "skip"],
                        allow_empty=False,
                        history_key="individual_choice",
                    )
                    match individual_choice:
                        case "edit":
                            should_edit = True
            if should_edit:
                updates_to_make.append(
                    gspread.cell.Cell(
                        row=diff.row_idx,
                        col=column_to_idx[diff.mdd_column],
                        value=process_value_for_sheets(diff.suggested_change),  # type: ignore[arg-type]
                    )
                )

        if dry_run:
            print("Make change:", updates_to_make)
        elif worksheet is not None and updates_to_make:
            done = 0
            print(
                f"Applying {len(updates_to_make)} changes for column {sample.mdd_column}"
            )
            for batch in batched(updates_to_make, 500):
                worksheet.update_cells(batch)
                done += len(batch)
                print(f"Done {done}/{len(updates_to_make)}")
                if len(batch) == 500:
                    time.sleep(30)


def process_value_for_sheets(value: str) -> str | int:
    if value.isdigit():
        return int(value)
    return value


def get_mdd_species(input_csv: str | None = None) -> dict[str, MDDSpecies]:
    return {sp.row["sciName"]: sp for sp in _read_mdd_species(input_csv)}


def _read_mdd_species(input_csv: str | None) -> list[MDDSpecies]:
    if input_csv is None:
        sheet = get_sheet()
        options = get_options()
        worksheet = sheet.get_worksheet_by_id(options.mdd_species_worksheet_gid)
        raw_rows = worksheet.get()
    else:
        with Path(input_csv).open() as f:
            raw_rows = list(csv.reader(f))
    headings = raw_rows[0]
    return [
        MDDSpecies(row_idx, cast(MDDSpeciesRow, dict(zip(headings, row, strict=False))))
        for row_idx, row in enumerate(raw_rows[1:], start=2)
    ]


def check_common_names(species: Sequence[MDDSpecies], backup_path: Path) -> None:
    common_names = defaultdict(list)
    for sp in species:
        for word in sp.row["mainCommonName"].split():
            common_names[word].append(sp)
    for word in sorted(common_names):
        similar_names = [
            other_word
            for other_word in common_names
            if word < other_word
            and Levenshtein.distance(word, other_word, weights=(1, 5, 5)) <= 2
        ]
        for other_word in similar_names:
            print(
                f"{word} ({len(common_names[word])} names) is similar to {other_word} ({len(common_names[other_word])} names)"
            )
            for sp in common_names[word][:5]:
                print(f"  {sp.row['sciName']} {sp.row['mainCommonName']}")
            for sp in common_names[other_word][:5]:
                print(f"  {sp.row['sciName']} {sp.row['mainCommonName']}")


def check_species_tags(matches: Sequence[SpeciesWithSyns], *, dry_run: bool) -> None:
    for match in matches:
        mdd_id = match.species.row["id"]
        if not mdd_id:
            continue
        taxon = match.get_hesp_taxon()
        if taxon is None:
            print(f"No single taxon found for {match.base_name['MDD_species']}")
            continue
        existing_tags = [tag for tag in taxon.tags if isinstance(tag, TaxonTag.MDD)]
        expected_tags = [TaxonTag.MDD(mdd_id)]
        if existing_tags != expected_tags:
            print(f"{taxon.valid_name} ({mdd_id}): {existing_tags} -> {expected_tags}")
            if not dry_run:
                taxon.tags = [  # type: ignore[assignment]
                    *[tag for tag in taxon.tags if not isinstance(tag, TaxonTag.MDD)],
                    *expected_tags,
                ]


def write_grouped_differences(backup_path: Path, issues: list[Issue]) -> None:
    ranks = set(RANKS)
    grouped: dict[tuple[str, str, str | None, str | None], list[str]] = {}
    for issue in issues:
        if issue.mdd_column not in ranks:
            continue
        key = (
            issue.mdd_column,
            issue.mdd_value,
            issue.suggested_change,
            issue.extra_key,
        )
        grouped.setdefault(key, []).append(issue.sci_name)
    with (backup_path / "grouped_differences.csv").open("w") as f:
        writer = csv.writer(f)
        writer.writerow([
            "column",
            "MDD_value",
            "Hesp_value",
            "species",
            "comment_Jelle",
            "comment_Connor",
        ])
        for (column, value, suggested_change, _), species_list in grouped.items():
            writer.writerow(
                [column, value or "", suggested_change or "", ", ".join(species_list)]
            )


def write_distribution_problems(
    output_path: Path, species: Iterable[SpeciesWithSyns]
) -> list[DistributionProblem]:
    problems = sorted(
        (
            problem
            for species_with_syns in species
            for problem in species_with_syns.distribution_problems
        ),
        key=lambda problem: (problem.species, problem.country, problem.us_state or ""),
    )
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, DISTRIBUTION_PROBLEM_COLUMNS)
        writer.writeheader()
        writer.writerows(problem.to_row() for problem in problems)
    print(f"Wrote {len(problems)} distribution problems to {output_path}")
    return problems


def run(
    *,
    dry_run: bool = True,
    input_csv: str | None = None,
    syn_sheet_csv: str | None = None,
    common_names_only: bool = False,
    distribution_problems_output: Path | None = None,
    changefile: Path | None = None,
) -> None:
    if changefile is not None and common_names_only:
        raise ValueError("--changefile cannot be combined with --common-names-only")
    if input_csv is not None and not dry_run:
        print("--input-csv uses dry-run mode")
        dry_run = True
    archive = (
        ArchivePlan.prepare(changefile, CHANGEFILE_DIRECTORY)
        if changefile is not None and not dry_run
        else None
    )
    changefile_entries = (
        parse_changefile(changefile) if changefile is not None else None
    )
    options = get_options()
    backup_path = (
        options.data_path / "mdd_taxa" / datetime.datetime.now(datetime.UTC).isoformat()
    )
    backup_path.mkdir(parents=True, exist_ok=True)

    print("downloading MDD names... ")
    worksheet = None
    if input_csv is None:
        sheet = get_sheet()
        worksheet = sheet.get_worksheet_by_id(options.mdd_species_worksheet_gid)
        raw_rows = worksheet.get()
    else:
        with Path(input_csv).open() as f:
            raw_rows = list(csv.reader(f))
    sheet_headings = raw_rows[0]
    column_to_idx = {heading: i for i, heading in enumerate(sheet_headings, start=1)}
    species = [
        MDDSpecies(
            row_idx, cast(MDDSpeciesRow, dict(zip(sheet_headings, row, strict=False)))
        )
        for row_idx, row in enumerate(raw_rows[1:], start=2)
    ]
    print(f"done, {len(species)} found")

    if not common_names_only:
        print("backing up MDD names... ")
        with (backup_path / "mdd_species.csv").open("w") as file:
            writer = csv.writer(file)
            for row in raw_rows:
                writer.writerow(row)
        print(f"done, backup at {backup_path}")

        if changefile_entries is not None:
            apply_changefile(
                changefile_entries,
                species,
                sheet_headings,
                worksheet,
                dry_run=dry_run,
                archive=archive,
            )
            return

        issues = list(lint_species(species))

        if syn_sheet_csv is not None:
            with Path(syn_sheet_csv).open() as f:
                syn_sheet_rows = list(csv.reader(f))
        else:
            sheet = get_sheet()
            syn_worksheet = sheet.get_worksheet_by_id(options.mdd_worksheet_gid)
            syn_sheet_rows = syn_worksheet.get()
        syn_sheet_headings = syn_sheet_rows[0]
        syns = [
            dict(zip(syn_sheet_headings, row, strict=False))
            for row in syn_sheet_rows[1:]
        ]
        matched_species: list[SpeciesWithSyns] = []
        sync_issues = list(
            check_with_syns_match(
                species, syns, sheet_headings, matched_output=matched_species
            )
        )
        matched_row_idxs = {match.species.row_idx for match in matched_species}
        issues = [
            issue
            for issue in issues
            if issue.mdd_column != "sciName" or issue.row_idx not in matched_row_idxs
        ]
        issues.extend(sync_issues)
        if distribution_problems_output is None:
            distribution_problems_output = backup_path / "distribution_problems.csv"
        write_distribution_problems(distribution_problems_output, matched_species)

        for issue in issues:
            print(issue.describe())

        with (backup_path / "differences.csv").open("w") as f:
            issue_headings = [field.name for field in fields(Issue)]
            diff_writer = csv.DictWriter(f, issue_headings)
            diff_writer.writeheader()
            for issue in issues:
                diff_writer.writerow({
                    heading: getattr(issue, heading) or "" for heading in issue_headings
                })
        write_grouped_differences(backup_path, issues)

        # Keep the diagnostics, but stop before either database or sheet updates.
        if blocked := sum(issue.blocking for issue in issues):
            raise ValueError(
                f"MDD sync blocked by {blocked} unresolved note citation(s). "
                f"See {backup_path / 'differences.csv'} and {mdd_refs_match.MDD_FILE}"
            )
        check_species_tags(matched_species, dry_run=dry_run)
        maybe_fix_issues(
            issues, column_to_idx, sheet_headings, worksheet, dry_run=dry_run
        )
    else:
        check_common_names(species, backup_path)
    export_bibliography(input_csv=input_csv)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--input-csv", type=str, help="review a local CSV in dry-run mode"
    )
    parser.add_argument("--syn-sheet-csv", type=str, default=None)
    parser.add_argument("--dry-run", action="store_true", default=False)
    parser.add_argument("--common-names-only", action="store_true", default=False)
    parser.add_argument("--distribution-problems-output", type=Path, default=None)
    parser.add_argument(
        "--changefile",
        type=Path,
        default=None,
        help=(
            "interactively apply a JSONL changefile; completed files under "
            "recs/changefiles/ move to its archive/ after a live run"
        ),
    )
    parser.add_argument(
        "--bibliography-only",
        action="store_true",
        help="export bibliography files to notes/mdd without running a sync",
    )
    args = parser.parse_args()
    if args.bibliography_only:
        if args.changefile or args.common_names_only:
            parser.error(
                "--bibliography-only cannot be combined with a changefile or common names review"
            )
        export_bibliography(input_csv=args.input_csv)
        raise SystemExit(0)
    run(
        input_csv=args.input_csv,
        dry_run=args.dry_run,
        syn_sheet_csv=args.syn_sheet_csv,
        common_names_only=args.common_names_only,
        distribution_problems_output=args.distribution_problems_output,
        changefile=args.changefile,
    )
