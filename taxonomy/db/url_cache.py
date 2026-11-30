"""Cache for arbitrary external data.

Motivating use case: caching CrossRef API responses.

Table created with:

CREATE TABLE `url_cache` (
    `domain` INT UNSIGNED NOT NULL,
    `key` VARCHAR(128),
    `content` TEXT
);
CREATE UNIQUE INDEX `full_key` on `url_cache` (`domain`, `key`);

"""

import datetime
import enum
import functools
import json
import sqlite3
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from typing import Any, Generic, TypeVar

from taxonomy.config import get_options

CachedCallable = Callable[[str], str]


class CacheDomain(enum.Enum):
    test = 1  # test data
    doi = 2  # https://api.crossref.org/swagger-ui/index.html#/Works/get_works__doi_
    zoobank_act = (
        3  # e.g. https://zoobank.org/NomenclaturalActs.json/Pseudanthias_carlsoni
    )
    zoobank_publication = 4  # e.g. https://zoobank.org/References.json/427D7953-E8FC-41E8-BEA7-8AE644E6DE77
    crossref_openurl = 5
    bhl_title = 6  # BHL GetTitleMetadata
    bhl_item = 7  # BHL GetItemMetadata
    bhl_page = 8  # BHL GetPageMetadata
    bhl_part = 9  # BHL GetPartMetadata
    doi_resolution = 10  # https://www.doi.org/the-identifier/resources/factsheets/doi-resolution-documentation
    nominatim = 11  # https://nominatim.org/release-docs/latest/api/Reverse/#examples
    europe_pmc_search = 12  # https://www.ebi.ac.uk/europepmc/webservices/rest/search
    ncbi_idconv = 13  # https://www.ncbi.nlm.nih.gov/pmc/tools/id-converter-api/
    pubmed_esummary = 14  # https://eutils.ncbi.nlm.nih.gov/entrez/eutils/esummary.fcgi
    crossref_search_by_journal = 15  # https://api.crossref.org/swagger-ui/index.html#/Journals/get_journals__issn__works
    is_doi_valid = 16
    is_hdl_valid = 17
    gpt_item_file_verdict = 18  # mapping from filename -> GPT verdict JSON
    pubmed_nlmcatalog_abbrev = 19  # NLM Catalog: MedlineTA by journal title
    plss = 20  # BLM CadNSDI PLSS and Census county geometry queries
    zoobank_act_negative = 21
    zoobank_publication_negative = 22
    openstreetmap = 23  # OpenStreetMap API element metadata
    orcid_doi_search = 24  # ORCID expanded search by exact DOI
    orcid_record = 25  # ORCID public record by ORCID iD
    wikidata_item = 26  # Full Wikidata entity response, including provenance
    wikipedia_item = 27  # Wikipedia page properties and redirect resolution
    pubmed_nlmcatalog_records = (
        28  # Complete NLM candidates with primary title and ISSNs
    )
    issn_registry = 29  # Public primary title and medium record
    pubmed_nlmcatalog_search = 30  # Validated NLM Catalog search pages
    pubmed_nlmcatalog_fetch = 31  # Validated NLM Catalog record batches
    crossref_member = 32  # Crossref /members/{id}
    crossref_serial_year = 33  # Crossref journal articles for an ISSN set and year
    gallica_pagination = 34  # Printed page numbers and image positions
    internet_archive_pagination = 35  # Printed page numbers in a single scanned book
    hathitrust_serial = 36  # HathiTrust bibliographic holdings for an ISSN
    google_books_pagination = 37  # Printed labels and reader locations for a volume
    bsb_pagination = 38  # Bavarian State Library IIIF canvas labels and positions


KeyT = TypeVar("KeyT")
ValueT = TypeVar("ValueT")


@dataclass
class LRU(Generic[KeyT, ValueT]):
    max_size: int
    _cache: dict[KeyT, ValueT] = field(default_factory=dict, init=False)

    def __getitem__(self, key: KeyT) -> ValueT:
        value = self._cache.pop(key)
        self._cache[key] = value
        return value

    def __contains__(self, key: KeyT) -> bool:
        return key in self._cache

    def __setitem__(self, key: KeyT, value: ValueT) -> None:
        if len(self._cache) >= self.max_size:
            key_to_remove = next(iter(self._cache))
            del self._cache[key_to_remove]
        self._cache[key] = value

    def __delitem__(self, key: KeyT) -> None:
        del self._cache[key]

    def dirty(self, key: KeyT) -> None:
        self._cache.pop(key, None)

    def clear(self) -> None:
        self._cache.clear()

    def clear_matching(self, predicate: Callable[[KeyT], bool]) -> None:
        for key in list(self._cache):
            if predicate(key):
                del self._cache[key]


_LOCAL_CACHE: LRU[tuple[CacheDomain, str], str] = LRU(2048)


@functools.cache
def get_database() -> sqlite3.Connection:
    option = get_options()
    # static analysis: ignore[internal_error]
    return sqlite3.connect(option.urlcache_filename)


def run_query(sql: str, args: tuple[object, ...]) -> list[tuple[Any, ...]]:
    db = get_database()
    with db:
        cursor = db.execute(sql, args)
        return cursor.fetchall()


def get_cached_value(domain: CacheDomain, key: str) -> str | None:
    local_key = (domain, key)
    if local_key in _LOCAL_CACHE:
        return _LOCAL_CACHE[local_key]
    cached_rows = run_query(
        """
        SELECT content
        FROM url_cache
        WHERE domain = ? AND key = ?
        """,
        (domain.value, key),
    )
    if len(cached_rows) != 1:
        return None
    value = cached_rows[0][0]
    _LOCAL_CACHE[local_key] = value
    return value


def set_cached_value(domain: CacheDomain, key: str, value: str) -> None:
    _LOCAL_CACHE[(domain, key)] = value
    run_query(
        """
        INSERT INTO url_cache(domain, key, content)
        VALUES(?, ?, ?)
        ON CONFLICT(domain, key) DO UPDATE SET content = excluded.content
        """,
        (domain.value, key, value),
    )


def get_expiring_cached_value(
    domain: CacheDomain, key: str, *, now: datetime.datetime | None = None
) -> str | None:
    """Return an unexpired cached value, deleting malformed or expired entries."""
    value = get_cached_value(domain, key)
    if value is None:
        return None
    try:
        payload = json.loads(value)
        expires_at = datetime.datetime.fromisoformat(payload["expires_at"])
        content = payload["content"]
        if not isinstance(content, str) or expires_at.tzinfo is None:
            raise ValueError
    except json.JSONDecodeError, KeyError, TypeError, ValueError:
        dirty_cache(domain, key)
        return None
    if now is None:
        now = datetime.datetime.now(tz=datetime.UTC)
    if now.tzinfo is None:
        raise ValueError("now must be timezone-aware")
    if expires_at <= now:
        dirty_cache(domain, key)
        return None
    return content


def set_expiring_cached_value(
    domain: CacheDomain,
    key: str,
    value: str,
    *,
    ttl: datetime.timedelta,
    now: datetime.datetime | None = None,
) -> None:
    """Cache a value until ``ttl`` has elapsed without changing the DB schema."""
    if ttl <= datetime.timedelta():
        raise ValueError("ttl must be positive")
    if now is None:
        now = datetime.datetime.now(tz=datetime.UTC)
    if now.tzinfo is None:
        raise ValueError("now must be timezone-aware")
    payload = json.dumps(
        {"content": value, "expires_at": (now + ttl).isoformat()},
        separators=(",", ":"),
        sort_keys=True,
    )
    set_cached_value(domain, key, payload)


def cached(domain: CacheDomain) -> Callable[[CachedCallable], CachedCallable]:
    def decorator(func: CachedCallable) -> CachedCallable:
        @functools.wraps(func)
        def wrapper(key: str) -> str:
            value = get_cached_value(domain, key)
            if value is not None:
                return value

            value = func(key)
            set_cached_value(domain, key, value)
            return value

        return wrapper

    return decorator


def dirty_cache(domain: CacheDomain, key: str) -> None:
    run_query(
        """
        DELETE FROM url_cache
        WHERE domain = ? AND key = ?
        """,
        (domain.value, key),
    )
    _LOCAL_CACHE.dirty((domain, key))


def clear_memory_cache(domains: Iterable[CacheDomain] | None = None) -> None:
    """Clear the process-local URL cache while keeping the SQLite cache intact."""
    if domains is None:
        _LOCAL_CACHE.clear()
        return
    domain_set = set(domains)
    _LOCAL_CACHE.clear_matching(lambda key: key[0] in domain_set)


@cached(CacheDomain.test)
def example_cached(key: str) -> str:
    print("Called with key:", key)
    return f"{key} at {datetime.datetime.now(tz=datetime.UTC).isoformat()}"
