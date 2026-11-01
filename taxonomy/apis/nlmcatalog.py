"""NLM Catalog records, retaining identity evidence alongside abbreviations.

XML schema: https://www.nlm.nih.gov/bsd/licensee/catrecordxml_element_desc2.html
Only primary record fields are identity evidence: related titles and ISSN aliases
can refer to a predecessor or successor with a different abbreviation.
"""

import json
import re
import xml.etree.ElementTree as ET
from dataclasses import dataclass

import httpx

from taxonomy.apis.util import RateLimiter
from taxonomy.db.issn import normalize_issn
from taxonomy.db.url_cache import CacheDomain, cached

# Leave headroom for other NCBI clients sharing the same public IP address.
# Both search and fetch requests use this limiter; cache hits do not wait.
_RATE_LIMITER = RateLimiter(min_interval=1.0)
_BASE_URL = "https://eutils.ncbi.nlm.nih.gov/entrez/eutils"
_PAGE_SIZE = 20
_MAX_RESULTS = 200


class SearchTooBroadError(ValueError):
    """A valid search is too broad for automatic identity inference."""

    def __init__(self, term: str, count: int) -> None:
        super().__init__(
            f"NLM Catalog search for {term} returned {count} candidates "
            f"(limit {_MAX_RESULTS}); narrow the search with a verified ISSN "
            "or review the catalog manually"
        )


@dataclass(frozen=True)
class CatalogRecord:
    nlm_id: str
    title: str
    abbreviation: str
    issns: tuple[tuple[str, str], ...]
    first_year: int | None = None
    end_year: int | None = None


def _year(value: str | None) -> int | None:
    if value is not None and re.fullmatch(r"[0-9]{4}", value):
        return int(value)
    return None


def parse_records(xml: str) -> tuple[CatalogRecord, ...]:
    root = ET.fromstring(xml)
    if root.tag != "NLMCatalogRecordSet" or root.find(".//ERROR") is not None:
        raise ValueError("Invalid NLM Catalog response")
    records = []
    for element in root.findall("NLMCatalogRecord"):
        nlm_id = (element.findtext("NlmUniqueID") or "").strip()
        title = (element.findtext("TitleMain/Title") or "").strip()
        if not nlm_id or not title:
            raise ValueError("NLM Catalog record lacks its primary identity")
        issns = []
        for issn in element.findall("ISSN"):
            if issn.get("ValidYN") != "Y":
                continue
            if value := normalize_issn(issn.text):
                issns.append((value, issn.get("IssnType", "Undetermined")))
        records.append(
            CatalogRecord(
                nlm_id=nlm_id,
                title=title,
                abbreviation=(element.findtext("MedlineTA") or "").strip(),
                issns=tuple(issns),
                first_year=_year(
                    element.findtext("PublicationInfo/PublicationFirstYear")
                ),
                end_year=_year(element.findtext("PublicationInfo/PublicationEndYear")),
            )
        )
    return tuple(records)


def search(
    *, title: str | None = None, issn: str | None = None
) -> tuple[CatalogRecord, ...]:
    if (title is None) == (issn is None):
        raise ValueError("Supply exactly one of title and issn")
    # Search results are candidates, even when the search term is quoted.
    value = ((title if title is not None else issn) or "").replace('"', " ")
    field = "Title" if title is not None else "ISSN"
    term = f'"{value}"[{field}]'
    return parse_records(_get_records(term))


@cached(CacheDomain.pubmed_nlmcatalog_records)
def _get_records(term: str) -> str:
    # Keep the existing key and XML format so complete cached results remain usable.
    count, ids = _search_page(term, 0)
    if count > _MAX_RESULTS:
        raise SearchTooBroadError(term, count)
    for start in range(_PAGE_SIZE, count, _PAGE_SIZE):
        page_count, page_ids = _search_page(term, start)
        if page_count != count or set(ids).intersection(page_ids):
            raise ValueError("Inconsistent NLM Catalog search pages")
        ids.extend(page_ids)
    if not ids:
        return "<NLMCatalogRecordSet/>"
    batches = [
        _fetch_records(",".join(ids[start : start + _PAGE_SIZE]))
        for start in range(0, len(ids), _PAGE_SIZE)
    ]
    if len(batches) == 1:
        return batches[0]
    root = ET.Element("NLMCatalogRecordSet")
    for batch in batches:
        root.extend(ET.fromstring(batch).findall("NLMCatalogRecord"))
    xml = ET.tostring(root, encoding="unicode")
    _validate_records(xml, len(ids))
    return xml


def _search_page(term: str, start: int) -> tuple[int, list[str]]:
    key = json.dumps([term, start, _PAGE_SIZE])
    result = json.loads(_get_search_page(key))
    return int(result["count"]), result["idlist"]


@cached(CacheDomain.pubmed_nlmcatalog_search)
def _get_search_page(key: str) -> str:
    term, start, page_size = json.loads(key)
    _RATE_LIMITER.wait()
    response = httpx.get(
        f"{_BASE_URL}/esearch.fcgi",
        params={
            "db": "nlmcatalog",
            "retmode": "json",
            "term": term,
            "retmax": page_size,
            "retstart": start,
        },
        timeout=20.0,
    )
    response.raise_for_status()
    result = response.json()["esearchresult"]
    if "errorlist" in result or "ERROR" in result:
        raise ValueError(f"NLM Catalog search failed: {result}")
    ids = result["idlist"]
    count = int(result["count"])
    if (
        count < 0
        or int(result.get("retstart", start)) != start
        or not isinstance(ids, list)
        or any(
            not isinstance(uid, str) or not uid.isascii() or not uid.isdigit()
            for uid in ids
        )
        or len(ids) != min(page_size, max(0, count - start))
        or len(set(ids)) != len(ids)
    ):
        raise ValueError("Incomplete or malformed NLM Catalog search page")
    return json.dumps(result)


@cached(CacheDomain.pubmed_nlmcatalog_fetch)
def _fetch_records(ids: str) -> str:
    _RATE_LIMITER.wait()
    response = httpx.get(
        f"{_BASE_URL}/efetch.fcgi",
        params={"db": "nlmcatalog", "id": ids, "retmode": "xml"},
        timeout=20.0,
    )
    response.raise_for_status()
    _validate_records(response.text, len(ids.split(",")))
    return response.text


def _validate_records(xml: str, count: int) -> None:
    records = parse_records(xml)
    if len(records) != count or len({record.nlm_id for record in records}) != count:
        raise ValueError(
            "Incomplete NLM Catalog records; cannot establish a unique match"
        )
