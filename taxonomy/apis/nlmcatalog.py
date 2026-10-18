"""NLM Catalog records, retaining identity evidence alongside abbreviations.

XML schema: https://www.nlm.nih.gov/bsd/licensee/catrecordxml_element_desc2.html
Only primary record fields are identity evidence: related titles and ISSN aliases
can refer to a predecessor or successor with a different abbreviation.
"""

import re
import xml.etree.ElementTree as ET
from dataclasses import dataclass

import httpx

from taxonomy.apis.util import RateLimiter
from taxonomy.db.issn import normalize_issn
from taxonomy.db.url_cache import CacheDomain, cached

_RATE_LIMITER = RateLimiter(min_interval=0.34)
_BASE_URL = "https://eutils.ncbi.nlm.nih.gov/entrez/eutils"
_MAX_RESULTS = 20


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
    # A separate cache domain avoids trusting legacy first-result abbreviations.
    _RATE_LIMITER.wait()
    response = httpx.get(
        f"{_BASE_URL}/esearch.fcgi",
        params={
            "db": "nlmcatalog",
            "retmode": "json",
            "term": term,
            "retmax": _MAX_RESULTS,
        },
        timeout=20.0,
    )
    response.raise_for_status()
    result = response.json()["esearchresult"]
    if "errorlist" in result or "ERROR" in result:
        raise ValueError(f"NLM Catalog search failed: {result}")
    ids = result["idlist"]
    if int(result["count"]) != len(ids) or len(set(ids)) != len(ids):
        raise ValueError(
            "Incomplete NLM Catalog search; cannot establish a unique match"
        )
    if not ids:
        return "<NLMCatalogRecordSet/>"
    _RATE_LIMITER.wait()
    response = httpx.get(
        f"{_BASE_URL}/efetch.fcgi",
        params={"db": "nlmcatalog", "id": ",".join(ids), "retmode": "xml"},
        timeout=20.0,
    )
    response.raise_for_status()
    records = parse_records(response.text)
    if len(records) != len(ids) or len({record.nlm_id for record in records}) != len(
        ids
    ):
        raise ValueError(
            "Incomplete NLM Catalog records; cannot establish a unique match"
        )
    return response.text
