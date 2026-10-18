"""Primary title and medium from the public ISSN registry record.

Use the record's own ISSN, not its ISSN-L, related records, or search snippets.
Unrecognized pages fail closed instead of turning missing data into confirmation.
"""

from dataclasses import dataclass

import httpx
from bs4 import BeautifulSoup

from taxonomy.apis.util import RateLimiter
from taxonomy.db.issn import is_valid_issn
from taxonomy.db.url_cache import CacheDomain, cached

_RATE_LIMITER = RateLimiter(min_interval=1.0)


@dataclass(frozen=True)
class Record:
    issn: str
    title: str
    medium: str | None


def parse_record(html: str, issn: str) -> Record:
    soup = BeautifulSoup(html, "html.parser")

    def values(key: str) -> set[str]:
        return {
            element.get_text(" ", strip=True)
            for element in soup.select(f'dd[data-key="{key}"]')
        }

    titles = values("title-proper") - {""}
    if not titles:
        titles = {
            element.get_text(" ", strip=True).removeprefix("Key title:").strip()
            for element in soup.select("h2.record__title")
        }
    if values("issn") != {issn} or len(titles) != 1 or not next(iter(titles)):
        raise ValueError(f"ISSN registry response lacks primary identity for {issn}")
    media = values("medium")
    medium = {"Print": "Print", "Online": "Electronic"}.get(
        next(iter(media)) if len(media) == 1 else ""
    )
    return Record(issn, next(iter(titles)), medium)


def get_record(issn: str) -> Record:
    if not is_valid_issn(issn):
        raise ValueError(f"Invalid ISSN: {issn!r}")
    return parse_record(_get_record(issn), issn)


@cached(CacheDomain.issn_registry)
def _get_record(issn: str) -> str:
    _RATE_LIMITER.wait()
    response = httpx.get(
        f"https://portal.issn.org/resource/ISSN/{issn}",
        follow_redirects=True,
        timeout=20.0,
    )
    response.raise_for_status()
    parse_record(response.text, issn)  # Never cache an error/login/unrecognized page.
    return response.text
