"""HathiTrust Bibliographic API holdings for an identified serial."""

import json
import re
from dataclasses import dataclass
from functools import lru_cache

from taxonomy.apis.util import RateLimiter
from taxonomy.db.url_cache import CacheDomain, cached

_rate_limiter = RateLimiter(min_interval=1)
_enumeration = re.compile(
    r"v(?:ol)?\.?\s*([0-9]+)(?:[\s,:]+(?:n|no|issue)\.?\s*([0-9]+))?"
    r"(?:\s*\(([0-9]{4})\)|[\s,]+([0-9]{4}))",
    re.IGNORECASE,
)


@cached(CacheDomain.hathitrust_serial)
def _get_holdings(issn: str) -> str:
    response = _rate_limiter.get(
        f"https://catalog.hathitrust.org/api/volumes/brief/issn/{issn}.json", timeout=15
    )
    if response.status_code == 404:
        return "[]"
    response.raise_for_status()
    data = response.json()
    records, items = data["records"], data["items"]
    if not isinstance(records, dict) or not isinstance(items, list):
        raise TypeError("Invalid HathiTrust holdings response")
    holdings = []
    for item in items:
        if item["usRightsString"].casefold() != "full view":
            continue
        enumcron = item.get("enumcron")
        if not isinstance(enumcron, str) or not (
            match := _enumeration.fullmatch(enumcron.strip())
        ):
            continue
        url = item["itemURL"]
        if not re.fullmatch(
            r"https://(?:hdl\.handle\.net/2027/|babel\.hathitrust\.org/cgi/pt\?id=)[^\s&#?]+",
            url,
        ):
            continue
        holdings.append(
            {
                "volume": match[1],
                "issue": match[2],
                "year": int(match[3] or match[4]),
                "titles": records[item["fromRecord"]]["titles"],
                "url": url,
            }
        )
    return json.dumps(holdings)


@dataclass(frozen=True)
class Holding:
    volume: str
    issue: str | None
    year: int
    titles: list[str]
    url: str


@lru_cache(maxsize=64)
def get_holdings(issn: str) -> tuple[Holding, ...]:
    return tuple(Holding(**item) for item in json.loads(_get_holdings(issn)))
