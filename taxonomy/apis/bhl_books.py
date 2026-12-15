"""Find BHL scans and pages from book citations."""

import re
import unicodedata
from collections import defaultdict
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from functools import cache
from typing import Any

from taxonomy.db import helpers

from . import bhl

_ARTICLES = frozenset(
    ["a", "an", "the", "le", "la", "les", "l", "die", "der", "das", "ein", "un", "une"]
)
_WORD = re.compile(r"[^\W_]+")
_CITED_VOLUME = re.compile(
    r"\b(?:vol(?:ume)?\.?|v\.|tome?|tomo|band|bd\.?)\s*(\d+|[ivxlcdm]+)\b"
    r"(\s*[-–—]\s*(?:\d+|[ivxlcdm]+)\b)?",
    re.IGNORECASE,
)
_ITEM_VOLUME = re.compile(
    r"(?:(?:v(?:ol)?\.?|tome?|tomo|t\.|band|bd\.?)\s*)?(\d+|[ivxlcdm]+)", re.IGNORECASE
)
_ITEM_DATE = re.compile(r"\s*\((\d{4})\)\s*$")
_EDITION = re.compile(
    r"\b(?:(\d+)(?:st|nd|rd|th|re|er|e|eme)?\.?\s+(?:ed|edition|aufl|auflage)"
    r"|(?:ed|edition|aufl|auflage)\.?\s+(\d+))\b"
)


def _fold(text: str) -> str:
    text = unicodedata.normalize(
        "NFKD", text.casefold().replace("æ", "ae").replace("œ", "oe")
    )
    return "".join(ch for ch in text if not unicodedata.combining(ch))


def _words(text: str) -> tuple[str, ...]:
    return tuple(_WORD.findall(_fold(text)))


@dataclass(frozen=True)
class _Title:
    id: int
    words: tuple[str, ...]
    start_year: int
    end_year: int


@cache
def _title_index() -> dict[tuple[str, ...], list[_Title]]:
    index: dict[tuple[str, ...], list[_Title]] = defaultdict(list)
    for row in bhl.get_titles_data():
        if row.get("MARCLeader", "")[7:8] != "m":
            continue
        start_year = row["StartYear"]
        if not re.fullmatch(r"[0-9]{4}", start_year):
            continue
        end_year = row["EndYear"]
        for text in {row["ShortTitle"], row["FullTitle"]}:
            words = _words(text)
            if words and words[0] in _ARTICLES:
                words = words[1:]
            if sum(map(len, words)) < 8:
                continue
            title = _Title(
                int(row["TitleID"]),
                words,
                int(start_year),
                (
                    int(end_year)
                    if re.fullmatch(r"[0-9]{4}", end_year)
                    else int(start_year)
                ),
            )
            index[words[:3]].append(title)
    return index


def _matching_titles(citation: str, year: int) -> set[int]:
    index = _title_index()
    words = _words(citation)
    return {
        title.id
        for start in range(len(words))
        for length in (1, 2, 3)
        if start + length <= len(words)
        for title in index.get(words[start : start + length], ())
        if title.start_year <= year <= title.end_year
        and title.words == words[start : start + len(title.words)]
    }


def _volume_number(text: str) -> int | None:
    if re.fullmatch(r"[0-9]+", text):
        return int(text)
    if helpers.is_valid_roman_numeral(text.lower()):
        return helpers.parse_roman_numeral(text)
    return None


def _matches_item(item: dict[str, Any], year: int, volume: int | None) -> bool:
    label = (item.get("Volume") or "").strip()
    dates = {str(item["Year"])} if item.get("Year") else set()
    if date := _ITEM_DATE.search(label):
        dates.add(date[1])
        label = label[: date.start()].strip()
    if dates != {str(year)} or item.get("ExternalUrl"):
        return False
    if not label:
        return volume is None
    number = _ITEM_VOLUME.fullmatch(label)
    return (
        volume is not None
        and number is not None
        and _volume_number(number[1]) == volume
    )


def _book_item_ids(
    citation: str, year: int, authors: Sequence[str], volume: str | None
) -> list[int]:
    names = {_words(author) for author in authors} - {()}
    volumes = {
        None if match[2] else _volume_number(match[1])
        for match in _CITED_VOLUME.finditer(citation)
    }
    if volume:
        volumes.add(_volume_number(volume.strip()))
    if None in volumes or len(volumes) > 1 or not names:
        return []
    expected_volume = next(iter(volumes), None)
    editions = {
        int(match[1] or match[2]) for match in _EDITION.finditer(_fold(citation))
    }
    if len(editions) > 1:
        return []
    matching_items: set[frozenset[int]] = set()
    for title_id in sorted(_matching_titles(citation, year)):
        title = bhl.get_title_metadata(title_id)
        creators = {
            _words(author["Name"].partition(",")[0])
            for author in title.get("Authors") or []
            if author.get("Name")
        }
        if not names & creators:
            continue
        if editions:
            edition = re.match(r"\s*(\d+)", title.get("Edition") or "")
            if edition is None or int(edition[1]) not in editions:
                continue
        item_ids = frozenset(
            int(item["ItemID"])
            for item in title.get("Items") or []
            if _matches_item(item, year, expected_volume)
        )
        if item_ids:
            matching_items.add(item_ids)
    # Two bibliographies may refer to different editions or sections.
    if len(matching_items) != 1:
        return []
    return sorted(matching_items.pop())


def find_book_pages(
    citation: str,
    *,
    year: int,
    authors: Sequence[str],
    volume: str | None,
    pages: Sequence[str],
    names: Sequence[str],
) -> Iterable[bhl.PossiblePage]:
    """Yield pages with a unique label in the scan and exact name evidence."""
    spellings = {" ".join(tokens) for name in names if (tokens := _words(name))}
    if not pages or not spellings:
        return
    item_ids = _book_item_ids(citation, year, authors, volume)
    for page in pages:
        for item_id in item_ids:
            page_ids = bhl.get_possible_pages(item_id, page)
            if len(page_ids) != 1:
                continue
            (page_id,) = page_ids
            metadata = bhl.get_page_metadata(page_id)
            ocr = metadata.get("OcrText") or ""
            if not ocr:
                continue
            text = " " + " ".join(_words(ocr)) + " "
            indexed = {
                " ".join(_words(entry["NameFound"]))
                for entry in metadata.get("Names") or []
                if entry.get("NameFound")
            }
            if spellings & indexed or any(f" {name} " in text for name in spellings):
                yield bhl.PossiblePage(
                    page_id,
                    page,
                    contains_text=True,
                    contains_end_page=True,
                    year_matches=True,
                    volume_matches=True,
                    ocr_text=ocr,
                    item_id=item_id,
                    min_distance=0,
                )
