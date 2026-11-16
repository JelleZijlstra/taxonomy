"""Small, versioned observations of immutable PDF bytes, independent of eviction."""

import json
import os
import re
from dataclasses import asdict, dataclass
from pathlib import Path

import pymupdf

from .service import configured_catalog

VERSION = 1


@dataclass(frozen=True)
class PDFFacts:
    readable: bool
    page_count: int
    first_page_link: str | None

    @classmethod
    def load(cls, sha256: str) -> PDFFacts | None:
        with configured_catalog() as catalog:
            raw = catalog.pdf_facts(sha256)
        if raw is None:
            return None
        try:
            data = json.loads(raw)
        except ValueError:
            return None
        if (
            not isinstance(data, dict)
            or data.get("version") != VERSION
            or type(data.get("readable")) is not bool
            or type(data.get("page_count")) is not int
            or data["page_count"] < 0
            or "first_page_link" not in data
            or not isinstance(data["first_page_link"], str | None)
        ):
            return None
        return cls(data["readable"], data["page_count"], data["first_page_link"])

    def save(self, sha256: str) -> None:
        if os.environ.get("CLIRM_READONLY", "0") != "0":
            return
        with configured_catalog(writable=True) as catalog:
            if catalog.has_pdf_facts():
                catalog.save_pdf_facts(
                    sha256, json.dumps({"version": VERSION, **asdict(self)})
                )


def inspect_pdf(path: Path) -> PDFFacts:
    try:
        doc = pymupdf.open(path)
    except pymupdf.FileDataError:
        return PDFFacts(readable=False, page_count=0, first_page_link=None)
    with doc:
        if not doc.is_pdf or doc.needs_pass:
            return PDFFacts(readable=False, page_count=0, first_page_link=None)
        return PDFFacts(
            readable=True,
            page_count=len(doc),
            first_page_link=first_page_link(doc) if len(doc) else None,
        )


def first_page_link(doc: pymupdf.Document) -> str | None:
    page = doc[0]
    uris = [
        link["uri"]
        for link in page.get_links()
        if link.get("uri")
        and "https://www.hathitrust.org/the-collection" not in link["uri"]
    ]
    if not uris:
        text = page.get_text()
        if isinstance(text, str) and ("hathitrust.org" in text or "HathiTrust" in text):
            for line in text.splitlines():
                if line.startswith("https://hdl.handle.net/"):
                    return line.strip()
                if m := re.fullmatch(
                    r"Find this Book Online: (https://hdl\.handle\.net/.*)", line
                ):
                    return m.group(1)
    return uris[0] if len(uris) == 1 else None
