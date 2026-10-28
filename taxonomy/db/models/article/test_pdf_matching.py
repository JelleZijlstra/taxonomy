"""Semantic PDF matching with real temporary PDFs and no rendering or network."""

import json
import textwrap
from pathlib import Path
from unittest.mock import Mock

import pymupdf
import pytest

from .pdf_matching import (
    _Page,
    _read_index,
    _strip_download_wrappers,
    get_pdf_text_index,
    matching_ranges,
)

FIRST = (
    "The taxonomic status of the extinct island rodents remains uncertain. "
    "We examine their dental development using specimens collected from limestone "
    "caves. The anterior cheek teeth differ considerably between juvenile and adult "
    "individuals. Comparisons with living relatives reveal several unexpected "
    "features of the lower jaw and suggest a revised classification of the fossils."
)
MIDDLE = (
    "Measurements were recorded with precision calipers at the museum. The table "
    "gives maximum crown length, transverse diameter, and estimated age for each "
    "specimen examined. Broken surfaces were excluded from the calculations. "
    "Enamel thickness varies across the grinding surface, while the posterior "
    "roots extend deeply into the mandible. These observations support our results."
)
LAST = (
    "Acknowledgments and literature cited. We thank the collection managers for "
    "access to comparative material and the curators for permission to reproduce "
    "their photographs. Funding came from a university research grant. The following "
    "references include historical descriptions, excavation reports, regional "
    "faunal surveys, and recent investigations of mammalian tooth replacement."
)
OTHER = (
    "Seasonal rainfall controls the growth of alpine vegetation. Snow persists "
    "on northern slopes well into summer, allowing specialized plants to flourish "
    "beside the melting ice. Stream temperature and mineral concentrations change "
    "rapidly following thunderstorms. Botanical samples from the highest meadows "
    "were preserved for subsequent microscopic investigation at the field station."
)


def make_pdf(
    path: Path,
    texts: list[str],
    *,
    width: float = 600,
    labels: dict[int, str] | None = None,
) -> None:
    with pymupdf.open() as doc:
        for text in texts:
            page = doc.new_page(width=width, height=650)
            page.insert_text((30, 40), textwrap.fill(text, 65))
        if labels:
            doc.set_page_labels(
                [{"startpage": i, "prefix": label} for i, label in labels.items()]
            )
        doc.save(path)


@pytest.fixture(autouse=True)
def no_rendering(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        pymupdf.Page, "get_pixmap", Mock(side_effect=AssertionError("must not render"))
    )
    _read_index.cache_clear()


def ranges(
    article: Path,
    item: Path,
    *,
    start_label: str | None = None,
    end_label: str | None = None,
) -> list[tuple[int, int]]:
    result = matching_ranges(
        article,
        item,
        cache_dir=article.parent / "cache",
        start_label=start_label,
        end_label=end_label,
    )
    return [(match.start_page, match.end_page) for match in result.matches]


def test_different_geometry_and_extra_target_pages(tmp_path: Path) -> None:
    article, item = tmp_path / "article.pdf", tmp_path / "item.pdf"
    make_pdf(article, [FIRST, MIDDLE, LAST], width=500)
    make_pdf(item, [OTHER, FIRST, "Plate", MIDDLE, "", LAST, OTHER])
    assert ranges(article, item) == [(2, 6)]


def test_modest_ocr_differences(tmp_path: Path) -> None:
    article, item = tmp_path / "article.pdf", tmp_path / "item.pdf"
    make_pdf(article, [FIRST, LAST])
    make_pdf(
        item,
        [
            FIRST.replace("rodents", "rodent5").replace("dental", "denta1"),
            LAST.replace("material", "materia1").replace("Funding", "Fundlng"),
        ],
    )
    assert ranges(article, item) == [(1, 2)]


def test_shared_header_is_not_enough(tmp_path: Path) -> None:
    article, item = tmp_path / "article.pdf", tmp_path / "item.pdf"
    header = "Bulletin of the Museum of Comparative Zoology, volume 131. "
    make_pdf(article, [header + FIRST])
    make_pdf(item, [header + OTHER])
    assert ranges(article, item) == []


@pytest.mark.parametrize("text", ["", "127", "Bulletin of Zoology 127"])
def test_no_evidence_no_match(tmp_path: Path, text: str) -> None:
    article, item = tmp_path / "article.pdf", tmp_path / "item.pdf"
    make_pdf(article, [text])
    make_pdf(item, [text])
    assert ranges(article, item) == []


def test_labels_disambiguate_repeated_text(tmp_path: Path) -> None:
    article, item = tmp_path / "article.pdf", tmp_path / "item.pdf"
    make_pdf(article, [FIRST, LAST])
    make_pdf(
        item, [FIRST, LAST, FIRST, LAST], labels={0: "a", 1: "b", 2: "12", 3: "13"}
    )
    assert len(ranges(article, item)) > 1
    assert ranges(article, item, start_label="12", end_label="13") == [(3, 4)]


def test_labels_can_locate_image_only_boundaries(tmp_path: Path) -> None:
    article, item = tmp_path / "article.pdf", tmp_path / "item.pdf"
    make_pdf(article, ["", MIDDLE, ""])
    make_pdf(item, ["", MIDDLE, ""], labels={0: "12", 1: "plate", 2: "13"})
    assert ranges(article, item, start_label="12", end_label="13") == [(1, 3)]
    assert ranges(article, item) == []


def test_repeated_labels_remain_ambiguous(tmp_path: Path) -> None:
    article, item = tmp_path / "article.pdf", tmp_path / "item.pdf"
    make_pdf(article, ["", ""])
    make_pdf(item, ["", "", "", ""], labels={0: "12", 1: "13", 2: "12", 3: "13"})
    assert len(ranges(article, item, start_label="12", end_label="13")) > 1


def test_conflicting_labels_and_text_do_not_infer(tmp_path: Path) -> None:
    article, item = tmp_path / "article.pdf", tmp_path / "item.pdf"
    make_pdf(article, [FIRST, LAST])
    make_pdf(item, [OTHER, FIRST, LAST], labels={0: "12", 1: "11", 2: "13"})
    result = matching_ranges(
        article, item, cache_dir=tmp_path / "cache", start_label="12", end_label="13"
    )
    assert not result.matches
    assert "conflicts with text" in result.diagnostic


def test_missing_start_label_can_use_text(tmp_path: Path) -> None:
    # Heptaxodon-like: no start label, but a labeled last page. Physical and
    # printed page counts differ, so infer the boundaries separately.
    article, item = tmp_path / "article.pdf", tmp_path / "item.pdf"
    make_pdf(article, [FIRST, MIDDLE, LAST])
    make_pdf(item, [OTHER, FIRST, MIDDLE, LAST], labels={3: "127"})
    result = matching_ranges(
        article, item, cache_dir=tmp_path / "cache", start_label="107", end_label="127"
    )
    assert [(m.start_page, m.end_page) for m in result.matches] == [(2, 4)]
    assert "start: text" in result.matches[0].evidence
    assert "end: PDF label '127' and text" in result.matches[0].evidence


@pytest.mark.parametrize("target", [[FIRST, OTHER, LAST], [LAST, MIDDLE, FIRST]])
def test_inconsistent_interior_or_order(tmp_path: Path, target: list[str]) -> None:
    article, item = tmp_path / "article.pdf", tmp_path / "item.pdf"
    make_pdf(article, [FIRST, MIDDLE, LAST])
    make_pdf(item, target)
    assert ranges(article, item) == []


def test_single_page_and_partial_match(tmp_path: Path) -> None:
    article, item = tmp_path / "article.pdf", tmp_path / "item.pdf"
    make_pdf(article, [FIRST])
    make_pdf(item, [OTHER, FIRST])
    assert ranges(article, item) == [(2, 2)]
    replacement = tmp_path / "replacement.pdf"
    make_pdf(replacement, [FIRST, LAST])
    replacement.replace(article)
    assert ranges(article, item) == []


def test_bhl_wrapper_is_ignored(tmp_path: Path) -> None:
    article, item = tmp_path / "article.pdf", tmp_path / "item.pdf"
    make_pdf(
        article,
        [FIRST, LAST, "Copyright: https://www.biodiversitylibrary.org/partpdf/123"],
    )
    make_pdf(item, [FIRST, LAST])
    assert ranges(article, item) == [(1, 2)]


@pytest.mark.parametrize(
    "cover",
    [
        (
            "The fossil elephant shrews (Family Macroscelididae)\n"
            "B Patterson\nBulletin of The Museum of Comparative Zoology 133:297-335 (1965)\n"
            "http://biostor.org/reference/770\n"
            "Page images from the Biodiversity Heritage Library, "
            "http://www.biodiversitylibrary.org/, made available under a Creative\n"
            "Commons Attribution-Noncommercial License "
            "http://creativecommons.org/licenses/by-nc/2.5/"
        ),
        (
            "http://www.biodiversitylibrary.org\n"
            "Bulletin of the Museum of Comparative Zoology at Harvard College.\n"
            "v.139 (1970): http://www.biodiversitylibrary.org/item/25014\n"
            "Page(s): Title Page, No. 1, Verso, Page 1, Page 2\n"
            "Contributed by: Harvard University, MCZ, Ernst Mayr Library\n"
            "Generated 15 April 2010 4:20 PM\n"
            "http://www.biodiversitylibrary.org/pdf2/002844900025014"
        ),
    ],
)
def test_download_covers_and_adjacent_blank_notice_are_ignored(
    tmp_path: Path, cover: str
) -> None:
    article, item = tmp_path / "article.pdf", tmp_path / "item.pdf"
    make_pdf(article, [cover, "This page intentionally left blank.", FIRST, LAST])
    make_pdf(item, [OTHER, FIRST, LAST])
    assert ranges(article, item) == [(2, 3)]


def test_source_url_in_actual_article_is_not_a_wrapper() -> None:
    for url in (
        "http://biostor.org/reference/770",
        "http://www.biodiversitylibrary.org/pdf2/002844900025014",
    ):
        page = _Page("", FIRST + " Sources consulted: " + url)
        assert not page.is_download_wrapper()
        assert _strip_download_wrappers([page]) == [page]


def test_unidentified_blank_pages_are_preserved() -> None:
    pages = [
        _Page("", text) for text in ("", FIRST, "This page intentionally left blank.")
    ]
    assert _strip_download_wrappers(pages) == pages
    cover = _Page("", "Copyright: https://www.biodiversitylibrary.org/partpdf/123")
    # Even following a recognized cover, a textless scan might be a real plate.
    assert _strip_download_wrappers([cover, *pages]) == pages


def test_persistent_cache_never_reextracts_unchanged_pdf(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    article, item = tmp_path / "article.pdf", tmp_path / "item.pdf"
    make_pdf(article, [FIRST, LAST])
    make_pdf(item, [FIRST, LAST])
    assert ranges(article, item) == [(1, 2)]
    _read_index.cache_clear()  # Simulate a new lint process.
    monkeypatch.setattr(
        pymupdf, "open", Mock(side_effect=AssertionError("must reuse cache"))
    )
    assert ranges(article, item) == [(1, 2)]


def test_cache_invalidated_by_replacement(tmp_path: Path) -> None:
    article, item = tmp_path / "article.pdf", tmp_path / "item.pdf"
    make_pdf(article, [FIRST, LAST])
    make_pdf(item, [FIRST, LAST])
    assert ranges(article, item) == [(1, 2)]
    replacement = tmp_path / "replacement.pdf"
    make_pdf(replacement, [FIRST, OTHER])
    replacement.replace(item)
    assert ranges(article, item) == []


@pytest.mark.parametrize("bad_cache", ["{", "[]", '{"version": 0}', "invalid_pages"])
def test_corrupt_cache_is_rebuilt(tmp_path: Path, bad_cache: str) -> None:
    item = tmp_path / "item.pdf"
    make_pdf(item, [FIRST])
    cache_dir = tmp_path / "cache"
    get_pdf_text_index(item, cache_dir)
    cache = next(cache_dir.glob("*.json"))
    if bad_cache == "invalid_pages":
        data = json.loads(cache.read_text())
        data["pages"] = [None]
        bad_cache = json.dumps(data)
    cache.write_text(bad_cache)
    _read_index.cache_clear()
    assert len(get_pdf_text_index(item, cache_dir).pages) == 1
    assert isinstance(json.loads(cache.read_text())["pages"][0][1], str)


def test_failed_extraction_leaves_no_cache(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    item = tmp_path / "item.pdf"
    make_pdf(item, [FIRST])
    monkeypatch.setattr(
        pymupdf.Page, "get_text", Mock(side_effect=RuntimeError("failed"))
    )
    cache_dir = tmp_path / "cache"
    with pytest.raises(RuntimeError, match="failed"):
        get_pdf_text_index(item, cache_dir)
    assert not list(cache_dir.glob("*.json"))
