import json
import sqlite3
from collections.abc import Iterator
from typing import Any
from unittest.mock import Mock

import httpx
import pytest

from taxonomy.apis import google_books, hathitrust, scan_pagination
from taxonomy.db import url_cache
from taxonomy.db.models.article import api_data


@pytest.fixture(autouse=True)
def isolated_cache(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    with sqlite3.connect(":memory:") as db:
        db.executescript("""
            CREATE TABLE url_cache(domain INT, key TEXT, content TEXT);
            CREATE UNIQUE INDEX full_key ON url_cache(domain, key);
            """)
        monkeypatch.setattr(url_cache, "get_database", lambda: db)
        url_cache.clear_memory_cache()
        yield
        url_cache.clear_memory_cache()
        api_data.get_crossref_serial_year.cache_clear()
        hathitrust.get_holdings.cache_clear()
        google_books._get_page_map.cache_clear()
    db.close()


def test_gallica_reuses_one_cached_map_for_all_pages(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    url = "https://gallica.bnf.fr/ark:/12148/bpt6k123"
    response = httpx.Response(
        200,
        request=httpx.Request("GET", url),
        text="""<livre><pages>
            <page><numero>1</numero><ordre>9</ordre><pagination_type>A</pagination_type></page>
            <page><numero>1</numero><ordre>15</ordre><pagination_type>A</pagination_type></page>
            <page><numero>2</numero><ordre>16</ordre><pagination_type>A</pagination_type></page>
            <page><numero>iv</numero><ordre>6</ordre><pagination_type>R</pagination_type></page>
            <page><numero>3</numero><ordre>17</ordre><pagination_type>N</pagination_type></page>
            </pages></livre>""",
    )
    get = Mock(return_value=response)
    monkeypatch.setattr(httpx, "get", get)
    assert list(
        scan_pagination.infer_scan_pages([url], ["1", "2", "3"], verbose=False)
    ) == [("2", f"{url}/f16")]
    url_cache.clear_memory_cache()
    assert list(
        scan_pagination.infer_scan_pages([f"{url}/f16"], ["IV", "22"], verbose=False)
    ) == [("IV", f"{url}/f6")]
    get.assert_called_once()


def test_bavarian_iiif_uses_printed_labels_and_caches_by_scan(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    scan = "bsb10482289"
    viewer = f"https://www.digitale-sammlungen.de/en/view/{scan}"
    base = f"https://api.digitale-sammlungen.de/iiif/presentation/v2/{scan}"
    manifest = f"{base}/manifest"
    labels = ["(0001)", "iv (0002)", "10 (0003)", "1 (0004)", "1 (0005)", "(0006)"]
    payload = {
        "@id": manifest,
        "@type": "sc:Manifest",
        "sequences": [
            {
                "canvases": [
                    {"@id": f"{base}/canvas/{i}", "label": label}
                    for i, label in enumerate(labels, start=1)
                ]
            }
        ],
    }
    get = Mock(
        return_value=httpx.Response(
            200, request=httpx.Request("GET", manifest), json=payload
        )
    )
    monkeypatch.setattr(httpx, "get", get)
    assert list(
        scan_pagination.infer_scan_pages(
            [f"https://www.digitale-sammlungen.de/en/details/{scan}"],
            ["1", "6", "10"],
            verbose=False,
        )
    ) == [("10", f"{viewer}?page=3")]
    url_cache.clear_memory_cache()
    assert list(
        scan_pagination.infer_scan_pages(
            [
                f"{viewer}?page=3",
                manifest,
                f"https://mdz-nbn-resolving.de/urn:nbn:de:bvb:12-{scan}-1",
            ],
            ["IV"],
            verbose=False,
        )
    ) == [("IV", f"{viewer}?page=2")]
    get.assert_called_once()
    assert get.call_args.args == (manifest,)


def test_bavarian_iiif_rejects_a_manifest_for_another_scan(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    scan = "bsb10482289"
    viewer = f"https://www.digitale-sammlungen.de/en/view/{scan}"
    manifest = (
        f"https://api.digitale-sammlungen.de/iiif/presentation/v2/{scan}/manifest"
    )
    get = Mock(
        return_value=httpx.Response(
            200,
            request=httpx.Request("GET", manifest),
            json={"@id": manifest.replace(scan, "bsb10482288"), "@type": "sc:Manifest"},
        )
    )
    monkeypatch.setattr(scan_pagination._bsb_rate_limiter, "wait", Mock())
    monkeypatch.setattr(httpx, "get", get)
    assert not list(scan_pagination.infer_scan_pages([viewer], ["10"], verbose=False))
    assert (
        url_cache.get_cached_value(url_cache.CacheDomain.bsb_pagination, scan) is None
    )


def test_bavarian_iiif_issue_uses_the_bound_volume_canvas(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    volume = "bsb10502248"
    scan = f"{volume}_00155_u001"
    base = "https://api.digitale-sammlungen.de/iiif/presentation/v2"
    manifest = f"{base}/{scan}/manifest"
    monkeypatch.setattr(scan_pagination._bsb_rate_limiter, "wait", Mock())
    monkeypatch.setattr(
        httpx,
        "get",
        Mock(
            return_value=httpx.Response(
                200,
                request=httpx.Request("GET", manifest),
                json={
                    "@id": manifest,
                    "@type": "sc:Manifest",
                    "sequences": [
                        {
                            "canvases": [
                                {
                                    "@id": f"{base}/{volume}/canvas/155",
                                    "label": "298 (0155)",
                                }
                            ]
                        }
                    ],
                },
            )
        ),
    )
    assert list(
        scan_pagination.infer_scan_pages(
            [f"https://digipress.digitale-sammlungen.de/view/{scan}"],
            ["298"],
            verbose=False,
        )
    ) == [("298", f"https://www.digitale-sammlungen.de/en/view/{volume}?page=155")]


def _google_viewer_page(
    pid: str, label: str, order: int, flags: int = 2
) -> dict[str, Any]:
    return {"pid": pid, "title": label, "order": order, "flags": flags}


def _google_response(
    rows: list[dict[str, Any]], *, volume: str = "scan"
) -> httpx.Response:
    payload = {"page": rows, "prefix": f"https://books.google.com/books?id={volume}"}
    return httpx.Response(
        200,
        request=httpx.Request("GET", "https://books.google.com/books"),
        text=f"<script>_OC_Run({json.dumps(payload)});</script>",
    )


def test_google_books_uses_viewer_labels_and_caches_by_volume(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    url = "https://books.google.com/books?id=scan"
    get = Mock(
        return_value=_google_response(
            [
                _google_viewer_page("PR4", "iv", 4),
                _google_viewer_page("PA1", "1", 7),
                _google_viewer_page("PA2", "2", 8, flags=0),
                _google_viewer_page("PA3", "3", 9),
                _google_viewer_page("RA1-PA1", "1", 20),
                _google_viewer_page("RA1-PA2", "2", 21),
            ]
        )
    )
    monkeypatch.setattr(httpx, "get", get)
    assert dict(
        scan_pagination.infer_scan_pages(
            [url], ["IV", "1", "2", "3", "90"], verbose=False
        )
    ) == {"IV": f"{url}&pg=PR4", "3": f"{url}&pg=PA3"}
    google_books._get_page_map.cache_clear()
    url_cache.clear_memory_cache()
    assert list(
        scan_pagination.infer_scan_pages(
            [url], ["2"], article_start=("1", f"{url}&pg=RA1-PA1"), verbose=False
        )
    ) == [("2", f"{url}&pg=RA1-PA2")]
    get.assert_called_once()


def test_google_books_section_link_keeps_duplicate_labels_inside_the_section(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    volume = "scan"
    url = f"https://books.google.com/books?id={volume}"
    rows = [
        ["PA2", 2, "2", True],
        ["PA3", 3, "3", True],
        ["RA2-PP1", 10, "", True],
        ["RA2-PA1", 11, "1", True],
        ["RA2-PA2", 12, "2", True],
        ["RA2-PA2-IA1", 13, "2", True],
        ["RA2-PA3", 14, "3", True],
    ]
    monkeypatch.setattr(google_books, "_fetch_page_map", lambda _: json.dumps(rows))
    section = google_books.Section.from_urls(f"{url}&pg=RA2-PP1", None)
    assert list(
        google_books.infer_page_ids(
            volume, ["2", "3"], anchors=(("1", "RA2-PA1"),), sections=(section,)
        )
    ) == [("3", "RA2-PA3")]
    assert not list(
        google_books.infer_page_ids(
            volume, ["3"], anchors=(("3", "PA3"),), sections=(section,)
        )
    )
    assert not list(
        google_books.infer_page_ids(
            volume, ["2", "3"], opening_range=("RA2-PP1", "1", "10")
        )
    )


@pytest.mark.parametrize("end", ["PP1", "RA2-PA5"])
def test_google_books_rejects_reversed_or_missing_range_ends(
    monkeypatch: pytest.MonkeyPatch, end: str
) -> None:
    url = "https://books.google.com/books?id=scan"
    monkeypatch.setattr(
        google_books,
        "_fetch_page_map",
        lambda _: '[["PP1", 9, "", true], ["RA2-PA1", 11, "1", true]]',
    )
    section = google_books.Section.from_urls(f"{url}&pg=RA2-PA1", f"{url}&pg={end}")
    with pytest.raises(ValueError, match="Missing or reversed"):
        list(google_books.infer_page_ids("scan", ["1"], sections=(section,)))


@pytest.mark.parametrize("change", [None, "gap", "label", "inaccessible"])
def test_google_books_interpolation_checks_contiguous_numbering(
    change: str | None, monkeypatch: pytest.MonkeyPatch
) -> None:
    rows = [
        _google_viewer_page("PA210", "210", 10),
        _google_viewer_page("PA212", "212", 12),
        _google_viewer_page("RA2-PA8", "8", 80),
        _google_viewer_page("RA2-PA9", "9", 81),
        _google_viewer_page("RA2-PA10", "", 82),
        _google_viewer_page("RA2-PA11", "11", 83),
    ]
    if change == "gap":
        rows.pop(3)
    elif change == "label":
        rows[4]["title"] = "12"
    elif change == "inaccessible":
        rows[4]["flags"] = 0
    get = Mock(return_value=_google_response(rows))
    monkeypatch.setattr(httpx, "get", get)
    monkeypatch.setattr(google_books._rate_limiter, "wait", Mock())
    assert list(
        google_books.infer_page_ids(
            "scan", ["210", "212"], anchors=(("208", "RA2-PA8"), ("211", "RA2-PA11"))
        )
    ) == ([] if change else [("210", "RA2-PA10")])


def test_google_books_caches_recognized_volume_without_pagination(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    response = httpx.Response(
        200,
        request=httpx.Request("GET", "https://books.google.com/books"),
        text="""<meta property="og:url" content="https://books.google.com/books/about/The_Book.html?id=scan">
            <script>_OC_Run({"is_cobrand":false,"sign_in_url":"https://accounts.google.com"});</script>""",
    )
    get = Mock(return_value=response)
    monkeypatch.setattr(httpx, "get", get)
    monkeypatch.setattr(google_books._rate_limiter, "wait", Mock())
    assert not list(google_books.infer_page_ids("scan", ["18"]))
    google_books._get_page_map.cache_clear()
    url_cache.clear_memory_cache()
    assert not list(google_books.infer_page_ids("scan", ["19"]))
    get.assert_called_once()


def test_archive_respects_access_flags_and_does_not_cache_failed_requests(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    url = "https://archive.org/details/example"
    request = httpx.Request("GET", url)
    response = httpx.Response(
        200,
        request=request,
        text="""<book><pageData>
            <page leafNum="35"><pageNumber>10</pageNumber><addToAccessFormats>false</addToAccessFormats></page>
            <page leafNum="36"><pageNumber>11</pageNumber><addToAccessFormats>true</addToAccessFormats></page>
            </pageData></book>""",
    )
    get = Mock(side_effect=[httpx.Response(503, request=request), response])
    monkeypatch.setattr(httpx, "get", get)
    monkeypatch.setattr(scan_pagination._archive_rate_limiter, "wait", Mock())
    assert not list(scan_pagination.infer_scan_pages([url], ["11"], verbose=False))
    assert list(
        scan_pagination.infer_scan_pages([url], ["10", "11"], verbose=False)
    ) == [("11", f"{url}/page/11")]
    assert get.call_count == 2


def test_crossref_caches_empty_and_truncated_years(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    issns = ("0022-2372",)
    request = httpx.Request("GET", "https://api.crossref.org/works")
    get = Mock(
        side_effect=[
            httpx.Response(
                200,
                request=request,
                json={"message": {"total-results": 0, "items": []}},
            ),
            httpx.Response(
                200,
                request=request,
                json={"message": {"total-results": 501, "items": [{}]}},
            ),
        ]
    )
    monkeypatch.setattr(httpx, "get", get)
    monkeypatch.setattr(api_data._crossref_serial_rate_limiter, "wait", Mock())
    for _ in range(2):
        assert api_data.get_crossref_serial_year(issns, 1980) == []
        assert api_data.get_crossref_serial_year(issns, 1981) is None
        api_data.clear_crossref_memory_caches()
    assert get.call_count == 2


def test_hathi_catalog_keeps_only_explicit_full_view_volumes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    url = "https://babel.hathitrust.org/cgi/pt?id=scan"
    base = {"fromRecord": "0001", "itemURL": url, "usRightsString": "Full view"}
    get = Mock(
        return_value=httpx.Response(
            200,
            request=httpx.Request("GET", "https://catalog.hathitrust.org"),
            json={
                "records": {"0001": {"titles": ["Journal of Mammalogy."]}},
                "items": [
                    base | {"enumcron": "v.3, n.2 (1922)"},
                    base | {"enumcron": "v.3-4 1922-1923"},
                    base | {"enumcron": "v.31922"},
                    base | {
                        "enumcron": "v.4 (1923)",
                        "usRightsString": "Limited (search-only)",
                    },
                ],
            },
        )
    )
    monkeypatch.setattr(httpx, "get", get)
    for _ in range(2):
        assert hathitrust.get_holdings("0022-2372") == (
            hathitrust.Holding("3", "2", 1922, ["Journal of Mammalogy."], url),
        )
        hathitrust.get_holdings.cache_clear()
        url_cache.clear_memory_cache()
    get.assert_called_once()
