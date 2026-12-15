from unittest.mock import Mock

import httpx
import pytest

from taxonomy.apis import nlmcatalog
from taxonomy.db import url_cache

RECORD = """<NLMCatalogRecord>
  <NlmUniqueID>0375373</NlmUniqueID>
  <TitleMain><Title>The Journal of heredity.</Title></TitleMain>
  <MedlineTA>J Hered</MedlineTA>
  <PublicationInfo><PublicationFirstYear>1914</PublicationFirstYear>
    <PublicationEndYear>9999</PublicationEndYear></PublicationInfo>
  <ISSN ValidYN="Y" IssnType="Print">0022-1503</ISSN>
  <ISSN ValidYN="Y" IssnType="Electronic">1465-7333</ISSN>
  <ISSN ValidYN="N" IssnType="Print">1937-2418</ISSN>
  <ISSN ValidYN="Y" IssnType="Electronic">1471-8505</ISSN>
  <ISSNLinking>1937-2418</ISSNLinking><NCBIIssnAlias>1937-2418</NCBIIssnAlias>
  <TitleRelated><Title>Wrong journal</Title><MedlineTA>Wrong Abbr</MedlineTA>
    <ISSN ValidYN="Y" IssnType="Print">1937-2418</ISSN></TitleRelated>
</NLMCatalogRecord>"""
XML = f"<NLMCatalogRecordSet>{RECORD}</NLMCatalogRecordSet>"


def test_primary_fields_only() -> None:
    (record,) = nlmcatalog.parse_records(XML)
    assert record == nlmcatalog.CatalogRecord(
        "0375373",
        "The Journal of heredity.",
        "J Hered",
        (("0022-1503", "Print"), ("1465-7333", "Electronic")),
        1914,
        9999,
    )
    without_abbreviation = XML.replace("<MedlineTA>J Hered</MedlineTA>", "")
    assert nlmcatalog.parse_records(without_abbreviation)[0].abbreviation == ""


def test_uncertain_dates_remain_unknown() -> None:
    xml = XML.replace("1914", "19uu").replace("9999", "uuuu")
    (record,) = nlmcatalog.parse_records(xml)
    assert record.first_year is None
    assert record.end_year is None


@pytest.mark.parametrize(
    "xml",
    [
        "<ERROR>unavailable</ERROR>",
        "<NLMCatalogRecordSet><ERROR>unavailable</ERROR></NLMCatalogRecordSet>",
        "<NLMCatalogRecordSet><NLMCatalogRecord/></NLMCatalogRecordSet>",
    ],
)
def test_invalid_responses_fail_closed(xml: str) -> None:
    with pytest.raises(ValueError, match="NLM Catalog"):
        nlmcatalog.parse_records(xml)


@pytest.fixture
def rate_wait(monkeypatch: pytest.MonkeyPatch) -> Mock:
    wait = Mock()
    monkeypatch.setattr(nlmcatalog._RATE_LIMITER, "wait", wait)
    return wait


@pytest.fixture
def requests(
    monkeypatch: pytest.MonkeyPatch, rate_wait: Mock
) -> tuple[Mock, Mock, Mock]:
    cache: dict[tuple[url_cache.CacheDomain, str], str] = {}
    read_cache = Mock(side_effect=lambda domain, key: cache.get((domain, key)))
    write_cache = Mock(
        side_effect=lambda domain, key, value: cache.__setitem__((domain, key), value)
    )
    monkeypatch.setattr(url_cache, "get_cached_value", read_cache)
    monkeypatch.setattr(url_cache, "set_cached_value", write_cache)
    search = Mock()
    search.json.return_value = {"esearchresult": {"count": "1", "idlist": ["375373"]}}
    get = Mock(side_effect=[search, Mock(text=XML)])
    monkeypatch.setattr(httpx, "get", get)
    return get, read_cache, write_cache


def test_transport_retains_identity_and_uses_new_cache(
    requests: tuple[Mock, Mock, Mock],
) -> None:
    get, read_cache, write_cache = requests
    assert nlmcatalog.search(issn="0022-1503")[0].abbreviation == "J Hered"
    read_cache.assert_any_call(
        url_cache.CacheDomain.pubmed_nlmcatalog_records, '"0022-1503"[ISSN]'
    )
    assert get.call_args_list[1].kwargs["params"]["id"] == "375373"
    assert write_cache.call_args.args[2] == XML


@pytest.mark.parametrize(
    "result",
    [
        {"count": "21", "idlist": ["1"]},
        {"count": "2", "idlist": ["1", "1"]},
        {"count": "0", "idlist": [], "errorlist": {"phrasesnotfound": ["example"]}},
    ],
)
def test_incomplete_search_is_not_cached_or_used(
    requests: tuple[Mock, Mock, Mock], result: dict[str, object]
) -> None:
    get, _, write_cache = requests
    response = Mock()
    response.json.return_value = {"esearchresult": result}
    get.side_effect = [response]
    with pytest.raises(ValueError, match="NLM Catalog"):
        nlmcatalog.search(title="Example")
    assert get.call_count == 1
    write_cache.assert_not_called()


def test_partial_fetch_is_not_cached(requests: tuple[Mock, Mock, Mock]) -> None:
    get, _, write_cache = requests
    response = Mock()
    response.json.return_value = {"esearchresult": {"count": "2", "idlist": ["1", "2"]}}
    get.side_effect = [response, Mock(text=XML)]
    with pytest.raises(ValueError, match="Incomplete NLM Catalog records"):
        nlmcatalog.search(title="Example")
    # The successful search survives even though the record fetch failed.
    assert (
        [call.args[0] for call in write_cache.call_args_list]
        == [url_cache.CacheDomain.pubmed_nlmcatalog_search]
    )


def test_fetches_every_candidate(requests: tuple[Mock, Mock, Mock]) -> None:
    get, _, _ = requests
    response = Mock()
    response.json.return_value = {"esearchresult": {"count": "2", "idlist": ["1", "2"]}}
    xml = (
        "<NLMCatalogRecordSet>"
        + RECORD
        + RECORD.replace("0375373", "2")
        + "</NLMCatalogRecordSet>"
    )
    get.side_effect = [response, Mock(text=xml)]
    assert len(nlmcatalog.search(title="Journal of heredity")) == 2
    assert get.call_args_list[1].kwargs["params"]["id"] == "1,2"


def test_network_failure_is_not_cached(requests: tuple[Mock, Mock, Mock]) -> None:
    get, _, write_cache = requests
    get.side_effect = httpx.ConnectError("unavailable")
    with pytest.raises(httpx.ConnectError):
        nlmcatalog.search(title="Example")
    write_cache.assert_not_called()


def search_response(count: int, start: int = 0) -> Mock:
    response = Mock()
    response.json.return_value = {
        "esearchresult": {
            "count": str(count),
            "retstart": str(start),
            "idlist": [str(i) for i in range(start + 1, min(start + 20, count) + 1)],
        }
    }
    return response


def records_response(start: int, stop: int) -> Mock:
    return Mock(
        text="<NLMCatalogRecordSet>"
        + "".join(RECORD.replace("0375373", str(i)) for i in range(start, stop))
        + "</NLMCatalogRecordSet>"
    )


@pytest.mark.parametrize("cached_xml", [XML, "<NLMCatalogRecordSet/>"])
def test_existing_complete_cache_bypasses_requests_and_sleep(
    requests: tuple[Mock, Mock, Mock], cached_xml: str, rate_wait: Mock
) -> None:
    get, read, write = requests
    write(
        url_cache.CacheDomain.pubmed_nlmcatalog_records, '"Example"[Title]', cached_xml
    )
    write.reset_mock()
    assert nlmcatalog.search(title="Example") == nlmcatalog.parse_records(cached_xml)
    read.assert_called_once_with(
        url_cache.CacheDomain.pubmed_nlmcatalog_records, '"Example"[Title]'
    )
    get.assert_not_called()
    write.assert_not_called()
    rate_wait.assert_not_called()


def test_paginates_and_reuses_complete_result(
    requests: tuple[Mock, Mock, Mock], rate_wait: Mock
) -> None:
    get, _, write = requests
    get.side_effect = [
        search_response(33),
        search_response(33, 20),
        records_response(1, 21),
        records_response(21, 34),
    ]
    records = nlmcatalog.search(title="Example")
    assert [record.nlm_id for record in records] == [str(i) for i in range(1, 34)]
    assert (
        [call.kwargs["params"]["retstart"] for call in get.call_args_list[:2]]
        == [0, 20]
    )
    assert get.call_count == 4
    assert rate_wait.call_count == 4
    assert write.call_args.args[:2] == (
        url_cache.CacheDomain.pubmed_nlmcatalog_records,
        '"Example"[Title]',
    )
    assert nlmcatalog.search(title="Example") == records
    assert get.call_count == 4
    assert rate_wait.call_count == 4


def test_retry_reuses_search_pages_and_successful_record_batches(
    requests: tuple[Mock, Mock, Mock],
) -> None:
    get, _, write = requests
    limited = httpx.Response(429, request=httpx.Request("GET", "https://example.com"))
    get.side_effect = [
        search_response(33),
        search_response(33, 20),
        records_response(1, 21),
        limited,
        records_response(21, 34),
    ]
    with pytest.raises(httpx.HTTPStatusError):
        nlmcatalog.search(title="Example")
    assert [call.args[0] for call in write.call_args_list] == [
        url_cache.CacheDomain.pubmed_nlmcatalog_search,
        url_cache.CacheDomain.pubmed_nlmcatalog_search,
        url_cache.CacheDomain.pubmed_nlmcatalog_fetch,
    ]
    assert len(nlmcatalog.search(title="Example")) == 33
    assert get.call_count == 5
    assert get.call_args.kwargs["params"]["id"] == ",".join(
        str(i) for i in range(21, 34)
    )


def test_broad_search_is_cached_without_fetching_or_inference(
    requests: tuple[Mock, Mock, Mock], rate_wait: Mock
) -> None:
    get, _, write = requests
    get.side_effect = [search_response(2000)]
    for _ in range(2):
        with pytest.raises(nlmcatalog.SearchTooBroadError, match="2000 candidates"):
            nlmcatalog.search(title="Example")
    assert get.call_count == 1
    assert rate_wait.call_count == 1
    assert (
        [call.args[0] for call in write.call_args_list]
        == [url_cache.CacheDomain.pubmed_nlmcatalog_search]
    )


@pytest.mark.parametrize(
    "problem", ["changed_count", "overlap", "short_page", "wrong_offset"]
)
def test_inconsistent_pagination_never_produces_complete_result(
    requests: tuple[Mock, Mock, Mock], problem: str
) -> None:
    get, _, write = requests
    second = search_response(33, 20)
    result = second.json.return_value["esearchresult"]
    if problem == "changed_count":
        second = search_response(34, 20)
    elif problem == "overlap":
        result["idlist"][0] = "1"
    elif problem == "short_page":
        result["idlist"].pop()
    else:
        result["retstart"] = "0"
    get.side_effect = [search_response(33), second]
    with pytest.raises(ValueError, match="NLM Catalog"):
        nlmcatalog.search(title="Example")
    assert get.call_count == 2
    assert all(
        call.args[0] is url_cache.CacheDomain.pubmed_nlmcatalog_search
        for call in write.call_args_list
    )


def test_duplicate_records_across_batches_are_rejected(
    requests: tuple[Mock, Mock, Mock],
) -> None:
    get, _, write = requests
    get.side_effect = [
        search_response(21),
        search_response(21, 20),
        records_response(1, 21),
        records_response(1, 2),
    ]
    with pytest.raises(ValueError, match="Incomplete NLM Catalog records"):
        nlmcatalog.search(title="Example")
    assert all(
        call.args[0] is not url_cache.CacheDomain.pubmed_nlmcatalog_records
        for call in write.call_args_list
    )
