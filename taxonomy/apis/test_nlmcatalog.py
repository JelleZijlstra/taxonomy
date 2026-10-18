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
def requests(monkeypatch: pytest.MonkeyPatch) -> tuple[Mock, Mock, Mock]:
    read_cache = Mock(return_value=None)
    write_cache = Mock()
    monkeypatch.setattr(url_cache, "get_cached_value", read_cache)
    monkeypatch.setattr(url_cache, "set_cached_value", write_cache)
    monkeypatch.setattr(nlmcatalog._RATE_LIMITER, "wait", Mock())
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
    read_cache.assert_called_once_with(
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
    write_cache.assert_not_called()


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
