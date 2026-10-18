from unittest.mock import Mock

import httpx
import pytest

from taxonomy.apis import issn_registry
from taxonomy.db import url_cache

HTML = """<dl><dt>ISSN:</dt><dd data-key="issn">0394-1914</dd></dl>
<dl><dt>ISSN-L:</dt><dd>1825-5272</dd></dl>
<dl><dd data-key="title-proper">Hystrix.</dd></dl>
<dl><dt>Medium:</dt><dd data-key="medium">Print</dd></dl>
<dl><dt>Other media:</dt><dd>Online</dd></dl>"""


def test_primary_identity_and_medium() -> None:
    assert issn_registry.parse_record(HTML, "0394-1914") == issn_registry.Record(
        "0394-1914", "Hystrix.", "Print"
    )
    assert (
        issn_registry.parse_record(
            HTML.replace('data-key="medium">Print', 'data-key="medium">Online'),
            "0394-1914",
        ).medium
        == "Electronic"
    )


def test_empty_title_proper_uses_primary_key_title() -> None:
    html = HTML.replace("Hystrix.", "") + (
        '<h2 class="record__title"><span>Key title:</span><span>Hystrix</span></h2>'
    )
    assert issn_registry.parse_record(html, "0394-1914").title == "Hystrix"


@pytest.mark.parametrize("medium", ["", "Print, Online", "CD-ROM", "Unknown"])
def test_unknown_medium_is_not_guessed(medium: str) -> None:
    assert (
        issn_registry.parse_record(
            HTML.replace('data-key="medium">Print', f'data-key="medium">{medium}'),
            "0394-1914",
        ).medium
        is None
    )


@pytest.mark.parametrize(
    "html",
    [
        "<html>Please log in</html>",
        HTML.replace('data-key="issn"', 'data-key="issn-l"'),
        HTML.replace("0394-1914", "1825-5272"),
        HTML.replace('data-key="title-proper"', 'data-key="title-variant"'),
        HTML + '<dd data-key="issn">1825-5272</dd>',
    ],
)
def test_wrong_or_incomplete_record_is_rejected(html: str) -> None:
    with pytest.raises(ValueError, match="primary identity"):
        issn_registry.parse_record(html, "0394-1914")


@pytest.fixture
def requests(monkeypatch: pytest.MonkeyPatch) -> tuple[Mock, Mock]:
    monkeypatch.setattr(url_cache, "get_cached_value", Mock(return_value=None))
    write = Mock()
    monkeypatch.setattr(url_cache, "set_cached_value", write)
    monkeypatch.setattr(issn_registry._RATE_LIMITER, "wait", Mock())
    get = Mock(return_value=Mock(text=HTML))
    monkeypatch.setattr(httpx, "get", get)
    return get, write


def test_transport_validates_before_caching(requests: tuple[Mock, Mock]) -> None:
    get, write = requests
    assert issn_registry.get_record("0394-1914").medium == "Print"
    assert get.call_args.args == ("https://portal.issn.org/resource/ISSN/0394-1914",)
    write.assert_called_once_with(
        url_cache.CacheDomain.issn_registry, "0394-1914", HTML
    )


def test_bad_response_is_not_cached(requests: tuple[Mock, Mock]) -> None:
    get, write = requests
    get.return_value.text = "<html>Unavailable</html>"
    with pytest.raises(ValueError, match="primary identity"):
        issn_registry.get_record("0394-1914")
    write.assert_not_called()


def test_transport_failure_is_not_cached(requests: tuple[Mock, Mock]) -> None:
    get, write = requests
    get.side_effect = httpx.ConnectError("unavailable")
    with pytest.raises(httpx.ConnectError):
        issn_registry.get_record("0394-1914")
    write.assert_not_called()


def test_invalid_identifier_does_not_query(requests: tuple[Mock, Mock]) -> None:
    get, write = requests
    with pytest.raises(ValueError, match="Invalid ISSN"):
        issn_registry.get_record("0394-1915")
    get.assert_not_called()
    write.assert_not_called()
