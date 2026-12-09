import pytest

from taxonomy import urlparse

from .page import check_page_link

PDF_URL = "https://www.nature.com/articles/s42003-026-11187-8_reference.pdf"
DOI_WARNING = "URL should be replaced with a DOI"


@pytest.mark.parametrize("fragment", ["#page=6", "#zoom=125&page=6"])
def test_pdf_page_link_preserves_its_locator(fragment: str) -> None:
    url = PDF_URL + fragment
    link = check_page_link(url, "6", "6")

    with pytest.raises(StopIteration) as exc_info:
        next(link)
    assert exc_info.value.value == url
    assert list(urlparse.parse_url(url).lint()) == [DOI_WARNING]


@pytest.mark.parametrize(
    "url",
    [
        PDF_URL,
        PDF_URL + "#page=0",
        PDF_URL + "#page=invalid",
        "https://www.nature.com/articles/s42003-026-11187-8#page=6",
    ],
)
def test_link_without_pdf_page_locator_still_suggests_doi(url: str) -> None:
    assert list(check_page_link(url, "6", "6")) == [f"page link {url}: {DOI_WARNING}"]


def test_pdf_page_link_checks_printed_page() -> None:
    url = PDF_URL + "#page=6"
    expected = (
        f"authority page link {url} for page '9'"
        " does not match any pages in page_described (['8'])"
    )
    assert list(check_page_link(url, "9", "8")) == [expected]
