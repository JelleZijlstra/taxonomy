from unittest.mock import Mock

import pytest

from taxonomy.db import models
from taxonomy.db.constants import ArticleKind, ArticleType, Rank, Status
from taxonomy.db.models.article import Article, ArticleTag
from taxonomy.db.models.base import LintConfig
from taxonomy.db.models.item_file import ItemFile

from .citation_match import article_may_contain_pages
from .lint.page_link import item_file_for_authority_link
from .name import Name, TypeTag

Setup = tuple[Name, ItemFile, Article, Mock, Mock]


@pytest.fixture
def setup(monkeypatch: pytest.MonkeyPatch) -> Setup:
    item = ItemFile.virtual(filename="volume.pdf")
    article = Article.virtual(
        name="Existing article",
        kind=ArticleKind.reference,
        type=ArticleType.JOURNAL,
        start_page="100",
        end_page="110",
        # PDF positions deliberately differ from the printed page range.
        tags=(ArticleTag.ItemFile(item, 120, 130),),
    )
    name = Name.virtual(
        root_name="example",
        status=Status.valid,
        taxon=models.Taxon.virtual(valid_name="Example", rank=Rank.species),
        page_described="105",
        type_tags=(
            TypeTag.AuthorityPageLink(
                "https://example.org/page/1", confirmed=True, page="105"
            ),
            TypeTag.AuthorityPageLink(
                "https://example.org/page/2", confirmed=True, page="106"
            ),
        ),
    )
    monkeypatch.setattr(models.item_file, "get_matching_item_files", lambda url: [item])
    monkeypatch.setattr(ItemFile, "get_articles", lambda self: [article])
    monkeypatch.setattr(Article, "get_wrapped_adt_callbacks", lambda self: {})
    burst = Mock()
    confirm = Mock(return_value=True)
    monkeypatch.setattr(ItemFile, "burst", burst)
    monkeypatch.setattr("taxonomy.getinput.yes_no", confirm)
    return name, item, article, burst, confirm


@pytest.mark.parametrize("autofix", [True, False])
def test_noninteractive_only_reports(
    setup: Setup, monkeypatch: pytest.MonkeyPatch, *, autofix: bool
) -> None:
    name, _, _, burst, confirm = setup
    get_articles = Mock(side_effect=AssertionError("interactive lookup only"))
    monkeypatch.setattr(ItemFile, "get_articles", get_articles)
    assert (
        len(
            list(
                item_file_for_authority_link(
                    name, LintConfig(autofix=autofix, interactive=False)
                )
            )
        )
        == 1
    )
    get_articles.assert_not_called()
    confirm.assert_not_called()
    burst.assert_not_called()
    assert name.original_citation is None


@pytest.mark.parametrize("accept", [True, False])
def test_matching_article_does_not_burst(setup: Setup, *, accept: bool) -> None:
    name, _, article, burst, confirm = setup
    confirm.return_value = accept
    issues = list(item_file_for_authority_link(name, LintConfig(interactive=True)))
    assert len(issues) == 1
    assert "authority page link points to existing ItemFile" in str(issues[0])
    confirm.assert_called_once()
    burst.assert_not_called()
    assert name.original_citation == (article if accept else None)


def test_no_matching_article_bursts_once(setup: Setup) -> None:
    name, _, _, burst, confirm = setup
    name.page_described = "121"
    assert (
        len(list(item_file_for_authority_link(name, LintConfig(interactive=True)))) == 1
    )
    confirm.assert_not_called()
    burst.assert_called_once()
    assert name.original_citation is None


def test_missing_name_pages_uses_link_pages(setup: Setup) -> None:
    name, _, article, burst, confirm = setup
    name.page_described = None
    assert (
        len(list(item_file_for_authority_link(name, LintConfig(interactive=True)))) == 1
    )
    confirm.assert_called_once()
    burst.assert_not_called()
    assert name.original_citation == article


def test_all_items_checked_before_bursting(
    setup: Setup, monkeypatch: pytest.MonkeyPatch
) -> None:
    name, item, article, burst, confirm = setup
    other_item = ItemFile.virtual(filename="other.pdf")
    other_article = Article.virtual(
        name="Other article", start_page="101", end_page="108"
    )
    monkeypatch.setattr(
        models.item_file, "get_matching_item_files", lambda url: [other_item, item]
    )
    monkeypatch.setattr(
        ItemFile,
        "get_articles",
        lambda self: [] if self == other_item else [article, other_article],
    )
    confirm.side_effect = [False, True]
    assert (
        len(list(item_file_for_authority_link(name, LintConfig(interactive=True)))) == 2
    )
    assert confirm.call_count == 2
    burst.assert_not_called()
    assert name.original_citation == other_article


def test_existing_citation_skips_lint(setup: Setup) -> None:
    name, _, article, burst, confirm = setup
    name.original_citation = article
    assert not list(item_file_for_authority_link(name, LintConfig(interactive=True)))
    burst.assert_not_called()
    confirm.assert_not_called()


@pytest.mark.parametrize(
    ("start", "end", "pages", "expected"),
    [
        ("100", "110", "100-110", True),
        ("100", "110", "105, 111", False),
        ("100", "110", "105, pl. ii", True),
        ("100", "110", "pl. ii", False),
        ("iv", "ix", "v, vi", True),
        ("iv", "ix", "5", False),
        (None, None, "105", False),
    ],
)
def test_printed_page_matching(
    start: str | None, end: str | None, pages: str, *, expected: bool
) -> None:
    article = Article.virtual(start_page=start, end_page=end)
    assert article_may_contain_pages(article, pages) is expected
