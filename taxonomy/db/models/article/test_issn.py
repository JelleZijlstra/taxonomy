from unittest.mock import Mock

import pytest

from taxonomy import getinput
from taxonomy.db.constants import ArticleType, DateSource
from taxonomy.db.issn import ISSNKind, ISSNSource
from taxonomy.db.models.article import Article, ArticleTag, api_data, jstor_db, lint
from taxonomy.db.models.base import LintConfig
from taxonomy.db.models.citation_group import CitationGroup
from taxonomy.db.models.citation_group import CitationGroupTag as T
from taxonomy.db.models.lint_types import LintIssue


@pytest.fixture(autouse=True)
def prevent_saves(monkeypatch: pytest.MonkeyPatch) -> None:
    def save(obj: Article | CitationGroup) -> None:
        assert obj.is_virtual

    monkeypatch.setattr(Article, "save", save)
    monkeypatch.setattr(CitationGroup, "save", save)


def article(*tags: T) -> Article:
    cg = CitationGroup.virtual(
        name="Journal of Heredity", type=ArticleType.JOURNAL, tags=tags
    )
    return Article.virtual(
        name="Example paper",
        type=ArticleType.JOURNAL,
        citation_group=cg,
        doi="10.1234/example",
        tags=(ArticleTag.JSTOR("12345"),),
    )


def test_crossref_dry_run_does_not_mutate_and_autofix_is_idempotent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    art = article()
    monkeypatch.setattr(
        lint,
        "get_issns",
        Mock(
            return_value=(
                "The Journal of Heredity.",
                [(ISSNKind.print, "00221503"), (ISSNKind.electronic, "1465-7333")],
            )
        ),
    )
    cg = art.citation_group
    assert cg is not None
    assert len(list(lint.infer_issn(art, LintConfig(autofix=False)))) == 2
    assert cg.tags == ()
    assert list(lint.infer_issn(art, LintConfig(autofix=True))) == []
    assert set(cg.tags) == {T.ISSN("0022-1503"), T.ISSNOnline("1465-7333")}
    assert list(lint.infer_issn(art, LintConfig(autofix=True))) == []


@pytest.mark.parametrize(
    ("pairs", "message"),
    [
        ([(ISSNKind.other, "1465-7333")], "unknown medium"),
        ([(ISSNKind.electronic, "1471-8505")], "invalid ISSN"),
        (
            [(ISSNKind.print, "1465-7333"), (ISSNKind.electronic, "1465-7333")],
            "conflicting media",
        ),
    ],
)
def test_bad_metadata_never_adds_tags(
    monkeypatch: pytest.MonkeyPatch, pairs: list[tuple[ISSNKind, str]], message: str
) -> None:
    art = article()
    monkeypatch.setattr(
        lint, "get_issns", Mock(return_value=("Journal of Heredity", pairs))
    )
    (issue,) = lint.infer_issn(art, LintConfig(autofix=True))
    assert message in str(issue)
    assert art.citation_group is not None and art.citation_group.tags == ()


def test_untyped_duplicate_does_not_override_explicit_medium(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    art = article()
    monkeypatch.setattr(
        api_data,
        "get_doi_json",
        Mock(
            return_value={
                "message": {
                    "container-title": ["Journal of Heredity"],
                    "ISSN": ["14657333"],
                    "issn-type": [{"type": "electronic", "value": "1465-7333"}],
                }
            }
        ),
    )
    (issue,) = lint.infer_issn.linter(art, LintConfig())
    assert isinstance(issue, LintIssue) and issue.fix is not None
    issue.fix.apply()
    assert art.citation_group is not None and art.citation_group.tags == (
        T.ISSNOnline("1465-7333"),
    )


@pytest.mark.parametrize("tags", [(), (T.ISSN("0022-1503"),)])
def test_wrong_journal_stays_blocked_even_interactively(
    monkeypatch: pytest.MonkeyPatch, tags: tuple[T, ...]
) -> None:
    art = article(*tags)
    monkeypatch.setattr(
        lint,
        "get_issns",
        Mock(return_value=("Other journal", [(ISSNKind.print, "1937-2418")])),
    )
    prompt = Mock(
        side_effect=AssertionError("Should not offer to bypass identity checks")
    )
    monkeypatch.setattr(getinput, "yes_no", prompt)
    (issue,) = lint.infer_issn.linter(art, LintConfig(interactive=True))
    assert "does not match" in str(issue)
    assert art.citation_group is not None and art.citation_group.tags == tags


@pytest.mark.parametrize(
    ("tag", "message"),
    [
        (T.ISSN("1465-7333"), "opposite medium"),
        (T.ISSNOnline("1937-2418"), "differs from"),
    ],
)
def test_existing_identifiers_disagree_without_automatic_replacement(
    monkeypatch: pytest.MonkeyPatch, tag: T, message: str
) -> None:
    art = article(tag)
    monkeypatch.setattr(
        lint,
        "get_issns",
        Mock(
            return_value=("Journal of Heredity", [(ISSNKind.electronic, "1465-7333")])
        ),
    )
    (issue,) = lint.infer_issn(art, LintConfig(autofix=True))
    assert message in str(issue)
    assert art.citation_group is not None and art.citation_group.tags == (tag,)


def test_missing_doi_data_does_not_edit_article(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(lint, "get_issns", Mock(return_value=None))
    monkeypatch.setattr(
        Article,
        "maybe_remove_corrupt_doi",
        Mock(side_effect=AssertionError("unexpected DOI editing")),
    )
    art = article()
    assert list(lint.infer_issn.linter(art, LintConfig())) == []
    assert art.doi == "10.1234/example"


@pytest.mark.parametrize(
    ("journal", "content_type", "cg_type"),
    [
        ("Other journal", "article", ArticleType.JOURNAL),
        ("", "article", ArticleType.JOURNAL),
        ("Journal of Heredity", "book", ArticleType.JOURNAL),
        ("Journal of Heredity", "article", ArticleType.BOOK),
    ],
)
def test_jstor_checks_title_and_kind_before_adding_issns(
    monkeypatch: pytest.MonkeyPatch,
    journal: str,
    content_type: str,
    cg_type: ArticleType,
) -> None:
    art = article()
    assert art.citation_group is not None
    art.citation_group.type = cg_type
    art.volume = "1"
    monkeypatch.setattr(
        jstor_db,
        "get_by_ithaka_doi",
        Mock(
            return_value={
                "is_part_of": journal,
                "content_type": content_type,
                "identifiers_print_issn": "0022-1503",
                "issue_volume": "2",
            }
        ),
    )
    issues = list(lint.verify_jstor(art, LintConfig(autofix=True)))
    assert any("volume" in str(issue) for issue in issues)
    assert art.citation_group.tags == ()


def test_jstor_valid_title_adds_only_valid_typed_issns(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    art = article()
    monkeypatch.setattr(
        jstor_db,
        "get_by_ithaka_doi",
        Mock(
            return_value={
                "is_part_of": "Journal of Heredity",
                "content_type": "article",
                "identifiers_print_issn": "0022-1503",
                "identifiers_online_issn": "1471-8505",
            }
        ),
    )
    issues = list(lint.verify_jstor(art, LintConfig(autofix=True)))
    assert len(issues) == 1 and "invalid ISSN" in str(issues[0])
    assert art.citation_group is not None and art.citation_group.tags == (
        T.ISSN("0022-1503"),
    )


def test_jstor_scoped_title_ignore_allows_independent_metadata_fixes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    art = article()
    art.title = "Printed title"
    ignore = ArticleTag.IgnoreLint(
        "verify_jstor:title", comment="printed title checked"
    )
    art.add_tag(ignore)
    monkeypatch.setattr(
        jstor_db,
        "get_by_ithaka_doi",
        Mock(
            return_value={
                "title": "Index title",
                "is_part_of": "Journal of Heredity",
                "content_type": "article",
                "identifiers_print_issn": "0022-1503",
                "published_date": "1990-02-12",
            }
        ),
    )

    assert (
        list(lint.verify_jstor(art, LintConfig(autofix=True, interactive=False))) == []
    )
    assert ignore in art.tags
    assert ArticleTag.PublicationDate(DateSource.jstor, "1990-02-12") in art.tags
    assert art.citation_group is not None
    assert art.citation_group.tags == (T.ISSN("0022-1503"),)


def test_network_gating(monkeypatch: pytest.MonkeyPatch) -> None:
    fetch = Mock(side_effect=AssertionError("offline"))
    monkeypatch.setattr(lint, "get_issns", fetch)
    assert (
        list(lint.infer_issn(article(), LintConfig(available_resources=frozenset())))
        == []
    )
    fetch.assert_not_called()


def test_untyped_existing_issn_needs_no_change(monkeypatch: pytest.MonkeyPatch) -> None:
    art = article(T.ISSNOnline("1465-7333"))
    monkeypatch.setattr(
        lint,
        "get_issns",
        Mock(return_value=("Journal of Heredity", [(ISSNKind.other, "1465-7333")])),
    )
    assert list(lint.infer_issn(art, LintConfig(autofix=True))) == []
    assert art.citation_group is not None
    assert art.citation_group.tags == (T.ISSNOnline("1465-7333"),)


def test_crossref_exception_leaves_other_assertions_visible(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    art = article(
        T.ISSN("0022-1503"),
        T.ISSNOnline("1465-7333"),
        T.IgnoreArticleISSN(
            ISSNSource.crossref,
            "Journal of Heredity",
            "1465-7333",
            ISSNKind.print,
            "ISSN record confirms electronic medium.",
        ),
    )
    provider = Mock(
        return_value=(
            "journal of  heredity",
            [(ISSNKind.print, "14657333"), (ISSNKind.electronic, "1465-7333")],
        )
    )
    monkeypatch.setattr(lint, "get_issns", provider)
    assert list(lint.infer_issn.linter(art, LintConfig())) == []
    provider.return_value[1].append((ISSNKind.print, "1937-2418"))
    (issue,) = lint.infer_issn.linter(art, LintConfig())
    assert "1937-2418" in str(issue)
    provider.return_value = ("Other journal", [(ISSNKind.print, "1465-7333")])
    (issue,) = lint.infer_issn.linter(art, LintConfig())
    assert "does not match" in str(issue)


def test_crossref_exception_for_historical_title_keeps_identity_check(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    art = article(
        T.IgnoreArticleISSN(
            ISSNSource.crossref,
            "Successor journal",
            "1465-7333",
            ISSNKind.electronic,
            "The registry assigns the ISSN to the successor title.",
        )
    )
    provider = Mock(
        return_value=("Successor journal", [(ISSNKind.electronic, "1465-7333")])
    )
    monkeypatch.setattr(lint, "get_issns", provider)
    assert list(lint.infer_issn.linter(art, LintConfig())) == []
    provider.return_value[1].append((ISSNKind.print, "1465-7333"))
    (issue,) = lint.infer_issn.linter(art, LintConfig(autofix=True))
    assert "does not match" in str(issue)


def test_jstor_exception_does_not_hide_volume_warning(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    art = article(T.ISSNOnline("1465-7333"))
    cg = art.citation_group
    assert cg is not None
    art.volume = "1"
    monkeypatch.setattr(
        jstor_db,
        "get_by_ithaka_doi",
        Mock(
            return_value={
                "is_part_of": "Journal of Heredity",
                "content_type": "article",
                "identifiers_print_issn": "1465-7333",
                "issue_volume": "2",
            }
        ),
    )
    for source, count in [(ISSNSource.crossref, 2), (ISSNSource.jstor, 1)]:
        cg.tags = (
            T.ISSNOnline("1465-7333"),
            T.IgnoreArticleISSN(
                source,
                "Journal of Heredity",
                "1465-7333",
                ISSNKind.print,
                "The registry assigns this identifier to the online edition.",
            ),
        )
        issues = list(lint.verify_jstor.linter(art, LintConfig()))
        assert len(issues) == count
        assert "JSTOR volume" in str(issues[0])


def test_crossref_decodes_escaped_container_title(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        api_data,
        "get_doi_json",
        Mock(return_value={"message": {"container-title": ["Curtis&apos;s Magazine"]}}),
    )
    assert lint.get_issns("10.1234/example") == ("Curtis's Magazine", [])


def test_issn_exception_still_matches_after_citation_group_cleanup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    title = "Zeitschrift für Induktive Abstammungs- und Vererbungslehre"
    art = article(
        T.ISSN("0372-901X"),
        T.IgnoreArticleISSN(
            ISSNSource.crossref,
            title,
            "1617-4615",
            ISSNKind.print,
            "The ISSN is registered to the successor title.",
        ),
    )
    cg = art.citation_group
    assert cg is not None
    cg.name = title.replace("- ", "-\\ ")
    # General field lint runs on CitationGroups after recommendations are applied.
    list(cg.general_lint(LintConfig(autofix=True, available_resources=frozenset())))
    [exception] = cg.get_tags(cg.tags, T.IgnoreArticleISSN)
    assert exception.title == cg.name
    monkeypatch.setattr(
        lint, "get_issns", Mock(return_value=(title, [(ISSNKind.print, "1617-4615")]))
    )
    assert list(lint.infer_issn.linter(art, LintConfig())) == []
