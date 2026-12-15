from collections.abc import Callable, Iterable
from types import SimpleNamespace
from typing import cast
from unittest.mock import Mock

import pytest

from taxonomy.apis import zoobank
from taxonomy.applicator import generic, library_merge
from taxonomy.db.constants import ArticleKind, ArticleType
from taxonomy.db.models.article import (
    Article,
    ArticleComment,
    ArticleTag,
    PresenceStatus,
    api_data,
)
from taxonomy.db.models.article import lint as article_lint
from taxonomy.db.models.base import LintConfig, LintResource
from taxonomy.db.models.citation_group import CitationGroup
from taxonomy.db.models.lint_types import LintIssue, LintResult
from taxonomy.db.models.name import TypeTag


def _get_tags(tags: tuple[object, ...], tag_cls: type[object]) -> Iterable[object]:
    return (tag for tag in tags if isinstance(tag, tag_cls))


def test_clear_zoobank_caches_is_adt_callback() -> None:
    article = object.__new__(Article)

    callbacks = article.get_adt_callbacks()

    assert callbacks["clear_zoobank_caches"] == article.clear_zoobank_caches


@pytest.mark.parametrize("confirm", [False, True])
def test_consolidate_copy_callback(
    monkeypatch: pytest.MonkeyPatch, *, confirm: bool
) -> None:
    preferred = Article.virtual(name="Final.pdf", kind=ArticleKind.reference)
    preferred._clirm_virtual_values["id"] = 2
    copy = Article.virtual(
        name="Proof.pdf", kind=ArticleKind.alternative_version, parent=preferred
    )
    copy._clirm_virtual_values["id"] = 1
    guard: dict[str, object] = {"source": {}, "target": {}, "references": {}}
    snapshot = Mock(return_value=guard)
    consolidate = Mock()
    monkeypatch.setattr(library_merge, "snapshot", snapshot)
    monkeypatch.setattr(library_merge, "consolidate_copy", consolidate)
    monkeypatch.setattr("taxonomy.getinput.yes_no", lambda *_, **__: confirm)

    callbacks = copy.get_adt_callbacks()
    assert "make_alternative_version" not in callbacks
    callbacks["consolidate_copy"]()

    snapshot.assert_called_once_with(copy, preferred)
    if confirm:
        row, source, target = consolidate.call_args.args
        assert row.action == generic.CONSOLIDATE_ARTICLE_COPY
        assert row.match == guard
        assert (source, target) == (copy, preferred)
    else:
        consolidate.assert_not_called()


def test_article_comment_page_title_does_not_expose_filename() -> None:
    comment = SimpleNamespace(
        article=SimpleNamespace(get_page_title=lambda: "Allen (1914)")
    )

    assert ArticleComment.get_page_title(comment) == "Comment on Allen (1914)"  # type: ignore[arg-type]


def test_concise_author_year_abbreviates_long_author_lists() -> None:
    authors = [
        SimpleNamespace(taxonomic_authority=lambda name=name: name)
        for name in ("Sánchez-Vendizú", "Parada", "Teta")
    ]
    article = SimpleNamespace(
        get_authors=lambda: authors, valid_numeric_year=lambda: 2026, year="2026"
    )

    assert Article.concise_author_year(article) == ("Sánchez-Vendizú et al.", "2026")  # type: ignore[arg-type]


def test_title_lint_merges_adjacent_italics() -> None:
    article = cast(
        Article,
        SimpleNamespace(
            title="The status of _Nycticebus coucang_ _brachycephalus_ Sody"
        ),
    )

    issues = list(
        article_lint.check_title.linter(
            article, LintConfig(autofix=True, interactive=False)
        )
    )
    assert len(issues) == 1
    assert isinstance(issues[0], LintIssue)
    assert issues[0].fix is not None
    issues[0].fix.apply()
    assert article.title == "The status of _Nycticebus coucang brachycephalus_ Sody"


def test_journal_specific_cleanup_uses_noninteractive_citation_group_lookup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    source = SimpleNamespace(
        name="Journal of Natural History Series 3",
        type=ArticleType.BOOK,
        tags=(),
        get_tag=lambda tag_cls: None,
        is_year_in_range=lambda year: None,
    )
    target = object()
    article = cast(
        Article,
        SimpleNamespace(
            citation_group=source,
            series=None,
            volume=None,
            issue=None,
            numeric_year=lambda: 1900,
        ),
    )
    lookup = Mock(return_value=target)
    monkeypatch.setattr(CitationGroup, "select_one", lookup)

    issues = list(article_lint.journal_specific_cleanup.linter(article, LintConfig()))

    assert len(issues) == 1
    issue = issues[0]
    assert isinstance(issue, LintIssue)
    assert issue.fix is not None
    assert issue.fix.apply() is True
    assert article.series == "3"
    assert article.citation_group is target
    lookup.assert_called_once_with(name="Annals and Magazine of Natural History")


def test_specify_authors_runs_only_in_interactive_mode() -> None:
    specify = Mock()
    article = cast(
        Article,
        SimpleNamespace(
            type=ArticleType.JOURNAL,
            has_tag=lambda _tag: False,
            has_initials_only_authors=lambda: True,
            specify_authors=specify,
        ),
    )

    assert list(
        article_lint.specify_authors.linter(
            article, LintConfig(autofix=True, interactive=False)
        )
    ) == ["has initials-only authors"]
    specify.assert_not_called()

    assert list(
        article_lint.specify_authors.linter(
            article, LintConfig(autofix=False, interactive=True)
        )
    ) == ["has initials-only authors"]
    specify.assert_called_once_with()


def test_clear_zoobank_caches_clears_article_lsids(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clear_cache = Mock()
    monkeypatch.setattr(zoobank, "clear_zoobank_publication_cache", clear_cache)
    article = cast(
        Article,
        SimpleNamespace(
            tags=(
                ArticleTag.LSID(
                    "FC07ACBE-03F7-414A-BB64-1BB0711766BF", PresenceStatus.present
                ),
                ArticleTag.AlternativeURL("https://doi.org/10.5252/g2016n3a3"),
            ),
            get_tags=_get_tags,
        ),
    )

    Article.clear_zoobank_caches(article)

    clear_cache.assert_called_once_with("FC07ACBE-03F7-414A-BB64-1BB0711766BF")


def test_data_from_zoobank_skips_unavailable_service(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        zoobank,
        "get_zoobank_data_for_article",
        Mock(side_effect=zoobank.ZooBankUnavailableError("unavailable")),
    )
    article = cast(
        Article,
        SimpleNamespace(
            kind=ArticleKind.electronic,
            tags=(
                ArticleTag.LSID(
                    "FC07ACBE-03F7-414A-BB64-1BB0711766BF", PresenceStatus.present
                ),
            ),
            get_tags=_get_tags,
        ),
    )

    assert (
        list(
            article_lint.data_from_zoobank(
                article,
                LintConfig(
                    autofix=False,
                    interactive=False,
                    available_resources=frozenset({LintResource.NETWORK}),
                ),
            )
        )
        == []
    )


def test_infer_lsid_silently_skips_unavailable_service(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    lsid = "C19C1251-0557-473B-A59D-E10F8F4BAA32"
    monkeypatch.setattr(
        article_lint,
        "get_zoobank_data_for_act",
        Mock(side_effect=zoobank.ZooBankNotFoundError("not found")),
    )
    name = SimpleNamespace(type_tags=(TypeTag.LSID(lsid),), get_tags=_get_tags)
    article = cast(
        Article,
        SimpleNamespace(
            title=None,
            tags=(),
            numeric_year=Mock(return_value=2021),
            get_tags=_get_tags,
            get_new_names=Mock(return_value=[name]),
            get_all_pdf_pages=Mock(return_value=[lsid]),
        ),
    )

    assert (
        list(
            article_lint.infer_lsid_from_names.linter(
                article, LintConfig(autofix=False, interactive=False)
            )
        )
        == []
    )
    assert capsys.readouterr().out == ""


def test_infer_lsid_from_pdf_self_identification() -> None:
    lsid = "AABBCCDD-1234-4ABC-9DEF-0123456789AB"
    article = cast(
        Article,
        SimpleNamespace(
            title="A revision of the exceptionally distinctive genus Example",
            tags=(),
            numeric_year=Mock(return_value=2021),
            get_tags=_get_tags,
            get_all_pdf_pages=Mock(
                return_value=[
                    (
                        "The LSID for this publication is: "
                        f"urn:lsid:zoobank.org:pub:{lsid}"
                    )
                ]
            ),
        ),
    )

    issues = list(
        article_lint.infer_lsid_from_names.linter(
            article, LintConfig(autofix=False, interactive=False)
        )
    )

    assert len(issues) == 1
    issue = issues[0]
    assert isinstance(issue, LintIssue)
    assert "PDF-identified LSID" in issue.message
    assert issue.fix is not None


def test_pdf_lsid_conflict_with_existing_lsid_is_not_autofixed() -> None:
    printed_lsid = "AABBCCDD-1234-4ABC-9DEF-0123456789AB"
    existing_lsid = "11223344-5678-4ABC-9DEF-0123456789AB"
    article = cast(
        Article,
        SimpleNamespace(
            title="A revision of the exceptionally distinctive genus Example",
            tags=(ArticleTag.LSID(existing_lsid, PresenceStatus.absent),),
            numeric_year=Mock(return_value=2021),
            get_tags=_get_tags,
            get_all_pdf_pages=Mock(
                return_value=[
                    (
                        "The LSID for this publication is: "
                        f"urn:lsid:zoobank.org:pub:{printed_lsid}"
                    )
                ]
            ),
        ),
    )

    issues = list(
        article_lint.infer_lsid_from_names.linter(
            article, LintConfig(autofix=False, interactive=False)
        )
    )

    assert issues == [
        (
            f"PDF-identified LSID {printed_lsid} conflicts with existing LSID(s): "
            f"{existing_lsid} (absent)"
        )
    ]
    assert article.tags == (ArticleTag.LSID(existing_lsid, PresenceStatus.absent),)


def test_pdf_lsid_marks_same_inferred_lsid_as_present() -> None:
    lsid = "AABBCCDD-1234-4ABC-9DEF-0123456789AB"
    article = cast(
        Article,
        SimpleNamespace(
            title="A revision of the exceptionally distinctive genus Example",
            tags=(ArticleTag.LSID(lsid, PresenceStatus.inferred),),
            numeric_year=Mock(return_value=2021),
            get_tags=_get_tags,
            get_all_pdf_pages=Mock(
                return_value=[
                    (
                        "The LSID for this publication is: "
                        f"urn:lsid:zoobank.org:pub:{lsid}"
                    )
                ]
            ),
        ),
    )

    issues = list(
        article_lint.infer_lsid_from_names.linter(
            article, LintConfig(autofix=False, interactive=False)
        )
    )

    assert len(issues) == 1
    issue = issues[0]
    assert isinstance(issue, LintIssue)
    assert issue.fix is not None
    issue.fix.apply()
    assert article.tags == (ArticleTag.LSID(lsid, PresenceStatus.present),)


def test_infer_lsid_does_not_read_pdf_when_present() -> None:
    get_all_pdf_pages = Mock()
    article = cast(
        Article,
        SimpleNamespace(
            tags=(
                ArticleTag.LSID(
                    "AABBCCDD-1234-4ABC-9DEF-0123456789AB", PresenceStatus.present
                ),
            ),
            numeric_year=Mock(return_value=2021),
            get_tags=_get_tags,
            get_all_pdf_pages=get_all_pdf_pages,
        ),
    )

    assert (
        list(
            article_lint.infer_lsid_from_names.linter(
                article, LintConfig(autofix=False, interactive=False)
            )
        )
        == []
    )
    get_all_pdf_pages.assert_not_called()


@pytest.mark.parametrize(
    ("linter", "expand", "tag", "source"),
    [
        (article_lint.data_from_pmc.linter, "expand_pmc_json", ArticleTag.PMC, "PMC"),
        (
            article_lint.data_from_pubmed.linter,
            "expand_pubmed_json",
            ArticleTag.PMID,
            "PubMed",
        ),
    ],
)
def test_identifier_data_stops_at_doi_mismatch(
    monkeypatch: pytest.MonkeyPatch,
    linter: Callable[[Article, LintConfig], Iterable[LintResult]],
    expand: str,
    tag: type[object],
    source: str,
) -> None:
    monkeypatch.setattr(
        api_data,
        expand,
        Mock(
            return_value={
                "doi": "10.1093/jmammal/gyy181",
                "title": (
                    "Erratum: Gray wolf mortality patterns in Wisconsin from 1979 to 2012."
                ),
                "tags": [ArticleTag.PMID("30837778")],
            }
        ),
    )
    article = cast(
        Article,
        SimpleNamespace(
            doi="10.1093/jmammal/gyv133",
            kind=ArticleKind.electronic,
            get_identifier=lambda tag_cls: "PMC6394112" if tag_cls is tag else None,
        ),
    )

    assert list(linter(article, LintConfig())) == [
        LintIssue(
            f"DOI mismatch: 10.1093/jmammal/gyy181 ({source}) vs. "
            "10.1093/jmammal/gyv133 (article)",
            subcode="doi",
        )
    ]


def test_pmc_inference_does_not_fall_back_from_doi(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    idconv = Mock(return_value=None)
    europe_pmc_doi = Mock(return_value=None)
    metadata = Mock(return_value="PMC6394112")
    monkeypatch.setattr(api_data, "get_pmcid_from_idconv", idconv)
    monkeypatch.setattr(api_data, "get_pmcid_from_doi_via_europe_pmc", europe_pmc_doi)
    monkeypatch.setattr(api_data, "get_pmcid_from_metadata", metadata)
    article = cast(
        Article,
        SimpleNamespace(
            id=26_476,
            title="Erratum",
            year="2015-09-29",
            doi="10.1093/jmammal/gyv133",
            kind=ArticleKind.electronic,
            type=ArticleType.JOURNAL,
            citation_group=SimpleNamespace(
                name="Journal of Mammalogy",
                may_have_article_identifier=Mock(return_value=True),
            ),
            get_identifier=lambda tag_cls: (
                "30837778" if tag_cls is ArticleTag.PMID else None
            ),
            numeric_year=lambda: 2015,
        ),
    )

    assert list(article_lint.infer_pmc.linter(article, LintConfig())) == []
    idconv.assert_called_once_with("10.1093/jmammal/gyv133")
    europe_pmc_doi.assert_called_once_with("10.1093/jmammal/gyv133")
    metadata.assert_not_called()
