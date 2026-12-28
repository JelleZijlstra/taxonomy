from pathlib import Path
from types import SimpleNamespace
from typing import cast
from unittest.mock import Mock

import pytest

from taxonomy import config
from taxonomy.apis import orcid, zoobank
from taxonomy.db import models
from taxonomy.db.constants import (
    ArticleKind,
    ArticleType,
    Calendar,
    DateSource,
    NamingConvention,
    PersonType,
)
from taxonomy.db.models.article import (
    Article,
    ArticleTag,
    PresenceStatus,
    api_data,
    lint,
)
from taxonomy.db.models.article.publication_date import PublicationDateEvidence
from taxonomy.db.models.base import LintConfig, LintResource
from taxonomy.db.models.lint_types import LintIssue
from taxonomy.db.models.person import AuthorTag, Person, VirtualPerson
from taxonomy.library.references import DownloadPolicy, document_download_policy

RESEARCHGATE_COVER = (
    "See discussions, stats, and author proﬁles for this publication at:\n"
    "http://www.researchgate.net/publication/235806050\n\n"
    "Paleogene sea snakes from the Eastern part of Tethys"
)


def test_researchgate_alternative_url(monkeypatch: pytest.MonkeyPatch) -> None:
    primary = "https://example.org/paper"
    other = ArticleTag.AlternativeURL("https://example.org/preprint")
    art = Article.virtual(
        name="Sea snakes.pdf", url=primary, doi="10.1234/test", tags=(other,)
    )
    monkeypatch.setattr(lint, "_researchgate_cover_id", lambda art: "235806050")
    cfg = LintConfig(autofix=False, interactive=False)
    (issue,) = lint.infer_researchgate_url.linter(art, cfg)
    assert isinstance(issue, LintIssue) and issue.fix is not None
    assert art.tags == (other,)
    assert issue.fix.apply()
    assert set(art.tags) == {
        other,
        ArticleTag.AlternativeURL("https://www.researchgate.net/publication/235806050"),
    }
    assert art.url == primary and art.doi == "10.1234/test"
    assert not list(lint.infer_researchgate_url.linter(art, cfg))


@pytest.mark.parametrize("primary", [True, False])
def test_researchgate_existing_link(
    monkeypatch: pytest.MonkeyPatch, *, primary: bool
) -> None:
    url = "http://researchgate.net/publication/235806050_Paleogene_sea_snakes"
    art = Article.virtual(
        name="Sea snakes.pdf",
        url=url if primary else None,
        tags=() if primary else (ArticleTag.AlternativeURL(url),),
    )
    monkeypatch.setattr(lint, "_researchgate_cover_id", lambda art: "235806050")
    assert not list(lint.infer_researchgate_url.linter(art, LintConfig()))


@pytest.mark.parametrize(
    ("article_id", "publication_id"),
    [(62605, "273408187"), (32503, "286585088"), (31791, "286956534")],
)
def test_researchgate_wrong_cover(article_id: int, publication_id: str) -> None:
    cover = RESEARCHGATE_COVER.replace("235806050", publication_id)
    assert lint._researchgate_id(cover, article_id) is None
    assert lint._researchgate_id(cover, 42) == publication_id
    assert lint._researchgate_id(RESEARCHGATE_COVER, article_id) == "235806050"


def test_researchgate_cover_cache(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        config, "get_options", lambda: SimpleNamespace(pdf_text_path=tmp_path)
    )
    origin = Mock(spec=Article, id=42)
    origin.get_pdf_reference.return_value.cache_key.return_value = "current"
    art = Mock(
        spec=Article,
        is_virtual=True,
        virtual_origin=origin,
        title="Paleogene sea snakes from the Eastern part of Tethys",
    )
    path = tmp_path / "42.txt"
    path.write_text("References\n" + RESEARCHGATE_COVER)
    assert lint._researchgate_cover_id(art) is None
    path.write_text("First page\f" + RESEARCHGATE_COVER)
    assert lint._researchgate_cover_id(art) is None
    path.write_text(RESEARCHGATE_COVER)
    assert lint._researchgate_cover_id(art) == "235806050"
    art.title = "Unrelated title"
    path.with_suffix(".source.json").write_text("current")
    assert lint._researchgate_cover_id(art) == "235806050"
    origin.getpdfcontent.assert_not_called()

    def local_cover() -> str:
        assert document_download_policy.get() is DownloadPolicy.LOCAL_ONLY
        return RESEARCHGATE_COVER.replace("235806050", "123456789")

    origin.getpdfcontent.side_effect = local_cover
    with document_download_policy.set(DownloadPolicy.ALLOW):
        path.with_suffix(".source.json").write_text("stale")
        assert lint._researchgate_cover_id(art) == "123456789"
        path.with_suffix(".source.json").unlink()
        assert lint._researchgate_cover_id(art) == "123456789"
        path.unlink()
        assert lint._researchgate_cover_id(art) == "123456789"
        assert document_download_policy.get() is DownloadPolicy.ALLOW


def test_researchgate_legacy_heading() -> None:
    title = (
        "New specimens of fossil rodents from the western mountains of North America"
    )
    full_title = title + " with descriptions of three new species"
    art = Article.virtual(title=full_title)
    author = Person.virtual(family_name="Santos")
    art.author_tags = (AuthorTag.Author(author),)
    details = "\nArticle · May 1996\n2 authors, including:\nMaria Santos\n"
    match = lint._researchgate_legacy_match

    assert match(art, title + "…" + details, "")
    assert not match(art, title + details, "")
    assert match(art, title + details, full_title)
    assert not match(art, title + "…" + details.replace("Santos", "Jones"), "")
    assert not match(art, "New specimens..." + details, "")
    # A mismatched upload can have the correct author and even the correct
    # article text following a cover belonging to an entirely different paper.
    assert not match(art, "New data on marine reptiles" + details, full_title)
    assert not match(art, "Some corrections to " + full_title + details, "")
    assert not match(art, "Another work" + details + full_title, "")


def test_researchgate_legacy_typo_and_installment() -> None:
    title = "The fossil mammals of the lower Miocene of southern Africa, part II"
    art = Article.virtual(title=title)
    art.author_tags = (AuthorTag.Author(Person.virtual(family_name="Smith")),)
    details = "\nArticle in Journal of Mammals\n1 author:\nA. Smith\n"
    match = lint._researchgate_legacy_match
    assert match(art, title.replace("mammals", "mamals") + details, "")
    assert not match(art, title.replace("II", "III") + details, "")
    assert not match(art, title.replace("II", "I") + details, "")
    art.title = title.replace("II", "1")
    assert not match(art, title.replace("II", "2") + details, "")
    assert not match(art, title.replace("II", "10") + details, "")


def test_researchgate_legacy_doi() -> None:
    art = Article.virtual(title="Original title", doi="10.1234/paper")
    body = "Translated title\nArticle in Journal\nDOI: 10.1234/PAPER · Source: PubMed"
    assert lint._researchgate_legacy_match(art, body, "")
    assert not lint._researchgate_legacy_match(art, body.replace("PAPER", "PAPERS"), "")


def test_date_order_hint(monkeypatch: pytest.MonkeyPatch) -> None:
    journal = models.CitationGroup.virtual(type=ArticleType.JOURNAL)
    article = Article.virtual(name="First", year="1898", citation_group=journal)
    following = Article.virtual(name="Second", year="1896", citation_group=journal)
    monkeypatch.setattr(
        lint, "get_next_article_with_earlier_date", lambda art: following
    )
    monkeypatch.setattr(
        models.citation_group.ordering, "clear_cache_for_cg", lambda cg: None
    )
    monkeypatch.setattr(Article, "display", lambda art: None)

    (issue,) = lint.check_date_ordering(article, LintConfig())
    assert isinstance(issue, LintIssue)
    assert issue.code == "date_order"
    assert (
        issue.message
        == f"date 1898 is after next article 1896 for {following!r} [date_order]"
    )
    assert issue.hint == (
        "This lint aims to flag suspicious dates. If papers were genuinely "
        "published out of order, it's OK to use IgnoreLint to suppress this lint."
    )
    assert str(issue) == f"{issue.message}\n    Hint: {issue.hint}"


def test_part_backing_checks_kind_and_range() -> None:
    parent = Article.virtual(kind=ArticleKind.electronic)
    other = Article.virtual(kind=ArticleKind.electronic)
    location = ArticleTag.PartLocation(other, 0, 4)
    article = Article.virtual(
        kind=ArticleKind.reference, parent=parent, tags=(location,)
    )
    assert (
        [str(issue) for issue in lint.check_part_backing(article, LintConfig())]
        == ["PartLocation is only used for part Articles [part_backing]"]
    )
    article.kind = ArticleKind.part
    assert [str(issue) for issue in lint.check_part_backing(article, LintConfig())] == [
        "PartLocation names a different Article than the bibliographic parent [part_backing]",
        "PartLocation requires a positive, ordered PDF page range [part_backing]",
    ]
    article.tags = (ArticleTag.PartLocation(parent, 3, 4),)
    assert list(lint.check_part_backing(article, LintConfig())) == []


def test_part_backing_reports_missing_selection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    parent = Article.virtual(kind=ArticleKind.electronic)
    child = Article.virtual(
        kind=ArticleKind.physical, type=ArticleType.CHAPTER, parent=parent
    )
    monkeypatch.setattr(Article, "has_pdf", lambda article: article == parent)
    assert "chapter has no PDF selection" in str(
        next(iter(lint.check_part_backing(child, LintConfig())))
    )
    child.url = "https://example.com/independent-source"
    assert list(lint.check_part_backing(child, LintConfig())) == []
    child.kind = ArticleKind.part
    child.path = "Existing/Folder"
    assert "part has no PDF selection" in str(
        next(iter(lint.check_part_backing(child, LintConfig())))
    )
    assert list(lint.check_path(child, LintConfig())) == []


def test_redirect_without_active_placement() -> None:
    article = Article.virtual(kind=ArticleKind.redirect, path="Legacy/Folder")
    assert list(article.lint_invalid(LintConfig())) == [
        "redirect Article has an unused library folder"
    ]
    article.path = "NOFILE"
    assert list(article.lint_invalid(LintConfig())) == []


def test_publication_date_calendar_serialization() -> None:
    legacy = ArticleTag.unserialize(
        [14, DateSource.internal.value, "1910-09", "source"]
    )
    assert isinstance(legacy, ArticleTag.PublicationDate)
    assert legacy.calendar is None
    assert legacy.serialize() == [14, DateSource.internal.value, "1910-09", "source"]
    tag = ArticleTag.PublicationDate(
        DateSource.internal, "1910-09", comment="source", calendar=Calendar.julian
    )
    assert ArticleTag.unserialize(tag.serialize()) == tag
    assert tag.serialize()[-1] == Calendar.julian.value


@pytest.mark.parametrize(
    ("date", "calendar", "expected"),
    [
        ("1913-12", Calendar.julian, "1914-01-13"),
        ("12-Brumaire", Calendar.french_republican, "1803-11-22"),
        ("1805-1807", None, "1805-1807"),
        ("1910-09", Calendar.gregorian, "1910-09"),
    ],
)
def test_infer_publication_date_calendar(
    date: str, calendar: Calendar | None, expected: str
) -> None:
    tag = ArticleTag.PublicationDate(DateSource.internal, date, calendar=calendar)
    assert lint.infer_publication_date_from_tags([tag]) == (expected, [])


def test_publication_date_conflicts_use_gregorian() -> None:
    julian = ArticleTag.PublicationDate(
        DateSource.internal, "1910-09", calendar=Calendar.julian
    )
    gregorian = ArticleTag.PublicationDate(DateSource.internal, "1910-10-13")
    assert lint.infer_publication_date_from_tags([julian, gregorian]) == (
        "1910-10-13",
        [],
    )
    different = ArticleTag.PublicationDate(DateSource.internal, "1910-09-01")
    result, errors = lint.infer_publication_date_from_tags([julian, different])
    assert result is None
    assert "multiple tags" in errors[0]


def test_dual_dated_imprint_intersects_calendars() -> None:
    tags = [
        ArticleTag.PublicationDate(
            DateSource.internal, "14", calendar=Calendar.french_republican
        ),
        ArticleTag.PublicationDate(DateSource.internal, "1805"),
    ]
    assert lint.infer_publication_date_from_tags(tags) == ("1805-12-31", [])


def test_invalid_publication_date_calendar() -> None:
    tag = ArticleTag.PublicationDate(
        DateSource.internal, "2-Complémentaires-6", calendar=Calendar.french_republican
    )
    result, errors = lint.infer_publication_date_from_tags([tag])
    assert result is None
    assert "Invalid date" in errors[0]


@pytest.mark.parametrize(
    ("day", "calendar", "expected"),
    [
        ("1910-09-01", Calendar.julian, "1910-09-14"),
        ("1910-10-01", Calendar.gregorian, "1910-10-01"),
    ],
)
def test_more_precise_calendar_date_refines_month(
    day: str, calendar: Calendar, expected: str
) -> None:
    tags = [
        ArticleTag.PublicationDate(
            DateSource.internal, "1910-09", calendar=Calendar.julian
        ),
        ArticleTag.PublicationDate(DateSource.internal, day, calendar=calendar),
    ]
    assert lint.infer_publication_date_from_tags(tags) == (expected, [])


def test_article_inference_returns_gregorian_without_mutating_source() -> None:
    tag = ArticleTag.PublicationDate(
        DateSource.internal, "12-Brumaire", calendar=Calendar.french_republican
    )
    article = Article.virtual(
        name="Test calendar", type=ArticleType.BOOK, year="1803", tags=(tag,)
    )
    assert lint.infer_publication_date(article) == ("1803-11-22", None, [])
    assert article.year == "1803"
    assert article.tags == (tag,)


def test_custom_calendar_tag_validation() -> None:
    tag = ArticleTag.PublicationDate(
        DateSource.internal, "2-Complémentaires-6", calendar=Calendar.french_republican
    )
    art = Article.virtual(name="Invalid calendar", tags=(tag,))
    issues = list(lint.check_tags.linter(art, LintConfig(autofix=False)))
    assert any("invalid PublicationDate" in str(issue) for issue in issues)


def test_pdf_date_comparison_requires_calendar_provenance(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tag = ArticleTag.PublicationDate(
        DateSource.internal, "1910-09", calendar=Calendar.julian
    )
    article = Article.virtual(name="Test calendar", tags=(tag,))
    monkeypatch.setattr(
        lint,
        "get_pdf_publication_date_evidence",
        lambda art: (_pdf_date("1910-09-30"),),
    )
    assert (
        list(
            lint.internal_publication_date_matches_pdf.linter(
                article, LintConfig(autofix=False)
            )
        )
        == []
    )


def _pdf_date(date: str) -> PublicationDateEvidence:
    return PublicationDateEvidence(
        date=date,
        page_number=1,
        matched_text=f"Published {date}",
        context=f"Publication date: {date}",
        kind="explicit publication statement",
    )


def test_data_from_doi_adds_publication_dates_to_alternative_version(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    publication_date = ArticleTag.PublicationDate(
        DateSource.doi_published_online, "2024-05-06"
    )
    article = Mock(doi="10.1234/example", kind=ArticleKind.alternative_version, tags=())
    article.has_tag.return_value = False
    monkeypatch.setattr(
        api_data, "expand_doi_json", Mock(return_value={"tags": [publication_date]})
    )

    issues = list(
        lint.data_from_doi.linter(article, LintConfig(autofix=False, interactive=False))
    )

    assert len(issues) == 1
    assert isinstance(issues[0], LintIssue)
    assert str(publication_date) in issues[0].message
    assert issues[0].fix is not None
    assert issues[0].subcode == "publication_date"


def test_data_from_doi_still_skips_general_doi(monkeypatch: pytest.MonkeyPatch) -> None:
    article = Mock(
        doi="10.1234/container",
        kind=ArticleKind.alternative_version,
        tags=(ArticleTag.GeneralDOI(),),
    )
    article.has_tag.side_effect = lambda tag_type: tag_type is ArticleTag.GeneralDOI
    expand = Mock()
    monkeypatch.setattr(api_data, "expand_doi_json", expand)

    issues = list(
        lint.data_from_doi.linter(article, LintConfig(autofix=False, interactive=False))
    )

    assert issues == []
    expand.assert_not_called()


def test_data_from_doi_scoped_title_ignore_allows_date_fix(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    date = ArticleTag.PublicationDate(DateSource.doi_published, "2001-01-02")
    ignore = ArticleTag.IgnoreLint(
        "data_from_doi:title", comment="verified printed title"
    )
    article = Article.virtual(
        doi="10.1234/example",
        title="Printed title",
        tags=(ignore,),
        kind=ArticleKind.reference,
        citation_group=None,
    )
    monkeypatch.setattr(
        api_data,
        "expand_doi_json",
        Mock(return_value={"tags": [date], "title": "Registry typo"}),
    )
    cfg = LintConfig(
        autofix=True,
        interactive=False,
        available_resources=frozenset({LintResource.NETWORK}),
    )

    assert list(lint.data_from_doi(article, cfg)) == []
    assert set(article.tags) == {ignore, date}


def test_data_from_doi_failed_lookup_keeps_scoped_ignore(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ignore = ArticleTag.IgnoreLint("data_from_doi:title")
    article = Article.virtual(doi="10.1234/failed-ignore-test", tags=(ignore,))
    monkeypatch.setattr(
        api_data, "get_doi_json_cached", Mock(side_effect=ValueError("lookup failed"))
    )
    cfg = LintConfig(
        autofix=True,
        interactive=False,
        available_resources=frozenset({LintResource.NETWORK}),
    )

    (issue,) = lint.data_from_doi(article, cfg)

    assert "lookup failed" in issue.message
    assert article.tags == (ignore,)


def test_data_from_doi_defers_author_creation_until_unsuppressed_fix(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    original = Person.virtual(
        family_name="Smith",
        initials="J.",
        type=PersonType.unchecked,
        naming_convention=NamingConvention.unspecified,
    )
    replacement = Person.virtual(
        family_name="Smith",
        given_names="Jane",
        type=PersonType.unchecked,
        naming_convention=NamingConvention.unspecified,
    )
    doi_author = VirtualPerson(family_name="Smith", given_names="Jane")
    ignore = ArticleTag.IgnoreLint("data_from_doi:authors")
    article = Article.virtual(
        doi="10.1234/author",
        author_tags=(AuthorTag.Author(original),),
        tags=(ignore,),
        kind=ArticleKind.reference,
    )
    monkeypatch.setattr(
        api_data,
        "expand_doi_json",
        Mock(return_value={"tags": [], "author_tags": [doi_author]}),
    )
    monkeypatch.setattr(VirtualPerson, "find_reusable_person", Mock(return_value=None))
    create = Mock(return_value=replacement)
    monkeypatch.setattr(VirtualPerson, "create_person", create)
    cfg = LintConfig(
        autofix=True,
        interactive=False,
        available_resources=frozenset({LintResource.NETWORK}),
    )

    assert list(lint.data_from_doi(article, cfg)) == []
    create.assert_not_called()
    article.tags = ()
    (preview,) = lint.data_from_doi(
        article, LintConfig(autofix=False, available_resources=cfg.available_resources)
    )
    assert preview.subcode == "authors"
    create.assert_not_called()

    assert list(lint.data_from_doi(article, cfg)) == []
    create.assert_called_once()
    assert article.author_tags == (AuthorTag.Author(replacement),)


@pytest.mark.parametrize(
    ("code", "expand", "source_tag"),
    [
        ("data_from_pubmed", "expand_pubmed_json", ArticleTag.PMID("123")),
        ("data_from_pmc", "expand_pmc_json", ArticleTag.PMC("PMC123")),
    ],
)
def test_medical_index_blanket_ignore_covers_title_and_issue_autofix(
    monkeypatch: pytest.MonkeyPatch, code: str, expand: str, source_tag: ArticleTag
) -> None:
    ignore = ArticleTag.IgnoreLint(code, comment="journal title page checked")
    article = Article.virtual(
        kind=ArticleKind.reference,
        title="Printed title",
        citation_group=None,
        tags=(source_tag, ignore),
    )
    monkeypatch.setattr(
        api_data, expand, Mock(return_value={"title": "Index title", "issue": "2"})
    )
    provider = next(wrapper for wrapper in lint.LINT.linters if wrapper.label == code)
    cfg = LintConfig(
        autofix=True,
        interactive=False,
        available_resources=frozenset({LintResource.NETWORK}),
    )

    (finding,) = provider(article, cfg)
    assert finding.code == "ignore_requires_subcode"
    assert f"{code}:title" in finding.message
    assert f"{code}:issue" in finding.message
    assert article.issue is None
    assert article.tags == (source_tag, ignore)

    scoped = ArticleTag.IgnoreLint(f"{code}:title", comment=ignore.comment)
    article.tags = (source_tag, scoped)
    assert list(provider(article, cfg)) == []
    assert article.issue == "2"
    assert set(article.tags) == {source_tag, scoped}


def test_zoobank_scoped_ignore_and_partial_lookup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    lsid = ArticleTag.LSID(
        "FC07ACBE-03F7-414A-BB64-1BB0711766BF", PresenceStatus.present
    )
    second = ArticleTag.LSID(
        "C19C1251-0557-473B-A59D-E10F8F4BAA32", PresenceStatus.present
    )
    scoped = ArticleTag.IgnoreLint("data_from_zoobank:title", comment="printed title")
    article = Article.virtual(
        kind=ArticleKind.reference,
        title="Printed title",
        volume="1",
        tags=(lsid, scoped),
    )
    lookup = Mock(return_value={"title": "Registry title", "volume": "2"})
    monkeypatch.setattr(zoobank, "get_zoobank_data_for_article", lookup)
    cfg = LintConfig(
        autofix=True,
        interactive=False,
        available_resources=frozenset({LintResource.NETWORK}),
    )

    (issue,) = lint.data_from_zoobank(article, cfg)
    assert issue.qualified_code == "data_from_zoobank:volume"

    blanket = ArticleTag.IgnoreLint(
        "data_from_zoobank", comment="reviewed ZooBank record"
    )
    article.tags = (lsid, second, blanket)
    lookup.side_effect = [
        {"title": "Registry title"},
        zoobank.ZooBankUnavailableError("unavailable"),
    ]

    assert list(lint.data_from_zoobank(article, cfg)) == []
    assert blanket in article.tags


def _person_with_orcids(*orcids: str) -> Mock:
    person = Mock(spec=Person)
    person.family_name = "Smith"
    person.given_names = "Jane"
    person.initials = None
    person.tussenvoegsel = None
    person.suffix = None
    person.naming_convention = NamingConvention.english
    person.tags = tuple(models.tags.PersonTag.ORCID(orcid) for orcid in orcids)
    person.get_tags.side_effect = lambda tags, tag_type: (
        tag for tag in tags if isinstance(tag, tag_type)
    )
    person.get_full_name.return_value = "Jane Smith"
    person.resolve_redirect.return_value = person
    return person


def _article_with_author(person: Person) -> Mock:
    article = Mock(spec=Article)
    article.doi = "10.1234/example"
    article.tags = ()
    article.get_authors.return_value = [person]
    article.has_tag.return_value = False
    return article


def test_infer_author_orcids_adds_tag(monkeypatch: pytest.MonkeyPatch) -> None:
    person = _person_with_orcids()
    article = _article_with_author(person)
    monkeypatch.setattr(
        api_data,
        "get_doi_authors",
        Mock(
            return_value=[
                api_data.DoiAuthor(
                    person=VirtualPerson(family_name="Smith", given_names="Jane"),
                    orcid="0000-0002-1694-233X",
                    authenticated_orcid=True,
                )
            ]
        ),
    )

    issues = list(
        lint.infer_author_orcids.linter(
            article, LintConfig(autofix=False, interactive=False)
        )
    )

    assert len(issues) == 1
    assert isinstance(issues[0], LintIssue)
    assert "authenticated ORCID" in issues[0].message
    assert issues[0].fix is not None


def test_infer_author_orcids_accepts_existing_matching_tag(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    orcid = "0000-0002-1694-233X"
    person = _person_with_orcids(orcid)
    article = _article_with_author(person)
    monkeypatch.setattr(
        api_data,
        "get_doi_authors",
        Mock(
            return_value=[
                api_data.DoiAuthor(
                    person=VirtualPerson(family_name="Smith", given_names="Jane"),
                    orcid=orcid,
                    authenticated_orcid=True,
                )
            ]
        ),
    )

    assert (
        list(
            lint.infer_author_orcids.linter(
                article, LintConfig(autofix=False, interactive=False)
            )
        )
        == []
    )


def test_infer_author_orcids_warns_on_conflicting_existing_tag(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    person = _person_with_orcids("0000-0003-1577-6568")
    article = _article_with_author(person)
    monkeypatch.setattr(
        api_data,
        "get_doi_authors",
        Mock(
            return_value=[
                api_data.DoiAuthor(
                    person=VirtualPerson(family_name="Smith", given_names="Jane"),
                    orcid="0000-0002-1694-233X",
                    authenticated_orcid=False,
                )
            ]
        ),
    )

    issues = list(
        lint.infer_author_orcids.linter(
            article, LintConfig(autofix=False, interactive=False)
        )
    )

    assert len(issues) == 1
    assert isinstance(issues[0], str)
    assert "already has ORCID tags" in issues[0]


def test_infer_author_orcids_from_orcid_adds_tag(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    person = _person_with_orcids()
    article = _article_with_author(person)
    monkeypatch.setattr(
        orcid,
        "search_orcids_by_doi",
        Mock(
            return_value=[
                orcid.OrcidSearchResult(
                    orcid="0000-0002-1694-233X",
                    given_names="Jane",
                    family_names="Smith",
                    credit_name=None,
                    other_names=(),
                    institution_names=(),
                )
            ]
        ),
    )

    issues = list(
        lint.infer_author_orcids_from_orcid.linter(
            article, LintConfig(autofix=False, interactive=False)
        )
    )

    assert len(issues) == 1
    assert isinstance(issues[0], LintIssue)
    assert "public ORCID work DOI" in issues[0].message
    assert issues[0].fix is not None


def test_infer_author_orcids_from_orcid_warns_on_unmatched_profile(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    article = _article_with_author(_person_with_orcids())
    monkeypatch.setattr(
        orcid,
        "search_orcids_by_doi",
        Mock(
            return_value=[
                orcid.OrcidSearchResult(
                    orcid="0000-0002-1694-233X",
                    given_names="John",
                    family_names="Jones",
                    credit_name=None,
                    other_names=(),
                    institution_names=(),
                )
            ]
        ),
    )

    issues = list(
        lint.infer_author_orcids_from_orcid.linter(
            article, LintConfig(autofix=False, interactive=False)
        )
    )

    assert issues == [
        "ORCID DOI author does not match an article author: "
        "John Jones (0000-0002-1694-233X; given names 'John'; family name "
        "'Jones'); closest article author: 'Jane Smith' (given names 'Jane'; "
        "family name 'Smith')"
    ]


def test_infer_author_orcids_from_orcid_skips_reviewed_profile(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    article = _article_with_author(_person_with_orcids())
    article.tags = (
        ArticleTag.IgnoreORCIDProfile(
            "0000-0002-1694-233X", comment="The profile is not an author."
        ),
    )
    monkeypatch.setattr(
        orcid,
        "search_orcids_by_doi",
        Mock(
            return_value=[
                orcid.OrcidSearchResult(
                    orcid="0000-0002-1694-233X",
                    given_names="John",
                    family_names="Jones",
                    credit_name=None,
                    other_names=(),
                    institution_names=(),
                )
            ]
        ),
    )

    assert (
        list(
            lint.infer_author_orcids_from_orcid.linter(
                article, LintConfig(autofix=False, interactive=False)
            )
        )
        == []
    )


def test_infer_author_orcids_from_orcid_accepts_all_stored_duplicate_profiles(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    orcid_ids = ("0000-0002-1694-233X", "0000-0001-5109-3700")
    article = _article_with_author(_person_with_orcids(*orcid_ids))
    monkeypatch.setattr(
        orcid,
        "search_orcids_by_doi",
        Mock(
            return_value=[
                orcid.OrcidSearchResult(
                    orcid=orcid_id,
                    given_names="Jane",
                    family_names="Smith",
                    credit_name=None,
                    other_names=(),
                    institution_names=(),
                )
                for orcid_id in orcid_ids
            ]
        ),
    )

    assert (
        list(
            lint.infer_author_orcids_from_orcid.linter(
                article, LintConfig(autofix=False, interactive=False)
            )
        )
        == []
    )


def test_infer_author_orcids_from_orcid_shows_closest_reversed_author(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    likely_author = _person_with_orcids()
    likely_author.family_name = "de los Reyes"
    likely_author.given_names = "Martín L."
    likely_author.naming_convention = NamingConvention.spanish
    likely_author.get_full_name.return_value = "Martín L. de los Reyes"
    other_author = _person_with_orcids()
    other_author.family_name = "Poiré"
    other_author.given_names = "Daniel"
    other_author.get_full_name.return_value = "Daniel Poiré"
    article = _article_with_author(likely_author)
    article.get_authors.return_value = [likely_author, other_author]
    monkeypatch.setattr(
        orcid,
        "search_orcids_by_doi",
        Mock(
            return_value=[
                orcid.OrcidSearchResult(
                    orcid="0000-0002-2438-7161",
                    given_names="De los Reyes",
                    family_names="Martin",
                    credit_name=None,
                    other_names=(),
                    institution_names=(),
                )
            ]
        ),
    )

    issues = list(
        lint.infer_author_orcids_from_orcid.linter(
            article, LintConfig(autofix=False, interactive=False)
        )
    )

    assert len(issues) == 1
    assert "closest article author: 'Martín L. de los Reyes'" in str(issues[0])
    assert "given names 'Martín L.'; family name 'de los Reyes'" in str(issues[0])


def test_infer_author_orcids_from_orcid_warns_on_existing_identifier(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    person = _person_with_orcids("0000-0003-1577-6568")
    article = _article_with_author(person)
    monkeypatch.setattr(
        orcid,
        "search_orcids_by_doi",
        Mock(
            return_value=[
                orcid.OrcidSearchResult(
                    orcid="0000-0002-1694-233X",
                    given_names="Jane",
                    family_names="Smith",
                    credit_name=None,
                    other_names=(),
                    institution_names=(),
                )
            ]
        ),
    )

    issues = list(
        lint.infer_author_orcids_from_orcid.linter(
            article, LintConfig(autofix=False, interactive=False)
        )
    )

    assert len(issues) == 1
    assert isinstance(issues[0], str)
    assert "already has ORCID tags" in issues[0]


def test_infer_author_orcids_from_orcid_prefers_stored_identifier(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    identified = _person_with_orcids("0000-0002-1694-233X")
    identified.family_name = "Szczygielski"
    identified.given_names = "Tomasz"
    identified.get_full_name.return_value = "Tomasz Szczygielski"
    similar = _person_with_orcids()
    similar.family_name = "Sulej"
    similar.given_names = "Tomasz"
    similar.get_full_name.return_value = "Tomasz Sulej"
    article = _article_with_author(identified)
    article.get_authors.return_value = [identified, similar]
    monkeypatch.setattr(
        orcid,
        "search_orcids_by_doi",
        Mock(
            return_value=[
                orcid.OrcidSearchResult(
                    orcid="0000-0002-1694-233X",
                    given_names="Tomasz",
                    family_names="Szczygielski",
                    credit_name=None,
                    other_names=("Tomasz Sulej",),
                    institution_names=(),
                )
            ]
        ),
    )

    assert (
        list(
            lint.infer_author_orcids_from_orcid.linter(
                article, LintConfig(autofix=False, interactive=False)
            )
        )
        == []
    )


def test_data_from_orcid_warns_on_consistent_metadata_mismatch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    article = _article_with_author(_person_with_orcids("0000-0002-1694-233X"))
    article.title = "Article title"
    article.kind = ArticleKind.electronic
    article.valid_numeric_year.return_value = 2023
    result = orcid.OrcidSearchResult(
        orcid="0000-0002-1694-233X",
        given_names="Jane",
        family_names="Smith",
        credit_name=None,
        other_names=(),
        institution_names=(),
    )
    profile = orcid.OrcidProfile(
        orcid=result.orcid,
        given_names="Jane",
        family_names="Smith",
        credit_name=None,
        other_names=(),
        works=(
            orcid.OrcidWork(
                doi="10.1234/example",
                title="Different title",
                journal_title="Journal",
                publication_year=2024,
                source_name="Crossref",
            ),
        ),
    )
    monkeypatch.setattr(orcid, "get_orcid_profile", Mock(return_value=profile))

    issues = list(
        lint.data_from_orcid.linter(
            article, LintConfig(autofix=False, interactive=False)
        )
    )

    assert [str(issue) for issue in issues] == [
        (
            "title mismatch: ['Different title'] (ORCID records "
            "['0000-0002-1694-233X'], sources ['Crossref']) vs. Article title "
            "(article)"
        ),
        (
            "year mismatch: 2024 (ORCID records ['0000-0002-1694-233X'], "
            "sources ['Crossref']) vs. 2023 (article)"
        ),
    ]
    assert (
        [issue.subcode for issue in issues if isinstance(issue, LintIssue)]
        == ["title", "year"]
    )


def test_data_from_orcid_accepts_translated_title(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    article = _article_with_author(_person_with_orcids("0000-0002-1694-233X"))
    article.title = "Status of *Ndamathaia* and carnivores"
    profile = orcid.OrcidProfile(
        orcid="0000-0002-1694-233X",
        given_names="Jane",
        family_names="Smith",
        credit_name=None,
        other_names=(),
        works=(
            orcid.OrcidWork(
                doi="10.1234/example",
                title="Status of Nadamathaia and canivores",
                journal_title="Journal",
                publication_year=None,
                source_name="Scopus",
                translated_title="Status of Ndamathaia and carnivores",
            ),
        ),
    )
    monkeypatch.setattr(orcid, "get_orcid_profile", Mock(return_value=profile))

    issues = list(
        lint.data_from_orcid.linter(
            article, LintConfig(autofix=False, interactive=False)
        )
    )

    assert issues == []


def test_infer_author_orcids_warns_on_author_sequence_mismatch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    person = _person_with_orcids()
    article = _article_with_author(person)
    monkeypatch.setattr(
        api_data,
        "get_doi_authors",
        Mock(
            return_value=[
                api_data.DoiAuthor(
                    person=VirtualPerson(family_name="Jones", given_names="Jane"),
                    orcid="0000-0002-1694-233X",
                    authenticated_orcid=True,
                )
            ]
        ),
    )

    issues = list(
        lint.infer_author_orcids.linter(
            article, LintConfig(autofix=False, interactive=False)
        )
    )

    assert issues == [
        "DOI author mismatch blocks ORCID inference: position 1: "
        "DOI 'Jane Jones', article 'Jane Smith'"
    ]


def test_infer_author_orcids_accepts_name_particles(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    person = _person_with_orcids()
    person.family_name = "Carvalho"
    person.given_names = "Ismar de Souza"
    person.get_full_name.return_value = "Ismar de Souza Carvalho"
    article = _article_with_author(person)
    monkeypatch.setattr(
        api_data,
        "get_doi_authors",
        Mock(
            return_value=[
                api_data.DoiAuthor(
                    person=VirtualPerson(
                        family_name="Carvalho", given_names="Ismar De Souza"
                    ),
                    orcid="0000-0002-1694-233X",
                    authenticated_orcid=True,
                )
            ]
        ),
    )

    issues = list(
        lint.infer_author_orcids.linter(
            article, LintConfig(autofix=False, interactive=False)
        )
    )

    assert len(issues) == 1
    assert isinstance(issues[0], LintIssue)


def test_doi_author_match_accepts_tussenvoegsel() -> None:
    person = _person_with_orcids()
    person.family_name = "Geer"
    person.given_names = "Alexandra"
    person.tussenvoegsel = "van der"

    assert lint._doi_author_matches_person(
        VirtualPerson(family_name="van der Geer", given_names="Alexandra"), person
    )


def test_doi_author_match_accepts_transliterated_family_name() -> None:
    person = _person_with_orcids()
    person.family_name = "Аверьянов"
    person.given_names = "Александр Олегович"
    person.naming_convention = NamingConvention.russian
    person.tags = (models.tags.PersonTag.TransliteratedFamilyName("Averianov"),)
    person.get_transliterated_family_name.return_value = "Averianov"

    assert lint._doi_author_matches_person(
        VirtualPerson(family_name="Averianov", given_names="Alexander O."), person
    )


def test_doi_author_match_accepts_bulgarian_romanization() -> None:
    person = models.Person.virtual(
        family_name="Щерев",
        given_names="Христо Димитров",
        naming_convention=NamingConvention.bulgarian,
        type=PersonType.checked,
        tags=(),
    )
    assert lint._doi_author_matches_person(
        VirtualPerson(family_name="Shterev", given_names="Hristo"), person
    )


def test_doi_author_match_accepts_omitted_second_family_name() -> None:
    person = _person_with_orcids()
    person.family_name = "Cadena Rueda"
    person.given_names = "Edwin Alberto"
    person.naming_convention = NamingConvention.spanish

    assert lint._doi_author_matches_person(
        VirtualPerson(family_name="Cadena", given_names="Edwin-Alberto"), person
    )


def test_doi_author_match_accepts_suffix_in_family_name() -> None:
    person = _person_with_orcids()
    person.family_name = "Wood"
    person.given_names = "Perry L."
    person.suffix = "Jr."

    assert lint._doi_author_matches_person(
        VirtualPerson(family_name="Wood Jr.", given_names="Perry L."), person
    )


def test_doi_author_match_accepts_vietnamese_field_partition() -> None:
    person = _person_with_orcids()
    person.family_name = "Nguyen"
    person.given_names = "Truong"
    person.tussenvoegsel = "Quang"
    person.naming_convention = NamingConvention.vietnamese

    assert lint._doi_author_matches_person(
        VirtualPerson(family_name="Nguyen", given_names="Truong Quang"), person
    )


def test_doi_author_match_accepts_native_order_vietnamese_partition() -> None:
    person = _person_with_orcids()
    person.family_name = "Nguyen"
    person.given_names = "Son"
    person.tussenvoegsel = "Truong"
    person.naming_convention = NamingConvention.vietnamese

    assert lint._doi_author_matches_person(
        VirtualPerson(family_name="Son", given_names="Nguyen Truong"), person
    )


def test_doi_author_match_accepts_adjacent_initial_and_name() -> None:
    person = _person_with_orcids()
    person.family_name = "Gilbert"
    person.given_names = "M. Thomas P."

    assert lint._doi_author_matches_person(
        VirtualPerson(family_name="Gilbert", given_names="M.Thomas P."), person
    )


def test_doi_author_match_accepts_omitted_leading_given_name() -> None:
    person = _person_with_orcids()
    person.family_name = "Feijó"
    person.given_names = "José Anderson"

    assert lint._doi_author_matches_person(
        VirtualPerson(family_name="Feijó", given_names="Anderson"), person
    )


def test_doi_author_match_accepts_pinyin_lyu_variant() -> None:
    person = _person_with_orcids()
    person.family_name = "Lü"
    person.given_names = "Zhi-tong"
    person.naming_convention = NamingConvention.pinyin

    assert lint._doi_author_matches_person(
        VirtualPerson(family_name="Lyu", given_names="Zhi-Tong"), person
    )


def test_doi_author_match_accepts_pinyin_field_reversal() -> None:
    person = _person_with_orcids()
    person.family_name = "Li"
    person.given_names = "Chun"
    person.naming_convention = NamingConvention.pinyin

    assert lint._doi_author_matches_person(
        VirtualPerson(family_name="Chun", given_names="Li"), person
    )


def test_doi_author_match_accepts_suffix_parsed_as_family_name() -> None:
    person = _person_with_orcids()
    person.family_name = "Persons"
    person.given_names = "W. Scott"
    person.suffix = "IV"

    assert lint._doi_author_matches_person(
        VirtualPerson(family_name="Iv", given_names="W. Scott Persons"), person
    )


def test_doi_author_match_accepts_indivisible_full_name() -> None:
    person = _person_with_orcids()
    person.family_name = "Du Sar No"
    person.given_names = None

    assert lint._doi_author_matches_person(
        VirtualPerson(family_name="No", given_names="Du Sar"), person
    )


def test_doi_author_match_accepts_burmese_initials() -> None:
    person = _person_with_orcids()
    person.family_name = "Aung Naing Soe"
    person.given_names = None
    person.naming_convention = NamingConvention.burmese

    assert lint._doi_author_matches_person(
        VirtualPerson(family_name="Soe", initials="A.N."), person
    )


def test_doi_author_match_ignores_spanish_given_name_particles() -> None:
    person = _person_with_orcids()
    person.family_name = "Álvarez-Sierra"
    person.given_names = "María de los Ángeles"
    person.naming_convention = NamingConvention.spanish

    assert lint._doi_author_matches_person(
        VirtualPerson(family_name="Álvarez-Sierra", given_names="María A."), person
    )


def test_doi_author_match_accepts_abbreviated_repartitioned_name() -> None:
    person = _person_with_orcids()
    person.family_name = "Veerappan"
    person.given_names = "Deepak"

    assert lint._doi_author_matches_person(
        VirtualPerson(family_name="Deepak", initials="V."), person
    )


def test_doi_author_match_accepts_compacted_repartitioned_initials() -> None:
    person = _person_with_orcids()
    person.family_name = "Srikanthan"
    person.given_names = "Achyuthan Needamangalam"

    assert lint._doi_author_matches_person(
        VirtualPerson(family_name="Achyuthan", initials="N.S."), person
    )


def test_doi_author_match_accepts_dropped_family_name_particle() -> None:
    person = _person_with_orcids()
    person.family_name = "Macedo de Farias"
    person.given_names = "Brodsky Dantas"

    assert lint._doi_author_matches_person(
        VirtualPerson(family_name="Macedo Farias", given_names="Brodsky Dantas"), person
    )


def test_doi_author_match_accepts_reversal_with_reviewed_convention() -> None:
    person = _person_with_orcids()
    person.family_name = "Antoine"
    person.given_names = "Pierre-Olivier"
    person.naming_convention = NamingConvention.general

    assert lint._doi_author_matches_person(
        VirtualPerson(family_name="Pierre-Olivier", given_names="Antoine"), person
    )


def test_doi_author_match_rejects_reversed_unchecked_name() -> None:
    person = _person_with_orcids()
    person.family_name = "Igor"
    person.given_names = "Berkunsky"
    person.naming_convention = NamingConvention.unspecified

    assert not lint._doi_author_matches_person(
        VirtualPerson(family_name="Berkunsky", given_names="Igor"), person
    )


def test_doi_author_identity_accepts_existing_matching_orcid() -> None:
    person = _person_with_orcids("0000-0002-1694-233X")
    doi_author = api_data.DoiAuthor(
        person=VirtualPerson(family_name="Typo", given_names="Different"),
        orcid="0000-0002-1694-233X",
        authenticated_orcid=True,
    )

    assert lint._doi_author_identity_matches(doi_author, person)


def test_resolve_doi_author_person_uses_redirect_target() -> None:
    canonical = Person.virtual(
        family_name="Esteban", given_names="Graciela", type=PersonType.unchecked
    )
    redirect = Person.virtual(
        family_name="Esteban",
        given_names="Graciela I.",
        type=PersonType.hard_redirect,
        target=canonical,
    )
    doi_author = Mock(spec=VirtualPerson)
    doi_author.create_person.return_value = redirect

    assert lint._resolve_doi_author_person(doi_author, canonical) is canonical


def test_infer_author_orcids_warns_on_author_count_mismatch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    person = _person_with_orcids()
    article = _article_with_author(person)
    monkeypatch.setattr(
        api_data,
        "get_doi_authors",
        Mock(
            return_value=[
                api_data.DoiAuthor(
                    person=VirtualPerson(family_name="Smith", given_names="Jane"),
                    orcid="0000-0002-1694-233X",
                    authenticated_orcid=True,
                ),
                api_data.DoiAuthor(
                    person=VirtualPerson(family_name="Jones", given_names="John"),
                    orcid=None,
                    authenticated_orcid=False,
                ),
            ]
        ),
    )

    issues = list(
        lint.infer_author_orcids.linter(
            article, LintConfig(autofix=False, interactive=False)
        )
    )

    assert issues == [
        "DOI author mismatch blocks ORCID inference: DOI has 2 authors, article has 1"
    ]


def test_infer_internal_publication_date_adds_tag_without_reading_year(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    article = Mock(spec=Article, tags=(), title="Example")
    article.get_tags.return_value = ()
    monkeypatch.setattr(
        lint,
        "get_pdf_publication_date_evidence",
        Mock(return_value=(_pdf_date("1994-06-17"),)),
    )

    issues = list(
        lint.infer_internal_publication_date.linter(
            article, LintConfig(autofix=False, interactive=False)
        )
    )

    assert len(issues) == 1
    assert isinstance(issues[0], LintIssue)
    assert "1994-06-17" in issues[0].message
    assert issues[0].fix is not None


def test_infer_internal_publication_date_ignores_external_tag(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    external = ArticleTag.PublicationDate(DateSource.external, "1994-06")
    article = Mock(spec=Article, tags=(external,), title="Example")
    article.get_tags.return_value = (external,)
    monkeypatch.setattr(
        lint,
        "get_pdf_publication_date_evidence",
        Mock(return_value=(_pdf_date("1994-06-17"),)),
    )

    issues = list(
        lint.infer_internal_publication_date.linter(
            article, LintConfig(autofix=False, interactive=False)
        )
    )

    assert len(issues) == 1
    assert "1994-06-17" in str(issues[0])


def test_infer_internal_publication_date_does_not_choose_between_pdf_dates(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    article = Mock(spec=Article, tags=(), title="Example")
    article.get_tags.return_value = ()
    monkeypatch.setattr(
        lint,
        "get_pdf_publication_date_evidence",
        Mock(return_value=(_pdf_date("1994-06-17"), _pdf_date("1994-07-01"))),
    )

    issues = list(
        lint.infer_internal_publication_date.linter(
            article, LintConfig(autofix=False, interactive=False)
        )
    )

    assert issues == []


def test_internal_publication_date_requires_exact_pdf_match(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    internal = ArticleTag.PublicationDate(DateSource.internal, "1994-06")
    article = Mock(spec=Article, tags=(internal,), title="Example")
    article.get_tags.return_value = (internal,)
    monkeypatch.setattr(
        lint,
        "get_pdf_publication_date_evidence",
        Mock(return_value=(_pdf_date("1994-06-17"),)),
    )

    issues = list(
        lint.internal_publication_date_matches_pdf.linter(
            article, LintConfig(autofix=False, interactive=False)
        )
    )

    assert len(issues) == 1
    assert isinstance(issues[0], str)
    assert "does not exactly match" in issues[0]
    assert "1994-06-17" in issues[0]


def test_internal_publication_date_accepts_exact_pdf_match(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    internal = ArticleTag.PublicationDate(DateSource.internal, "1994-06-17")
    article = Mock(spec=Article, tags=(internal,), title="Example")
    article.get_tags.return_value = (internal,)
    monkeypatch.setattr(
        lint,
        "get_pdf_publication_date_evidence",
        Mock(return_value=(_pdf_date("1994-06-17"),)),
    )

    issues = list(
        lint.internal_publication_date_matches_pdf.linter(
            article, LintConfig(autofix=False, interactive=False)
        )
    )

    assert issues == []


def test_internal_publication_date_ignores_noninternal_tags(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    external = ArticleTag.PublicationDate(DateSource.external, "1994-06")
    article = Mock(spec=Article, tags=(external,), title="Example")
    article.get_tags.return_value = (external,)
    extract = Mock(return_value=(_pdf_date("1994-06-17"),))
    monkeypatch.setattr(lint, "get_pdf_publication_date_evidence", extract)

    issues = list(
        lint.internal_publication_date_matches_pdf.linter(
            article, LintConfig(autofix=False, interactive=False)
        )
    )

    assert issues == []
    extract.assert_not_called()


def test_supported_parent_date_supports_chapter(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        lint, "get_inferred_date_from_position", Mock(return_value=None)
    )
    monkeypatch.setattr(
        lint, "infer_publication_date_from_issue_date", Mock(return_value=None)
    )
    parent = SimpleNamespace(
        year="2024-05-06",
        type=ArticleType.BOOK,
        kind=ArticleKind.electronic,
        parent=None,
        has_tag=lambda tag_type: tag_type is ArticleTag.PublicationDate,
    )
    chapter = SimpleNamespace(
        year="2024-05-06",
        type=ArticleType.CHAPTER,
        kind=ArticleKind.electronic,
        parent=parent,
        has_tag=lambda tag_type: False,
    )

    assert not lint.has_unsupported_publication_date(cast(Article, chapter))


def test_unsupported_parent_date_does_not_support_chapter(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        lint, "get_inferred_date_from_position", Mock(return_value=None)
    )
    monkeypatch.setattr(
        lint, "infer_publication_date_from_issue_date", Mock(return_value=None)
    )
    parent = SimpleNamespace(
        year="2024-05-06",
        type=ArticleType.BOOK,
        kind=ArticleKind.electronic,
        parent=None,
        has_tag=lambda tag_type: False,
    )
    chapter = SimpleNamespace(
        year="2024-05-06",
        type=ArticleType.CHAPTER,
        kind=ArticleKind.electronic,
        parent=parent,
        has_tag=lambda tag_type: False,
    )

    assert lint.has_unsupported_publication_date(cast(Article, chapter))


def test_supported_parent_date_supports_alternative_version(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        lint, "get_inferred_date_from_position", Mock(return_value=None)
    )
    monkeypatch.setattr(
        lint, "infer_publication_date_from_issue_date", Mock(return_value=None)
    )
    parent = SimpleNamespace(
        year="2024-05-06",
        type=ArticleType.JOURNAL,
        kind=ArticleKind.electronic,
        parent=None,
        has_tag=lambda tag_type: tag_type is ArticleTag.PublicationDate,
    )
    alternative = SimpleNamespace(
        year="2024-05-06",
        type=ArticleType.JOURNAL,
        kind=ArticleKind.alternative_version,
        parent=parent,
        has_tag=lambda tag_type: False,
    )

    assert not lint.has_unsupported_publication_date(cast(Article, alternative))


def test_supported_parent_date_does_not_support_part(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        lint, "infer_publication_date_from_issue_date", Mock(return_value=None)
    )
    parent = SimpleNamespace(
        year="2024-05-06",
        type=ArticleType.JOURNAL,
        kind=ArticleKind.electronic,
        parent=None,
        has_tag=lambda tag_type: tag_type is ArticleTag.PublicationDate,
    )
    part = SimpleNamespace(
        year="2024-05-06",
        type=ArticleType.JOURNAL,
        kind=ArticleKind.part,
        parent=parent,
        has_tag=lambda tag_type: False,
    )

    assert lint.has_unsupported_publication_date(cast(Article, part))


def test_infer_lsid_virtual_update_reads_origin_pdf(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    origin = Mock(spec=Article)
    origin.get_all_pdf_pages.return_value = []
    article = Mock(
        spec=Article,
        is_virtual=True,
        virtual_origin=origin,
        tags=(),
        title="An Article",
    )
    article.numeric_year.return_value = 2024
    article.get_tags.return_value = ()
    article.get_new_names.return_value = ()
    article.get_all_pdf_pages.side_effect = AssertionError(
        "virtual Article PDF should not be read directly"
    )
    extract = Mock(return_value=None)
    monkeypatch.setattr(lint, "extract_safe_publication_lsid", extract)

    issues = list(
        lint.infer_lsid_from_names.linter(
            article, LintConfig(autofix=False, interactive=False)
        )
    )

    assert issues == []
    origin.get_all_pdf_pages.assert_called_once_with()
    extract.assert_called_once_with([], "An Article")


def _duplicate_article(**kwargs: object) -> Article:
    from taxonomy.db.models import CitationGroup
    from taxonomy.db.models.person import AuthorTag

    author = Person.virtual(family_name="Smith", type=PersonType.checked)
    author._clirm_virtual_values["id"] = 101
    return Article.virtual(**{
        "name": "duplicate.pdf",
        "type": ArticleType.JOURNAL,
        "kind": ArticleKind.electronic,
        "title": "The fossil mammals",
        "volume": "5",
        "start_page": "10",
        "end_page": "20",
        "year": "2000",
        "citation_group": CitationGroup.virtual(name="Journal"),
        "author_tags": (AuthorTag.Author(author),),
        **kwargs,
    })


def test_journal_duplicate_candidates() -> None:
    rows = [
        (1, 1, "5", "10", "20"),
        (2, 1, "5", "10", "21"),  # Same start only.
        (3, 1, "5", "11", "20"),  # Same end only.
        (4, 2, "5", "10", "20"),  # Different journal.
        (5, 1, "6", "10", "20"),  # Different volume.
        (6, 1, "5", "20", "30"),  # Start matching another end.
        (7, 1, None, None, None),
        (8, 1, None, None, None),  # Exact matches may have no pages.
        (9, 1, None, "9", None),
        (10, 1, None, "10", None),  # Missing ends alone are insufficient.
        (11, 1, "5", "10", None),  # Third paper with this start.
    ]
    assert lint._journal_candidate_ids(rows) == {1, 2, 3, 7, 8, 11}


def test_journal_duplicate_checks_share_one_scan_until_cleared(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # No page collisions, so no full Article rows should be requested.
    scan = Mock(return_value=[(1, 1, "5", "10", "20")])
    monkeypatch.setattr(Article.clirm, "select", scan)
    art = _duplicate_article()
    cfg = LintConfig(autofix=False, interactive=False)
    Article.clear_lint_caches()
    try:
        for check in (
            lint.dupe_journal,
            lint.dupe_journal_with_title,
            lint.dupe_journal_title_pages,
            lint.dupe_journal_author_pages,
        ):
            assert not list(check.linter(art, cfg))
        assert scan.call_count == 1
        Article.clear_lint_caches()
        assert not list(lint.dupe_journal.linter(art, cfg))
        assert scan.call_count == 2
    finally:
        Article.clear_lint_caches()


def test_narrow_duplicate_title_pages() -> None:
    first = _duplicate_article(issue="1", series="old")
    second = _duplicate_article(
        title="Fossil Mammals", issue="2", series="new", end_page="21"
    )
    assert set(lint.journal_title_page_keys(first)) & set(
        lint.journal_title_page_keys(second)
    )
    second.start_page = "11"
    assert not set(lint.journal_title_page_keys(first)) & set(
        lint.journal_title_page_keys(second)
    )
    first.title = "1. Fossil mammals"
    second.title = "2. Fossil mammals"
    second.start_page = "10"
    assert not set(lint.journal_title_page_keys(first)) & set(
        lint.journal_title_page_keys(second)
    )


def test_narrow_duplicate_author_pages() -> None:
    first = _duplicate_article(issue="1")
    second = _duplicate_article(title="Another spelling", issue=None, series="new")
    assert lint.journal_author_page_key(first) == lint.journal_author_page_key(second)
    assert lint._compatible_issues(first, second)
    second.issue = "2"
    assert not lint._compatible_issues(first, second)
    second.tags = (ArticleTag.PartialPage,)  # type: ignore[assignment]
    assert lint.journal_author_page_key(second) is None


@pytest.mark.parametrize(
    "overrides",
    [
        {"author_tags": ()},
        {"volume": None},
        {"citation_group": None},
        {"kind": ArticleKind.redirect},
        {"kind": ArticleKind.alternative_version},
        {"tags": (ArticleTag.Incomplete(),)},
        {"start_page": "in press"},
        {"type": ArticleType.CHAPTER},
    ],
)
def test_narrow_duplicate_journal_exclusions(overrides: dict[str, object]) -> None:
    article = _duplicate_article(**overrides)
    assert list(lint.journal_title_page_keys(article)) == []
    assert lint.journal_author_page_key(article) is None


def test_thesis_duplicate_authors_and_dates() -> None:
    first = _duplicate_article(type=ArticleType.THESIS)
    second = _duplicate_article(
        type=ArticleType.THESIS,
        year="2000-05",
        title="Fossil mammals",
        citation_group=None,
    )
    assert lint.thesis_duplicate_key(first) == lint.thesis_duplicate_key(second)
    second.year = "2000-2001"
    assert lint.thesis_duplicate_key(first) != lint.thesis_duplicate_key(second)
    second.type = ArticleType.BOOK
    assert lint.thesis_duplicate_key(second) is None
    first.author_tags = ()  # type: ignore[assignment]
    assert lint.thesis_duplicate_key(first) is None


def test_duplicate_authors_resolve_redirects_and_exclude_anonymous() -> None:
    from taxonomy.db.models.person import AuthorTag

    article = _duplicate_article()
    author = article.get_authors()[0]
    redirect = Person.virtual(
        family_name="Old spelling", type=PersonType.hard_redirect, target=author
    )
    redirect._clirm_virtual_values["id"] = 102
    other = _duplicate_article(author_tags=(AuthorTag.Author(redirect),))
    assert lint.journal_author_page_key(article) == lint.journal_author_page_key(other)
    author.family_name = "Anonymous"
    assert lint.journal_author_page_key(other) is None
