from unittest.mock import Mock

import pytest

from taxonomy.apis import bhl, issn_registry, nlmcatalog
from taxonomy.db.constants import ArticleType
from taxonomy.db.issn import is_valid_issn, normalize_issn
from taxonomy.db.models.base import LintConfig, LintResource
from taxonomy.db.models.citation_group import CitationGroup, lint
from taxonomy.db.models.citation_group import CitationGroupTag as T
from taxonomy.db.models.lint_types import LintIssue


def group(name: str, *tags: T) -> CitationGroup:
    return CitationGroup.virtual(name=name, type=ArticleType.JOURNAL, tags=tags)


@pytest.mark.parametrize(
    "value",
    [
        "0022-1503",
        "1465-7333",
        "0044-3808",
        "0003-3472",
        "0369-8467",
        "1420-9128",
        "0272-541X",
    ],
)
def test_valid_issn(value: str) -> None:
    assert is_valid_issn(value)
    assert normalize_issn(value.replace("-", "").lower()) == value


@pytest.mark.parametrize(
    "value",
    [
        "1471-8505",
        "0132-6315",
        "0022-150X",
        "0022-15X3",
        "００２２-1503",
        "00221503",
        "",
        "garbage",
    ],
)
def test_bad_issn(value: str) -> None:
    assert not is_valid_issn(value)
    cg = group("Example", T.ISSN(value))
    assert any(
        "invalid ISSN" in str(issue)
        for issue in lint.check_tags.linter(cg, LintConfig())
    )


@pytest.mark.parametrize(
    ("name", "external", "matches"),
    [
        ("Journal of Heredity", "The Journal of heredity.", True),
        ("Eclogae geologicae Helvetiae", "Swiss Journal of Geosciences", False),
        ("South American Journal of Herpetology", "Journal of Herpetology", False),
        ("Proceedings. Series A", "Proceedings. Series B", False),
        ("Example", "Example supplement", False),
        ("Example", "", False),
    ],
)
def test_title_identity(name: str, external: str, *, matches: bool) -> None:
    assert group(name).matches_metadata_title(external) is matches


def test_title_alias_is_explicit() -> None:
    assert group("Example", T.AlternativeName("Other spelling")).matches_metadata_title(
        "Other spelling."
    )


def test_successor_and_unrelated_search_hits_do_not_supply_abbreviation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cases = [
        ("Oryx", "Genes and function", "Genes Funct", ()),
        (
            "Experientia",
            "Cellular and molecular life sciences",
            "Cell Mol Life Sci",
            (),
        ),
        (
            "South American Journal of Herpetology",
            "Journal of Herpetology",
            "J Herpetol",
            (T.ISSNOnline("1937-2418"),),
        ),
    ]
    for name, wrong_title, abbr, tags in cases:
        monkeypatch.setattr(
            nlmcatalog,
            "search",
            Mock(
                return_value=(
                    nlmcatalog.CatalogRecord(
                        "1", wrong_title, abbr, (("1937-2418", "Electronic"),)
                    ),
                )
            ),
        )
        cg = group(name, *tags)
        assert list(lint.populate_abbreviated_title.linter(cg, LintConfig())) == []
        assert cg.tags == tags


def test_unique_matching_record_can_follow_wrong_first_hit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    wrong = nlmcatalog.CatalogRecord("1", "Wrong journal", "Wrong", ())
    right = nlmcatalog.CatalogRecord("2", "Journal of heredity.", "J Hered", ())
    monkeypatch.setattr(nlmcatalog, "search", Mock(return_value=(wrong, right)))
    cg = group("Journal of Heredity")
    (issue,) = lint.populate_abbreviated_title.linter(cg, LintConfig())
    assert isinstance(issue, LintIssue) and issue.fix is not None
    assert tuple(cg.tags) == ()
    issue.fix.apply()
    assert cg.tags == (T.AbbreviatedTitle("J Hered"),)


def test_ambiguous_and_out_of_period_matches_are_not_applied(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    records = (
        nlmcatalog.CatalogRecord("1", "Example", "Ex", (), 1900, 1920),
        nlmcatalog.CatalogRecord("2", "Example", "Ex", (), 1950, 9999),
    )
    monkeypatch.setattr(nlmcatalog, "search", Mock(return_value=records))
    (issue,) = lint.populate_abbreviated_title.linter(group("Example"), LintConfig())
    assert isinstance(issue, str) and "ambiguous" in issue
    assert (
        list(
            lint.populate_abbreviated_title.linter(
                group("Example", T.YearRange("1930", end="1940")), LintConfig()
            )
        )
        == []
    )
    (issue,) = lint.populate_abbreviated_title.linter(
        group("Example", T.YearRange("1900", end="1920")), LintConfig()
    )
    assert isinstance(issue, LintIssue) and issue.fix is not None


def test_all_existing_identifiers_must_agree(monkeypatch: pytest.MonkeyPatch) -> None:
    record = nlmcatalog.CatalogRecord("1", "Example", "Ex", (("0022-1503", "Print"),))
    search = Mock(return_value=(record,))
    monkeypatch.setattr(nlmcatalog, "search", search)
    cg = group("Example", T.ISSN("0022-1503"), T.ISSNOnline("1937-2418"))
    assert list(lint.populate_abbreviated_title.linter(cg, LintConfig())) == []
    assert (
        [call.kwargs for call in search.call_args_list]
        == [{"issn": "0022-1503"}, {"issn": "1937-2418"}]
    )


def test_metadata_warns_without_replacing_identifiers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    record = nlmcatalog.CatalogRecord(
        "1", "Journal of Herpetology", "J Herpetol", (("1937-2418", "Electronic"),)
    )
    monkeypatch.setattr(nlmcatalog, "search", Mock(return_value=(record,)))
    cg = group("South American Journal of Herpetology", T.ISSNOnline("1937-2418"))
    monkeypatch.setattr(
        issn_registry,
        "get_record",
        Mock(
            return_value=issn_registry.Record(
                "1937-2418", "Journal of Herpetology", "Electronic"
            )
        ),
    )
    (issue,) = lint.check_issn_metadata.linter(cg, LintConfig())
    assert "primary titles do not match" in str(issue)
    cg = group("Journal of Herpetology", T.ISSN("1937-2418"))
    (issue,) = lint.check_issn_metadata.linter(cg, LintConfig())
    assert "stored as Print" in str(issue)
    assert cg.tags == (T.ISSN("1937-2418"),)


def test_shared_issn_with_matching_record_is_not_wrong_title(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        nlmcatalog,
        "search",
        Mock(
            return_value=tuple(
                nlmcatalog.CatalogRecord(
                    str(index), name, "Ex", (("0022-1503", "Print"),)
                )
                for index, name in enumerate(("Example", "Successor"))
            )
        ),
    )
    cg = group("Example", T.ISSN("0022-1503"))
    assert list(lint.check_issn_metadata.linter(cg, LintConfig())) == []


def test_no_coverage_is_not_an_error_and_offline_does_not_query(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    search = Mock(return_value=())
    monkeypatch.setattr(nlmcatalog, "search", search)
    cg = group("Example", T.ISSN("0022-1503"))
    assert list(lint.check_issn_metadata.linter(cg, LintConfig())) == []
    search.reset_mock()
    cfg = LintConfig(available_resources=frozenset())
    assert list(lint.populate_abbreviated_title(cg, cfg)) == []
    assert list(lint.check_issn_metadata(cg, cfg)) == []
    search.assert_not_called()


def test_offline_bhl_inference_does_not_query(monkeypatch: pytest.MonkeyPatch) -> None:
    lookup = Mock(side_effect=AssertionError("offline BHL lookup"))
    monkeypatch.setattr(bhl, "get_title_to_data", lookup)
    monkeypatch.setattr(CitationGroup, "get_names", lookup)
    cg = group("Example")
    cfg = LintConfig(available_resources=frozenset({LintResource.SLOW}))
    assert list(lint.infer_bhl_biblio(cg, cfg)) == []
    assert list(lint.infer_bhl_biblio_from_children(cg, cfg)) == []
    lookup.assert_not_called()


def test_failed_external_check_preserves_ignore(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        nlmcatalog,
        "search",
        Mock(side_effect=ValueError("Incomplete NLM Catalog search")),
    )
    cg = group(
        "Example", T.IgnoreLint("abbreviated_title", comment="Previously wrong journal")
    )
    iterator = lint.populate_abbreviated_title(cg, LintConfig(autofix=True))
    assert "error running" in str(next(iterator))
    with pytest.raises(StopIteration) as stopped:
        next(iterator)
    assert stopped.value.value == {"abbreviated_title"}
    assert cg.get_tag(T.IgnoreLint) is not None
    assert cg.get_tag(T.AbbreviatedTitle) is None


@pytest.mark.parametrize("label", ["abbreviated_title", "issn_metadata"])
def test_broad_search_is_an_ignorable_warning(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], label: str
) -> None:
    monkeypatch.setattr(
        nlmcatalog,
        "search",
        Mock(side_effect=nlmcatalog.SearchTooBroadError('"Example"[Title]', 2000)),
    )
    wrapper = (
        lint.populate_abbreviated_title
        if label == "abbreviated_title"
        else lint.check_issn_metadata
    )
    cfg = LintConfig(
        autofix=False, available_resources=frozenset({LintResource.NETWORK})
    )
    cg = group("Example", T.ISSN("0022-1503"))
    (issue,) = wrapper(cg, cfg)
    assert issue.code == label
    assert "2000 candidates" in issue.message
    assert issue.fix is None
    assert cg.get_tag(T.AbbreviatedTitle) is None
    cg = group(
        "Example", *cg.tags, T.IgnoreLint(label, comment="Reviewed broad search")
    )
    iterator = wrapper(cg, cfg)
    with pytest.raises(StopIteration) as stopped:
        next(iterator)
    assert stopped.value.value == {label}
    assert cg.get_tag(T.IgnoreLint) is not None
    assert capsys.readouterr().err == ""


def test_broad_second_issn_prevents_inference_from_first(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    record = nlmcatalog.CatalogRecord(
        "1", "Example", "Ex", (("0022-1503", "Print"), ("1937-2418", "Electronic"))
    )
    monkeypatch.setattr(
        nlmcatalog,
        "search",
        Mock(
            side_effect=[
                (record,),
                nlmcatalog.SearchTooBroadError('"1937-2418"[ISSN]', 201),
            ]
        ),
    )
    cg = group("Example", T.ISSN("0022-1503"), T.ISSNOnline("1937-2418"))
    (issue,) = lint.populate_abbreviated_title.linter(cg, LintConfig())
    assert isinstance(issue, str) and "201 candidates" in issue
    assert cg.get_tag(T.AbbreviatedTitle) is None


@pytest.mark.parametrize(
    ("name", "title", "tags"),
    [
        (
            "Journal of Vector Ecology",
            "Journal of vector ecology : journal of the Society for Vector Ecology.",
            (),
        ),
        (
            "Brazilian Journal of Biology",
            "Brazilian journal of biology = Revista brasileira de biologia.",
            (),
        ),
        (
            "Hystrix, the Italian Journal of Mammalogy",
            "Hystrix : rivista di teriologia.",
            (),
        ),
        ("Man", "Man; a monthly record of anthropological science.", ()),
        ("Evolutionary Bioinformatics", "Evolutionary bioinformatics online.", ()),
        ("Iheringia", "Iheringia. Série zoologia.", ()),
        (
            "Proceedings of the Indian National Science Academy",
            "Proceedings of the Indian National Science Academy. Part A, Physical sciences.",
            (),
        ),
        (
            "Comparative Biochemistry and Physiology",
            "Comparative biochemistry and physiology. Part A, Molecular & integrative physiology.",
            (T.SeriesRegex("[AB]"),),
        ),
        (
            "Boletim do Museu Paraense Emílio Goeldi",
            "Boletim do Museu Paraense Emílio Goeldi. Ciências naturais.",
            (T.SeriesRegex("Ciências Naturais|Ciências da Terra"),),
        ),
    ],
)
def test_compatible_titles_do_not_broaden_inference(
    monkeypatch: pytest.MonkeyPatch, name: str, title: str, tags: tuple[T, ...]
) -> None:
    cg = group(name, T.ISSN("0022-1503"), *tags)
    assert cg.is_compatible_issn_title(title)
    assert not cg.matches_metadata_title(title)
    monkeypatch.setattr(
        nlmcatalog,
        "search",
        Mock(
            return_value=(
                nlmcatalog.CatalogRecord(
                    "1", title, "Wrong Scoped Abbr", (("0022-1503", "Print"),)
                ),
            )
        ),
    )
    registry = Mock(side_effect=AssertionError("Unnecessary registry request"))
    monkeypatch.setattr(issn_registry, "get_record", registry)
    assert list(lint.check_issn_metadata.linter(cg, LintConfig())) == []
    assert list(lint.populate_abbreviated_title.linter(cg, LintConfig())) == []
    registry.assert_not_called()


@pytest.mark.parametrize(
    ("name", "title", "tags"),
    [
        ("Example", "Example supplement", ()),
        ("Example", "Example. Supplement.", ()),
        ("Example", "Example : Part A", ()),
        ("Example", "Example. Series B.", (T.SeriesRegex("A"),)),
        ("Example. Part A", "Example. Part B", (T.SeriesRegex("[AB]"),)),
        ("Zoological Research", "Zoological Research: Diversity and Conservation", ()),
        ("Carolinea", "Carolinea. Beiheft.", ()),
        ("Ornis", "Ornis norvegica", ()),
        ("Experientia", "Cellular and molecular life sciences : CMLS.", ()),
        (
            "Revista brasileira de biologia",
            "Brazilian journal of biology = Revista brasileira de biologia.",
            (),
        ),
    ],
)
def test_distinct_titles_and_series_remain_distinct(
    name: str, title: str, tags: tuple[T, ...]
) -> None:
    assert not group(name, *tags).is_compatible_issn_title(title)


@pytest.mark.parametrize(
    ("name", "title", "issn"),
    [
        (
            "Hystrix, the Italian Journal of Mammalogy",
            "Hystrix : rivista di teriologia.",
            "0394-1914",
        ),
        (
            "OnLine Journal of Biological Sciences",
            "OnLine Journal of Biological Sciences",
            "1608-4217",
        ),
        (
            "Zoological Research: Diversity and Conservation",
            "Zoological Research: Diversity and Conservation",
            "2097-3772",
        ),
    ],
)
def test_registry_overrules_incorrect_nlm_medium(
    monkeypatch: pytest.MonkeyPatch, name: str, title: str, issn: str
) -> None:
    cg = group(name, T.ISSN(issn))
    monkeypatch.setattr(
        nlmcatalog,
        "search",
        Mock(
            return_value=(
                nlmcatalog.CatalogRecord("1", title, "Ex", ((issn, "Electronic"),)),
            )
        ),
    )
    registry = Mock(return_value=issn_registry.Record(issn, title, "Print"))
    monkeypatch.setattr(issn_registry, "get_record", registry)
    assert list(lint.check_issn_metadata.linter(cg, LintConfig(autofix=True))) == []
    assert cg.tags == (T.ISSN(issn),)
    registry.assert_called_once_with(issn)


def test_registry_resolves_historical_nlm_title(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cg = group("Journal of Biological Research", T.ISSNOnline("2284-0230"))
    monkeypatch.setattr(
        nlmcatalog,
        "search",
        Mock(
            return_value=(
                nlmcatalog.CatalogRecord(
                    "1",
                    "Bollettino della Società italiana di biologia sperimentale",
                    "Boll Soc Ital Biol Sper",
                    (("2284-0230", "Electronic"),),
                ),
            )
        ),
    )
    monkeypatch.setattr(
        issn_registry,
        "get_record",
        Mock(
            return_value=issn_registry.Record(
                "2284-0230", "Journal of biological research.", "Electronic"
            )
        ),
    )
    assert list(lint.check_issn_metadata.linter(cg, LintConfig())) == []
    assert list(lint.populate_abbreviated_title.linter(cg, LintConfig())) == []


def test_unconfirmed_medium_is_explicit(monkeypatch: pytest.MonkeyPatch) -> None:
    cg = group("Example", T.ISSN("0022-1503"))
    monkeypatch.setattr(
        nlmcatalog,
        "search",
        Mock(
            return_value=(
                nlmcatalog.CatalogRecord(
                    "1", "Example", "Ex", (("0022-1503", "Electronic"),)
                ),
            )
        ),
    )
    monkeypatch.setattr(
        issn_registry,
        "get_record",
        Mock(return_value=issn_registry.Record("0022-1503", "Example", None)),
    )
    (issue,) = lint.check_issn_metadata.linter(cg, LintConfig())
    assert isinstance(issue, str)
    assert "indeterminate; verify before changing" in issue
    assert cg.tags == (T.ISSN("0022-1503"),)


def test_registry_failure_preserves_ignore(monkeypatch: pytest.MonkeyPatch) -> None:
    cg = group(
        "Example", T.ISSN("0022-1503"), T.IgnoreLint("issn_metadata", comment="Review")
    )
    monkeypatch.setattr(
        nlmcatalog,
        "search",
        Mock(
            return_value=(
                nlmcatalog.CatalogRecord(
                    "1", "Example", "Ex", (("0022-1503", "Electronic"),)
                ),
            )
        ),
    )
    monkeypatch.setattr(
        issn_registry,
        "get_record",
        Mock(side_effect=ValueError("Unavailable registry")),
    )
    iterator = lint.check_issn_metadata(cg, LintConfig(autofix=True))
    assert "error running" in str(next(iterator))
    with pytest.raises(StopIteration) as stopped:
        next(iterator)
    assert stopped.value.value == {"issn_metadata"}
    assert cg.get_tag(T.IgnoreLint) is not None
