from collections.abc import Callable

import pytest

from taxonomy.db.constants import EmendationJustification, NomenclatureStatus
from taxonomy.db.models.article import Article
from taxonomy.db.models.base import LintConfig

from .lint.tags import _check_all_tags, _check_same_citation_tag, check_tags_for_name
from .name import Name, NameTag


@pytest.mark.parametrize(
    "make_tag",
    [
        NameTag.IncorrectSubsequentSpellingOf,
        NameTag.UnjustifiedEmendationOf,
        lambda name: NameTag.JustifiedEmendationOf(
            name, EmendationJustification.inadvertent_error
        ),
        NameTag.AsEmendedBy,
        NameTag.VariantOf,
        NameTag.SubsequentUsageOf,
        NameTag.MandatoryChangeOf,
        NameTag.UnavailableVersionOf,
    ],
)
@pytest.mark.parametrize(
    ("source_kind", "target_kind", "expected_count"),
    [
        ("same", "same", 1),
        ("same", "different", 0),
        ("same", None, 0),
        (None, "same", 0),
        (None, None, 0),
    ],
)
def test_same_citation_tags(
    make_tag: Callable[[Name], NameTag],
    source_kind: str | None,
    target_kind: str | None,
    expected_count: int,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(Name, "__str__", lambda _: "target name")
    parent = Article.virtual(name="volume")
    # Even papers with the same date and parent are distinct publications.
    articles = {
        "same": Article.virtual(name="first", year="1900", parent=parent),
        "different": Article.virtual(name="second", year="1900", parent=parent),
        None: None,
    }
    target = Name.virtual(original_citation=articles[target_kind])
    tag = make_tag(target)
    name = Name.virtual(original_citation=articles[source_kind], tags=(tag,))
    checker = _check_same_citation_tag(tag, name, LintConfig(autofix=True))
    issues = [next(checker) for _ in range(expected_count)]
    with pytest.raises(StopIteration) as exc:
        next(checker)
    assert exc.value.value == tag
    assert name.tags == (tag,)
    if expected_count:
        assert issues == [
            f"{type(tag).__name__} target target name has the same original citation"
        ]


@pytest.mark.parametrize(
    "make_tag",
    [
        NameTag.IncorrectOriginalSpellingOf,
        NameTag.NameCombinationOf,
        NameTag.RerankingOf,
        NameTag.MisidentificationOf,
        NameTag.NomenNovumFor,
        NameTag.PrimaryHomonymOf,
        NameTag.SecondaryHomonymOf,
        NameTag.TakesPriorityOf,
        NameTag.NomenOblitum,
    ],
)
def test_same_citation_allowed_for_other_relationships(
    make_tag: Callable[[Name], NameTag],
) -> None:
    article = Article.virtual(name="source")
    target = Name.virtual(original_citation=article)
    tag = make_tag(target)
    name = Name.virtual(original_citation=article, tags=(tag,))
    assert list(_check_same_citation_tag(tag, name, LintConfig())) == []


def test_same_citation_reported_by_tags_lint_without_fix(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(Name, "__str__", lambda _: "target name")
    article = Article.virtual(name="source")
    target = Name.virtual(original_citation=article)
    tag = NameTag.MandatoryChangeOf(target, comment="Preserve this evidence")
    name = Name.virtual(original_citation=article, tags=(tag,))
    assert list(check_tags_for_name.linter(name, LintConfig(autofix=True))) == [
        "MandatoryChangeOf target target name has the same original citation"
    ]
    assert name.tags == (tag,)


def test_conserved_justified_emendation_is_available() -> None:
    opinion = Article.virtual(name="ICZN Opinion")
    name = Name.virtual(nomenclature_status=NomenclatureStatus.justified_emendation)
    assert list(_check_all_tags(NameTag.Conserved(opinion), name, LintConfig())) == []
