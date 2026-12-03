from types import SimpleNamespace
from typing import cast
from unittest.mock import Mock, call

import pytest

from taxonomy.db import constants
from taxonomy.db.models.article import Article
from taxonomy.db.models.base import LintConfig
from taxonomy.db.models.citation_group.cg import (
    CitationGroup,
    CitationGroupStatus,
    CitationGroupTag,
)
from taxonomy.db.models.citation_group.lint import add_have_identifier_tags
from taxonomy.db.models.lint_types import LintIssue


def test_create_interactively_prompts_for_type_and_opens_editor(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    getter = Mock()
    getter.get_one_key.return_value = "Journal of Examples"
    get_value_for_field = Mock(side_effect=[None, constants.ArticleType.JOURNAL])
    created = Mock()
    create = Mock(return_value=created)
    lifecycle = Mock()
    lifecycle.attach_mock(created.fill_required_fields, "fill_required_fields")
    lifecycle.attach_mock(created.edit, "edit")
    monkeypatch.setattr(CitationGroup, "getter", Mock(return_value=getter))
    monkeypatch.setattr(
        CitationGroup, "get_value_for_field_on_class", get_value_for_field
    )
    monkeypatch.setattr(CitationGroup, "create", create)

    result = CitationGroup.create_interactively()

    getter.get_one_key.assert_called_once_with("name> ", allow_empty=False)
    assert get_value_for_field.call_args_list == [call("type"), call("type")]
    create.assert_called_once_with(
        name="Journal of Examples", type=constants.ArticleType.JOURNAL
    )
    assert lifecycle.mock_calls == [call.fill_required_fields(), call.edit()]
    assert result is created


def test_create_interactively_uses_provided_type(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    get_value_for_field = Mock()
    created = Mock()
    create = Mock(return_value=created)
    monkeypatch.setattr(
        CitationGroup, "get_value_for_field_on_class", get_value_for_field
    )
    monkeypatch.setattr(CitationGroup, "create", create)

    result = CitationGroup.create_interactively(
        "Example City", type=constants.ArticleType.BOOK
    )

    get_value_for_field.assert_not_called()
    create.assert_called_once_with(name="Example City", type=constants.ArticleType.BOOK)
    created.fill_required_fields.assert_called_once_with()
    created.edit.assert_called_once_with()
    assert result is created


def test_delete_rejects_any_valid_direct_backreference() -> None:
    field = SimpleNamespace(
        model_cls=SimpleNamespace(__name__="Book"), name="citation_group_id"
    )
    book = SimpleNamespace(id=1)
    group = cast(
        CitationGroup,
        SimpleNamespace(get_direct_backrefs=lambda: iter(((field, book),))),
    )

    with pytest.raises(AssertionError, match=r"Book\.citation_group_id"):
        CitationGroup.delete(group)


def test_delete_without_direct_backreferences() -> None:
    group = cast(
        CitationGroup,
        SimpleNamespace(
            status=CitationGroupStatus.normal, get_direct_backrefs=lambda: iter(())
        ),
    )

    CitationGroup.delete(group)

    assert group.status is CitationGroupStatus.deleted


@pytest.mark.parametrize(
    ("coverage", "existing", "expected"),
    [
        ({2020: (5, 5), 2021: (1, 1), 2022: (5, 5)}, None, (2020, 2022)),
        ({2020: (5, 5), 2021: (0, 3), 2022: (5, 5)}, None, None),
        ({2020: (5, 6), 2021: (5, 5)}, None, None),
        ({2020: (5, 5), 2022: (5, 5)}, None, None),
        ({2020: (5, 5), 2021: (5, 5)}, (2018, 2019), (2018, 2021)),
        ({2020: (5, 5), 2021: (5, 5)}, (2015, 2018), (2015, 2018)),
    ],
)
def test_identifier_requirement_needs_continuous_coverage(
    monkeypatch: pytest.MonkeyPatch,
    coverage: dict[int, tuple[int, int]],
    existing: tuple[int, int] | None,
    expected: tuple[int, int] | None,
) -> None:
    doi = constants.ArticleIdentifier.doi
    tags = (
        ()
        if existing is None
        else (
            CitationGroupTag.MustHaveIdentifier(
                doi, min_year=existing[0], max_year=existing[1]
            ),
        )
    )
    group = CitationGroup.virtual(type=constants.ArticleType.JOURNAL, tags=tags)
    articles = [
        Article.virtual(
            year=str(year), doi="10.1234/example" if index < found else None
        )
        for year, (found, total) in coverage.items()
        for index in range(total)
    ]
    monkeypatch.setattr(CitationGroup, "get_articles", lambda self: iter(articles))

    for issue in add_have_identifier_tags.linter(group, LintConfig()):
        assert isinstance(issue, LintIssue) and issue.fix is not None
        issue.fix.apply()

    (may,) = group.get_tags(group.tags, CitationGroupTag.MayHaveIdentifier)
    assert may.identifier is doi and may.min_year is None and may.max_year is None
    must = list(group.get_tags(group.tags, CitationGroupTag.MustHaveIdentifier))
    if expected is None:
        assert not must
    else:
        (requirement,) = must
        assert requirement.identifier is doi
        assert (requirement.min_year, requirement.max_year) == expected


def test_inferred_requirement_stays_within_existing_may_range(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    doi = constants.ArticleIdentifier.doi
    may = CitationGroupTag.MayHaveIdentifier(doi, min_year=2021)
    group = CitationGroup.virtual(type=constants.ArticleType.JOURNAL, tags=(may,))
    articles = [
        Article.virtual(year=year, doi="10.1234/example")
        for year in ("2020", "2021")
        for _ in range(5)
    ]
    monkeypatch.setattr(CitationGroup, "get_articles", lambda self: iter(articles))

    assert list(add_have_identifier_tags.linter(group, LintConfig())) == []
