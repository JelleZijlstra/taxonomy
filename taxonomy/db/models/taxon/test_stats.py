from unittest.mock import patch

import pytest

from taxonomy.db.constants import AgeClass, Group, NomenclatureStatus, Status
from taxonomy.db.models import Name, Person, Taxon
from taxonomy.db.models.person import AuthorTag


@pytest.fixture
def taxon() -> Taxon:
    return Taxon.virtual(age=AgeClass.extant)


@pytest.fixture
def name(taxon: Taxon) -> Name:
    return Name.virtual(
        group=Group.high,
        root_name="Example",
        status=Status.valid,
        nomenclature_status=NomenclatureStatus.available,
        taxon=taxon,
        author_tags=(),
        type_tags=(),
    )


@pytest.mark.parametrize("has_authors", [False, True])
def test_stats_author_tags(
    taxon: Taxon, name: Name, capsys: pytest.CaptureFixture[str], *, has_authors: bool
) -> None:
    if has_authors:
        name.author_tags = (AuthorTag.Author(Person.virtual(family_name="Example")),)  # type: ignore[assignment]
    with patch.object(Taxon, "all_names", return_value=[name]):
        result = taxon.stats(focus_field="author_tags")

    if has_authors:
        assert result["author_tags"] == (100.0, 1, 1)
        assert capsys.readouterr().out == ""
    else:
        assert result["author_tags"] == (0.0, 0, 1)
        assert capsys.readouterr().out == "author_tags: 0 of 1 (0.00%)\n"


def test_stats_excludes_disallowed_fields(taxon: Taxon, name: Name) -> None:
    name.nomenclature_status = NomenclatureStatus.informal
    with patch.object(Taxon, "all_names", return_value=[name]):
        result = taxon.stats()

    assert "author_tags" not in result
    assert "year" not in result
    assert "original_name" in result


def test_stats_overall_counts_and_focus(
    taxon: Taxon, name: Name, capsys: pytest.CaptureFixture[str]
) -> None:
    with patch.object(Taxon, "all_names", return_value=[name]):
        result = taxon.stats(focus_field="score")

    assert result["total"] == 1
    fields = [
        value
        for key, value in result.items()
        if key not in {"total", "score"} and isinstance(value, tuple)
    ]
    filled = sum(value[1] for value in fields)
    required = sum(value[2] for value in fields)
    assert 0 < filled < required
    score = filled / required * 100
    assert result["score"] == (score, filled, required)
    assert capsys.readouterr().out == f"Overall score: {score:.2f}\n"


@pytest.mark.parametrize("empty", [False, True])
def test_stats_graphical_score(
    taxon: Taxon, name: Name, capsys: pytest.CaptureFixture[str], *, empty: bool
) -> None:
    with (
        patch.object(Taxon, "all_names", return_value=[] if empty else [name]),
        patch("taxonomy.getinput.print_scores") as print_scores,
    ):
        result = taxon.stats(graphical=True, focus_field="score")

    score = result["score"]
    assert isinstance(score, tuple)
    print_scores.assert_called_once_with([("score", score[0] / 100)])
    assert capsys.readouterr().out == ""
    if empty:
        assert result == {"total": 0, "score": (0.0, 0, 0)}


def test_stats_passes_filters(taxon: Taxon) -> None:
    excluded = Taxon.virtual(age=AgeClass.fossil)
    with patch.object(Taxon, "all_names", return_value=[]) as all_names:
        taxon.stats(age=AgeClass.extant, min_year=1900, exclude=[excluded])

    all_names.assert_called_once_with(
        age=AgeClass.extant, min_year=1900, exclude=[excluded]
    )
