from pathlib import Path
from unittest.mock import Mock, call

import pytest

from taxonomy import getinput, shell
from taxonomy.db import models
from taxonomy.db.constants import (
    AgeClass,
    ArticleKind,
    CoverageLevel,
    Group,
    NomenclatureStatus,
    Rank,
    Status,
)
from taxonomy.db.models import Article, Name, Taxon, TypeTag
from taxonomy.db.models.article import folder_validator, set_path
from taxonomy.db.models.article.article import ArticleTag
from taxonomy.db.models.name.required_fields import Requiredness
from taxonomy.db.models.tags import TaxonTag


@pytest.mark.parametrize("queue", ["root", "lint", "both"])
def test_fix_folders(monkeypatch: pytest.MonkeyPatch, queue: str) -> None:
    mammalia = Taxon.virtual(
        valid_name="Mammalia", rank=Rank.class_, age=AgeClass.extant, parent=None
    )
    mus = Taxon.virtual(
        valid_name="Mus", rank=Rank.genus, age=AgeClass.extant, parent=mammalia
    )
    validator = folder_validator.FolderValidator(
        [mammalia, mus], [], [], [("Mammalia", "Mus"), ("Mus",)]
    )

    def make_article(
        path: str | None,
        *,
        name: str = "Mus.pdf",
        tags: tuple[ArticleTag, ...] = (),
        kind: ArticleKind = ArticleKind.electronic,
    ) -> Article:
        return Article.virtual(name=name, title=None, kind=kind, path=path, tags=tags)

    root = make_article(None)
    ignored = make_article("Mammalia")
    manual = make_article(None, name="Unknown.pdf")
    suppressed = make_article("Mammalia", tags=(ArticleTag.IgnoreLint("folder"),))
    clean = make_article("Mus")
    nofile = make_article("NOFILE")
    unbacked = make_article(None, kind=ArticleKind.reference)
    query = Mock()
    query.filter.return_value = query
    query.order_by.return_value = [
        root,
        ignored,
        manual,
        suppressed,
        clean,
        nofile,
        unbacked,
    ]
    monkeypatch.setattr(Article, "select_valid", lambda: query)
    monkeypatch.setattr(folder_validator, "get_validator", Mock(return_value=validator))
    reviews: list[tuple[Article, str, tuple[str, ...]]] = []
    if queue != "lint":
        reviews.append((root, "y", ("y", "n", "c")))
    if queue != "root":
        reviews.append((ignored, "n", ("y", "n", "c", "i")))
    if queue != "lint":
        reviews.append((manual, "c", ("n", "c")))
    answers = Mock(side_effect=[queue, *(answer for _, answer, _ in reviews)])
    choose_destination = Mock(return_value=("Mammalia", "Mus"))
    manual_picker = Mock(return_value=False)
    write_launcher = Mock()
    display = Mock()
    monkeypatch.setattr(getinput, "get_with_completion", answers)
    monkeypatch.setattr(getinput, "choose_one", choose_destination)
    monkeypatch.setattr(set_path, "folder_suggestions", manual_picker)
    monkeypatch.setattr(Article, "write_launcher", write_launcher)
    monkeypatch.setattr(Article, "display", lambda art: display(art))

    shell.fix_folders()

    queue_prompt, *article_prompts = answers.call_args_list
    assert queue_prompt.args[0] == ("root", "lint", "both")
    assert queue_prompt.kwargs["default"] == "both"
    for prompt, (_, _, options) in zip(article_prompts, reviews, strict=True):
        assert prompt.args[0] == options
        if "y" in options:
            assert prompt.args[1].startswith("Choose a suggested folder (y)")
        assert ("Add IgnoreLint (i)" in prompt.args[1]) == ("i" in options)
        prompt.kwargs["callbacks"]["d"]()
    assert display.call_args_list == [call(art) for art, _, _ in reviews]
    assert ignored.path == suppressed.path == "Mammalia"
    assert ignored.tags == ()
    if queue == "lint":
        assert root.path is None
        choose_destination.assert_not_called()
        manual_picker.assert_not_called()
        write_launcher.assert_not_called()
    else:
        assert choose_destination.call_args.args[0] == [("Mammalia", "Mus"), ("Mus",)]
        assert root.path == "Mammalia/Mus"
        manual_picker.assert_called_once_with(manual, allow_skip=True)
        assert write_launcher.call_args_list == [
            call(previous=Path("Mus.pdf.taxonomy")),
            call(previous=Path("Unknown.pdf.taxonomy")),
        ]


@pytest.mark.parametrize("comment", ["Historical collection", ""])
def test_fix_folders_ignore_lint_prompts_for_comment(
    monkeypatch: pytest.MonkeyPatch, comment: str
) -> None:
    art = Article.virtual(
        name="Mus.pdf",
        title=None,
        kind=ArticleKind.electronic,
        path="Mammalia",
        tags=(),
    )
    validator = Mock()
    validator.validate.return_value = [
        folder_validator.Finding("region_mismatch", "Geography needs review")
    ]
    query = Mock()
    query.filter.return_value = query
    query.order_by.return_value = [art]
    answers = Mock(side_effect=["lint", "i"])
    comment_prompt = Mock(return_value=comment)
    monkeypatch.setattr(Article, "select_valid", lambda: query)
    monkeypatch.setattr(folder_validator, "get_validator", Mock(return_value=validator))
    monkeypatch.setattr(getinput, "get_with_completion", answers)
    monkeypatch.setattr(getinput, "get_line", comment_prompt)

    shell.fix_folders()

    assert answers.call_args.args[0] == ("n", "c", "i")
    comment_prompt.assert_called_once_with("IgnoreLint comment (blank to cancel)> ")
    assert art.path == "Mammalia"
    if comment:
        assert art.tags == (ArticleTag.IgnoreLint("folder", comment=comment),)
        answers.reset_mock(side_effect=True)
        answers.side_effect = ["lint"]
        shell.fix_folders()
        assert answers.call_count == 1
    else:
        assert art.tags == ()


def test_fix_folders_skips_stale_suggestion_after_callback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    art = Article.virtual(
        name="Mus.pdf", title=None, kind=ArticleKind.electronic, path=None
    )
    validator = Mock()
    validator.validate.return_value = [
        folder_validator.Finding("folder_too_broad", "Move to Mus", (("Mus",),))
    ]
    query = Mock()
    query.filter.return_value = query
    query.order_by.return_value = [art]
    change_folder = Mock(side_effect=lambda: setattr(art, "path", "Other"))
    monkeypatch.setattr(Article, "select_valid", lambda: query)
    monkeypatch.setattr(folder_validator, "get_validator", Mock(return_value=validator))
    monkeypatch.setattr(Article, "change_folder", change_folder)

    def answer(
        options: tuple[str, ...],
        *args: object,
        callbacks: getinput.CallbackMap = {},
        **kwargs: object,
    ) -> str:
        if "root" in options:
            return "root"
        callbacks["change_folder"]()
        return "y"

    monkeypatch.setattr(getinput, "get_with_completion", answer)
    shell.fix_folders()

    assert art.path == "Other"
    change_folder.assert_called_once_with()


def _location(
    name: str,
    *,
    region_name: str = "Country",
    recent: bool = True,
    tags: tuple[models.tags.LocationTag, ...] = (),
    coordinates: bool = False,
) -> models.Location:
    period = models.Period.virtual(name="Recent" if recent else "Jurassic")
    return models.Location.virtual(
        name=name,
        region=models.Region.virtual(name=region_name),
        min_period=period,
        max_period=period,
        tags=tags,
        latitude="1°N" if coordinates else None,
        longitude="2°E" if coordinates else None,
    )


def test_report_missing_requiredness_scope_counts_and_options(
    capsys: pytest.CaptureFixture[str],
) -> None:
    def make_pending_name(label: str, coverage: CoverageLevel) -> Name:
        return Name.virtual(
            root_name=label,
            group=Group.species,
            status=Status.valid,
            nomenclature_status=NomenclatureStatus.available,
            taxon=Taxon.virtual(
                valid_name=label,
                rank=Rank.genus,
                age=AgeClass.extant,
                tags=(TaxonTag.Coverage(coverage),),
            ),
            year="2000",
            original_rank=Rank.species,
            original_citation=models.Article.virtual(
                name="original.pdf", kind=ArticleKind.electronic, tags=()
            ),
            type_tags=(),
            tags=(),
        )

    high = make_pending_name("Covered", CoverageLevel.high)
    low = make_pending_name("Incidental", CoverageLevel.low)
    result = shell.report_missing_requiredness([high, low], include_fields=False)
    assert result == {
        "type tag EtymologyDetail": [high],
        "type tag SpecimenDetail": [high],
    }
    output = capsys.readouterr().out
    assert "1/1 names" in output
    assert "2 missing obligations" in output
    result = shell.report_missing_requiredness(
        [high, low], high_coverage_only=False, include_fields=False, show_names=True
    )
    assert result["type tag EtymologyDetail"] == [high, low]
    output = capsys.readouterr().out
    assert "2/2 names" in output
    assert "4 missing obligations" in output
    assert "Incidental" in output
    result = shell.report_missing_requiredness(
        [high], levels=(Requiredness.desired,), include_type_tags=False
    )
    assert "field type_specimen" in result
    assert not any(label.startswith("type tag") for label in result)


def _name(
    type_locality: models.Location | None,
    age: AgeClass,
    *,
    locality_required: bool = True,
    imprecise: bool = False,
    group: Group = Group.species,
) -> Name:
    return Name.virtual(
        status=Status.valid,
        nomenclature_status=(
            NomenclatureStatus.available
            if locality_required
            else NomenclatureStatus.informal
        ),
        group=group,
        taxon=Taxon.virtual(age=age),
        type_locality=type_locality,
        type_tags=(TypeTag.ImpreciseLocality(),) if imprecise else (),
        original_name=None,
        corrected_original_name=None,
        author_tags=(),
        year=None,
        original_citation=None,
        verbatim_citation=None,
        collection=None,
        type_specimen=None,
    )


def test_type_locality_summary_labels_are_independent_of_tree() -> None:
    missing = _name(None, AgeClass.fossil, locality_required=False)
    regionwide = _name(
        _location("Country", coordinates=True), AgeClass.extant, imprecise=True
    )
    fossil_unplaced = _name(
        _location(
            "Unknown bed", recent=False, tags=(models.tags.LocationTag.Unplaced(),)
        ),
        AgeClass.fossil,
    )

    assert shell._type_locality_summary_labels(missing) == {
        "type_locality_set": False,
        "type_locality_required": False,
        "taxon_age": "fossil",
    }
    assert shell._type_locality_summary_labels(regionwide) == {
        "type_locality_set": True,
        "location_age": "Recent",
        "location_kind": "regionwide",
        "imprecise_locality": True,
        "coordinates_set": True,
    }
    assert shell._type_locality_summary_labels(fossil_unplaced) == {
        "type_locality_set": True,
        "location_age": "fossil",
        "location_kind": "Unplaced",
        "imprecise_locality": False,
        "coordinates_set": False,
    }


def test_type_locality_summary_lines() -> None:
    names = [
        _name(None, AgeClass.extant, locality_required=False),
        _name(None, AgeClass.fossil, locality_required=False),
        _name(None, AgeClass.extant),
        _name(_location("Country"), AgeClass.extant, imprecise=True),
        _name(
            _location("Broad area", tags=(models.tags.LocationTag.General,)),
            AgeClass.extant,
        ),
        _name(
            _location("Unknown site", tags=(models.tags.LocationTag.Unplaced(),)),
            AgeClass.extant,
        ),
        _name(_location("Exact site", coordinates=True), AgeClass.extant),
        _name(
            _location("Country", recent=False, tags=(models.tags.LocationTag.General,)),
            AgeClass.fossil,
        ),
        _name(
            _location(
                "Unknown bed", recent=False, tags=(models.tags.LocationTag.Unplaced(),)
            ),
            AgeClass.fossil,
        ),
        _name(_location("Country", recent=False), AgeClass.fossil),
    ]

    assert shell._type_locality_summary_lines(names) == [
        "Of 10 names (100.0% of total):",
        "- 3 names (30.0% of total): type locality not set",
        "  - 2 names (20.0% of total): type locality not required",
        "    - 1 name (10.0% of total): fossil or ichnotaxon",
        "    - 1 name (10.0% of total): extant or recently extinct",
        "  - 1 name (10.0% of total): type locality required",
        "    - 0 names (0.0% of total): fossil or ichnotaxon",
        "    - 1 name (10.0% of total): extant or recently extinct",
        "- 7 names (70.0% of total): type locality set",
        "  - 4 names (40.0% of total): Recent location",
        "    - 1 name (10.0% of total): regionwide location",
        "      - 1 name (10.0% of total): ImpreciseLocality tag set",
        "      - 0 names (0.0% of total): no ImpreciseLocality tag",
        "    - 1 name (10.0% of total): General location",
        "      - 0 names (0.0% of total): ImpreciseLocality tag set",
        "      - 1 name (10.0% of total): no ImpreciseLocality tag",
        "    - 1 name (10.0% of total): Unplaced location",
        "    - 0 names (0.0% of total): partial type localities",
        "    - 1 name (10.0% of total): precise location",
        "      - 1 name (10.0% of total): coordinates set",
        "      - 0 names (0.0% of total): coordinates not set",
        "  - 3 names (30.0% of total): fossil location (all non-Recent locations)",
        "    - 1 name (10.0% of total): General location",
        "    - 1 name (10.0% of total): Unplaced location",
        "    - 0 names (0.0% of total): partial type localities",
        "    - 1 name (10.0% of total): other location",
    ]


def test_type_locality_summary_lines_empty() -> None:
    lines = shell._type_locality_summary_lines([])

    assert lines[0] == "Of 0 names (0.0% of total):"
    assert all("(0.0% of total)" in line for line in lines)


def test_type_locality_summary_filters_taxon_names_to_species_group(
    capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    species_name = _name(None, AgeClass.extant, locality_required=False)
    genus_name = _name(
        None, AgeClass.extant, locality_required=False, group=Group.genus
    )
    taxon = Taxon.virtual(age=AgeClass.extant)
    monkeypatch.setattr(Taxon, "all_names", lambda _self: {species_name, genus_name})

    shell.type_locality_summary(taxon)

    assert capsys.readouterr().out.startswith("Of 1 name (100.0% of total):\n")
