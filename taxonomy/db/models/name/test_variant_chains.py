import pytest

from taxonomy.db.constants import Group, NomenclatureStatus
from taxonomy.db.models.base import LintConfig
from taxonomy.db.models.lint_types import LintIssue
from taxonomy.db.models.taxon import Taxon

from .lint.tags import _check_variant_chain, check_tags_for_name
from .name import STATUS_TO_TAG, Name, NameTag


@pytest.fixture(autouse=True)
def simple_names(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(Name, "__str__", lambda n: n.original_name)
    monkeypatch.setattr(Name, "__repr__", lambda n: n.original_name)


def test_reranking_fix() -> None:
    genus = Name.virtual(original_name="Lepus")
    taxon = Taxon.virtual()

    def family(spelling: str, year: str, base: Name | None = None) -> Name:
        return Name.virtual(
            original_name=spelling,
            corrected_original_name=spelling,
            year=year,
            group=Group.family,
            taxon=taxon,
            type=genus,
            nomenclature_status=(
                NomenclatureStatus.available
                if base is None
                else NomenclatureStatus.reranking
            ),
            tags=(
                () if base is None else (NameTag.RerankingOf(base, comment="evidence"),)
            ),
        )

    original = family("Leporidae", "1800")
    fischer = family("Leporinorum", "1814", original)
    hemprich = family("Leporina", "1820", fischer)
    cfg = LintConfig()
    message, issue = check_tags_for_name.linter(hemprich, cfg)
    assert "should point directly to Leporidae" in str(message)
    assert isinstance(issue, LintIssue) and issue.fix is not None
    assert hemprich.get_tag_target(NameTag.RerankingOf) == fischer
    assert issue.fix.apply()
    assert hemprich.tags == (NameTag.RerankingOf(original, comment="evidence"),)
    assert list(check_tags_for_name.linter(hemprich, cfg)) == []


@pytest.mark.parametrize(
    "status",
    [
        NomenclatureStatus.reranking,
        NomenclatureStatus.name_combination,
        NomenclatureStatus.incorrect_subsequent_spelling,
        NomenclatureStatus.subsequent_usage,
        NomenclatureStatus.variant,
    ],
)
def test_repeated_variant(status: NomenclatureStatus) -> None:
    make_tag = STATUS_TO_TAG[status]
    original = Name.virtual(
        original_name="original", nomenclature_status=NomenclatureStatus.available
    )
    target = original
    for spelling in ("first", "second"):
        target = Name.virtual(
            original_name=spelling, nomenclature_status=status, tags=(make_tag(target),)
        )
    checker = _check_variant_chain(make_tag(target), Name.virtual(), LintConfig())
    assert "should point directly to original" in next(checker)
    with pytest.raises(StopIteration) as exc:
        next(checker)
    assert exc.value.value == make_tag(original)


def test_usage_preserves_specific_reranking() -> None:
    target = Name.virtual(
        nomenclature_status=NomenclatureStatus.reranking,
        tags=(NameTag.RerankingOf(Name.virtual()),),
    )
    tag = NameTag.SubsequentUsageOf(target)
    checker = _check_variant_chain(tag, Name.virtual(), LintConfig())
    with pytest.raises(StopIteration) as exc:
        next(checker)
    assert exc.value.value == tag


def test_reranking_cycle() -> None:
    name = Name.virtual(
        original_name="first", nomenclature_status=NomenclatureStatus.reranking
    )
    target = Name.virtual(
        original_name="second",
        nomenclature_status=NomenclatureStatus.reranking,
        tags=(NameTag.RerankingOf(name),),
    )
    tag = NameTag.RerankingOf(target)
    checker = _check_variant_chain(tag, name, LintConfig())
    assert "cycle" in next(checker)
    with pytest.raises(StopIteration) as exc:
        next(checker)
    assert exc.value.value == tag
