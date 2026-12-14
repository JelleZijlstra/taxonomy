from datetime import date

import pytest

from taxonomy.db.constants import Group, Rank, Status
from taxonomy.db.models.article import Article
from taxonomy.db.models.base import LintConfig
from taxonomy.db.models.name import Name, NameTag
from taxonomy.db.models.name.lint.other import infer_reranking

from .lint import (
    NameWithPriority,
    _known_acyclic_taxa,
    _switch_basename_issue,
    check_parent_cycle,
    get_conservative_expected_base_name,
)
from .taxon import Taxon


def test_switch_basename_issue_updates_name_cycle_and_valid_name() -> None:
    taxon = Taxon.virtual(rank=Rank.genus, valid_name="Old")
    old_base = Name.virtual(
        root_name="Old", group=Group.genus, status=Status.valid, taxon=taxon
    )
    new_base = Name.virtual(
        root_name="New", group=Group.genus, status=Status.synonym, taxon=taxon
    )
    taxon.base_name = old_base

    issue = _switch_basename_issue("switch base name", taxon, new_base)

    assert issue.fix is not None
    assert issue.fix.is_virtual_safe is True
    assert issue.fix.apply() is True
    assert taxon.base_name is new_base
    assert taxon.valid_name == "New"
    assert old_base.status is Status.synonym
    assert new_base.status is Status.valid
    assert issue.fix.apply() is False


def test_switch_shared_basename_changes_only_taxon_reference() -> None:
    owner = Taxon.virtual(rank=Rank.genus, valid_name="Shared")
    taxon = Taxon.virtual(rank=Rank.genus, valid_name="Shared")
    old_base = Name.virtual(
        root_name="Shared", group=Group.genus, status=Status.valid, taxon=owner
    )
    new_base = Name.virtual(
        root_name="Replacement", group=Group.genus, status=Status.synonym, taxon=owner
    )
    taxon.base_name = old_base

    issue = _switch_basename_issue("switch shared base name", taxon, new_base)

    assert issue.fix is not None
    assert issue.fix.apply() is True
    assert taxon.base_name is new_base
    assert taxon.valid_name == "Shared"
    assert old_base.status is Status.valid
    assert new_base.status is Status.synonym


def test_parent_cycle_reuses_known_acyclic_path() -> None:
    _known_acyclic_taxa.clear()
    root = Taxon.virtual(rank=Rank.order, valid_name="Root")
    parent = Taxon.virtual(rank=Rank.family, valid_name="Parent", parent=root)
    child = Taxon.virtual(rank=Rank.genus, valid_name="Child", parent=parent)

    assert list(check_parent_cycle(parent, LintConfig())) == []
    assert list(check_parent_cycle(child, LintConfig())) == []
    assert {root, parent, child} <= _known_acyclic_taxa


def test_parent_cycle_still_reports_cycle() -> None:
    _known_acyclic_taxa.clear()
    first = Taxon.virtual(rank=Rank.family, valid_name="First")
    second = Taxon.virtual(rank=Rank.genus, valid_name="Second", parent=first)
    first.parent = second

    messages = list(check_parent_cycle(first, LintConfig()))

    assert len(messages) == 1
    assert "parent cycle detected" in str(messages[0])
    assert not _known_acyclic_taxa


@pytest.mark.parametrize("usage", [True, False, None])
def test_family_group_replacement_priority(
    monkeypatch: pytest.MonkeyPatch, *, usage: bool | None
) -> None:
    taxon = Taxon.virtual(rank=Rank.family, valid_name="Orphnephilidae")
    subfamily = Taxon.virtual(rank=Rank.subfamily, valid_name="Orphnephilinae")
    old_genus = Name.virtual(group=Group.genus)
    new_genus = Name.virtual(group=Group.genus)
    old = Name.virtual(taxon=taxon, group=Group.family, type=old_genus, year="1847")
    another_old = Name.virtual(
        taxon=taxon, group=Group.family, type=old_genus, year="1860"
    )
    source = Article.virtual(year="1913")
    tags: tuple[NameTag, ...] = (
        NameTag.ReplacedFamilyGroupName(old, source),
        NameTag.ReplacedFamilyGroupName(another_old, source),
    )
    if usage is not None:
        tags += (
            NameTag.FamilyGroupPrevailingUsage(
                is_in_prevailing_usage=usage,
                source=Article.virtual(year="2000"),
                assessed_on="2026-12-14",
            ),
        )
    replacement = Name.virtual(
        taxon=taxon, group=Group.family, type=new_genus, year="1913", tags=tags
    )
    taxon.base_name = subfamily.base_name = old
    monkeypatch.setattr(
        Taxon,
        "get_names",
        lambda self: [old, another_old, replacement] if self == taxon else [],
    )

    assert replacement.get_date_object() == date(1913, 12, 31)
    assert replacement.get_priority_date() == date(1847 if usage else 1913, 12, 31)
    assert replacement.has_priority_over(old) is bool(usage)
    assert old.has_priority_over(replacement) is not bool(usage)
    assert NameWithPriority.from_name(replacement).dominates(
        NameWithPriority.from_name(old)
    ) is bool(usage)
    expected = replacement if usage else old
    assert get_conservative_expected_base_name(taxon) == expected
    assert get_conservative_expected_base_name(subfamily) == expected


def test_replacement_with_same_type_requires_review(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    taxon = Taxon.virtual(rank=Rank.family)
    genus = Name.virtual(group=Group.genus)
    genus_variant = Name.virtual(group=Group.genus, tags=(NameTag.VariantOf(genus),))
    old = Name.virtual(taxon=taxon, group=Group.family, type=genus_variant, year="1847")
    tag = NameTag.ReplacedFamilyGroupName(old, Article.virtual(year="1913"))
    replacement = Name.virtual(
        taxon=taxon,
        group=Group.family,
        type=genus,
        year="1913",
        original_name="Replacementidae",
        tags=(
            tag,
            NameTag.FamilyGroupPrevailingUsage(
                is_in_prevailing_usage=True,
                source=Article.virtual(year="2000"),
                assessed_on="2026-12-14",
            ),
        ),
    )

    class Names(list[Name]):
        def filter(self, _condition: object) -> Names:
            return self

    monkeypatch.setattr(Taxon, "get_names", lambda self: Names([old, replacement]))
    assert not list(replacement.get_names_taking_priority())
    assert list(infer_reranking.linter(replacement, LintConfig())) == [
        "Article 40.2 predecessor has the same resolved type genus and needs review under Article 35.4 before inferring a reranking"
    ]


def test_legacy_priority_until_replacement_is_migrated() -> None:
    old = Name.virtual(group=Group.family, year="1847")
    legacy = NameTag.TakesPriorityOf(old, is_in_prevailing_usage=True)
    replacement = Name.virtual(group=Group.family, year="1913", tags=(legacy,))
    assert replacement.get_priority_date() == date(1847, 12, 31)

    replacement.tags = (
        legacy,
        NameTag.ReplacedFamilyGroupName(old, Article.virtual(year="1913")),
    )
    assert replacement.get_priority_date() == date(1913, 12, 31)
