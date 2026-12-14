"""Lint steps for Taxon."""

import enum
from collections import Counter, defaultdict
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass
from datetime import date
from typing import Self

from taxonomy.db import helpers, models
from taxonomy.db.constants import AgeClass, Group, NomenclatureStatus, Rank, Status
from taxonomy.db.models.base import LintConfig
from taxonomy.db.models.lint import (
    IgnoreLint,
    Lint,
    LintFix,
    LintFixError,
    add_tag_issue,
    field_issue,
)
from taxonomy.db.models.lint_types import LintIssue, LintResult

from .taxon import Taxon


def get_ignores(taxon: Taxon) -> Iterable[IgnoreLint]:
    return taxon.get_tags(taxon.tags, models.tags.TaxonTag.IgnoreLint)


def add_ignore(taxon: Taxon, label: str, comment: str) -> None:
    taxon.add_tag(models.tags.TaxonTag.IgnoreLint(label, comment=comment))


LINT = Lint(Taxon, get_ignores, add_ignore)


@LINT.add("coverage")
def check_coverage(taxon: Taxon, cfg: LintConfig) -> Iterable[str]:
    tags = list(taxon.get_tags(taxon.tags, models.tags.TaxonTag.Coverage))
    if len(tags) > 1:
        yield f"has multiple coverage tags: {tags}"
    try:
        taxon.get_coverage()
    except ValueError as exc:
        yield str(exc)


@LINT.add("parent")
def check_parent(taxon: Taxon, cfg: LintConfig) -> Iterable[str]:
    if taxon.parent is None and (taxon.virtual_origin_id or taxon.id) != 1:
        yield f"{taxon}: missing parent"
    if taxon.parent is not None and not taxon.age.can_have_parent_of_age(
        taxon.parent.age
    ):
        yield (
            f"{taxon}: is {taxon.age!r}, but its parent {taxon.parent} is"
            f" {taxon.parent.age!r}"
        )
    parent = _first_ranked_parent(taxon.parent)
    if (
        parent is not None
        and taxon.rank is not Rank.unranked
        and taxon.rank >= parent.rank
    ):
        yield (
            f"{taxon}: is of rank {taxon.rank.name}, but parent {parent} is of rank"
            f" {parent.rank.name}"
        )


def _first_ranked_parent(taxon: Taxon | None, *, depth: int = 20) -> Taxon | None:
    if depth == 0 or taxon is None:
        return None
    if taxon.rank is not Rank.unranked:
        return taxon
    return _first_ranked_parent(taxon.parent, depth=depth - 1)


_known_acyclic_taxa: set[Taxon] = set()


@LINT.add("parent_cycle", clear_caches=_known_acyclic_taxa.clear)
def check_parent_cycle(taxon: Taxon, cfg: LintConfig) -> Iterable[str]:
    if taxon.parent is None:
        _known_acyclic_taxa.add(taxon)
        return
    current = taxon
    seen: set[Taxon] = set()
    while current is not None:
        if current in _known_acyclic_taxa:
            _known_acyclic_taxa.update(seen)
            return
        if current in seen:
            yield f"{taxon}: parent cycle detected: {current} -> {taxon}"
            return
        seen.add(current)
        current = current.parent
    _known_acyclic_taxa.update(seen)


@LINT.add("rank")
def check_rank(taxon: Taxon, cfg: LintConfig) -> Iterable[str]:
    if not taxon.rank.is_allowed_for_taxon:
        yield f"{taxon}: has disallowed rank {taxon.rank!r}"
    group = helpers.group_of_rank(taxon.rank)
    if group != taxon.base_name.group:
        yield f"{taxon}: rank {taxon.rank.name} does not match group {taxon.base_name.group.name}"


@LINT.add("base_name")
def check_base_name(taxon: Taxon, cfg: LintConfig) -> Iterable[LintResult]:
    if not taxon.base_name.status.is_base_name():
        yield f"base name has invalid status {taxon.base_name.status}"
    expected_group = helpers.group_of_rank(taxon.rank)
    if expected_group != taxon.base_name.group:
        rank = taxon.rank.name
        group = taxon.base_name.group.name
        yield f"group mismatch: rank {rank} but group {group}"
    resolved = taxon.base_name.resolve_variant(unavailable_version=False)
    if resolved != taxon.base_name:
        message = f"base name is a variant: {taxon.base_name} -> {resolved}"
        yield _switch_basename_issue(message, taxon, resolved)


@LINT.add("nominal_genus")
def check_nominal_genus(taxon: Taxon, cfg: LintConfig) -> Iterable[LintResult]:
    nominal_genus_tags = list(
        taxon.get_tags(taxon.tags, models.tags.TaxonTag.NominalGenus)
    )
    if len(nominal_genus_tags) > 1:
        yield f"has multiple nominal genus tags: {nominal_genus_tags}"
    elif len(nominal_genus_tags) == 1:
        nominal_genus = nominal_genus_tags[0].genus
        if nominal_genus.group is not Group.genus:
            yield f"nominal genus {nominal_genus} is not a genus"
    if (
        taxon.base_name.group is Group.species
        and taxon.base_name.status is Status.valid
        and not nominal_genus_tags
        and not taxon.has_parent_of_rank(Rank.genus)
    ):
        orig_nam = taxon.base_name.corrected_original_name
        if orig_nam:
            orig_genus, *_ = orig_nam.split()
            candidates = list(
                models.Name.select_valid().filter(
                    models.Name.group == Group.genus,
                    models.Name.root_name == orig_genus,
                )
            )
            if len(candidates) == 1:
                tag = models.tags.TaxonTag.NominalGenus(genus=candidates[0])
                yield add_tag_issue(
                    f"adding NominalGenus tag: {candidates[0]}", taxon, tag
                )
                return
        if taxon.is_high_coverage():
            yield "should have NominalGenus tag"


@LINT.add("valid_name")
def check_valid_name(taxon: Taxon, cfg: LintConfig) -> Iterable[LintResult]:
    computed = taxon.compute_valid_name()
    if computed is None or taxon.valid_name == computed:
        return
    message = (
        f"{taxon}: valid name mismatch: {taxon.valid_name} (actual) vs."
        f" {computed} (computed)"
    )
    # For species-group taxa, we always trust the computed name. Usually these
    # have been reassigned to a different genus, or changed between species and
    # subspecies, or they have become nomina dubia (in which case we use the
    # corrected original name). For family-group names we don't always trust the
    # computed name, because stems may be arbitrary.
    can_fix = taxon.base_name.group == Group.species or taxon.is_nominate_subgenus()
    if can_fix:
        yield field_issue(message, taxon, "valid_name", computed)
    else:
        yield message


@LINT.add("basal_tags")
def check_basal_tags(taxon: Taxon, cfg: LintConfig) -> Iterable[str]:
    has_is = taxon.has_tag(models.tags.TaxonTag.IncertaeSedis)
    has_basal = taxon.has_tag(models.tags.TaxonTag.Basal)
    if has_is and has_basal:
        yield "has both IncertaeSedis and Basal tags"
    if taxon.needs_basal_tag():
        if not has_is and not has_basal:
            yield (
                f"parent taxon {taxon.parent} has higher-ranked children,"
                " but child lacks 'incertae sedis' or 'basal' tag"
            )
    else:
        if has_is:
            yield "has unnecessary IncertaeSedis tag"
        if has_basal:
            yield "has unnecessary Basal tag"


@LINT.add("age")
def check_age(taxon: Taxon, cfg: LintConfig) -> Iterable[str]:
    if taxon.age is AgeClass.extant and taxon.is_high_coverage():
        children = list(taxon.get_children())
        if children and not any(child.age is AgeClass.extant for child in children):
            yield "extant taxon has no extant children"


@LINT.add("regional_distribution_tags")
def check_regional_distribution_tags(taxon: Taxon, cfg: LintConfig) -> Iterable[str]:
    for tag_type, status_attribute in (
        (models.tags.TaxonTag.RegionalOrigin, "origin"),
        (models.tags.TaxonTag.RegionalPresence, "presence"),
    ):
        tags = list(taxon.get_tags(taxon.tags, tag_type))
        for tag, count in Counter(tags).items():
            if count > 1:
                yield f"has duplicate {tag}"
        by_region: dict[models.Region, set[enum.Enum]] = defaultdict(set)
        for tag in tags:
            by_region[tag.region].add(getattr(tag, status_attribute))
        for region, statuses in by_region.items():
            if len(statuses) > 1:
                yield (
                    f"has conflicting {tag_type.__name__} values for {region}: "
                    f"{', '.join(sorted(status.name for status in statuses))}"
                )


@LINT.add("occurrence_review_rules")
def check_occurrence_review_rules(taxon: Taxon, cfg: LintConfig) -> Iterable[str]:
    reassess_tags = list(
        taxon.get_tags(taxon.tags, models.tags.TaxonTag.ReassessOccurrences)
    )
    reassess_keys = [
        (
            tag.region,
            tag.source,
            None if tag.all_years else tag.cutoff_year,
            bool(tag.all_years),
        )
        for tag in reassess_tags
    ]
    for region, source, cutoff, all_years in {
        key for key in reassess_keys if reassess_keys.count(key) > 1
    }:
        yield (
            f"has duplicate ReassessOccurrences rule for {region}, {source}, cutoff "
            f"{'all years' if all_years else cutoff}"
        )

    redirect_tags = list(
        taxon.get_tags(taxon.tags, models.tags.TaxonTag.RedirectOccurrences)
    )
    for tag in redirect_tags:
        if tag.target == taxon:
            yield f"RedirectOccurrences for {tag.region} points to the same taxon"
    redirect_keys = [
        (tag.region, tag.target, tag.source, tag.cutoff_year) for tag in redirect_tags
    ]
    for redirect_key in {key for key in redirect_keys if redirect_keys.count(key) > 1}:
        yield (
            "has duplicate RedirectOccurrences rule for "
            f"{redirect_key[0]} to {redirect_key[1]} from "
            f"{redirect_key[2]}, cutoff {redirect_key[3]}"
        )
    for first, second in models.tags.iter_overlapping_region_pairs(redirect_tags):
        if first.target != second.target:
            yield (
                "has overlapping RedirectOccurrences rules with different targets: "
                f"{first.region} to {first.target}; "
                f"{second.region} to {second.target}"
            )

    for tag in (*reassess_tags, *redirect_tags):
        if isinstance(tag, models.tags.TaxonTag.ReassessOccurrences) and tag.all_years:
            if tag.cutoff_year is not None:
                yield f"ReassessOccurrences for {tag.region} has an unused cutoff_year"
        elif tag.cutoff_year is None and tag.source.valid_numeric_year() is None:
            yield (
                f"{type(tag).__name__} for {tag.region} needs an explicit "
                "cutoff_year because its source has no valid year"
            )


@LINT.add("valid_base_name")
def check_valid_base_name(taxon: Taxon, cfg: LintConfig) -> Iterable[str]:
    if (
        taxon.base_name.status is Status.valid
        and not taxon.base_name.can_be_valid_base_name()
    ):
        yield f"{taxon}: base name {taxon.base_name} is not valid (status {taxon.base_name.nomenclature_status.name})"


@LINT.add("expected_base_name")
def check_conservative_expected_base_name(
    taxon: Taxon, cfg: LintConfig
) -> Iterable[LintResult]:
    expected_base = get_conservative_expected_base_name(taxon)
    if expected_base is None:
        return
    if taxon.base_name == expected_base:
        return
    message = f"expected base name to be {expected_base}, but is {taxon.base_name}"
    yield _switch_basename_issue(message, taxon, expected_base)


@dataclass(frozen=True)
class SwitchBaseName:
    taxon: Taxon
    old_base_name: models.Name
    new_base_name: models.Name
    expected_valid_name: str
    old_base_status: Status
    new_base_status: Status
    switch_statuses: bool

    @property
    def target(self) -> Taxon:
        return self.taxon

    @property
    def targets(self) -> tuple[Taxon, ...] | tuple[Taxon, models.Name, models.Name]:
        if self.switch_statuses:
            return (self.taxon, self.old_base_name, self.new_base_name)
        return (self.taxon,)

    @property
    def is_virtual_safe(self) -> bool:
        return all(target.is_virtual for target in self.targets)

    def validate(self) -> bool:
        if self.taxon.base_name == self.new_base_name:
            if not self.switch_statuses or (
                self.old_base_name.status is Status.synonym
                and self.new_base_name.status is self.old_base_status
            ):
                return False
            raise LintFixError(
                f"{self.taxon}: base name was switched but Name statuses are not "
                "in the expected state"
            )
        if self.taxon.base_name != self.old_base_name:
            raise LintFixError(
                f"{self.taxon}: base_name changed from {self.old_base_name} to "
                f"{self.taxon.base_name} before autofix"
            )
        if self.taxon.valid_name != self.expected_valid_name:
            raise LintFixError(
                f"{self.taxon}: valid_name changed from {self.expected_valid_name!r} "
                f"to {self.taxon.valid_name!r} before autofix"
            )
        if self.switch_statuses:
            if self.new_base_name.taxon != self.taxon:
                raise LintFixError(
                    f"{self.new_base_name} is not a synonym of {self.taxon}"
                )
            if self.old_base_name.status is not self.old_base_status:
                raise LintFixError(
                    f"{self.old_base_name}: status changed before autofix"
                )
            if self.new_base_name.status is not self.new_base_status:
                raise LintFixError(
                    f"{self.new_base_name}: status changed before autofix"
                )
        return True

    def apply(self) -> None:
        if self.switch_statuses:
            self.new_base_name.status = self.old_base_status
            self.old_base_name.status = Status.synonym
        self.taxon.base_name = self.new_base_name
        if self.switch_statuses:
            new_valid_name = self.taxon.compute_valid_name()
            if new_valid_name != self.taxon.valid_name:
                self.taxon.valid_name = new_valid_name


def _switch_basename_issue(
    message: str, taxon: Taxon, new_base_name: models.Name
) -> LintIssue:
    old_base_name = taxon.base_name
    return LintIssue(
        message,
        fix=LintFix(
            (
                SwitchBaseName(
                    taxon,
                    old_base_name,
                    new_base_name,
                    taxon.valid_name,
                    old_base_name.status,
                    new_base_name.status,
                    old_base_name.taxon == taxon,
                ),
            )
        ),
    )


def get_conservative_expected_base_name(taxon: Taxon) -> models.Name | None:
    # For now, only include family-group taxa.
    if taxon.group() != Group.family:
        return None
    if taxon.base_name.type is None:
        return None
    names = set(taxon.get_names())
    if taxon.base_name.taxon != taxon:
        names |= set(taxon.base_name.taxon.get_names())
    available_names = {
        nam
        for nam in names
        if nam.group is Group.family and nam.can_be_valid_base_name()
    }
    same_type = {nam for nam in available_names if nam.type == taxon.base_name.type}
    if not same_type:
        return None
    # Consider a different type genus only when an active Article 40.2 link
    # connects it to one of the names based on this type genus.
    predecessors = {
        nam: set(nam.get_names_taking_priority()) for nam in available_names
    }
    candidates = same_type | {
        nam for nam, replaced in predecessors.items() if replaced & same_type
    }
    candidates.update(
        replaced
        for nam in same_type
        for replaced in predecessors[nam]
        if replaced in available_names
    )
    superseded = {replaced for nam in candidates for replaced in predecessors[nam]}
    names_and_dates = sorted(
        [(nam, nam.get_priority_date()) for nam in candidates - superseded],
        key=lambda pair: pair[1],
    )
    if not names_and_dates:
        return None
    selected_pair = names_and_dates[0]
    if selected_pair[0] != taxon.base_name:
        possible = {nam for nam, date in names_and_dates if date == selected_pair[1]}
        if taxon.base_name in possible:
            # Leave an existing base name in place when priority is tied.
            return taxon.base_name
    return selected_pair[0]


@dataclass
class NameWithPriority:
    name: models.Name
    priority_date: date
    takes_priority_of: list[models.Name]
    nomen_oblitum: list[models.Name]
    reversal_of_priority: list[models.Name]
    selection_of_priority: list[models.Name]
    selection_of_spelling: list[models.Name]

    @classmethod
    def from_name(cls, name: models.Name) -> Self:
        takes_prio = list(name.get_names_taking_priority())
        nomen_oblitum = list(name.get_tag_targets(models.name.NameTag.NomenOblitum))
        reversal_of_prio = list(
            name.get_tag_targets(models.name.NameTag.ReversalOfPriority)
        )
        selection_of_prio = list(
            name.get_tag_targets(models.name.NameTag.SelectionOfPriority)
        )
        selection_of_spelling = list(
            name.get_tag_targets(models.name.NameTag.SelectionOfSpelling)
        )
        return cls(
            name=name,
            priority_date=name.get_priority_date(),
            takes_priority_of=takes_prio,
            nomen_oblitum=nomen_oblitum,
            reversal_of_priority=reversal_of_prio,
            selection_of_priority=selection_of_prio,
            selection_of_spelling=selection_of_spelling,
        )

    def dominates(self, other: NameWithPriority) -> bool:
        if other is self:
            return True

        # Reversals where we win
        if other.name in self.selection_of_priority:
            return True
        if other.name in self.selection_of_spelling:
            return True
        if self.name in other.nomen_oblitum:
            return True
        if other.name in self.reversal_of_priority:
            return True
        if other.name in self.takes_priority_of:
            return True

        # Reversals where we lose
        if self.name in other.selection_of_priority:
            return False
        if self.name in other.selection_of_spelling:
            return False
        if other.name in self.nomen_oblitum:
            return False
        if self.name in other.reversal_of_priority:
            return False
        if self.name in other.takes_priority_of:
            return False

        # Normal priority
        if self.priority_date < other.priority_date:
            return True
        if self.priority_date > other.priority_date:
            return False
        if self.name.original_rank is not None and other.name.original_rank is not None:
            if (
                self.name.original_rank.comparison_value
                > other.name.original_rank.comparison_value
            ):
                return True
        return False


@dataclass
class BaseNameReport:
    possibilities: list[models.Name]
    comments: Sequence[str] = ()


def get_expected_base_name(txn: Taxon) -> models.Name:
    report = get_expected_base_name_report(txn)
    return report.possibilities[0]


@LINT.add("full_expected_base_name", disabled=True)
def check_full_expected_base_name(taxon: Taxon, cfg: LintConfig) -> Iterable[str]:
    if taxon.base_name.group is Group.high:
        return  # Ignore priority for unregulated names
    report = get_expected_base_name_report(taxon)
    if len(report.possibilities) == 1:
        (expected_base_name,) = report.possibilities
        if taxon.base_name != expected_base_name:
            message = f"senior synonym is {expected_base_name} (current base name: {taxon.base_name})"
            if report.comments:
                message += f" ({', '.join(report.comments)})"
            yield message
        return
    if taxon.base_name in report.possibilities:
        if cfg.verbose:
            message = f"base name {taxon.base_name} is correct, but ambiguous (possibilities: {', '.join(map(str, report.possibilities))})"
            if report.comments:
                message += f" ({', '.join(report.comments)})"
            print(f"{taxon}: {message}")
    else:
        message = f"senior synonym is one of {', '.join(map(str, report.possibilities))} (current base name: {taxon.base_name})"
        if report.comments:
            message += f" ({', '.join(report.comments)})"
        yield message


def get_expected_base_name_report(txn: Taxon) -> BaseNameReport:
    nams = list(get_possible_base_names(txn))
    if len(nams) == 1:
        return BaseNameReport(nams, ["Only one possible name"])
    names_plus = [
        NameWithPriority.from_name(nam) for nam in get_possible_base_names(txn)
    ]
    dates = sorted({name.priority_date for name in names_plus})
    by_date = defaultdict(list)
    for name in names_plus:
        by_date[name.priority_date].append(name)

    comments = []
    possible_base_names: list[NameWithPriority] = []
    for date_obj in dates:
        names = by_date[date_obj]
        if len(names) > 1:
            # Keep undominated names within this date slice: names for which no
            # other name in the same slice dominates them. This allows multiple
            # co-maximal names (e.g., 2 dominate the other 2, or 2 dominate the
            # third but not each other).
            undominated = [
                n
                for n in names
                if not any(o is not n and o.dominates(n) for o in names)
            ]
            if len(undominated) != len(names):
                comments.append(
                    f"Undominated for {date_obj} (among {len(names)} total): {undominated}"
                )
                names = undominated
        possible_base_names.extend(names)
        has_later_dominators = any(
            later_name.dominates(our_name)
            for later_name in names_plus
            if later_name.priority_date > date_obj
            for our_name in names
        )
        if not has_later_dominators:
            break

    if len(possible_base_names) == 1:
        return BaseNameReport([name.name for name in possible_base_names], comments)
    # Across all accumulated candidates, again keep those not dominated by
    # any other candidate.
    undominated_final = [
        n
        for n in possible_base_names
        if not any(o is not n and o.dominates(n) for o in possible_base_names)
    ]
    comments.append(
        f"Undominated among {len(possible_base_names)} final candidates: {undominated_final}"
    )
    return BaseNameReport([n.name for n in undominated_final], comments)


LIMITATIONS: list[Callable[[models.Name], bool]] = [
    lambda nam: nam.can_be_valid_base_name() and nam.year is not None,  # type: ignore[has-type]
    lambda nam: (
        nam.can_be_valid_base_name()
        or nam.nomenclature_status is NomenclatureStatus.preoccupied  # type: ignore[has-type]
    )
    and nam.year is not None,  # type: ignore[has-type]
    lambda nam: nam.year is not None,  # type: ignore[has-type]
]


def get_possible_base_names(txn: Taxon) -> set[models.Name]:
    group = txn.base_name.group
    names = set(_get_possible_base_names(txn, group=group))
    for predicate in LIMITATIONS:
        filtered_names = {nam for nam in names if predicate(nam)}
        if filtered_names:
            return filtered_names
    return names


def _get_possible_base_names(txn: Taxon, *, group: Group) -> Iterable[models.Name]:
    my_group = txn.base_name.group
    match group:
        case Group.family:
            if my_group in {Group.genus, Group.species}:
                return
        case Group.genus:
            if my_group is Group.species:
                return

    for nam in txn.get_names():
        if nam.group is group:
            yield nam
    if group is Group.high:
        return
    for child in txn.get_children():
        yield from _get_possible_base_names(child, group=group)
