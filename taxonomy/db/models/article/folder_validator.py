"""Compare Article filenames, original descriptions, and library folders.

This module only reports findings. A discrepancy can require renaming an Article,
moving its launcher, or correcting a taxonomic identification; none is automatic.
"""

from __future__ import annotations

import functools
import re
from collections import defaultdict
from collections.abc import Collection, Iterable, Iterator, Mapping
from dataclasses import dataclass, replace

import unidecode

from taxonomy.db import helpers, models
from taxonomy.db.constants import Group, Rank, RegionKind, TypeSpeciesDesignation

from .article import Article
from .name_parser import get_name_parser

Folder = tuple[str, ...]
_REGION_ALIASES = {
    "UK": "United Kingdom",
    "USA": "United States",
    "DRC": "Democratic Republic of the Congo",
    "Irkutsk": "Irkutsk Oblast",
    "Kamchatka": "Kamchatka Krai",
}
_AMBIGUOUS_REGION_ALIASES = {
    "Georgia": ("Georgia", "Georgia (United States)"),
    "Norfolk": ("Norfolk", "Norfolk Island"),
}
# These are library-scope rules, not changes to Region.parent. In particular,
# the Borneo collection includes Labuan and the associated Sabah islands.
# Transcontinental countries must not inherit full continental containment
# from the database's organizational parent.
_COVERAGE_PARENTS = {
    "Russia": ("Earth",),
    "Indonesia": ("Earth",),
    "Turkey": ("Earth",),
}
_ADDITIONAL_COVERAGE = {
    "Sabah": ("Borneo",),
    "Sarawak": ("Borneo",),
    "Brunei": ("Borneo",),
    "Labuan": ("Borneo",),
    "Kalimantan": ("Borneo",),
    "Java": ("Southeastern Asia",),
    "Sumatra": ("Southeastern Asia",),
    "Western New Guinea": ("New Guinea",),
    "Irkutsk Oblast": ("Asia",),
    "Buryatia": ("Asia",),
    "Kamchatka Krai": ("Asia",),
    "Zabaykalsky Krai": ("Asia",),
    "Moscow": ("Europe",),
    "Moscow Oblast": ("Europe",),
}
_COVERAGE_OVERLAPS = {
    frozenset(pair)
    for pair in (
        ("Russia", "Europe"),
        ("Russia", "Asia"),
        ("Russia", "Eastern Europe"),
        ("Turkey", "Europe"),
        ("Turkey", "Asia"),
        ("Turkey", "Western Asia"),
        ("Indonesia", "Asia"),
        ("Indonesia", "Oceania"),
        ("Indonesia", "Southeastern Asia"),
        ("Borneo", "Malaysia"),
        ("Borneo", "Indonesia"),
        ("New Guinea", "Indonesia"),
        ("New Guinea", "Papua New Guinea"),
    )
}
_COVERAGE_CONTINENTS = {"Europe", "Asia", "Oceania"}
_COVERAGE_SUBCONTINENTS = {"Eastern Europe", "Southeastern Asia", "Western Asia"}
# These collections intentionally use broader geographic conventions. Accept
# existing placements of the named country and its subdivisions without turning
# that convention into physical containment or a reason to suggest a move.
_FOLDER_COVERAGE_CONVENTIONS = {
    "Asia": ("Indonesia",),
    "Southeastern Asia": ("Indonesia",),
    "New Guinea": ("Papua New Guinea",),
}
# These subjects span chordate classes and belong in the top-level Inter-group
# hierarchy, even when the database has a shared ancestor named Chordata.
_MULTICLASS_SUBJECTS = {"Chordata", "Vertebrata", "Craniata", "Tetrapoda", "Amniota"}
_ROOT_COLLECTIONS: dict[str, Folder] = {
    "Foraminifera": ("Various", "Non-chordates"),
    "Helminthes": ("Various", "Non-chordates", "Animalia", "Inter-group"),
    "Herpetofauna": ("Inter-group",),
    "Invertebrata": ("Various", "Non-chordates", "Animalia", "Inter-group"),
    "Pisces": ("Chordata", "Inter-group"),
    "Zoology review": ("Various", "Reviews"),
}
# These spellings are missing from the catalog. Use a known filing scope
# only when the catalog has no match of its own.
_ROOT_TAXON_FALLBACKS = {
    "Cetoniidae": ("Scarabaeidae",),
    "Chamaeleon": ("Chamaeleo",),
    "Craspedosomatidae": ("Craspedosomatida", "Diplopoda"),
    "Dynastinae": ("Scarabaeidae",),
    "Empedocles": ("Diadectes",),
    "Heterodon platirhinos": ("Heterodon",),
    "Heteroptera": ("Hemiptera",),
    # Smith (1916), https://www.biodiversitylibrary.org/part/27541
    "Oxyglossis": ("Occidozyga", "Anura"),
    "Sertularia cuscuta": ("Walkeria",),
    "Sphaerodactylus pictus": ("Sphaerodactylus",),
    # Turtle Taxonomy Working Group (2025), doi:10.3854/crm.10.checklist.atlas.v10.2025
    "Trionyx spinifer asper": ("Apalone spinifera aspera",),
    "Turbellaria": ("Platyhelminthes",),
}
_FOLDER_TAXON_SPELLINGS = {"Sphaerodacytlus": "Sphaerodactylus"}
# Some launchers omit the hyphen before their topic. Recover these labels
# during root filing after checking the complete spelling against the catalog.
_ROOT_SPACE_TOPICS = (
    "classification",
    "dentition",
    "fig insects",
    "fossils",
    "foot",
    "geographic distribution",
    "MNHN",
    "new",
    "nomenclature",
    "notice",
    "osteology",
    "palatal folds",
    "pectoral arch",
    "record",
    "replacement name",
    "review",
    "sessile",
    "zoological observations",
)
_AMERICA_MODIFIERS = {
    "N": "North America",
    "C": "Central America",
    "S": "South America",
}
_DIRECTIONAL_WORDS = {"eastern", "northern", "southern", "western"}
_REQUIRED_FOLDER_RANKS = {
    Rank.class_,
    Rank.order,
    Rank.family,
    Rank.genus,
    Rank.species,
}
MIN_FILES_FOR_FOLDER = 3


@dataclass(frozen=True)
class Finding:
    code: str
    message: str
    suggestions: tuple[Folder, ...] = ()

    def __str__(self) -> str:
        message = f"{self.code}: {self.message}"
        if self.suggestions:
            message += "; consider " + ", ".join(
                repr("/".join(path)) for path in self.suggestions
            )
        return message


@dataclass(frozen=True, kw_only=True)
class MissingChildFolder(Finding):
    target: Folder
    subject: models.Taxon | models.Region
    articles: tuple[Article, ...]


def suggested_folders(findings: Iterable[Finding]) -> list[Folder]:
    return sorted({folder for finding in findings for folder in finding.suggestions})


@dataclass(frozen=True)
class Subject:
    text: str
    taxon: models.Taxon
    evidence: str


@dataclass(frozen=True)
class Scope:
    subjects: tuple[Subject, ...]
    regions: tuple[models.Region, ...]
    complete_taxa: bool
    complete_regions: bool
    precise_regions: bool = True
    unresolved_taxa: bool = False
    ambiguous_regions: tuple[tuple[models.Region, ...], ...] = ()
    root_collection: Folder | None = None


@dataclass(frozen=True)
class FolderScope:
    taxon: models.Taxon | None
    region: models.Region | None
    ambiguous_taxon: bool = False
    trace_fossils: bool = False
    producer_taxon: models.Taxon | None = None
    region_constraints: tuple[models.Region, ...] = ()
    provenance_branch: bool = False

    def taxon_for(self, subject: models.Taxon) -> models.Taxon | None:
        """Compare trace taxa with trace taxa, and producers with producers."""
        if self.trace_fossils:
            return self.taxon if subject.age.is_ichno() else self.producer_taxon
        if subject.age.is_ichno():
            return None
        return self.taxon


def _unique[T](items: Iterable[T]) -> T | None:
    values = set(items)
    return next(iter(values)) if len(values) == 1 else None


def _is_subordinate_rank_variant(taxon: models.Taxon, exact: models.Taxon) -> bool:
    # Check the spelling as well as the placement. Historical Names can point
    # elsewhere, even when their spellings match the current Taxon exactly.
    if exact.rank is Rank.species and taxon.rank is Rank.subspecies:
        epithet = exact.valid_name.rsplit(maxsplit=1)[-1]
        matches = taxon.valid_name == f"{exact.valid_name} {epithet}"
    elif exact.rank is Rank.genus and taxon.rank is Rank.subgenus:
        matches = taxon.valid_name == f"{exact.valid_name} ({exact.valid_name})"
    else:
        suffix = helpers.SUFFIXES.get(exact.rank)
        subordinate_suffix = helpers.SUFFIXES.get(taxon.rank)
        matches = (
            suffix is not None
            and subordinate_suffix is not None
            and exact.valid_name.endswith(suffix)
            and taxon.valid_name == exact.valid_name.removesuffix(
                suffix
            ) + subordinate_suffix
        )
    return matches and taxon.is_child_of(exact)


class GeographicCoverage:
    """Directed containment plus non-transitive overlap for library folders."""

    def __init__(self, regions: dict[str, list[models.Region]]) -> None:
        self.regions = {
            text: region
            for text, matches in regions.items()
            if (region := _unique(matches)) is not None
        }
        self._ancestors: dict[models.Region, frozenset[models.Region]] = {}

    def ancestors(self, region: models.Region) -> frozenset[models.Region]:
        if region not in self._ancestors:
            seen = set()
            pending = [region]
            while pending:
                current = pending.pop()
                if current in seen:
                    continue
                seen.add(current)
                names: tuple[str, ...] = _ADDITIONAL_COVERAGE.get(current.name, ())
                if current.name in _COVERAGE_PARENTS:
                    names += _COVERAGE_PARENTS[current.name]
                elif current.parent is not None:
                    pending.append(current.parent)
                pending.extend(
                    self.regions[name] for name in names if name in self.regions
                )
            self._ancestors[region] = frozenset(seen)
        return self._ancestors[region]

    def contains(self, inner: models.Region, outer: models.Region) -> bool:
        return outer in self.ancestors(inner)

    def accepts_folder_convention(
        self, subject: models.Region, folder: models.Region
    ) -> bool:
        return any(
            ancestor.name in _FOLDER_COVERAGE_CONVENTIONS.get(folder.name, ())
            for ancestor in self.ancestors(subject)
        )

    def may_overlap(self, left: models.Region, right: models.Region) -> bool:
        if frozenset((left.name, right.name)) in _COVERAGE_OVERLAPS:
            return True
        # Unmapped subdivisions of a transcontinental country have uncertain
        # continental placement. Do not inherit the country's old continent,
        # or reject either possibility. Known specific coverage takes priority.
        for region, continent in ((left, right), (right, left)):
            if continent.name not in _COVERAGE_CONTINENTS | _COVERAGE_SUBCONTINENTS:
                continue
            ancestors = self.ancestors(region)
            if any(ancestor.name in _COVERAGE_CONTINENTS for ancestor in ancestors):
                continue
            if any(
                ancestor.name in _COVERAGE_PARENTS
                and frozenset((ancestor.name, continent.name)) in _COVERAGE_OVERLAPS
                for ancestor in ancestors
            ):
                return True
        return False


class FolderValidator:
    """A snapshot of the taxonomy and existing folders, shared by a lint run."""

    def __init__(
        self,
        taxa: Iterable[models.Taxon],
        regions: Iterable[models.Region],
        names: Iterable[models.Name],
        folders: Iterable[Folder],
        *,
        geography_outside_inter_group: bool = False,
    ) -> None:
        self.taxa: dict[str, list[models.Taxon]] = defaultdict(list)
        self.regions: dict[str, list[models.Region]] = defaultdict(list)
        self.ascii_regions: dict[str, list[models.Region]] = defaultdict(list)
        self.names: dict[str, list[models.Name]] = defaultdict(list)
        self.original_names: dict[int, list[models.Name]] = defaultdict(list)
        self.geography_outside_inter_group = geography_outside_inter_group
        for taxon in taxa:
            self.taxa[taxon.valid_name].append(taxon)
        for region in regions:
            self.regions[region.name].append(region)
            self.ascii_regions[unidecode.unidecode(region.name)].append(region)
        self.geography = GeographicCoverage(self.regions)
        for name in names:
            for spelling in {name.original_name, name.corrected_original_name} - {None}:
                assert spelling is not None
                self.names[spelling].append(name)
            if name.original_citation is not None:
                self.original_names[name.original_citation.id].append(name)
        # Include intermediate directories, not just directories containing files.
        self.folders = {path[:i] for path in folders for i in range(1, len(path) + 1)}
        self.folder_scopes: dict[Folder, FolderScope] = {}
        self.taxon_folders: dict[models.Taxon, list[Folder]] = defaultdict(list)
        self.region_folders: dict[models.Region, list[Folder]] = defaultdict(list)
        for path in sorted(self.folders):
            scope = self.folder_scope(path)
            if scope.ambiguous_taxon:
                continue
            regional_component = scope.region in self.region_candidates(path[-1])
            if (
                scope.taxon is not None
                and scope.taxon.valid_name == _FOLDER_TAXON_SPELLINGS.get(
                    path[-1], path[-1]
                )
                and not regional_component
            ):
                self.taxon_folders[scope.taxon].append(path)
            if scope.region is not None and regional_component:
                self.region_folders[scope.region].append(path)

    @classmethod
    def from_database(
        cls, folders: Iterable[Folder], *, geography_outside_inter_group: bool = False
    ) -> FolderValidator:
        return cls(
            models.Taxon.select_valid(),
            models.Region.select_valid(),
            models.Name.select_valid(),
            folders,
            geography_outside_inter_group=geography_outside_inter_group,
        )

    def folder_taxon(
        self, text: str, parent: models.Taxon | None = None
    ) -> models.Taxon | None:
        matches = self.taxa.get(_FOLDER_TAXON_SPELLINGS.get(text, text), ())
        match = _unique(matches)
        if match is None and parent is not None:
            return _unique(taxon for taxon in matches if taxon.is_child_of(parent))
        return match

    def region_candidates(self, text: str) -> tuple[models.Region, ...]:
        text = _REGION_ALIASES.get(text, text)
        # Article names are ASCII-only. Preserve ambiguity when two Regions
        # transliterate to the same spelling, rather than choosing arbitrarily.
        matches: list[models.Region] = []
        for spelling in _AMBIGUOUS_REGION_ALIASES.get(text, (text,)):
            matches.extend(self.regions.get(spelling, ()))
            if spelling.isascii():
                matches.extend(self.ascii_regions.get(spelling, ()))
        return tuple(dict.fromkeys(matches))

    def region(
        self, text: str, parent: models.Region | None = None
    ) -> models.Region | None:
        matches = self.region_candidates(text)
        if len(matches) > 1 and parent is not None:
            matches = tuple(r for r in matches if self.geography.contains(r, parent))
        return _unique(matches)

    def title_regions(
        self, candidates: tuple[models.Region, ...], title: str
    ) -> tuple[models.Region, ...]:
        """Use explicit phrases, never the Article's current folder, as evidence."""
        supported = []
        for region in candidates:
            phrases = []
            if self.region(region.name) == region:
                phrases.append(region.name)
            # A qualified place ("Georgia, USA") can distinguish homonyms;
            # simply mentioning another country elsewhere in a title cannot.
            if region.parent is not None:
                parents = [region.parent.name]
                parents.extend(
                    alias
                    for alias, name in _REGION_ALIASES.items()
                    if name == region.parent.name
                )
                short = region.name.split(" (")[0]
                phrases.extend(f"{short}, {parent}" for parent in parents)
                phrases.extend(f"{short} ({parent})" for parent in parents)
            if any(
                re.search(
                    rf"(?<!\w){re.escape(unidecode.unidecode(phrase).casefold())}(?!\w)",
                    title,
                )
                for phrase in phrases
            ):
                supported.append(region)
        return tuple(supported) or candidates

    def folder_scope(self, path: Folder) -> FolderScope:
        if path in self.folder_scopes:
            return self.folder_scopes[path]
        taxon = None
        region = None
        region_constraints = []
        regional = False
        ambiguous_taxon = False
        trace_fossils = False
        producer_taxon = None
        provenance_branch = False
        for index, component in enumerate(path):
            if component == "Inter-group":
                regional = True
            if (regional or self.geography_outside_inter_group) and (
                component == "Voyages"
                or path[max(0, index - 1) : index + 1] == ("Nomenclature", "Dating")
            ):
                provenance_branch = True
            if provenance_branch:
                # Descendants identify voyagers or publication provenance,
                # not geographic coverage. Keep constraints before this point.
                continue
            # A recognized region inside Inter-group takes precedence over a
            # homonymous taxon (e.g. Arizona, the state and snake genus).
            # A structure audit also checks geographic groupings elsewhere,
            # preserving plausible taxon names outside an established grouping.
            if (
                regional
                or (
                    self.geography_outside_inter_group
                    and (region is not None or not self.taxa.get(component))
                )
            ) and self.region_candidates(component):
                if (match_region := self.region(component, region)) is not None:
                    region = match_region
                    region_constraints.append(match_region)
                # An unresolved regional homonym must not become a taxonomic
                # constraint merely because its Region interpretation is ambiguous.
                continue
            # Outside Inter-group, preserve a plausible taxonomic placement
            # (Reptilia/Arizona), but do not interpret a regional subdivision
            # of a mammal collection as an unrelated snake genus. Geography
            # outside Inter-group remains too uncertain to enforce here.
            if self.region_candidates(component) and taxon is not None:
                possible_taxon = self.folder_taxon(component, taxon)
                if possible_taxon is None or not possible_taxon.is_child_of(taxon):
                    continue
            producer = re.fullmatch(
                r"(.+) \((?:ichnotaxa|coprolites|tracks|eggs|burrows|bite traces)\)",
                component,
            )
            if producer:
                trace_fossils = True
                match = self.folder_taxon(producer[1], producer_taxon)
                if match is not None and not match.age.is_ichno():
                    producer_taxon = match
                elif self.taxa.get(producer[1]):
                    ambiguous_taxon = True
                if taxon is not None and not taxon.age.is_ichno():
                    taxon = None
                continue
            if (match := self.folder_taxon(component, taxon)) is not None:
                # A stale folder hierarchy should not produce one warning per
                # Article. Use the deepest recognized taxon as the constraint.
                if match.age.is_ichno():
                    trace_fossils = True
                    taxon = match
                elif trace_fossils:
                    producer_taxon = match
                else:
                    taxon = match
            elif self.taxa.get(component):
                ambiguous_taxon = True
        scope = FolderScope(
            taxon,
            region,
            ambiguous_taxon=ambiguous_taxon,
            trace_fossils=trace_fossils,
            producer_taxon=producer_taxon,
            region_constraints=tuple(region_constraints),
            provenance_branch=provenance_branch,
        )
        self.folder_scopes[path] = scope
        return scope

    def audit_structure(
        self, files: Mapping[Folder, Collection[Article]]
    ) -> Iterator[Finding]:
        child_ranks: dict[Folder, set[Rank]] = defaultdict(set)
        child_kinds: dict[Folder, set[RegionKind]] = defaultdict(set)
        for taxon, paths in self.taxon_folders.items():
            for path in paths:
                parent_taxon = self.folder_scope(path[:-1]).taxon_for(taxon)
                location = "/".join(path)
                if parent_taxon is not None and not taxon.is_child_of(parent_taxon):
                    parents = self._taxonomic_parent_folders(taxon, path)
                    message = f"{location!r} conflicts with the enclosing taxon {parent_taxon.valid_name!r}"
                    if not parents:
                        message += ", with no compatible ancestor directory found"
                    yield Finding("taxon_nesting", message, parents)
                else:
                    if taxon != parent_taxon and not taxon.rank.is_uncomparable:
                        child_ranks[path[:-1]].add(taxon.rank)
                    if len(path) <= 1:
                        continue
                    parents = self._taxonomic_parent_folders(
                        taxon, path, within_current_parent=True
                    )
                    if parents:
                        yield Finding(
                            "taxon_nesting",
                            f"{location!r} has a closer ancestor directory in this branch",
                            parents,
                        )
        for region, paths in self.region_folders.items():
            for path in paths:
                parent_scope = self.folder_scope(path[:-1])
                for outer in reversed(parent_scope.region_constraints):
                    if not (
                        self.geography.contains(region, outer)
                        or self.geography.may_overlap(region, outer)
                        or self.geography.accepts_folder_convention(region, outer)
                    ):
                        yield Finding(
                            "region_nesting",
                            f"{'/'.join(path)!r} is outside the coverage of {outer.name!r}",
                        )
                        break
                else:
                    if region != parent_scope.region:
                        child_kinds[path[:-1]].add(region.kind)

        for path, articles in files.items():
            ranks = child_ranks.get(path, set())
            kinds = child_kinds.get(path, set())
            if len(articles) < MIN_FILES_FOR_FOLDER or not (ranks or kinds):
                continue
            yield from self._missing_children(
                path, sorted(articles, key=lambda article: article.name), ranks, kinds
            )

    def _taxonomic_parent_folders(
        self, taxon: models.Taxon, path: Folder, *, within_current_parent: bool = False
    ) -> tuple[Folder, ...]:
        current_parent = path[:-1]
        current_scope = self.folder_scope(path)
        current_taxon = self.folder_scope(current_parent).taxon_for(taxon)
        ancestor = taxon.parent
        while ancestor is not None:
            if within_current_parent and ancestor == current_taxon:
                break
            paths = []
            for candidate in self.taxon_folders.get(ancestor, ()):
                if candidate[: len(path)] == path:
                    continue  # The folder cannot move into its own subtree.
                if within_current_parent and (
                    len(candidate) <= len(current_parent)
                    or candidate[: len(current_parent)] != current_parent
                    or ("Inter-group" in candidate) != ("Inter-group" in path)
                ):
                    continue
                candidate_scope = self.folder_scope(candidate)
                if (
                    candidate_scope.region_constraints
                    != current_scope.region_constraints
                    or candidate_scope.trace_fossils != current_scope.trace_fossils
                    or candidate_scope.producer_taxon != current_scope.producer_taxon
                ):
                    continue
                if any(
                    not ancestor.is_child_of(enclosing)
                    for depth in range(1, len(candidate))
                    if (
                        enclosing := self.folder_scope(candidate[:depth]).taxon_for(
                            ancestor
                        )
                    )
                    is not None
                ):
                    continue
                paths.append(candidate)
            # Prefer the closest taxonomic ancestor, then the paths sharing
            # the longest prefix with the current branch.
            if paths:
                for depth in range(len(current_parent), -1, -1):
                    preferred = tuple(
                        p for p in paths if p[:depth] == current_parent[:depth]
                    )
                    if preferred:
                        return preferred
            ancestor = ancestor.parent
        return ()

    def _missing_children(
        self,
        path: Folder,
        articles: Iterable[Article],
        ranks: set[Rank],
        kinds: set[RegionKind],
    ) -> Iterator[Finding]:
        folder = self.folder_scope(path)
        taxon_files: dict[models.Taxon, list[Article]] = defaultdict(list)
        region_files: dict[models.Region, list[Article]] = defaultdict(list)
        for article in articles:
            scope, _ = self.scope(article, path=path)
            if scope is None:
                continue
            if ranks and scope.complete_taxa:
                for taxon in self._child_taxa(scope, folder, ranks):
                    taxon_files[taxon].append(article)
            if kinds and scope.complete_regions and self.geography_fits(scope, path):
                for region in self.geography.ancestors(scope.regions[0]):
                    if (
                        region.kind in kinds
                        and region != folder.region
                        and (
                            folder.region is None
                            or self.geography.contains(region, folder.region)
                        )
                        and all(
                            self.geography.contains(r, region) for r in scope.regions
                        )
                    ):
                        region_files[region].append(article)

        candidates = [
            (taxon.valid_name, taxon, papers, self.taxon_folders.get(taxon, ()))
            for taxon, papers in taxon_files.items()
        ] + [
            (region.name, region, papers, self.region_folders.get(region, ()))
            for region, papers in region_files.items()
        ]
        subjects = {subject for _, subject, _, _ in candidates}
        ancestors = {
            subject: subjects.intersection(self._folder_ancestors(subject))
            for subject in subjects
        }
        support = {subject: set(papers) for _, subject, papers, _ in candidates}
        existing_subjects = {
            subject
            for name, subject, _, existing in candidates
            if (*path, name) in self.folders
            or any(p[: len(path)] == path for p in existing)
        }
        reserved: dict[models.Taxon | models.Region, set[Article]] = defaultdict(set)
        findings = []
        location = "/".join(path) or "."
        for name, subject, papers, _ in sorted(
            candidates, key=lambda item: len(ancestors[item[1]]), reverse=True
        ):
            target = (*path, name)
            already_exists = subject in existing_subjects
            # When both folders are proposed for identical support, choose
            # the broader one. An existing folder is not a competing proposal.
            if not already_exists and any(
                support[subject] == support[ancestor]
                for ancestor in ancestors[subject] - existing_subjects
            ):
                continue
            remaining = tuple(
                paper for paper in papers if paper not in reserved[subject]
            )
            if not already_exists and len(remaining) < MIN_FILES_FOR_FOLDER:
                continue
            # Count papers toward the most specific existing or warranted folder.
            # A broader folder needs enough papers of its own.
            for ancestor in ancestors[subject]:
                reserved[ancestor].update(remaining)
            if already_exists:
                continue
            findings.append(
                MissingChildFolder(
                    "missing_child_folder",
                    f"{len(remaining)} files directly in {location!r} fit {'/'.join(target)!r}",
                    target=target,
                    subject=subject,
                    articles=remaining,
                )
            )
        yield from sorted(
            findings, key=lambda finding: (finding.target, len(finding.articles))
        )

    def _folder_ancestors(
        self, subject: models.Taxon | models.Region
    ) -> Iterable[models.Taxon | models.Region]:
        if isinstance(subject, models.Region):
            yield from self.geography.ancestors(subject) - {subject}
        else:
            parent = subject.parent
            while parent is not None:
                yield parent
                parent = parent.parent

    def _child_taxa(
        self, scope: Scope, folder: FolderScope, ranks: set[Rank]
    ) -> Iterator[models.Taxon]:
        first_taxon = scope.subjects[0].taxon
        if folder.trace_fossils != first_taxon.age.is_ichno() and (
            folder.trace_fossils or folder.taxon is not None
        ):
            return
        parent = folder.taxon_for(first_taxon)
        if parent is not None and not first_taxon.is_child_of(parent):
            return
        taxon: models.Taxon | None = first_taxon
        while taxon is not None and taxon != parent:
            if taxon.rank in ranks and all(
                subject.taxon.is_child_of(taxon) for subject in scope.subjects
            ):
                yield taxon
            taxon = taxon.parent

    def subject(
        self,
        text: str,
        art: Article,
        *,
        new: bool,
        folder: FolderScope | None = None,
        at_root: bool = False,
    ) -> Subject | None:
        matches = []
        for name in self.original_names.get(art.id, ()):
            spellings = {name.original_name, name.corrected_original_name} - {None}
            if text in spellings or (
                new
                and " " not in text
                and any(s is not None and s.startswith(text + " ") for s in spellings)
            ):
                matches.append(name)
        if matches:
            taxa = []
            for name in matches:
                # A new genus and its new type species can describe the same
                # narrow subject. The genus may now be synonymized with a much
                # larger genus; that modern circumscription is not the paper's
                # scope. Keep all other described species in the calculation.
                if (
                    new
                    and " " not in text
                    and name.group is Group.genus
                    and name.type is not None
                    and (
                        name.type in matches
                        or name.genus_type_kind is TypeSpeciesDesignation.monotypy
                    )
                    and name.type.taxon.is_child_of(name.taxon)
                ):
                    taxa.append(name.type.taxon)
                else:
                    taxa.append(name.taxon)
            taxon = _unique(taxa)
            # A genus-level nov filename may represent several new species.
            # Use their shared current placement, not the historical genus.
            if taxon is None and new and " " not in text:
                taxon = taxa[0]
                while taxon is not None and not all(
                    candidate.is_child_of(taxon) for candidate in taxa
                ):
                    taxon = taxon.parent
            if taxon is None:
                return None
            ids = ", ".join(str(name.id) for name in matches)
            return Subject(text, taxon, f"original-description Name(s) {ids}")
        # A valid Taxon name can be the senior homonym of a historical Name
        # belonging elsewhere. Consider both before using the folder context.
        matching_taxa = self.taxa.get(text, ())
        candidates = set(matching_taxa) | {
            name.taxon for name in self.names.get(text, ())
        }
        ambiguous = len(candidates) > 1
        if ambiguous and not new and (exact := _unique(matching_taxa)) is not None:
            if at_root and all(
                candidate.is_child_of(exact) for candidate in candidates
            ):
                return Subject(text, exact, "Taxon name covering all catalog matches")
            distinct_candidates = {
                candidate
                for candidate in candidates
                if candidate == exact
                or not _is_subordinate_rank_variant(candidate, exact)
            }
            if len(distinct_candidates) == 1:
                return Subject(text, exact, "Taxon name at the stated rank")
            if at_root:
                candidates = distinct_candidates
        if at_root:
            if len(candidates) > 1:
                if subject := self._root_subject_from_context(text, art, candidates):
                    return subject
            elif not candidates:
                if subject := self._root_subject_from_missing_name(text, art):
                    return subject
        if ambiguous and folder is not None and not folder.ambiguous_taxon:
            descendants = set()
            ancestors = set()
            for candidate in candidates:
                constraint = folder.taxon_for(candidate)
                if constraint is None:
                    continue
                if candidate.is_child_of(constraint):
                    descendants.add(candidate)
                elif constraint.is_child_of(candidate):
                    ancestors.add(candidate)
            # Prefer an interpretation that actually fits. An ancestor-only
            # match still warrants name_too_broad. Multiple interpretations
            # remain unresolved and cannot justify a narrower destination.
            candidates = descendants or ancestors
        taxon = _unique(candidates)
        if taxon is not None:
            if ambiguous:
                evidence = "homonymous spelling disambiguated by folder"
            elif taxon in matching_taxa:
                evidence = "Taxon name"
            else:
                evidence = "unambiguous Name spelling"
            return Subject(text, taxon, evidence)
        return None

    def _root_subject_from_missing_name(
        self, text: str, art: Article
    ) -> Subject | None:
        if " " in text:
            genus = text.split(maxsplit=1)[0]
            # A linked original genus can support filing a species even if
            # the latter has yet to be cataloged.
            taxon = _unique(
                name.taxon
                for name in self.original_names.get(art.id, ())
                if name.group is Group.genus
                and genus in (name.original_name, name.corrected_original_name)
            )
            if taxon is not None:
                return Subject(text, taxon, "Genus originally described in the Article")
        for fallback in _ROOT_TAXON_FALLBACKS.get(text, ()):
            if (taxon := _unique(self.taxa.get(fallback, ()))) is not None:
                return Subject(
                    text, taxon, "Known filing scope for an uncataloged spelling"
                )
        return None

    def _root_subject_from_context(
        self, text: str, art: Article, candidates: set[models.Taxon]
    ) -> Subject | None:
        originals = self.original_names.get(art.id, ())
        original_matches = {
            candidate
            for candidate in candidates
            if any(name.taxon.is_child_of(candidate) for name in originals)
        }
        if original_matches:
            taxon = _unique(original_matches)
            return (
                Subject(text, taxon, "Original descriptions in the Article")
                if taxon is not None
                else None
            )
        if not art.is_virtual:
            mapped_taxa = {
                name.taxon
                for entry in art.get_classification_entries()
                if (name := entry.mapped_name) is not None
            }
            if (
                taxon := _unique(
                    candidate
                    for candidate in candidates
                    if any(mapped.is_child_of(candidate) for mapped in mapped_taxa)
                )
            ) is not None:
                return Subject(text, taxon, "Mapped classification in the Article")
        # A second scientific name in the title can identify the relevant
        # lineage. The ambiguous spelling itself supplies no such evidence.
        title = unidecode.unidecode(art.title or "").replace("_", " ")
        terms = {word.capitalize() for word in re.findall(r"\b[A-Za-z]{5,}\b", title)}
        terms.update(
            word.removesuffix("s") for word in tuple(terms) if word.endswith("s")
        )
        terms.update(
            f"{genus} {epithet.lower()}"
            for genus, epithet in re.findall(
                r"\b([A-Z][a-z]+) ([A-Za-z][a-z]+)\b", title
            )
        )
        supported: set[models.Taxon] = set()
        for term in terms - {text}:
            taxa = set(self.taxa.get(term, ())) | {
                name.taxon for name in self.names.get(term, ())
            }
            if taxa:
                supported.update(
                    candidate
                    for candidate in candidates
                    if all(taxon.is_child_of(candidate) for taxon in taxa)
                )
        if (taxon := _unique(supported)) is not None:
            return Subject(text, taxon, "Related taxon named in the Article title")
        return None

    def scope(
        self, art: Article, *, path: Folder | None = None
    ) -> tuple[Scope | None, tuple[Finding, ...]]:
        if path is None and art.path and art.path != "NOFILE":
            path = tuple(art.path_list())
        folder = self.folder_scope(path) if path is not None else None
        parser = get_name_parser(art.name)
        # The parser treats hyphenated clade names as a genus plus a topic.
        # Resolve a known complete clade name, never silently interpret Pan as
        # chimpanzees in Pan-Serpentes-definition.
        clade = re.match(r"^((?:Pan|Apo)-[A-Z][a-z]+)(?=[ -.]|$)", art.name)
        if clade:
            subject = self.subject(clade[1], art, new=False, folder=folder)
            if subject is None:
                return None, ()
            return Scope((subject,), (), complete_taxa=True, complete_regions=False), ()
        if parser.error_occurred():
            return None, ()  # The existing name lint reports parse failures.
        data = parser.base_name
        if "fullissue" in data:
            title = data["fullissue"][0]
            first = title.split()[0]
            if self.folder_taxon(first) is not None and not (
                art.citation_group is not None and art.citation_group.name == title
            ):
                return None, (
                    Finding(
                        "filename",
                        f"{art.name!r} parses as a journal issue, but starts with"
                        f" taxon {first!r}; review/rename the Article",
                    ),
                )
            return None, ()
        normal = data.get("normal", {})
        topics = normal.get("topic", ())
        if any(re.search(r"\bnov\b", topic) for topic in topics):
            return None, (
                Finding(
                    "filename",
                    "new-taxon description is hidden in the filename's topic;"
                    " review/rename before validating placement",
                ),
            )
        if "nov" in data:
            nov = data["nov"]
            texts = [
                (text, True) for text in ([nov[1]] if isinstance(nov, tuple) else nov)
            ]
            # A mixed filename explicitly names additional subjects. Include
            # them in the scope without treating them as new descriptions.
            texts.extend((text, False) for text in normal.get("names", []))
        elif "for" in data:
            # A replacement-name paper concerns the nomen novum. The replaced
            # spelling may resolve to an unrelated senior homonym.
            texts = [(text, False) for text in data["for"][:1]]
        else:
            texts = [
                (text, False)
                for text in data.get("mammalianspecies", normal.get("names", []))
            ]
        at_root = path == ()
        collections = []
        precise_regions = True
        if at_root:
            normalized = []
            for text, new in texts:
                if (
                    not new
                    and text not in self.taxa
                    and text not in self.names
                    and text not in _ROOT_COLLECTIONS
                ):
                    prefix, _, word = text.rpartition(" ")
                    if normal.get("geography") and word in _DIRECTIONAL_WORDS:
                        text, precise_regions = prefix, False
                    for topic in _ROOT_SPACE_TOPICS:
                        if text.endswith(" " + topic):
                            text = text.removesuffix(" " + topic)
                            break
                if (
                    not new
                    and text in _ROOT_COLLECTIONS
                    and not any(
                        self.taxon_folders.get(taxon)
                        for taxon in self.taxa.get(text, ())
                    )
                ):
                    collections.append(_ROOT_COLLECTIONS[text])
                else:
                    normalized.append((text, new))
            texts = normalized
        subjects = tuple(
            subject
            for text, new in texts
            if (
                subject := self.subject(
                    text, art, new=new, folder=folder, at_root=at_root
                )
            )
            is not None
        )
        regions = []
        ambiguous_regions = []
        complete_regions = bool(normal.get("geography"))
        title = unidecode.unidecode(art.title or "").casefold()
        previous: tuple[str, str] | None = None
        for (modifier, major), minor in normal.get("geography", ()):
            if major == "America" and modifier.strip() in _AMERICA_MODIFIERS:
                major, modifier = _AMERICA_MODIFIERS[modifier.strip()], ""
            candidates = self.region_candidates(major)
            # In a comma list a homonymous Region can actually be another
            # local feature. Require independent title evidence naming both
            # rivers together and placing them in the preceding region.
            if previous is not None and not modifier and not minor:
                parent, locality = previous
                river_pair = re.escape(
                    unidecode.unidecode(f"{locality} and {major}").casefold()
                )
                parent_text = re.escape(unidecode.unidecode(parent).casefold())
                if locality and re.search(
                    rf"\b{river_pair} rivers\b[^.;]*\b{parent_text}\b", title
                ):
                    minor = major
                    major = parent
                    candidates = self.region_candidates(parent)
            previous = (major, minor)
            if (
                major == "New Guinea"
                and modifier.strip() == "W"
                and (western := self.region("Western New Guinea")) is not None
            ):
                # This is an explicit geographic subdivision, not an inference
                # that a generic New Guinea paper covers only its western part.
                candidates = (western,)
                major = western.name
                modifier = ""
            # The parser may split a Region name (e.g. Mato Grosso do Sul).
            # Prefer the longest exact Region prefix before treating the rest
            # as an unresolved locality.
            combined = f"{major} {minor}".strip()
            words = combined.split()
            # Never shorten a recognized parser phrase: Netherlands Antilles
            # is unresolved when absent from the DB, not part of Netherlands.
            for length in range(len(words), len(major.split()) - 1, -1):
                candidate = " ".join(words[:length])
                if specific_candidates := self.region_candidates(candidate):
                    candidates = specific_candidates
                    minor = combined[len(candidate) :].strip()
                    break
            if not candidates:
                complete_regions = False
                continue
            if minor:
                specific_candidates = tuple(
                    specific
                    for specific in self.region_candidates(minor)
                    if any(self.geography.contains(specific, r) for r in candidates)
                )
                if specific_candidates:
                    candidates = specific_candidates
                    minor = ""
            if len(candidates) > 1:
                candidates = self.title_regions(candidates, title)
            if minor or modifier:
                precise_regions = False
            if len(candidates) == 1:
                regions.append(candidates[0])
            else:
                ambiguous_regions.append(candidates)
                complete_regions = False
        collection = None
        if collections and len(subjects) == len(texts):
            collection = (
                ("Inter-group",)
                if texts or len(set(collections)) > 1
                else collections[0]
            )
            if collection == ("Inter-group",) and complete_regions:
                if (
                    additional := _unique(self.region_candidates(parser.modifier))
                ) is not None:
                    # A survey can name a second region in its free qualifier.
                    regions.append(additional)
        return (
            Scope(
                subjects,
                tuple(regions),
                bool(texts) and len(subjects) == len(texts),
                complete_regions,
                precise_regions,
                unresolved_taxa=len(subjects) != len(texts),
                ambiguous_regions=tuple(ambiguous_regions),
                root_collection=collection,
            ),
            (),
        )

    def taxonomic_suggestions(
        self, scope: Scope, folder: FolderScope, *, mismatch: bool = False
    ) -> tuple[Folder, ...]:
        if not scope.complete_taxa or (
            not mismatch
            and any(subject.text in _MULTICLASS_SUBJECTS for subject in scope.subjects)
        ):
            return ()
        if folder.trace_fossils and any(
            not subject.taxon.age.is_ichno() for subject in scope.subjects
        ):
            return ()  # Never send a producer study out of its trace collection.
        if (
            not folder.trace_fossils
            and folder.taxon is not None
            and any(subject.taxon.age.is_ichno() for subject in scope.subjects)
        ):
            return ()
        # Remember the most specific compatible destination at any rank, but
        # require an existing narrower class/order/family/genus/species folder
        # before flagging a broad placement. Intermediate ranks and subspecies
        # remain optional. Mismatches already warrant a flag at any rank.
        best_paths: tuple[Folder, ...] = ()
        taxon: models.Taxon | None = scope.subjects[0].taxon
        while taxon is not None:
            if not all(subject.taxon.is_child_of(taxon) for subject in scope.subjects):
                taxon = taxon.parent
                continue
            if taxon.valid_name in _MULTICLASS_SUBJECTS:
                path = ("Inter-group",)
                if mismatch and not folder.trace_fossils and path in self.folders:
                    return self.geographic_suggestions(scope, path) or (path,)
                return ()
            if (
                not mismatch
                and folder.taxon is not None
                and (taxon == folder.taxon or not taxon.is_child_of(folder.taxon))
            ):
                return ()
            paths = self.taxon_folders.get(taxon, ())
            compatible = tuple(
                path
                for path in paths
                if self.folder_scope(path).producer_taxon == folder.producer_taxon
                and self.folder_scope(path).trace_fossils == folder.trace_fossils
                and (
                    self.folder_scope(path).region is None
                    or (scope.complete_regions and self.geography_fits(scope, path))
                )
            )
            if compatible:
                if not best_paths:
                    best_paths = compatible
                if mismatch:
                    return tuple(
                        sorted(
                            {
                                destination
                                for path in best_paths
                                for destination in self.geographic_suggestions(
                                    scope, path
                                ) or (path,)
                            }
                        )
                    )
                if taxon.rank in _REQUIRED_FOLDER_RANKS:
                    return best_paths
            taxon = taxon.parent
        return ()

    def geography_fits(self, scope: Scope, path: Folder) -> bool:
        return all(
            self.geography.contains(region, constraint)
            for region in scope.regions
            for constraint in self.folder_scope(path).region_constraints
        )

    def geographic_suggestions(self, scope: Scope, path: Folder) -> tuple[Folder, ...]:
        if not scope.complete_regions or scope.unresolved_taxa:
            return ()
        current = self.folder_scope(path)
        if current.provenance_branch:
            return ()
        if scope.subjects:
            # Inter-group geography must fit the paper's taxonomic scope. A
            # Protocyon paper belongs with Protocyon even if no such directory
            # exists; Caninae/Inter-group is not a fallback for that absence.
            shared: models.Taxon | None = scope.subjects[0].taxon
            while shared is not None and not all(
                subject.taxon.is_child_of(shared) for subject in scope.subjects
            ):
                shared = shared.parent
            constraint = current.taxon_for(scope.subjects[0].taxon)
            if current.trace_fossils and constraint is None:
                return ()
            if shared != constraint and not (
                current.taxon is None
                and shared is not None
                and shared.valid_name in _MULTICLASS_SUBJECTS
            ):
                return ()
        # Preserve special collections and unrecognized taxonomic subtrees.
        # Only leave a topic branch inside Inter-group, or the generic Various
        # and Various/Reviews locations. Otherwise require actual descent.
        if "Inter-group" in path:
            branch = path[: path.index("Inter-group") + 1]
        elif path in {("Various",), ("Various", "Reviews")}:
            branch = ("Inter-group",)
        else:
            branch = path
        destinations: dict[models.Region, list[Folder]] = {}
        for region in self.geography.ancestors(scope.regions[0]):
            if all(self.geography.contains(r, region) for r in scope.regions):
                paths = []
                for candidate in self.region_folders.get(region, ()):
                    if candidate[: len(branch)] != branch:
                        continue
                    # Do not send a regional study into a specialized Catalogs
                    # (or other topic) collection just because it has regions.
                    suffix = candidate[len(branch) :]
                    if any(
                        component != "Inter-group"
                        and self.folder_scope(
                            candidate[: len(branch) + index + 1]
                        ).region
                        not in self.region_candidates(component)
                        for index, component in enumerate(suffix)
                    ):
                        continue
                    target = self.folder_scope(candidate)
                    if not self.geography_fits(scope, candidate):
                        continue
                    # Keep geographic suggestions within the current taxonomic
                    # scope; a country folder under bats cannot house all mammals.
                    if target.taxon != current.taxon:
                        continue
                    if (
                        target.trace_fossils != current.trace_fossils
                        or target.producer_taxon != current.producer_taxon
                    ):
                        continue
                    if current.region is not None and not self.geography.contains(
                        region, current.region
                    ):
                        continue
                    if region == current.region:
                        continue
                    paths.append(candidate)
                if paths:
                    destinations[region] = paths
        # Coverage is a graph: Sabah may fit both Borneo and Malaysia. Retain
        # the most specific available alternatives, never an overlap-only one.
        return tuple(
            sorted(
                {
                    candidate
                    for region, paths in destinations.items()
                    if not any(
                        other != region and self.geography.contains(other, region)
                        for other in destinations
                    )
                    for candidate in paths
                }
            )
        )

    def validate(
        self, art: Article, *, path: Folder | None = None
    ) -> Iterator[Finding]:
        if path is None:
            if art.path is None or art.path == "NOFILE":
                return
            path = tuple(art.path_list())
        scope, findings = self.scope(art, path=path)
        yield from findings
        if scope is None:
            return
        if not path and (collection := scope.root_collection) is not None:
            if collection in self.folders:
                suggestions = (
                    self.geographic_suggestions(replace(scope, subjects=()), collection)
                    if collection == ("Inter-group",)
                    else ()
                )
                yield Finding(
                    "folder_too_broad",
                    "the filename matches an existing subject collection",
                    suggestions or (collection,),
                )
            return
        folder = self.folder_scope(path)
        if folder.ambiguous_taxon:
            return  # Do not mistake a homonymous folder for a broader scope.
        location = repr("/".join(path)) if path else "the library root"
        mismatches = []
        for subject in scope.subjects:
            constraint = folder.taxon_for(subject.taxon)
            if constraint is None or subject.taxon == constraint:
                continue
            detail = (
                f"{subject.text!r} resolves to {subject.taxon.valid_name!r}"
                f" through {subject.evidence}; folder {'/'.join(path)!r}"
                f" implies {constraint.valid_name!r}"
            )
            if constraint.is_child_of(subject.taxon):
                mismatches.append(
                    ("name_too_broad", detail + "; rename the Article or move it")
                )
            elif not subject.taxon.is_child_of(constraint):
                mismatches.append(
                    ("taxon_mismatch", detail + "; review the name or placement")
                )
        if mismatches:
            suggestions = self.taxonomic_suggestions(scope, folder, mismatch=True)
            for code, detail in mismatches:
                if not suggestions:
                    detail += "; no confident existing-folder suggestion"
                yield Finding(code, detail, suggestions)
        # For the root, look for any compatible destination as for mismatches.
        taxonomic_paths = (
            ()
            if mismatches
            else self.taxonomic_suggestions(scope, folder, mismatch=not path)
        )
        if taxonomic_paths:
            yield Finding(
                "folder_too_broad",
                f"parsed subject(s) {', '.join(s.text for s in scope.subjects)}"
                f" have a more specific existing taxonomic folder than {location}",
                taxonomic_paths,
            )
        region_mismatch = False
        for candidates in scope.ambiguous_regions:
            # An interpretation must fit the entire path. Do not select one
            # convenient interpretation per ancestor, or use ambiguity to
            # justify a more specific destination.
            region_mismatch = True
            if any(
                all(
                    self.geography.contains(region, constraint)
                    or self.geography.may_overlap(region, constraint)
                    or self.geography.accepts_folder_convention(region, constraint)
                    or (
                        not scope.precise_regions
                        and self.geography.contains(constraint, region)
                    )
                    for constraint in folder.region_constraints
                )
                for region in candidates
            ):
                continue
            yield Finding(
                "region_mismatch",
                "none of the filename's geographic interpretations "
                + ", ".join(repr(region.name) for region in candidates)
                + f" fits {'/'.join(path)!r}; review the name or placement",
            )
        for region in scope.regions:
            # Keep enclosing continent constraints: Russia's presence in a path
            # must not hide an incompatible Europe/Irkutsk placement.
            for region_constraint in reversed(folder.region_constraints):
                if self.geography.contains(region, region_constraint):
                    continue
                region_mismatch = True
                if self.geography.may_overlap(
                    region, region_constraint
                ) or self.geography.accepts_folder_convention(
                    region, region_constraint
                ):
                    # Overlap and library conventions avoid conflicts but do
                    # not establish containment or justify a move.
                    continue
                if self.geography.contains(region_constraint, region):
                    if not scope.precise_regions:
                        continue
                    yield Finding(
                        "name_geography_too_broad",
                        f"filename specifies {region.name!r}, but folder specifies"
                        f" {region_constraint.name!r}; rename the Article or move it",
                    )
                else:
                    yield Finding(
                        "region_mismatch",
                        f"filename specifies {region.name!r}, which is not covered"
                        f" by {region_constraint.name!r} under the geographic coverage rules; review"
                        " geographic overlap, the name, or placement",
                    )
                break
        if not mismatches and not region_mismatch and not taxonomic_paths:
            suggestions = self.geographic_suggestions(scope, path)
            if suggestions:
                yield Finding(
                    "folder_geography_too_broad",
                    f"filename geography has a more specific existing folder than"
                    f" {location}",
                    suggestions,
                )


@functools.cache
def get_validator() -> FolderValidator:
    return FolderValidator.from_database(
        tuple(art.path_list())
        for art in Article.select_valid()
        if art.path and art.path != "NOFILE"
    )


def clear_caches() -> None:
    get_validator.cache_clear()


def lint(art: Article) -> Iterable[str]:
    if art.path is None or art.path == "NOFILE":
        return
    for finding in get_validator().validate(art):
        yield str(finding)
