import pytest

from taxonomy.db import models
from taxonomy.db.constants import (
    AgeClass,
    ArticleKind,
    ArticleType,
    Group,
    Rank,
    RegionKind,
    TypeSpeciesDesignation,
)
from taxonomy.db.models.article import Article, folder_validator, lint
from taxonomy.db.models.base import LintConfig


@pytest.fixture
def validator() -> folder_validator.FolderValidator:
    chordate = models.Taxon.virtual(
        age=AgeClass.extant, valid_name="Chordata", rank=Rank.phylum, parent=None
    )
    mammal = models.Taxon.virtual(
        age=AgeClass.extant, valid_name="Mammalia", rank=Rank.class_, parent=chordate
    )
    bat = models.Taxon.virtual(
        age=AgeClass.extant, valid_name="Chiroptera", rank=Rank.order, parent=mammal
    )
    vampire = models.Taxon.virtual(
        age=AgeClass.extant, valid_name="Desmodus", rank=Rank.genus, parent=bat
    )
    rodent = models.Taxon.virtual(
        age=AgeClass.extant, valid_name="Rodentia", rank=Rank.order, parent=mammal
    )
    mus = models.Taxon.virtual(
        age=AgeClass.extant, valid_name="Mus", rank=Rank.genus, parent=rodent
    )
    zyzomys = models.Taxon.virtual(
        age=AgeClass.extant, valid_name="Zyzomys", rank=Rank.genus, parent=rodent
    )
    argurus = models.Taxon.virtual(
        age=AgeClass.extant,
        valid_name="Zyzomys argurus",
        rank=Rank.species,
        parent=zyzomys,
    )
    bird = models.Taxon.virtual(
        age=AgeClass.extant, valid_name="Aves", rank=Rank.class_, parent=chordate
    )
    pan = models.Taxon.virtual(
        age=AgeClass.extant, valid_name="Pan", rank=Rank.genus, parent=mammal
    )
    clade = models.Taxon.virtual(
        age=AgeClass.extant, valid_name="Pan-Aves", rank=Rank.unranked, parent=None
    )
    earth = models.Region.virtual(name="Earth", parent=None)
    africa = models.Region.virtual(name="Africa", parent=earth)
    kenya = models.Region.virtual(name="Kenya", parent=africa)
    europe = models.Region.virtual(name="Europe", parent=earth)
    france = models.Region.virtual(name="France", parent=europe)
    britain = models.Region.virtual(name="United Kingdom", parent=europe)
    names = [
        models.Name.virtual(
            original_name="Mus argurus",
            corrected_original_name="Mus argurus",
            group=Group.species,
            original_citation=Article.virtual(),
            taxon=argurus,
        ),
        models.Name.virtual(
            original_name="Mus argurus",
            corrected_original_name="Mus argurus",
            group=Group.species,
            original_citation=Article.virtual(),
            taxon=mus,
        ),
    ]
    folders = [
        "Mammalia/Inter-group/Africa/Kenya",
        "Mammalia/Inter-group/Europe/France",
        "Mammalia/Inter-group/Europe/UK",
        "Chiroptera/Desmodus",
        "Rodentia/Mus",
        "Rodentia/Zyzomys",
        "Aves/Inter-group",
        "Inter-group/Africa/Kenya",
        "Inter-group/Europe/France",
        "Various/Reviews",
        "Chordata",
    ]
    return folder_validator.FolderValidator(
        [
            chordate,
            mammal,
            bat,
            vampire,
            rodent,
            mus,
            zyzomys,
            argurus,
            bird,
            pan,
            clade,
        ],
        [earth, africa, kenya, europe, france, britain],
        names,
        (tuple(path.split("/")) for path in folders),
    )


def article(name: str, path: str | None, *, title: str | None = None) -> Article:
    return Article.virtual(name=name, path=path, title=title)


def test_audit_taxon_nesting(validator: folder_validator.FolderValidator) -> None:
    sciuridae = models.Taxon.virtual(
        valid_name="Sciuridae",
        age=AgeClass.extant,
        rank=Rank.family,
        parent=validator.taxa["Rodentia"][0],
    )
    folders = [
        ("Mammalia",),
        ("Rodentia", "Sciuridae"),
        ("Mammalia", "Sciuridae"),  # Intermediate ranks may be skipped.
        ("Chiroptera", "Topics", "Sciuridae"),
    ]
    audit = folder_validator.FolderValidator(
        [sciuridae, *(t for taxa in validator.taxa.values() for t in taxa)],
        [],
        [],
        folders,
    )
    findings = list(audit.audit_structure({}))
    assert [finding.code for finding in findings] == ["taxon_nesting"]
    assert "Chiroptera/Topics/Sciuridae" in findings[0].message
    assert findings[0].suggestions == (("Rodentia",),)


@pytest.mark.parametrize(
    ("child_path", "expected_parent"),
    [
        ("Amniota/Sauropterygia/Thalattosauria", "Amniota"),
        ("Amniota/Plesiosauria", "Amniota/Sauropterygia"),
        ("Amniota/Sauropterygia/Plesiosauria", None),
        ("Plesiosauria", None),
    ],
)
def test_audit_nesting_suggests_existing_ancestor_directory(
    child_path: str, expected_parent: str | None
) -> None:
    taxa: dict[str, models.Taxon] = {}
    for name, parent in (
        ("Amniota", None),
        ("Neodiapsida", "Amniota"),
        ("Sauropterygia", "Neodiapsida"),
        ("Plesiosauria", "Sauropterygia"),
        ("Thalattosauria", "Neodiapsida"),
    ):
        taxa[name] = models.Taxon.virtual(
            valid_name=name,
            age=AgeClass.fossil,
            rank=Rank.unranked,
            parent=taxa[parent] if parent is not None else None,
        )
    audit = folder_validator.FolderValidator(
        taxa.values(),
        [],
        [],
        [
            ("Amniota", "Sauropterygia"),
            ("Reptilia", "Sauropterygia"),
            tuple(child_path.split("/")),
        ],
    )
    findings = list(audit.audit_structure({}))
    if expected_parent is None:
        assert findings == []
    else:
        assert [finding.code for finding in findings] == ["taxon_nesting"]
        assert child_path in findings[0].message
        assert findings[0].suggestions == (tuple(expected_parent.split("/")),)


def test_audit_geographic_folders() -> None:
    europe = models.Region.virtual(
        name="Europe", kind=RegionKind.continent, parent=None
    )
    france = models.Region.virtual(
        name="France", kind=RegionKind.country, parent=europe
    )
    uk = models.Region.virtual(
        name="United Kingdom", kind=RegionKind.country, parent=europe
    )
    germany = models.Region.virtual(
        name="Germany", kind=RegionKind.country, parent=europe
    )
    africa = models.Region.virtual(
        name="Africa", kind=RegionKind.continent, parent=None
    )
    kenya = models.Region.virtual(name="Kenya", kind=RegionKind.country, parent=africa)
    articles = {
        name: article(name, None)
        for name in (
            "Germany-1.pdf",
            "Germany-2.pdf",
            "Germany-3.pdf",
            "Germany, France-review.pdf",
            "France-1.pdf",
            "France-2.pdf",
            "France-3.pdf",
        )
    }
    folders = {
        ("Europe",): articles.values(),
        ("Europe", "UK"): (),
        ("Europe", "Kenya"): (),
        ("Europe", "Maps", "France"): (),
        ("Inter-group", "Voyages", "Africa", "Europe"): (),
    }
    audit = folder_validator.FolderValidator(
        [],
        [europe, france, uk, germany, africa, kenya],
        [],
        folders,
        geography_outside_inter_group=True,
    )
    findings = list(audit.audit_structure(folders))
    assert [str(finding) for finding in findings] == [
        "region_nesting: 'Europe/Kenya' is outside the coverage of 'Europe'",
        "missing_child_folder: 3 files directly in 'Europe' fit 'Europe/Germany'",
    ]


@pytest.mark.parametrize(
    ("narrow_papers", "broad_papers", "existing_child"),
    [(3, 0, None), (3, 2, "Sciurus"), (3, 3, None), (2, 1, None), (3, 0, "Sciuridae")],
)
def test_missing_folders_use_broader_taxon_for_identical_support(
    validator: folder_validator.FolderValidator,
    narrow_papers: int,
    broad_papers: int,
    existing_child: str | None,
) -> None:
    rodentia = validator.taxa["Rodentia"][0]
    muridae = models.Taxon.virtual(
        valid_name="Muridae", age=AgeClass.extant, rank=Rank.family, parent=rodentia
    )
    sciuridae = models.Taxon.virtual(
        valid_name="Sciuridae", age=AgeClass.extant, rank=Rank.family, parent=rodentia
    )
    sciurus = models.Taxon.virtual(
        valid_name="Sciurus", age=AgeClass.extant, rank=Rank.genus, parent=sciuridae
    )
    parent = ("Rodentia",)
    narrow_names = [f"Sciurus-{index}.pdf" for index in range(narrow_papers)]
    broad_names = [f"Sciuridae-{index}.pdf" for index in range(broad_papers)]
    articles = {name: article(name, None) for name in [*narrow_names, *broad_names]}
    folders = {
        parent: articles.values(),
        (*parent, "Mus"): (),
        (*parent, "Muridae"): (),
    }
    if existing_child:
        folders[(*parent, existing_child)] = ()
    audit = folder_validator.FolderValidator(
        [rodentia, validator.taxa["Mus"][0], muridae, sciuridae, sciurus],
        [],
        [],
        folders,
    )
    missing = {
        finding.target[-1]: [art.name for art in finding.articles]
        for finding in audit.audit_structure(folders)
        if isinstance(finding, folder_validator.MissingChildFolder)
    }
    expected = {}
    if (
        existing_child != "Sciurus"
        and narrow_papers >= 3
        and (broad_papers or existing_child == "Sciuridae")
    ):
        expected["Sciurus"] = narrow_names
    if narrow_papers < 3 or (existing_child is None and not broad_papers):
        broad_names.extend(narrow_names)
    if existing_child != "Sciuridae" and len(broad_names) >= 3:
        expected["Sciuridae"] = sorted(broad_names)
    assert missing == expected


def test_ascii_region_name_resolution() -> None:
    mexico = models.Region.virtual(name="Mexico", parent=None)
    state = models.Region.virtual(name="San Luis Potosí", parent=mexico)
    unrelated = models.Region.virtual(name="San Luis", parent=None)
    mammal = models.Taxon.virtual(
        valid_name="Mammalia", rank=Rank.class_, age=AgeClass.extant, parent=None
    )
    validator = folder_validator.FolderValidator(
        [mammal],
        [mexico, state, unrelated],
        [],
        [("Mammalia", "Inter-group", "Mexico", "San Luis Potosi")],
    )
    assert validator.region("San Luis Potosi") == state
    assert validator.region("San Luis Potosí") == state
    art = article(
        "Mammalia San Luis Potosi.pdf", "Mammalia/Inter-group/Mexico/San Luis Potosi"
    )
    scope, _ = validator.scope(art)
    assert scope is not None and scope.regions == (state,)
    assert list(validator.validate(art)) == []


def test_ascii_region_collisions_are_ambiguous() -> None:
    plain = models.Region.virtual(name="Malaga", parent=None)
    accented = models.Region.virtual(name="Málaga", parent=None)
    validator = folder_validator.FolderValidator([], [plain, accented], [], [])
    assert validator.region("Malaga") is None
    assert validator.region("Málaga") == accented


@pytest.fixture
def homonym_validator() -> folder_validator.FolderValidator:
    regions: dict[str, models.Region] = {}
    for name, parent in (
        ("Earth", None),
        ("Asia", "Earth"),
        ("Georgia", "Asia"),
        ("Tbilisi", "Georgia"),
        ("North America", "Earth"),
        ("United States", "North America"),
        ("Georgia (United States)", "United States"),
        ("Europe", "Earth"),
        ("United Kingdom", "Europe"),
        ("England", "United Kingdom"),
        ("Norfolk", "England"),
        ("France", "Europe"),
        ("Seine-et-Marne", "France"),
        ("Netherlands", "Europe"),
        ("Portugal", "Europe"),
        ("Madeira", "Portugal"),
        ("Oceania", "Earth"),
        ("Australia", "Oceania"),
        ("Norfolk Island", "Australia"),
        ("South America", "Earth"),
        ("Brazil", "South America"),
    ):
        regions[name] = models.Region.virtual(
            name=name, parent=regions.get(parent) if parent else None
        )
    return folder_validator.FolderValidator(
        [],
        regions.values(),
        [],
        [
            ("Inter-group", "North America", "USA", "Georgia"),
            ("Inter-group", "Asia", "Georgia"),
            ("Inter-group", "Europe", "UK", "Norfolk"),
            ("Inter-group", "Oceania", "Australia", "Norfolk Island"),
        ],
    )


@pytest.mark.parametrize(
    ("parent", "region_name"), [("USA", "Georgia (United States)"), ("Asia", "Georgia")]
)
def test_folder_homonym_uses_enclosing_region(
    homonym_validator: folder_validator.FolderValidator, parent: str, region_name: str
) -> None:
    scope = homonym_validator.folder_scope(("Inter-group", parent, "Georgia"))
    assert scope.region is not None and scope.region.name == region_name


@pytest.mark.parametrize(
    ("place", "path", "codes"),
    [
        ("Georgia", "USA/Georgia", []),
        ("Georgia", "Asia/Georgia", []),
        ("Georgia", "Europe/France", ["region_mismatch"]),
        ("Georgia", "Asia/USA", ["region_mismatch"]),
        ("Norfolk", "Europe/UK/Norfolk", []),
        ("Norfolk", "Oceania/Australia", []),
        ("Norfolk", "South America/Brazil", ["region_mismatch"]),
    ],
)
def test_unresolved_homonyms_check_all_interpretations(
    homonym_validator: folder_validator.FolderValidator,
    place: str,
    path: str,
    codes: list[str],
) -> None:
    art = article(f"{place}-review.pdf", f"Inter-group/{path}")
    scope, _ = homonym_validator.scope(art)
    assert scope is not None and not scope.complete_regions
    assert scope.regions == ()
    assert len(scope.ambiguous_regions) == 1
    assert [f.code for f in homonym_validator.validate(art)] == codes


@pytest.mark.parametrize(
    ("place", "title", "path", "expected", "codes"),
    [
        (
            "Norfolk",
            "Vertebrates of Norfolk Island",
            "Europe/UK",
            "Norfolk Island",
            ["region_mismatch"],
        ),
        (
            "Norfolk",
            "Mammals of Norfolk, England",
            "Oceania/Australia",
            "Norfolk",
            ["region_mismatch"],
        ),
        (
            "Georgia",
            "Mammals of Georgia, USA",
            "Asia/Georgia",
            "Georgia (United States)",
            ["region_mismatch"],
        ),
        (
            "Georgia",
            "Mammals of Georgia, Asia",
            "USA/Georgia",
            "Georgia",
            ["region_mismatch"],
        ),
        (
            "Georgia Tbilisi",
            "Mammals of Tbilisi",
            "USA/Georgia",
            "Tbilisi",
            ["region_mismatch"],
        ),
        (
            "Norfolk Island",
            "Vertebrates",
            "Oceania/Australia/Norfolk Island",
            "Norfolk Island",
            [],
        ),
    ],
)
def test_independent_context_resolves_homonyms(
    homonym_validator: folder_validator.FolderValidator,
    place: str,
    title: str,
    path: str,
    expected: str,
    codes: list[str],
) -> None:
    art = article(f"{place}-review.pdf", f"Inter-group/{path}", title=title)
    scope, _ = homonym_validator.scope(art)
    assert scope is not None and [r.name for r in scope.regions] == [expected]
    assert [f.code for f in homonym_validator.validate(art)] == codes


def test_title_mentions_do_not_imply_qualified_geography(
    homonym_validator: folder_validator.FolderValidator,
) -> None:
    for title in (
        "Comparison of Georgia and the United States",
        "The mammals of Norfolk Island and Norfolk, England",
    ):
        place = "Georgia" if "Georgia" in title else "Norfolk"
        art = article(f"{place}-review.pdf", "Inter-group", title=title)
        scope, _ = homonym_validator.scope(art)
        assert scope is not None and scope.ambiguous_regions
        assert list(homonym_validator.validate(art)) == []


def test_ambiguous_folder_ancestor_does_not_support_a_move(
    homonym_validator: folder_validator.FolderValidator,
) -> None:
    validator = folder_validator.FolderValidator(
        [],
        [r for matches in homonym_validator.regions.values() for r in matches],
        [],
        [("Inter-group", "Georgia", "Tbilisi")],
    )
    art = article("Georgia Tbilisi-review.pdf", "Inter-group")
    assert list(validator.validate(art)) == []


def test_ambiguous_region_still_takes_precedence_over_taxon(
    homonym_validator: folder_validator.FolderValidator,
) -> None:
    taxon = models.Taxon.virtual(
        valid_name="Georgia", age=AgeClass.extant, rank=Rank.genus, parent=None
    )
    validator = folder_validator.FolderValidator(
        [taxon],
        [r for matches in homonym_validator.regions.values() for r in matches],
        [],
        [("Inter-group", "Georgia")],
    )
    scope = validator.folder_scope(("Inter-group", "Georgia"))
    assert scope.region is None and scope.taxon is None
    assert validator.folder_scope(("Georgia",)).taxon == taxon


def test_unknown_complete_phrase_does_not_fall_back_to_prefix(
    homonym_validator: folder_validator.FolderValidator,
) -> None:
    art = article("Netherlands Antilles-review.pdf", "Inter-group/South America")
    scope, _ = homonym_validator.scope(art)
    assert scope is not None and not scope.complete_regions and not scope.regions
    assert list(homonym_validator.validate(art)) == []


@pytest.mark.parametrize(
    ("place", "title", "expected"),
    [
        (
            "Brazil Jiparana, Madeira",
            "Primates at the confluence of the Jiparaná and Madeira Rivers in Amazonas and Rondônia, Brazil",
            ["Brazil", "Brazil"],
        ),
        (
            "Brazil Jiparana, Madeira",
            "Primates of Brazil and Madeira",
            ["Brazil", "Madeira"],
        ),
        ("Brazil, Madeira", "Faunas of Brazil and Madeira", ["Brazil", "Madeira"]),
        (
            "Brazil Jiparana, France",
            "Faunas of Jiparana and France",
            ["Brazil", "France"],
        ),
    ],
)
def test_comma_localities_need_independent_title_evidence(
    homonym_validator: folder_validator.FolderValidator,
    place: str,
    title: str,
    expected: list[str],
) -> None:
    art = article(
        f"{place}-review.pdf", "Inter-group/South America/Brazil", title=title
    )
    scope, _ = homonym_validator.scope(art)
    assert scope is not None and [r.name for r in scope.regions] == expected
    codes = [f.code for f in homonym_validator.validate(art)]
    assert codes == ([] if expected == ["Brazil", "Brazil"] else ["region_mismatch"])


@pytest.mark.parametrize(
    "path",
    [
        "Inter-group/Multi-continent/Cenozoic/Quaternary/Voyages/France",
        "Inter-group/Nomenclature/Dating/Books/UK",
        "Inter-group/Nomenclature/Dating/Periodicals/France",
    ],
)
def test_provenance_geography_does_not_constrain_subjects(
    validator: folder_validator.FolderValidator, path: str
) -> None:
    folder = validator.folder_scope(tuple(path.split("/")))
    assert folder.provenance_branch
    assert folder.region is None
    assert list(validator.validate(article("Kenya-review.pdf", path))) == []


def test_subject_geography_before_provenance_is_preserved(
    validator: folder_validator.FolderValidator,
) -> None:
    art = article("Mammalia Kenya.pdf", "Mammalia/Inter-group/Europe/Voyages/France")
    findings = list(validator.validate(art))
    assert [f.code for f in findings] == ["region_mismatch"]
    assert "'Europe'" in findings[0].message
    assert "'France'" not in findings[0].message


def test_phylogenetic_dating_is_not_publication_provenance(
    validator: folder_validator.FolderValidator,
) -> None:
    path = "Mammalia/Inter-group/Phylogeny/Dating/Europe"
    assert not validator.folder_scope(tuple(path.split("/"))).provenance_branch
    assert (
        [f.code for f in validator.validate(article("Mammalia Kenya.pdf", path))]
        == ["region_mismatch"]
    )


@pytest.fixture
def coverage_validator() -> folder_validator.FolderValidator:
    regions: dict[str, models.Region] = {}
    for name, parent in (
        ("Earth", None),
        ("Europe", "Earth"),
        ("Asia", "Earth"),
        ("Oceania", "Earth"),
        ("Eastern Europe", "Europe"),
        ("Western Asia", "Asia"),
        ("Turkey", "Western Asia"),
        ("Cyprus", "Western Asia"),
        ("Russia", "Eastern Europe"),
        ("Irkutsk Oblast", "Russia"),
        ("Moscow", "Russia"),
        ("Sakha", "Russia"),
        ("France", "Europe"),
        ("Malaysia", "Asia"),
        ("Peninsular Malaysia", "Malaysia"),
        ("Borneo", "Asia"),
        ("Sabah", "Malaysia"),
        ("Sarawak", "Malaysia"),
        ("Brunei", "Asia"),
        ("Labuan", "Malaysia"),
        ("Indonesia", "Asia"),
        ("Southeastern Asia", "Asia"),
        ("Java", "Indonesia"),
        ("Madura", "Java"),
        ("Sumatra", "Indonesia"),
        ("Kalimantan", "Indonesia"),
        ("West Kalimantan", "Kalimantan"),
        ("New Guinea", "Oceania"),
        ("Western New Guinea", "Indonesia"),
        ("Papua", "Western New Guinea"),
        ("Misool", "Western New Guinea"),
        ("Lesser Sunda Islands", "Indonesia"),
        ("Bali", "Lesser Sunda Islands"),
        ("Papua New Guinea", "Oceania"),
        ("New Britain", "Papua New Guinea"),
    ):
        regions[name] = models.Region.virtual(
            name=name, parent=regions[parent] if parent else None
        )
    mammal = models.Taxon.virtual(
        valid_name="Mammalia", rank=Rank.class_, age=AgeClass.extant, parent=None
    )
    return folder_validator.FolderValidator(
        [mammal],
        regions.values(),
        [],
        [
            tuple(("Mammalia/Inter-group/" + path).split("/"))
            for path in (
                "Asia/Russia/Irkutsk Oblast",
                "Europe/Russia",
                "Europe/France",
                "Asia/Borneo",
                "Asia/Malaysia",
                "Asia/Indonesia",
                "Oceania/New Guinea/Western New Guinea",
                "Oceania/Papua New Guinea",
            )
        ],
    )


@pytest.mark.parametrize(
    ("inner", "outer"),
    [
        ("Sabah", "Borneo"),
        ("Sarawak", "Borneo"),
        ("Brunei", "Borneo"),
        ("Labuan", "Borneo"),
        ("West Kalimantan", "Borneo"),
        ("Java", "Asia"),
        ("Madura", "Southeastern Asia"),
        ("Sumatra", "Southeastern Asia"),
        ("Papua", "New Guinea"),
        ("Papua", "Oceania"),
        ("Papua", "Indonesia"),
        ("Irkutsk Oblast", "Asia"),
        ("Irkutsk Oblast", "Russia"),
        ("Moscow", "Europe"),
    ],
)
def test_geographic_coverage_contains(
    coverage_validator: folder_validator.FolderValidator, inner: str, outer: str
) -> None:
    regions = coverage_validator.geography.regions
    assert coverage_validator.geography.contains(regions[inner], regions[outer])


@pytest.mark.parametrize(
    ("inner", "outer"),
    [
        ("Russia", "Europe"),
        ("Russia", "Asia"),
        ("Turkey", "Europe"),
        ("Turkey", "Asia"),
        ("Irkutsk Oblast", "Europe"),
        ("Moscow", "Asia"),
        ("Indonesia", "Asia"),
        ("Papua", "Asia"),
        ("Indonesia", "Borneo"),
        ("Malaysia", "Borneo"),
        ("Papua New Guinea", "New Guinea"),
    ],
)
def test_overlap_is_not_containment(
    coverage_validator: folder_validator.FolderValidator, inner: str, outer: str
) -> None:
    regions = coverage_validator.geography.regions
    assert not coverage_validator.geography.contains(regions[inner], regions[outer])


def test_overlap_is_symmetric_but_not_transitive(
    coverage_validator: folder_validator.FolderValidator,
) -> None:
    geo = coverage_validator.geography
    regions = geo.regions
    assert geo.may_overlap(regions["Russia"], regions["Asia"])
    assert geo.may_overlap(regions["Asia"], regions["Russia"])
    assert not geo.may_overlap(regions["Russia"], regions["Borneo"])
    assert not geo.may_overlap(regions["Peninsular Malaysia"], regions["Borneo"])
    assert not geo.may_overlap(regions["New Britain"], regions["New Guinea"])
    assert geo.may_overlap(regions["Sakha"], regions["Asia"])
    assert geo.may_overlap(regions["Sakha"], regions["Europe"])
    assert not geo.may_overlap(regions["Irkutsk Oblast"], regions["Europe"])
    assert geo.may_overlap(
        regions["Lesser Sunda Islands"], regions["Southeastern Asia"]
    )
    assert not geo.may_overlap(regions["Papua"], regions["Southeastern Asia"])
    assert regions["Russia"].parent == regions["Eastern Europe"]
    assert regions["Sabah"].parent == regions["Malaysia"]


@pytest.mark.parametrize(
    ("name", "folder", "expected"),
    [
        ("Mammalia Russia.pdf", "Asia", []),
        ("Mammalia Russia.pdf", "Europe", []),
        ("Mammalia Turkey.pdf", "Europe", []),
        ("Mammalia Turkey.pdf", "Asia", []),
        ("Mammalia Cyprus.pdf", "Europe", ["region_mismatch"]),
        ("Mammalia Cyprus.pdf", "Asia", []),
        ("Mammalia Russia.pdf", "Europe/France", ["region_mismatch"]),
        ("Mammalia Russia Irkutsk.pdf", "Asia/Russia/Irkutsk Oblast", []),
        ("Mammalia Russia Irkutsk.pdf", "Europe/Russia", ["region_mismatch"]),
        ("Mammalia Sabah.pdf", "Asia/Borneo", []),
        ("Mammalia Borneo.pdf", "Asia/Malaysia", []),
        ("Mammalia Malaysia.pdf", "Asia/Borneo", []),
        ("Mammalia New Guinea.pdf", "Oceania/Papua New Guinea", []),
        ("Mammalia Papua.pdf", "Oceania/New Guinea", ["folder_geography_too_broad"]),
        ("Mammalia W New Guinea.pdf", "Oceania/New Guinea/Western New Guinea", []),
        (
            "Mammalia New Guinea.pdf",
            "Oceania/New Guinea/Western New Guinea",
            ["name_geography_too_broad"],
        ),
        ("Mammalia New Britain.pdf", "Oceania/New Guinea", []),
        ("Mammalia New Britain.pdf", "Oceania/New Guinea/Papua New Guinea", []),
        ("Mammalia Indonesia Bali, Misool.pdf", "Asia/Indonesia", []),
        ("Mammalia Indonesia Misool.pdf", "Asia/Indonesia", []),
        ("Mammalia Indonesia Misool.pdf", "Asia/Southeastern Asia/Indonesia", []),
        ("Mammalia Indonesia Misool.pdf", "Asia/Malaysia", ["region_mismatch"]),
        ("Mammalia New Britain.pdf", "Asia/Indonesia", ["region_mismatch"]),
        (
            "Mammalia New Britain.pdf",
            "Oceania/New Guinea/Western New Guinea",
            ["region_mismatch"],
        ),
        ("Mammalia Bali.pdf", "Oceania/New Guinea", ["region_mismatch"]),
    ],
)
def test_coverage_in_folder_validation(
    coverage_validator: folder_validator.FolderValidator,
    name: str,
    folder: str,
    expected: list[str],
) -> None:
    findings = list(
        coverage_validator.validate(article(name, "Mammalia/Inter-group/" + folder))
    )
    assert [finding.code for finding in findings] == expected


def test_folder_conventions_are_directional_and_not_containment(
    coverage_validator: folder_validator.FolderValidator,
) -> None:
    geo = coverage_validator.geography
    regions = geo.regions
    for subject, folder in (("Misool", "Asia"), ("New Britain", "New Guinea")):
        assert geo.accepts_folder_convention(regions[subject], regions[folder])
        assert not geo.accepts_folder_convention(regions[folder], regions[subject])
        assert not geo.contains(regions[subject], regions[folder])
        scope = folder_validator.Scope(
            (), (regions[subject],), complete_taxa=False, complete_regions=True
        )
        path = ("Mammalia", "Inter-group", folder)
        assert not coverage_validator.geography_fits(scope, path)


def test_coverage_suggestions_require_full_coverage(
    coverage_validator: folder_validator.FolderValidator,
) -> None:
    assert (
        list(
            coverage_validator.validate(
                article("Mammalia Russia.pdf", "Mammalia/Inter-group")
            )
        )
        == []
    )
    findings = list(
        coverage_validator.validate(
            article("Mammalia Sabah.pdf", "Mammalia/Inter-group/Asia")
        )
    )
    assert findings[0].suggestions == (
        ("Mammalia", "Inter-group", "Asia", "Borneo"),
        ("Mammalia", "Inter-group", "Asia", "Malaysia"),
    )
    findings = list(
        coverage_validator.validate(
            article("Mammalia Russia Irkutsk.pdf", "Mammalia/Inter-group")
        )
    )
    assert findings[0].suggestions == (
        ("Mammalia", "Inter-group", "Asia", "Russia", "Irkutsk Oblast"),
    )


@pytest.mark.parametrize(
    ("name", "island"),
    [
        ("Herpetofauna Java (Schlegel 1826) (Nachrichten)", "Java"),
        ("Herpetofauna Sumatra.pdf", "Sumatra"),
    ],
)
def test_root_herpetofauna_suggests_indonesian_island_folder(
    coverage_validator: folder_validator.FolderValidator, name: str, island: str
) -> None:
    destination = ("Inter-group", "Asia", "Indonesia", island)
    validator = folder_validator.FolderValidator(
        [], coverage_validator.geography.regions.values(), [], [destination]
    )
    (finding,) = validator.validate(article(name, None), path=())
    assert finding.suggestions == (destination,)


def test_taxonomic_destination_requires_full_geographic_coverage(
    coverage_validator: folder_validator.FolderValidator,
) -> None:
    bat = models.Taxon.virtual(
        valid_name="Desmodus",
        rank=Rank.genus,
        age=AgeClass.extant,
        parent=coverage_validator.taxa["Mammalia"][0],
    )
    coverage_validator.taxa["Desmodus"].append(bat)
    destination = ("Mammalia", "Inter-group", "Asia", "Desmodus")
    coverage_validator.taxon_folders[bat] = [destination]
    assert (
        list(coverage_validator.validate(article("Desmodus Russia.pdf", "Mammalia")))
        == []
    )
    findings = list(
        coverage_validator.validate(article("Desmodus Russia Irkutsk.pdf", "Mammalia"))
    )
    assert findings[0].code == "folder_too_broad"
    assert findings[0].suggestions == (destination,)


def test_region_wins_inside_intergroup_but_genus_is_preserved_elsewhere() -> None:
    mammal = models.Taxon.virtual(
        valid_name="Mammalia", rank=Rank.class_, age=AgeClass.extant, parent=None
    )
    snake = models.Taxon.virtual(
        valid_name="Arizona", rank=Rank.genus, age=AgeClass.extant, parent=None
    )
    state = models.Region.virtual(name="Arizona", parent=None)
    validator = folder_validator.FolderValidator(
        [mammal, snake],
        [state],
        [],
        [("Mammalia", "Inter-group", "Arizona"), ("Arizona",)],
    )
    regional = validator.folder_scope(("Mammalia", "Inter-group", "Arizona"))
    assert regional.taxon == mammal
    assert regional.region == state
    assert validator.taxon_folders[snake] == [("Arizona",)]
    assert (
        list(
            validator.validate(
                article("Mammalia Arizona.pdf", "Mammalia/Inter-group/Arizona")
            )
        )
        == []
    )
    assert list(validator.validate(article("Arizona.pdf", "Arizona"))) == []
    assert (
        [f.code for f in validator.validate(article("Mammalia.pdf", "Arizona"))]
        == ["taxon_mismatch"]
    )

    assert validator.folder_scope(("Mammalia", "Arizona")).taxon == mammal
    assert validator.folder_scope(("Mammalia", "Arizona")).region is None
    assert (
        list(validator.validate(article("Mammalia Arizona.pdf", "Mammalia/Arizona")))
        == []
    )
    snake_parent = models.Taxon.virtual(
        valid_name="Colubrinae", rank=Rank.subfamily, age=AgeClass.extant, parent=None
    )
    snake.parent = snake_parent
    validator.taxa["Colubrinae"].append(snake_parent)
    taxonomic = validator.folder_scope(("Colubrinae", "Arizona"))
    assert taxonomic.taxon == snake
    assert taxonomic.region is None


@pytest.fixture
def trace_validator() -> folder_validator.FolderValidator:
    chordate = models.Taxon.virtual(
        valid_name="Chordata", rank=Rank.phylum, age=AgeClass.extant, parent=None
    )
    mammal = models.Taxon.virtual(
        valid_name="Mammalia", rank=Rank.class_, age=AgeClass.extant, parent=chordate
    )
    bird = models.Taxon.virtual(
        valid_name="Aves", rank=Rank.class_, age=AgeClass.extant, parent=chordate
    )
    tracks = models.Taxon.virtual(
        valid_name="Vertebratichnia",
        rank=Rank.unranked,
        age=AgeClass.track,
        parent=chordate,
    )
    family = models.Taxon.virtual(
        valid_name="Pteraichnidae", rank=Rank.family, age=AgeClass.track, parent=tracks
    )
    genus = models.Taxon.virtual(
        valid_name="Pteraichnus", rank=Rank.genus, age=AgeClass.track, parent=family
    )
    other = models.Taxon.virtual(
        valid_name="Avipedia", rank=Rank.class_, age=AgeClass.track, parent=tracks
    )
    traces = models.Taxon.virtual(
        valid_name="Ichnotaxa", rank=Rank.unranked, age=AgeClass.ichno, parent=chordate
    )
    bites = models.Taxon.virtual(
        valid_name="Morsichnus", rank=Rank.genus, age=AgeClass.bite_trace, parent=traces
    )
    dimorphodon = models.Taxon.virtual(
        valid_name="Morsichnus dimorphodon",
        rank=Rank.species,
        age=AgeClass.bite_trace,
        parent=bites,
    )
    africa = models.Region.virtual(name="Africa", parent=None)
    europe = models.Region.virtual(name="Europe", parent=None)
    return folder_validator.FolderValidator(
        [
            chordate,
            mammal,
            bird,
            tracks,
            family,
            genus,
            other,
            traces,
            bites,
            dimorphodon,
        ],
        [africa, europe],
        [
            models.Name.virtual(
                original_name="Machichnus dimorphodon",
                corrected_original_name="Machichnus dimorphodon",
                original_citation=None,
                taxon=dimorphodon,
            )
        ],
        [
            tuple(path.split("/"))
            for path in (
                "Mammalia",
                "Aves",
                "Chordata/Ichnotaxa",
                "Chordata/Vertebratichnia/Avipedia",
                "Chordata/Vertebratichnia/Pteraichnidae/Pteraichnus",
                "Chordata/Vertebratichnia/Aves (ichnotaxa)/Inter-group/Africa",
                "Chordata/Vertebratichnia/Aves (ichnotaxa)/Inter-group/Europe",
            )
        ],
    )


def test_producers_not_compared_with_trace_taxa(
    trace_validator: folder_validator.FolderValidator,
) -> None:
    for path in ("Chordata/Vertebratichnia", "Chordata/Vertebratichnia/Avipedia"):
        assert list(trace_validator.validate(article("Aves-tracks.pdf", path))) == []
    assert list(trace_validator.validate(article("Pteraichnus.pdf", "Aves"))) == []


def test_explicit_trace_producer_constraint(
    trace_validator: folder_validator.FolderValidator,
) -> None:
    path = "Chordata/Vertebratichnia/Aves (ichnotaxa)"
    assert list(trace_validator.validate(article("Aves-tracks.pdf", path))) == []
    assert (
        [f.code for f in trace_validator.validate(article("Mammalia-tracks.pdf", path))]
        == ["taxon_mismatch"]
    )
    findings = list(trace_validator.validate(article("Mammalia-tracks.pdf", path)))
    assert findings[0].suggestions == ()  # Do not suggest plain Mammalia.


def test_bite_trace_mismatch_suggests_unranked_ichnotaxon_folder(
    trace_validator: folder_validator.FolderValidator,
) -> None:
    art = article("Machichnus dimorphodon nov.pdf", "Chordata/Vertebratichnia")
    findings = list(trace_validator.validate(art))
    assert [f.code for f in findings] == ["taxon_mismatch"]
    assert findings[0].suggestions == (("Chordata", "Ichnotaxa"),)
    assert "consider 'Chordata/Ichnotaxa'" in str(findings[0])
    assert list(trace_validator.validate(art, path=findings[0].suggestions[0])) == []
    assert art.path == "Chordata/Vertebratichnia"
    assert art.name == "Machichnus dimorphodon nov.pdf"


def test_trace_taxa_still_checked_against_trace_taxa(
    trace_validator: folder_validator.FolderValidator,
) -> None:
    assert [
        f.code
        for f in trace_validator.validate(
            article("Pteraichnus.pdf", "Chordata/Vertebratichnia/Avipedia")
        )
    ] == ["taxon_mismatch"]
    findings = list(
        trace_validator.validate(
            article("Pteraichnus.pdf", "Chordata/Vertebratichnia/Pteraichnidae")
        )
    )
    assert [f.code for f in findings] == ["folder_too_broad"]
    assert findings[0].suggestions == (
        ("Chordata", "Vertebratichnia", "Pteraichnidae", "Pteraichnus"),
    )


def test_trace_collection_geography_is_still_checked(
    trace_validator: folder_validator.FolderValidator,
) -> None:
    path = "Chordata/Vertebratichnia/Aves (ichnotaxa)/Inter-group"
    findings = list(trace_validator.validate(article("Aves Africa-tracks.pdf", path)))
    assert [f.code for f in findings] == ["folder_geography_too_broad"]
    assert findings[0].suggestions == (tuple((path + "/Africa").split("/")),)
    assert [
        f.code
        for f in trace_validator.validate(
            article("Aves Africa-tracks.pdf", path + "/Europe")
        )
    ] == ["region_mismatch"]


def codes(
    validator: folder_validator.FolderValidator, name: str, path: str
) -> list[str]:
    art = article(name, path)
    validator.original_names[art.id] = next(iter(validator.original_names.values()))
    return [finding.code for finding in validator.validate(art)]


def test_original_description_overrides_historical_genus(
    validator: folder_validator.FolderValidator,
) -> None:
    assert codes(validator, "Mus argurus nov.pdf", "Rodentia/Zyzomys") == []
    art = article("Mus argurus nov.pdf", "Rodentia/Mus")
    validator.original_names[art.id] = next(iter(validator.original_names.values()))
    findings = list(validator.validate(art))
    assert [f.code for f in findings] == ["taxon_mismatch"]
    assert "Zyzomys argurus" in findings[0].message
    assert "original-description Name(s)" in findings[0].message
    assert findings[0].suggestions == (("Rodentia", "Zyzomys"),)


@pytest.fixture(
    params=[
        ("Molossides", "Eumops", "floridanus"),
        ("Sturnirops", "Sturnira", "mordax"),
    ]
)
def new_genus_description(
    request: pytest.FixtureRequest,
) -> tuple[folder_validator.FolderValidator, Article, models.Name, models.Name]:
    original, current, epithet = request.param
    genus = models.Taxon.virtual(
        valid_name=current, rank=Rank.genus, age=AgeClass.extant, parent=None
    )
    species = models.Taxon.virtual(
        valid_name=f"{current} {epithet}",
        rank=Rank.species,
        age=AgeClass.extant,
        parent=genus,
    )
    art = article(f"{original} nov.pdf", f"{current}/{species.valid_name}")
    species_name = models.Name.virtual(
        original_name=f"{original} {epithet}",
        corrected_original_name=f"{original} {epithet}",
        group=Group.species,
        taxon=species,
        original_citation=art,
    )
    genus_name = models.Name.virtual(
        original_name=original,
        corrected_original_name=original,
        group=Group.genus,
        taxon=genus,
        original_citation=art,
        type=species_name,
        genus_type_kind=TypeSpeciesDesignation.original_designation,
    )
    validator = folder_validator.FolderValidator(
        [genus, species], [], [genus_name, species_name], [tuple(art.path_list())]
    )
    return validator, art, genus_name, species_name


def test_new_genus_with_new_type_species_uses_species_scope(
    new_genus_description: tuple[
        folder_validator.FolderValidator, Article, models.Name, models.Name
    ],
) -> None:
    validator, art, genus, species = new_genus_description
    scope, _ = validator.scope(art)
    assert scope is not None and scope.subjects[0].taxon == species.taxon
    assert list(validator.validate(art)) == []
    findings = list(validator.validate(art, path=(genus.taxon.valid_name,)))
    assert [f.code for f in findings] == ["folder_too_broad"]
    assert findings[0].suggestions == (tuple(art.path_list()),)


def test_new_genus_with_other_new_species_keeps_broader_scope(
    new_genus_description: tuple[
        folder_validator.FolderValidator, Article, models.Name, models.Name
    ],
) -> None:
    validator, art, genus, _ = new_genus_description
    other = models.Taxon.virtual(
        valid_name=f"{genus.taxon.valid_name} other",
        rank=Rank.species,
        age=AgeClass.extant,
        parent=genus.taxon,
    )
    validator.original_names[art.id].append(
        models.Name.virtual(
            original_name=f"{genus.original_name} other",
            corrected_original_name=f"{genus.original_name} other",
            group=Group.species,
            taxon=other,
            original_citation=art,
        )
    )
    findings = list(validator.validate(art))
    assert [f.code for f in findings] == ["name_too_broad"]
    assert findings[0].suggestions == ((genus.taxon.valid_name,),)


@pytest.mark.parametrize(
    ("kind", "expected"),
    [
        (TypeSpeciesDesignation.monotypy, []),
        (TypeSpeciesDesignation.original_designation, ["name_too_broad"]),
        (TypeSpeciesDesignation.subsequent_monotypy, ["name_too_broad"]),
    ],
)
def test_existing_type_species_requires_original_monotypy(
    new_genus_description: tuple[
        folder_validator.FolderValidator, Article, models.Name, models.Name
    ],
    kind: TypeSpeciesDesignation,
    expected: list[str],
) -> None:
    validator, art, genus, _ = new_genus_description
    validator.original_names[art.id] = [genus]
    genus.genus_type_kind = kind
    assert [f.code for f in validator.validate(art)] == expected


def test_type_species_does_not_narrow_general_genus_paper(
    new_genus_description: tuple[
        folder_validator.FolderValidator, Article, models.Name, models.Name
    ],
) -> None:
    validator, art, genus, _ = new_genus_description
    art.name = f"{genus.original_name}-morphology.pdf"
    assert [f.code for f in validator.validate(art)] == ["name_too_broad"]


@pytest.mark.parametrize(
    ("name", "path", "expected"),
    [
        ("Desmodus.pdf", "Rodentia", (("Chiroptera", "Desmodus"),)),
        ("Mus, Zyzomys.pdf", "Chiroptera", (("Rodentia",),)),
        ("Mammalia.pdf", "Chiroptera/Desmodus", (("Mammalia",),)),
        (
            "Mammalia Kenya.pdf",
            "Chiroptera/Desmodus",
            (("Mammalia", "Inter-group", "Africa", "Kenya"),),
        ),
        ("Aves, Mammalia.pdf", "Aves", (("Inter-group",),)),
        ("Aves, Mammalia Kenya.pdf", "Aves", (("Inter-group", "Africa", "Kenya"),)),
        ("Desmodus, Unknown.pdf", "Rodentia", ()),
    ],
)
def test_taxonomic_mismatch_destinations(
    validator: folder_validator.FolderValidator,
    name: str,
    path: str,
    expected: tuple[folder_validator.Folder, ...],
) -> None:
    art = article(name, path)
    findings = list(validator.validate(art))
    assert findings
    for finding in findings:
        assert finding.suggestions == expected
    for destination in expected:
        assert list(validator.validate(art, path=destination)) == []
    if not expected:
        assert "no confident existing-folder suggestion" in findings[0].message


def test_mismatch_destination_geography_must_fit(
    validator: folder_validator.FolderValidator,
) -> None:
    vampire = validator.taxa["Desmodus"][0]
    validator.taxon_folders[vampire] = [
        ("Chiroptera", "Inter-group", "Europe", "Desmodus")
    ]
    findings = list(validator.validate(article("Desmodus Kenya.pdf", "Rodentia")))
    assert findings[0].suggestions == (("Chiroptera",),)


def test_mismatch_without_existing_destination() -> None:
    taxa = [
        models.Taxon.virtual(
            valid_name=name, rank=Rank.genus, age=AgeClass.extant, parent=None
        )
        for name in ("Mus", "Zyzomys")
    ]
    validator = folder_validator.FolderValidator(taxa, [], [], [("Mus",)])
    findings = list(validator.validate(article("Zyzomys.pdf", "Mus")))
    assert findings[0].suggestions == ()
    assert "no confident existing-folder suggestion" in findings[0].message


def test_unrelated_original_descriptions_are_not_subjects(
    validator: folder_validator.FolderValidator,
) -> None:
    next(iter(validator.original_names.values())).append(
        models.Name.virtual(
            original_name="Desmodus",
            corrected_original_name="Desmodus",
            original_citation=Article.virtual(),
            taxon=validator.taxa["Desmodus"][0],
        )
    )
    assert codes(validator, "Mus argurus nov.pdf", "Rodentia/Zyzomys") == []


@pytest.mark.parametrize("replaced", ["Phanophilus", "Unknown"])
def test_replacement_name_placement_ignores_replaced_spelling(replaced: str) -> None:
    family = models.Taxon.virtual(
        valid_name="Hegetotheriidae", rank=Rank.family, age=AgeClass.fossil, parent=None
    )
    replacement = models.Taxon.virtual(
        valid_name="Medistylus", rank=Rank.genus, age=AgeClass.fossil, parent=family
    )
    homonym = models.Taxon.virtual(
        valid_name="Phanophilus", rank=Rank.genus, age=AgeClass.extant, parent=None
    )
    path = ("Mammalia", "Eutheria", "Notoungulata", "Hegetotheriidae")
    validator = folder_validator.FolderValidator(
        [family, replacement, homonym], [], [], [path, ("Phanophilus",)]
    )
    art = article(f"Medistylus for {replaced}.pdf", "/".join(path))
    scope, _ = validator.scope(art)
    assert scope is not None and scope.complete_taxa
    assert [s.taxon for s in scope.subjects] == [replacement]
    assert list(validator.validate(art)) == []
    findings = list(validator.validate(art, path=("Phanophilus",)))
    assert [f.code for f in findings] == ["taxon_mismatch"]
    assert findings[0].suggestions == (path,)


def test_unresolved_replacement_does_not_fall_back_to_replaced_name(
    validator: folder_validator.FolderValidator,
) -> None:
    art = article("Unknown for Mus.pdf", "Chiroptera")
    scope, _ = validator.scope(art)
    assert scope is not None and not scope.complete_taxa and scope.unresolved_taxa
    assert scope.subjects == ()
    assert list(validator.validate(art)) == []


def test_species_replacement_uses_current_taxon_of_original_name(
    validator: folder_validator.FolderValidator,
) -> None:
    art = article("Mus argurus for minor.pdf", "Rodentia/Zyzomys")
    original = models.Name.virtual(
        original_name="Mus argurus",
        corrected_original_name="Mus argurus",
        original_citation=art,
        taxon=validator.taxa["Zyzomys argurus"][0],
    )
    validator.original_names[art.id] = [original]
    scope, _ = validator.scope(art)
    assert scope is not None and scope.complete_taxa
    assert [s.taxon for s in scope.subjects] == [original.taxon]
    assert list(validator.validate(art)) == []


def test_too_broad_folder(validator: folder_validator.FolderValidator) -> None:
    findings = list(validator.validate(article("Desmodus.pdf", "Chiroptera")))
    assert [f.code for f in findings] == ["folder_too_broad"]
    assert findings[0].suggestions == (("Chiroptera", "Desmodus"),)


@pytest.mark.parametrize("path", ["Mammalia", "Mammalia/Eutheria"])
def test_intermediate_folder_is_optional(path: str) -> None:
    mammal = models.Taxon.virtual(
        age=AgeClass.extant, valid_name="Mammalia", rank=Rank.class_, parent=None
    )
    eutheria = models.Taxon.virtual(
        age=AgeClass.extant, valid_name="Eutheria", rank=Rank.infraclass, parent=mammal
    )
    bats = models.Taxon.virtual(
        age=AgeClass.extant, valid_name="Chiroptera", rank=Rank.order, parent=eutheria
    )
    rodents = models.Taxon.virtual(
        age=AgeClass.extant, valid_name="Rodentia", rank=Rank.order, parent=eutheria
    )
    validator = folder_validator.FolderValidator(
        [mammal, eutheria, bats, rodents],
        [],
        [],
        [("Mammalia", "Eutheria"), ("Chiroptera",), ("Rodentia",)],
    )
    for name in ("Eutheria.pdf", "Chiroptera, Rodentia.pdf"):
        assert list(validator.validate(article(name, path))) == []


@pytest.mark.parametrize(
    "rank", [Rank.class_, Rank.order, Rank.family, Rank.genus, Rank.species]
)
def test_required_folder_ranks(rank: Rank) -> None:
    parent = models.Taxon.virtual(
        age=AgeClass.extant, valid_name="Parent", rank=Rank.root, parent=None
    )
    taxon = models.Taxon.virtual(
        age=AgeClass.extant, valid_name="Subject", rank=rank, parent=parent
    )
    validator = folder_validator.FolderValidator(
        [parent, taxon], [], [], [("Parent", "Subject")]
    )
    findings = list(validator.validate(article("Subject.pdf", "Parent")))
    assert [f.code for f in findings] == ["folder_too_broad"]
    assert findings[0].suggestions == (("Parent", "Subject"),)


@pytest.mark.parametrize(
    "rank",
    [
        Rank.subclass,
        Rank.superorder,
        Rank.subfamily,
        Rank.tribe,
        Rank.subgenus,
        Rank.subspecies,
    ],
)
def test_nonprimary_rank_folder_is_optional(rank: Rank) -> None:
    parent = models.Taxon.virtual(
        age=AgeClass.extant, valid_name="Parent", rank=Rank.root, parent=None
    )
    taxon = models.Taxon.virtual(
        age=AgeClass.extant, valid_name="Subject", rank=rank, parent=parent
    )
    validator = folder_validator.FolderValidator(
        [parent, taxon], [], [], [("Parent", "Subject")]
    )
    assert list(validator.validate(article("Subject.pdf", "Parent"))) == []
    assert list(validator.validate(article("Subject.pdf", "Parent/Subject"))) == []


def test_primary_ancestor_required_when_intermediate_folder_exists() -> None:
    mammal = models.Taxon.virtual(
        age=AgeClass.extant, valid_name="Mammalia", rank=Rank.class_, parent=None
    )
    bats = models.Taxon.virtual(
        age=AgeClass.extant, valid_name="Chiroptera", rank=Rank.order, parent=mammal
    )
    suborder = models.Taxon.virtual(
        age=AgeClass.extant,
        valid_name="Yangochiroptera",
        rank=Rank.suborder,
        parent=bats,
    )
    validator = folder_validator.FolderValidator(
        [mammal, bats, suborder],
        [],
        [],
        [("Mammalia",), ("Chiroptera", "Yangochiroptera")],
    )
    findings = list(validator.validate(article("Yangochiroptera.pdf", "Mammalia")))
    assert findings[0].suggestions == (("Chiroptera", "Yangochiroptera"),)
    assert list(validator.validate(article("Yangochiroptera.pdf", "Chiroptera"))) == []


@pytest.mark.parametrize("rank", [Rank.species, Rank.subspecies])
def test_species_folder_required_for_resolved_historical_name(
    validator: folder_validator.FolderValidator, rank: Rank
) -> None:
    argurus = validator.taxa["Zyzomys argurus"][0]
    genus_path = ("Rodentia", "Zyzomys")
    species_path = (*genus_path, "Zyzomys argurus")
    target = argurus
    target_path: folder_validator.Folder = species_path
    validator.taxon_folders[argurus] = [species_path]
    if rank == Rank.subspecies:
        target = models.Taxon.virtual(
            valid_name="Zyzomys argurus argurus",
            rank=rank,
            age=AgeClass.extant,
            parent=argurus,
        )
        validator.taxa[target.valid_name].append(target)
        target_path = (*species_path, target.valid_name)
    validator.taxon_folders[target] = [target_path]
    art = article("Mus argurus nov.pdf", "Rodentia/Inter-group")
    validator.original_names[art.id] = [
        models.Name.virtual(
            original_name="Mus argurus",
            corrected_original_name="Mus argurus",
            original_citation=art,
            taxon=target,
        )
    ]

    findings = list(validator.validate(art))
    assert [f.code for f in findings] == ["folder_too_broad"]
    assert findings[0].suggestions == (target_path,)
    genus_findings = list(validator.validate(art, path=genus_path))
    assert [f.code for f in genus_findings] == ["folder_too_broad"]
    assert genus_findings[0].suggestions == (target_path,)
    assert list(validator.validate(art, path=species_path)) == []
    assert list(validator.validate(art, path=target_path)) == []


def test_specific_destination_requires_compatible_geography(
    validator: folder_validator.FolderValidator,
) -> None:
    argurus = validator.taxa["Zyzomys argurus"][0]
    species_path = ("Rodentia", "Zyzomys", "Inter-group", "Europe", "Zyzomys argurus")
    validator.taxon_folders[argurus] = [species_path]
    assert next(
        validator.validate(article("Zyzomys argurus Kenya.pdf", "Rodentia"))
    ).suggestions == (("Rodentia", "Zyzomys"),)
    assert next(
        validator.validate(article("Zyzomys argurus France.pdf", "Rodentia"))
    ).suggestions == (species_path,)
    assert (
        list(
            validator.validate(article("Zyzomys argurus Kenya.pdf", "Rodentia/Zyzomys"))
        )
        == []
    )
    assert (
        list(validator.validate(article("Zyzomys argurus.pdf", "Rodentia/Zyzomys")))
        == []
    )


def test_specific_destination_must_cover_every_subject(
    validator: folder_validator.FolderValidator,
) -> None:
    argurus = validator.taxa["Zyzomys argurus"][0]
    validator.taxon_folders[argurus] = [("Rodentia", "Zyzomys", "Zyzomys argurus")]
    findings = list(
        validator.validate(article("Zyzomys argurus, Zyzomys.pdf", "Rodentia"))
    )
    assert findings[0].suggestions == (("Rodentia", "Zyzomys"),)


def test_species_folder_required_even_without_genus_folder(
    validator: folder_validator.FolderValidator,
) -> None:
    argurus = validator.taxa["Zyzomys argurus"][0]
    validator.taxon_folders[argurus] = [("Zyzomys argurus",)]
    del validator.taxon_folders[validator.taxa["Zyzomys"][0]]
    findings = list(validator.validate(article("Zyzomys argurus.pdf", "Rodentia")))
    assert [f.code for f in findings] == ["folder_too_broad"]
    assert findings[0].suggestions == (("Zyzomys argurus",),)


def test_species_folder_does_not_capture_multi_species_or_unresolved_papers(
    validator: folder_validator.FolderValidator,
) -> None:
    argurus = validator.taxa["Zyzomys argurus"][0]
    genus = validator.taxa["Zyzomys"][0]
    other = models.Taxon.virtual(
        valid_name="Zyzomys woodwardi",
        rank=Rank.species,
        age=AgeClass.extant,
        parent=genus,
    )
    validator.taxa[other.valid_name].append(other)
    validator.taxon_folders[argurus] = [("Rodentia", "Zyzomys", argurus.valid_name)]
    validator.taxon_folders[other] = [("Rodentia", "Zyzomys", other.valid_name)]
    for name in (
        "Zyzomys argurus, Zyzomys woodwardi.pdf",
        "Zyzomys.pdf",
        "Zyzomys argurus, Unknown.pdf",
    ):
        art = article(name, "Rodentia/Zyzomys")
        scope, _ = validator.scope(art)
        assert scope is not None
        assert scope.complete_taxa == ("Unknown" not in name)
        assert list(validator.validate(art)) == []


def test_multiple_subspecies_require_shared_species_folder(
    validator: folder_validator.FolderValidator,
) -> None:
    species = validator.taxa["Zyzomys argurus"][0]
    species_path = ("Rodentia", "Zyzomys", species.valid_name)
    validator.taxon_folders[species] = [species_path]
    for epithet in ("argurus", "other"):
        subspecies = models.Taxon.virtual(
            valid_name=f"Zyzomys argurus {epithet}",
            rank=Rank.subspecies,
            age=AgeClass.extant,
            parent=species,
        )
        validator.taxa[subspecies.valid_name].append(subspecies)
        validator.taxon_folders[subspecies] = [(*species_path, subspecies.valid_name)]
    art = article(
        "Zyzomys argurus argurus, Zyzomys argurus other.pdf", "Rodentia/Zyzomys"
    )
    scope, _ = validator.scope(art)
    assert scope is not None and scope.complete_taxa and len(scope.subjects) == 2
    findings = list(validator.validate(art))
    assert [f.code for f in findings] == ["folder_too_broad"]
    assert findings[0].suggestions == (species_path,)
    assert list(validator.validate(art, path=species_path)) == []


def test_taxonomic_destination_precedes_regional_destination(
    validator: folder_validator.FolderValidator,
) -> None:
    assert codes(validator, "Desmodus Kenya.pdf", "Mammalia/Inter-group") == [
        "folder_too_broad"
    ]


@pytest.mark.parametrize("path", ["Mammalia", "Mammalia/Inter-group"])
def test_specific_taxon_without_folder_not_sent_to_intergroup(
    validator: folder_validator.FolderValidator, path: str
) -> None:
    # Pan has no folder: absence of a taxonomic suggestion must not cause a
    # fallback to Mammalia/Inter-group/Africa/Kenya.
    assert codes(validator, "Pan Kenya.pdf", path) == []


def test_multiple_taxa_can_use_matching_intergroup(
    validator: folder_validator.FolderValidator,
) -> None:
    assert codes(validator, "Desmodus, Mus Kenya.pdf", "Mammalia") == [
        "folder_geography_too_broad"
    ]
    assert codes(validator, "Aves, Mammalia Kenya.pdf", "Inter-group") == [
        "folder_geography_too_broad"
    ]


def test_unknown_taxon_not_sent_to_intergroup(
    validator: folder_validator.FolderValidator,
) -> None:
    assert codes(validator, "Unknown Kenya.pdf", "Mammalia") == []


def test_broad_filename_requires_review(
    validator: folder_validator.FolderValidator,
) -> None:
    assert codes(validator, "Mammalia.pdf", "Chiroptera/Desmodus") == ["name_too_broad"]


def test_mixed_classes(validator: folder_validator.FolderValidator) -> None:
    assert codes(validator, "Aves, Mammalia.pdf", "Aves/Inter-group") == [
        "taxon_mismatch"
    ]
    assert codes(validator, "Aves, Mammalia.pdf", "Inter-group") == []
    art = article("Aves, Mammalia.pdf", None)
    (finding,) = validator.validate(art, path=())
    assert finding.suggestions == (("Inter-group",),)


@pytest.mark.parametrize(
    ("name", "destination"),
    [
        ("Desmodus, Mus osteology (Example 1840)", ("Mammalia",)),
        ("Herpetofauna Kenya (Example 1840)", ("Inter-group", "Africa", "Kenya")),
        ("Herpetofauna Kenya (Example 1840) (France)", ("Inter-group",)),
        ("Herpetofauna, Unknown Kenya (Example 1840)", None),
        ("Mus unknown (Example 1840)", None),
    ],
)
def test_root_filing_labels_and_topics(
    validator: folder_validator.FolderValidator,
    name: str,
    destination: tuple[str, ...] | None,
) -> None:
    findings = list(validator.validate(article(name, None), path=()))
    assert [folder for finding in findings for folder in finding.suggestions] == (
        [destination] if destination else []
    )


def test_missing_root_collection_cannot_fall_back_to_one_subject() -> None:
    reptiles = models.Taxon.virtual(
        valid_name="Reptilia", rank=Rank.class_, age=AgeClass.extant, parent=None
    )
    validator = folder_validator.FolderValidator([reptiles], [], [], [("Reptilia",)])
    assert (
        list(validator.validate(article("Reptilia, Pisces.pdf", None), path=())) == []
    )


def test_root_subject_can_use_known_alternate_folder_spelling() -> None:
    genus = models.Taxon.virtual(
        valid_name="Sphaerodactylus", rank=Rank.genus, age=AgeClass.extant, parent=None
    )
    folder = ("Sphaerodacytlus",)
    validator = folder_validator.FolderValidator([genus], [], [], [folder])
    art = article("Sphaerodactylus pictus-taxonomy (King 1960)", None)
    (finding,) = validator.validate(art, path=())
    assert finding.suggestions == (folder,)


def test_new_subject_does_not_hide_other_explicit_subjects(
    validator: folder_validator.FolderValidator,
) -> None:
    assert codes(validator, "Mus argurus nov, Mammalia.pdf", "Rodentia/Zyzomys") == [
        "name_too_broad"
    ]
    assert codes(validator, "Mus argurus nov, Mammalia.pdf", "Mammalia") == []


def test_mixed_new_and_existing_subjects_require_shared_folder(
    validator: folder_validator.FolderValidator,
) -> None:
    art = article("Mus argurus nov, Desmodus.pdf", "Mammalia/Inter-group")
    validator.original_names[art.id] = next(iter(validator.original_names.values()))
    scope, _ = validator.scope(art)
    assert scope is not None and scope.complete_taxa
    assert (
        [s.taxon.valid_name for s in scope.subjects]
        == ["Zyzomys argurus", "Desmodus"]
    )
    assert list(validator.validate(art)) == []
    findings = list(validator.validate(art, path=("Rodentia", "Zyzomys")))
    assert [f.code for f in findings] == ["taxon_mismatch"]
    assert findings[0].suggestions == (("Mammalia",),)


def test_unresolved_subject_after_nov_blocks_narrowing(
    validator: folder_validator.FolderValidator,
) -> None:
    art = article("Mus argurus nov, Unknown.pdf", "Rodentia/Inter-group")
    validator.original_names[art.id] = next(iter(validator.original_names.values()))
    scope, _ = validator.scope(art)
    assert scope is not None and scope.unresolved_taxa and not scope.complete_taxa
    assert list(validator.validate(art)) == []


def test_existing_genus_after_nov_is_not_resolved_as_new_species(
    validator: folder_validator.FolderValidator,
) -> None:
    art = article("Mus argurus nov, Mus.pdf", "Rodentia/Inter-group")
    validator.original_names[art.id] = next(iter(validator.original_names.values()))
    scope, _ = validator.scope(art)
    assert scope is not None and scope.complete_taxa
    assert [s.taxon.valid_name for s in scope.subjects] == ["Zyzomys argurus", "Mus"]
    assert list(validator.validate(art)) == []


def test_numbered_nov_group_keeps_additional_subjects(
    validator: folder_validator.FolderValidator,
) -> None:
    assert codes(validator, "Chiroptera 10nov, Zyzomys.pdf", "Mammalia") == []
    assert codes(validator, "Chiroptera 10nov, Zyzomys.pdf", "Chiroptera") == [
        "taxon_mismatch"
    ]


def test_numbered_nov_group(validator: folder_validator.FolderValidator) -> None:
    assert codes(validator, "Chiroptera 10nov.pdf", "Chiroptera/Desmodus") == [
        "name_too_broad"
    ]


def test_unknown_subject_blocks_narrowing(
    validator: folder_validator.FolderValidator,
) -> None:
    assert codes(validator, "Desmodus, Unknown.pdf", "Chiroptera") == []


def test_homonym_is_ambiguous_without_article_match(
    validator: folder_validator.FolderValidator,
) -> None:
    art = article("Mus argurus nov.pdf", "Chiroptera")
    assert list(validator.validate(art)) == []


@pytest.fixture
def taxon_homonym_validator() -> folder_validator.FolderValidator:
    family = models.Taxon.virtual(
        valid_name="Louisinidae", rank=Rank.family, age=AgeClass.fossil, parent=None
    )
    mammal = models.Taxon.virtual(
        valid_name="Teilhardimys", rank=Rank.genus, age=AgeClass.fossil, parent=family
    )
    beetle_family = models.Taxon.virtual(
        valid_name="Curculionidae", rank=Rank.family, age=AgeClass.extant, parent=None
    )
    beetle = models.Taxon.virtual(
        valid_name="Microhyus",
        rank=Rank.genus,
        age=AgeClass.extant,
        parent=beetle_family,
    )
    return folder_validator.FolderValidator(
        [family, mammal, beetle_family, beetle],
        [],
        [
            models.Name.virtual(
                original_name="Microhyus",
                corrected_original_name="Microhyus",
                group=Group.genus,
                type=None,
                original_citation=None,
                taxon=taxon,
            )
            for taxon in (mammal, beetle)
        ],
        [("Louisinidae",), ("Curculionidae",)],
    )


@pytest.mark.parametrize(
    ("path", "expected"),
    [("Louisinidae", "Teilhardimys"), ("Curculionidae", "Microhyus")],
)
def test_historical_homonym_fits_either_family(
    taxon_homonym_validator: folder_validator.FolderValidator, path: str, expected: str
) -> None:
    validator = taxon_homonym_validator
    art = article("Microhyus-morphology.pdf", path)
    scope, _ = validator.scope(art)
    assert scope is not None and scope.complete_taxa
    assert scope.subjects[0].taxon.valid_name == expected
    assert list(validator.validate(art)) == []
    # Explicit destination checks must use that path, not the stored one.
    other = "Curculionidae" if path == "Louisinidae" else "Louisinidae"
    assert list(validator.validate(art, path=(other,))) == []


def test_homonym_still_requires_narrower_folder(
    taxon_homonym_validator: folder_validator.FolderValidator,
) -> None:
    validator = taxon_homonym_validator
    mammal = validator.taxa["Teilhardimys"][0]
    destination = ("Louisinidae", "Teilhardimys")
    validator.taxon_folders[mammal] = [destination]
    art = article("Microhyus-morphology.pdf", "Louisinidae")
    findings = list(validator.validate(art))
    assert [f.code for f in findings] == ["folder_too_broad"]
    assert findings[0].suggestions == (destination,)
    assert list(validator.validate(art, path=destination)) == []


def test_homonymous_taxon_names_use_folder_context(
    taxon_homonym_validator: folder_validator.FolderValidator,
) -> None:
    validator = taxon_homonym_validator
    mammal = validator.taxa["Teilhardimys"][0]
    validator.taxa["Microhyus"].append(mammal)
    validator.names.clear()
    scope, _ = validator.scope(article("Microhyus.pdf", "Louisinidae"))
    assert scope is not None and scope.complete_taxa
    assert scope.subjects[0].taxon == mammal


@pytest.mark.parametrize("path", [None, "Various", "Unknown"])
def test_homonym_without_taxonomic_context_stays_unresolved(
    taxon_homonym_validator: folder_validator.FolderValidator, path: str | None
) -> None:
    validator = taxon_homonym_validator
    art = article("Microhyus-morphology.pdf", path)
    scope, _ = validator.scope(art)
    assert scope is not None and scope.unresolved_taxa and not scope.complete_taxa
    assert list(validator.validate(art)) == []


def test_root_homonym_uses_related_subject_in_title(
    taxon_homonym_validator: folder_validator.FolderValidator,
) -> None:
    validator = taxon_homonym_validator
    art = article(
        "Microhyus-morphology.pdf", None, title="On Microhyus and _Teilhardimys_"
    )
    (finding,) = validator.validate(art, path=())
    assert finding.suggestions == (("Louisinidae",),)


def test_root_homonym_uses_linked_original_description(
    taxon_homonym_validator: folder_validator.FolderValidator,
) -> None:
    validator = taxon_homonym_validator
    art = article("Microhyus-morphology.pdf", None)
    mammal = validator.taxa["Teilhardimys"][0]
    species = models.Taxon.virtual(
        valid_name="Teilhardimys minor",
        rank=Rank.species,
        age=AgeClass.fossil,
        parent=mammal,
    )
    validator.original_names[art.id] = [
        models.Name.virtual(
            original_name="Microhyus minor",
            corrected_original_name="Microhyus minor",
            group=Group.species,
            taxon=species,
        )
    ]
    (finding,) = validator.validate(art, path=())
    assert finding.suggestions == (("Louisinidae",),)


def test_root_homonym_uses_mapped_classification(
    taxon_homonym_validator: folder_validator.FolderValidator,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    validator = taxon_homonym_validator
    art = article("Microhyus-morphology.pdf", None)
    mapped = validator.names["Microhyus"][0]
    entry = models.ClassificationEntry.virtual(mapped_name=mapped)
    monkeypatch.setattr(Article, "is_virtual", False)
    monkeypatch.setattr(Article, "get_classification_entries", lambda self: [entry])
    (finding,) = validator.validate(art, path=())
    assert finding.suggestions == (("Louisinidae",),)


@pytest.mark.parametrize("nested", [True, False])
def test_family_group_rank_variants_in_root(*, nested: bool) -> None:
    family = models.Taxon.virtual(
        valid_name="Alligatoridae", rank=Rank.family, age=AgeClass.extant, parent=None
    )
    subfamily = models.Taxon.virtual(
        valid_name="Alligatorinae",
        rank=Rank.subfamily,
        age=AgeClass.extant,
        parent=family if nested else None,
    )
    historical_name = models.Name.virtual(
        original_name="Alligatoridae",
        corrected_original_name="Alligatoridae",
        group=Group.family,
        original_rank=Rank.family,
        original_citation=None,
        taxon=subfamily,
    )
    destination = ("Alligatoridae",)
    validator = folder_validator.FolderValidator(
        [family, subfamily],
        [models.Region.virtual(name="South America", parent=None)],
        [historical_name],
        [destination, ("Alligatorinae",)],
    )
    art = article("Alligatoridae South America (Natterer 1840)", None)
    findings = list(validator.validate(art, path=()))
    if nested:
        assert [finding.suggestions for finding in findings] == [(destination,)]
    else:
        assert findings == []


def test_species_spelling_also_linked_to_nominate_subspecies() -> None:
    genus = models.Taxon.virtual(
        valid_name="Antidorcas", rank=Rank.genus, age=AgeClass.extant, parent=None
    )
    species = models.Taxon.virtual(
        valid_name="Antidorcas marsupialis",
        rank=Rank.species,
        age=AgeClass.extant,
        parent=genus,
    )
    nominate = models.Taxon.virtual(
        valid_name="Antidorcas marsupialis marsupialis",
        rank=Rank.subspecies,
        age=AgeClass.extant,
        parent=species,
    )
    historical_name = models.Name.virtual(
        original_name=species.valid_name,
        corrected_original_name=species.valid_name,
        group=Group.species,
        original_citation=None,
        taxon=nominate,
    )
    destination = ("Antidorcas",)
    validator = folder_validator.FolderValidator(
        [genus, species, nominate], [], [historical_name], [destination]
    )
    art = article("Antidorcas marsupialis-phylogeny (Lange 1970)", None)
    scope, _ = validator.scope(art, path=())
    assert scope is not None and scope.complete_taxa
    assert scope.subjects[0].taxon == species
    (finding,) = validator.validate(art, path=())
    assert finding.suggestions == (destination,)
    assert list(validator.validate(art, path=destination)) == []


def test_genus_spelling_also_linked_to_nominate_subgenus() -> None:
    bos = models.Taxon.virtual(
        valid_name="Bos", rank=Rank.genus, age=AgeClass.extant, parent=None
    )
    bison = models.Taxon.virtual(
        valid_name="Bison", rank=Rank.subgenus, age=AgeClass.extant, parent=bos
    )
    nominate = models.Taxon.virtual(
        valid_name="Bos (Bos)", rank=Rank.subgenus, age=AgeClass.extant, parent=bos
    )
    genus_name = models.Name.virtual(
        original_name="Bos",
        corrected_original_name="Bos",
        group=Group.genus,
        original_citation=None,
        taxon=nominate,
    )
    destination = ("Bos",)
    validator = folder_validator.FolderValidator(
        [bos, bison, nominate],
        [],
        [genus_name],
        [("Bos", "Bison"), ("Bos", "Bos (Bos)")],
    )
    art = article("Bison, Bos-review (Freudenberg 1910)", None)
    scope, _ = validator.scope(art, path=())
    assert scope is not None and scope.complete_taxa
    assert [subject.taxon for subject in scope.subjects] == [bison, bos]
    (finding,) = validator.validate(art, path=())
    assert finding.suggestions == (destination,)
    assert list(validator.validate(art, path=destination)) == []


def test_original_description_overrides_homonym_folder_context(
    taxon_homonym_validator: folder_validator.FolderValidator,
) -> None:
    validator = taxon_homonym_validator
    art = article("Microhyus nov.pdf", "Curculionidae")
    validator.original_names[art.id] = [validator.names["Microhyus"][0]]
    findings = list(validator.validate(art))
    assert [f.code for f in findings] == ["taxon_mismatch"]
    assert findings[0].suggestions == (("Louisinidae",),)


def test_multiple_homonyms_in_same_folder_do_not_justify_narrowing(
    taxon_homonym_validator: folder_validator.FolderValidator,
) -> None:
    validator = taxon_homonym_validator
    mammal = validator.taxa["Teilhardimys"][0]
    other = models.Taxon.virtual(
        valid_name="Other", rank=Rank.genus, age=AgeClass.fossil, parent=mammal.parent
    )
    validator.taxa["Microhyus"].append(other)
    validator.taxon_folders[mammal] = [("Louisinidae", "Teilhardimys")]
    art = article("Microhyus.pdf", "Louisinidae")
    scope, _ = validator.scope(art)
    assert scope is not None and scope.unresolved_taxa
    assert list(validator.validate(art)) == []


def test_homonym_genus_in_species_folder_is_still_too_broad(
    taxon_homonym_validator: folder_validator.FolderValidator,
) -> None:
    validator = taxon_homonym_validator
    mammal = validator.taxa["Teilhardimys"][0]
    species = models.Taxon.virtual(
        valid_name="Teilhardimys minor",
        rank=Rank.species,
        age=AgeClass.fossil,
        parent=mammal,
    )
    validator.taxa[species.valid_name].append(species)
    findings = list(
        validator.validate(article("Microhyus.pdf", "Louisinidae/Teilhardimys minor"))
    )
    assert [f.code for f in findings] == ["name_too_broad"]
    assert findings[0].suggestions == (("Louisinidae",),)


@pytest.mark.parametrize(
    ("name", "path", "expected"),
    [
        ("Mammalia Kenya.pdf", "Mammalia/Inter-group/Europe", ["region_mismatch"]),
        (
            "Mammalia Europe.pdf",
            "Mammalia/Inter-group/Europe/France",
            ["name_geography_too_broad"],
        ),
        ("Mammalia Kenya.pdf", "Mammalia/Inter-group/Africa/Kenya", []),
        ("Mammalia UK.pdf", "Mammalia/Inter-group/Europe/UK", []),
        (
            "Mammalia Kenya.pdf",
            "Mammalia/Inter-group/Africa",
            ["folder_geography_too_broad"],
        ),
        (
            "Mammalia Kenya, France.pdf",
            "Mammalia/Inter-group/Africa",
            ["region_mismatch"],
        ),
    ],
)
def test_geography(
    validator: folder_validator.FolderValidator,
    name: str,
    path: str,
    expected: list[str],
) -> None:
    assert codes(validator, name, path) == expected


def test_region_outside_intergroup_not_enforced(
    validator: folder_validator.FolderValidator,
) -> None:
    assert codes(validator, "Mammalia Kenya.pdf", "Mammalia/Europe") == []
    assert validator.folder_scope(("Mammalia", "Europe")).region is None


def test_regional_destination_for_review(
    validator: folder_validator.FolderValidator,
) -> None:
    findings = list(validator.validate(article("Kenya-review.pdf", "Various/Reviews")))
    assert [f.code for f in findings] == ["folder_geography_too_broad"]
    assert findings[0].suggestions == (("Inter-group", "Africa", "Kenya"),)


def test_misleading_parse_is_reported(
    validator: folder_validator.FolderValidator,
) -> None:
    assert codes(validator, "Mus argurus-Hoplopleura nov.pdf", "Mammalia") == [
        "filename"
    ]


@pytest.mark.parametrize(
    "name",
    ["Aves Paris types 11 (Pucheran 1854)", "Aves Solomon Is 3 (Ogilvie-Grant 1889)"],
)
def test_filename_parse_errors_reported_by_name_lint(
    validator: folder_validator.FolderValidator, name: str
) -> None:
    art = article(name, "Aves/Inter-group")
    art.kind = ArticleKind.reference
    issues = list(lint.check_name(art, LintConfig(autofix=False)))
    assert len(issues) == 1
    assert "name failed to parse" in issues[0].message
    assert list(validator.validate(art)) == []


def test_numbered_topic_is_validated_as_an_article(
    validator: folder_validator.FolderValidator,
) -> None:
    name = "Mammalia fossil-BMNH 5 (Lydekker 1887).pdf"
    assert codes(validator, name, "Mammalia") == []
    assert codes(validator, name, "Chiroptera/Desmodus") == ["name_too_broad"]


def test_pan_prefix_not_chimpanzees(
    validator: folder_validator.FolderValidator,
) -> None:
    assert codes(validator, "Pan-Unknown-definition.pdf", "Aves") == []
    scope, findings = validator.scope(article("Pan-Aves-definition.pdf", "Aves"))
    assert findings == ()
    assert scope is not None
    assert scope.subjects[0].taxon.valid_name == "Pan-Aves"


def test_shared_pdf_article_and_read_only_wrapper(
    validator: folder_validator.FolderValidator, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(folder_validator, "get_validator", lambda: validator)
    art = article("Desmodus", "Chiroptera")
    art.kind = ArticleKind.reference
    art.type = ArticleType.JOURNAL
    assert list(lint.check_folder(art, LintConfig(autofix=True)))
    assert art.path == "Chiroptera"
    assert art.name == "Desmodus"


def test_explicit_path_for_read_only_launcher_audit(
    validator: folder_validator.FolderValidator,
) -> None:
    art = article("Desmodus", "Chiroptera")
    assert list(validator.validate(art, path=("Chiroptera", "Desmodus"))) == []
    assert art.path == "Chiroptera"


def test_no_suggestion_to_broader_taxon(
    validator: folder_validator.FolderValidator,
) -> None:
    validator.taxon_folders.pop(validator.taxa["Desmodus"][0])
    validator.taxon_folders.pop(validator.taxa["Chiroptera"][0])
    assert codes(validator, "Desmodus.pdf", "Chiroptera") == []


def test_folder_homonym_resolved_with_parent(
    validator: folder_validator.FolderValidator,
) -> None:
    other = models.Taxon.virtual(
        age=AgeClass.extant, valid_name="Chiroptera", rank=Rank.order, parent=None
    )
    validator.taxa["Chiroptera"].append(other)
    scope = validator.folder_scope(("Mammalia", "Chiroptera"))
    assert scope.taxon == validator.taxa["Chiroptera"][0]
    assert not scope.ambiguous_taxon
    assert codes(validator, "Desmodus.pdf", "Mammalia/Chiroptera") == [
        "folder_too_broad"
    ]


def test_unresolved_folder_homonym_blocks_suggestions(
    validator: folder_validator.FolderValidator,
) -> None:
    validator.taxa["Homonym"].extend(
        models.Taxon.virtual(age=AgeClass.extant, valid_name="Homonym", parent=None)
        for _ in range(2)
    )
    assert codes(validator, "Desmodus.pdf", "Mammalia/Homonym") == []


def test_real_journal_is_not_misnamed(
    validator: folder_validator.FolderValidator,
) -> None:
    art = article("Mammalia 12.pdf", "Mammalia")
    art.citation_group = models.CitationGroup.virtual(name="Mammalia")
    assert list(validator.validate(art)) == []


@pytest.mark.parametrize(
    "path", ["Various/Non-chordates/Plantae", "Mammalia/Other and indeterminate"]
)
def test_geography_preserves_special_collection(
    validator: folder_validator.FolderValidator, path: str
) -> None:
    assert codes(validator, "Kenya.pdf", path) == []


def test_geography_does_not_suggest_catalog_collection(
    validator: folder_validator.FolderValidator,
) -> None:
    kenya = validator.region("Kenya")
    assert kenya is not None
    validator.region_folders[kenya] = [
        ("Mammalia", "Inter-group", "Catalogs", "Africa", "Kenya")
    ]
    assert codes(validator, "Mammalia Kenya.pdf", "Mammalia/Inter-group") == [
        "folder_geography_too_broad"
    ]
    findings = list(
        validator.validate(article("Mammalia Kenya.pdf", "Mammalia/Inter-group"))
    )
    assert findings[0].suggestions == (("Mammalia", "Inter-group", "Africa"),)


@pytest.mark.parametrize("name", ["Mammalia Europe Paris.pdf", "Mammalia W Europe.pdf"])
def test_unresolved_geographic_detail_may_explain_narrow_folder(
    validator: folder_validator.FolderValidator, name: str
) -> None:
    assert codes(validator, name, "Mammalia/Inter-group/Europe/France") == []


def test_split_region_name(validator: folder_validator.FolderValidator) -> None:
    region = models.Region.virtual(name="Mato Grosso do Sul", parent=None)
    validator.regions[region.name].append(region)
    scope, _ = validator.scope(article("Mammalia Mato Grosso do Sul.pdf", ""))
    assert scope is not None
    assert scope.regions == (region,)
    assert scope.precise_regions


def test_generic_nov_uses_all_matching_described_species(
    validator: folder_validator.FolderValidator,
) -> None:
    art = article("Mus nov.pdf", "Rodentia/Zyzomys")
    first = next(iter(validator.original_names.values()))[0]
    second = models.Name.virtual(
        original_name="Mus other",
        corrected_original_name="Mus other",
        group=Group.species,
        taxon=models.Taxon.virtual(
            age=AgeClass.extant,
            valid_name="Zyzomys other",
            parent=validator.taxa["Zyzomys"][0],
        ),
    )
    validator.original_names[art.id] = [first, second]
    scope, _ = validator.scope(art)
    assert scope is not None
    assert scope.subjects[0].taxon == validator.taxa["Zyzomys"][0]
    assert list(validator.validate(art)) == []
