import pytest

from taxonomy.applicator import taxon as recommendations
from taxonomy.db.constants import AgeClass, Rank, Status
from taxonomy.db.models import Article, Name, Taxon


def _row(ref: str, name: str, rank: str, parent_ref: str) -> dict[str, object]:
    return {
        "schema_version": 2,
        "action": "create_taxon",
        "taxon": {
            "ref": f"taxon:{ref}",
            "valid_name": name,
            "rank": rank,
            "age": "extant",
            "parent": {"model": "Taxon", "ref": parent_ref},
        },
        "base_name": {"ref": f"name:{ref}", "values": {}},
        "confidence": "high",
        "reason": "The reviewed classification supports the accepted taxon.",
        "evidence": [{"kind": "source", "text": "Classification page."}],
    }


def test_create_taxon_owns_cycle_and_orders_forward_parent() -> None:
    ancestor = Taxon.virtual(
        valid_name="Punctoidea", rank=Rank.superfamily, age=AgeClass.extant
    )
    child = recommendations.parse_recommendation(
        _row("endodonta", "Endodonta", "genus", "taxon:endodontidae"), 1
    )
    parent = recommendations.parse_recommendation(
        _row("endodontidae", "Endodontidae", "family", "taxon:punctoidea"), 2
    )
    plan = recommendations.build_plan(
        [child, parent],
        initial_references={"taxon:punctoidea": ancestor},
        find_taxa=lambda _name: [],
    )
    created_taxa: list[Taxon] = []
    created_names: list[Name] = []

    def create_taxon(**values: object) -> Taxon:
        obj = Taxon.virtual(**values)
        created_taxa.append(obj)
        return obj

    def create_name(**values: object) -> Name:
        obj = Name.virtual(**values)
        created_names.append(obj)
        return obj

    recommendations.execute_plan(
        plan, apply=True, create_taxon=create_taxon, create_name=create_name
    )

    assert [taxon.valid_name for taxon in created_taxa] == ["Endodontidae", "Endodonta"]
    assert created_taxa[1].parent is created_taxa[0]
    assert created_taxa[0].base_name is created_names[0]
    assert created_names[0].taxon is created_taxa[0]


def test_review_expands_taxon_and_base_name_fields(
    capsys: pytest.CaptureFixture[str],
) -> None:
    data = _row("endodonta", "Endodonta", "genus", "taxon:endodontidae")
    base_name = data["base_name"]
    assert isinstance(base_name, dict)
    base_name["values"] = {"year": "1896"}
    row = recommendations.parse_recommendation(data, 1)

    recommendations.print_review_table([row])

    output = capsys.readouterr().out
    assert "    - taxon field: valid_name='Endodonta'" in output
    assert "    - taxon field: rank=genus" in output
    assert "    - taxon field: age=extant" in output
    assert "    - taxon field: parent=Taxon(ref='taxon:endodontidae')" in output
    assert "    - base name field: corrected_original_name='Endodonta'" in output
    assert "    - base name field: root_name='Endodonta'" in output
    assert "    - base name field: status='valid'" in output
    assert "    - base name field: nomenclature_status='available'" in output
    assert "    - base name field: year='1896'" in output


@pytest.mark.parametrize("status", [Status.nomen_dubium, Status.species_inquirenda])
def test_create_nonvalid_taxon_and_retry(status: Status) -> None:
    ancestor = Taxon.virtual(
        valid_name="Pliosaurus", rank=Rank.genus, age=AgeClass.extant
    )
    data = _row("dubious", "Pliosaurus grandis", "species", "ancestor")
    base_name = data["base_name"]
    assert isinstance(base_name, dict)
    base_name["values"] = {"status": {"enum": "Status", "name": status.name}}
    row = recommendations.parse_recommendation(data, 1)
    refs = {"ancestor": ancestor}
    plan = recommendations.build_plan(
        [row], initial_references=refs, find_taxa=lambda _name: []
    )
    created: list[Taxon] = []

    def create_taxon(**values: object) -> Taxon:
        obj = Taxon.virtual(**values)
        created.append(obj)
        return obj

    recommendations.execute_plan(
        plan, apply=True, create_taxon=create_taxon, create_name=Name.virtual
    )
    assert len(created) == 1
    assert created[0].base_name.status is status
    assert created[0].base_name.taxon is created[0]
    retry = recommendations.build_plan(
        [row], initial_references=refs, find_taxa=lambda _name: created
    )
    assert retry.actions[0].already_applied

    created[0].base_name.status = Status.valid
    with pytest.raises(
        recommendations.RecommendationError, match="conflicting base Name"
    ):
        recommendations.build_plan(
            [row], initial_references=refs, find_taxa=lambda _name: created
        )


def test_create_taxon_rejects_synonym_base_name() -> None:
    ancestor = Taxon.virtual(
        valid_name="Pliosaurus", rank=Rank.genus, age=AgeClass.extant
    )
    data = _row("synonym", "Pliosaurus grandis", "species", "ancestor")
    base_name = data["base_name"]
    assert isinstance(base_name, dict)
    base_name["values"] = {"status": {"enum": "Status", "name": "synonym"}}
    row = recommendations.parse_recommendation(data, 1)
    with pytest.raises(recommendations.RecommendationError, match="base-name status"):
        recommendations.build_plan(
            [row], initial_references={"ancestor": ancestor}, find_taxa=lambda _name: []
        )


def test_distinct_index_name_requires_known_homonym_and_retries(
    capsys: pytest.CaptureFixture[str],
) -> None:
    parent = Taxon.virtual(valid_name="Muridae", rank=Rank.family)
    other = Taxon.virtual(
        valid_name="Mus longipes",
        age=AgeClass.extant,
        rank=Rank.species,
        parent=Taxon.virtual(valid_name="Dipodidae"),
    )
    other.base_name = Name.virtual(original_citation=Article.virtual(name="Earlier"))
    other.base_name._clirm_virtual_values["id"] = 10
    source = Article.virtual(name="Index")
    refs = {"parent": parent, "source": source}
    data = _row("index", "Mus longipes", "species", "parent")
    taxon = data["taxon"]
    base = data["base_name"]
    assert isinstance(taxon, dict) and isinstance(base, dict)
    values: dict[str, object] = {
        "status": "species_inquirenda",
        "nomenclature_status": "nomen_nudum",
        "original_citation": {"model": "Article", "ref": "source"},
    }
    base["values"] = values

    def plan(matches: list[Taxon]) -> recommendations.RecommendationPlan:
        row = recommendations.parse_recommendation(data, 1)
        return recommendations.build_plan(
            [row], initial_references=refs, find_taxa=lambda _: matches
        )

    with pytest.raises(recommendations.RecommendationError, match="conflicts"):
        plan([other])
    taxon["distinct_from_base_name_id"] = True
    with pytest.raises(recommendations.RecommendationError, match="positive integer"):
        plan([other])
    taxon["distinct_from_base_name_id"] = 10
    with pytest.raises(recommendations.RecommendationError, match="distinct Taxon"):
        plan([])
    row = recommendations.parse_recommendation(data, 1)
    recommendations.print_review_table([row])
    assert "distinct_from_base_name_id=10" in capsys.readouterr().out
    with pytest.raises(recommendations.RecommendationError, match="duplicate guarded"):
        recommendations.build_plan([row, row])
    first = plan([other])
    assert not first.actions[0].already_applied
    recommendations.execute_plan(first, apply=False)
    created = first.actions[0].taxon
    assert plan([created, other]).actions[0].already_applied
    with pytest.raises(recommendations.RecommendationError, match="multiple Taxa"):
        plan([created, other, created])
    values["status"] = "valid"
    with pytest.raises(recommendations.RecommendationError, match="separately cited"):
        plan([other])
    values["status"] = "species_inquirenda"
    citation = values.pop("original_citation")
    with pytest.raises(recommendations.RecommendationError, match="separately cited"):
        plan([other])
    values["original_citation"] = citation
    other.base_name.original_citation = source
    with pytest.raises(recommendations.RecommendationError, match="separately cited"):
        plan([other])
    other.parent = parent
    with pytest.raises(recommendations.RecommendationError, match="another parent"):
        plan([other])
