import json
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

import pytest

from scripts import apply_recommendations as app
from taxonomy import config
from taxonomy.library.launchers import Launcher

from . import library_folder
from .generic import RecommendationError


@pytest.fixture
def source(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> tuple[Path, dict[str, Any]]:
    root = tmp_path / "launchers"
    parent = root / "Rodentia"
    parent.mkdir(parents=True)
    catalog_uuid = str(uuid4())
    library = SimpleNamespace(
        catalog=SimpleNamespace(settings={"catalog_uuid": catalog_uuid})
    )
    monkeypatch.setattr(
        library_folder, "configured_library", lambda: nullcontext(library)
    )
    options = config.get_options()._replace(launcher_path=root)
    monkeypatch.setattr(config, "get_options", lambda: options)
    witnesses = []
    for identity in range(1, 5):
        name = f"Sciuridae review {identity}.pdf.taxonomy"
        (parent / name).write_bytes(Launcher(catalog_uuid, identity).encode())
        witnesses.append({"filename": name, "article_id": identity})
    data = {
        "schema_version": 2,
        "action": "create_library_folder",
        "confidence": "high",
        "reason": "Four direct launchers concern Sciuridae.",
        "evidence": [{"kind": "missing_child_folder", "text": "Audit of Rodentia."}],
        "folder": "Rodentia/Sciuridae",
        "match": {"catalog_uuid": catalog_uuid, "launchers": witnesses},
    }
    return root, data


def test_dry_run_apply_and_retry(
    source: tuple[Path, dict[str, Any]],
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    root, data = source
    manifest = tmp_path / "folders.jsonl"
    manifest.write_text(json.dumps(data))
    recommendations = app.read_recommendations(manifest)
    assert recommendations.count == 1
    app.print_review(recommendations, actions={"create_library_folder"})
    assert "Article 4" in capsys.readouterr().out
    plans = app.build_plans(recommendations)
    target = root / data["folder"]
    app.execute_plans(plans, apply=False)
    assert "Would create library folder" in capsys.readouterr().out
    assert not target.exists()
    (target.parent / data["match"]["launchers"][0]["filename"]).unlink()
    assert app.execute_plans(plans, apply=True).affected_objects == ()
    assert target.is_dir() and not list(target.iterdir())
    assert app._already_applied_lines(app.build_plans(recommendations)) == {1}


def test_rejects_stale_state_and_path_collisions(
    source: tuple[Path, dict[str, Any]], tmp_path: Path
) -> None:
    root, data = source
    row = library_folder.parse_recommendation(data, 1)
    duplicate = library_folder.parse_recommendation(
        {**data, "folder": "Rodentia/sciuridae"}, 2
    )
    with pytest.raises(RecommendationError, match="line 2: duplicate folder"):
        library_folder.build_plan([row, duplicate])
    target = root / row.folder
    target.symlink_to(tmp_path, target_is_directory=True)
    with pytest.raises(RecommendationError, match="symlink"):
        library_folder.build_plan([row])
    target.unlink()
    plan = library_folder.build_plan([row])
    for witness in row.launchers[:2]:
        (target.parent / witness.filename).unlink()
    with pytest.raises(RecommendationError, match="only 2 guarded launchers"):
        library_folder.execute_plan(plan, apply=True)
    assert not target.exists()


@pytest.mark.parametrize(
    "unsafe", ["/Rodentia", "Rodentia/../Sciuridae", "Rodentia//Sciuridae"]
)
def test_rejects_unsafe_folder(
    source: tuple[Path, dict[str, Any]], unsafe: str
) -> None:
    _, data = source
    with pytest.raises(RecommendationError, match="safe relative path"):
        library_folder.parse_recommendation({**data, "folder": unsafe}, 1)


def test_simulation_reproduces_inputs(
    source: tuple[Path, dict[str, Any]], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root, data = source
    row = library_folder.parse_recommendation(data, 1)
    sandbox = tmp_path / "sandbox"
    library_folder.stage_simulation([row], root, sandbox)
    monkeypatch.setattr(
        config, "get_options", lambda: SimpleNamespace(launcher_path=sandbox)
    )
    library_folder.execute_plan(library_folder.build_plan([row]), apply=True)
    assert (sandbox / row.folder).is_dir()
    assert not (root / row.folder).exists()
