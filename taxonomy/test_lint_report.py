import json
from collections.abc import Iterable
from pathlib import Path

import clirm
import pytest

from scripts import lint_all_models
from taxonomy import shell
from taxonomy.db import lint_report, models
from taxonomy.db.models.base import LintConfig


def _row(model: str, object_id: int) -> dict[str, object]:
    return {
        "schema_version": 1,
        "object": {"model": model, "id": object_id, "label": "old label"},
        "issues": [{"code": None, "message": "old issue"}],
    }


def test_fix_lint_report_rechecks_only_reported_objects(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    clean = models.Region.virtual(name="Clean")
    dirty = models.Region.virtual(name="Dirty")
    other = models.Collection.virtual(label="Other")
    objects: dict[type[models.BaseModel], dict[int, models.BaseModel]] = {
        models.Region: {1: clean, 2: dirty},
        models.Collection: {1: other},
    }
    remaining: set[models.BaseModel] = {dirty, other}
    checked: list[models.BaseModel] = []
    edited: list[models.BaseModel] = []
    fetched: list[tuple[type[models.BaseModel], int]] = []

    def get(cls: type[models.BaseModel], *, id: int) -> models.BaseModel:
        fetched.append((cls, id))
        if id == 3:
            raise clirm.DoesNotExist(id)
        return objects[cls][id]

    def general_lint(obj: models.BaseModel, cfg: LintConfig) -> Iterable[str]:
        assert cfg.autofix
        checked.append(obj)
        if obj in remaining:
            yield "current issue"

    def edit(obj: models.BaseModel) -> None:
        edited.append(obj)
        remaining.remove(obj)

    for model in objects:
        monkeypatch.setattr(model, "get", classmethod(get))
        monkeypatch.setattr(model, "general_lint", general_lint)
        monkeypatch.setattr(model, "load", lambda self: None)
        monkeypatch.setattr(model, "display", lambda self: None)
        monkeypatch.setattr(model, "edit", edit)

    path = tmp_path / "issues.jsonl"
    path.write_text(
        "\n".join(
            json.dumps(_row(model, object_id))
            for model, object_id in [
                ("Region", 1),
                ("Region", 2),
                ("Region", 2),
                ("Region", 3),
                ("Collection", 1),
            ]
        )
        + "\n\n",
        encoding="utf-8",
    )

    shell.fix_lint_report(str(path))

    assert fetched == [
        (models.Region, 1),
        (models.Region, 2),
        (models.Region, 3),
        (models.Collection, 1),
    ]
    assert set(checked) == {clean, dirty, other}
    assert checked.count(clean) == 1
    assert edited == [dirty, other]
    assert not remaining
    output = capsys.readouterr().out
    assert "Skipping deleted Region #3" in output
    assert "current issue" in output
    assert "old issue" not in output


def test_fix_lint_report_default_path(monkeypatch: pytest.MonkeyPatch) -> None:
    paths: list[Path] = []

    def load(path: Path) -> dict[type[models.BaseModel], list[int]]:
        paths.append(path)
        return {}

    monkeypatch.setattr(lint_report, "load_object_ids", load)
    shell.fix_lint_report()
    assert paths == [lint_all_models.DEFAULT_OUTPUT]
    assert paths[0] == Path(__file__).parents[1] / "recs/lint/model_lint_issues.jsonl"


@pytest.mark.parametrize(
    "row",
    [
        {**_row("Region", 1), "schema_version": 2},
        _row("UnknownModel", 1),
        {"schema_version": 1, "object": {"model": "Region", "id": True}},
        _row("Region", 0),
        {},
        None,
    ],
)
def test_invalid_report_rejected_before_linting(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, row: object
) -> None:
    def unexpected_lint(*args: object, **kwargs: object) -> None:
        pytest.fail("Must validate the whole report before running lint")

    monkeypatch.setattr(shell, "run_linter_and_fix", unexpected_lint)
    path = tmp_path / "issues.jsonl"
    path.write_text(
        json.dumps(_row("Region", 1)) + "\n" + json.dumps(row), encoding="utf-8"
    )
    with pytest.raises(ValueError, match=r"issues.jsonl:2: invalid lint report row"):
        shell.fix_lint_report(path)
