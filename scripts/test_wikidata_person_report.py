import json
import os
import sys
from pathlib import Path
from unittest.mock import Mock

import pytest

from scripts import wikidata_person_report
from taxonomy.db.models import Person
from taxonomy.db.models.person import wikidata


def test_report_writes_failure_rows_and_exits_nonzero(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    output = tmp_path / "report.jsonl"
    monkeypatch.setattr(
        sys, "argv", ["report", "--output", str(output), "--limit", "1"]
    )
    monkeypatch.setattr(Person, "select_valid", Mock(return_value=[]))
    monkeypatch.setattr(
        wikidata,
        "report_people",
        Mock(return_value=[{"status": "error", "errors": ["offline"]}]),
    )
    # All model/network operations are mocked; the command must restore read-only
    # before selecting real data even when started from a writable shell.
    monkeypatch.setenv("CLIRM_READONLY", "0")
    with pytest.raises(SystemExit) as exc:
        wikidata_person_report.main()
    assert exc.value.code == 1
    assert os.environ["CLIRM_READONLY"] == "1"
    row = json.loads(output.read_text())
    assert row["errors"] == ["offline"]
    assert row["scope"]["limit"] == 1
    assert row["schema_version"] == 1
