from collections.abc import Iterator
from pathlib import Path
from unittest.mock import Mock

import pytest

from . import progress
from .audit import audit
from .catalog import Catalog
from .launchers import Launcher, write
from .test_library import catalog as catalog
from .test_library import reference


def test_scan_reports_before_start_and_periodically(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = Mock(return_value=0)
    monkeypatch.setattr("taxonomy.library.progress.time.monotonic", clock)
    messages: list[str] = []
    scan = progress.progress_iter(range(5001), "Scanning", messages.append)
    assert next(scan) == 0
    assert messages == ["Scanning..."]
    clock.return_value = 5
    assert next(scan) == 1
    assert messages[-1] == "Scanning: 1 processed (5s)"
    assert list(scan) == list(range(2, 5001))
    assert messages[-2:] == [
        "Scanning: 5,000 processed (5s)",
        "Scanning: done, 5,001 processed (5s)",
    ]


def test_scan_failure_does_not_report_success() -> None:
    messages: list[str] = []

    def failing_scan() -> Iterator[int]:
        assert messages == ["Scanning..."]
        yield 1
        raise OSError("unavailable")

    with pytest.raises(OSError, match="unavailable"):
        list(progress.progress_iter(failing_scan(), "Scanning", messages.append))
    assert not any("done" in message for message in messages)


def test_audit_progress_preserves_findings_and_does_not_hash(
    catalog: Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ref = catalog.register(reference(b"pdf"))
    catalog.promote("article", 1, ref, expected=None, reason="test")
    root = tmp_path / "launchers"
    write(
        root,
        Path("papers/paper.pdf.taxonomy"),
        Launcher(catalog.settings["catalog_uuid"], 1),
    )
    local = tmp_path / "originals"
    local.mkdir()
    (local / "paper.pdf").write_bytes(b"pdf")
    monkeypatch.setattr(
        "taxonomy.library.references.digest",
        Mock(side_effect=AssertionError("must not hash")),
    )
    expected = list(audit(catalog, root, local_roots=[local]))
    messages: list[str] = []
    assert (
        list(audit(catalog, root, local_roots=[local], progress=messages.append))
        == expected
    )
    assert {finding.kind for finding in expected} == {
        "unarchived",
        "backup_pending",
        "local_unverified",
    }
    for phase in (
        "Checking archive and backup receipts",
        "Finding launcher paths",
        "Validating launchers",
        "Checking for missing launchers",
        f"Finding local paths in {local}",
        f"Checking local paths in {local}",
    ):
        assert f"{phase}..." in messages
        assert any(message.startswith(f"{phase}: done,") for message in messages)
