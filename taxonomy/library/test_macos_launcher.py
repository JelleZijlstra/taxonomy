"""The Finder helper must launch the configured virtual environment."""

import plistlib
import runpy
from pathlib import Path
from unittest.mock import Mock

import pytest


def test_launcher_preserves_virtualenv_interpreter(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    base = tmp_path / "base-python"
    base.touch()
    interpreter = tmp_path / "venv" / "bin" / "python"
    interpreter.parent.mkdir(parents=True)
    interpreter.symlink_to(base)
    output = tmp_path / "Taxonomy Library.app"
    repository = Path(__file__).resolve().parents[2]
    monkeypatch.setattr("subprocess.run", Mock())
    monkeypatch.setattr(
        "sys.argv",
        [
            "build.py",
            "--python",
            str(interpreter),
            "--config",
            str(tmp_path / "taxonomy.ini"),
            "--repository",
            str(repository),
            "--output",
            str(output),
        ],
    )
    runpy.run_path(
        str(repository / "macos" / "TaxonomyLibrary" / "build.py"), run_name="__main__"
    )
    info = plistlib.loads((output / "Contents" / "Info.plist").read_bytes())
    assert info["TaxonomyPython"] == str(interpreter)
    assert info["TaxonomyPython"] != str(base)
    assert info["CFBundleDocumentTypes"][0]["LSItemContentTypes"] == [
        "org.hesperomys.article"
    ]
