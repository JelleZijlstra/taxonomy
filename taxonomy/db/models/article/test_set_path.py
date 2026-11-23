from unittest.mock import Mock

import pytest

from taxonomy import uitools
from taxonomy.db.constants import AgeClass, ArticleKind, Rank
from taxonomy.db.models import Taxon

from . import folder_validator, set_path
from .article import Article


@pytest.mark.parametrize(
    ("name", "commands", "placements", "selected", "uses_legacy"),
    [
        ("Mus.pdf", ["y"], ["Mammalia -> Mus"], "Mammalia/Mus", False),
        ("Mus.pdf", ["n", "y"], ["Mammalia -> Mus", "Mus"], "Mus", False),
        (
            "Mus.pdf",
            ["n", "n", "y"],
            ["Mammalia -> Mus", "Mus", "Legacy"],
            "Legacy",
            True,
        ),
        ("Unknown.pdf", ["y"], ["Legacy"], "Legacy", True),
        ("Mus.pdf", ["s"], ["Mammalia -> Mus"], None, False),
    ],
)
def test_determine_path_tries_validator_before_legacy(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    name: str,
    commands: list[str],
    placements: list[str],
    selected: str | None,
    *,
    uses_legacy: bool,
) -> None:
    mammalia = Taxon.virtual(
        valid_name="Mammalia", rank=Rank.class_, age=AgeClass.extant, parent=None
    )
    mus = Taxon.virtual(
        valid_name="Mus", rank=Rank.genus, age=AgeClass.extant, parent=mammalia
    )
    validator = folder_validator.FolderValidator(
        [mammalia, mus], [], [], [("Mammalia", "Mus"), ("Mus",)]
    )
    art = Article.virtual(name=name, kind=ArticleKind.electronic, title=None, path=None)
    legacy = Mock()
    legacy.get_full_path_suggestions.return_value = (
        [("Mammalia", "Mus"), ("Legacy",)] if name == "Mus.pdf" else [("Legacy",)]
    )
    menu = Mock(side_effect=[(command, None) for command in commands])
    manual_picker = Mock(return_value=False)
    monkeypatch.setattr(folder_validator, "get_validator", lambda: validator)
    monkeypatch.setattr(Article, "get_foldertree", lambda: legacy)
    monkeypatch.setattr(uitools, "menu", menu)
    monkeypatch.setattr(set_path, "build_path", lambda article, path: list(path))
    monkeypatch.setattr(set_path, "folder_suggestions", manual_picker)

    assert set_path.determine_path(art) == (selected is not None)
    assert art.path == selected
    assert capsys.readouterr().out.splitlines() == [
        f"Suggested placement: {placement}" for placement in placements
    ]
    if uses_legacy:
        legacy.get_full_path_suggestions.assert_called_once_with(art)
    else:
        legacy.get_full_path_suggestions.assert_not_called()
    if selected is None:
        manual_picker.assert_called_once_with(art)
    else:
        manual_picker.assert_not_called()
