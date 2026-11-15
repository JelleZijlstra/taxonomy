import pytest

from taxonomy.db.models import ItemFile
from taxonomy.db.models.base import LintConfig
from taxonomy.db.models.lint_types import LintIssue


def test_field_cleanup_preserves_filename(monkeypatch: pytest.MonkeyPatch) -> None:
    filename = "Bulletin de la Societe zoologique de Geneve - volume 1.pdf"
    item = ItemFile.virtual(filename=filename, title="Volume - first part")
    monkeypatch.setattr(
        ItemFile, "fields", classmethod(lambda cls: ["filename", "title"])
    )

    issues = list(item.check_all_fields(LintConfig(autofix=False, interactive=False)))

    assert len(issues) == 1
    issue = issues[0]
    assert isinstance(issue, LintIssue)
    assert issue.fix is not None
    assert issue.fix.apply()
    assert item.filename == filename
    assert item.title == "Volume – first part"
    assert (
        list(item.check_all_fields(LintConfig(autofix=False, interactive=False))) == []
    )
