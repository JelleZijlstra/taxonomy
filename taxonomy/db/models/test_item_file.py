import pytest

from taxonomy.db.constants import ArticleKind, ArticleType
from taxonomy.db.models import Article, CitationGroup, ItemFile
from taxonomy.db.models.article import ArticleTag
from taxonomy.db.models.base import LintConfig
from taxonomy.db.models.item_file import ItemFileTag
from taxonomy.db.models.lint_types import LintIssue
from taxonomy.library import integration as library_integration
from taxonomy.library.references import FileRef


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


def test_merge_preserves_metadata_and_redirects_article_range(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cg = CitationGroup.virtual(name="Journal", type=ArticleType.JOURNAL)
    source = ItemFile.virtual(
        filename="old.pdf",
        citation_group=cg,
        title="Original title",
        volume="2",
        url="https://example.com/old",
        tags=(ItemFileTag.IFComment("Source provenance"),),
    )
    target = ItemFile.virtual(
        filename="retained.pdf",
        citation_group=cg,
        title="Retained title",
        url="https://example.com/new",
        tags=(ItemFileTag.IFComment("Target provenance"),),
    )
    reference = FileRef("a" * 64, 100)
    monkeypatch.setattr(library_integration, "primary", lambda obj: reference)
    article = Article.virtual(
        name="Paper",
        kind=ArticleKind.reference,
        tags=(ArticleTag.ItemFile(source, 12, 20),),
    )
    monkeypatch.setattr(Article, "fields", classmethod(lambda cls: ["tags"]))

    source.merge(target)

    assert source.get_redirect_target() is target
    assert source.is_invalid()
    assert source.should_skip()
    assert not target.is_invalid()
    assert not target.should_skip()
    assert target.title == "Retained title"
    assert target.volume == "2"
    assert target.url == "https://example.com/new"
    assert set(target.tags) == {
        ItemFileTag.IFComment("Source provenance"),
        ItemFileTag.IFComment("Target provenance"),
        ItemFileTag.IFAlternativeUrl("https://example.com/old"),
    }
    assert source.filename == "old.pdf"
    assert source.title == "Original title"
    assert source.tags == (ItemFileTag.IFComment("Source provenance"),)

    issues = list(article.check_all_fields(LintConfig(autofix=True, interactive=False)))
    assert len(issues) == 1
    issue = issues[0]
    assert isinstance(issue, LintIssue)
    assert issue.fix is not None
    assert issue.fix.apply()
    assert article.tags == (ArticleTag.ItemFile(target, 12, 20),)


@pytest.mark.parametrize("missing", [None, "source", "target"])
def test_merge_rejects_different_or_missing_files(
    monkeypatch: pytest.MonkeyPatch, missing: str | None
) -> None:
    source = ItemFile.virtual(filename="source.pdf", title="Source", tags=())
    target = ItemFile.virtual(filename="target.pdf", tags=())

    def primary(obj: ItemFile) -> FileRef | None:
        if (obj is source and missing == "source") or (
            obj is target and missing == "target"
        ):
            return None
        return FileRef(("a" if obj is source else "b") * 64, 100)

    monkeypatch.setattr(library_integration, "primary", primary)
    with pytest.raises(ValueError, match="identical primary files"):
        source.merge(target)
    assert source.target is None
    assert target.title is None
    assert target.tags == ()


def test_merge_rejects_self_and_redirects() -> None:
    source = ItemFile.virtual(filename="source.pdf", tags=())
    target = ItemFile.virtual(filename="target.pdf", tags=())
    with pytest.raises(ValueError, match="itself"):
        source.merge(source)
    alias = ItemFile.virtual(filename="alias.pdf", target=source, tags=())
    with pytest.raises(ValueError, match="already a redirect"):
        source.merge(alias)
    with pytest.raises(ValueError, match="already a redirect"):
        alias.merge(target)
    assert source.target is None
    assert alias.target is source
