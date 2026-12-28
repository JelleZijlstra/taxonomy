"""ItemFile-backed Articles, using only virtual records and temporary PDFs."""

import csv
import shutil
import sqlite3
import subprocess
import textwrap
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pymupdf
import pytest

from taxonomy import getinput, search
from taxonomy.apis import bhl
from taxonomy.db.constants import ArticleKind, ArticleType
from taxonomy.db.models import CitationGroup, ItemFile
from taxonomy.db.models.article import Article, ArticleTag, check, lint, set_path
from taxonomy.db.models.article import article as article_module
from taxonomy.db.models.article.pdf import PDFSource, split_pdf_text
from taxonomy.db.models.article.pdf_matching import matching_ranges
from taxonomy.db.models.article.test_pdf_matching import FIRST, LAST
from taxonomy.db.models.base import LintConfig
from taxonomy.db.models.lint_types import LintIssue
from taxonomy.library import integration as library_integration
from taxonomy.library.references import ConflictError, IntegrityError, PDFReference


@pytest.fixture
def library(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> ItemFile:
    # Unit tests do not require a system Poppler installation. Interpret the
    # external tool's page-selection arguments against a real temporary PDF.
    def text_for_command(command: list[str]) -> bytes:
        assert command[0] == "pdftotext"
        first = int(command[command.index("-f") + 1])
        with pymupdf.open(command[-2]) as doc:
            last = (
                int(command[command.index("-l") + 1]) if "-l" in command else len(doc)
            )
            return "".join(
                doc[i].get_text() + "\n\x0c" for i in range(first - 1, last)
            ).encode()

    def extract(command: list[str]) -> None:
        Path(command[-1]).write_bytes(text_for_command(command))

    monkeypatch.setattr(subprocess, "check_call", extract)
    monkeypatch.setattr(subprocess, "check_output", text_for_command)
    options = SimpleNamespace(
        item_file_path=tmp_path,
        library_path=tmp_path,
        pdf_text_path=tmp_path / "text",
        new_path=tmp_path / "new",
    )
    monkeypatch.setattr(article_module, "_options", options)
    monkeypatch.setattr(check, "_options", options)
    monkeypatch.setattr("taxonomy.db.models.item_file.get_options", lambda: options)
    cg = CitationGroup.virtual(name="Test journal", type=ArticleType.JOURNAL, tags=())
    item = ItemFile.virtual(
        filename="volume.pdf",
        citation_group=cg,
        volume="1",
        series=None,
        issue=None,
        tags=(),
        url=None,
    )
    item._virtual_source_path = tmp_path / item.filename
    get_path = Article.get_path
    monkeypatch.setattr(
        Article,
        "get_path",
        lambda self: (
            tmp_path / self.name if self.kind.is_electronic() else get_path(self)
        ),
    )
    make_pdf(
        item.get_path(),
        ["Cover", "Article first page", "Article last page", "Other paper"],
    )
    return item


def make_pdf(path: Path, texts: list[str]) -> None:
    with pymupdf.open() as doc:
        for text in texts:
            page = doc.new_page()
            if text:
                page.insert_text((72, 72), textwrap.fill(text, 65))
        doc.save(path)


def make_article(
    item: ItemFile, start: int = 2, end: int = 3, /, **kwargs: object
) -> Article:
    values: dict[str, object] = {
        "name": "Test article",
        "kind": ArticleKind.reference,
        "type": ArticleType.JOURNAL,
        "parent": None,
        "path": None,
        "citation_group": item.citation_group,
        "volume": "1",
        "series": None,
        "issue": None,
        "year": "1900",
        "title": "Test article",
        "author_tags": (),
        "start_page": "12",
        "end_page": "13",
        "pages": None,
        "doi": None,
        "url": None,
        "publisher": None,
        "tags": (ArticleTag.ItemFile(item, start, end),),
    }
    values.update(kwargs)
    return Article.virtual(**values)


def test_virtual_article_with_catalogued_item(
    library: ItemFile, monkeypatch: pytest.MonkeyPatch
) -> None:
    reference = library.get_pdf_source().indexed_reference()
    assert isinstance(reference, PDFReference)
    library._virtual_source_path = None
    monkeypatch.setattr(
        library_integration,
        "primary",
        lambda obj: reference.file if obj is library else None,
    )
    art = make_article(
        library,
        tags=(ArticleTag.ItemFile(library, 2, 3), ArticleTag.AuxiliaryPageRange(1, 1)),
    )
    assert art.has_pdf()
    assert art.get_pdf_source() == library_integration.source(
        PDFReference(reference.file, 2, 3, ((1, 1),))
    )


def test_reference_access(
    library: ItemFile,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    art = make_article(library)
    assert art.get_effective_kind() is ArticleKind.electronic
    assert art.has_pdf()
    assert not art.ispdf()  # still does not own a file
    with pytest.raises(ValueError, match="no direct document path"):
        art.get_path()
    assert art.get_pdf_source() == PDFSource(library.get_path(), 2, 3)
    assert art.get_all_pdf_pages() == [
        "Article first page\n\n",
        "Article last page\n\n",
    ]
    assert art.getpdfcontent() == "Article first page\n\n\x0c"
    opener = Mock()
    monkeypatch.setattr(subprocess, "call", opener)
    art.openf()
    opener.assert_called_once_with(["open", str(library.get_path())])
    assert "PDF pages 2–3" in capsys.readouterr().out
    assert art.get_pdf_page_label(2) == "Page 2 (source PDF page 3)"


@pytest.mark.parametrize("collision", [False, True])
@pytest.mark.parametrize("kind", [ArticleKind.reference, ArticleKind.part])
def test_change_folder_item_file_backing(
    library: ItemFile,
    monkeypatch: pytest.MonkeyPatch,
    kind: ArticleKind,
    *,
    collision: bool,
) -> None:
    art = make_article(library, path="old", kind=kind)
    backing = art.tags
    source_bytes = library.get_path().read_bytes()

    def choose_folder(article: Article, *, allow_skip: bool) -> bool:
        assert allow_skip
        article.path = "new"
        return True

    monkeypatch.setattr(set_path, "folder_suggestions", choose_folder)
    writer = Mock(side_effect=ConflictError("occupied") if collision else None)
    monkeypatch.setattr(Article, "write_launcher", writer)
    if collision:
        with pytest.raises(ConflictError, match="occupied"):
            art.change_folder()
        assert art.path == "old"
    else:
        art.change_folder()
        assert art.path == "new"
    writer.assert_called_once_with(previous=Path("old/Test article.taxonomy"))
    assert art.tags == backing
    assert library.get_path().read_bytes() == source_bytes


def test_change_folder_without_backing_explains_noop(
    library: ItemFile,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    art = make_article(library, path="old", tags=())
    chooser = Mock()
    monkeypatch.setattr(set_path, "folder_suggestions", chooser)
    art.change_folder()
    assert "no library file or PDF backing" in capsys.readouterr().out
    chooser.assert_not_called()
    assert art.path == "old"


def test_own_pdf_takes_precedence(library: ItemFile) -> None:
    art = make_article(library, name="own.pdf", kind=ArticleKind.electronic, path="")
    make_pdf(art.get_path(), ["Own PDF"])
    assert art.get_pdf_source() == PDFSource(art.get_path())
    assert art.get_all_pdf_pages() == ["Own PDF\n\n"]


def test_reference_rename_does_not_move_item(
    library: ItemFile, monkeypatch: pytest.MonkeyPatch
) -> None:
    art = make_article(library)
    redirect = Mock()
    monkeypatch.setattr(Article, "create_redirect_static", redirect)
    art.move("Renamed article")
    assert art.name == "Renamed article"
    assert library.get_path().exists()
    redirect.assert_called_once_with("Test article", art)


def test_part_requires_an_explicit_selection(library: ItemFile) -> None:
    parent = make_article(library)
    part = make_article(library, kind=ArticleKind.part, parent=parent, tags=())
    assert part.get_effective_kind() is ArticleKind.part
    assert part.get_pdf_source() is None
    assert not part.isfile()
    part.tags = (ArticleTag.PartLocation(parent, 2, 2),)  # type: ignore[assignment]
    assert part.get_effective_kind() is ArticleKind.electronic
    assert part.isfile()
    assert part.get_all_pdf_pages() == ["Article last page\n\n"]
    part.tags = (ArticleTag.PartLocation(parent, 1, 3),)  # type: ignore[assignment]
    with pytest.raises(ValueError, match="exceeds selected range"):
        part.get_pdf_source()


def test_cycle_detection(library: ItemFile) -> None:
    art = make_article(library, kind=ArticleKind.part, tags=())
    art.parent = art
    art.tags = (ArticleTag.PartLocation(art, 1, 1),)  # type: ignore[assignment]
    with pytest.raises(ValueError, match="Cycle"):
        art.get_pdf_source()
    with pytest.raises(ValueError, match="Cycle"):
        art.get_effective_kind()


def test_open_parent_is_separate_from_open_article(
    library: ItemFile, monkeypatch: pytest.MonkeyPatch
) -> None:
    opened = Mock(return_value=False)
    monkeypatch.setattr(library_integration, "open_document", opened)
    parent = make_article(library, tags=())
    child = make_article(library, kind=ArticleKind.part, parent=parent, tags=())
    child.openf()
    opened.assert_called_once_with(child)
    opened.reset_mock()
    child.get_shareable_adt_callbacks()["open_parent"]()
    opened.assert_called_once_with(parent)
    opened.reset_mock()
    alias = make_article(library, kind=ArticleKind.redirect, parent=parent, tags=())
    alias.openf()
    opened.assert_called_once_with(parent)


def test_cache_follows_range_and_file_changes(library: ItemFile) -> None:
    art = make_article(library)
    assert len(art.get_all_pdf_pages()) == 2
    art.tags = (ArticleTag.ItemFile(library, 4, 4),)  # type: ignore[assignment]
    assert art.get_all_pdf_pages() == ["Other paper\n\n"]
    replacement = library.get_path().with_name("replacement.pdf")
    make_pdf(replacement, ["Cover", "First", "Last", "Replacement text"])
    replacement.replace(library.get_path())
    assert art.get_all_pdf_pages() == ["Replacement text\n\n"]


def test_failed_extraction_does_not_poison_cache(
    library: ItemFile, monkeypatch: pytest.MonkeyPatch
) -> None:
    art = make_article(library)
    art.get_all_pdf_pages()
    art.tags = (ArticleTag.ItemFile(library, 4, 4),)  # type: ignore[assignment]
    with monkeypatch.context() as patch:
        patch.setattr(
            "taxonomy.db.models.article.pdf.subprocess.check_call",
            Mock(side_effect=OSError("failed")),
        )
        with pytest.raises(OSError, match="failed"):
            art.get_all_pdf_pages()
    assert art.get_all_pdf_pages() == ["Other paper\n\n"]


def test_both_search_indexes_select_only_article_pages(
    library: ItemFile, monkeypatch: pytest.MonkeyPatch
) -> None:
    art = make_article(library)
    replace = Mock()
    monkeypatch.setattr(search, "replace_article_pages", replace)
    assert art.index_pdf_for_search() == 2
    source = art.get_pdf_source()
    assert source is not None
    replace.assert_called_with(
        art.id,
        pages=["Article first page\n\n", "Article last page\n\n"],
        year=1900,
        source=source.indexed_reference(),
    )
    documents = art.get_search_dicts()
    assert (
        [doc["text"] for doc in documents[1:]]
        == ["Article first page\n\n", "Article last page\n\n"]
    )
    assert [doc["id"] for doc in documents[1:]] == [f"a/{art.id}/1", f"a/{art.id}/2"]
    art.tags = (ArticleTag.ItemFile(library, 2, 2),)  # type: ignore[assignment]
    assert art.index_pdf_for_search() == 1
    source = art.get_pdf_source()
    assert source is not None
    replace.assert_called_with(
        art.id,
        pages=["Article first page\n\n"],
        year=1900,
        source=source.indexed_reference(),
    )
    art.tags = (*art.tags, ArticleTag.AuxiliaryPageRange(4, 4))  # type: ignore[assignment]
    assert art.index_pdf_for_search() == 2
    source = art.get_pdf_source()
    assert source is not None
    replace.assert_called_with(
        art.id,
        pages=["Article first page\n\n", "Other paper\n\n"],
        year=1900,
        source=source.indexed_reference(),
    )
    assert (
        [doc["text"] for doc in art.get_search_dicts()[1:]]
        == ["Article first page\n\n", "Other paper\n\n"]
    )
    art.tags = ()  # type: ignore[assignment]
    assert art.index_pdf_for_search() == 0
    replace.assert_called_with(art.id, pages=[], year=1900, source=None)


@pytest.mark.parametrize("change", ["none", "bytes", "ranges"])
def test_legacy_search_opens_only_indexed_bytes_and_ranges(
    library: ItemFile, monkeypatch: pytest.MonkeyPatch, change: str
) -> None:
    db = sqlite3.connect(":memory:")
    assert search.__doc__ is not None
    db.executescript(search.__doc__.split("Schema for the database:", 1)[1])
    monkeypatch.setattr(search, "get_database", lambda: db)
    backend = Mock(
        side_effect=AssertionError("legacy access must not initialize a library")
    )
    monkeypatch.setattr("taxonomy.library.service.configured_library", backend)
    art = make_article(library)
    assert art.index_pdf_for_search() == 2
    hit = search.search("first")[0]
    assert isinstance(hit.source, PDFReference) and hit.source.file.file_id is None
    assert (
        art.get_indexed_page_label(1, reference=hit.source)
        == "Page 1 (source PDF page 2)"
    )
    opener = Mock()
    monkeypatch.setattr(subprocess, "run", opener)
    if change == "bytes":
        make_pdf(library.get_path(), ["replacement"])
    elif change == "ranges":
        art.tags = (ArticleTag.ItemFile(library, 3, 4),)  # type: ignore[assignment]
    if change == "none":
        art.open_indexed_source(expected_source=hit.source.cache_key())
        opener.assert_called_once_with(["open", str(library.get_path())], check=True)
    else:
        with pytest.raises((ConflictError, IntegrityError)):
            art.open_indexed_source(expected_source=hit.source.cache_key())
        opener.assert_not_called()
    backend.assert_not_called()


def test_legacy_reindex_rejects_pdf_changed_during_extraction(
    library: ItemFile, monkeypatch: pytest.MonkeyPatch
) -> None:
    db = sqlite3.connect(":memory:")
    assert search.__doc__ is not None
    db.executescript(search.__doc__.split("Schema for the database:", 1)[1])
    monkeypatch.setattr(search, "get_database", lambda: db)
    art = make_article(library)
    art.index_pdf_for_search()
    indexed = search.get_indexed_source(art.id)
    read_text = PDFSource.read_text

    def replace_during_read(
        source: PDFSource, target: Path, *, force: bool = False
    ) -> str:
        text = read_text(source, target, force=force)
        make_pdf(source.path, ["replacement"])
        return text

    monkeypatch.setattr(PDFSource, "read_text", replace_during_read)
    with pytest.raises(IntegrityError):
        art.index_pdf_for_search(force_extract=True)
    assert search.get_indexed_source(art.id) == indexed
    assert len(search.get_article_pages(art.id)) == 2


@pytest.mark.parametrize(("start", "end"), [(0, 1), (3, 2), (1, 5), (5, 5)])
def test_invalid_bounds(library: ItemFile, start: int, end: int) -> None:
    art = make_article(library, start, end)
    assert list(lint.check_item_file_pdf.linter(art, LintConfig()))
    with pytest.raises(ValueError, match="PDF page range"):
        art.get_all_pdf_pages()


def test_lint_metadata_and_multiple_ranges(library: ItemFile) -> None:
    art = make_article(library)
    assert list(lint.check_item_file.linter(art, LintConfig())) == []
    art.tags = (*art.tags, ArticleTag.ItemFile(library, 4, 4))  # type: ignore[assignment]
    assert "multiple ItemFile" in str(
        list(lint.check_item_file.linter(art, LintConfig()))
    )
    with pytest.raises(ValueError, match="Multiple"):
        art.get_pdf_source()
    art.volume = "2"
    assert "Volume mismatch" in str(
        list(lint.check_item_file.linter(art, LintConfig()))
    )


def test_lint_missing_file(library: ItemFile) -> None:
    art = make_article(library)
    library.get_path().unlink()
    assert "Invalid ItemFile PDF backing" in str(
        list(lint.check_item_file_pdf.linter(art, LintConfig()))
    )


def test_inference_unique_ambiguous_and_mismatch(
    library: ItemFile,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    art = make_article(
        library, name="own.pdf", kind=ArticleKind.electronic, path="", tags=()
    )
    library.get_path().unlink()
    make_pdf(library.get_path(), ["Cover", FIRST, LAST, "Other paper"])
    with pymupdf.open(library.get_path()) as src, pymupdf.open() as dst:
        dst.insert_pdf(src, from_page=1, to_page=2)
        dst.save(art.get_path())
    result = matching_ranges(
        art.get_path(),
        library.get_path(),
        cache_dir=library.get_pdf_matching_cache_dir(),
    )
    assert [(m.start_page, m.end_page) for m in result.matches] == [(2, 3)]
    # Virtual updates may inspect their persisted origin; no database is needed here.
    monkeypatch.setattr(Article, "virtual_origin", property(lambda self: art))
    monkeypatch.setattr(
        Article, "get_matching_item_files", lambda self: iter([library])
    )
    issues = list(lint.infer_item_file.linter(art, LintConfig()))
    assert len(issues) == 1 and isinstance(issues[0], LintIssue)
    assert issues[0].fix is not None
    issues[0].fix.apply()
    assert art.tags == (ArticleTag.ItemFile(library, 2, 3),)
    assert art.get_path().exists() and art.kind is ArticleKind.electronic
    art.tags = ()  # type: ignore[assignment]
    replacement = library.get_path().with_name("replacement.pdf")
    make_pdf(replacement, [FIRST, LAST] * 2)
    replacement.replace(library.get_path())
    assert list(lint.infer_item_file.linter(art, LintConfig())) == []
    assert "ambiguous" not in capsys.readouterr().out
    assert list(lint.infer_item_file.linter(art, LintConfig(verbose=True))) == []
    assert "ambiguous" in capsys.readouterr().out
    make_pdf(replacement, ["Different scan"])
    replacement.replace(library.get_path())
    assert list(lint.infer_item_file.linter(art, LintConfig())) == []
    assert "could not establish" not in capsys.readouterr().out
    assert list(lint.infer_item_file.linter(art, LintConfig(verbose=True))) == []
    assert "could not establish" in capsys.readouterr().out
    assert art.tags == ()
    library.get_path().unlink()
    assert "Could not compare ItemFile" in str(
        list(lint.infer_item_file.linter(art, LintConfig()))
    )


@pytest.mark.parametrize("field", ["citation_group", "volume", "series", "issue"])
def test_inference_skips_incompatible_candidate(
    library: ItemFile,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    field: str,
) -> None:
    value: object = "different"
    if field == "citation_group":
        value = CitationGroup.virtual(
            name="Other journal", type=ArticleType.JOURNAL, tags=()
        )
    if field == "issue":
        library.issue = "3"
    art = make_article(
        library, name="own.pdf", kind=ArticleKind.electronic, tags=(), **{field: value}
    )
    monkeypatch.setattr(Article, "virtual_origin", property(lambda self: art))
    monkeypatch.setattr(
        Article, "get_matching_item_files", lambda self: iter([library])
    )
    matcher = Mock(
        side_effect=AssertionError("incompatible candidate must not read PDFs")
    )
    monkeypatch.setattr(lint, "matching_ranges", matcher)
    assert list(lint.infer_item_file.linter(art, LintConfig())) == []
    assert capsys.readouterr().out == ""
    assert list(lint.infer_item_file.linter(art, LintConfig(verbose=True))) == []
    assert "mismatch" in capsys.readouterr().out
    matcher.assert_not_called()
    assert art.tags == ()
    # A mismatch on an explicitly linked ItemFile remains a real lint error.
    art.tags = (ArticleTag.ItemFile(library, 2, 3),)  # type: ignore[assignment]
    assert "mismatch" in str(list(lint.check_item_file.linter(art, LintConfig())))


def test_blank_only_not_inferred(tmp_path: Path) -> None:
    article = tmp_path / "blank.pdf"
    item = tmp_path / "volume.pdf"
    make_pdf(article, [""])
    make_pdf(item, [""])
    assert not matching_ranges(article, item, cache_dir=tmp_path / "cache").matches


def test_split_pdf_text_keeps_real_blank_pages() -> None:
    assert split_pdf_text("one\x0c\x0c") == ["one", ""]
    assert split_pdf_text("one\x0ctwo") == ["one", "two"]


def test_virtual_burst_creates_no_pdf(
    library: ItemFile, monkeypatch: pytest.MonkeyPatch
) -> None:
    created: list[Article] = []

    def create(name: str, **kwargs: object) -> Article:
        art = make_article(library, name=name, **kwargs)
        created.append(art)
        return art

    monkeypatch.setattr(Article, "has", lambda name: name == "Existing")
    getter = SimpleNamespace(
        get_one_key=Mock(
            side_effect=["Existing", "New article.pdf", "New article", "c"]
        )
    )
    monkeypatch.setattr(Article, "getter", lambda field: getter)
    monkeypatch.setattr(getinput, "get_line", Mock(side_effect=["0-2", "2-3"]))
    monkeypatch.setattr(Article, "create_nofile_static", create)
    add_data = Mock()
    monkeypatch.setattr(check, "add_data_for_new_file", add_data)
    calls = Mock()
    monkeypatch.setattr(subprocess, "check_call", calls)
    before = set(library.get_path().parent.iterdir())
    library.virtual_burst()
    assert len(created) == 1
    art = created[0]
    assert art.name == "New article" and art.kind is ArticleKind.reference
    assert art.tags == (ArticleTag.ItemFile(library, 2, 3),)
    assert art.citation_group == library.citation_group and art.volume == "1"
    add_data.assert_called_once_with(art)
    calls.assert_called_once_with(["open", str(library.get_path())])
    assert set(library.get_path().parent.iterdir()) == before


def test_regular_burst_records_range(
    library: ItemFile, monkeypatch: pytest.MonkeyPatch
) -> None:
    getter = SimpleNamespace(get_one_key=Mock(side_effect=["New.pdf", "c"]))
    monkeypatch.setattr(Article, "getter", lambda field: getter)
    monkeypatch.setattr(Article, "has", lambda name: False)
    monkeypatch.setattr(getinput, "get_line", lambda **kwargs: "2-3")
    monkeypatch.setattr(subprocess, "check_call", Mock())
    add_file = Mock()
    monkeypatch.setattr(check, "add_new_file", add_file)
    library.burst()
    assert add_file.call_args.kwargs["item_file_tag"] == ArticleTag.ItemFile(
        library, 2, 3
    )
    assert library.get_path().exists()


def test_tag_serialization() -> None:
    tag = ArticleTag.unserialize([36, 123456, 25, 31])
    assert isinstance(tag, ArticleTag.ItemFile)
    assert isinstance(tag.item_file, ItemFile) and tag.item_file.id == 123456
    assert tag.serialize() == [36, 123456, 25, 31]


def test_mdd_kind_preserves_qualifiers(library: ItemFile) -> None:
    from scripts.mdd_names import get_citation_kind
    from taxonomy.db.models import Name

    art = make_article(library)
    art.tags = (*art.tags, ArticleTag.NonOriginal(), ArticleTag.Incomplete())  # type: ignore[assignment]
    name = Name.virtual(original_citation=art)
    assert get_citation_kind(name) == "electronic (non-original) (incomplete)"
    part = make_article(library, kind=ArticleKind.part, parent=art, tags=())
    name.original_citation = part
    assert get_citation_kind(name) == "electronic"
    part.tags = (ArticleTag.PartLocation(art, 1, 2),)  # type: ignore[assignment]
    assert get_citation_kind(name) == "electronic"


def test_mdd_part_availability(
    library: ItemFile, monkeypatch: pytest.MonkeyPatch
) -> None:
    from scripts import mdd_names
    from taxonomy.db.models import Name

    work = make_article(library, type=ArticleType.BOOK, tags=())
    part = make_article(
        library, type=ArticleType.PART, kind=ArticleKind.part, parent=work, tags=()
    )
    name = Name.virtual(original_citation=part)
    first = make_article(library, type=ArticleType.BOOK, parent=work)
    second = make_article(library, type=ArticleType.BOOK, parent=work)
    chapter = make_article(library, type=ArticleType.CHAPTER, parent=work)
    children = [part, first, chapter]
    monkeypatch.setattr(Article, "get_children", lambda self: children)
    assert mdd_names.get_citation_kind(name) == "reference"
    children.append(second)
    assert mdd_names.get_citation_kind(name) == "electronic"
    assert not part.has_pdf()
    part.type = ArticleType.CHAPTER
    assert mdd_names.get_citation_kind(name) == "reference"
    part.type = ArticleType.PART
    second.tags = (*second.tags, ArticleTag.Incomplete())  # type: ignore[assignment]
    assert mdd_names.get_citation_kind(name) == "reference"
    second.tags = ()  # type: ignore[assignment]
    assert mdd_names.get_citation_kind(name) == "reference"
    work.kind = ArticleKind.physical
    assert mdd_names.get_citation_kind(name) == "physical"
    work.kind = ArticleKind.no_copy
    assert mdd_names.get_citation_kind(name) == "no_copy"


def test_explicit_item_matching_is_deduplicated(
    library: ItemFile, monkeypatch: pytest.MonkeyPatch
) -> None:
    art = make_article(library)
    monkeypatch.setattr(
        Article, "_get_url_matching_item_files", lambda self: iter([library, library])
    )
    assert list(art.get_matching_item_files()) == [library]


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        (
            "https://www.biodiversitylibrary.org/page/6311074",
            "https://www.biodiversitylibrary.org/item/29970",
        ),
        (
            "https://www.biodiversitylibrary.org/part/123",
            "https://www.biodiversitylibrary.org/item/29970",
        ),
        (
            "https://www.biodiversitylibrary.org/item/29970",
            "https://www.biodiversitylibrary.org/item/29970",
        ),
        (
            "https://books.google.com/books?id=abc123&pg=PA107",
            "https://books.google.com/books?id=abc123",
        ),
        (
            "https://books.google.com/books?id=abc123",
            "https://books.google.com/books?id=abc123",
        ),
    ],
)
def test_source_id_candidates(
    library: ItemFile, monkeypatch: pytest.MonkeyPatch, url: str, expected: str
) -> None:
    art = make_article(library, url=url, tags=())
    query = Mock()
    query.filter.return_value = [library]
    monkeypatch.setattr(ItemFile, "select_valid", Mock(return_value=query))
    monkeypatch.setattr(bhl, "get_bhl_item_from_url", lambda url: 29970)
    assert list(art.get_matching_item_files()) == [library]
    assert query.filter.call_args.args[0].right == expected


def test_inference_requires_source_id(
    library: ItemFile, monkeypatch: pytest.MonkeyPatch
) -> None:
    art = make_article(library, name="own.pdf", kind=ArticleKind.electronic, tags=())
    monkeypatch.setattr(Article, "virtual_origin", property(lambda self: art))
    matcher = Mock(side_effect=AssertionError("no source ID; must not read PDFs"))
    monkeypatch.setattr(lint, "matching_ranges", matcher)
    assert list(lint.infer_item_file.linter(art, LintConfig())) == []
    matcher.assert_not_called()


def test_unchanged_cache_is_reused(
    library: ItemFile, monkeypatch: pytest.MonkeyPatch
) -> None:
    art = make_article(library)
    before = art.get_all_pdf_pages()
    extract = Mock(side_effect=AssertionError("must reuse cached text"))
    monkeypatch.setattr(subprocess, "check_call", extract)
    assert art.get_all_pdf_pages() == before
    extract.assert_not_called()


def test_stale_search_page_label(library: ItemFile) -> None:
    art = make_article(library, 2, 2)
    assert "reindex needed" in art.get_pdf_page_label(2)


def test_non_pdf_backing(library: ItemFile) -> None:
    library.get_path().write_text("not a PDF")
    art = make_article(library)
    assert "Invalid ItemFile PDF backing" in str(
        list(lint.check_item_file_pdf.linter(art, LintConfig()))
    )


@pytest.mark.skipif(shutil.which("pdftotext") is None, reason="Poppler not installed")
def test_poppler_range_extraction(tmp_path: Path) -> None:
    path = tmp_path / "volume.pdf"
    make_pdf(path, ["Cover", "Selected first", "Selected last", "Other paper"])
    source = PDFSource(path, 2, 3)
    text_path = source.store_text(tmp_path / "article.txt")
    assert (
        [page.strip() for page in split_pdf_text(text_path.read_text())]
        == ["Selected first", "Selected last"]
    )


def test_mdd_reference_export_uses_electronic_kind(
    library: ItemFile, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from scripts import mdd_taxa

    art = make_article(library, article_number=None)
    monkeypatch.setattr(Article, "cite", lambda self, style: "Test citation")
    monkeypatch.setattr(CitationGroup, "get_citable_name", lambda self: "Test journal")
    monkeypatch.setattr(Article, "get", Mock(return_value=art))
    species = SimpleNamespace(
        row={"sciName": "Test species", "taxonomyNotesCitation": "Test citation a#123"}
    )
    monkeypatch.setattr(
        mdd_taxa, "get_mdd_species", lambda input_csv: {"test": species}
    )
    output = mdd_taxa.export_cited_references_csv(tmp_path / "refs.csv")
    with output.open() as file:
        rows = list(csv.DictReader(file))
    assert len(rows) == 1 and rows[0]["kind"] == "electronic"
    assert art.kind is ArticleKind.reference


def test_auxiliary_plate_ranges(library: ItemFile, tmp_path: Path) -> None:
    art = make_article(library, 2, 2)
    art.tags = (*art.tags, ArticleTag.AuxiliaryPageRange(4, 4))  # type: ignore[assignment]
    source = art.get_pdf_source()
    assert source is not None
    source.validate()
    assert source.page_number(2) == 4
    assert source.select(1, 2) == source
    assert art.get_all_pdf_pages() == ["Article first page\n\n", "Other paper\n\n"]
    assert art.get_pdf_page_label(2) == "Page 2 (source PDF page 4)"
    # The auxiliary selection participates in the cache identity.
    art.tags = (ArticleTag.ItemFile(library, 2, 2), ArticleTag.AuxiliaryPageRange(3, 3))  # type: ignore[assignment]
    assert art.get_all_pdf_pages()[-1] == "Article last page\n\n"
    output = tmp_path / "layout.txt"
    source.extract_text(output, layout=True)
    assert split_pdf_text(output.read_text()) == [
        "Article first page\n\n",
        "Other paper\n\n",
    ]


@pytest.mark.parametrize("ranges", [((3, 4),), ((5, 5),), ((0, 1),), ((4, 3),)])
def test_invalid_auxiliary_ranges(
    library: ItemFile, ranges: tuple[tuple[int, int], ...]
) -> None:
    with pytest.raises(ValueError, match="PDF page range"):
        PDFSource(library.get_path(), 2, 3, ranges).validate()


def test_auxiliary_without_primary_is_linted() -> None:
    art = Article.virtual(tags=(ArticleTag.AuxiliaryPageRange(4, 4),))
    assert any(
        "requires a primary ItemFile" in str(issue)
        for issue in lint.check_item_file(art, LintConfig())
    )
