"""PDF lint caching, using only temporary databases, PDFs and fake downloads."""

import json
from collections.abc import Callable, Generator
from contextlib import contextmanager
from dataclasses import replace
from pathlib import Path
from unittest.mock import Mock

import pymupdf
import pytest

from taxonomy import config
from taxonomy.db.models import Article, ItemFile
from taxonomy.db.models.article.pdf import PDFSource
from taxonomy.db.models.article.pdf_matching import _read_index, get_pdf_text_index
from taxonomy.db.models.base import LintConfig, LintResource
from taxonomy.db.models.lint import LintWrapper

from . import pdf_facts, service
from .cache import Cache
from .catalog import Catalog, migrate
from .integration import source
from .pdf_facts import PDFFacts
from .references import (
    DownloadPolicy,
    NotAvailableOffline,
    PDFReference,
    document_download_policy,
)
from .service import Library
from .test_library import FakeArchive, reference
from .test_library import catalog as catalog


@pytest.fixture
def remote(
    catalog: Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> tuple[Library, PDFSource, Mock]:
    # This override is confined to the isolated in-memory catalog fixture.
    monkeypatch.setenv("CLIRM_READONLY", "0")
    monkeypatch.setattr(config, "is_network_available", lambda: True)
    with pymupdf.open() as doc:
        doc.new_page().insert_text((72, 72), "First page")
        doc.new_page().insert_text((72, 72), "Second page")
        data = doc.tobytes()
    ref = catalog.archive_receipt(catalog.register(reference(data)), "v1")
    catalog.save_backup(ref, {"id": "fake backup"})
    archive = FakeArchive()
    archive.data[ref.sha256] = data
    download = Mock(wraps=archive.download)
    monkeypatch.setattr(archive, "download", download)
    library = Library(
        catalog, Cache(tmp_path / "state", min_free_bytes=0), archive=archive
    )

    @contextmanager
    def configured_catalog(*, writable: bool = False) -> Generator[Catalog]:
        yield Catalog(catalog.connection, writable=writable)

    @contextmanager
    def configured_library() -> Generator[Library]:
        yield library

    monkeypatch.setattr(pdf_facts, "configured_catalog", configured_catalog)
    monkeypatch.setattr(service, "configured_library", configured_library)

    def extract(command: list[str]) -> None:
        with pymupdf.open(command[-2]) as doc:
            start = int(command[command.index("-f") + 1])
            end = int(command[command.index("-l") + 1]) if "-l" in command else len(doc)
            Path(command[-1]).write_text(
                "".join(doc[i].get_text() + "\f" for i in range(start - 1, end))
            )

    monkeypatch.setattr("taxonomy.db.models.article.pdf.subprocess.check_call", extract)
    return library, source(PDFReference(ref)), download


def run_lint(action: Callable[[], object], *, online: bool = True) -> list[str]:
    def check(_obj: Article, _cfg: LintConfig) -> list[str]:
        action()
        return []

    wrapper = LintWrapper(
        check,
        disabled=False,
        label="pdf",
        lint=Mock(get_ignored_lints=Mock(return_value=())),
    )
    return list(
        map(
            str,
            wrapper(
                Article.virtual(name="test.pdf"),
                LintConfig(
                    autofix=False,
                    interactive=False,
                    available_resources=(
                        frozenset({LintResource.NETWORK}) if online else frozenset()
                    ),
                ),
            ),
        )
    )


def test_lint_downloads_once_then_reuses_facts_and_text(
    remote: tuple[Library, PDFSource, Mock],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    library, pdf, download = remote
    target = tmp_path / "text" / "article.txt"
    target.parent.mkdir()
    item = ItemFile.virtual(filename="volume.pdf", tags=())
    monkeypatch.setattr(ItemFile, "get_pdf_source", lambda self: pdf)

    def inspect() -> None:
        pdf.validate()
        assert "Second page" in pdf.read_text(target)
        assert item.detect_url_suggestion() is None  # Persist a negative link result.
        assert len(get_pdf_text_index(pdf, tmp_path / "index").pages) == 2

    assert run_lint(inspect) == []
    assert download.call_count == 1
    assert isinstance(pdf.reference, PDFReference)
    sha = pdf.reference.file.sha256
    assert library.catalog.pdf_facts(sha) == json.dumps(
        {
            "version": pdf_facts.VERSION,
            "readable": True,
            "page_count": 2,
            "first_page_link": None,
        }
    )
    assert library.cache.prune(target=0) == [sha]
    _read_index.cache_clear()  # Simulate a new process, including disk-only index reuse.
    download.side_effect = AssertionError("must not download again")
    monkeypatch.setattr(
        "taxonomy.db.models.article.pdf.inspect_pdf",
        Mock(side_effect=AssertionError("must not inspect again")),
    )
    assert run_lint(inspect, online=False) == []
    # Range validation shares the whole-file facts but still validates each selection.
    pdf.select(2, 2).validate()
    with pytest.raises(ValueError, match="exceeds 2 pages"):
        replace(pdf, end_page=3).validate()
    assert download.call_count == 1


@pytest.mark.parametrize("online", [False, True])
def test_lint_policy_is_scoped_and_resets_on_failure(
    remote: tuple[Library, PDFSource, Mock], *, online: bool
) -> None:
    _, pdf, download = remote
    with pytest.raises(NotAvailableOffline):
        pdf.facts()  # Ordinary reads do not implicitly download.

    def action() -> None:
        pdf.validate()
        raise ValueError("after download")

    messages = run_lint(action, online=online)
    assert len(messages) == 1
    assert ("after download" if online else "not available locally") in messages[0]
    assert download.call_count == int(online)
    assert document_download_policy.get() is DownloadPolicy.LOCAL_ONLY


def test_global_offline_overrides_lint_permission(
    remote: tuple[Library, PDFSource, Mock], monkeypatch: pytest.MonkeyPatch
) -> None:
    _, pdf, download = remote
    monkeypatch.setattr(config, "is_network_available", lambda: False)
    assert "not available locally" in run_lint(pdf.validate)[0]
    download.assert_not_called()


def test_readonly_lint_computes_without_catalog_writes(
    remote: tuple[Library, PDFSource, Mock], monkeypatch: pytest.MonkeyPatch
) -> None:
    library, pdf, download = remote
    before = library.catalog.connection.total_changes
    monkeypatch.setenv("CLIRM_READONLY", "1")
    assert run_lint(pdf.validate) == []
    assert library.catalog.connection.total_changes == before
    assert isinstance(pdf.reference, PDFReference)
    assert library.catalog.pdf_facts(pdf.reference.file.sha256) is None
    assert download.call_count == 1


@pytest.mark.parametrize(
    "raw",
    [
        "{}",
        "{",
        '{"version":0,"readable":true,"page_count":99,"first_page_link":null}',
        '{"version":1,"readable":true,"page_count":2}',
    ],
)
def test_stale_or_incomplete_facts_recomputed(
    remote: tuple[Library, PDFSource, Mock], raw: str
) -> None:
    library, pdf, download = remote
    assert isinstance(pdf.reference, PDFReference)
    library.catalog.save_pdf_facts(pdf.reference.file.sha256, raw)
    assert run_lint(pdf.validate) == []
    assert PDFFacts.load(pdf.reference.file.sha256) == PDFFacts(
        readable=True, page_count=2, first_page_link=None
    )
    assert download.call_count == 1


def test_new_file_hash_does_not_reuse_old_facts_or_text(
    remote: tuple[Library, PDFSource, Mock], tmp_path: Path
) -> None:
    library, pdf, download = remote
    text = tmp_path / "text.txt"
    assert run_lint(lambda: pdf.read_text(text)) == []
    with pymupdf.open() as doc:
        doc.new_page().insert_text((72, 72), "Replacement")
        data = doc.tobytes()
    ref = library.catalog.archive_receipt(
        library.catalog.register(reference(data)), "v2"
    )
    assert isinstance(library.archive, FakeArchive)
    library.archive.data[ref.sha256] = data
    replacement = source(PDFReference(ref))
    assert run_lint(lambda: replacement.read_text(text)) == []
    assert replacement.read_text(text) == "Replacement\n\f"
    assert pdf.read_text(text) == "First page\n\fSecond page\n\f"
    assert download.call_count == 2


def test_old_schema_remains_readable_until_explicit_migration(
    remote: tuple[Library, PDFSource, Mock],
) -> None:
    library, pdf, _ = remote
    db = library.catalog.connection
    db.execute("ALTER TABLE library_file DROP COLUMN pdf_facts")
    assert run_lint(pdf.validate) == []
    assert not library.catalog.has_pdf_facts()
    identity = library.catalog.settings["catalog_uuid"]
    migrate(db, bucket="test-bucket", region="test-region")
    assert library.catalog.settings["catalog_uuid"] == identity
    assert run_lint(pdf.validate) == []
    assert isinstance(pdf.reference, PDFReference)
    assert PDFFacts.load(pdf.reference.file.sha256) == PDFFacts(
        readable=True, page_count=2, first_page_link=None
    )


def test_failed_download_does_not_cache_a_negative_fact(
    remote: tuple[Library, PDFSource, Mock],
) -> None:
    library, pdf, download = remote
    download.side_effect = OSError("temporary failure")
    assert "temporary failure" in run_lint(pdf.validate)[0]
    assert isinstance(pdf.reference, PDFReference)
    assert library.catalog.pdf_facts(pdf.reference.file.sha256) is None
    download.side_effect = None
    assert run_lint(pdf.validate) == []
    assert download.call_count == 2


@pytest.mark.parametrize("kind", ["link", "hathi", "multiple", "encrypted", "invalid"])
def test_inspected_facts_persist_including_negative_results(
    remote: tuple[Library, PDFSource, Mock], kind: str
) -> None:
    library, _, download = remote
    link = "https://hdl.handle.net/2027/example"
    with pymupdf.open() as doc:
        page = doc.new_page()
        if kind in ("link", "multiple"):
            page.insert_link(
                {
                    "kind": pymupdf.LINK_URI,
                    "from": pymupdf.Rect(10, 10, 50, 30),
                    "uri": link,
                }
            )
        if kind == "multiple":
            page.insert_link(
                {
                    "kind": pymupdf.LINK_URI,
                    "from": pymupdf.Rect(10, 40, 50, 60),
                    "uri": "https://example.org",
                }
            )
        if kind == "hathi":
            page.insert_text((72, 72), f"HathiTrust\nFind this Book Online: {link}")
        data = (
            doc.tobytes(
                encryption=pymupdf.PDF_ENCRYPT_AES_256,
                user_pw="secret",
                owner_pw="owner",
            )
            if kind == "encrypted"
            else doc.tobytes()
        )
    if kind == "invalid":
        data = b"not a PDF"
    ref = library.catalog.archive_receipt(
        library.catalog.register(reference(data)), "v1"
    )
    library.catalog.save_backup(ref, {"id": "fake backup"})
    assert isinstance(library.archive, FakeArchive)
    library.archive.data[ref.sha256] = data
    pdf = source(PDFReference(ref))
    expected = PDFFacts(
        kind not in ("encrypted", "invalid"),
        0 if kind in ("encrypted", "invalid") else 1,
        link if kind in ("link", "hathi") else None,
    )

    def inspect() -> None:
        assert pdf.facts() == expected

    assert run_lint(inspect) == []
    library.cache.prune(target=0)
    assert pdf.facts() == expected
    if not expected.readable:
        with pytest.raises(ValueError, match="Not a readable PDF"):
            pdf.validate()
    assert download.call_count == 1


def test_article_lsid_and_item_file_linters_reuse_evicted_pdf(
    remote: tuple[Library, PDFSource, Mock],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from types import SimpleNamespace

    from taxonomy.db.models import item_file
    from taxonomy.db.models.article import article, lint

    library, pdf, download = remote
    monkeypatch.setattr(Article, "get_pdf_source", lambda self: pdf)
    monkeypatch.setattr(Article, "get_new_names", lambda self: [])
    monkeypatch.setattr(ItemFile, "get_pdf_source", lambda self: pdf)
    monkeypatch.setattr(
        article, "_options", SimpleNamespace(pdf_text_path=tmp_path / "text")
    )
    origin = Article.virtual(name="paper.pdf", year="2026", title="Paper", tags=())
    art = Article.virtual(name="paper.pdf", year="2026", title="Paper", tags=())
    art._clirm_virtual_origin = origin
    original_item = ItemFile.virtual(filename="volume.pdf", url=None, tags=())
    item = ItemFile.virtual(filename="volume.pdf", url=None, tags=())
    item._clirm_virtual_origin = original_item
    cfg = LintConfig(
        autofix=False,
        interactive=False,
        available_resources=frozenset({LintResource.SLOW, LintResource.NETWORK}),
    )
    assert list(lint.infer_lsid_from_names(art, cfg)) == []
    assert download.call_count == 1
    assert isinstance(pdf.reference, PDFReference)
    assert library.cache.prune(target=0) == [pdf.reference.file.sha256]
    monkeypatch.setenv("CLIRM_READONLY", "1")
    assert list(lint.infer_lsid_from_names(art, cfg)) == []
    assert list(item_file.lint_detect_url(item, cfg)) == []
    assert download.call_count == 1


def test_matching_index_populates_shared_facts(
    remote: tuple[Library, PDFSource, Mock], tmp_path: Path
) -> None:
    library, pdf, download = remote
    assert run_lint(lambda: get_pdf_text_index(pdf, tmp_path / "index")) == []
    assert isinstance(pdf.reference, PDFReference)
    assert library.cache.prune(target=0) == [pdf.reference.file.sha256]
    pdf.select(2, 2).validate()
    assert pdf.facts().first_page_link is None
    assert download.call_count == 1


@pytest.mark.parametrize(
    ("end_page", "aux_end"), [(2, None), (3, None), (1, 2), (1, 3)]
)
def test_virtual_article_validates_cached_item_ranges_offline(
    remote: tuple[Library, PDFSource, Mock],
    monkeypatch: pytest.MonkeyPatch,
    end_page: int,
    aux_end: int | None,
) -> None:
    from taxonomy.db.models.article import ArticleTag, lint

    library, pdf, download = remote
    assert run_lint(pdf.validate) == []
    assert isinstance(pdf.reference, PDFReference)
    assert library.cache.prune(target=0) == [pdf.reference.file.sha256]
    monkeypatch.setattr(ItemFile, "get_pdf_source", lambda self: pdf)
    item = ItemFile.virtual(filename="volume.pdf", tags=())
    tags = [ArticleTag.ItemFile(item, 1, end_page)]
    if aux_end is not None:
        tags.append(ArticleTag.AuxiliaryPageRange(2, aux_end))
    article = Article.virtual(name="part", tags=tuple(tags))
    cfg = LintConfig(
        autofix=False,
        interactive=False,
        available_resources=frozenset({LintResource.SLOW}),
    )
    messages = list(map(str, lint.check_item_file_pdf(article, cfg)))
    if max(end_page, aux_end or 0) <= 2:
        assert messages == []
    else:
        assert len(messages) == 1 and "exceeds 2 pages" in messages[0]
    assert download.call_count == 1


@pytest.mark.parametrize("matching", [False, True])
@pytest.mark.parametrize("warm", [False, True])
def test_extraction_keeps_one_lease_and_one_hash_check(
    remote: tuple[Library, PDFSource, Mock],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    matching: bool,
    warm: bool,
) -> None:
    from . import cache
    from .references import CapacityError
    from .references import verify as verify_file

    library, pdf, download = remote
    assert isinstance(pdf.reference, PDFReference)
    ref = pdf.reference.file
    if warm:
        with library.local_file(ref, policy=DownloadPolicy.ALLOW):
            pass
    verify = Mock(wraps=verify_file)
    monkeypatch.setattr(cache, "verify", verify)
    original_save = PDFFacts.save
    saves = []

    def save_and_try_pruning(facts: PDFFacts, sha: str) -> None:
        original_save(facts, sha)
        saves.append(sha)
        # Pruning at this boundary previously deleted the PDF before extraction.
        with pytest.raises(CapacityError):
            library.cache.prune(target=0)
        assert library.cache.path(ref).exists()

    monkeypatch.setattr(PDFFacts, "save", save_and_try_pruning)
    if matching:
        assert run_lint(lambda: get_pdf_text_index(pdf, tmp_path / "index")) == []
    else:
        assert run_lint(lambda: pdf.read_text(tmp_path / "text.txt")) == []
        assert "Second page" in pdf.read_text(tmp_path / "text.txt")
    assert saves == [ref.sha256]
    assert download.call_count == 1
    assert verify.call_count == 1
    assert library.cache.prune(target=0) == [ref.sha256]


@pytest.mark.parametrize("cached_link", [None, "https://hdl.handle.net/2027/example"])
@pytest.mark.parametrize("network_limit", ["lint", "global"])
def test_item_url_lint_reuses_facts_offline_without_bhl(
    remote: tuple[Library, PDFSource, Mock],
    monkeypatch: pytest.MonkeyPatch,
    cached_link: str | None,
    network_limit: str,
) -> None:
    from taxonomy.apis import bhl as bhl_api
    from taxonomy.db.models import item_file

    _, pdf, download = remote
    assert isinstance(pdf.reference, PDFReference)
    PDFFacts(readable=True, page_count=2, first_page_link=cached_link).save(
        pdf.reference.file.sha256
    )
    monkeypatch.setattr(ItemFile, "get_pdf_source", lambda self: pdf)
    bhl = Mock(side_effect=AssertionError("Offline lint must not query BHL"))
    monkeypatch.setattr(bhl_api, "get_item_metadata", bhl)
    monkeypatch.setattr(
        item_file, "is_network_available", lambda: network_limit != "global"
    )
    item = ItemFile.virtual(filename="123.pdf", url=None, tags=())
    item._clirm_virtual_origin = ItemFile.virtual(filename="123.pdf")
    cfg = LintConfig(
        autofix=False,
        interactive=False,
        available_resources=(
            frozenset()
            if network_limit == "lint"
            else frozenset({LintResource.NETWORK})
        ),
    )
    messages = list(map(str, item_file.lint_detect_url(item, cfg)))
    if cached_link is None:
        assert messages == []
    else:
        assert len(messages) == 1 and cached_link in messages[0]
    assert item.url is None
    bhl.assert_not_called()
    download.assert_not_called()


def test_item_url_lint_keeps_online_bhl_fallback(
    remote: tuple[Library, PDFSource, Mock], monkeypatch: pytest.MonkeyPatch
) -> None:
    from taxonomy.apis import bhl as bhl_api
    from taxonomy.db.models import item_file

    _, pdf, download = remote
    assert isinstance(pdf.reference, PDFReference)
    PDFFacts(readable=True, page_count=2, first_page_link=None).save(
        pdf.reference.file.sha256
    )
    monkeypatch.setattr(ItemFile, "get_pdf_source", lambda self: pdf)
    bhl = Mock(return_value={"ItemID": 123})
    monkeypatch.setattr(bhl_api, "get_item_metadata", bhl)
    item = ItemFile.virtual(filename="123.pdf", url=None, tags=())
    item._clirm_virtual_origin = ItemFile.virtual(filename="123.pdf")
    cfg = LintConfig(
        autofix=False,
        interactive=False,
        available_resources=frozenset({LintResource.NETWORK}),
    )
    messages = list(map(str, item_file.lint_detect_url(item, cfg)))
    assert (
        len(messages) == 1
        and "https://www.biodiversitylibrary.org/item/123" in messages[0]
    )
    bhl.assert_called_once_with(123)
    download.assert_not_called()
    assert item.url is None
