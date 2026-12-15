import hashlib
import sqlite3
from contextlib import closing
from pathlib import Path
from typing import Any, Never
from unittest.mock import Mock

import pymupdf
import pytest

from taxonomy import config
from taxonomy.applicator import staged_file as recommendations
from taxonomy.config import Options
from taxonomy.db.constants import ArticleKind, ArticleType
from taxonomy.db.models import Article
from taxonomy.library.catalog import migrate
from taxonomy.library.integration import primary
from taxonomy.library.references import FileRef, digest


def _row(content: bytes) -> dict[str, Any]:
    return {
        "schema_version": 1,
        "action": "move_to_not_cataloged",
        "confidence": "high",
        "reason": "The useful extract has already been cataloged.",
        "evidence": [{"kind": "duplicate_check", "text": "Exact bytes checked."}],
        "file": {
            "source_root": "downloads",
            "source_path": "source.pdf",
            "sha256": hashlib.sha256(content).hexdigest(),
            "size": len(content),
        },
    }


def _options(tmp_path: Path) -> Options:
    new_path = tmp_path / "new"
    downloads_path = tmp_path / "downloads"
    new_path.mkdir()
    downloads_path.mkdir()
    return Options(new_path=new_path, downloads_path=downloads_path)


def test_moves_download_to_not_cataloged(tmp_path: Path) -> None:
    content = b"%PDF-1.4\nsource\n"
    options = _options(tmp_path)
    source = options.downloads_path / "source.pdf"
    source.write_bytes(content)
    plan = recommendations.build_plan(
        (recommendations.parse_recommendation(_row(content), 1),), options=options
    )

    recommendations.execute_plan(plan, apply=True)

    assert not source.exists()
    assert (
        options.new_path / "Not to be cataloged" / "source.pdf"
    ).read_bytes() == content


def test_exact_completed_move_cleans_duplicate_source(tmp_path: Path) -> None:
    content = b"%PDF-1.4\nsource\n"
    options = _options(tmp_path)
    source = options.downloads_path / "source.pdf"
    source.write_bytes(content)
    destination = options.new_path / "Not to be cataloged" / "source.pdf"
    destination.parent.mkdir()
    destination.write_bytes(content)
    plan = recommendations.build_plan(
        (recommendations.parse_recommendation(_row(content), 1),), options=options
    )

    recommendations.execute_plan(plan, apply=True)

    assert plan.actions[0].already_applied
    assert not source.exists()
    assert destination.read_bytes() == content


def test_conflicting_destination_is_rejected(tmp_path: Path) -> None:
    content = b"%PDF-1.4\nsource\n"
    options = _options(tmp_path)
    (options.downloads_path / "source.pdf").write_bytes(content)
    destination = options.new_path / "Not to be cataloged" / "source.pdf"
    destination.parent.mkdir()
    destination.write_bytes(b"different")

    with pytest.raises(recommendations.RecommendationError, match="size changed"):
        recommendations.build_plan(
            (recommendations.parse_recommendation(_row(content), 1),), options=options
        )


def test_dry_run_does_not_move(tmp_path: Path) -> None:
    content = b"%PDF-1.4\nsource\n"
    options = _options(tmp_path)
    source = options.downloads_path / "source.pdf"
    source.write_bytes(content)
    plan = recommendations.build_plan(
        (recommendations.parse_recommendation(_row(content), 1),), options=options
    )

    recommendations.execute_plan(plan, apply=False)

    assert source.exists()
    assert not (options.new_path / "Not to be cataloged" / "source.pdf").exists()


def _replacement(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> tuple[Options, Article, bytes, bytes, dict[str, Any]]:
    options = _options(tmp_path)._replace(library_path=tmp_path / "library")
    options.library_path.mkdir()
    old, new = b"%PDF-1.4\nincomplete\n", b"%PDF-1.4\ncomplete replacement\n"
    article = Article.virtual(name="Source.pdf", path=None, kind=ArticleKind.electronic)
    current = [FileRef(hashlib.sha256(old).hexdigest(), len(old))]
    monkeypatch.setattr(recommendations, "primary", lambda _: current[0])

    def promote(path: Path, *, reason: str, **kwargs: Any) -> None:
        current[0] = FileRef(*digest(path))

    monkeypatch.setattr(article, "promote_file", Mock(side_effect=promote))
    (options.downloads_path / "source.pdf").write_bytes(new)
    row = _row(new)
    row.update(
        action="replace_article_file",
        article={"id": 1, "name": article.name, "path": None},
        old_file={"sha256": hashlib.sha256(old).hexdigest(), "size": len(old)},
    )
    return options, article, old, new, row


@pytest.mark.parametrize("kind", [ArticleKind.reference, ArticleKind.no_copy])
def test_attach_article_file_with_interrupted_index(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, kind: ArticleKind
) -> None:
    options = _options(tmp_path)._replace(
        db_filename=tmp_path / "test.db",
        library_state_path=tmp_path / "library",
        launcher_path=tmp_path / "launchers",
        pdf_text_path=tmp_path / "text",
        library_bucket="test",
        library_region="test",
        library_min_free_bytes=0,
    )
    monkeypatch.setattr(config, "get_options", lambda: options)
    monkeypatch.setenv("CLIRM_READONLY", "0")
    with closing(sqlite3.connect(options.db_filename)) as connection:
        Article.clirm.conn.backup(connection)
        migrate(connection, bucket="test", region="test")
        monkeypatch.setattr(Article.clirm, "_conn", connection)
        monkeypatch.setattr(Article.clirm, "_read_only_from_environment", False)
        monkeypatch.setattr(Article.clirm, "_query_only_restore", None)
        name = "Kansas Saw Rock (Hibbard 1953)"
        article = Article.make(name, kind=kind, type=ArticleType.JOURNAL)
        Article.make("Neighbour.pdf", kind=ArticleKind.electronic, path="Kansas")
        source = options.downloads_path / "source.pdf"
        with pymupdf.open() as pdf:
            pdf.new_page().insert_text((36, 36), "Verified first page")
            pdf.save(source)
        original = source.read_bytes()
        row: dict[str, Any] = _row(original) | {
            "action": "attach_article_file",
            "article": {"id": article.id, "name": article.name, "path": None},
            "destination_folder": "Kansas",
        }
        if kind is ArticleKind.no_copy:
            with pytest.raises(
                recommendations.RecommendationError, match="Article placement"
            ):
                recommendations.build_plan(
                    (recommendations.parse_recommendation(row, 1),), options=options
                )
            row["article"]["kind"] = kind.name
        with pytest.raises(
            recommendations.RecommendationError, match="valid catalog folder"
        ):
            recommendations.parse_recommendation(
                row | {"destination_folder": "../Kansas"}, 1
            )
        recommendation = recommendations.parse_recommendation(row, 1)
        plan = recommendations.build_plan((recommendation,), options=options)
        recommendations.execute_plan(plan, apply=False)
        assert article.get_pdf_reference() is None
        assert not options.launcher_path.exists()
        source.write_bytes(b"stale")
        with pytest.raises(recommendations.RecommendationError, match="size changed"):
            recommendations.execute_plan(plan, apply=True)
        assert article.get_pdf_reference() is None

        source.write_bytes(original)
        with pytest.raises(RuntimeError, match="index unavailable"):
            recommendations.execute_plan(
                plan,
                apply=True,
                refresh_article=Mock(side_effect=RuntimeError("index unavailable")),
            )
        article.load()
        assert (article.kind, article.name, article.path) == (
            ArticleKind.electronic,
            f"{name}.pdf",
            "Kansas",
        )
        assert primary(article) is not None
        alias = Article.maybe_get(name)
        assert (
            alias is not None
            and alias.kind is ArticleKind.redirect
            and alias.parent == article
        )
        assert (options.launcher_path / "Kansas" / f"{name}.pdf.taxonomy").is_file()
        assert source.read_bytes() == original
        source.unlink()
        retry = recommendations.build_plan((recommendation,), options=options)
        assert retry.actions[0].already_applied
        refresh = Mock()
        recommendations.execute_plan(retry, apply=True, refresh_article=refresh)
        refresh.assert_called_once_with(article)
        assert connection.execute(
            "SELECT COUNT(*) FROM library_history WHERE owner_id=?", (article.id,)
        ).fetchone() == (1,)


def test_replace_article_preserves_old_and_retries(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    options, article, _old, new, row = _replacement(tmp_path, monkeypatch)
    recommendation = recommendations.parse_recommendation(row, 1)
    plan = recommendations.build_plan(
        (recommendation,), options=options, get_article=lambda _: article
    )
    action = plan.actions[0]
    recommendations.execute_plan(plan, apply=False)
    assert isinstance(article.promote_file, Mock)
    article.promote_file.assert_not_called()
    assert action.source_path.read_bytes() == new

    def fail_index(_article: Article) -> Never:
        raise RuntimeError("index unavailable")

    with pytest.raises(RuntimeError, match="index unavailable"):
        recommendations.execute_plan(plan, apply=True, refresh_article=fail_index)
    assert article.promote_file.call_count == 1
    assert action.source_path.exists()
    retried = recommendations.build_plan(
        (recommendation,), options=options, get_article=lambda _: article
    )
    assert retried.actions[0].already_applied
    refreshed: list[Article] = []
    recommendations.execute_plan(retried, apply=True, refresh_article=refreshed.append)
    assert refreshed == [article]
    assert action.source_path.exists()
    completed = recommendations.build_plan(
        (recommendation,), options=options, get_article=lambda _: article
    )
    recommendations.execute_plan(completed, apply=True, refresh_article=lambda _: None)
    assert article.promote_file.call_count == 1


@pytest.mark.parametrize(
    "failure",
    [
        "old_bytes",
        "new_bytes",
        "name",
        "path",
        "kind",
        "missing_association",
        "symlink",
        "missing_source",
    ],
)
def test_replace_article_rejects_stale_state(
    tmp_path: Path, failure: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    from taxonomy.db.constants import ArticleKind

    options, article, _old, _new, row = _replacement(tmp_path, monkeypatch)
    recommendation = recommendations.parse_recommendation(row, 1)
    if failure == "old_bytes":
        monkeypatch.setattr(recommendations, "primary", lambda _: FileRef("a" * 64, 5))
    elif failure == "new_bytes":
        (options.downloads_path / "source.pdf").write_bytes(b"changed")
    elif failure == "name":
        article.name = "Other.pdf"
    elif failure == "path":
        article.path = "Elsewhere"
    elif failure == "kind":
        article.kind = ArticleKind.no_copy
    elif failure == "missing_association":
        monkeypatch.setattr(recommendations, "primary", lambda _: None)
    elif failure == "symlink":
        source = options.downloads_path / "source.pdf"
        moved = options.downloads_path / "real.pdf"
        source.rename(moved)
        source.symlink_to(moved)
    elif failure == "missing_source":
        (options.downloads_path / "source.pdf").unlink()
    with pytest.raises(recommendations.RecommendationError):
        recommendations.build_plan(
            (recommendation,), options=options, get_article=lambda _: article
        )


def test_replace_article_rechecks_bytes_after_planning(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    options, article, _old, _new, row = _replacement(tmp_path, monkeypatch)
    plan = recommendations.build_plan(
        (recommendations.parse_recommendation(row, 1),),
        options=options,
        get_article=lambda _: article,
    )
    monkeypatch.setattr(recommendations, "primary", lambda _: FileRef("a" * 64, 5))
    with pytest.raises(recommendations.RecommendationError):
        recommendations.execute_plan(plan, apply=True, refresh_article=lambda _: None)
    assert isinstance(article.promote_file, Mock)
    article.promote_file.assert_not_called()
    assert plan.actions[0].source_path.exists()


def test_replacement_duplicate_destination_and_parser_guards(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    options, article, _old, new, row = _replacement(tmp_path, monkeypatch)
    rec = recommendations.parse_recommendation(row, 1)
    with pytest.raises(
        recommendations.RecommendationError, match="duplicate replacement"
    ):
        recommendations.build_plan(
            (rec, rec), options=options, get_article=lambda _: article
        )
    row["file"]["destination_name"] = "different.pdf"
    with pytest.raises(
        recommendations.RecommendationError, match="destination comes from"
    ):
        recommendations.parse_recommendation(row, 1)
    del row["file"]["destination_name"]
    row["old_file"] = {"sha256": hashlib.sha256(new).hexdigest(), "size": len(new)}
    with pytest.raises(recommendations.RecommendationError, match="must differ"):
        recommendations.parse_recommendation(row, 1)
