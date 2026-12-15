"""Bulk retirement tests: all files/providers/catalogs are isolated fakes."""

import errno
from collections.abc import Generator
from pathlib import Path
from typing import Any
from unittest.mock import Mock

import pytest

from taxonomy import config

from . import retirement
from .cache import Cache
from .catalog import Catalog
from .io import write_json
from .migration import apply_manifest
from .references import CapacityError, ConflictError, FileRef, IntegrityError
from .retention import contributions
from .retirement import apply_retirement, plan_retirement, validate_plan
from .service import Library
from .test_full_migration import manifest_for
from .test_library import FakeArchive, FakeBackup, reference
from .test_library import catalog as catalog


@pytest.fixture
def prepared(catalog: Catalog, tmp_path: Path) -> tuple[Library, dict[str, Any], Path]:
    manifest = manifest_for(catalog, tmp_path, 4)
    catalog.connection.executescript("""
        ALTER TABLE article ADD COLUMN parent_id INTEGER;
        ALTER TABLE article ADD COLUMN tags TEXT;
        CREATE TABLE name(id INTEGER PRIMARY KEY, original_citation_id INTEGER);
        INSERT INTO name VALUES (1,1),(2,1),(3,1),(4,2);
    """)
    library = Library(
        catalog,
        Cache(tmp_path / "state", max_bytes=20, min_free_bytes=0),
        archive=FakeArchive(),
        backup=FakeBackup(),
    )
    launchers = tmp_path / "launchers"
    apply_manifest(
        library,
        manifest,
        launchers,
        full=True,
        upload=True,
        freeze_ranges=lambda _: None,
    )
    return library, manifest, launchers


def test_scoring_uses_stored_fields_and_recursive_rollups(catalog: Catalog) -> None:
    db = catalog.connection
    db.executescript("""
        ALTER TABLE article ADD COLUMN parent_id INTEGER;
        ALTER TABLE article ADD COLUMN tags TEXT;
        INSERT INTO article(id,name,parent_id,tags) VALUES
          (2,'child',1,'[[36,1,1,2]]'),(3,'grandchild',2,'[[36,1,3,4]]');
        CREATE TABLE name(id INTEGER PRIMARY KEY, original_citation_id INTEGER);
        INSERT INTO name VALUES (1,3);
    """)
    scores = contributions(
        db, {"A": {3: {"location_details": [1], "ordered_new_names": [1]}}}
    )
    # One direct citation + one stored LocationDetail = 2, without recomputing.
    assert sum(scores["article", 3].values()) == 2
    # Direct child backlinks count too, then descendant scores roll up.
    assert sum(scores["article", 2].values()) == 3
    assert sum(scores["article", 1].values()) == 4
    # Contained child and grandchild share their descendant contribution once.
    assert sum(scores["item_file", 1].values()) == 3
    db.execute("UPDATE article SET parent_id=3 WHERE id=1")
    with pytest.raises(ConflictError, match="cycle"):
        contributions(db, {})


def test_preview_scores_and_does_not_touch_state(
    prepared: tuple[Library, dict[str, Any], Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    library, manifest, launchers = prepared
    before = {p: p.read_bytes() for p in library.cache.root.rglob("*") if p.is_file()}
    monkeypatch.setattr(
        library.writer(), "stat", Mock(side_effect=AssertionError("network"))
    )
    monkeypatch.setattr(
        library.backup(), "stat", Mock(side_effect=AssertionError("network"))
    )
    plan = plan_retirement(library, manifest, launchers, derived={})
    validate_plan(library, plan, launchers)
    assert [(row["score"], row["keep"]) for row in plan["files"]][:2] == [
        (3, True),
        (1, True),
    ]
    assert (
        sum(row["reference"]["size_bytes"] for row in plan["files"] if row["keep"])
        <= 20
    )
    assert before == {
        p: p.read_bytes() for p in library.cache.root.rglob("*") if p.is_file()
    }
    assert all(Path(row["source"]).exists() for row in manifest["files"])


def test_apply_moves_selected_without_catalog_writes_or_pdf_network(
    prepared: tuple[Library, dict[str, Any], Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    library, manifest, launchers = prepared
    plan = plan_retirement(library, manifest, launchers, derived={})
    before = list(library.catalog.connection.iterdump())
    inodes = {
        row["sha256"]: Path(row["source"]).stat().st_ino for row in manifest["files"]
    }
    archive_stat = Mock(wraps=library.writer().stat)
    backup_stat = Mock(wraps=library.backup().stat)
    monkeypatch.setattr(library.writer(), "stat", archive_stat)
    monkeypatch.setattr(library.backup(), "stat", backup_stat)
    monkeypatch.setattr(
        library.writer(), "upload", Mock(side_effect=AssertionError("upload"))
    )
    monkeypatch.setattr(
        library.backup(), "upload", Mock(side_effect=AssertionError("upload"))
    )
    library.catalog.connection.execute("PRAGMA query_only=ON")
    apply_retirement(library, plan, launchers)
    assert all(not Path(row["source"]).exists() for row in manifest["files"])
    for row in plan["files"]:
        ref = FileRef(**row["reference"])
        target = library.cache.path(ref)
        assert target.exists() == row["keep"]
        if row["keep"]:
            assert target.stat().st_ino == inodes[ref.sha256]
    assert before == list(library.catalog.connection.iterdump())
    assert archive_stat.call_count == backup_stat.call_count == 0
    apply_retirement(library, plan, launchers)
    assert archive_stat.call_count == backup_stat.call_count == 0


@pytest.mark.parametrize("mode", ["move", "delete"])
def test_resume_after_filesystem_change_before_commit(
    prepared: tuple[Library, dict[str, Any], Path],
    monkeypatch: pytest.MonkeyPatch,
    mode: str,
) -> None:
    library, manifest, launchers = prepared
    plan = plan_retirement(
        library, manifest, launchers, derived={}, max_bytes=20 if mode == "move" else 0
    )
    real_write = write_json
    failed = False

    def write(path: Path, data: Any) -> None:
        nonlocal failed
        if data == {"state": "complete"} and not failed:
            # For move test, wait until a retained file has actually moved.
            if mode == "delete" or any(
                library.cache.path(FileRef(**row["reference"])).exists()
                for row in plan["files"]
                if row["keep"]
            ):
                failed = True
                raise RuntimeError("interrupted after filesystem mutation")
        real_write(path, data)

    with monkeypatch.context() as patch:
        patch.setattr(retirement, "write_json", write)
        with pytest.raises(RuntimeError, match="interrupted"):
            apply_retirement(library, plan, launchers)
    apply_retirement(library, plan, launchers)
    assert all(not Path(row["source"]).exists() for row in manifest["files"])
    assert all(
        library.cache.path(FileRef(**row["reference"])).exists() == row["keep"]
        for row in plan["files"]
    )


@pytest.mark.parametrize(
    "change",
    [
        "source",
        "missing",
        "owner",
        "backup",
        "association",
        "migration_pending",
        "edit",
    ],
)
def test_changed_state_blocks_before_mutation(
    prepared: tuple[Library, dict[str, Any], Path], change: str
) -> None:
    library, manifest, launchers = prepared
    plan = plan_retirement(library, manifest, launchers, derived={}, max_bytes=0)
    source = Path(manifest["files"][0]["source"])
    ref = library.catalog.primary("article", 1)
    assert ref is not None
    if change == "source":
        source.write_bytes(b"changed")
    elif change == "missing":
        source.unlink()
    elif change == "owner":
        library.catalog.connection.execute(
            "UPDATE article SET name='new.pdf' WHERE id=1"
        )
    elif change == "backup":
        library.catalog.connection.execute(
            "DELETE FROM library_backup WHERE file_id=?", (ref.file_id,)
        )
    elif change == "association":
        library.catalog.connection.execute(
            "DELETE FROM library_association WHERE file_id=?", (ref.file_id,)
        )
    elif change == "migration_pending":
        library.journal(ref, migration_pending=True)
    else:
        write_json(
            library.operations.pending / "edit.json",
            {"kind": "edit", "state": "pending", "source_file": ref.file_id},
        )
    with pytest.raises((ConflictError, IntegrityError)):
        apply_retirement(library, plan, launchers)
    assert all(Path(row["source"]).exists() for row in manifest["files"][1:])


def test_cross_device_copy_and_resume_scratch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from .test_library import reference

    source, target = tmp_path / "source", tmp_path / "cache" / "target.pdf"
    source.write_bytes(b"paper")
    ref = reference(b"paper")
    rename = Path.rename

    def cross_device(path: Path, destination: Path) -> Path:
        if path == source:
            raise OSError(errno.EXDEV, "different device")
        return rename(path, destination)

    monkeypatch.setattr(Path, "rename", cross_device)
    target.parent.mkdir()
    temporary = tmp_path / "retirement-copy"
    temporary.write_bytes(b"interrupted partial copy")
    retirement.move_verified(source, target, ref, 0, temporary)
    assert target.read_bytes() == b"paper" and not source.exists()


def test_existing_unrelated_cache_counts_towards_budget(
    prepared: tuple[Library, dict[str, Any], Path],
) -> None:
    library, manifest, launchers = prepared
    ref = reference(b"unrelated")
    with library.cache.acquire(ref, lambda p: p.write_bytes(b"unrelated")):
        pass
    plan = plan_retirement(
        library, manifest, launchers, derived={}, max_bytes=ref.size_bytes
    )
    assert not any(row["keep"] for row in plan["files"])
    with pytest.raises(CapacityError):
        plan_retirement(library, manifest, launchers, derived={}, max_bytes=0)


def test_duplicate_bytes_combine_scores_and_move_once(
    catalog: Catalog, tmp_path: Path
) -> None:
    manifest = manifest_for(catalog, tmp_path, 2)
    first, second = manifest["files"]
    path = Path(second["source"])
    path.write_bytes(Path(first["source"]).read_bytes())
    second.update(
        sha256=first["sha256"],
        size_bytes=first["size_bytes"],
        mtime_ns=path.stat().st_mtime_ns,
    )
    library = Library(
        catalog,
        Cache(tmp_path / "state", min_free_bytes=0),
        archive=FakeArchive(),
        backup=FakeBackup(),
    )
    launchers = tmp_path / "launchers"
    apply_manifest(
        library,
        manifest,
        launchers,
        full=True,
        upload=True,
        freeze_ranges=lambda _: None,
    )
    plan = plan_retirement(
        library,
        manifest,
        launchers,
        derived={"A": {1: {"location_details": [5]}, 2: {"specimen_details": [6]}}},
    )
    assert len(plan["files"]) == 1 and plan["files"][0]["score"] == 2
    assert plan["summary"]["retained_bytes"] == first["size_bytes"]
    apply_retirement(library, plan, launchers)
    assert not path.exists() and not Path(first["source"]).exists()
    assert len(list((library.cache.root / "cache").rglob("*.pdf"))) == 1


def test_cached_low_score_is_not_prioritized_over_references(
    prepared: tuple[Library, dict[str, Any], Path],
) -> None:
    library, manifest, launchers = prepared
    low = library.catalog.primary("article", 4)
    high = library.catalog.primary("article", 1)
    assert low is not None and high is not None
    with library.cache.acquire(
        low,
        lambda target: target.write_bytes(
            Path(manifest["files"][3]["source"]).read_bytes()
        ),
        cache_only=True,
        use=False,
    ):
        pass
    plan = plan_retirement(
        library, manifest, launchers, derived={}, max_bytes=high.size_bytes
    )
    assert (
        [row["reference"]["file_id"] for row in plan["files"] if row["keep"]]
        == [high.file_id]
    )
    apply_retirement(library, plan, launchers)
    assert library.cache.path(high).exists() and not library.cache.path(low).exists()


def test_range_binding_without_itemfile_tag_is_scored(catalog: Catalog) -> None:
    from .references import PDFReference
    from .test_library import reference

    ref = catalog.register(reference(b"volume"))
    catalog.promote("item_file", 1, ref, expected=None, reason="test")
    catalog.bind(1, PDFReference(ref, 1, 3), "test")
    scores = contributions(catalog.connection, {"A": {1: {"location_details": [8, 9]}}})
    assert sum(scores["item_file", 1].values()) == 2


def test_cli_preview_never_applies(
    prepared: tuple[Library, dict[str, Any], Path],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    from contextlib import contextmanager
    from types import SimpleNamespace

    from . import cli
    from .io import write_json

    library, manifest, launchers = prepared
    plan = plan_retirement(library, manifest, launchers, derived={})
    path = tmp_path / "retirement.json"
    write_json(path, plan)

    @contextmanager
    def configured(*, writable: bool = False) -> Generator[Library]:
        assert not writable
        yield library

    monkeypatch.setattr(cli, "configured_library", configured)
    monkeypatch.setattr(
        config, "get_options", lambda: SimpleNamespace(launcher_path=launchers)
    )
    monkeypatch.setattr(
        retirement, "apply_retirement", Mock(side_effect=AssertionError("mutation"))
    )
    cli.main(["retire-bulk", str(path)])
    assert all(Path(row["source"]).exists() for row in manifest["files"])


def test_cross_device_free_space_failure_keeps_original(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from types import SimpleNamespace

    from .test_library import reference

    source, target = tmp_path / "source", tmp_path / "cache" / "target.pdf"
    source.write_bytes(b"paper")
    monkeypatch.setattr(
        Path, "rename", Mock(side_effect=OSError(errno.EXDEV, "cross-device"))
    )
    monkeypatch.setattr(
        "taxonomy.library.retirement.shutil.disk_usage",
        lambda _: SimpleNamespace(free=0),
    )
    with pytest.raises(CapacityError):
        retirement.move_verified(
            source, target, reference(b"paper"), 0, tmp_path / "copy"
        )
    assert source.read_bytes() == b"paper" and not target.exists()


def test_cache_inventory_is_not_rescanned_for_each_move(
    prepared: tuple[Library, dict[str, Any], Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    library, manifest, launchers = prepared
    library.cache.max_bytes = 100
    plan = plan_retirement(library, manifest, launchers, derived={})
    snapshot = Mock(wraps=retirement.cache_snapshot)
    monkeypatch.setattr(retirement, "cache_snapshot", snapshot)
    apply_retirement(library, plan, launchers)
    assert snapshot.call_count == 2  # One validation scan and one initial runtime scan.


def test_ranking_skips_high_scored_file_that_will_not_fit(
    catalog: Catalog, tmp_path: Path
) -> None:
    from .references import digest

    manifest = manifest_for(catalog, tmp_path, 3)
    path = Path(manifest["files"][0]["source"])
    path.write_bytes(b"large" * 30)
    sha, size = digest(path)
    manifest["files"][0].update(
        sha256=sha, size_bytes=size, mtime_ns=path.stat().st_mtime_ns
    )
    library = Library(
        catalog,
        Cache(tmp_path / "state", max_bytes=20, min_free_bytes=0),
        archive=FakeArchive(),
        backup=FakeBackup(),
    )
    launchers = tmp_path / "launchers"
    apply_manifest(
        library,
        manifest,
        launchers,
        full=True,
        upload=True,
        freeze_ranges=lambda _: None,
    )
    plan = plan_retirement(
        library,
        manifest,
        launchers,
        derived={"A": {1: {"location_details": [1, 2, 3]}}},
    )
    assert plan["files"][0]["score"] == 3 and not plan["files"][0]["keep"]
    assert sum(row["keep"] for row in plan["files"]) == 2
    assert plan["summary"]["retained_bytes"] == 20


def test_interrupted_copy_scratch_does_not_consume_retention_budget(
    prepared: tuple[Library, dict[str, Any], Path],
) -> None:
    library, manifest, launchers = prepared
    plan = plan_retirement(library, manifest, launchers, derived={})
    row = next(row for row in plan["files"] if row["keep"])
    ref = FileRef(**row["reference"])
    directory = library.cache.root / "retirements" / retirement.plan_id(plan)
    write_json(directory / f"{ref.sha256}.json", {"state": "prepared"})
    scratch = directory / f"{ref.sha256}.copy"
    scratch.write_bytes(b"partial copy" * 100)
    validate_plan(library, plan, launchers)
    apply_retirement(library, plan, launchers)
    assert not scratch.exists()
    assert library.cache.path(ref).exists()


def test_cache_scan_does_not_repeat_after_intent_flush(
    catalog: Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    manifest = manifest_for(catalog, tmp_path, 101)
    library = Library(
        catalog,
        Cache(tmp_path / "state", min_free_bytes=0),
        archive=FakeArchive(),
        backup=FakeBackup(),
    )
    launchers = tmp_path / "launchers"
    apply_manifest(
        library,
        manifest,
        launchers,
        full=True,
        upload=True,
        freeze_ranges=lambda _: None,
    )
    plan = plan_retirement(library, manifest, launchers, derived={})
    snapshot = Mock(wraps=retirement.cache_snapshot)
    monkeypatch.setattr(retirement, "cache_snapshot", snapshot)
    apply_retirement(library, plan, launchers)
    assert snapshot.call_count == 2


def test_unchanged_originals_are_not_rehashed(
    prepared: tuple[Library, dict[str, Any], Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    from .references import verify

    library, manifest, launchers = prepared
    plan = plan_retirement(library, manifest, launchers, derived={})
    sources = {Path(row["source"]) for row in manifest["files"]}

    def guard(path: Path, ref: FileRef) -> None:
        assert path not in sources, "unchanged original was rehashed"
        verify(path, ref)

    monkeypatch.setattr(retirement, "verify", guard)
    apply_retirement(library, plan, launchers)


def test_changed_mtime_before_preview_is_rejected(
    prepared: tuple[Library, dict[str, Any], Path],
) -> None:
    import os

    library, manifest, launchers = prepared
    path = Path(manifest["files"][0]["source"])
    info = path.stat()
    os.utime(path, ns=(info.st_atime_ns, info.st_mtime_ns + 1000000))
    with pytest.raises(ConflictError, match="verified migration inventory"):
        plan_retirement(library, manifest, launchers, derived={})


def test_preserved_mtime_edit_after_preview_is_rejected(
    prepared: tuple[Library, dict[str, Any], Path],
) -> None:
    import os

    library, manifest, launchers = prepared
    plan = plan_retirement(library, manifest, launchers, derived={})
    path = Path(manifest["files"][0]["source"])
    info = path.stat()
    path.write_bytes(b"x" * info.st_size)
    os.utime(path, ns=(info.st_atime_ns, info.st_mtime_ns))
    with pytest.raises(ConflictError, match="changed since preview"):
        apply_retirement(library, plan, launchers)
    assert all(Path(row["source"]).exists() for row in manifest["files"])


def test_old_plan_keeps_hash_verification(
    prepared: tuple[Library, dict[str, Any], Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    from .references import verify

    library, manifest, launchers = prepared
    plan = plan_retirement(library, manifest, launchers, derived={})
    for row in plan["files"]:
        for original in row["originals"]:
            original.pop("verified_mtime_ns")
    spy = Mock(wraps=verify)
    monkeypatch.setattr(retirement, "verify", spy)
    apply_retirement(library, plan, launchers)
    verified = {call.args[0] for call in spy.call_args_list}
    assert {Path(row["source"]) for row in manifest["files"]} <= verified
