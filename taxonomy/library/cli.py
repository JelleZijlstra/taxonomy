import argparse
import json
import os
import sqlite3
import sys
from dataclasses import asdict
from datetime import UTC, datetime
from functools import partial
from pathlib import Path

from taxonomy import config

from .audit import audit
from .catalog import migrate
from .checkpoints import recover_catalog
from .launchers import open_launcher, write_article
from .migration import (
    apply_manifest,
    inventory,
    plan_manifest,
    retire_original,
    retirement_eligible,
)
from .references import DownloadPolicy
from .service import (
    configured_library,
    make_archive,
    make_backup,
    make_copy_backup,
    restore_checkpoint,
    validate_options,
)


def parser() -> argparse.ArgumentParser:
    result = argparse.ArgumentParser(
        description="Explicit library operations; no migration on import"
    )
    result.add_argument("--config", type=Path)
    sub = result.add_subparsers(dest="command", required=True)
    schema = sub.add_parser(
        "schema", help="Preview additive schema migration; --apply executes it"
    )
    schema.add_argument("--apply", action="store_true")
    inv = sub.add_parser("inventory")
    inv.add_argument("--hash", action="store_true")
    inv.add_argument("--article-root", type=Path, required=True)
    inv.add_argument("--item-file-root", type=Path, required=True)
    inv.add_argument("--output", type=Path, required=True)
    migration = sub.add_parser("migrate")
    migration.add_argument("manifest", type=Path)
    migration.add_argument("--apply", action="store_true")
    migration.add_argument("--upload", action="store_true")
    migration.add_argument("--max-bytes", type=int)
    migration.add_argument("--max-files", type=int)
    migration.add_argument(
        "--workers",
        type=int,
        default=4,
        help="Concurrent file transfers (default: 4; use 1 for sequential transfers)",
    )
    migration.add_argument(
        "--full",
        action="store_true",
        help="Process the entire manifest in resumable chunks",
    )
    migration.add_argument("--dropbox-copy-credentials", type=Path)
    migration.add_argument(
        "--dropbox-batch-size",
        type=int,
        default=20,
        help="Server-side copies per batch with multiple workers (default: 20; 1 disables batching)",
    )
    migration.add_argument("--dropbox-root", type=Path, default=Path.home() / "Dropbox")
    pending = sub.add_parser(
        "archive-pending",
        help="Explicitly upload a bounded batch and save receipts in the local database",
    )
    pending.add_argument("--max-files", type=int, default=100)
    pending.add_argument("--max-bytes", type=int, default=1_000_000_000)
    opener = sub.add_parser("open")
    opener.add_argument("launchers", nargs="+", type=Path)
    for name in (
        "status",
        "checkpoint",
        "rebuild-cache",
        "operations",
        "organize-operations",
    ):
        sub.add_parser(name)
    restore = sub.add_parser(
        "restore-checkpoint",
        help="Download a checkpoint for review; metadata checkpoints are not full databases",
    )
    restore.add_argument("receipt", type=Path)
    restore.add_argument("output", type=Path)
    restore.add_argument("--dropbox", action="store_true")
    recover = sub.add_parser(
        "recover-catalog",
        help="Combine a metadata checkpoint with a full database backup into a new review copy",
    )
    recover.add_argument("checkpoint", type=Path)
    recover.add_argument("base", type=Path)
    recover.add_argument("output", type=Path)
    listing = sub.add_parser(
        "list-checkpoints", help="Read one bounded page; usable without a local catalog"
    )
    listing.add_argument("--dropbox", action="store_true")
    listing.add_argument("--limit", type=int, default=100)
    listing.add_argument("--key-marker", default="")
    listing.add_argument("--version-marker", default="")
    listing.add_argument("--cursor")
    retire = sub.add_parser(
        "retire",
        help="Preview eligibility for one original; separate --apply retires it",
    )
    retire.add_argument("file", type=int)
    retire.add_argument("original", type=Path)
    retire.add_argument("--apply", action="store_true")
    retirement_plan = sub.add_parser(
        "plan-retirement", help="Preview scored cache retention; no library mutations"
    )
    retirement_plan.add_argument("manifest", type=Path)
    retirement_plan.add_argument("--output", type=Path, required=True)
    retirement_plan.add_argument("--max-bytes", type=int)
    retirement = sub.add_parser(
        "retire-bulk",
        help="Validate a retirement plan; --apply explicitly moves/deletes originals",
    )
    retirement.add_argument("plan", type=Path)
    retirement.add_argument("--apply", action="store_true")
    prune = sub.add_parser("prune")
    prune.add_argument("--target-bytes", type=int)
    checker = sub.add_parser("check")
    checker.add_argument("--online", action="store_true")
    checker.add_argument("--deep-local", action="store_true")
    checker.add_argument("--local-root", type=Path, action="append", default=[])
    prefetch = sub.add_parser("prefetch")
    prefetch.add_argument("files", nargs="+", type=int)
    prefetch.add_argument("--max-bytes", type=int, required=True)
    resume = sub.add_parser("resume-operation")
    resume.add_argument("id")
    for name in ("restore-dropbox", "archive", "work-copy", "open-file", "export"):
        command = sub.add_parser(name)
        command.add_argument("file", type=int)
        if name == "archive":
            command.add_argument("source", type=Path)
        if name == "work-copy":
            command.add_argument(
                "--owner", choices=("article", "item_file"), required=True
            )
            command.add_argument("--owner-id", type=int, required=True)
            command.add_argument("--reason", required=True)
        if name in ("open-file", "export"):
            command.add_argument("--offline", action="store_true")
        if name == "open-file":
            command.add_argument("--name")
        if name == "export":
            command.add_argument("output", type=Path)
    launchers = sub.add_parser("launchers")
    launchers.add_argument("articles", nargs="+", type=int)
    promote = sub.add_parser("promote")
    promote.add_argument("owner", choices=("article", "item_file"))
    promote.add_argument("id", type=int)
    promote.add_argument("source", type=Path)
    promote.add_argument("--reason", required=True)
    binding = sub.add_parser(
        "bind",
        help="Explicitly correct a reference Article's scan/ranges; previous selection is retained in history",
    )
    binding.add_argument("article", type=int)
    binding.add_argument("file", type=int)
    binding.add_argument("--start", type=int, default=1)
    binding.add_argument("--end", type=int)
    binding.add_argument("--auxiliary", type=int, nargs=2, action="append", default=[])
    binding.add_argument("--reason", required=True)
    return result


def report_progress(message: str) -> None:
    timestamp = datetime.now(UTC).astimezone().strftime("%H:%M:%S")
    print(f"[{timestamp}] {message}", file=sys.stderr, flush=True)


def main(argv: list[str] | None = None) -> None:
    args = parser().parse_args(argv)
    if args.config:
        os.environ["TAXONOMY_CONFIG_FILE"] = str(args.config.resolve())
    options = config.get_options()
    if args.command == "schema":
        validate_options(options)
        if not args.apply:
            print(
                "Would create library metadata tables and add nullable primary_file_id and pdf_facts columns; no data backfill"
            )
            return
        if os.environ.get("CLIRM_READONLY", "0") != "0":
            raise PermissionError("Schema changes require CLIRM_READONLY=0")
        with sqlite3.connect(
            f"{options.db_filename.resolve().as_uri()}?mode=rw", uri=True
        ) as connection:
            migrate(
                connection, bucket=options.library_bucket, region=options.library_region
            )
        return
    if args.command == "inventory":
        data = inventory(
            article_root=args.article_root,
            item_file_root=args.item_file_root,
            hash_files=args.hash,
        )
        with args.output.open("x") as stream:
            json.dump(data, stream, indent=2)
        return
    if args.command == "open":
        for path in args.launchers:
            open_launcher(path)
        return
    if args.command == "restore-checkpoint":
        restore_checkpoint(
            json.loads(args.receipt.read_text()), args.output, from_dropbox=args.dropbox
        )
        return
    if args.command == "recover-catalog":
        recover_catalog(args.checkpoint, args.base, args.output)
        print(
            "Created a full database review copy; live database and local cache intent were not changed"
        )
        return
    if args.command == "list-checkpoints":
        page = (
            make_backup().list_checkpoints(limit=args.limit, cursor=args.cursor)
            if args.dropbox
            else make_archive().list_checkpoints(
                limit=args.limit,
                key_marker=args.key_marker,
                version_marker=args.version_marker,
            )
        )
        print(json.dumps(page, indent=2))
        return
    if args.command == "launchers":
        from taxonomy.db.models.article import Article

        for identity in args.articles:
            print(write_article(Article(identity)))
        return
    if args.command == "resume-operation":
        from .integration import resume_operation

        resume_operation(args.id)
        return
    if args.command == "promote":
        from taxonomy.db.models import Article, ItemFile

        obj = Article(args.id) if args.owner == "article" else ItemFile(args.id)
        obj.promote_file(args.source, reason=args.reason)
        return
    if args.command == "migrate" and not args.apply:
        data = json.loads(args.manifest.read_text())
        if Path(data["database"]).resolve() != options.db_filename.resolve():
            raise ValueError("Manifest belongs to a different database")
        with configured_library() as library:
            library.progress = report_progress
            plan_manifest(
                library, data, options.launcher_path, verify_sources=not args.full
            )
        print(
            json.dumps(
                {
                    "files": len(data["files"]),
                    "bytes": sum(row.get("size_bytes", 0) for row in data["files"]),
                    "apply": False,
                }
            )
        )
        return
    with configured_library(
        writable=args.command in (
            "archive",
            "archive-pending",
            "migrate",
            "checkpoint",
            "bind",
        )
    ) as library:
        library.progress = report_progress
        if args.command == "plan-retirement":
            from taxonomy.db.derived_data import load_derived_data

            from .retirement import plan_retirement

            manifest = json.loads(args.manifest.read_text())
            if Path(manifest["database"]).resolve() != options.db_filename.resolve():
                raise ValueError("Manifest belongs to a different database")
            plan = plan_retirement(
                library,
                manifest,
                options.launcher_path,
                derived=load_derived_data(),
                max_bytes=args.max_bytes,
            )
            with args.output.open("x") as stream:
                json.dump(plan, stream, indent=2)
            print(json.dumps(plan["summary"], indent=2))
        elif args.command == "retire-bulk":
            from .retirement import apply_retirement, validate_plan

            plan = json.loads(args.plan.read_text())
            validate_plan(library, plan, options.launcher_path)
            if args.apply:
                apply_retirement(library, plan, options.launcher_path)
            else:
                print(json.dumps({**plan["summary"], "apply": False}, indent=2))
        elif args.command == "operations":
            print(
                json.dumps(
                    {path.stem: data for path, data in library.operation_records()},
                    indent=2,
                )
            )
        elif args.command == "organize-operations":
            library.organize_operations()
            print(
                "Operation journals organized; routine checks use pending records only."
            )
        elif args.command == "status":
            print(json.dumps(library.cache.status(), indent=2))
        elif args.command == "bind":
            from taxonomy.db.models import Article

            from .references import PDFReference

            article = Article(args.article)
            if library.catalog.primary("article", article.id) is not None:
                raise ValueError(
                    "Rebinding applies to reference Articles without their own primary file"
                )
            expected = article.get_pdf_reference()
            binding = PDFReference(
                library.catalog.file(args.file),
                args.start,
                args.end,
                tuple(tuple(pair) for pair in args.auxiliary),
            )
            with library.local_pdf(binding, use=False) as source:
                source.validate()
            from .integration import rebind

            rebind(article, binding, expected=expected, reason=args.reason)
            write_article(article)
        elif args.command == "check":
            findings = audit(
                library.catalog,
                options.launcher_path,
                local_roots=args.local_root
                or [
                    options.library_state_path / "staging",
                    options.library_state_path / "work",
                    options.library_state_path / "cache",
                ],
                archive=make_archive() if args.online else None,
                backup=make_backup() if args.online else None,
                deep_local=args.deep_local,
            )
            for finding in findings:
                print(json.dumps(asdict(finding)))
        elif args.command == "prune":
            print(json.dumps(library.cache.prune(target=args.target_bytes)))
        elif args.command == "prefetch":
            skipped = library.prefetch(
                [library.catalog.file(identity) for identity in args.files],
                max_bytes=args.max_bytes,
            )
            print(json.dumps({"skipped": [ref.file_id for ref in skipped]}))
        elif args.command == "migrate":
            data = json.loads(args.manifest.read_text())
            if Path(data["database"]).resolve() != options.db_filename.resolve():
                raise ValueError("Manifest belongs to a different database")
            if args.dropbox_copy_credentials:
                if not args.upload:
                    raise ValueError("Dropbox copying requires --upload")
                library.backup_factory = partial(
                    make_copy_backup, args.dropbox_copy_credentials, args.dropbox_root
                )
                library.backup()  # Validate copy credentials before any transfers.
            apply_manifest(
                library,
                data,
                options.launcher_path,
                upload=args.upload,
                max_bytes=(
                    args.max_bytes
                    if args.max_bytes is not None
                    else (5_000_000_000 if args.full else 1_000_000_000)
                ),
                max_files=(
                    args.max_files
                    if args.max_files is not None
                    else (1000 if args.full else 100)
                ),
                full=args.full,
                workers=args.workers,
                dropbox_batch_size=args.dropbox_batch_size,
            )
        elif args.command == "checkpoint":
            print(json.dumps(library.checkpoint(), indent=2))
        elif args.command == "archive-pending":
            print(
                json.dumps(
                    [
                        asdict(ref)
                        for ref in library.archive_pending(
                            max_files=args.max_files, max_bytes=args.max_bytes
                        )
                    ]
                )
            )
        elif args.command == "rebuild-cache":
            library.cache.rebuild(library.catalog.files())
        else:
            reference = library.catalog.file(args.file)
            if args.command == "retire":
                original = args.original.resolve()
                if args.apply:
                    retire_original(library, reference, original, options.launcher_path)
                else:
                    print(
                        json.dumps(
                            {
                                "eligible": retirement_eligible(
                                    library, reference, original
                                ),
                                "apply": False,
                            }
                        )
                    )
            elif args.command == "restore-dropbox":
                library.restore_backup(reference)
            elif args.command == "archive":
                print(library.archive_file(reference, args.source))
            elif args.command == "work-copy":
                print(
                    library.work_copy(
                        reference,
                        owner=args.owner,
                        owner_id=args.owner_id,
                        reason=args.reason,
                    )
                )
            elif args.command == "open-file":
                library.open(
                    reference,
                    name=args.name,
                    policy=(
                        DownloadPolicy.LOCAL_ONLY
                        if args.offline
                        else DownloadPolicy.ALLOW
                    ),
                )
            elif args.command == "export":
                print(
                    library.export(
                        reference,
                        args.output,
                        policy=(
                            DownloadPolicy.LOCAL_ONLY
                            if args.offline
                            else DownloadPolicy.ALLOW
                        ),
                    )
                )
