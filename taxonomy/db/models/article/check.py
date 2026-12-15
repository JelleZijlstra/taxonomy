"""Checking for new files."""

import inspect
import io
import os
import re
import shutil
import subprocess
import tempfile
import time
from collections import defaultdict
from collections.abc import Callable, Generator, Iterator, Sequence
from contextlib import contextmanager, nullcontext
from pathlib import Path
from typing import NamedTuple, cast

from taxonomy import config, getinput, uitools
from taxonomy.command_set import CommandSet
from taxonomy.db import models
from taxonomy.db.constants import ArticleKind
from taxonomy.db.models.base import fast_lint, get_static_callbacks
from taxonomy.library.references import digest

from . import folder_validator
from .add_data import add_data_for_new_file
from .article import Article, ArticleTag
from .folder_tree import CountTreeNode
from .name_parser import get_name_parser
from .pdf import PDFSource
from .set_path import determine_path, get_folder_interactively

CS = CommandSet("check", "Related to checking for new files")
FOLDER_SIZE_LIMIT = 32

_options = config.get_options()


class LsFile(NamedTuple):
    base_path: Path
    name: str
    raw_path: Sequence[str] = ()

    def path_list(self) -> Sequence[str]:
        return self.raw_path

    @property
    def path(self) -> str:
        return "/".join(self.raw_path)


LsFileList = dict[str, LsFile]


def build_newlist(
    path: Path | None = None, extensions: Sequence[str] | None = None
) -> LsFileList:
    out: LsFileList = {}
    if path is None:
        path = _options.new_path
    print("acquiring list of new files... ", end="", flush=True)
    for entry in os.scandir(path):
        if (
            entry.is_file()
            and entry.name
            and not Path(entry.name).name.startswith(".")
            and (
                extensions is None or Path(entry.name).suffix[1:].lower() in extensions
            )
        ):
            out[entry.name] = LsFile(path, entry.name)
    out = dict(sorted(out.items(), key=lambda kv: kv[0]))

    if not out:
        print("no new files found")
    else:
        print(f"done ({len(out)} found)")
    return out


@CS.register
def check_new(*, fast: bool = True, profile: bool = False) -> None:
    """Intake new files and finish remote uploads and backups.

    By default, skip slow and network lints until a later full lint run.
    Pass fast=False to use the shell's normal lint settings during intake.
    Metadata extraction, indexing, uploads, and backups still run.
    profile=True writes a line_profiler report to a temporary file and prints
    its path. Timings include time spent waiting for input.

    Also retry previously interrupted archiving, even with no
    new files. Failed uploads retain local bytes for the next check_new().

    """
    with _profile_lines() if profile else nullcontext():
        _check_new(fast=fast)


@contextmanager
def _profile_lines() -> Generator[None]:
    try:
        from line_profiler import LineProfiler
    except ImportError as exc:
        raise ImportError(
            "Install the development dependencies with uv sync to use line_profiler"
        ) from exc

    from taxonomy.library import intake, service

    class IntakeProfiler(LineProfiler):
        def add_function(self, func: Callable[..., object]) -> None:
            # Profile the code behind cache decorators.
            super().add_function(inspect.unwrap(func))

    profiler = cast(type[LineProfiler], IntakeProfiler)()
    for module in (models.article, intake, service):
        profiler.add_module(module, scoping_policy="descendants")
    profiler.add_function(folder_validator.get_validator)
    for linter in models.article.lint.LINT.linters:
        profiler.add_function(linter.linter)
    try:
        with profiler:
            yield
    finally:
        with tempfile.NamedTemporaryFile(
            mode="w", prefix="check-new-", suffix=".txt", delete=False
        ) as report:
            assert isinstance(report.file, io.TextIOBase)
            profiler.print_stats(stream=report.file, stripzeros=True, sort=True)
            print(f"Line profile: {report.name} (slowest functions last)")


def _check_new(*, fast: bool) -> None:
    from taxonomy.library.intake import finish_intake, intake_sources
    from taxonomy.library.service import configured_library

    with configured_library(writable=True) as library:
        library.progress = lambda message: print(message, flush=True)
        library.organize_operations()
        roots = [_options.new_path, _options.downloads_path]
        registered: dict[Path, set[tuple[str, int]]] = {}
        for ref, paths in intake_sources(library, roots).items():
            for path in paths:
                registered.setdefault(path, set()).add((ref.sha256, ref.size_bytes))
        with fast_lint.set(fast):
            _check_new_files(registered)
        try:
            library.archive_pending()
            finish_intake(
                library,
                roots,
                _options.launcher_path,
                rec_staging=_options.new_path.resolve() / "rec-staging",
            )
        except Exception:
            print(
                "Library intake did not finish. Unfinished files are retained; "
                "check_new() will retry pending uploads and cleanup on its next run."
            )
            raise
        print("Library upload batch complete.")


def _check_new_files(
    registered: dict[Path, set[tuple[str, int]]] | None = None,
) -> None:
    folder_validator.clear_caches()
    try:
        newcheck(registered=registered)
        newcheck(downloads_folder=True, registered=registered)
        burstcheck()
        oversized_folders()
    except uitools.EndOfInput as e:
        print(f"Exiting from check ({e!r})")


@CS.register
def check(*, dry_run: bool = False) -> None:
    """Audit the library, reconcile moves, prune empty folders, and report folder sizes."""
    from taxonomy.library.audit import audit
    from taxonomy.library.launchers import (
        folder_moves,
        remove_empty_folders,
        repair_launchers,
        retire_redirect_launchers,
    )
    from taxonomy.library.service import configured_library

    def progress(message: str) -> None:
        print(message, flush=True)

    options = config.get_options()
    started = time.monotonic()
    projected_paths: dict[int, str | None] = {}
    with configured_library() as library:
        findings = []
        for finding in audit(library.catalog, options.launcher_path, progress=progress):
            findings.append(finding)
            progress(f"{finding.kind}: {finding.subject}: {finding.detail}")
        retired_redirects = list(
            retire_redirect_launchers(
                library.catalog,
                options.launcher_path,
                findings,
                dry_run=dry_run,
                progress=progress,
            )
        )
        if not dry_run:
            progress("Reviewing launcher duplicates and names...")
            findings = repair_launchers(
                library.catalog,
                options.launcher_path,
                findings,
                confirm=lambda message: getinput.yes_no(message, default=False),
            )
            progress("Reconciling launcher folder moves...")
        for identity, name, old_path, new_path in folder_moves(
            library.catalog, options.launcher_path, findings
        ):
            article = Article.get(id=identity)
            article.load()
            if (article.name, article.path) != (name, old_path):
                print(
                    f"Article {identity} changed during check; leaving folder unchanged"
                )
                continue
            if dry_run:
                projected_paths[identity] = new_path
            else:
                article.path = new_path
                print(
                    f"Updated Article {identity} folder: {old_path!r} -> {new_path!r}"
                )
    tree = Article.rebuild_folder_cache()
    folder_validator.clear_caches()
    if projected_paths:
        protected = (
            tuple(path.split("/"))
            for article in Article.select_valid()
            if (path := projected_paths.get(article.id, article.path))
            and path.partition("/")[0] != "NOFILE"
        )
    else:
        protected = (
            path for paths in tree.folder_name_occurrences.values() for path in paths
        )
    progress(
        "Checking for empty launcher directories..."
        if dry_run
        else "Removing empty launcher directories..."
    )
    action = "Would remove" if dry_run else "Removed"
    for directory in remove_empty_folders(
        options.launcher_path,
        protected=protected,
        dry_run=dry_run,
        preview_launcher_removals=retired_redirects,
    ):
        progress(f"{action} empty launcher directory: {directory}")
    oversized_folders(progress=progress)
    progress(f"Library check complete ({time.monotonic() - started:.0f}s)")


def burstcheck(*, dry_run: bool = False) -> bool:
    print("checking for files to be bursted... ", end="")
    burstlist = build_newlist(_options.burst_path)
    for file in burstlist.values():
        if dry_run:
            print(file.name)
        else:
            burst(file, archive_original=True)
    print("done")
    return True


def newcheck(
    *,
    dry_run: bool = False,
    downloads_folder: bool = False,
    registered: dict[Path, set[tuple[str, int]]] | None = None,
) -> bool:
    # look for new files
    print("checking for newly added articles... ", end="")
    if downloads_folder:
        newlist = build_newlist(_options.downloads_path, extensions=["pdf"])
    else:
        newlist = build_newlist()
    for file in newlist.values():
        path = file.base_path / file.name
        known_digests = (registered or {}).get(path.resolve())
        if known_digests and not path.is_symlink() and digest(path) in known_digests:
            print(f"Already registered; pending intake cleanup: {file.name}")
            continue
        if dry_run:
            print(file.name)
        else:
            add_new_file(file, always_rename=downloads_folder)
    print("done")
    return True


def add_new_file(
    file: LsFile,
    *,
    always_rename: bool = False,
    item_file_tag: ArticleTag | None = None,
) -> bool:
    def rename_function() -> None:
        nonlocal file
        oldname = file.name
        newname = Article.getter("name").get_one_key(
            prompt="New name: ", default=oldname, history_key=f"rename_{oldname}"
        )
        if newname is None:
            return
        # allow renaming to existing name, for example to replace in-press files, but warn
        if Article.has(newname):
            print("Warning: file already exists")
        file = LsFile(file.base_path, newname)
        shutil.move(str(file.base_path / oldname), str(file.base_path / newname))

    def quitter() -> bool:
        raise uitools.EndOfInput("newadd")

    if always_rename:
        open_new(file)
        rename_function()

    parser = get_name_parser(file.name)
    if parser.error_occurred():
        parser.print_errors()
        cmd = getinput.yes_no(
            "This filename could not be parsed. Do you want to rename it? "
        )
        if cmd:
            open_new(file)
            rename_function()

    getinput.add_to_clipboard(file.name)

    print(f"Adding file {file.name!r}")
    selection = getinput.get_line(
        "> ",
        validate=lambda x: x in ("", "n", "s", "i"),
        help={
            "o": "open this file",
            "q": "quit",
            "s": "skip this file",
            "n": 'move this file to "Not to be cataloged"',
            "r": "rename this file",
            "i": "create an ItemFile and burst it",
            "open_dir": "open a directory",
            "": "add this file to the catalog",
        },
        callbacks={
            **get_static_callbacks(),
            "o": lambda: open_new(file),
            "q": quitter,
            "r": rename_function,
            "open_dir": open_dir,
        },
    )
    match selection:
        case "n":
            shutil.move(
                str(file.base_path / file.name),
                str(_options.new_path / "Not to be cataloged" / file.name),
            )
            return False
        case "s":
            return False
        case "i":
            # Create an ItemFile instead of an Article, then burst it.
            cg = models.CitationGroup.getter(None).get_one("Citation group> ")
            if cg is None:
                return False
            managed_item = models.ItemFile.create(filename=file.name, citation_group=cg)
            managed_item.promote_file(
                file.base_path / file.name, reason="Interactive ItemFile intake"
            )
            managed_item.edit()
            managed_item.burst()
            return True
        case "":
            pass
        case _:
            raise NotImplementedError(f"Unknown selection: {selection!r}")

    new_name = check_for_existing_file(file)
    if new_name is None:
        return False

    # now it's time to actually make a CommonArticle
    article = Article.make(name=new_name, kind=ArticleKind.electronic)
    if not determine_path(article):
        print("Unable to determine folder")
        return False
    article.promote_file(
        file.base_path / file.name, reason="Interactive Article intake"
    )
    if item_file_tag is not None:
        article.add_tag(item_file_tag)
    add_data_for_new_file(article)
    return True


def open_new(lsfile: LsFile) -> None:
    path = lsfile.base_path / lsfile.name
    subprocess.check_call(["open", str(path)])


def check_for_existing_file(lsfile: LsFile) -> str | None:
    """During processing of a new file, check for existing files with the same name.

    Returns None if the new file should be skipped, else the name that should be used for
    the new file.

    """
    maybe_existing = Article.maybe_get(lsfile.name)
    name = lsfile.name
    if maybe_existing is None:
        return name
    existing = maybe_existing
    options = {
        "r": "use the new PDF and keep the previous PDF as a secondary file",
        "d": "delete the new file",
        "o": "open the new and existing files",
        "s": "choose a new name",
        "w": "overwrite a redirect",
    }

    def processcommand(cmd: str) -> tuple[str, object]:
        if cmd not in options:
            return ("s", cmd)
        else:
            return (cmd, None)

    def opener(cmd: str, data: object) -> bool:
        open_new(lsfile)
        assert existing is not None
        existing.openf()
        return True

    def replacer(cmd: str, data: object) -> bool:
        assert existing is not None
        file = existing.resolve_redirect()
        from taxonomy.library.integration import primary

        current = primary(file)
        if (
            file.kind is not ArticleKind.electronic
            or current is None
            or current.media_type != "application/pdf"
        ):
            print("Select an Article with a managed primary PDF to replace")
            return True
        file.promote_file(
            lsfile.base_path / lsfile.name,
            reason="Interactive PDF replacement",
            expected=current.file_id,
        )
        file.index_pdf_for_search()
        file.edit()
        return False

    def deleter(cmd: str, data: object) -> bool:
        (lsfile.base_path / lsfile.name).unlink()
        return False

    def renamer(cmd: str, data: str) -> bool:
        if Article.has(data):
            print("This filename already exists")
            return True
        else:
            nonlocal name
            name = data
            return False

    def overwrite_redirect(cmd: str, data: object) -> bool:
        if not existing.isredirect():
            print(f"{existing} is not a redirect")
            return True
        existing.name = f"{existing.name}-{existing.id}"
        existing.save()
        return False

    existing.display_names()
    if existing.isredirect():
        print(f"The existing file is a redirect to {existing.parent}.")
    cmd, _ = uitools.menu(
        head="A file with this name already exists. Please enter a new filename",
        options=options,
        validfunction=lambda name, options: name.endswith(".pdf"),
        processcommand=processcommand,
        process={
            "o": opener,
            "r": replacer,
            "d": deleter,
            "s": renamer,
            "w": overwrite_redirect,
        },
    )
    if cmd in ("s", "w"):
        return name
    else:
        return None


def burst(
    lsfile: LsFile,
    *,
    archive_original: bool = True,
    item_file: models.ItemFile | None = None,
    virtual: bool = False,
) -> bool:
    if virtual and item_file is None:
        raise ValueError("Virtual burst requires an ItemFile")
    if item_file is not None:
        archive_original = False
    # Bursting an ItemFile always preserves the source.
    print(f"Bursting file {lsfile.name!r}. Opening file.")
    # Use the file's base_path, not a fixed folder, so callers can burst from
    # either the burst folder or other explicit input locations.
    full_path = lsfile.base_path / lsfile.name
    PDFSource(full_path).validate()
    subprocess.check_call(["open", str(full_path)])

    while True:
        line = Article.getter("name").get_one_key(
            "Article name: " if virtual else "File name: ", allow_empty=False
        )
        match line:
            case "q" | "quit":
                raise uitools.EndOfInput("burst")
            case "c" | "continue":
                if archive_original and full_path.exists():
                    # Move original into an Old/ subfolder under its base path.
                    base_old = lsfile.base_path / "Old"
                    base_old.mkdir(parents=True, exist_ok=True)
                    subprocess.check_call(
                        ["mv", "-n", str(full_path), str(base_old / lsfile.name)]
                    )
                    if full_path.exists():
                        print(f"File still exists: {full_path}")
                        target = base_old / f"{time.time()}{lsfile.name}"
                        subprocess.check_call(["mv", "-n", str(full_path), str(target)])
                break
            case "s" | "skip":
                break
            case "o" | "open":
                subprocess.check_call(["open", str(full_path)])
            case "" | None:
                continue
            case _ if virtual or line.endswith(".pdf"):
                if virtual:
                    line = line.removesuffix(".pdf")
                    if not line or get_name_parser(line).extension:
                        print("Reference Article names must not have a file extension")
                        continue
                    if Article.has(line):
                        print(f"Article {line!r} already exists; choose another name")
                        continue
                if Article.has(line):
                    if not getinput.yes_no(
                        "A file with this name already exists. Do you want to continue"
                        " anyway?"
                    ):
                        continue
                page_range = getinput.get_line(
                    prompt="Page range: ",
                    validate=lambda page_range: bool(
                        re.fullmatch(r"\d+-\d+", page_range)
                    ),
                    history_key=str(full_path),
                )
                if not page_range:
                    continue
                start, end = map(int, page_range.split("-"))
                try:
                    PDFSource(full_path, start, end).validate()
                except ValueError as exc:
                    print(exc)
                    continue
                tag = (
                    ArticleTag.ItemFile(item_file, start, end)
                    if item_file is not None
                    else None
                )
                if virtual:
                    assert item_file is not None and tag is not None
                    article = Article.create_nofile_static(
                        line,
                        kind=ArticleKind.reference,
                        tags=(tag,),
                        citation_group=item_file.citation_group,
                        type=item_file.citation_group.type,
                        series=item_file.series,
                        volume=item_file.volume,
                        issue=item_file.issue,
                    )
                    if article is not None:
                        from taxonomy.library.integration import bind_article

                        bind_article(article)
                        add_data_for_new_file(article)
                    continue
                output_path = _options.new_path / line
                subprocess.check_call(
                    [
                        # brew install qpdf
                        "qpdf",
                        "--empty",
                        "--pages",
                        str(full_path),
                        f"{start}-{end}",
                        "--",
                        str(output_path),
                    ]
                )
                print(f"Split off file {line}")
                add_new_file(LsFile(_options.new_path, line), item_file_tag=tag)
            case _:
                print(f"Invalid input: {line}")

    return True


@CS.register
def oversized_folders(
    limit: int = FOLDER_SIZE_LIMIT,
    *,
    should_open: bool = False,
    progress: Callable[[str], None] | None = None,
) -> None:
    """Report sizes from catalog placements, including backed root Articles."""
    if progress is not None:
        progress("Checking catalog folder sizes...")
    tree = Article.get_foldertree().count_tree
    oversized = tree.print_if_too_big(limit=limit)
    if should_open:
        for path in oversized:
            full_path = _options.launcher_path.joinpath(*path)
            subprocess.check_call(["open", full_path])


@CS.register
def check_folder_structure() -> None:
    """Report misplaced folders and list the files for each suggested new subfolder."""
    for finding in folder_structure_findings():
        print(finding)
        if isinstance(finding, folder_validator.MissingChildFolder):
            for article in finding.articles:
                print(f"  {article.name}")


def folder_structure_findings() -> Iterator[folder_validator.Finding]:
    files: dict[folder_validator.Folder, list[Article]] = defaultdict(list)
    for article in Article.iter_library_articles():
        path = tuple(article.path_list()) if article.path else ()
        files[path].append(article)
    validator = folder_validator.FolderValidator.from_database(
        files, geography_outside_inter_group=True
    )
    yield from validator.audit_structure(files)


@CS.register
def open_dir() -> None:
    root = _options.launcher_path
    folders = CountTreeNode.from_launchers(root).get_all_dirs()
    path = get_folder_interactively(folders=folders)
    if path:
        full_path = root / "/".join(path)
        subprocess.check_call(["open", full_path])


@CS.register
def rename_regex(pattern: str, replacement: str, *, force: bool = False) -> bool:
    """Rename all files matching the given regex."""
    rgx = re.compile(pattern)

    for e in Article.select_valid():
        if rgx.search(e.name):
            new_title = rgx.sub(replacement, e.name)
            if force or getinput.yes_no(f"Rename {e.name!r} to {new_title!r}?"):
                e.move(new_title)

    return True


@CS.register
def find_nov_articles_without_new_names() -> None:
    folder = get_folder_interactively()
    if not folder:
        return
    for art in Article.select_valid().filter(
        Article.path.startswith("/".join(folder)),
        Article.name.endswith(" nov.pdf"),
        Article.kind != ArticleKind.alternative_version,
    ):
        if not any(art.get_new_names()) and not any(art.get_classification_entries()):
            getinput.print_header(art)
            art.edit()
