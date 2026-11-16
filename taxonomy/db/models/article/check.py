"""Checking for new files."""

import os
import re
import shutil
import subprocess
import time
from collections.abc import Sequence
from pathlib import Path
from typing import NamedTuple

from taxonomy import config, getinput, uitools
from taxonomy.command_set import CommandSet
from taxonomy.db import models
from taxonomy.db.constants import ArticleKind
from taxonomy.db.models.base import get_static_callbacks
from taxonomy.library.references import FileRef, digest
from taxonomy.library.service import enabled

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


FileList = dict[str, Article]
LsFileList = dict[str, LsFile]


def build_lslist() -> LsFileList:
    # Gets list of files into self.lslist, an array of results (Article form).
    lslist: LsFileList = {}
    print("acquiring list of files... ", end="", flush=True)
    library = _options.library_path
    for dirpath, _, filenames in os.walk(library):
        path = Path(dirpath).relative_to(library)
        for filename in filenames:
            ext = Path(filename).suffix
            if not ext or not ext[1:].isalpha():
                continue
            parts = [part for part in path.parts if part]
            file = LsFile(path, filename, parts)
            if filename in lslist:
                print(f"---duplicate {filename}---")
                print(file.path)
                print(lslist[filename].path)
            lslist[filename] = file
    print(f"processed ({len(lslist)} found)")
    return lslist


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


def build_csvlist() -> FileList:
    print("acquiring database list... ", end="", flush=True)
    csvlist = {
        f.name: f
        for f in Article.select_valid().filter(
            Article.kind.is_in(
                (ArticleKind.electronic, ArticleKind.alternative_version)
            )
        )
    }
    print(f"done ({len(csvlist)} found)")
    return csvlist


_has_run_full_check = False


@CS.register
def check_new() -> None:
    """Intake new files and finish remote uploads and backups.

    In legacy mode the first run invokes full check() to fill the path caches.
    In managed mode also retry previously interrupted archiving, even with no
    new files. Failed uploads retain local bytes for the next check_new().

    """
    if not _has_run_full_check and not enabled():
        check()
        return
    if not enabled():
        _check_new_files()
        return
    from taxonomy.library.intake import finish_intake, intake_sources
    from taxonomy.library.service import configured_library

    with configured_library(writable=True) as library:
        library.progress = lambda message: print(message, flush=True)
        library.organize_operations()
        roots = [_options.new_path, _options.downloads_path]
        registered = {
            path: ref
            for ref, paths in intake_sources(library, roots).items()
            for path in paths
        }
        _check_new_files(registered)
        print("Archiving pending library files to S3 and Dropbox...", flush=True)
        try:
            library.archive_pending()
            finish_intake(library, roots, _options.launcher_path)
        except Exception:
            print(
                "Library intake did not finish. Unfinished files are retained; "
                "check_new() will retry pending uploads and cleanup on its next run."
            )
            raise
        print("Library uploads and backups are complete.")


def _check_new_files(registered: dict[Path, FileRef] | None = None) -> None:
    try:
        newcheck(registered=registered)
        newcheck(downloads_folder=True, registered=registered)
        burstcheck()
        oversized_folders()
    except uitools.EndOfInput as e:
        print(f"Exiting from check ({e!r})")


@CS.register
def check(*, dry_run: bool = False) -> None:
    """Checks the catalog for things to be changed:
    - Checks whether there are any files in the catalog that are not in the
        library
    - Checks whether there are any files in the library that are not in the
        catalog
    - Checks whether there are new files in temporary storage that need to be
        added to the library
    """
    from taxonomy.library.service import configured_library, enabled

    if enabled():
        from taxonomy.library.audit import audit
        from taxonomy.library.launchers import folder_moves

        with configured_library() as library:
            findings = list(
                audit(
                    library.catalog,
                    config.get_options().launcher_path,
                    local_roots=[_options.library_path, _options.item_file_path],
                )
            )
            for finding in findings:
                print(f"{finding.kind}: {finding.subject}: {finding.detail}")
            if not dry_run:
                for identity, name, old_path, new_path in folder_moves(
                    library.catalog, config.get_options().launcher_path, findings
                ):
                    article = Article.get(id=identity)
                    article.load()
                    if (article.name, article.path) != (name, old_path):
                        print(
                            f"Article {identity} changed during check; leaving folder unchanged"
                        )
                        continue
                    article.path = new_path
                    print(
                        f"Updated Article {identity} folder: {old_path!r} -> {new_path!r}"
                    )
        oversized_folders()
        return
    # always get new ls list, since changes may have occurred since previous check()
    lslist = build_lslist()
    if not lslist:
        print("found no files in lslist")
        return
    csvlist = build_csvlist()
    try:
        # check whether all files in the actual library are in the catalog
        lscheck(lslist, csvlist, dry_run=dry_run)
        # check whether all files in the catalog are in the actual library
        csvcheck(lslist, csvlist, dry_run=dry_run)
        # check whether there are any new files to be added
        newcheck(dry_run=dry_run)
        newcheck(downloads_folder=True, dry_run=dry_run)
        # check whether there are any files to be burst
        burstcheck(dry_run=dry_run)
        # check if folders are too large
        oversized_folders()
        global _has_run_full_check
        _has_run_full_check = True
    except uitools.EndOfInput as e:
        print(f"Exiting from check ({e!r})")


def setpath(art: Article, fromfile: LsFile, *, verbose: bool = True) -> None:
    if art.path != fromfile.path:
        if verbose:
            print(f"Updating folders for file {art.name}")
            print(f"Stored path: {art.path}")
            print(f"New path: {fromfile.path}")

        art.path = fromfile.path


def csvcheck(lslist: LsFileList, csvlist: FileList, *, dry_run: bool = False) -> bool:
    # check CSV list for problems
    # - detect articles in catalog that are not in the actual library
    # - correct filepaths
    print("checking whether cataloged articles are in library... ", end="")
    Article.folder_tree.reset()
    for name, file in csvlist.items():
        # if file already exists in right place
        if name in lslist:
            # update path
            if not dry_run:
                setpath(file, lslist[name])
        else:
            print()
            header = f"Could not find file {name}"
            if dry_run:
                print(header)
                continue
            cmd, _ = uitools.menu(
                head=header,
                options={
                    "i": "give information about this file",
                    "r": "remove this file from the catalog",
                    "m": "move to the next component",
                    "s": "skip this file",
                    "q": "quit the program",
                    "e": "edit the file",
                    "red": "redirect the file to another file",
                },
                process={
                    "i": uitools.make_callback(file.full_data),
                    "e": uitools.make_callback(file.edit),
                    "q": uitools.stop_callback("csvcheck"),
                    "m": lambda *args: False,
                },
            )
            if cmd == "r":
                file.remove(force=True)
            elif cmd == "red":
                target = Article.getter(None).get_one(
                    "Please enter the redirect target: ", allow_empty=False
                )
                file.merge(target)
            elif cmd == "s":
                break
            elif cmd == "m":
                return False
        Article.folder_tree.add(file)
    print("done")
    return True


def _lscheck_name(
    name: str, lsfile: LsFile, csvlist: FileList, *, dry_run: bool = False
) -> bool:
    """Return whether lscheck() should return immediately."""
    if name in csvlist:
        return False
    print()
    header = f"Could not find file {name} in catalog"
    if dry_run:
        print(header)
        return False

    def add(cmd: str, data: object) -> bool:
        existing = Article.maybe_get(name)
        if existing is not None and existing.isredirect():
            print("There is already a redirect here.")
            return True
        file = Article.make(name=name, path=lsfile.path, kind=ArticleKind.electronic)
        add_data_for_new_file(file)
        return False

    def remover(cmd: str, data: object) -> bool:
        path = _options.library_path / lsfile.path / lsfile.name
        path.unlink()
        return False

    def opener(cmd: str, data: object) -> bool:
        path = _options.library_path / lsfile.path / lsfile.name
        subprocess.check_call(["open", path])
        return True

    def dir_opener(cmd: str, data: object) -> bool:
        path = _options.library_path / lsfile.path
        subprocess.check_call(["open", path])
        return True

    cmd, _ = uitools.menu(
        head=header,
        options={
            "a": "add the file to the catalog",
            "s": "skip this file",
            "q": "quit the program",
            "m": "move to the next component of the catalog",
            "r": "remove this file",
            "o": "open this file",
            "d": "open this directory",
        },
        process={
            "q": uitools.stop_callback("lscheck"),
            "r": remover,
            "o": opener,
            "d": dir_opener,
            "a": add,
        },
    )
    return cmd == "m"


def lscheck(lslist: LsFileList, csvlist: FileList, *, dry_run: bool = False) -> bool:
    # check LS list for errors
    # - Detect articles in the library that are not in the catalog.
    print("checking whether articles in library are in catalog... ")
    for name, lsfile in lslist.items():
        if _lscheck_name(name, lsfile, csvlist, dry_run=dry_run):
            return True
    print("done")
    return True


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
    registered: dict[Path, FileRef] | None = None,
) -> bool:
    # look for new files
    print("checking for newly added articles... ", end="")
    if downloads_folder:
        newlist = build_newlist(_options.downloads_path, extensions=["pdf"])
    else:
        newlist = build_newlist()
    for file in newlist.values():
        path = file.base_path / file.name
        ref = (registered or {}).get(path.resolve())
        if (
            ref is not None
            and not path.is_symlink()
            and digest(path) == (ref.sha256, ref.size_bytes)
        ):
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
            if enabled():
                cg = models.CitationGroup.getter(None).get_one("Citation group> ")
                if cg is None:
                    return False
                managed_item = models.ItemFile.create(
                    filename=file.name, citation_group=cg
                )
                managed_item.promote_file(
                    file.base_path / file.name, reason="Interactive ItemFile intake"
                )
                managed_item.edit()
                managed_item.burst()
                return True
            target_dir = _options.item_file_path
            target_dir.mkdir(parents=True, exist_ok=True)
            src = file.base_path / file.name
            dst = target_dir / file.name
            if dst.exists():
                print(f"Destination already exists: {dst}")
                if not getinput.yes_no("Overwrite? "):
                    return False
                dst.unlink()
            shutil.move(str(src), str(dst))
            itf = models.ItemFile.create_from_filename(file.name)
            if itf is None:
                return False
            print(f"Created {itf}")
            itf.burst()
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
    if enabled():
        article.promote_file(
            file.base_path / file.name, reason="Interactive Article intake"
        )
    else:
        subprocess.check_call(
            ["mv", "-n", str(file.base_path / file.name), str(article.get_path())]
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
        "r": "move over the existing file",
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
        if enabled():
            file.promote_file(
                lsfile.base_path / lsfile.name, reason="Interactive replacement"
            )
        else:
            shutil.move(str(lsfile.base_path / lsfile.name), str(file.get_path()))
        file.store_pdf_content(force=True)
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
    # either the burst folder or other locations (e.g., item_file_path).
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
                        if enabled():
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
    limit: int = FOLDER_SIZE_LIMIT, *, should_open: bool = False
) -> None:
    """Count current launchers, including root entries and un-reconciled moves."""
    managed = enabled()
    root = _options.launcher_path if managed else _options.library_path
    if managed:
        tree = CountTreeNode()
        for dirpath, directories, filenames in os.walk(root):
            directory = Path(dirpath)
            directories[:] = [
                name for name in directories if not (directory / name).is_symlink()
            ]
            node = tree.get_tree(directory.relative_to(root).parts)
            node.entries.update(
                name for name in filenames if name.endswith(".taxonomy")
            )
            for name in directories:
                node.get_tree((name,))
    else:
        tree = Article.get_foldertree().count_tree
    oversized = tree.print_if_too_big(limit=limit)
    if should_open:
        for path in oversized:
            full_path = root / "/".join(path)
            subprocess.check_call(["open", full_path])


@CS.register
def open_dir() -> None:
    path = get_folder_interactively()
    if path:
        root = _options.launcher_path if enabled() else _options.library_path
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
