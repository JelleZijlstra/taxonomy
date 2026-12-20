# ruff: noqa: INP001
"""Read-only candidate inventory. Only the applicator can validate a manifest."""

import hashlib
import json
import os
import subprocess
from collections import Counter, defaultdict
from collections.abc import Iterator
from pathlib import Path
from typing import Any

from taxonomy import config

MANIFESTS = Path("recs/manifests")
CHANGEFILES = Path("recs/changefiles")
STAGING = Path("rec-staging")
FILE_ACTIONS = {
    "create_article",
    "create_item_file",
    "attach_article_file",
    "replace_article_file",
    "move_to_not_cataloged",
}

type Record = dict[str, Any]


def files(root: Path, warnings: list[str], directories: list[Record]) -> Iterator[Path]:
    if root.is_symlink() or not root.is_dir():
        warnings.append(f"Missing or symlinked root: {root}")
        return
    for folder, dirs, names in root.walk(on_error=lambda e: warnings.append(str(e))):
        if folder in (MANIFESTS, CHANGEFILES) and "archive" in dirs:
            dirs.remove("archive")
        if folder != root:
            directories.append({
                "path": str(folder),
                "empty": not dirs and not names,
                "ds_store_only": (
                    not dirs
                    and names == [".DS_Store"]
                    and not (folder / ".DS_Store").is_symlink()
                    and (folder / ".DS_Store").is_file()
                ),
                "child_directories": len(dirs),
                "other_entries": len(names),
            })
        dirs.sort()
        for name in sorted(names):
            path = folder / name
            if path.is_symlink() or not path.is_file():
                warnings.append(f"Skipped link or special file: {path}")
            else:
                yield path


def scan_proposal(
    path: Path, warnings: list[str], claims: list[Record] | None = None
) -> Record:
    result: Record = {"path": str(path)}
    if path.suffix.lower() != ".jsonl":
        return result
    actions: Counter[str] = Counter()
    result["actions"] = actions
    with path.open("rb") as stream:
        for line, raw in enumerate(stream, 1):
            if not raw.strip():
                continue
            try:
                row = json.loads(raw)
            except ValueError as exc:
                warnings.append(f"{path}:{line}: {exc}")
                continue
            if not isinstance(row, dict) or not isinstance(row.get("action"), str):
                actions["<no action>"] += 1
                continue
            action = row["action"]
            actions[action] += 1
            if claims is None:
                continue
            spec = row.get("file")
            if action in FILE_ACTIONS and isinstance(spec, dict):
                claims.append({
                    "manifest": str(path),
                    "line": line,
                    "action": action,
                    "root": spec.get("source_root", "new_path"),
                    "path": spec.get("source_path"),
                    "size": spec.get("size"),
                    "sha256": spec.get("sha256"),
                })
            elif spec is not None or action in FILE_ACTIONS - {"create_article"}:
                warnings.append(f"{path}:{line}: inspect file action")
    return result


def inventory(new_path: Path) -> Record:
    warnings: list[str] = []
    directories: list[Record] = []
    claims: list[Record] = []
    manifests = [
        scan_proposal(path, warnings, claims)
        for path in files(MANIFESTS, warnings, directories)
    ]
    changefiles = [
        scan_proposal(path, warnings)
        for path in files(CHANGEFILES, warnings, directories)
    ]
    by_path: dict[str, list[Record]] = defaultdict(list)
    for claim in claims:
        source = claim["path"]
        if (
            not isinstance(source, str)
            or not source
            or claim["root"] not in ("new_path", "downloads")
            or Path(source).is_absolute()
            or ".." in Path(source).parts
        ):
            warnings.append(f"Invalid source: {claim['manifest']}:{claim['line']}")
        elif claim["root"] == "new_path" and Path(source).is_relative_to(STAGING):
            by_path[str(Path(source))].append(claim)
        else:
            claim["status"] = "outside staging"

    intake = []
    for path in files(new_path / STAGING, warnings, directories):
        key = str(path.relative_to(new_path))
        with path.open("rb") as stream:
            digest = hashlib.file_digest(stream, "sha256").hexdigest()
        size = path.stat().st_size
        matches = by_path.pop(key, [])
        for claim in matches:
            claim["status"] = (
                "match"
                if (claim["size"], claim["sha256"]) == (size, digest)
                else "mismatch"
            )
        intake.append({"path": key, "size": size, "sha256": digest, "claims": matches})
    for missing in by_path.values():
        for claim in missing:
            claim["status"] = "missing or skipped"

    untracked = subprocess.check_output(
        ["git", "ls-files", "--others", "--exclude-standard", "-z"]
    )
    return {
        "warnings": warnings,
        "directories": directories,
        "manifests": manifests,
        "changefiles": changefiles,
        "new_path": str(new_path),
        "intake": intake,
        "other_claims": [
            c for c in claims if c.get("status") not in ("match", "mismatch")
        ],
        "untracked": [os.fsdecode(p) for p in untracked.split(b"\0") if p],
    }


if __name__ == "__main__":
    print(json.dumps(inventory(config.get_options().new_path), indent=2))
