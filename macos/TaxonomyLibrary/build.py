# ruff: noqa: INP001
"""Build a local app bundle; does not install it or change file associations."""

import argparse
import plistlib
import subprocess
import tempfile
from pathlib import Path


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--python", type=Path, required=True)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--repository", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    contents = args.output / "Contents"
    executable = contents / "MacOS" / "TaxonomyLibrary"
    executable.parent.mkdir(parents=True, exist_ok=False)
    with tempfile.TemporaryDirectory(prefix="taxonomy-swift-") as cache:
        subprocess.run(
            [
                "swiftc",
                str(Path(__file__).with_name("main.swift")),
                "-o",
                str(executable),
                "-module-cache-path",
                cache,
                "-framework",
                "AppKit",
            ],
            check=True,
        )
    info = {
        "CFBundleIdentifier": "org.hesperomys.library",
        "CFBundleName": "Taxonomy Library",
        "CFBundleExecutable": "TaxonomyLibrary",
        "CFBundlePackageType": "APPL",
        "CFBundleVersion": "1",
        "LSUIElement": True,
        # Resolving a venv's interpreter symlink bypasses its site-packages.
        "TaxonomyPython": str(args.python.absolute()),
        "TaxonomyConfig": str(args.config.resolve()),
        "TaxonomyRepository": str(args.repository.resolve()),
        "CFBundleDocumentTypes": [
            {
                "CFBundleTypeName": "Taxonomy Article",
                "CFBundleTypeRole": "Viewer",
                "LSHandlerRank": "Owner",
                "LSItemContentTypes": ["org.hesperomys.article"],
            }
        ],
        "UTExportedTypeDeclarations": [
            {
                "UTTypeIdentifier": "org.hesperomys.article",
                "UTTypeConformsTo": ["public.json"],
                "UTTypeTagSpecification": {"public.filename-extension": ["taxonomy"]},
            }
        ],
    }
    with (contents / "Info.plist").open("wb") as stream:
        plistlib.dump(info, stream)
    subprocess.run(["codesign", "--force", "--sign", "-", str(args.output)], check=True)


if __name__ == "__main__":
    main()
