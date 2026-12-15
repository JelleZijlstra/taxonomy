"""Authorize a temporary Full Dropbox app; only read remote account/metadata."""

import argparse
import getpass
import json
import os
from pathlib import Path

import dropbox


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--output",
        type=Path,
        default=Path.home() / ".config/hesperomys/dropbox-migration.json",
    )
    parser.add_argument(
        "--existing", type=Path, default=Path.home() / ".config/hesperomys/dropbox.json"
    )
    args = parser.parse_args()
    if args.output.exists():
        parser.error("Output already exists; refusing to overwrite credentials")
    expected = json.loads(args.existing.read_text())["account_id"]
    key = input("Temporary Full Dropbox app key: ").strip()
    scopes = ["account_info.read", "files.metadata.read", "files.content.write"]
    flow = dropbox.DropboxOAuth2FlowNoRedirect(
        key, token_access_type="offline", scope=scopes, use_pkce=True  # noqa: S106
    )
    print("Open this URL and authorize the temporary migration app:\n" + flow.start())
    result = flow.finish(getpass.getpass("Authorization code (hidden): ").strip())
    if not result.refresh_token:
        raise ValueError("Authorization did not return a refresh token")
    granted = result.scope.split() if isinstance(result.scope, str) else result.scope
    if not set(scopes).issubset(granted or ()):
        raise ValueError("Authorization did not grant all required scopes")
    with dropbox.Dropbox(
        app_key=key, oauth2_refresh_token=result.refresh_token
    ) as client:
        account = client.users_get_current_account()
        if account.account_id != expected or account.account_id != result.account_id:
            raise ValueError("Account differs from the existing backup authorization")
        for path in ("/c", "/data/item_file", "/Apps/Hesperomys Library Backup"):
            meta = client.files_get_metadata(path)
            if not isinstance(meta, dropbox.files.FolderMetadata):
                raise TypeError(f"Expected a folder: {path}")
            print(f"Read access confirmed: {path}")
    args.output.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    descriptor = os.open(args.output, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, "w") as stream:
        json.dump(
            {
                "app_key": key,
                "refresh_token": result.refresh_token,
                "account_id": account.account_id,
            },
            stream,
            indent=2,
        )
        stream.write("\n")
    print(f"Credentials saved to {args.output}")
    print("Refresh-token authentication and account match: OK")
    print("No files uploaded, copied, moved, modified, or deleted in Dropbox.")


if __name__ == "__main__":
    main()
