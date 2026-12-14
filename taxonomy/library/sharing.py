"""Version-specific download links; no document transfers or catalog writes."""

import unicodedata
from contextlib import closing
from urllib.parse import quote

from taxonomy import config

from .references import FileRef

ONE_WEEK = 7 * 24 * 60 * 60


def download_name(name: str, extension: str) -> str:
    if (
        not name
        or name in (".", "..")
        or any(char in name for char in "/\\")
        or any(ord(char) < 32 or ord(char) == 127 for char in name)
    ):
        raise ValueError("Download name must be a filename without control characters")
    if extension != ".bin" and not name.lower().endswith(extension):
        name += extension
    return name


def share_link(reference: FileRef, *, name: str, expires_in: int = ONE_WEEK) -> str:
    """Sign an exact archived version using the dedicated IAM-user profile."""
    import boto3
    from botocore.config import Config
    from botocore.exceptions import ProfileNotFound

    if type(expires_in) is not int or not 1 <= expires_in <= ONE_WEEK:
        raise ValueError("Link expiry must be between 1 and 604800 seconds")
    if reference.namespace != "objects" or not reference.version_id:
        raise ValueError(
            "Sharing requires an archived document with an exact S3 version"
        )
    name = download_name(name, reference.extension)
    fallback = unicodedata.normalize("NFKD", name).encode("ascii", "ignore").decode()
    fallback = (fallback or "document").replace('"', '\\"')
    disposition = (
        f'attachment; filename="{fallback}"; filename*=UTF-8\'\'{quote(name, safe="")}'
    )

    options = config.get_options()
    if not options.library_bucket or not options.library_share_profile:
        raise ValueError("Configure library_bucket and library_share_profile")
    if not config.is_network_available():
        raise RuntimeError("Network access disabled")
    try:
        session = boto3.Session(
            profile_name=options.library_share_profile,
            region_name=options.library_region,
        )
        credentials = session.get_credentials()
    except ProfileNotFound as exc:
        raise ValueError(
            f"AWS sharing profile {options.library_share_profile!r} was not found. "
            "Configure library_share_profile with a dedicated IAM-user profile. "
            "For a local PDF copy, use Article.export_for_sharing()."
        ) from exc
    if credentials is None:
        raise ValueError(f"No credentials for {options.library_share_profile}")
    frozen = credentials.get_frozen_credentials()
    if frozen.token:
        raise ValueError(
            "Sharing requires a direct IAM-user access key; temporary or assumed-role "
            "credentials can expire before the link. Configure library_share_profile."
        )
    with closing(
        session.client(
            "s3",
            config=Config(signature_version="s3v4"),
            aws_access_key_id=frozen.access_key,
            aws_secret_access_key=frozen.secret_key,
        )
    ) as client:
        return client.generate_presigned_url(
            "get_object",
            Params={
                "Bucket": options.library_bucket,
                "Key": reference.key,
                "VersionId": reference.version_id,
                "ResponseContentDisposition": disposition,
                "ResponseContentType": reference.media_type,
            },
            ExpiresIn=expires_in,
            HttpMethod="GET",
        )
