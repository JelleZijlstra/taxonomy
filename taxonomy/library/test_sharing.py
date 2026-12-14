"""Sharing uses synthetic credentials and metadata; never contacts AWS or a live DB."""

from collections.abc import Iterator
from dataclasses import replace
from types import SimpleNamespace
from typing import Any
from unittest.mock import Mock
from urllib.parse import parse_qs, quote, urlparse

import boto3
import pytest
from botocore.config import Config
from botocore.credentials import Credentials
from botocore.exceptions import ProfileNotFound

from taxonomy import config

from .references import FileRef, PDFReference
from .sharing import ONE_WEEK, share_link


@pytest.fixture
def signer(monkeypatch: pytest.MonkeyPatch) -> Iterator[tuple[Mock, Mock, Mock]]:
    # Real SDK signing/encoding, with fake keys and all service requests forbidden.
    client = boto3.client(
        "s3",
        region_name="us-east-1",
        aws_access_key_id="test-access",
        aws_secret_access_key="test-secret",  # noqa: S106 - synthetic signing key
        config=Config(signature_version="s3v4"),
    )
    network = Mock(side_effect=AssertionError("No AWS service requests allowed"))
    monkeypatch.setattr(client, "_make_api_call", network)
    session = Mock()
    session.get_credentials.return_value = Credentials("test-access", "test-secret")
    session.client.return_value = client
    factory = Mock(return_value=session)
    monkeypatch.setattr(boto3, "Session", factory)
    monkeypatch.setattr(
        config, "get_options", lambda: config.Options(library_bucket="test-bucket")
    )
    monkeypatch.setattr(config, "is_network_available", lambda: True)
    yield factory, session, network
    client.close()


def archived() -> FileRef:
    return FileRef("a" * 64, 123, version_id="version+/=", file_id=1)


def test_week_link_signs_exact_version_with_readable_unicode_filename(
    signer: tuple[Mock, Mock, Mock],
) -> None:
    factory, session, network = signer
    name = 'Müller "Mammals" (2026).pdf'
    url = share_link(archived(), name=name)
    parsed = urlparse(url)
    query = parse_qs(parsed.query)
    assert parsed.scheme == "https"
    assert parsed.path.endswith(archived().key)
    assert query["versionId"] == ["version+/="]
    assert query["X-Amz-Expires"] == [str(ONE_WEEK)]
    assert query["X-Amz-Algorithm"] == ["AWS4-HMAC-SHA256"]
    assert "X-Amz-Security-Token" not in query
    assert query["response-content-type"] == ["application/pdf"]
    disposition = query["response-content-disposition"][0]
    assert disposition.startswith(
        'attachment; filename="Muller \\"Mammals\\" (2026).pdf";'
    )
    assert disposition.endswith("filename*=UTF-8''" + quote(name, safe=""))
    factory.assert_called_once_with(
        profile_name="hesperomys-library-share", region_name="us-east-1"
    )
    assert session.client.call_args.kwargs["config"].signature_version == "s3v4"
    network.assert_not_called()


def test_custom_expiry_and_missing_extension(signer: tuple[Mock, Mock, Mock]) -> None:
    query = parse_qs(
        urlparse(share_link(archived(), name="Readable title", expires_in=3600)).query
    )
    assert query["X-Amz-Expires"] == ["3600"]
    assert 'filename="Readable title.pdf"' in query["response-content-disposition"][0]


@pytest.mark.parametrize("expiry", [0, -1, ONE_WEEK + 1, True, 1.5])
def test_reject_invalid_expiry_before_credentials(
    signer: tuple[Mock, Mock, Mock], expiry: Any
) -> None:
    with pytest.raises(ValueError, match="expiry"):
        share_link(archived(), name="paper.pdf", expires_in=expiry)
    signer[0].assert_not_called()


@pytest.mark.parametrize(
    "name",
    [
        "",
        ".",
        "..",
        "../paper.pdf",
        "folder/file.pdf",
        "folder\\file.pdf",
        "bad\r\nheader.pdf",
        "bad\x00.pdf",
    ],
)
def test_reject_unsafe_filename(signer: tuple[Mock, Mock, Mock], name: str) -> None:
    with pytest.raises(ValueError, match="filename"):
        share_link(archived(), name=name)
    signer[0].assert_not_called()


@pytest.mark.parametrize(
    "ref",
    [replace(archived(), version_id=None), replace(archived(), namespace="catalog")],
)
def test_reject_unarchived_files_and_checkpoints(
    signer: tuple[Mock, Mock, Mock], ref: FileRef
) -> None:
    with pytest.raises(ValueError, match="archived document"):
        share_link(ref, name="paper.pdf")
    signer[0].assert_not_called()


def test_temporary_credentials_rejected(signer: tuple[Mock, Mock, Mock]) -> None:
    _, session, network = signer
    session.get_credentials.return_value = Credentials(
        "test-access", "test-secret", "temporary-token"
    )
    with pytest.raises(ValueError, match="direct IAM-user"):
        share_link(archived(), name="paper.pdf")
    session.client.assert_not_called()
    network.assert_not_called()


def test_missing_credentials(signer: tuple[Mock, Mock, Mock]) -> None:
    signer[1].get_credentials.return_value = None
    with pytest.raises(ValueError, match="No credentials"):
        share_link(archived(), name="paper.pdf")
    signer[1].client.assert_not_called()


def test_missing_sharing_profile(signer: tuple[Mock, Mock, Mock]) -> None:
    factory, _, network = signer
    factory.side_effect = ProfileNotFound(profile="hesperomys-library-share")
    with pytest.raises(
        ValueError, match=r"hesperomys-library-share.*export_for_sharing"
    ):
        share_link(archived(), name="paper.pdf")
    factory.assert_called_once()
    network.assert_not_called()


def test_offline_signing_respects_network_setting(
    signer: tuple[Mock, Mock, Mock], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(config, "is_network_available", lambda: False)
    with pytest.raises(RuntimeError, match="Network access disabled"):
        share_link(archived(), name="paper.pdf")
    signer[0].assert_not_called()


def test_article_and_item_file_helpers_need_only_references(
    signer: tuple[Mock, Mock, Mock], monkeypatch: pytest.MonkeyPatch
) -> None:
    from taxonomy.db.models import Article, ItemFile

    from . import integration

    article: Any = SimpleNamespace(
        name="Readable title.pdf", get_pdf_reference=lambda: PDFReference(archived())
    )
    assert parse_qs(urlparse(Article.share_link(article)).query)["X-Amz-Expires"] == [
        str(ONE_WEEK)
    ]
    monkeypatch.setattr(integration, "primary", lambda obj: archived())
    item: Any = SimpleNamespace(filename="Whole volume.pdf")
    assert (
        "Whole%20volume.pdf"
        in parse_qs(urlparse(ItemFile.share_link(item)).query)[
            "response-content-disposition"
        ][0]
    )
    signer[2].assert_not_called()


def test_article_selection_requires_explicit_whole_file_opt_in(
    signer: tuple[Mock, Mock, Mock],
) -> None:
    from taxonomy.db.models import Article

    article: Any = SimpleNamespace(
        name="Chapter.pdf",
        get_pdf_reference=lambda: PDFReference(archived(), 2, 5, ((8, 8),)),
    )
    with pytest.raises(ValueError, match="entire backing PDF"):
        Article.share_link(article)
    signer[0].assert_not_called()
    query = parse_qs(urlparse(Article.share_link(article, whole_file=True)).query)
    assert "whole source" in query["response-content-disposition"][0]
    assert query["versionId"] == [archived().version_id]


def test_unmanaged_models_rejected(
    signer: tuple[Mock, Mock, Mock], monkeypatch: pytest.MonkeyPatch
) -> None:
    from taxonomy.db.models import Article, ItemFile

    from . import integration

    article: Any = SimpleNamespace(get_pdf_reference=lambda: None)
    with pytest.raises(ValueError, match="no managed PDF"):
        Article.share_link(article)
    monkeypatch.setattr(integration, "primary", lambda obj: None)
    item: Any = SimpleNamespace(filename="missing.pdf")
    with pytest.raises(ValueError, match="no managed file"):
        ItemFile.share_link(item)
    signer[0].assert_not_called()
