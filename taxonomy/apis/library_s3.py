"""Version-specific S3 archive access. There is deliberately no delete method."""

import base64
import hashlib
from dataclasses import replace
from pathlib import Path
from typing import Any

from botocore.exceptions import ClientError

from taxonomy.library.io import receive
from taxonomy.library.references import FileRef, IntegrityError, verify


class S3Archive:
    def __init__(self, client: Any, bucket: str) -> None:
        self.client = client
        self.bucket = bucket

    def close(self) -> None:
        self.client.close()

    def list_checkpoints(
        self, *, limit: int = 100, key_marker: str = "", version_marker: str = ""
    ) -> dict[str, Any]:
        """One bounded page, including exact versions; never enumerate implicitly."""
        if not 1 <= limit <= 1000:
            raise ValueError("S3 listing limit must be between 1 and 1000")
        args: dict[str, Any] = {
            "Bucket": self.bucket,
            "Prefix": "catalog/",
            "MaxKeys": limit,
        }
        if key_marker:
            args["KeyMarker"] = key_marker
        if version_marker:
            args["VersionIdMarker"] = version_marker
        response = self.client.list_object_versions(**args)
        return {
            "checkpoints": [
                {
                    "sha256": value["Key"].rsplit("/", 1)[-1],
                    "size_bytes": value["Size"],
                    "version_id": value["VersionId"],
                    "key": value["Key"],
                    "created_at": value["LastModified"].isoformat(),
                }
                for value in response.get("Versions", [])
            ],
            "more": response.get("IsTruncated", False),
            "key_marker": response.get("NextKeyMarker", ""),
            "version_marker": response.get("NextVersionIdMarker", ""),
        }

    def download(
        self, reference: FileRef, target: Path | None, *, min_free_bytes: int = 0
    ) -> None:
        if not reference.version_id:
            raise ValueError("Exact S3 version required")
        response = self.client.get_object(
            Bucket=self.bucket, Key=reference.key, VersionId=reference.version_id
        )
        try:
            receive(
                response["Body"].iter_chunks(chunk_size=1024 * 1024),
                reference,
                target,
                min_free_bytes=min_free_bytes,
            )
        finally:
            response["Body"].close()

    def stat(self, reference: FileRef, *, checksum: str | None = None) -> None:
        if not reference.version_id:
            raise ValueError("Exact S3 version required")
        try:
            data = self.client.head_object(
                Bucket=self.bucket,
                Key=reference.key,
                VersionId=reference.version_id,
                **({"ChecksumMode": "ENABLED"} if checksum is not None else {}),
            )
        except ClientError as exc:
            if exc.response["Error"]["Code"] in ("NoSuchKey", "NoSuchVersion", "404"):
                raise IntegrityError("Exact archived S3 version is missing") from exc
            raise
        if (
            data["ContentLength"] != reference.size_bytes
            or data.get("ObjectLockLegalHoldStatus") != "ON"
        ):
            raise IntegrityError("S3 size or legal hold differs")
        if checksum is not None and data.get("ChecksumSHA256") != checksum:
            raise IntegrityError(
                "S3 checksum differs or is unavailable; check the multipart layout"
            )

    def upload(
        self, reference: FileRef, path: Path, *, part_size: int = 16 * 1024**2
    ) -> str:
        verify(path, reference)
        if part_size < 5 * 1024**2:
            raise ValueError("S3 multipart parts must be at least 5 MiB")
        # Stay below S3's 10,000-part maximum for large documents.
        part_size = max(part_size, (reference.size_bytes + 9998) // 9999)
        common = {"Bucket": self.bucket, "Key": reference.key}
        expected_checksum = base64.b64encode(bytes.fromhex(reference.sha256)).decode()
        # Adopt uploads completed before a crash without sending their bytes again.
        try:
            existing = self.client.head_object(**common)
        except ClientError as exc:
            if exc.response["Error"]["Code"] not in ("404", "NoSuchKey", "NotFound"):
                raise
        else:
            version = existing.get("VersionId")
            if not version or version == "null":
                raise IntegrityError("S3 did not return a version ID")
            if reference.size_bytes > part_size:
                composite = hashlib.sha256()
                count = 0
                with path.open("rb") as stream:
                    while chunk := stream.read(part_size):
                        composite.update(hashlib.sha256(chunk).digest())
                        count += 1
                expected_checksum = (
                    base64.b64encode(composite.digest()).decode() + f"-{count}"
                )
            self.stat(
                replace(reference, version_id=version), checksum=expected_checksum
            )
            verify(path, reference)
            return version
        try:
            if reference.size_bytes <= part_size:
                with path.open("rb") as stream:
                    response = self.client.put_object(
                        **common,
                        Body=stream,
                        ContentType=reference.media_type,
                        ObjectLockLegalHoldStatus="ON",
                        IfNoneMatch="*",
                        ChecksumSHA256=expected_checksum,
                    )
            else:
                upload = self.client.create_multipart_upload(
                    **common,
                    ContentType=reference.media_type,
                    ObjectLockLegalHoldStatus="ON",
                    ChecksumAlgorithm="SHA256",
                )
                upload_id = upload["UploadId"]
                try:
                    parts: list[dict[str, object]] = []
                    composite = hashlib.sha256()
                    with path.open("rb") as stream:
                        while chunk := stream.read(part_size):
                            number = len(parts) + 1
                            part_digest = hashlib.sha256(chunk).digest()
                            composite.update(part_digest)
                            checksum = base64.b64encode(part_digest).decode()
                            result = self.client.upload_part(
                                **common,
                                UploadId=upload_id,
                                PartNumber=number,
                                Body=chunk,
                                ChecksumSHA256=checksum,
                            )
                            parts.append(
                                {
                                    "PartNumber": number,
                                    "ETag": result["ETag"],
                                    "ChecksumSHA256": checksum,
                                }
                            )
                    # S3's SHA-256 multipart checksum hashes the binary part
                    # digests, then appends the part count (not the file SHA).
                    expected_checksum = (
                        base64.b64encode(composite.digest()).decode() + f"-{len(parts)}"
                    )
                    verify(path, reference)
                    response = self.client.complete_multipart_upload(
                        **common,
                        UploadId=upload_id,
                        MultipartUpload={"Parts": parts},
                        IfNoneMatch="*",
                    )
                except BaseException:
                    try:
                        self.client.abort_multipart_upload(**common, UploadId=upload_id)
                    except ClientError:
                        # Preserve the upload failure, including a completion
                        # conflict that can be adopted below. Incomplete parts
                        # can be cleaned up by the bucket's multipart lifecycle.
                        pass
                    raise
            version = response["VersionId"]
        except ClientError as exc:
            if exc.response["Error"]["Code"] != "PreconditionFailed":
                raise
            # A crash can leave a completed upload with no local receipt.
            version = self.client.head_object(**common)["VersionId"]
        if not version or version == "null":
            raise IntegrityError("S3 did not return a version ID")
        archived = replace(reference, version_id=version)
        # Includes duplicate adoption: never trust the hash in the key alone.
        self.stat(archived, checksum=expected_checksum)
        verify(path, reference)
        return version
