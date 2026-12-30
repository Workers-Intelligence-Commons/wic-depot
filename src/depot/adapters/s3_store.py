"""Self-hosted S3-compatible adapter implementing SegmentStore."""

import hashlib
from dataclasses import dataclass
from typing import BinaryIO

import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

from ..ports.segment_store import (
    InvalidKey,
    RangeOutOfBounds,
    SegmentNotFound,
    StorageIOError,
    StoredObject,
    VersioningEnabledError,
    validate_key,
)


@dataclass(frozen=True)
class S3Config:
    endpoint_url: str
    bucket: str
    access_key: str
    secret_key: str
    region: str = "us-east-1"
    prefix: str = ""
    multipart_threshold: int = 32 << 20


class S3SegmentStore:
    """Stores immutable objects in an S3-compatible bucket (RustFS, Garage, SeaweedFS)."""

    def __init__(self, config: S3Config):
        self.config = config
        clean_prefix = config.prefix.strip("/")
        self._prefix = f"{clean_prefix}/" if clean_prefix else ""
        self._client = boto3.client(
            "s3",
            endpoint_url=config.endpoint_url,
            aws_access_key_id=config.access_key,
            aws_secret_access_key=config.secret_key,
            region_name=config.region,
            config=Config(s3={"addressing_style": "path"}, signature_version="s3v4"),
        )

    def _error_code(self, error: ClientError) -> tuple[str, int | None]:
        response = error.response or {}
        code = str(response.get("Error", {}).get("Code", ""))
        status = response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        return code, status

    def ensure_bucket_exists(self) -> None:
        """Create the configured S3 bucket if it does not exist yet."""
        try:
            self._client.head_bucket(Bucket=self.config.bucket)
            return
        except ClientError as error:
            code, status = self._error_code(error)
            if status != 404 and code not in ("404", "NoSuchBucket", "NotFound"):
                raise StorageIOError(f"failed to check bucket {self.config.bucket!r}: {error}") from error
        except BotoCoreError as error:
            raise StorageIOError(f"failed to check bucket {self.config.bucket!r}: {error}") from error

        kwargs: dict = {"Bucket": self.config.bucket}
        if self.config.region and self.config.region != "us-east-1":
            kwargs["CreateBucketConfiguration"] = {"LocationConstraint": self.config.region}
        try:
            self._client.create_bucket(**kwargs)
        except ClientError as error:
            code, status = self._error_code(error)
            if code in ("BucketAlreadyOwnedByYou", "BucketAlreadyExists") or status == 409:
                return
            raise StorageIOError(f"failed to create bucket {self.config.bucket!r}: {error}") from error
        except BotoCoreError as error:
            raise StorageIOError(f"failed to create bucket {self.config.bucket!r}: {error}") from error

    def assert_versioning_disabled(self) -> None:
        """Raise VersioningEnabledError if the segment bucket keeps old object versions."""
        try:
            response = self._client.get_bucket_versioning(Bucket=self.config.bucket)
        except ClientError as error:
            code, status = self._error_code(error)
            # Some S3-compatible servers return 501/NotImplemented when versioning is unsupported.
            if status == 501 or code in ("NotImplemented", "UnsupportedOperation"):
                return
            raise StorageIOError(f"failed to check bucket versioning: {error}") from error
        except BotoCoreError as error:
            raise StorageIOError(f"failed to check bucket versioning: {error}") from error

        status = response.get("Status")
        if status in ("Enabled", "Suspended"):
            raise VersioningEnabledError(
                f"S3 bucket {self.config.bucket!r} has object versioning {status.lower()}; "
                "disable versioning so deleted segments do not leave old versions behind"
            )

    @staticmethod
    def _read_chunk(stream: BinaryIO, target_size: int) -> bytes:
        buf = bytearray()
        while len(buf) < target_size:
            piece = stream.read(target_size - len(buf))
            if not piece:
                break
            buf.extend(piece)
        return bytes(buf)

    def put(self, key: str, data: bytes | BinaryIO) -> StoredObject:
        clean = validate_key(key)
        full_key = f"{self._prefix}{clean}"
        if isinstance(data, (bytes, bytearray, memoryview)):
            raw = bytes(data)
            digest = hashlib.sha256(raw).digest()
            try:
                if len(raw) > self.config.multipart_threshold:
                    self._put_multipart_bytes(full_key, raw)
                else:
                    self._client.put_object(Bucket=self.config.bucket, Key=full_key, Body=raw)
            except (ClientError, BotoCoreError) as error:
                raise StorageIOError(f"failed to upload {clean}: {error}") from error
            return StoredObject(clean, len(raw), digest)

        part_size = max(5 << 20, self.config.multipart_threshold // 2)
        first = self._read_chunk(data, part_size)
        try:
            if len(first) < part_size:
                digest = hashlib.sha256(first).digest()
                self._client.put_object(Bucket=self.config.bucket, Key=full_key, Body=first)
                return StoredObject(clean, len(first), digest)
            total_size, digest = self._put_multipart_stream(full_key, first, data, part_size)
            return StoredObject(clean, total_size, digest)
        except (ClientError, BotoCoreError) as error:
            raise StorageIOError(f"failed to upload {clean}: {error}") from error

    def _put_multipart_bytes(self, full_key: str, raw: bytes) -> None:
        part_size = max(5 << 20, self.config.multipart_threshold // 2)
        created = self._client.create_multipart_upload(Bucket=self.config.bucket, Key=full_key)
        upload_id = created["UploadId"]
        parts = []
        try:
            for index, start in enumerate(range(0, len(raw), part_size), start=1):
                chunk = raw[start : start + part_size]
                resp = self._client.upload_part(
                    Bucket=self.config.bucket,
                    Key=full_key,
                    PartNumber=index,
                    UploadId=upload_id,
                    Body=chunk,
                )
                parts.append({"ETag": resp["ETag"], "PartNumber": index})
            self._client.complete_multipart_upload(
                Bucket=self.config.bucket,
                Key=full_key,
                UploadId=upload_id,
                MultipartUpload={"Parts": parts},
            )
        except BaseException:
            try:
                self._client.abort_multipart_upload(
                    Bucket=self.config.bucket, Key=full_key, UploadId=upload_id
                )
            except (ClientError, BotoCoreError):
                pass
            raise

    def _put_multipart_stream(
        self,
        full_key: str,
        first_chunk: bytes,
        stream: BinaryIO,
        part_size: int,
    ) -> tuple[int, bytes]:
        created = self._client.create_multipart_upload(Bucket=self.config.bucket, Key=full_key)
        upload_id = created["UploadId"]
        hasher = hashlib.sha256()
        total_size = 0
        parts = []
        index = 1
        chunk: bytes | None = first_chunk
        try:
            while chunk:
                hasher.update(chunk)
                total_size += len(chunk)
                resp = self._client.upload_part(
                    Bucket=self.config.bucket,
                    Key=full_key,
                    PartNumber=index,
                    UploadId=upload_id,
                    Body=chunk,
                )
                parts.append({"ETag": resp["ETag"], "PartNumber": index})
                index += 1
                chunk = self._read_chunk(stream, part_size)
            self._client.complete_multipart_upload(
                Bucket=self.config.bucket,
                Key=full_key,
                UploadId=upload_id,
                MultipartUpload={"Parts": parts},
            )
            return total_size, hasher.digest()
        except BaseException:
            try:
                self._client.abort_multipart_upload(
                    Bucket=self.config.bucket, Key=full_key, UploadId=upload_id
                )
            except (ClientError, BotoCoreError):
                pass
            raise

    def read_range(self, key: str, offset: int, length: int) -> bytes:
        clean = validate_key(key)
        if offset < 0 or length < 0:
            raise RangeOutOfBounds(f"negative range ({offset}, {length}) for {clean}")
        full_key = f"{self._prefix}{clean}"
        if length == 0:
            try:
                head = self._client.head_object(Bucket=self.config.bucket, Key=full_key)
            except ClientError as error:
                code, status = self._error_code(error)
                if status == 404 or code in ("404", "NoSuchKey", "NotFound"):
                    raise SegmentNotFound(f"segment not found: {clean}") from error
                raise StorageIOError(f"failed to stat {clean}: {error}") from error
            except BotoCoreError as error:
                raise StorageIOError(f"failed to stat {clean}: {error}") from error
            size = int(head["ContentLength"])
            if offset > size:
                raise RangeOutOfBounds(f"offset {offset} exceeds size {size} of {clean}")
            return b""

        range_header = f"bytes={offset}-{offset + length - 1}"
        try:
            response = self._client.get_object(
                Bucket=self.config.bucket,
                Key=full_key,
                Range=range_header,
            )
            body = response["Body"].read()
        except ClientError as error:
            code, status = self._error_code(error)
            if status == 404 or code in ("404", "NoSuchKey", "NotFound"):
                raise SegmentNotFound(f"segment not found: {clean}") from error
            if status == 416 or code in ("416", "InvalidRange"):
                raise RangeOutOfBounds(f"range ({offset}, {length}) out of bounds for {clean}") from error
            raise StorageIOError(f"failed to read {clean}: {error}") from error
        except BotoCoreError as error:
            raise StorageIOError(f"failed to read {clean}: {error}") from error

        if len(body) != length:
            raise RangeOutOfBounds(
                f"expected {length} bytes at offset {offset} from {clean}, got {len(body)}"
            )
        return body

    def delete(self, key: str) -> None:
        clean = validate_key(key)
        full_key = f"{self._prefix}{clean}"
        try:
            self._client.delete_object(Bucket=self.config.bucket, Key=full_key)
        except (ClientError, BotoCoreError) as error:
            raise StorageIOError(f"failed to delete {clean}: {error}") from error

    def exists(self, key: str) -> bool:
        clean = validate_key(key)
        full_key = f"{self._prefix}{clean}"
        try:
            self._client.head_object(Bucket=self.config.bucket, Key=full_key)
            return True
        except ClientError as error:
            code, status = self._error_code(error)
            if status == 404 or code in ("404", "NoSuchKey", "NotFound"):
                return False
            raise StorageIOError(f"failed to stat {clean}: {error}") from error
        except BotoCoreError as error:
            raise StorageIOError(f"failed to stat {clean}: {error}") from error

    def size(self, key: str) -> int:
        clean = validate_key(key)
        full_key = f"{self._prefix}{clean}"
        try:
            head = self._client.head_object(Bucket=self.config.bucket, Key=full_key)
            return int(head["ContentLength"])
        except ClientError as error:
            code, status = self._error_code(error)
            if status == 404 or code in ("404", "NoSuchKey", "NotFound"):
                raise SegmentNotFound(f"segment not found: {clean}") from error
            raise StorageIOError(f"failed to stat {clean}: {error}") from error
        except BotoCoreError as error:
            raise StorageIOError(f"failed to stat {clean}: {error}") from error

    def list_keys(self, prefix: str = "") -> list[str]:
        if prefix:
            if "\x00" in prefix or "\\" in prefix or prefix.startswith("/"):
                raise InvalidKey(f"invalid listing prefix: {prefix!r}")
            if ".." in prefix.split("/"):
                raise InvalidKey(f"invalid listing prefix: {prefix!r}")
        full_prefix = f"{self._prefix}{prefix}"
        found: list[str] = []
        try:
            paginator = self._client.get_paginator("list_objects_v2")
            for page in paginator.paginate(Bucket=self.config.bucket, Prefix=full_prefix):
                for item in page.get("Contents", []):
                    key = item["Key"]
                    if self._prefix and key.startswith(self._prefix):
                        key = key[len(self._prefix) :]
                    found.append(key)
        except (ClientError, BotoCoreError) as error:
            raise StorageIOError(f"failed to list keys with prefix {prefix!r}: {error}") from error
        found.sort()
        return found
