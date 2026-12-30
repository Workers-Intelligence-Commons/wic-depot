"""SegmentStore port contract, key validation, and typed storage failures."""

from typing import BinaryIO, NamedTuple, Protocol, runtime_checkable


class StorageError(Exception):
    """Base failure for immutable object storage operations."""


class SegmentNotFound(StorageError):
    """The requested object key does not exist in the store."""


class PartNotFound(StorageError):
    """The requested content part does not exist in staging or segments."""


class InvalidKey(StorageError):
    """The object key violates the SegmentStore key rules."""


class RangeOutOfBounds(StorageError):
    """The requested byte range is negative or extends past the object size."""


class VersioningEnabledError(StorageError):
    """An S3 segment bucket has object versioning enabled."""


class StorageIOError(StorageError):
    """The underlying filesystem or S3 backend failed an operation."""


class StoredObject(NamedTuple):
    key: str
    byte_size: int
    sha256: bytes


def validate_key(key: str) -> str:
    """Validate and return a normalized relative POSIX-style object key."""
    if not isinstance(key, str) or not key:
        raise InvalidKey("object key must be a non-empty string")
    if "\x00" in key or "\\" in key:
        raise InvalidKey(f"object key contains forbidden character: {key!r}")
    if key.startswith("/") or key.endswith("/"):
        raise InvalidKey(f"object key must not start or end with '/': {key!r}")
    parts = key.split("/")
    if any(part in ("", ".", "..") for part in parts):
        raise InvalidKey(f"object key contains invalid path segment: {key!r}")
    return key


@runtime_checkable
class SegmentStore(Protocol):
    """Port for immutable segment objects, zstd dictionaries, and binary caches."""

    def put(self, key: str, data: bytes | BinaryIO) -> StoredObject:
        """Write a complete immutable object and return its size and SHA-256."""
        ...

    def read_range(self, key: str, offset: int, length: int) -> bytes:
        """Read exactly length bytes starting at offset from an immutable object."""
        ...

    def delete(self, key: str) -> None:
        """Delete an object idempotently."""
        ...

    def exists(self, key: str) -> bool:
        """Return whether an object exists under key."""
        ...

    def size(self, key: str) -> int:
        """Return the byte size of an object under key, raising SegmentNotFound if missing."""
        ...

    def list_keys(self, prefix: str = "") -> list[str]:
        """List stored object keys starting with prefix in sorted order."""
        ...
