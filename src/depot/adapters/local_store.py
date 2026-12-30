"""Local directory adapter implementing SegmentStore."""

import hashlib
import os
import tempfile
from pathlib import Path
from typing import BinaryIO

from ..ports.segment_store import (
    InvalidKey,
    RangeOutOfBounds,
    SegmentNotFound,
    StorageIOError,
    StoredObject,
    validate_key,
)

CHUNK_BYTES = 1 << 20  # 1 MiB


class LocalSegmentStore:
    """Stores immutable objects as files under a single local directory."""

    def __init__(self, root: Path | str):
        self.root = Path(root).resolve()
        self.root.mkdir(parents=True, exist_ok=True)

    def _path(self, key: str) -> Path:
        clean = validate_key(key)
        target = (self.root / clean).resolve()
        if not target.is_relative_to(self.root):
            raise InvalidKey(f"object key escapes store root: {key!r}")
        return target

    def put(self, key: str, data: bytes | BinaryIO) -> StoredObject:
        clean = validate_key(key)
        target = self._path(clean)
        target.parent.mkdir(parents=True, exist_ok=True)
        digest = hashlib.sha256()
        total = 0
        tmp_path: Path | None = None
        try:
            fd, tmp_name = tempfile.mkstemp(prefix=".part-", dir=target.parent)
            tmp_path = Path(tmp_name)
            with os.fdopen(fd, "wb") as handle:
                if isinstance(data, (bytes, bytearray, memoryview)):
                    view = memoryview(data)
                    digest.update(view)
                    handle.write(view)
                    total = len(view)
                else:
                    while chunk := data.read(CHUNK_BYTES):
                        digest.update(chunk)
                        handle.write(chunk)
                        total += len(chunk)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp_path, target)
            tmp_path = None
        except OSError as error:
            if tmp_path is not None:
                tmp_path.unlink(missing_ok=True)
            raise StorageIOError(f"failed to write {clean}: {error}") from error
        return StoredObject(clean, total, digest.digest())

    def read_range(self, key: str, offset: int, length: int) -> bytes:
        clean = validate_key(key)
        if offset < 0 or length < 0:
            raise RangeOutOfBounds(f"negative range ({offset}, {length}) for {clean}")
        target = self._path(clean)
        try:
            fd = os.open(target, os.O_RDONLY)
        except FileNotFoundError as error:
            raise SegmentNotFound(f"segment not found: {clean}") from error
        except OSError as error:
            raise StorageIOError(f"failed to open {clean}: {error}") from error
        try:
            size = os.fstat(fd).st_size
            if offset > size or offset + length > size:
                raise RangeOutOfBounds(
                    f"range ({offset}, {length}) exceeds size {size} of {clean}"
                )
            if length == 0:
                return b""
            parts: list[bytes] = []
            remaining = length
            pos = offset
            while remaining > 0:
                chunk = os.pread(fd, remaining, pos)
                if not chunk:
                    raise RangeOutOfBounds(
                        f"unexpected EOF reading ({offset}, {length}) from {clean}"
                    )
                parts.append(chunk)
                pos += len(chunk)
                remaining -= len(chunk)
            return parts[0] if len(parts) == 1 else b"".join(parts)
        except OSError as error:
            raise StorageIOError(f"failed to read {clean}: {error}") from error
        finally:
            os.close(fd)

    def delete(self, key: str) -> None:
        target = self._path(key)
        try:
            target.unlink(missing_ok=True)
        except OSError as error:
            raise StorageIOError(f"failed to delete {key}: {error}") from error

    def exists(self, key: str) -> bool:
        return self._path(key).is_file()

    def size(self, key: str) -> int:
        clean = validate_key(key)
        target = self._path(clean)
        try:
            return target.stat().st_size
        except FileNotFoundError as error:
            raise SegmentNotFound(f"segment not found: {clean}") from error
        except OSError as error:
            raise StorageIOError(f"failed to stat {clean}: {error}") from error

    def list_keys(self, prefix: str = "") -> list[str]:
        if prefix:
            if "\x00" in prefix or "\\" in prefix or prefix.startswith("/"):
                raise InvalidKey(f"invalid listing prefix: {prefix!r}")
            if ".." in prefix.split("/"):
                raise InvalidKey(f"invalid listing prefix: {prefix!r}")
        found: list[str] = []
        for path in self.root.rglob("*"):
            if not path.is_file() or path.name.startswith(".part-"):
                continue
            rel = path.relative_to(self.root).as_posix()
            if rel.startswith(prefix):
                found.append(rel)
        found.sort()
        return found
