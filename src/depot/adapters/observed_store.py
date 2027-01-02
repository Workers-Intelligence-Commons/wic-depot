"""SegmentStore that times and traces each call to the store it wraps."""

from typing import BinaryIO

from ..ports.segment_store import SegmentStore, StoredObject
from ..telemetry import call


class ObservedSegmentStore:
    def __init__(self, store: SegmentStore):
        self._store = store

    def put(self, key: str, data: bytes | BinaryIO) -> StoredObject:
        with call("storage", "put"):
            return self._store.put(key, data)

    def read_range(self, key: str, offset: int, length: int) -> bytes:
        with call("storage", "read_range"):
            return self._store.read_range(key, offset, length)

    def delete(self, key: str) -> None:
        with call("storage", "delete"):
            self._store.delete(key)

    def exists(self, key: str) -> bool:
        with call("storage", "exists"):
            return self._store.exists(key)

    def size(self, key: str) -> int:
        with call("storage", "size"):
            return self._store.size(key)

    def list_keys(self, prefix: str = "") -> list[str]:
        with call("storage", "list_keys"):
            return self._store.list_keys(prefix)
