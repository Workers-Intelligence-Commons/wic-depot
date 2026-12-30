"""Immutable versioned zstd dictionaries stored in SegmentStore."""

import hashlib
import threading
import uuid
from collections.abc import Sequence
from compression import zstd

import psycopg

from ..ports.segment_store import SegmentStore, StorageIOError

DEFAULT_DICT_SIZE = 112_640


class ZstdDictStore:
    """Trains, stores, caches, and verifies versioned zstd dictionaries.

    Shared dictionaries must be trained strictly on verified safe public-domain
    texts so erased passages cannot remain inside dictionary bytes.
    """

    def __init__(self, store: SegmentStore):
        self.store = store
        self._lock = threading.Lock()
        self._cache: dict[int, zstd.ZstdDict] = {}

    def train_and_store(
        self,
        conn: psycopg.Connection,
        samples: Sequence[bytes],
        source_note: str,
        *,
        dict_size: int = DEFAULT_DICT_SIZE,
    ) -> int:
        """Train a zstd dictionary, write it to SegmentStore, then record it in PostgreSQL."""
        if not source_note or not source_note.strip():
            raise ValueError("source_note must document the verified safe public-domain training source")
        if not samples:
            raise ValueError("at least one sample is required to train a zstd dictionary")

        trained = zstd.train_dict(list(samples), dict_size)
        raw = bytes(trained.dict_content)
        object_key = f"dicts/{uuid.uuid4().hex}.zdict"
        # Fixed write order: upload the immutable object before committing its database row.
        stored = self.store.put(object_key, raw)

        with conn.transaction():
            row = conn.execute(
                """
                INSERT INTO zstd_dicts (object_key, byte_size, sha256, source_note)
                VALUES (%s, %s, %s, %s)
                RETURNING id
                """,
                (stored.key, stored.byte_size, stored.sha256, source_note.strip()),
            ).fetchone()
            dict_id = int(row[0])

        with self._lock:
            self._cache[dict_id] = trained
        return dict_id

    def get(self, conn: psycopg.Connection, dict_id: int) -> zstd.ZstdDict:
        """Load a dictionary by id, verifying its SHA-256 against PostgreSQL."""
        with self._lock:
            cached = self._cache.get(dict_id)
            if cached is not None:
                return cached

        row = conn.execute(
            "SELECT object_key, byte_size, sha256 FROM zstd_dicts WHERE id = %s",
            (dict_id,),
        ).fetchone()
        if row is None:
            raise LookupError(f"zstd dictionary {dict_id} not found")
        object_key, byte_size, expected_sha = row[0], int(row[1]), bytes(row[2])
        raw = self.store.read_range(object_key, 0, byte_size)
        actual_sha = hashlib.sha256(raw).digest()
        if actual_sha != expected_sha:
            raise StorageIOError(
                f"zstd dictionary {dict_id} ({object_key}) checksum mismatch"
            )
        parsed = zstd.ZstdDict(raw)
        with self._lock:
            self._cache[dict_id] = parsed
        return parsed

    def compress(
        self,
        conn: psycopg.Connection | None,
        raw: bytes,
        *,
        dict_id: int | None = None,
        level: int = 3,
    ) -> bytes:
        """Compress raw bytes with zstd, optionally using a stored dictionary."""
        if dict_id is None:
            return zstd.compress(raw, level=level)
        if conn is None:
            raise ValueError("a PostgreSQL connection is required to load dict_id")
        return zstd.compress(raw, level=level, zstd_dict=self.get(conn, dict_id))

    def decompress(
        self,
        conn: psycopg.Connection | None,
        payload: bytes,
        codec: str,
        *,
        dict_id: int | None = None,
    ) -> bytes:
        """Decompress stored bytes according to their codec flag."""
        if codec == "none":
            return payload
        if codec != "zstd":
            raise ValueError(f"unsupported codec: {codec!r}")
        if dict_id is None:
            return zstd.decompress(payload)
        if conn is None:
            raise ValueError("a PostgreSQL connection is required to load dict_id")
        return zstd.decompress(payload, zstd_dict=self.get(conn, dict_id))
