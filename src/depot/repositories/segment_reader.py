"""Unified ContentReader hiding content_staging vs immutable SegmentStore."""

import threading
from collections import OrderedDict, defaultdict
from collections.abc import Sequence

import psycopg

from .segment_dicts import ZstdDictStore
from ..ports.segment_store import PartNotFound, SegmentStore
from ..telemetry import cache_read

PartKey = tuple[int, int, bytes]  # (owner_id, text_num, raw_sha256)
DEFAULT_CACHE_BYTES = 64 << 20  # 64 MiB
DEFAULT_COALESCE_GAP = 65_536  # 64 KiB
DEFAULT_MAX_COALESCED = 8 << 20  # 8 MiB


class ContentReader:
    """Single read boundary for content parts across staging and immutable segments.

    Maintains a bounded thread-safe LRU cache in RAM and coalesces nearby byte
    ranges within each segment during batched corpus reads.
    """

    def __init__(
        self,
        store: SegmentStore,
        dict_store: ZstdDictStore,
        *,
        cache_bytes: int = DEFAULT_CACHE_BYTES,
    ):
        self.store = store
        self.dict_store = dict_store
        self.cache_bytes = cache_bytes
        self._held_bytes = 0
        self._cache: OrderedDict[PartKey, bytes] = OrderedDict()
        self._global_epoch = 0
        self._text_epochs: dict[tuple[int, int], int] = {}
        self._lock = threading.Lock()

    def _capture_epochs(self, keys: Sequence[PartKey]) -> tuple[int, dict[tuple[int, int], int]]:
        pairs = {(k[0], k[1]) for k in keys}
        with self._lock:
            return self._global_epoch, {p: self._text_epochs.get(p, 0) for p in pairs}

    def _cache_get(self, key: PartKey) -> bytes | None:
        with self._lock:
            value = self._cache.get(key)
            if value is not None:
                self._cache.move_to_end(key)
            return value

    def _cache_put(
        self,
        key: PartKey,
        value: bytes,
        *,
        expected_global_epoch: int | None = None,
        expected_text_epoch: int | None = None,
    ) -> None:
        if len(value) > self.cache_bytes:
            return
        with self._lock:
            if expected_global_epoch is not None and self._global_epoch != expected_global_epoch:
                return
            if expected_text_epoch is not None and self._text_epochs.get((key[0], key[1]), 0) != expected_text_epoch:
                return
            existing = self._cache.pop(key, None)
            if existing is not None:
                self._held_bytes -= len(existing)
            self._cache[key] = value
            self._held_bytes += len(value)
            while self._held_bytes > self.cache_bytes:
                _, evicted = self._cache.popitem(last=False)
                self._held_bytes -= len(evicted)

    def invalidate_text(self, owner_id: int, text_num: int) -> None:
        """Drop all cached parts belonging to one text and bump its invalidation epoch."""
        with self._lock:
            pair = (owner_id, text_num)
            self._text_epochs[pair] = self._text_epochs.get(pair, 0) + 1
            doomed = [key for key in self._cache if key[0] == owner_id and key[1] == text_num]
            for key in doomed:
                self._held_bytes -= len(self._cache.pop(key))

    def clear_cache(self) -> None:
        """Drop every cached part from RAM and bump the global invalidation epoch."""
        with self._lock:
            self._global_epoch += 1
            self._cache.clear()
            self._held_bytes = 0

    def read_part(
        self,
        conn: psycopg.Connection,
        owner_id: int,
        text_num: int,
        sha256: bytes,
    ) -> bytes:
        """Read and decompress one content part by (owner_id, text_num, sha256)."""
        key = (owner_id, text_num, bytes(sha256))
        return self.read_batch(conn, [key])[key]

    def read_batch(
        self,
        conn: psycopg.Connection,
        keys: Sequence[PartKey],
        *,
        coalesce_gap: int = DEFAULT_COALESCE_GAP,
        max_coalesced: int = DEFAULT_MAX_COALESCED,
        ignore_missing: bool = False,
    ) -> dict[PartKey, bytes]:
        """Read and decompress a batch of parts, coalescing nearby segment byte ranges."""
        normalized: list[PartKey] = list(dict.fromkeys((int(o), int(n), bytes(h)) for o, n, h in keys))
        if not normalized:
            return {}

        results: dict[PartKey, bytes] = {}
        missing: list[PartKey] = []
        for key in normalized:
            cached = self._cache_get(key)
            if cached is not None:
                results[key] = cached
            else:
                missing.append(key)

        cache_read(len(results), len(missing))
        if not missing:
            return results

        global_epoch, text_epochs = self._capture_epochs(missing)

        owners = [k[0] for k in missing]
        nums = [k[1] for k in missing]
        hashes = [k[2] for k in missing]

        rows = conn.execute(
            """
            SELECT
                l.owner_id, l.text_num, l.sha256,
                l.storage, l.codec, l.dict_id,
                st.payload,
                s.object_key, l.byte_offset, l.byte_length
            FROM unnest(%s::SMALLINT[], %s::BIGINT[], %s::BYTEA[]) AS q(owner_id, text_num, sha256)
            JOIN content_locations l
              ON l.owner_id = q.owner_id AND l.text_num = q.text_num AND l.sha256 = q.sha256
            LEFT JOIN content_staging st ON l.storage = 'staging' AND st.id = l.staging_id
            LEFT JOIN segments s ON l.storage = 'segment' AND s.id = l.segment_id
            """,
            (owners, nums, hashes),
        ).fetchall()

        found_keys: set[PartKey] = set()
        seg_groups: dict[str, list[tuple[int, int, PartKey, str, int | None]]] = defaultdict(list)

        for owner_id, text_num, sha256, storage, codec, dict_id, staged_payload, object_key, offset, length in rows:
            key = (int(owner_id), int(text_num), bytes(sha256))
            found_keys.add(key)
            did = None if dict_id is None else int(dict_id)
            if storage == "staging":
                if staged_payload is None:
                    raise PartNotFound(f"staged payload missing for part {key[0]}-{key[1]}:{key[2].hex()}")
                raw = self.dict_store.decompress(conn, bytes(staged_payload), codec, dict_id=did)
                results[key] = raw
                self._cache_put(
                    key,
                    raw,
                    expected_global_epoch=global_epoch,
                    expected_text_epoch=text_epochs.get((key[0], key[1]), 0),
                )
            else:
                if object_key is None or offset is None or length is None:
                    raise PartNotFound(f"segment metadata missing for part {key[0]}-{key[1]}:{key[2].hex()}")
                seg_groups[object_key].append((int(offset), int(length), key, codec, did))

        if not ignore_missing:
            for key in missing:
                if key not in found_keys:
                    raise PartNotFound(f"content part not found: {key[0]}-{key[1]}:{key[2].hex()}")

        for object_key, items in seg_groups.items():
            items.sort(key=lambda item: item[0])
            span_start = items[0][0]
            span_end = items[0][0] + items[0][1]
            span_items = [items[0]]
            for item in items[1:]:
                offset, length = item[0], item[1]
                if offset - span_end <= coalesce_gap and (offset + length - span_start) <= max_coalesced:
                    span_items.append(item)
                    span_end = max(span_end, offset + length)
                else:
                    self._fetch_span(conn, object_key, span_start, span_end, span_items, results, global_epoch, text_epochs)
                    span_start, span_end = offset, offset + length
                    span_items = [item]
            self._fetch_span(conn, object_key, span_start, span_end, span_items, results, global_epoch, text_epochs)

        return results

    def _fetch_span(
        self,
        conn: psycopg.Connection,
        object_key: str,
        span_start: int,
        span_end: int,
        span_items: list[tuple[int, int, PartKey, str, int | None]],
        results: dict[PartKey, bytes],
        global_epoch: int,
        text_epochs: dict[tuple[int, int], int],
    ) -> None:
        blob = self.store.read_range(object_key, span_start, span_end - span_start)
        for offset, length, key, codec, dict_id in span_items:
            payload = blob[offset - span_start : offset - span_start + length]
            raw = self.dict_store.decompress(conn, payload, codec, dict_id=dict_id)
            results[key] = raw
            self._cache_put(
                key,
                raw,
                expected_global_epoch=global_epoch,
                expected_text_epoch=text_epochs.get((key[0], key[1]), 0),
            )
