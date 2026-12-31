"""Staging writes, dedicated media segments, export_key-sorted compaction, and L0->L1 merge."""

import hashlib
import uuid
from collections import defaultdict

import psycopg

from .segment_dicts import ZstdDictStore
from .segment_reader import DEFAULT_MAX_COALESCED
from ..ports.segment_store import SegmentStore

DEFAULT_TARGET_BYTES = 64 << 20  # 64 MiB
DEFAULT_MAX_BYTES = 128 << 20  # 128 MiB
DEFAULT_MERGE_GAP = 65_536  # 64 KiB


class _CompactionRace(Exception):
    """Raised when a concurrent erasure deleted a part during segment upload."""


class _DuplicateDedicatedPart(Exception):
    """Raised when a concurrent write inserted the same dedicated part first."""


def stage_part(
    cur: psycopg.Cursor,
    *,
    owner_id: int,
    text_num: int,
    export_key: int,
    raw_data: bytes,
    codec: str = "zstd",
    dict_store: ZstdDictStore | None = None,
    dict_id: int | None = None,
    conn_for_dict: psycopg.Connection | None = None,
) -> tuple[bytes, int]:
    """Write a small content part into content_staging and content_locations in the caller's tx.

    Returns (raw_sha256, raw_byte_length). Reuses an existing identical part for the same text.
    """
    if codec not in ("none", "zstd"):
        raise ValueError(f"unsupported codec: {codec!r}")
    sha256 = hashlib.sha256(raw_data).digest()
    raw_len = len(raw_data)

    existing = cur.execute(
        """
        SELECT raw_bytes FROM content_locations
        WHERE owner_id = %s AND text_num = %s AND sha256 = %s
        """,
        (owner_id, text_num, sha256),
    ).fetchone()
    if existing is not None:
        return sha256, int(existing[0])

    if codec == "zstd":
        if dict_store is None:
            from compression import zstd

            payload = zstd.compress(raw_data, level=3)
        else:
            payload = dict_store.compress(conn_for_dict, raw_data, dict_id=dict_id)
    else:
        payload = raw_data

    row = cur.execute(
        """
        INSERT INTO content_staging (
            owner_id, text_num, export_key, sha256, codec, dict_id, payload, raw_bytes
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (owner_id, text_num, sha256) DO NOTHING
        RETURNING id
        """,
        (owner_id, text_num, export_key, sha256, codec, dict_id if codec == "zstd" else None, payload, raw_len),
    ).fetchone()
    if row is None:
        row = cur.execute(
            """
            SELECT id FROM content_staging
            WHERE owner_id = %s AND text_num = %s AND sha256 = %s
            """,
            (owner_id, text_num, sha256),
        ).fetchone()
    staging_id = int(row[0])

    cur.execute(
        """
        INSERT INTO content_locations (
            owner_id, text_num, sha256, export_key, storage, staging_id,
            segment_id, byte_offset, byte_length, raw_bytes, codec, dict_id
        )
        VALUES (%s, %s, %s, %s, 'staging', %s, NULL, NULL, NULL, %s, %s, %s)
        ON CONFLICT (owner_id, text_num, sha256) DO NOTHING
        """,
        (owner_id, text_num, sha256, export_key, staging_id, raw_len, codec, dict_id if codec == "zstd" else None),
    )
    return sha256, raw_len


def write_dedicated_segment(
    conn: psycopg.Connection,
    store: SegmentStore,
    *,
    owner_id: int,
    text_num: int,
    export_key: int,
    data: bytes,
    codec: str = "none",
    dict_id: int | None = None,
    raw_bytes: int | None = None,
    raw_sha256: bytes | None = None,
    uploaded_keys: list[str] | None = None,
) -> tuple[bytes, int, int]:
    """Write a large media part directly into its own immutable segment.

    Follows fixed write order: put the segment in SegmentStore before committing
    PostgreSQL pointers. Deduplicates before upload and cleans up on conflict.
    Returns (raw_sha256, raw_bytes, segment_id).
    """
    if codec not in ("none", "zstd"):
        raise ValueError(f"unsupported codec: {codec!r}")
    sha = raw_sha256 if raw_sha256 is not None else hashlib.sha256(data).digest()
    raw_len = raw_bytes if raw_bytes is not None else len(data)

    existing = conn.execute(
        """
        SELECT segment_id, raw_bytes FROM content_locations
        WHERE owner_id = %s AND text_num = %s AND sha256 = %s
        """,
        (owner_id, text_num, sha),
    ).fetchone()
    if existing is not None and existing[0] is not None:
        return sha, int(existing[1]), int(existing[0])

    object_key = f"segments/dedicated/{uuid.uuid4().hex}.pack"
    stored = store.put(object_key, data)

    try:
        with conn.transaction():
            seg_row = conn.execute(
                """
                INSERT INTO segments (
                    object_key, level, min_export_key, max_export_key,
                    byte_size, part_count, sha256, dedicated, state
                )
                VALUES (%s, 0, %s, %s, %s, 1, %s, TRUE, 'active')
                RETURNING id
                """,
                (stored.key, export_key, export_key, stored.byte_size, stored.sha256),
            ).fetchone()
            segment_id = int(seg_row[0])
            res = conn.execute(
                """
                INSERT INTO content_locations (
                    owner_id, text_num, sha256, export_key, storage, staging_id,
                    segment_id, byte_offset, byte_length, raw_bytes, codec, dict_id
                )
                VALUES (%s, %s, %s, %s, 'segment', NULL, %s, 0, %s, %s, %s, %s)
                ON CONFLICT (owner_id, text_num, sha256) DO NOTHING
                """,
                (owner_id, text_num, sha, export_key, segment_id, stored.byte_size, raw_len, codec, dict_id),
            )
            if int(res.rowcount or 0) == 0:
                raise _DuplicateDedicatedPart()
    except _DuplicateDedicatedPart:
        store.delete(stored.key)
        winner = conn.execute(
            """
            SELECT segment_id, raw_bytes FROM content_locations
            WHERE owner_id = %s AND text_num = %s AND sha256 = %s
            """,
            (owner_id, text_num, sha),
        ).fetchone()
        if winner is None:
            raise
        return sha, int(winner[1]), int(winner[0] or 0)
    except BaseException:
        store.delete(stored.key)
        raise

    if uploaded_keys is not None:
        uploaded_keys.append(stored.key)
    return sha, raw_len, segment_id


def compact_staging(
    conn: psycopg.Connection,
    store: SegmentStore,
    *,
    target_bytes: int = DEFAULT_TARGET_BYTES,
    max_bytes: int = DEFAULT_MAX_BYTES,
    min_bytes: int = 0,
) -> list[int]:
    """Pack content_staging rows into export_key-sorted immutable level-0 segments.

    Follows fixed write order: put each sealed segment in SegmentStore before
    updating content_locations and deleting compacted staging rows in PostgreSQL.
    Returns the IDs of newly created segments.
    """
    total_pending = int(
        conn.execute("SELECT COALESCE(SUM(octet_length(payload)), 0) FROM content_staging").fetchone()[0]
    )
    if total_pending < min_bytes:
        return []

    meta_rows = conn.execute(
        """
        SELECT id, owner_id, text_num, export_key, sha256, octet_length(payload)
        FROM content_staging
        ORDER BY export_key, owner_id, text_num, sha256
        LIMIT 50000
        """
    ).fetchall()
    if not meta_rows:
        return []

    batches: list[list[tuple]] = []
    current: list[tuple] = []
    current_size = 0
    for row in meta_rows:
        payload_len = int(row[5])
        if current and (current_size + payload_len > max_bytes or current_size >= target_bytes):
            batches.append(current)
            current = []
            current_size = 0
        current.append(row)
        current_size += payload_len
    if current:
        batches.append(current)

    created_ids: list[int] = []
    for batch in batches:
        staging_ids = [int(r[0]) for r in batch]
        payload_by_id = {
            int(sid): bytes(pl)
            for sid, pl in conn.execute(
                "SELECT id, payload FROM content_staging WHERE id = ANY(%s)",
                (staging_ids,),
            ).fetchall()
        }
        if len(payload_by_id) != len(batch):
            continue
        buf = bytearray()
        entries = []
        for staging_id, owner_id, text_num, export_key, sha256, _plen in batch:
            raw_payload = payload_by_id[int(staging_id)]
            offset = len(buf)
            buf.extend(raw_payload)
            entries.append((int(staging_id), int(owner_id), int(text_num), bytes(sha256), offset, len(raw_payload)))

        min_key = int(batch[0][3])
        max_key = int(batch[-1][3])
        object_key = f"segments/l0/{uuid.uuid4().hex}.pack"
        # Fixed write order: upload segment before committing pointers in PostgreSQL.
        stored = store.put(object_key, buf)

        try:
            with conn.transaction():
                seg_row = conn.execute(
                    """
                    INSERT INTO segments (
                        object_key, level, min_export_key, max_export_key,
                        byte_size, part_count, sha256, dedicated, state
                    )
                    VALUES (%s, 0, %s, %s, %s, %s, %s, FALSE, 'active')
                    RETURNING id
                    """,
                    (stored.key, min_key, max_key, stored.byte_size, len(entries), stored.sha256),
                ).fetchone()
                segment_id = int(seg_row[0])
                updated_count = 0
                with conn.cursor() as cur:
                    for staging_id, owner_id, text_num, sha256, offset, length in entries:
                        cur.execute(
                            """
                            UPDATE content_locations
                            SET storage = 'segment',
                                staging_id = NULL,
                                segment_id = %s,
                                byte_offset = %s,
                                byte_length = %s
                            WHERE owner_id = %s AND text_num = %s AND sha256 = %s
                              AND storage = 'staging' AND staging_id = %s
                            """,
                            (segment_id, offset, length, owner_id, text_num, sha256, staging_id),
                        )
                        updated_count += int(cur.rowcount or 0)
                    if updated_count < len(entries):
                        raise _CompactionRace()
                    cur.execute(
                        "DELETE FROM content_staging WHERE id = ANY(%s)",
                        ([entry[0] for entry in entries],),
                    )
                created_ids.append(segment_id)
        except _CompactionRace:
            # Pointer swap rolled back; delete newly uploaded object so no erased bytes remain.
            store.delete(stored.key)
            continue

    return created_ids


def merge_l0_segments(
    conn: psycopg.Connection,
    store: SegmentStore,
    *,
    min_l0_count: int = 16,
    max_l0_per_merge: int = 32,
    target_bytes: int = DEFAULT_TARGET_BYTES,
    max_bytes: int = DEFAULT_MAX_BYTES,
) -> list[int]:
    """Merge accumulated level-0 segments into export_key-range-sorted level-1 segments.

    Follows fixed write order: put every new level-1 segment, commit pointer swaps
    and mark old level-0 segments obsolete, then delete old segment objects and
    mark them deleted. Returns the IDs of newly created level-1 segments.
    """
    with conn.transaction():
        old_segs = conn.execute(
            """
            SELECT id, object_key
            FROM segments
            WHERE level = 0 AND state = 'active' AND NOT dedicated
            ORDER BY id
            LIMIT %s
            """,
            (max_l0_per_merge,),
        ).fetchall()
        if len(old_segs) < min_l0_count:
            return []
        old_ids = [int(row[0]) for row in old_segs]
        old_keys = {int(row[0]): row[1] for row in old_segs}

        loc_rows = conn.execute(
            """
            SELECT owner_id, text_num, sha256, export_key, segment_id, byte_offset, byte_length
            FROM content_locations
            WHERE storage = 'segment' AND segment_id = ANY(%s)
            ORDER BY export_key, owner_id, text_num, sha256
            """,
            (old_ids,),
        ).fetchall()

    # Build L1 segment batches sorted strictly by export_key.
    batches: list[list[tuple]] = []
    current: list[tuple] = []
    current_size = 0
    for row in loc_rows:
        length = int(row[6])
        if current and (current_size + length > max_bytes or current_size >= target_bytes):
            batches.append(current)
            current = []
            current_size = 0
        current.append(row)
        current_size += length
    if current:
        batches.append(current)

    # Read and coalesce only the byte ranges required for each L1 output batch.
    uploaded: list[tuple[int, int, object, list[tuple[int, int, bytes, int, int]]]] = []
    for batch in batches:
        by_seg: dict[int, list[tuple[int, int, tuple[int, int, bytes]]]] = defaultdict(list)
        for owner_id, text_num, sha256, _export_key, seg_id, offset, length in batch:
            by_seg[int(seg_id)].append((int(offset), int(length), (int(owner_id), int(text_num), bytes(sha256))))

        raw_parts: dict[tuple[int, int, bytes], bytes] = {}
        for seg_id, items in by_seg.items():
            items.sort(key=lambda item: item[0])
            object_key = old_keys[seg_id]
            span_start = items[0][0]
            span_end = items[0][0] + items[0][1]
            span_items = [items[0]]
            for item in items[1:]:
                offset, length, _ = item
                if offset - span_end <= DEFAULT_MERGE_GAP and (offset + length - span_start) <= DEFAULT_MAX_COALESCED:
                    span_items.append(item)
                    span_end = max(span_end, offset + length)
                else:
                    blob = store.read_range(object_key, span_start, span_end - span_start)
                    for off, ln, pk in span_items:
                        raw_parts[pk] = blob[off - span_start : off - span_start + ln]
                    span_start, span_end = offset, offset + length
                    span_items = [item]
            blob = store.read_range(object_key, span_start, span_end - span_start)
            for off, ln, pk in span_items:
                raw_parts[pk] = blob[off - span_start : off - span_start + ln]

        buf = bytearray()
        entries = []
        for owner_id, text_num, sha256, _export_key, _old_seg_id, _old_off, _old_len in batch:
            pk = (int(owner_id), int(text_num), bytes(sha256))
            payload = raw_parts[pk]
            offset = len(buf)
            buf.extend(payload)
            entries.append((pk[0], pk[1], pk[2], offset, len(payload)))
        min_key = int(batch[0][3])
        max_key = int(batch[-1][3])
        object_key = f"segments/l1/{uuid.uuid4().hex}.pack"
        # Fixed write order: upload every new L1 segment before swapping pointers.
        stored = store.put(object_key, buf)
        uploaded.append((min_key, max_key, stored, entries))

    created_ids: list[int] = []
    try:
        with conn.transaction():
            for min_key, max_key, stored, entries in uploaded:
                seg_row = conn.execute(
                    """
                    INSERT INTO segments (
                        object_key, level, min_export_key, max_export_key,
                        byte_size, part_count, sha256, dedicated, state
                    )
                    VALUES (%s, 1, %s, %s, %s, %s, %s, FALSE, 'active')
                    RETURNING id
                    """,
                    (stored.key, min_key, max_key, stored.byte_size, len(entries), stored.sha256),
                ).fetchone()
                new_seg_id = int(seg_row[0])
                created_ids.append(new_seg_id)
                updated_count = 0
                with conn.cursor() as cur:
                    for owner_id, text_num, sha256, offset, length in entries:
                        cur.execute(
                            """
                            UPDATE content_locations
                            SET segment_id = %s,
                                byte_offset = %s,
                                byte_length = %s
                            WHERE owner_id = %s AND text_num = %s AND sha256 = %s
                              AND storage = 'segment' AND segment_id = ANY(%s)
                            """,
                            (new_seg_id, offset, length, owner_id, text_num, sha256, old_ids),
                        )
                        updated_count += int(cur.rowcount or 0)
                if updated_count < len(entries):
                    raise _CompactionRace()
            conn.execute(
                "UPDATE segments SET state = 'obsolete' WHERE id = ANY(%s) AND state = 'active'",
                (old_ids,),
            )
    except _CompactionRace:
        # Delete newly uploaded L1 objects containing potentially erased parts; keep old L0 intact.
        for _min_k, _max_k, stored, _entries in uploaded:
            store.delete(stored.key)
        return []

    # Delete obsolete L0 objects only after PostgreSQL committed the pointer swap.
    for old_id in old_ids:
        store.delete(old_keys[old_id])
    with conn.transaction():
        conn.execute("UPDATE segments SET state = 'deleted' WHERE id = ANY(%s)", (old_ids,))

    return created_ids
