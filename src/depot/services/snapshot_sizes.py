"""Stateless snapshot sizes cache stored in SegmentStore (14 bytes per item)."""

import json
import uuid

import numpy as np
import psycopg

from ..domain import ids
from ..domain.errors import NotFound, Refused
from ..ports.segment_store import SegmentStore
from ..repositories import snapshots as snapshots_repo
from ..repositories.lookups import owner_names
from ..repositories.segment_reader import ContentReader
from .snapshot_freeze import SnapshotFreezeInProgress, _read_parquet_rows, read_frozen_manifest
from .snapshots import get_snapshot, get_snapshot_sets, resolve_texts_at_bound

ENTRY_DTYPE = np.dtype([("length", "<i8"), ("owner", "<u2"), ("number", "<u4")])
ENTRY_SIZE = ENTRY_DTYPE.itemsize  # 14 bytes


def sizes_cache_key(snapshot_id: str) -> str:
    return f"caches/sizes/{snapshot_id}.bin"


def _meta_key(snapshot_id: str) -> str:
    return f"caches/sizes/{snapshot_id}.meta.json"


def build_sizes_cache(
    conn: psycopg.Connection,
    store: SegmentStore,
    snapshot_id: str,
) -> dict:
    """Build and store the 14-byte-per-entry sorted sizes cache in SegmentStore.

    Reads from frozen Parquet shards when a ready archive exists so it still works
    after old history partitions have been dropped; falls back to PostgreSQL otherwise.
    """
    snap = get_snapshot(conn, snapshot_id)
    parts = get_snapshot_sets(conn, snapshot_id)
    owners = sorted({owner for _, owner, _, _ in parts}, key=str.encode)
    rank_of = {owner: idx for idx, owner in enumerate(owners)}

    frozen_manifest = None
    try:
        frozen_manifest = read_frozen_manifest(conn, store, snapshot_id)
    except (NotFound, SnapshotFreezeInProgress):
        frozen_manifest = None

    chunks: list[np.ndarray] = []
    if frozen_manifest is not None:
        for sh in frozen_manifest["shards"]:
            rows = _read_parquet_rows(store, sh["object_key"], int(sh["byte_size"]))
            if not rows:
                continue
            arr = np.empty(len(rows), dtype=ENTRY_DTYPE)
            arr["length"] = [int(r["content_length"]) for r in rows]
            arr["owner"] = [rank_of[r["owner"]] for r in rows]
            arr["number"] = [int(r["text_num"]) for r in rows]
            chunks.append(arr)
    else:
        o_id_by_name = {v: k for k, v in owner_names(conn).items()}
        for _part_no, owner_name, bound, bm in parts:
            owner_id = o_id_by_name[owner_name]
            rank = rank_of[owner_name]
            nums = [int(n) for n in bm]
            for offset in range(0, len(nums), 5000):
                batch = nums[offset : offset + 5000]
                resolved = resolve_texts_at_bound(conn, owner_id, bound, batch)
                valid = [(resolved[n]["content_length"], rank, n) for n in batch if n in resolved]
                if not valid:
                    continue
                arr = np.empty(len(valid), dtype=ENTRY_DTYPE)
                arr["length"] = [v[0] for v in valid]
                arr["owner"] = [v[1] for v in valid]
                arr["number"] = [v[2] for v in valid]
                chunks.append(arr)

    entries = np.concatenate(chunks) if chunks else np.empty(0, dtype=ENTRY_DTYPE)
    if len(entries):
        order = np.lexsort((entries["number"], entries["owner"], -entries["length"]))
        entries = entries[order]

    meta_key = _meta_key(snapshot_id)
    old_bin_key = None
    if store.exists(meta_key):
        try:
            old_meta = json.loads(store.read_range(meta_key, 0, store.size(meta_key)).decode("utf-8"))
            old_bin_key = old_meta.get("bin_key")
        except Exception:
            old_bin_key = None

    bin_key = f"caches/sizes/{snapshot_id}-{uuid.uuid4().hex[:12]}.bin"
    raw_bin = entries.tobytes()
    stored = store.put(bin_key, raw_bin)
    meta = {
        "snapshot_id": snapshot_id,
        "digest": snap["digest"],
        "owners": owners,
        "entry_count": int(len(entries)),
        "entry_size": ENTRY_SIZE,
        "byte_size": stored.byte_size,
        "bin_key": bin_key,
    }
    store.put(meta_key, json.dumps(meta).encode("utf-8"))
    if old_bin_key and old_bin_key != bin_key:
        store.delete(old_bin_key)
    return meta


def _load_meta(store: SegmentStore, snapshot_id: str) -> dict:
    meta_key = _meta_key(snapshot_id)
    if not store.exists(meta_key):
        raise NotFound(f"sizes cache for snapshot {snapshot_id} not found")
    return json.loads(store.read_range(meta_key, 0, store.size(meta_key)).decode("utf-8"))


def read_sizes_page(
    conn: psycopg.Connection,
    store: SegmentStore,
    reader: ContentReader,
    snapshot_id: str,
    *,
    after: int | None = None,
    limit: int = 50,
    characters: int | None = 200_000,
    descending: bool = True,
) -> dict:
    """Read one page from the stateless SegmentStore sizes cache using small range reads.

    Prefetches strictly 2 * limit entries (2 * 50 * 14 = 1,400 bytes ~= 1.4 KiB
    for a default 50-item page) to skip erased items without downloading the index.
    """
    if limit < 1 or (characters is not None and characters < 1):
        raise Refused("limit and characters must be >= 1")
    meta = _load_meta(store, snapshot_id)
    total = int(meta["entry_count"])
    owners: list[str] = meta["owners"]
    bin_key = meta.get("bin_key") or sizes_cache_key(snapshot_id)
    o_id_by_name = {v: k for k, v in owner_names(conn).items()}

    start = 0 if after is None else int(after) + 1
    rows: list[dict] = []
    left = float("inf") if characters is None else characters
    at = start
    range_bytes_read = 0

    while at < total and len(rows) < limit:
        window_start = at
        window = min(total - window_start, max(limit - len(rows), 1) * 2)
        if descending:
            start_idx = window_start
        else:
            start_idx = total - window_start - window
        byte_offset = start_idx * ENTRY_SIZE
        byte_len = window * ENTRY_SIZE
        blob = store.read_range(bin_key, byte_offset, byte_len)
        range_bytes_read += len(blob)
        entries = np.frombuffer(blob, dtype=ENTRY_DTYPE)
        if not descending:
            entries = entries[::-1]

        # Resolve current metadata & parts for the prefetched window.
        asked_pairs: list[tuple[int, int]] = []
        for entry in entries:
            oname = owners[int(entry["owner"])]
            asked_pairs.append((o_id_by_name[oname], int(entry["number"])))

        found = snapshots_repo.fetch_current_rows_for_sizes_page(conn, asked_pairs)

        stop = False
        for rel_idx, pair in enumerate(asked_pairs):
            position = window_start + rel_idx
            row = found.get(pair)
            if row is None:
                continue  # removed whole by an erasure since cache build
            c_len = int(row[5])
            if rows and c_len > left:
                at = position
                stop = True
                break
            shown = min(c_len, left)
            left -= shown
            oname = owners[int(entries[rel_idx]["owner"])]
            text_id = ids.make(oname, pair[1])
            passage = None
            if characters is not None:
                parts_json = row[8]
                part_keys = [(pair[0], pair[1], bytes.fromhex(p["hash"])) for p in parts_json]
                if part_keys:
                    raw_map = reader.read_batch(conn, part_keys)
                    passage = b"".join(raw_map[k] for k in part_keys).decode("utf-8")[: int(shown)]
                else:
                    passage = ""
            rows.append(
                {
                    "id": text_id,
                    "revision": int(row[2]),
                    "kind": row[3],
                    "title": row[4],
                    "length": c_len,
                    "bytes": int(row[6]),
                    "status": int(row[7]),
                    "passage": passage,
                }
            )
            at = position + 1
            if len(rows) >= limit or left <= 0:
                stop = True
                break
        if stop:
            break
        at = window_start + window

    return {
        "rows": rows,
        "next": at - 1 if at < total else None,
        "total": total,
        "range_bytes_read": range_bytes_read,
    }
