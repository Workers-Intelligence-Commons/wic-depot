"""Freeze snapshots into self-contained export_key-sharded Apache Parquet archives (zero SQL)."""

import hashlib
import io
import json
import uuid

import psycopg
import pyarrow as pa
import pyarrow.parquet as pq

from ..domain import ids
from ..domain.errors import NotFound
from ..ports.segment_store import SegmentStore
from ..repositories import snapshot_freeze as repo
from ..repositories.lookups import owner_names
from .snapshots import get_snapshot, get_snapshot_sets, resolve_texts_at_bound

ARCHIVE_FORMAT_VERSION = 1
DEFAULT_SHARD_TARGET_BYTES = 5 << 20
DEFAULT_MAX_ROWS_PER_SHARD = 50_000

PARQUET_SCHEMA = pa.schema(
    [
        ("export_key", pa.int64()),
        ("id", pa.string()),
        ("owner", pa.string()),
        ("text_num", pa.int64()),
        ("revision", pa.int32()),
        ("change_id", pa.int64()),
        ("kind", pa.string()),
        ("content_version", pa.int32()),
        ("content_length", pa.int64()),
        ("content_bytes", pa.int64()),
        ("title", pa.string()),
        ("authors", pa.string()),
        ("address", pa.string()),
        ("tags", pa.list_(pa.string())),
        ("licenses", pa.list_(pa.string())),
        ("notice_id", pa.int64()),
        (
            "part_refs",
            pa.list_(pa.struct([("sha256", pa.string()), ("length", pa.int64())])),
        ),
    ]
)


def _table_from_rows(rows: list[dict]) -> pa.Table:
    columns = {name: [] for name in PARQUET_SCHEMA.names}
    for r in rows:
        for name in PARQUET_SCHEMA.names:
            columns[name].append(r[name])
    return pa.Table.from_pydict(columns, schema=PARQUET_SCHEMA)


def _write_parquet_bytes(rows: list[dict]) -> bytes:
    buf = io.BytesIO()
    pq.write_table(_table_from_rows(rows), buf, compression="zstd")
    return buf.getvalue()


def _read_parquet_rows(store: SegmentStore, object_key: str, byte_size: int) -> list[dict]:
    blob = store.read_range(object_key, 0, byte_size)
    return pq.read_table(io.BytesIO(blob)).to_pylist()


def freeze_snapshot(
    conn: psycopg.Connection,
    store: SegmentStore,
    snapshot_id: str,
    *,
    shard_target_bytes: int = DEFAULT_SHARD_TARGET_BYTES,
    max_rows_per_shard: int = DEFAULT_MAX_ROWS_PER_SHARD,
) -> dict:
    """Freeze a snapshot into self-contained export_key-sharded Parquet files + manifest.json."""
    snap = get_snapshot(conn, snapshot_id)
    parts = get_snapshot_sets(conn, snapshot_id)
    o_id_by_name = {v: k for k, v in owner_names(conn).items()}

    with conn.transaction():
        repo.mark_frozen_building(conn, snap["pk"], snapshot_id, ARCHIVE_FORMAT_VERSION)

    all_rows: list[dict] = []
    referenced_licenses: set[str] = set()
    referenced_notices: set[int] = set()

    for _part_no, owner_name, bound, bm in parts:
        owner_id = o_id_by_name[owner_name]
        nums = [int(n) for n in bm]
        for offset in range(0, len(nums), 5000):
            batch = nums[offset : offset + 5000]
            resolved = resolve_texts_at_bound(conn, owner_id, bound, batch)
            cv_keys = [(owner_id, num, resolved[num]["content_version"]) for num in batch if num in resolved]
            cv_map = repo.load_content_part_refs(conn, cv_keys)
            for num in batch:
                item = resolved.get(num)
                if item is None:
                    continue
                refs, c_len, c_bytes = cv_map.get(
                    (owner_id, num, item["content_version"]),
                    ([], item["content_length"], item["content_bytes"]),
                )
                referenced_licenses.update(item["licenses"])
                if item["notice_id"] is not None:
                    referenced_notices.add(int(item["notice_id"]))
                all_rows.append(
                    {
                        "export_key": ids.export_key(item["id"]),
                        "id": item["id"],
                        "owner": item["owner"],
                        "text_num": int(item["text_num"]),
                        "revision": int(item["revision"]),
                        "change_id": int(item["change_id"]),
                        "kind": item["kind"],
                        "content_version": int(item["content_version"]),
                        "content_length": c_len,
                        "content_bytes": c_bytes,
                        "title": item["title"],
                        "authors": json.dumps(item["authors"]) if item["authors"] is not None else None,
                        "address": item["address"],
                        "tags": list(item["tags"]),
                        "licenses": list(item["licenses"]),
                        "notice_id": item["notice_id"],
                        "part_refs": refs,
                    }
                )

    all_rows.sort(key=lambda r: (r["export_key"], r["owner"].encode(), r["text_num"]))
    licenses_payload = repo.fetch_licenses_payload(conn, sorted(referenced_licenses))
    notices_payload = repo.fetch_notices_payload(conn, sorted(referenced_notices))

    shard_batches: list[list[dict]] = []
    current: list[dict] = []
    est_bytes = 0
    for row in all_rows:
        row_est = 200 + len(row["title"] or "") + len(row["part_refs"]) * 80
        if current and (len(current) >= max_rows_per_shard or est_bytes + row_est > shard_target_bytes):
            shard_batches.append(current)
            current = []
            est_bytes = 0
        current.append(row)
        est_bytes += row_est
    if current:
        shard_batches.append(current)

    uploaded_shards: list[dict] = []
    for idx, batch in enumerate(shard_batches):
        pq_bytes = _write_parquet_bytes(batch)
        shard_key = f"archives/{snapshot_id}/shard-{idx:06d}-{uuid.uuid4().hex[:12]}.parquet"
        stored = store.put(shard_key, pq_bytes)
        uploaded_shards.append(
            {
                "index": idx,
                "object_key": stored.key,
                "min_export_key": int(batch[0]["export_key"]),
                "max_export_key": int(batch[-1]["export_key"]),
                "row_count": len(batch),
                "byte_size": stored.byte_size,
                "sha256": stored.sha256.hex(),
            }
        )

    manifest = {
        "format_version": ARCHIVE_FORMAT_VERSION,
        "snapshot_id": snapshot_id,
        "name": snap["name"],
        "digest": snap["digest"],
        "at_change_id": snap["at_change_id"],
        "made_at": snap["made_at"],
        "summary": snap["summary"],
        "row_count": len(all_rows),
        "shards": uploaded_shards,
        "licenses": licenses_payload,
        "notices": notices_payload,
    }
    manifest_bytes = json.dumps(manifest, ensure_ascii=False, sort_keys=True, indent=2).encode("utf-8")
    manifest_key = f"archives/{snapshot_id}/manifest-{uuid.uuid4().hex[:12]}.json"
    stored_manifest = store.put(manifest_key, manifest_bytes)

    with conn.transaction():
        old_keys = repo.replace_frozen_snapshot(
            conn,
            snapshot_pk=snap["pk"],
            format_version=ARCHIVE_FORMAT_VERSION,
            manifest_key=stored_manifest.key,
            manifest_sha256=stored_manifest.sha256,
            shards=uploaded_shards,
        )

    for old_key in old_keys:
        store.delete(old_key)

    return {**manifest, "manifest_key": stored_manifest.key}


def read_frozen_manifest(conn: psycopg.Connection, store: SegmentStore, snapshot_id: str) -> dict:
    snap = get_snapshot(conn, snapshot_id)
    found = repo.fetch_frozen_manifest_ref(conn, snap["pk"])
    if found is None:
        raise NotFound(f"snapshot {snapshot_id} is not frozen")
    manifest_key, expected_sha = found
    raw = store.read_range(manifest_key, 0, store.size(manifest_key))
    if hashlib.sha256(raw).digest() != expected_sha:
        raise ValueError(f"frozen manifest SHA-256 mismatch for {snapshot_id}")
    return {**json.loads(raw.decode("utf-8")), "manifest_key": manifest_key}


def find_affected_frozen_snapshots(
    cur: psycopg.Cursor,
    removed_pairs: list[tuple[int, int]],
    cut_pairs: list[tuple[int, int]],
    _orphaned_notice_ids: list[int],
) -> list[str]:
    return repo.fetch_affected_frozen_snapshot_ids(cur, removed_pairs, cut_pairs)


def rewrite_frozen_snapshot_for_erasure(
    conn: psycopg.Connection,
    store: SegmentStore,
    snapshot_id: str,
    _erasure_id: int,
) -> None:
    snap = get_snapshot(conn, snapshot_id)
    manifest = read_frozen_manifest(conn, store, snapshot_id)
    o_id_by_name = {v: k for k, v in owner_names(conn).items()}

    new_shards: list[dict] = []
    old_keys_to_delete: list[str] = []
    surviving_notice_ids: set[int] = set()
    surviving_licenses: set[str] = set()
    total_rows = 0

    for sh in manifest["shards"]:
        rows = _read_parquet_rows(store, sh["object_key"], int(sh["byte_size"]))
        if not rows:
            old_keys_to_delete.append(sh["object_key"])
            continue

        pairs = list({(o_id_by_name[r["owner"]], int(r["text_num"])) for r in rows})
        live_set = repo.fetch_live_text_pairs(conn, pairs)
        cv_keys = [
            (o_id_by_name[r["owner"]], int(r["text_num"]), int(r["content_version"]))
            for r in rows
            if (o_id_by_name[r["owner"]], int(r["text_num"])) in live_set
        ]
        cv_map = repo.load_content_part_refs(conn, cv_keys)

        kept_rows: list[dict] = []
        changed = False
        for r in rows:
            pair = (o_id_by_name[r["owner"]], int(r["text_num"]))
            if pair not in live_set:
                changed = True
                continue
            cv_key = (pair[0], pair[1], int(r["content_version"]))
            if cv_key in cv_map:
                new_refs, new_len, new_bytes = cv_map[cv_key]
                if new_refs != r["part_refs"] or new_len != r["content_length"] or new_bytes != r["content_bytes"]:
                    r = {**r, "part_refs": new_refs, "content_length": new_len, "content_bytes": new_bytes}
                    changed = True
            if r["notice_id"] is not None:
                surviving_notice_ids.add(int(r["notice_id"]))
            surviving_licenses.update(r["licenses"])
            kept_rows.append(r)

        total_rows += len(kept_rows)
        if not changed:
            new_shards.append(sh)
            continue

        old_keys_to_delete.append(sh["object_key"])
        if not kept_rows:
            continue

        pq_bytes = _write_parquet_bytes(kept_rows)
        new_key = f"archives/{snapshot_id}/shard-{len(new_shards):06d}-{uuid.uuid4().hex[:12]}.parquet"
        stored = store.put(new_key, pq_bytes)
        new_shards.append(
            {
                "index": len(new_shards),
                "object_key": stored.key,
                "min_export_key": int(kept_rows[0]["export_key"]),
                "max_export_key": int(kept_rows[-1]["export_key"]),
                "row_count": len(kept_rows),
                "byte_size": stored.byte_size,
                "sha256": stored.sha256.hex(),
            }
        )

    for idx, sh in enumerate(new_shards):
        sh["index"] = idx

    new_notices = {nid: text for nid, text in manifest["notices"].items() if int(nid) in surviving_notice_ids}
    new_licenses = {code: info for code, info in manifest["licenses"].items() if code in surviving_licenses}
    new_manifest = {
        **{k: v for k, v in manifest.items() if k != "manifest_key"},
        "row_count": total_rows,
        "shards": new_shards,
        "notices": new_notices,
        "licenses": new_licenses,
    }
    manifest_bytes = json.dumps(new_manifest, ensure_ascii=False, sort_keys=True, indent=2).encode("utf-8")
    new_manifest_key = f"archives/{snapshot_id}/manifest-{uuid.uuid4().hex[:12]}.json"
    stored_manifest = store.put(new_manifest_key, manifest_bytes)
    old_keys_to_delete.append(manifest["manifest_key"])

    with conn.transaction():
        repo.update_frozen_snapshot_after_erasure(
            conn,
            snapshot_pk=snap["pk"],
            manifest_key=stored_manifest.key,
            manifest_sha256=stored_manifest.sha256,
            shards=new_shards,
        )

    for old_key in old_keys_to_delete:
        store.delete(old_key)
