"""Freeze snapshots into self-contained export_key-sharded Apache Parquet archives (zero SQL)."""

import hashlib
import io
import json
import uuid

import psycopg
import pyarrow as pa
import pyarrow.parquet as pq

from ..domain import ids
from ..domain.errors import DepotError, NotFound
from ..domain.status import LONG as LONG_CHARS
from ..ports.segment_store import SegmentStore
from ..repositories import erasures as erasures_repo
from ..repositories import snapshot_freeze as repo
from ..repositories.lookups import owner_names
from .snapshots import get_snapshot, get_snapshot_sets, resolve_texts_at_bound

MAX_FREEZE_RETRIES = 4


class SnapshotFreezeInProgress(DepotError):
    """A snapshot is currently being frozen and cannot be read or rewritten yet."""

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
        had_existing_ready = repo.mark_frozen_building(conn, snap["pk"], snapshot_id, ARCHIVE_FORMAT_VERSION)

    attempt_uploaded_keys: list[str] = []
    try:
        # Build a lightweight sorted key index and stream Parquet shards without holding all rows in RAM.
        index: list[tuple[int, int, str, int, int]] = []
        for _part_no, owner_name, bound, bm in parts:
            owner_id = o_id_by_name[owner_name]
            for n in bm:
                num = int(n)
                tid = ids.make(owner_name, num)
                index.append((ids.export_key(tid), owner_id, owner_name, int(bound), num))
        index.sort(key=lambda item: (item[0], item[2].encode(), item[4]))

        for _attempt in range(MAX_FREEZE_RETRIES):
            attempt_uploaded_keys = []
            start_erasure_seq = repo.fetch_max_admitted_erasure_seq(conn)
            referenced_licenses: set[str] = set()
            referenced_notices: set[int] = set()
            uploaded_shards: list[dict] = []
            current_shard: list[dict] = []
            current_has_long_plain = False
            archive_has_long_plain = False
            est_bytes = 0
            total_rows = 0

            def _flush_shard() -> None:
                nonlocal current_shard, current_has_long_plain, est_bytes
                if not current_shard:
                    return
                idx = len(uploaded_shards)
                pq_bytes = _write_parquet_bytes(current_shard)
                shard_key = f"archives/{snapshot_id}/shard-{idx:06d}-{uuid.uuid4().hex[:12]}.parquet"
                stored = store.put(shard_key, pq_bytes)
                attempt_uploaded_keys.append(stored.key)
                uploaded_shards.append(
                    {
                        "index": idx,
                        "object_key": stored.key,
                        "min_export_key": int(current_shard[0]["export_key"]),
                        "max_export_key": int(current_shard[-1]["export_key"]),
                        "row_count": len(current_shard),
                        "byte_size": stored.byte_size,
                        "sha256": stored.sha256.hex(),
                        "has_long_plain": current_has_long_plain,
                    }
                )
                current_shard = []
                current_has_long_plain = False
                est_bytes = 0

            for offset in range(0, len(index), 5000):
                slice_items = index[offset : offset + 5000]
                grouped: dict[tuple[int, int], list[int]] = {}
                for _ek, oid, _oname, bound, num in slice_items:
                    grouped.setdefault((oid, bound), []).append(num)
                resolved_by_group: dict[tuple[int, int], dict[int, dict]] = {}
                cv_map: dict[tuple[int, int, int], tuple[list[dict], int, int]] = {}
                for (oid, bound), nums in grouped.items():
                    resolved = resolve_texts_at_bound(conn, oid, bound, nums)
                    resolved_by_group[(oid, bound)] = resolved
                    cv_keys = [(oid, num, resolved[num]["content_version"]) for num in nums if num in resolved]
                    cv_map.update(repo.load_content_part_refs(conn, cv_keys))

                for ek, oid, _oname, bound, num in slice_items:
                    item = resolved_by_group[(oid, bound)].get(num)
                    if item is None:
                        continue
                    refs, c_len, c_bytes = cv_map.get(
                        (oid, num, item["content_version"]),
                        ([], item["content_length"], item["content_bytes"]),
                    )
                    is_long_plain = item["kind"] == "plain" and c_len > LONG_CHARS
                    if is_long_plain:
                        current_has_long_plain = True
                        archive_has_long_plain = True
                    referenced_licenses.update(item["licenses"])
                    if item["notice_id"] is not None:
                        referenced_notices.add(int(item["notice_id"]))
                    row = {
                        "export_key": ek,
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
                    row_est = 200 + len(row["title"] or "") + len(row["part_refs"]) * 80
                    if current_shard and (
                        len(current_shard) >= max_rows_per_shard or est_bytes + row_est > shard_target_bytes
                    ):
                        _flush_shard()
                    current_shard.append(row)
                    est_bytes += row_est
                    total_rows += 1

            _flush_shard()

            licenses_payload = repo.fetch_licenses_payload(conn, sorted(referenced_licenses))
            notices_payload = repo.fetch_notices_payload(conn, sorted(referenced_notices))

            manifest = {
                "format_version": ARCHIVE_FORMAT_VERSION,
                "snapshot_id": snapshot_id,
                "name": snap["name"],
                "digest": snap["digest"],
                "at_change_id": snap["at_change_id"],
                "made_at": snap["made_at"],
                "summary": snap["summary"],
                "row_count": total_rows,
                "has_long_plain": archive_has_long_plain,
                "shards": uploaded_shards,
                "licenses": licenses_payload,
                "notices": notices_payload,
            }
            manifest_bytes = json.dumps(manifest, ensure_ascii=False, sort_keys=True, indent=2).encode("utf-8")
            manifest_key = f"archives/{snapshot_id}/manifest-{uuid.uuid4().hex[:12]}.json"
            stored_manifest = store.put(manifest_key, manifest_bytes)
            attempt_uploaded_keys.append(stored_manifest.key)

            retry = False
            old_keys: list[str] = []
            with conn.transaction():
                repo.lock_frozen_snapshot_for_update(conn, snap["pk"])
                end_erasure_seq = repo.fetch_max_admitted_erasure_seq(conn)
                if end_erasure_seq > start_erasure_seq:
                    retry = True
                else:
                    old_keys = repo.replace_frozen_snapshot(
                        conn,
                        snapshot_pk=snap["pk"],
                        format_version=ARCHIVE_FORMAT_VERSION,
                        manifest_key=stored_manifest.key,
                        manifest_sha256=stored_manifest.sha256,
                        shards=uploaded_shards,
                    )
                    if old_keys:
                        repo.record_obsolete_objects(conn, old_keys, erasure_id=None)

            if retry:
                for key in attempt_uploaded_keys:
                    store.delete(key)
                attempt_uploaded_keys = []
                continue

            attempt_uploaded_keys = []
            for old_key in old_keys:
                store.delete(old_key)
                with conn.transaction():
                    repo.delete_obsolete_object_by_key(conn, old_key)

            return {**manifest, "manifest_key": stored_manifest.key}

        raise SnapshotFreezeInProgress(
            f"snapshot {snapshot_id} conflicted with concurrent erasures {MAX_FREEZE_RETRIES} times"
        )
    except BaseException:
        for key in attempt_uploaded_keys:
            try:
                store.delete(key)
            except Exception:
                pass
        try:
            with conn.transaction():
                repo.revert_frozen_building(conn, snap["pk"], had_existing_ready=had_existing_ready)
        except Exception:
            pass
        raise


def read_frozen_manifest(conn: psycopg.Connection, store: SegmentStore, snapshot_id: str) -> dict:
    snap = get_snapshot(conn, snapshot_id)
    found = repo.fetch_frozen_snapshot_state(conn, snap["pk"])
    if found is None:
        raise NotFound(f"snapshot {snapshot_id} is not frozen")
    manifest_key, expected_sha, state = found
    if state != "ready":
        raise SnapshotFreezeInProgress(f"snapshot {snapshot_id} freeze is in progress")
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
    erasure_id: int,
) -> None:
    snap = get_snapshot(conn, snapshot_id)
    o_id_by_name = {v: k for k, v in owner_names(conn).items()}

    for _attempt in range(MAX_FREEZE_RETRIES):
        manifest = read_frozen_manifest(conn, store, snapshot_id)
        new_shards: list[dict] = []
        uploaded_keys: list[str] = []
        old_keys_to_delete: list[str] = []
        surviving_notice_ids: set[int] = set()
        surviving_licenses: set[str] = set()
        archive_has_long_plain = False
        any_shard_changed = False
        total_rows = 0

        for sh in manifest["shards"]:
            rows = _read_parquet_rows(store, sh["object_key"], int(sh["byte_size"]))
            if not rows:
                old_keys_to_delete.append(sh["object_key"])
                any_shard_changed = True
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
            shard_has_long_plain = False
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
                if r["kind"] == "plain" and int(r["content_length"]) > LONG_CHARS:
                    shard_has_long_plain = True
                    archive_has_long_plain = True
                if r["notice_id"] is not None:
                    surviving_notice_ids.add(int(r["notice_id"]))
                surviving_licenses.update(r["licenses"])
                kept_rows.append(r)

            total_rows += len(kept_rows)
            if not changed:
                new_shards.append(sh)
                continue

            any_shard_changed = True
            old_keys_to_delete.append(sh["object_key"])
            if not kept_rows:
                continue

            pq_bytes = _write_parquet_bytes(kept_rows)
            new_key = f"archives/{snapshot_id}/shard-{len(new_shards):06d}-{uuid.uuid4().hex[:12]}.parquet"
            stored = store.put(new_key, pq_bytes)
            uploaded_keys.append(stored.key)
            new_shards.append(
                {
                    "index": len(new_shards),
                    "object_key": stored.key,
                    "min_export_key": int(kept_rows[0]["export_key"]),
                    "max_export_key": int(kept_rows[-1]["export_key"]),
                    "row_count": len(kept_rows),
                    "byte_size": stored.byte_size,
                    "sha256": stored.sha256.hex(),
                    "has_long_plain": shard_has_long_plain,
                }
            )

        for idx, sh in enumerate(new_shards):
            sh["index"] = idx

        new_notices = {nid: text for nid, text in manifest["notices"].items() if int(nid) in surviving_notice_ids}
        dropped_notice_ids = [int(nid) for nid in manifest["notices"] if int(nid) not in surviving_notice_ids]
        new_licenses = {code: info for code, info in manifest["licenses"].items() if code in surviving_licenses}

        if (
            not any_shard_changed
            and new_notices == manifest["notices"]
            and new_licenses == manifest["licenses"]
            and archive_has_long_plain == manifest.get("has_long_plain")
        ):
            return

        new_manifest = {
            **{k: v for k, v in manifest.items() if k != "manifest_key"},
            "row_count": total_rows,
            "has_long_plain": archive_has_long_plain,
            "shards": new_shards,
            "notices": new_notices,
            "licenses": new_licenses,
        }
        manifest_bytes = json.dumps(new_manifest, ensure_ascii=False, sort_keys=True, indent=2).encode("utf-8")
        new_manifest_key = f"archives/{snapshot_id}/manifest-{uuid.uuid4().hex[:12]}.json"
        stored_manifest = store.put(new_manifest_key, manifest_bytes)
        uploaded_keys.append(stored_manifest.key)
        old_keys_to_delete.append(manifest["manifest_key"])

        retry = False
        try:
            with conn.transaction(), conn.cursor() as cur:
                locked = repo.lock_frozen_snapshot_for_update(conn, snap["pk"])
                if locked is None or locked[2] != "ready":
                    raise SnapshotFreezeInProgress(f"snapshot {snapshot_id} freeze is in progress")
                if locked[0] != manifest["manifest_key"]:
                    retry = True
                else:
                    repo.update_frozen_snapshot_after_erasure(
                        conn,
                        snapshot_pk=snap["pk"],
                        manifest_key=stored_manifest.key,
                        manifest_sha256=stored_manifest.sha256,
                        shards=new_shards,
                    )
                    if old_keys_to_delete:
                        repo.record_obsolete_objects(cur, old_keys_to_delete, erasure_id=erasure_id)
                    if dropped_notice_ids:
                        orphaned = erasures_repo.delete_orphaned_notices(cur, dropped_notice_ids)
                        if orphaned:
                            erasures_repo.enqueue_erasure_followup_tasks(cur, erasure_id, set(), [], {"notices"})
        except BaseException:
            for key in uploaded_keys:
                try:
                    store.delete(key)
                except Exception:
                    pass
            raise

        if retry:
            for key in uploaded_keys:
                store.delete(key)
            continue

        for old_key in old_keys_to_delete:
            store.delete(old_key)
            with conn.transaction():
                repo.delete_obsolete_object_by_key(conn, old_key)
        return

    raise SnapshotFreezeInProgress(f"snapshot {snapshot_id} erasure rewrite conflicted {MAX_FREEZE_RETRIES} times")
