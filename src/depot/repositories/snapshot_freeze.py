"""PostgreSQL repository for frozen Parquet snapshot manifests, shards, and erasure tracking."""

from collections.abc import Sequence

import psycopg
from pyroaring import FrozenBitMap

from ..domain import ids


def load_content_part_refs(
    conn: psycopg.Connection,
    keys: Sequence[tuple[int, int, int]],
) -> dict[tuple[int, int, int], tuple[list[dict], int, int]]:
    if not keys:
        return {}
    rows = conn.execute(
        """
        SELECT cv.owner_id, cv.text_num, cv.version, cv.parts, cv.char_length, cv.byte_length
        FROM unnest(%s::SMALLINT[], %s::BIGINT[], %s::INTEGER[]) AS q(owner_id, text_num, version)
        JOIN content_versions cv
          ON cv.owner_id = q.owner_id AND cv.text_num = q.text_num AND cv.version = q.version
        """,
        ([k[0] for k in keys], [k[1] for k in keys], [k[2] for k in keys]),
    ).fetchall()
    result: dict[tuple[int, int, int], tuple[list[dict], int, int]] = {}
    for oid, tnum, ver, parts_json, c_len, c_bytes in rows:
        refs = [{"sha256": p["hash"], "length": int(p["length"])} for p in parts_json]
        result[(int(oid), int(tnum), int(ver))] = (refs, int(c_len), int(c_bytes))
    return result


def mark_frozen_building(
    conn: psycopg.Connection,
    snapshot_pk: int,
    snapshot_id: str,
    format_version: int,
) -> bool:
    """Transition snapshot freeze state to 'building'. Returns True if it replaced a ready archive."""
    prev_marker = conn.execute(
        "SELECT manifest_key, state FROM frozen_snapshots WHERE snapshot_id = %s FOR UPDATE",
        (snapshot_pk,),
    ).fetchone()
    if prev_marker is None:
        conn.execute(
            """
            INSERT INTO frozen_snapshots (
                snapshot_id, format_version, manifest_key, manifest_sha256, shard_count, state
            )
            VALUES (%s, %s, %s, %s, 0, 'building')
            ON CONFLICT (snapshot_id) DO NOTHING
            """,
            (snapshot_pk, format_version, f"building:{snapshot_id}", b"\x00" * 32),
        )
        return False
    conn.execute(
        "UPDATE frozen_snapshots SET state = 'building' WHERE snapshot_id = %s",
        (snapshot_pk,),
    )
    return not str(prev_marker[0]).startswith("building:") and str(prev_marker[1]) == "ready"


def revert_frozen_building(conn: psycopg.Connection, snapshot_pk: int, *, had_existing_ready: bool) -> None:
    """Restore a snapshot's previous state when freeze_snapshot fails before commit."""
    if had_existing_ready:
        conn.execute(
            "UPDATE frozen_snapshots SET state = 'ready' WHERE snapshot_id = %s AND state = 'building'",
            (snapshot_pk,),
        )
    else:
        conn.execute(
            "DELETE FROM frozen_snapshots WHERE snapshot_id = %s AND state = 'building'",
            (snapshot_pk,),
        )


def record_obsolete_objects(
    conn_or_cur,
    object_keys: Sequence[str],
    *,
    erasure_id: int | None = None,
) -> None:
    """Durably track superseded snapshot shard/manifest object keys until deleted from store."""
    for key in dict.fromkeys(object_keys):
        conn_or_cur.execute(
            """
            INSERT INTO obsolete_objects (object_key, erasure_id)
            VALUES (%s, %s)
            ON CONFLICT (object_key) DO UPDATE
            SET erasure_id = COALESCE(obsolete_objects.erasure_id, EXCLUDED.erasure_id)
            """,
            (key, erasure_id),
        )


def delete_obsolete_object_by_key(conn: psycopg.Connection, object_key: str) -> None:
    conn.execute("DELETE FROM obsolete_objects WHERE object_key = %s", (object_key,))


def fetch_licenses_payload(conn: psycopg.Connection, codes: Sequence[str]) -> dict[str, dict]:
    if not codes:
        return {}
    rows = conn.execute(
        "SELECT code, name, text FROM licenses WHERE code = ANY(%s) ORDER BY code",
        (sorted(set(codes)),),
    ).fetchall()
    return {code: {"name": name, "text": text} for code, name, text in rows}


def fetch_notices_payload(conn: psycopg.Connection, notice_ids: Sequence[int]) -> dict[str, str]:
    if not notice_ids:
        return {}
    rows = conn.execute(
        "SELECT id, text FROM notices WHERE id = ANY(%s) ORDER BY id",
        (sorted(set(notice_ids)),),
    ).fetchall()
    return {str(int(nid)): text for nid, text in rows}


def replace_frozen_snapshot(
    conn: psycopg.Connection,
    *,
    snapshot_pk: int,
    format_version: int,
    manifest_key: str,
    manifest_sha256: bytes,
    shards: list[dict],
) -> list[str]:
    """Commit new manifest/shard rows and return previously stored object keys to delete."""
    old_keys: list[str] = []
    prev = conn.execute(
        "SELECT manifest_key FROM frozen_snapshots WHERE snapshot_id = %s FOR UPDATE",
        (snapshot_pk,),
    ).fetchone()
    if prev is not None and not str(prev[0]).startswith("building:"):
        old_keys.append(prev[0])
        old_shards = conn.execute(
            "SELECT object_key FROM frozen_snapshot_shards WHERE snapshot_id = %s",
            (snapshot_pk,),
        ).fetchall()
        old_keys.extend(r[0] for r in old_shards)
        conn.execute("DELETE FROM frozen_snapshot_shards WHERE snapshot_id = %s", (snapshot_pk,))
    if prev is not None:
        conn.execute("DELETE FROM frozen_snapshots WHERE snapshot_id = %s", (snapshot_pk,))

    conn.execute(
        """
        INSERT INTO frozen_snapshots (
            snapshot_id, format_version, manifest_key, manifest_sha256, shard_count, state
        )
        VALUES (%s, %s, %s, %s, %s, 'ready')
        """,
        (snapshot_pk, format_version, manifest_key, manifest_sha256, len(shards)),
    )
    for sh in shards:
        conn.execute(
            """
            INSERT INTO frozen_snapshot_shards (
                snapshot_id, shard_index, object_key, min_export_key, max_export_key,
                row_count, byte_size, sha256
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (
                snapshot_pk,
                sh["index"],
                sh["object_key"],
                sh["min_export_key"],
                sh["max_export_key"],
                sh["row_count"],
                sh["byte_size"],
                bytes.fromhex(sh["sha256"]),
            ),
        )
    return old_keys


def fetch_frozen_snapshot_state(conn: psycopg.Connection, snapshot_pk: int) -> tuple[str, bytes, str] | None:
    row = conn.execute(
        "SELECT manifest_key, manifest_sha256, state FROM frozen_snapshots WHERE snapshot_id = %s",
        (snapshot_pk,),
    ).fetchone()
    return None if row is None else (row[0], bytes(row[1]), str(row[2]))


def fetch_frozen_manifest_ref(conn: psycopg.Connection, snapshot_pk: int) -> tuple[str, bytes] | None:
    row = conn.execute(
        "SELECT manifest_key, manifest_sha256 FROM frozen_snapshots WHERE snapshot_id = %s AND state = 'ready'",
        (snapshot_pk,),
    ).fetchone()
    return None if row is None else (row[0], bytes(row[1]))


def fetch_max_admitted_erasure_seq(conn: psycopg.Connection) -> int:
    row = conn.execute(
        "SELECT COALESCE(MAX(admitted_seq), 0) FROM erasures WHERE status = 1"
    ).fetchone()
    return int(row[0]) if row else 0


def lock_frozen_snapshot_for_update(
    conn: psycopg.Connection,
    snapshot_pk: int,
) -> tuple[str, bytes, str] | None:
    row = conn.execute(
        "SELECT manifest_key, manifest_sha256, state FROM frozen_snapshots WHERE snapshot_id = %s FOR UPDATE",
        (snapshot_pk,),
    ).fetchone()
    return None if row is None else (str(row[0]), bytes(row[1]), str(row[2]))


def find_snapshot_shards_covering_keys(
    conn: psycopg.Connection,
    snapshot_pk: int,
    export_keys: Sequence[int],
) -> list[tuple[str, int]]:
    """Return distinct ready Parquet shards of snapshot_pk covering any export_key in export_keys."""
    if not export_keys:
        return []
    rows = conn.execute(
        """
        SELECT DISTINCT fss.shard_index, fss.object_key, fss.byte_size
        FROM frozen_snapshots fs
        JOIN frozen_snapshot_shards fss ON fss.snapshot_id = fs.snapshot_id
        JOIN unnest(%s::BIGINT[]) AS q(ek) ON fss.min_export_key <= q.ek AND fss.max_export_key >= q.ek
        WHERE fs.snapshot_id = %s AND fs.state = 'ready'
        ORDER BY fss.shard_index
        """,
        (sorted(set(int(k) for k in export_keys)), snapshot_pk),
    ).fetchall()
    return [(str(key), int(sz)) for _idx, key, sz in rows]


def find_ready_shards_covering_export_key(
    conn: psycopg.Connection,
    export_key: int,
) -> list[tuple[str, int]]:
    """Return ready Parquet shards across all snapshots covering export_key, newest first."""
    rows = conn.execute(
        """
        SELECT fss.object_key, fss.byte_size
        FROM frozen_snapshots fs
        JOIN frozen_snapshot_shards fss ON fss.snapshot_id = fs.snapshot_id
        WHERE fs.state = 'ready'
          AND fss.min_export_key <= %s
          AND fss.max_export_key >= %s
        ORDER BY fs.frozen_at DESC, fss.shard_index
        """,
        (int(export_key), int(export_key)),
    ).fetchall()
    return [(str(key), int(sz)) for key, sz in rows]


def fetch_affected_frozen_snapshot_ids(
    cur: psycopg.Cursor,
    removed_pairs: list[tuple[int, int]],
    cut_pairs: list[tuple[int, int]],
) -> list[str]:
    touched: dict[int, set[int]] = {}
    for oid, num in (*removed_pairs, *cut_pairs):
        touched.setdefault(int(oid), set()).add(int(num))
    if not touched:
        return []

    rows = cur.execute(
        """
        SELECT o.name, s.snapshot_num, ss.owner_id, ss.bitmap
        FROM frozen_snapshots fs
        JOIN snapshots s ON s.id = fs.snapshot_id
        JOIN owners o ON o.id = s.owner_id
        JOIN snapshot_sets ss ON ss.snapshot_id = fs.snapshot_id
        WHERE ss.owner_id = ANY(%s)
        """,
        (list(touched.keys()),),
    ).fetchall()
    affected: set[str] = set()
    for o_name, s_num, set_owner_id, blob in rows:
        nums = touched.get(int(set_owner_id))
        if not nums:
            continue
        bm = FrozenBitMap.deserialize(bytes(blob))
        if any(n in bm for n in nums):
            affected.add(ids.make(o_name, int(s_num)))
    return sorted(affected)


def fetch_live_text_pairs(conn: psycopg.Connection, pairs: Sequence[tuple[int, int]]) -> set[tuple[int, int]]:
    if not pairs:
        return set()
    rows = conn.execute(
        """
        SELECT t.owner_id, t.text_num
        FROM unnest(%s::SMALLINT[], %s::BIGINT[]) AS q(owner_id, text_num)
        JOIN texts_current t ON t.owner_id = q.owner_id AND t.text_num = q.text_num
        """,
        ([p[0] for p in pairs], [p[1] for p in pairs]),
    ).fetchall()
    return {(int(o), int(n)) for o, n in rows}


def update_frozen_snapshot_after_erasure(
    conn: psycopg.Connection,
    *,
    snapshot_pk: int,
    manifest_key: str,
    manifest_sha256: bytes,
    shards: list[dict],
) -> None:
    conn.execute(
        """
        UPDATE frozen_snapshots
        SET manifest_key = %s, manifest_sha256 = %s, shard_count = %s, frozen_at = now()
        WHERE snapshot_id = %s
        """,
        (manifest_key, manifest_sha256, len(shards), snapshot_pk),
    )
    conn.execute("DELETE FROM frozen_snapshot_shards WHERE snapshot_id = %s", (snapshot_pk,))
    for sh in shards:
        conn.execute(
            """
            INSERT INTO frozen_snapshot_shards (
                snapshot_id, shard_index, object_key, min_export_key, max_export_key,
                row_count, byte_size, sha256
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (
                snapshot_pk,
                sh["index"],
                sh["object_key"],
                sh["min_export_key"],
                sh["max_export_key"],
                sh["row_count"],
                sh["byte_size"],
                bytes.fromhex(sh["sha256"]),
            ),
        )
