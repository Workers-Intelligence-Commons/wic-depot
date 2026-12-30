"""PostgreSQL repository for erasure requests, logical cuts, task queueing, and public feeds."""

import json
from collections.abc import Sequence

import psycopg
from pyroaring import BitMap


def list_admitted_removed_ids(conn: psycopg.Connection) -> set[str]:
    """Return all text IDs removed whole by admitted erasures."""
    rows = conn.execute("SELECT removed_texts FROM erasures WHERE status = 1").fetchall()
    return {tid for (rlist,) in rows for tid in (rlist or [])}


def list_admitted_erasures_since(conn: psycopg.Connection, since_seq: int) -> list[tuple]:
    """Return admitted erasures strictly after admitted_seq in monotonic order."""
    return conn.execute(
        """
        SELECT admitted_seq, owner_id, erasure_num, change_id, needles, removed_texts
        FROM erasures
        WHERE status = 1 AND admitted_seq IS NOT NULL AND admitted_seq > %s
        ORDER BY admitted_seq ASC
        """,
        (since_seq,),
    ).fetchall()


def fetch_content_versions_for_text(conn: psycopg.Connection, owner_id: int, text_num: int) -> list[tuple]:
    return conn.execute(
        """
        SELECT version, kind_id, parts
        FROM content_versions
        WHERE owner_id = %s AND text_num = %s
        ORDER BY version
        """,
        (owner_id, text_num),
    ).fetchall()


def fetch_content_version_kind_and_parts(
    conn: psycopg.Connection,
    owner_id: int,
    text_num: int,
    version: int,
) -> tuple | None:
    return conn.execute(
        """
        SELECT kind_id, parts
        FROM content_versions
        WHERE owner_id = %s AND text_num = %s AND version = %s
        """,
        (owner_id, text_num, version),
    ).fetchone()


def insert_erasure_request(
    cur: psycopg.Cursor,
    *,
    owner_id: int,
    erasure_num: int,
    change_id: int,
    status_code: int,
    reason: str | None,
    needles: list[dict],
) -> None:
    cur.execute(
        """
        INSERT INTO erasures (
            owner_id, erasure_num, change_id, status, physical_state, reason, needles
        )
        VALUES (%s, %s, %s, %s, 'none', %s, %s::JSONB)
        """,
        (owner_id, erasure_num, change_id, status_code, reason, json.dumps(needles)),
    )


def fetch_erasure_row(conn: psycopg.Connection, owner_id: int, erasure_num: int) -> tuple | None:
    return conn.execute(
        """
        SELECT id, change_id, status, physical_state, reason, needles, erased,
               removed_texts, decision_ids, asked_at, decided_at, physical_completed_at
        FROM erasures
        WHERE owner_id = %s AND erasure_num = %s
        """,
        (owner_id, erasure_num),
    ).fetchone()


def fetch_erasure_for_decision(conn: psycopg.Connection, owner_id: int, erasure_num: int) -> tuple | None:
    return conn.execute(
        """
        SELECT id, status, needles, decision_ids, physical_state
        FROM erasures
        WHERE owner_id = %s AND erasure_num = %s
        """,
        (owner_id, erasure_num),
    ).fetchone()


def list_erasure_rows(conn: psycopg.Connection, limit: int) -> list[tuple]:
    return conn.execute(
        """
        SELECT id, owner_id, erasure_num, status, physical_state, reason, asked_at, decided_at, physical_completed_at
        FROM erasures
        ORDER BY id DESC
        LIMIT %s
        """,
        (limit,),
    ).fetchall()


def update_erasure_decision_only(cur: psycopg.Cursor, erasure_pk: int, status_code: int, decision_id: int) -> None:
    cur.execute(
        """
        UPDATE erasures
        SET status = %s,
            decision_ids = array_append(decision_ids, %s),
            decided_at = now()
        WHERE id = %s
        """,
        (status_code, decision_id, erasure_pk),
    )


def fetch_quoting_conversations(conn: psycopg.Connection, plain_pairs: Sequence[tuple[int, int]]) -> list[tuple[int, int]]:
    if not plain_pairs:
        return []
    q_owners = [p[0] for p in plain_pairs]
    q_nums = [p[1] for p in plain_pairs]
    rows = conn.execute(
        """
        SELECT DISTINCT q.conv_owner_id, q.conv_num
        FROM unnest(%s::SMALLINT[], %s::BIGINT[]) AS t(target_owner_id, target_num)
        JOIN quotes q ON q.target_owner_id = t.target_owner_id AND q.target_num = t.target_num
        """,
        (q_owners, q_nums),
    ).fetchall()
    return [(int(o), int(n)) for o, n in rows]


def fetch_lookup_name_maps(cur: psycopg.Cursor) -> tuple[dict[int, str], dict[int, str], dict[int, str]]:
    lic_code_by_id = {int(i): c for i, c in cur.execute("SELECT id, code FROM licenses").fetchall()}
    tag_name_by_id = {int(i): n for i, n in cur.execute("SELECT id, name FROM tags").fetchall()}
    score_name_by_id = {int(i): n for i, n in cur.execute("SELECT id, name FROM score_names").fetchall()}
    return lic_code_by_id, tag_name_by_id, score_name_by_id


def remove_from_decision_targets(cur: psycopg.Cursor, decision_ids: Sequence[int], owner_id: int, text_num: int) -> None:
    if not decision_ids:
        return
    rows = cur.execute(
        """
        SELECT decision_id, bitmap
        FROM decision_targets
        WHERE decision_id = ANY(%s) AND owner_id = %s
        FOR UPDATE
        """,
        (list(set(decision_ids)), owner_id),
    ).fetchall()
    for dec_id, blob in rows:
        bm = BitMap.deserialize(bytes(blob))
        if text_num not in bm:
            continue
        bm.discard(text_num)
        if len(bm) == 0:
            cur.execute(
                "DELETE FROM decision_targets WHERE decision_id = %s AND owner_id = %s",
                (int(dec_id), owner_id),
            )
        else:
            bm.run_optimize()
            cur.execute(
                """
                UPDATE decision_targets
                SET bitmap = %s, text_count = %s
                WHERE decision_id = %s AND owner_id = %s
                """,
                (bm.serialize(), len(bm), int(dec_id), owner_id),
            )


def delete_whole_text(
    cur: psycopg.Cursor,
    owner_id: int,
    text_num: int,
) -> tuple[tuple | None, list[int], set[int], list[int], set[str]]:
    """Delete all DB rows belonging to a fully erased text.

    Returns (texts_current_row, candidate_notice_ids, affected_segment_ids, deleted_score_ids, repack_tables).
    """
    candidate_notices: list[int] = []
    affected_segments: set[int] = set()
    repack_tables: set[str] = set()

    cur_row = cur.execute(
        """
        SELECT status, kind_id, content_length, content_bytes, tags, licenses, decision_ids, notice_id
        FROM texts_current
        WHERE owner_id = %s AND text_num = %s
        FOR UPDATE
        """,
        (owner_id, text_num),
    ).fetchone()
    if cur_row is not None:
        if cur_row[7] is not None:
            candidate_notices.append(int(cur_row[7]))
        remove_from_decision_targets(cur, [int(d) for d in (cur_row[6] or [])], owner_id, text_num)
        repack_tables.add("texts_current")

    hist_notices = cur.execute(
        """
        SELECT DISTINCT notice_id FROM texts_history
        WHERE owner_id = %s AND text_num = %s AND notice_id IS NOT NULL
        """,
        (owner_id, text_num),
    ).fetchall()
    candidate_notices.extend(int(nid) for (nid,) in hist_notices)

    loc_rows = cur.execute(
        """
        SELECT storage, segment_id, staging_id
        FROM content_locations
        WHERE owner_id = %s AND text_num = %s
        """,
        (owner_id, text_num),
    ).fetchall()
    staging_to_delete: list[int] = []
    for storage, seg_id, st_id in loc_rows:
        if storage == "segment" and seg_id is not None:
            affected_segments.add(int(seg_id))
        elif storage == "staging" and st_id is not None:
            staging_to_delete.append(int(st_id))

    if loc_rows:
        cur.execute("DELETE FROM content_locations WHERE owner_id = %s AND text_num = %s", (owner_id, text_num))
        repack_tables.add("content_locations")
    if staging_to_delete:
        cur.execute("DELETE FROM content_staging WHERE id = ANY(%s)", (staging_to_delete,))
        repack_tables.add("content_staging")

    score_rows = cur.execute(
        "DELETE FROM text_scores WHERE owner_id = %s AND text_num = %s RETURNING score_id",
        (owner_id, text_num),
    ).fetchall()
    deleted_score_ids = [int(sid) for (sid,) in score_rows]
    if deleted_score_ids:
        repack_tables.add("text_scores")

    if cur.execute("DELETE FROM text_titles WHERE owner_id = %s AND text_num = %s", (owner_id, text_num)).rowcount:
        repack_tables.add("text_titles")
    cur.execute("DELETE FROM quotes WHERE conv_owner_id = %s AND conv_num = %s", (owner_id, text_num))
    cur.execute("DELETE FROM quotes WHERE target_owner_id = %s AND target_num = %s", (owner_id, text_num))
    cur.execute("DELETE FROM taggings_open WHERE owner_id = %s AND text_num = %s", (owner_id, text_num))
    if cur.execute("DELETE FROM taggings_history WHERE owner_id = %s AND text_num = %s", (owner_id, text_num)).rowcount:
        repack_tables.add("taggings_history")
    if cur.execute("DELETE FROM content_versions WHERE owner_id = %s AND text_num = %s", (owner_id, text_num)).rowcount:
        repack_tables.add("content_versions")
    if cur.execute("DELETE FROM texts_history WHERE owner_id = %s AND text_num = %s", (owner_id, text_num)).rowcount:
        repack_tables.add("texts_history")
    cur.execute("DELETE FROM texts_current WHERE owner_id = %s AND text_num = %s", (owner_id, text_num))
    return cur_row, candidate_notices, affected_segments, deleted_score_ids, repack_tables


def fetch_version_parts_for_text(cur: psycopg.Cursor, owner_id: int, text_num: int) -> list[tuple[int, list[dict]]]:
    rows = cur.execute(
        "SELECT version, parts FROM content_versions WHERE owner_id = %s AND text_num = %s",
        (owner_id, text_num),
    ).fetchall()
    return [(int(ver), parts_json) for ver, parts_json in rows]


def update_content_version_after_cut(
    cur: psycopg.Cursor,
    *,
    owner_id: int,
    text_num: int,
    version: int,
    part_list: list[dict],
    char_len: int,
    byte_len: int,
    change_id: int,
) -> None:
    cur.execute(
        """
        UPDATE content_versions
        SET parts = %s::JSONB, char_length = %s, byte_length = %s, change_id = %s
        WHERE owner_id = %s AND text_num = %s AND version = %s
        """,
        (json.dumps(part_list), char_len, byte_len, change_id, owner_id, text_num, version),
    )


def delete_unreferenced_locations(
    cur: psycopg.Cursor,
    owner_id: int,
    text_num: int,
    kept_hashes: set[bytes],
) -> tuple[set[int], set[str]]:
    """Remove content_locations/staging rows no longer referenced by kept_hashes."""
    affected_segments: set[int] = set()
    repack_tables: set[str] = set()
    stale_locs = cur.execute(
        """
        SELECT sha256, storage, segment_id, staging_id
        FROM content_locations
        WHERE owner_id = %s AND text_num = %s
        """,
        (owner_id, text_num),
    ).fetchall()
    stale_hashes: list[bytes] = []
    staging_to_delete: list[int] = []
    for sha, storage, seg_id, st_id in stale_locs:
        sha_b = bytes(sha)
        if sha_b in kept_hashes:
            continue
        stale_hashes.append(sha_b)
        if storage == "segment" and seg_id is not None:
            affected_segments.add(int(seg_id))
        elif storage == "staging" and st_id is not None:
            staging_to_delete.append(int(st_id))
    if stale_hashes:
        cur.execute(
            """
            DELETE FROM content_locations
            WHERE owner_id = %s AND text_num = %s AND sha256 = ANY(%s)
            """,
            (owner_id, text_num, stale_hashes),
        )
        repack_tables.add("content_locations")
    if staging_to_delete:
        cur.execute("DELETE FROM content_staging WHERE id = ANY(%s)", (staging_to_delete,))
        repack_tables.add("content_staging")
    return affected_segments, repack_tables


def sync_current_text_after_cut(
    cur: psycopg.Cursor,
    owner_id: int,
    text_num: int,
    change_id: int,
    latest_ver_stats: dict[int, tuple[int, int]],
) -> tuple | None:
    """Update texts_current lengths if its active content_version was rewritten."""
    cur_row = cur.execute(
        """
        SELECT revision, status, kind_id, content_version, content_length, content_bytes, tags, licenses
        FROM texts_current
        WHERE owner_id = %s AND text_num = %s
        FOR UPDATE
        """,
        (owner_id, text_num),
    ).fetchone()
    if cur_row is None or int(cur_row[3]) not in latest_ver_stats:
        return None
    c_rev = int(cur_row[0])
    new_chars, new_bytes = latest_ver_stats[int(cur_row[3])]
    cur.execute(
        """
        UPDATE texts_current
        SET revision = %s, change_id = %s, content_length = %s, content_bytes = %s
        WHERE owner_id = %s AND text_num = %s
        """,
        (c_rev + 1, change_id, new_chars, new_bytes, owner_id, text_num),
    )
    return cur_row, new_chars, new_bytes


def delete_orphaned_notices(cur: psycopg.Cursor, candidate_notice_ids: Sequence[int]) -> list[int]:
    if not candidate_notice_ids:
        return []
    rows = cur.execute(
        """
        DELETE FROM notices
        WHERE id = ANY(%s)
          AND NOT EXISTS (SELECT 1 FROM texts_current WHERE notice_id = notices.id)
          AND NOT EXISTS (SELECT 1 FROM texts_history WHERE notice_id = notices.id)
        RETURNING id
        """,
        (sorted(set(candidate_notice_ids)),),
    ).fetchall()
    return [int(r[0]) for r in rows]


def enqueue_erasure_followup_tasks(
    cur: psycopg.Cursor,
    erasure_pk: int,
    segment_ids: set[int],
    snapshot_ids: Sequence[str],
    repack_tables: set[str],
) -> None:
    for seg_id in sorted(segment_ids):
        cur.execute(
            """
            INSERT INTO erasure_segment_tasks (erasure_id, segment_id, state)
            VALUES (%s, %s, 'pending')
            ON CONFLICT (erasure_id, segment_id) DO NOTHING
            """,
            (erasure_pk, seg_id),
        )
    for snap_id in sorted(set(snapshot_ids)):
        cur.execute(
            """
            INSERT INTO erasure_snapshot_tasks (erasure_id, snapshot_id, state)
            VALUES (%s, %s, 'pending')
            ON CONFLICT (erasure_id, snapshot_id) DO NOTHING
            """,
            (erasure_pk, snap_id),
        )
    for table_name in sorted(repack_tables):
        cur.execute(
            """
            INSERT INTO pg_repack_tasks (erasure_id, table_name, state)
            VALUES (%s, %s, 'pending')
            """,
            (erasure_pk, table_name),
        )


def mark_erasure_admitted(
    cur: psycopg.Cursor,
    *,
    erasure_pk: int,
    status_code: int,
    erased_entries: list[dict],
    removed_ids: list[str],
    decision_id: int,
) -> None:
    cur.execute(
        """
        UPDATE erasures
        SET status = %s,
            physical_state = 'pending',
            admitted_seq = COALESCE(admitted_seq, nextval('erasures_admitted_seq')),
            erased = %s::JSONB,
            removed_texts = %s::JSONB,
            decision_ids = array_append(decision_ids, %s),
            decided_at = now()
        WHERE id = %s
        """,
        (status_code, json.dumps(erased_entries), json.dumps(removed_ids), decision_id, erasure_pk),
    )


def notify_erasure(cur: psycopg.Cursor, channel: str, erasure_pk: int, invalidated_pairs: set[tuple[int, int]]) -> None:
    payload = json.dumps(
        {
            "erasure_id": erasure_pk,
            "texts": [[o, n] for o, n in sorted(invalidated_pairs)],
        }
    )
    cur.execute("SELECT pg_notify(%s, %s)", (channel, payload))
