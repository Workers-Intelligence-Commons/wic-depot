"""PostgreSQL repository for erasure requests, logical cuts, task queueing, and public feeds."""

import json
from collections.abc import Sequence

import psycopg
from pyroaring import BitMap


from .lookups import next_id


def list_admitted_removed_ids(conn: psycopg.Connection) -> set[str]:
    """Return all text IDs removed whole by admitted erasures."""
    rows = conn.execute("SELECT removed_texts FROM erasures WHERE status = 1").fetchall()
    return {tid for (rlist,) in rows for tid in (rlist or [])}


def fetch_admitted_erasures_for_texts(conn_or_cur, text_ids: Sequence[str]) -> list[tuple]:
    """Return (removed_texts, cut_texts) for admitted erasures touching any of text_ids."""
    unique = list(dict.fromkeys(text_ids))
    if not unique:
        return []
    return conn_or_cur.execute(
        """
        SELECT removed_texts, cut_texts
        FROM erasures
        WHERE status = 1
          AND (removed_texts ?| %s OR cut_texts ?| %s)
        """,
        (unique, unique),
    ).fetchall()


def fetch_admitted_erased_entries_since(conn_or_cur, since_seq: int) -> tuple[int, list[dict]]:
    """Return (max_admitted_seq, entries) for admitted erasures with admitted_seq > since_seq."""
    rows = conn_or_cur.execute(
        """
        SELECT admitted_seq, erased
        FROM erasures
        WHERE status = 1
          AND erased IS NOT NULL
          AND erased <> '[]'::JSONB
          AND admitted_seq > %s
        ORDER BY admitted_seq ASC
        """,
        (int(since_seq),),
    ).fetchall()
    max_seq = int(since_seq)
    entries: list[dict] = []
    for seq, er_list in rows:
        if seq is not None and int(seq) > max_seq:
            max_seq = int(seq)
        for entry in er_list or []:
            if isinstance(entry, dict) and "length" in entry and "hash_a" in entry:
                item = {"length": int(entry["length"]), "hash_a": bytes.fromhex(entry["hash_a"])}
                if entry.get("hash_b"):
                    item["hash_b"] = bytes.fromhex(entry["hash_b"])
                entries.append(item)
    return max_seq, entries


def lock_erasures_admitted_for_share(cur: psycopg.Cursor) -> None:
    """Take a FOR SHARE lock on id_counters('erasures_admitted') to serialize against decide_erasure."""
    cur.execute("SELECT last_value FROM id_counters WHERE name = 'erasures_admitted' FOR SHARE").fetchone()


def list_admitted_erasures_since(conn: psycopg.Connection, since_seq: int) -> list[tuple]:
    """Return admitted erasures strictly after admitted_seq in monotonic order."""
    return conn.execute(
        """
        SELECT admitted_seq, owner_id, erasure_num, change_id, needles, removed_texts, cut_texts
        FROM erasures
        WHERE status = 1 AND admitted_seq IS NOT NULL AND admitted_seq > %s
        ORDER BY admitted_seq ASC
        """,
        (since_seq,),
    ).fetchall()


def fetch_content_versions_for_text(conn_or_cur, owner_id: int, text_num: int) -> list[tuple]:
    return conn_or_cur.execute(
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
        SELECT kind_id, char_length, parts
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
               removed_texts, cut_texts, decision_ids, asked_at, decided_at, physical_completed_at
        FROM erasures
        WHERE owner_id = %s AND erasure_num = %s
        """,
        (owner_id, erasure_num),
    ).fetchone()


def fetch_erasure_for_decision(cur: psycopg.Cursor, owner_id: int, erasure_num: int) -> tuple | None:
    return cur.execute(
        """
        SELECT id, status, needles, decision_ids, physical_state
        FROM erasures
        WHERE owner_id = %s AND erasure_num = %s
        FOR UPDATE
        """,
        (owner_id, erasure_num),
    ).fetchone()


def lock_texts_for_update(cur: psycopg.Cursor, pairs: Sequence[tuple[int, int]]) -> list[tuple[int, int]]:
    """Lock texts_current rows FOR UPDATE in deterministic ascending (owner_id, text_num) order."""
    if not pairs:
        return []
    ordered = sorted(set((int(o), int(n)) for o, n in pairs))
    owners = [p[0] for p in ordered]
    nums = [p[1] for p in ordered]
    rows = cur.execute(
        """
        SELECT t.owner_id, t.text_num
        FROM unnest(%s::SMALLINT[], %s::BIGINT[]) AS q(owner_id, text_num)
        JOIN texts_current t ON t.owner_id = q.owner_id AND t.text_num = q.text_num
        ORDER BY t.owner_id, t.text_num
        FOR UPDATE OF t
        """,
        (owners, nums),
    ).fetchall()
    return [(int(o), int(n)) for o, n in rows]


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


def fetch_quoting_conversations(conn_or_cur, plain_pairs: Sequence[tuple[int, int]]) -> list[tuple[int, int]]:
    if not plain_pairs:
        return []
    q_owners = [p[0] for p in plain_pairs]
    q_nums = [p[1] for p in plain_pairs]
    rows = conn_or_cur.execute(
        """
        SELECT DISTINCT q.conv_owner_id, q.conv_num
        FROM unnest(%s::SMALLINT[], %s::BIGINT[]) AS t(target_owner_id, target_num)
        JOIN quotes q ON q.target_owner_id = t.target_owner_id AND q.target_num = t.target_num
        ORDER BY q.conv_owner_id, q.conv_num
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
        DELETE FROM content_locations
        WHERE owner_id = %s AND text_num = %s
        RETURNING storage, segment_id, staging_id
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
    """Atomically remove content_locations/staging rows no longer referenced by kept_hashes."""
    affected_segments: set[int] = set()
    repack_tables: set[str] = set()
    if kept_hashes:
        deleted_rows = cur.execute(
            """
            DELETE FROM content_locations
            WHERE owner_id = %s AND text_num = %s
              AND NOT (sha256 = ANY(%s))
            RETURNING storage, segment_id, staging_id
            """,
            (owner_id, text_num, sorted(kept_hashes)),
        ).fetchall()
    else:
        deleted_rows = cur.execute(
            """
            DELETE FROM content_locations
            WHERE owner_id = %s AND text_num = %s
            RETURNING storage, segment_id, staging_id
            """,
            (owner_id, text_num),
        ).fetchall()

    staging_to_delete: list[int] = []
    for storage, seg_id, st_id in deleted_rows:
        if storage == "segment" and seg_id is not None:
            affected_segments.add(int(seg_id))
        elif storage == "staging" and st_id is not None:
            staging_to_delete.append(int(st_id))
    if deleted_rows:
        repack_tables.add("content_locations")
    if staging_to_delete:
        cur.execute("DELETE FROM content_staging WHERE id = ANY(%s)", (staging_to_delete,))
        repack_tables.add("content_staging")
    return affected_segments, repack_tables


def sync_current_text_after_cut(
    cur: psycopg.Cursor,
    owner_id: int,
    text_num: int,
    _change_id: int,
    latest_ver_stats: dict[int, tuple[int, int]],
) -> tuple[tuple | None, int, int, bool]:
    """Update texts_current and matching texts_history lengths without bumping revision."""
    history_updated = False
    for ver, (new_chars, new_bytes) in latest_ver_stats.items():
        res = cur.execute(
            """
            UPDATE texts_history
            SET content_length = %s, content_bytes = %s
            WHERE owner_id = %s AND text_num = %s AND content_version = %s
            """,
            (new_chars, new_bytes, owner_id, text_num, int(ver)),
        )
        if int(res.rowcount or 0) > 0:
            history_updated = True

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
        return None, 0, 0, history_updated
    new_chars, new_bytes = latest_ver_stats[int(cur_row[3])]
    cur.execute(
        """
        UPDATE texts_current
        SET content_length = %s, content_bytes = %s
        WHERE owner_id = %s AND text_num = %s
        """,
        (new_chars, new_bytes, owner_id, text_num),
    )
    return cur_row, new_chars, new_bytes, history_updated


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
    cut_ids: Sequence[str] = (),
) -> None:
    existing = cur.execute("SELECT admitted_seq FROM erasures WHERE id = %s FOR UPDATE", (erasure_pk,)).fetchone()
    admitted_seq = None if existing is None else existing[0]
    if admitted_seq is None:
        admitted_seq = next_id(cur, "erasures_admitted")
    cur.execute(
        """
        UPDATE erasures
        SET status = %s,
            physical_state = 'pending',
            admitted_seq = %s,
            erased = %s::JSONB,
            removed_texts = %s::JSONB,
            cut_texts = %s::JSONB,
            decision_ids = array_append(decision_ids, %s),
            decided_at = now()
        WHERE id = %s
        """,
        (
            status_code,
            admitted_seq,
            json.dumps(erased_entries),
            json.dumps(removed_ids),
            json.dumps(sorted(set(cut_ids))),
            decision_id,
            erasure_pk,
        ),
    )


MAX_NOTIFY_BYTES = 7_500
MAX_NOTIFY_CHUNKING_PAIRS = 3_000


def notify_erasure(cur: psycopg.Cursor, channel: str, erasure_pk: int, invalidated_pairs: set[tuple[int, int]]) -> None:
    """Emit erasure cache invalidation notifications safely under PostgreSQL's 8,000-byte limit."""
    ordered = [[o, n] for o, n in sorted(invalidated_pairs)]
    if not ordered:
        return
    full_payload = json.dumps({"erasure_id": erasure_pk, "texts": ordered})
    if len(full_payload.encode("utf-8")) <= MAX_NOTIFY_BYTES:
        cur.execute("SELECT pg_notify(%s, %s)", (channel, full_payload))
        return
    if len(ordered) > MAX_NOTIFY_CHUNKING_PAIRS:
        clear_payload = json.dumps({"erasure_id": erasure_pk, "clear": True})
        cur.execute("SELECT pg_notify(%s, %s)", (channel, clear_payload))
        return

    chunk: list[list[int]] = []
    for pair in ordered:
        chunk.append(pair)
        encoded = json.dumps({"erasure_id": erasure_pk, "texts": chunk})
        if len(encoded.encode("utf-8")) > MAX_NOTIFY_BYTES:
            chunk.pop()
            if chunk:
                cur.execute(
                    "SELECT pg_notify(%s, %s)",
                    (channel, json.dumps({"erasure_id": erasure_pk, "texts": chunk})),
                )
            chunk = [pair]
    if chunk:
        cur.execute(
            "SELECT pg_notify(%s, %s)",
            (channel, json.dumps({"erasure_id": erasure_pk, "texts": chunk})),
        )
