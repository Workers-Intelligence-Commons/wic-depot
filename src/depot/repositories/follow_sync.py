"""PostgreSQL repository for transactional follower replication from an upstream depot."""

import base64
import json

import psycopg

from .lookups import ensure_owner, ensure_score_name, ensure_tag, next_id


def last_pull_seq(conn: psycopg.Connection, local_owner_id: int) -> int:
    row = conn.execute(
        """
        SELECT upstream_commit_seq
        FROM pulls
        WHERE depot_owner_id = %s
        ORDER BY id DESC
        LIMIT 1
        """,
        (local_owner_id,),
    ).fetchone()
    return 0 if row is None else int(row[0])


def part_exists_locally(conn: psycopg.Connection, owner_name: str, text_num: int, sha256: bytes) -> bool:
    return (
        conn.execute(
            """
            SELECT 1
            FROM content_locations cl
            JOIN owners o ON o.id = cl.owner_id
            WHERE o.name = %s AND cl.text_num = %s AND cl.sha256 = %s
            """,
            (owner_name, text_num, sha256),
        ).fetchone()
        is not None
    )


def sync_reference_lookups(
    cur: psycopg.Cursor,
    licenses_list: list[dict],
    kinds_list: list[dict],
) -> tuple[dict[str, int], dict[str, int]]:
    for lic in licenses_list:
        cur.execute(
            """
            INSERT INTO licenses (code, name, text)
            VALUES (%s, %s, %s)
            ON CONFLICT (code) DO UPDATE SET name = EXCLUDED.name, text = EXCLUDED.text
            """,
            (lic["code"], lic["name"], lic["text"]),
        )
    for k in kinds_list:
        cur.execute(
            """
            INSERT INTO kinds (name, meaning, schema)
            VALUES (%s, %s, %s::JSONB)
            ON CONFLICT (name) DO UPDATE SET meaning = EXCLUDED.meaning, schema = EXCLUDED.schema
            """,
            (k["name"], k["meaning"], json.dumps(k["schema"])),
        )
    lic_id_by_code = {c: int(i) for i, c in cur.execute("SELECT id, code FROM licenses").fetchall()}
    kind_id_by_name = {n: int(i) for i, n in cur.execute("SELECT id, name FROM kinds").fetchall()}
    return lic_id_by_code, kind_id_by_name


def map_upstream_account(cur: psycopg.Cursor, upstream_owner_id: int, upstream_account_id: int) -> int:
    existing = cur.execute(
        """
        SELECT local_account_id FROM follower_accounts
        WHERE upstream_owner_id = %s AND upstream_account_id = %s
        """,
        (upstream_owner_id, upstream_account_id),
    ).fetchone()
    if existing is not None:
        return int(existing[0])
    local_aid = int(cur.execute("INSERT INTO accounts DEFAULT VALUES RETURNING id").fetchone()[0])
    cur.execute(
        """
        INSERT INTO follower_accounts (upstream_owner_id, upstream_account_id, local_account_id)
        VALUES (%s, %s, %s)
        """,
        (upstream_owner_id, upstream_account_id, local_aid),
    )
    return local_aid


def sync_notices(cur: psycopg.Cursor, notices: list[dict], pull_change_id: int) -> dict[int, int]:
    notice_pk_by_key: dict[tuple[str, int], int] = {}
    for n in notices:
        n_oid = ensure_owner(cur, n["owner"])
        n_row = cur.execute(
            """
            INSERT INTO notices (owner_id, notice_num, change_id, text)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (owner_id, notice_num) DO UPDATE SET text = EXCLUDED.text
            RETURNING id
            """,
            (n_oid, int(n["notice_num"]), pull_change_id, n["text"]),
        ).fetchone()
        notice_pk_by_key[(n["owner"], int(n["notice_num"]))] = int(n_row[0])
    return {int(n["id"]): notice_pk_by_key[(n["owner"], int(n["notice_num"]))] for n in notices}


def upsert_follower_erasure(cur: psycopg.Cursor, er: dict, pull_change_id: int) -> int:
    e_oid = ensure_owner(cur, er["owner"])
    er_row = cur.execute(
        """
        INSERT INTO erasures (
            owner_id, erasure_num, change_id, status, physical_state,
            admitted_seq, reason, needles, erased, removed_texts, asked_at, decided_at
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s::JSONB, %s::JSONB, %s::JSONB, %s, %s)
        ON CONFLICT (owner_id, erasure_num) DO UPDATE SET
            status = EXCLUDED.status,
            erased = EXCLUDED.erased,
            removed_texts = EXCLUDED.removed_texts,
            decided_at = EXCLUDED.decided_at,
            admitted_seq = COALESCE(erasures.admitted_seq, EXCLUDED.admitted_seq)
        RETURNING id
        """,
        (
            e_oid,
            int(er["erasure_num"]),
            pull_change_id,
            int(er["status"]),
            "none",
            None,
            er["reason"],
            json.dumps(er["needles"]),
            None if er["erased"] is None else json.dumps(er["erased"]),
            json.dumps(er["removed_texts"] or []),
            er["asked_at"],
            er["decided_at"],
        ),
    ).fetchone()
    return int(er_row[0])


def ensure_erasure_admitted_seq(cur: psycopg.Cursor, erasure_pk: int) -> None:
    cur.execute(
        "UPDATE erasures SET admitted_seq = COALESCE(admitted_seq, nextval('erasures_admitted_seq')) WHERE id = %s",
        (erasure_pk,),
    )


def remove_text_for_follower_erasure(
    cur: psycopg.Cursor,
    rem_oid: int,
    rem_num: int,
) -> tuple[int, set[int], set[int], set[str]]:
    """Delete one fully erased text on a follower.

    Returns (texts_deleted, candidate_notices, affected_segments, repack_tables).
    """
    cand_notices: set[int] = set()
    aff_segs: set[int] = set()
    repack_tbls: set[str] = set()

    for (nid,) in cur.execute(
        "SELECT notice_id FROM texts_current WHERE owner_id = %s AND text_num = %s AND notice_id IS NOT NULL",
        (rem_oid, rem_num),
    ).fetchall():
        cand_notices.add(int(nid))
    for (nid,) in cur.execute(
        "SELECT DISTINCT notice_id FROM texts_history WHERE owner_id = %s AND text_num = %s AND notice_id IS NOT NULL",
        (rem_oid, rem_num),
    ).fetchall():
        cand_notices.add(int(nid))

    locs = cur.execute(
        "SELECT storage, segment_id, staging_id FROM content_locations WHERE owner_id = %s AND text_num = %s",
        (rem_oid, rem_num),
    ).fetchall()
    loc_st: list[int] = []
    for stg, seg_id, st_id in locs:
        if stg == "segment" and seg_id is not None:
            aff_segs.add(int(seg_id))
        elif stg == "staging" and st_id is not None:
            loc_st.append(int(st_id))
    if locs:
        cur.execute("DELETE FROM content_locations WHERE owner_id = %s AND text_num = %s", (rem_oid, rem_num))
        repack_tbls.add("content_locations")
    if loc_st:
        cur.execute("DELETE FROM content_staging WHERE id = ANY(%s)", (loc_st,))
        repack_tbls.add("content_staging")

    cur.execute("DELETE FROM quotes WHERE conv_owner_id = %s AND conv_num = %s", (rem_oid, rem_num))
    cur.execute("DELETE FROM quotes WHERE target_owner_id = %s AND target_num = %s", (rem_oid, rem_num))
    if cur.execute("DELETE FROM content_versions WHERE owner_id = %s AND text_num = %s", (rem_oid, rem_num)).rowcount:
        repack_tbls.add("content_versions")
    cur.execute("DELETE FROM text_scores WHERE owner_id = %s AND text_num = %s", (rem_oid, rem_num))
    if cur.execute("DELETE FROM text_titles WHERE owner_id = %s AND text_num = %s", (rem_oid, rem_num)).rowcount:
        repack_tbls.add("text_titles")
    cur.execute("DELETE FROM taggings_open WHERE owner_id = %s AND text_num = %s", (rem_oid, rem_num))
    cur.execute("DELETE FROM taggings_history WHERE owner_id = %s AND text_num = %s", (rem_oid, rem_num))
    if cur.execute("DELETE FROM texts_history WHERE owner_id = %s AND text_num = %s", (rem_oid, rem_num)).rowcount:
        repack_tbls.add("texts_history")
    deleted = int(
        cur.execute("DELETE FROM texts_current WHERE owner_id = %s AND text_num = %s", (rem_oid, rem_num)).rowcount or 0
    )
    if deleted:
        repack_tbls.add("texts_current")
    return deleted, cand_notices, aff_segs, repack_tbls


def set_erasure_state(cur: psycopg.Cursor, erasure_pk: int, state: str, *, completed: bool = False) -> None:
    if completed:
        cur.execute(
            "UPDATE erasures SET physical_state = %s, physical_completed_at = now() WHERE id = %s",
            (state, erasure_pk),
        )
    else:
        cur.execute("UPDATE erasures SET physical_state = %s WHERE id = %s", (state, erasure_pk))


def upsert_decision_and_targets(cur: psycopg.Cursor, dec: dict, local_aid: int, pull_change_id: int) -> None:
    d_oid = ensure_owner(cur, dec["owner"])
    d_row = cur.execute(
        """
        INSERT INTO decisions (owner_id, decision_num, change_id, account_id, status, made_at, reason)
        VALUES (%s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (owner_id, decision_num) DO UPDATE SET
            status = EXCLUDED.status,
            reason = EXCLUDED.reason
        RETURNING id
        """,
        (
            d_oid,
            int(dec["decision_num"]),
            pull_change_id,
            local_aid,
            int(dec["status"]),
            dec["made_at"],
            dec["reason"],
        ),
    ).fetchone()
    d_pk = int(d_row[0])
    for dt in dec.get("targets", []):
        t_oid = ensure_owner(cur, dt["owner"])
        cur.execute(
            """
            INSERT INTO decision_targets (decision_id, owner_id, bitmap, text_count)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (decision_id, owner_id) DO UPDATE SET
                bitmap = EXCLUDED.bitmap,
                text_count = EXCLUDED.text_count
            """,
            (d_pk, t_oid, base64.b64decode(dt["bitmap_b64"]), int(dt["text_count"])),
        )


def upsert_content_version_and_find_stale(
    cur: psycopg.Cursor,
    *,
    c_oid: int,
    c_num: int,
    version: int,
    pull_change_id: int,
    kind_id: int,
    parts_json: list[dict],
    char_length: int,
    byte_length: int,
) -> tuple[bool, list[int]]:
    """Upsert content_version, remove stale staging/locations, return (invalidated, stale_segments)."""
    cur.execute(
        """
        INSERT INTO content_versions (
            owner_id, text_num, version, change_id, kind_id, parts, char_length, byte_length
        )
        VALUES (%s, %s, %s, %s, %s, %s::JSONB, %s, %s)
        ON CONFLICT (owner_id, text_num, version) DO UPDATE SET
            parts = EXCLUDED.parts,
            char_length = EXCLUDED.char_length,
            byte_length = EXCLUDED.byte_length
        """,
        (c_oid, c_num, version, pull_change_id, kind_id, json.dumps(parts_json), char_length, byte_length),
    )
    all_v_parts = cur.execute(
        "SELECT parts FROM content_versions WHERE owner_id = %s AND text_num = %s",
        (c_oid, c_num),
    ).fetchall()
    keep_hashes = {bytes.fromhex(p["hash"]) for (pj,) in all_v_parts for p in pj}
    stale_locs = cur.execute(
        """
        SELECT sha256, storage, staging_id, segment_id
        FROM content_locations
        WHERE owner_id = %s AND text_num = %s
        """,
        (c_oid, c_num),
    ).fetchall()
    stale_sha = [bytes(s) for s, _st, _sid, _seg in stale_locs if bytes(s) not in keep_hashes]
    stale_staging = [
        int(sid) for s, st, sid, _seg in stale_locs if bytes(s) not in keep_hashes and st == "staging" and sid is not None
    ]
    stale_segments = sorted(
        {int(seg) for s, st, _sid, seg in stale_locs if bytes(s) not in keep_hashes and st == "segment" and seg is not None}
    )
    invalidated = False
    if stale_sha:
        cur.execute(
            "DELETE FROM content_locations WHERE owner_id = %s AND text_num = %s AND sha256 = ANY(%s)",
            (c_oid, c_num, stale_sha),
        )
        invalidated = True
    if stale_staging:
        cur.execute("DELETE FROM content_staging WHERE id = ANY(%s)", (stale_staging,))
    return invalidated, stale_segments


def insert_post_cut_erasure_tasks(
    cur: psycopg.Cursor,
    local_owner_id: int,
    pull_change_id: int,
    stale_segments: list[int],
) -> int:
    """Allocate erasure_num via id_counters and queue pending segment rewrite tasks."""
    cut_erasure_num = next_id(cur, "erasures")
    cut_er_row = cur.execute(
        "INSERT INTO erasures (owner_id, erasure_num, change_id, status, physical_state, reason, needles) "
        "VALUES (%s, %s, %s, 1, 'pending', 'follower post-cut segment cleanup', '[]'::JSONB) "
        "RETURNING id",
        (local_owner_id, cut_erasure_num, pull_change_id),
    ).fetchone()
    cut_er_pk = int(cut_er_row[0])
    for seg_id in stale_segments:
        cur.execute(
            "INSERT INTO erasure_segment_tasks (erasure_id, segment_id, state) VALUES (%s, %s, 'pending') ON CONFLICT DO NOTHING",
            (cut_er_pk, seg_id),
        )
    return cut_er_pk


def upsert_text_state(
    cur: psycopg.Cursor,
    t: dict,
    *,
    pull_change_id: int,
    lic_id_by_code: dict[str, int],
    kind_id_by_name: dict[str, int],
    notice_pk_by_upstream_id: dict[int, int],
) -> None:
    t_oid = ensure_owner(cur, t["owner"])
    t_num = int(t["text_num"])
    tag_ids = sorted({ensure_tag(cur, tn) for tn in t["tags"]})
    lic_ids = sorted({lic_id_by_code[lc] for lc in t["licenses"]})
    local_notice_id = None if t["notice_id"] is None else notice_pk_by_upstream_id.get(int(t["notice_id"]))
    cur.execute(
        """
        INSERT INTO texts_current (
            owner_id, text_num, revision, change_id, status, kind_id,
            content_version, content_length, content_bytes,
            tags, licenses, notice_id, title, authors, address
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::JSONB, %s)
        ON CONFLICT (owner_id, text_num) DO UPDATE SET
            revision = EXCLUDED.revision,
            change_id = EXCLUDED.change_id,
            status = EXCLUDED.status,
            kind_id = EXCLUDED.kind_id,
            content_version = EXCLUDED.content_version,
            content_length = EXCLUDED.content_length,
            content_bytes = EXCLUDED.content_bytes,
            tags = EXCLUDED.tags,
            licenses = EXCLUDED.licenses,
            notice_id = EXCLUDED.notice_id,
            title = EXCLUDED.title,
            authors = EXCLUDED.authors,
            address = EXCLUDED.address
        """,
        (
            t_oid,
            t_num,
            int(t["revision"]),
            pull_change_id,
            int(t["status"]),
            kind_id_by_name[t["kind"]],
            int(t["content_version"]),
            int(t["content_length"]),
            int(t["content_bytes"]),
            tag_ids,
            lic_ids,
            local_notice_id,
            t["title"],
            None if t["authors"] is None else json.dumps(t["authors"]),
            t["address"],
        ),
    )
    if t["title"] is None:
        cur.execute("DELETE FROM text_titles WHERE owner_id = %s AND text_num = %s", (t_oid, t_num))
    else:
        cur.execute(
            """
            INSERT INTO text_titles (owner_id, text_num, title)
            VALUES (%s, %s, %s)
            ON CONFLICT (owner_id, text_num) DO UPDATE SET title = EXCLUDED.title
            """,
            (t_oid, t_num, t["title"]),
        )
    cur.execute("DELETE FROM taggings_open WHERE owner_id = %s AND text_num = %s", (t_oid, t_num))
    if tag_ids:
        cur.executemany(
            """
            INSERT INTO taggings_open (owner_id, text_num, tag_id, joined_change)
            VALUES (%s, %s, %s, %s)
            """,
            [(t_oid, t_num, tid, pull_change_id) for tid in tag_ids],
        )
    cur.execute("DELETE FROM text_scores WHERE owner_id = %s AND text_num = %s", (t_oid, t_num))
    for sc in t.get("scores", []):
        sid = ensure_score_name(cur, sc["name"])
        cur.execute(
            """
            INSERT INTO text_scores (score_id, owner_id, text_num, value, content_version)
            VALUES (%s, %s, %s, %s, %s)
            """,
            (sid, t_oid, t_num, float(sc["value"]), int(sc["content_version"])),
        )


def upsert_snapshot_with_sets(cur: psycopg.Cursor, snap: dict, pull_change_id: int) -> None:
    s_oid = ensure_owner(cur, snap["owner"])
    s_row = cur.execute(
        """
        INSERT INTO snapshots (
            owner_id, snapshot_num, name, change_id, at_change_id, made_at,
            origin, note, texts, characters, bytes, digest, summary
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s::JSONB, %s, %s, %s, %s, %s, %s::JSONB)
        ON CONFLICT (owner_id, snapshot_num) DO NOTHING
        RETURNING id
        """,
        (
            s_oid,
            int(snap["snapshot_num"]),
            snap["name"],
            pull_change_id,
            int(snap["at_change_id"]),
            snap["made_at"],
            json.dumps(snap["origin"]),
            snap["note"],
            int(snap["texts"]),
            int(snap["characters"]),
            int(snap["bytes"]),
            snap["digest"],
            json.dumps(snap["summary"]),
        ),
    ).fetchone()
    if s_row is None:
        return
    s_pk = int(s_row[0])
    for ss in snap["sets"]:
        ss_oid = ensure_owner(cur, ss["owner"])
        cur.execute(
            """
            INSERT INTO snapshot_sets (
                snapshot_id, part, owner_id, bound_change_id, bitmap, text_count
            )
            VALUES (%s, %s, %s, %s, %s, %s)
            """,
            (
                s_pk,
                int(ss["part"]),
                ss_oid,
                int(ss["bound_change_id"]),
                base64.b64decode(ss["bitmap_b64"]),
                int(ss["text_count"]),
            ),
        )


def record_pull(cur: psycopg.Cursor, local_owner_id: int, pull_change_id: int, upstream_name: str, seq: int) -> None:
    cur.execute(
        """
        INSERT INTO pulls (depot_owner_id, change_id, upstream_name, upstream_commit_seq)
        VALUES (%s, %s, %s, %s)
        """,
        (local_owner_id, pull_change_id, upstream_name, seq),
    )
