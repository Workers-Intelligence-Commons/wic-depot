"""PostgreSQL repository for transactional follower replication from an upstream depot."""

import base64
import json

import psycopg
from pyroaring import FrozenBitMap

from ..domain import ids
from ..domain.status import status_to_str
from . import catalog as catalog_repo
from . import erasures as erasures_repo
from .counts import CountDelta
from .lookups import ensure_history_partition, ensure_owner, ensure_score_name, ensure_tag, next_id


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


def resolve_existing_pairs_by_ids(cur: psycopg.Cursor, text_ids: set[str]) -> list[tuple[int, int]]:
    """Resolve entity IDs to existing local (owner_id, text_num) pairs without creating owners."""
    if not text_ids:
        return []
    owner_cache: dict[str, int | None] = {}
    pairs: set[tuple[int, int]] = set()
    for tid in text_ids:
        o_name = ids.owner(tid)
        t_num = ids.number(tid)
        if t_num is None:
            continue
        if o_name not in owner_cache:
            row = cur.execute("SELECT id FROM owners WHERE name = %s", (o_name,)).fetchone()
            owner_cache[o_name] = None if row is None else int(row[0])
        oid = owner_cache[o_name]
        if oid is not None:
            pairs.add((oid, int(t_num)))
    return sorted(pairs)


def upsert_follower_erasure(cur: psycopg.Cursor, er: dict, pull_change_id: int) -> int:
    e_oid = ensure_owner(cur, er["owner"])
    incoming_cuts = sorted(set(er.get("cut_texts") or []))
    er_row = cur.execute(
        """
        INSERT INTO erasures (
            owner_id, erasure_num, change_id, status, physical_state,
            admitted_seq, reason, needles, erased, removed_texts, cut_texts, asked_at, decided_at
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s::JSONB, %s::JSONB, %s::JSONB, %s::JSONB, %s, %s)
        ON CONFLICT (owner_id, erasure_num) DO UPDATE SET
            status = EXCLUDED.status,
            erased = EXCLUDED.erased,
            removed_texts = EXCLUDED.removed_texts,
            cut_texts = COALESCE(
                (
                    SELECT jsonb_agg(DISTINCT val ORDER BY val)
                    FROM jsonb_array_elements_text(
                        COALESCE(erasures.cut_texts, '[]'::JSONB) || COALESCE(EXCLUDED.cut_texts, '[]'::JSONB)
                    ) AS val
                ),
                '[]'::JSONB
            ),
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
            json.dumps(incoming_cuts),
            er["asked_at"],
            er["decided_at"],
        ),
    ).fetchone()
    return int(er_row[0])


def ensure_erasure_admitted_seq(cur: psycopg.Cursor, erasure_pk: int) -> None:
    row = cur.execute("SELECT admitted_seq FROM erasures WHERE id = %s FOR UPDATE", (erasure_pk,)).fetchone()
    if row is not None and row[0] is not None:
        return
    seq = next_id(cur, "erasures_admitted")
    cur.execute(
        "UPDATE erasures SET admitted_seq = %s WHERE id = %s AND admitted_seq IS NULL",
        (seq, erasure_pk),
    )


def append_erasure_cut_texts(cur: psycopg.Cursor, erasure_pk: int, new_cut_ids: list[str]) -> None:
    if not new_cut_ids:
        return
    row = cur.execute("SELECT cut_texts FROM erasures WHERE id = %s FOR UPDATE", (erasure_pk,)).fetchone()
    merged = sorted(set((row[0] if row else None) or []) | set(new_cut_ids))
    cur.execute(
        "UPDATE erasures SET cut_texts = %s::JSONB WHERE id = %s",
        (json.dumps(merged), erasure_pk),
    )


def remove_text_for_follower_erasure(
    cur: psycopg.Cursor,
    rem_oid: int,
    rem_num: int,
) -> tuple[int, set[int], set[int], set[str], list[CountDelta]]:
    """Delete one fully erased text on a follower.

    Returns (texts_deleted, candidate_notices, affected_segments, repack_tables, deltas).
    """
    cand_notices: set[int] = set()
    aff_segs: set[int] = set()
    repack_tbls: set[str] = set()
    deltas: list[CountDelta] = []

    k_names = {int(i): n for i, n in cur.execute("SELECT id, name FROM kinds").fetchall()}
    tag_names = {int(i): n for i, n in cur.execute("SELECT id, name FROM tags").fetchall()}
    lic_codes = {int(i): c for i, c in cur.execute("SELECT id, code FROM licenses").fetchall()}
    score_names = {int(i): n for i, n in cur.execute("SELECT id, name FROM score_names").fetchall()}

    prev_cur = cur.execute(
        """
        SELECT status, kind_id, content_length, content_bytes, tags, licenses, notice_id, decision_ids
        FROM texts_current
        WHERE owner_id = %s AND text_num = %s
        FOR UPDATE
        """,
        (rem_oid, rem_num),
    ).fetchone()
    if prev_cur is not None:
        if prev_cur[6] is not None:
            cand_notices.add(int(prev_cur[6]))
        erasures_repo.remove_from_decision_targets(
            cur, [int(d) for d in (prev_cur[7] or [])], rem_oid, rem_num
        )
    for (nid,) in cur.execute(
        "SELECT DISTINCT notice_id FROM texts_history WHERE owner_id = %s AND text_num = %s AND notice_id IS NOT NULL",
        (rem_oid, rem_num),
    ).fetchall():
        cand_notices.add(int(nid))

    old_score_rows = cur.execute(
        "SELECT score_id FROM text_scores WHERE owner_id = %s AND text_num = %s",
        (rem_oid, rem_num),
    ).fetchall()

    locs = cur.execute(
        """
        DELETE FROM content_locations
        WHERE owner_id = %s AND text_num = %s
        RETURNING storage, segment_id, staging_id
        """,
        (rem_oid, rem_num),
    ).fetchall()
    loc_st: list[int] = []
    for stg, seg_id, st_id in locs:
        if stg == "segment" and seg_id is not None:
            aff_segs.add(int(seg_id))
        elif stg == "staging" and st_id is not None:
            loc_st.append(int(st_id))
    if locs:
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
    if deleted and prev_cur is not None:
        repack_tbls.add("texts_current")
        c_status, c_kind, c_len, c_bytes, c_tags, c_lics, _c_notice, _c_decs = prev_cur
        cl, cb = int(c_len), int(c_bytes)
        deltas.append(CountDelta("texts", "", -1, -cl, -cb))
        deltas.append(CountDelta("status", status_to_str(int(c_status)), -1, -cl, -cb))
        deltas.append(CountDelta("kind", k_names[int(c_kind)], -1, -cl, -cb))
        for tid in c_tags:
            deltas.append(CountDelta("tag", tag_names[int(tid)], -1, -cl, -cb))
        for lid in c_lics:
            deltas.append(CountDelta("license", lic_codes[int(lid)], -1, -cl, -cb))
    for (sid,) in old_score_rows:
        sname = score_names.get(int(sid))
        if sname is not None:
            deltas.append(CountDelta("score", sname, -1, 0, 0))
    return deleted, cand_notices, aff_segs, repack_tbls, deltas


def set_erasure_state(cur: psycopg.Cursor, erasure_pk: int, state: str, *, completed: bool = False) -> None:
    if completed:
        cur.execute(
            "UPDATE erasures SET physical_state = %s, physical_completed_at = now() WHERE id = %s",
            (state, erasure_pk),
        )
    else:
        cur.execute(
            "UPDATE erasures SET physical_state = %s, physical_completed_at = NULL WHERE id = %s",
            (state, erasure_pk),
        )


def upsert_decision_and_targets(
    cur: psycopg.Cursor,
    dec: dict,
    local_aid: int,
    pull_change_id: int,
) -> list[CountDelta]:
    d_oid = ensure_owner(cur, dec["owner"])
    d_num = int(dec["decision_num"])
    d_row = cur.execute(
        """
        INSERT INTO decisions (owner_id, decision_num, change_id, account_id, status, made_at, reason,
                               signed_account, signed_by, signature)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (owner_id, decision_num) DO UPDATE SET
            status = EXCLUDED.status,
            reason = EXCLUDED.reason,
            signed_account = EXCLUDED.signed_account,
            signed_by = EXCLUDED.signed_by,
            signature = EXCLUDED.signature
        RETURNING id
        """,
        (
            d_oid,
            d_num,
            pull_change_id,
            local_aid,
            int(dec["status"]),
            dec["made_at"],
            dec["reason"],
            dec.get("signed_account"),
            dec.get("signed_by"),
            None if dec.get("signature") is None else bytes.fromhex(dec["signature"]),
        ),
    ).fetchone()
    d_pk = int(d_row[0])
    dec_id_str = ids.make(dec["owner"], d_num)
    deltas: list[CountDelta] = []
    for dt in dec.get("targets", []):
        t_oid = ensure_owner(cur, dt["owner"])
        raw_bm = base64.b64decode(dt["bitmap_b64"])
        new_count = int(dt["text_count"])
        prev_row = cur.execute(
            "SELECT text_count FROM decision_targets WHERE decision_id = %s AND owner_id = %s",
            (d_pk, t_oid),
        ).fetchone()
        prev_count = 0 if prev_row is None else int(prev_row[0])
        cur.execute(
            """
            INSERT INTO decision_targets (decision_id, owner_id, bitmap, text_count)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (decision_id, owner_id) DO UPDATE SET
                bitmap = EXCLUDED.bitmap,
                text_count = EXCLUDED.text_count
            """,
            (d_pk, t_oid, raw_bm, new_count),
        )
        if new_count != prev_count:
            deltas.append(CountDelta("decision", dec_id_str, new_count - prev_count, 0, 0))
        nums = [int(n) for n in FrozenBitMap.deserialize(raw_bm)]
        if nums:
            cur.execute(
                """
                UPDATE texts_current
                SET decision_ids = array_append(decision_ids, %s)
                WHERE owner_id = %s AND text_num = ANY(%s)
                  AND NOT (%s = ANY(decision_ids))
                """,
                (d_pk, t_oid, nums, d_pk),
            )
    return deltas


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
) -> tuple[bool, list[int], bool]:
    """Upsert content_version, remove stale staging/locations.

    Returns (invalidated, stale_segments, deleted_staging).
    """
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
    keep_hashes = sorted({bytes.fromhex(p["hash"]) for (pj,) in all_v_parts for p in pj})
    if keep_hashes:
        deleted_locs = cur.execute(
            """
            DELETE FROM content_locations
            WHERE owner_id = %s AND text_num = %s
              AND NOT (sha256 = ANY(%s))
            RETURNING storage, staging_id, segment_id
            """,
            (c_oid, c_num, keep_hashes),
        ).fetchall()
    else:
        deleted_locs = cur.execute(
            """
            DELETE FROM content_locations
            WHERE owner_id = %s AND text_num = %s
            RETURNING storage, staging_id, segment_id
            """,
            (c_oid, c_num),
        ).fetchall()
    stale_staging = [int(sid) for st, sid, _seg in deleted_locs if st == "staging" and sid is not None]
    stale_segments = sorted({int(seg) for st, _sid, seg in deleted_locs if st == "segment" and seg is not None})
    invalidated = bool(deleted_locs)
    if stale_staging:
        cur.execute("DELETE FROM content_staging WHERE id = ANY(%s)", (stale_staging,))
    return invalidated, stale_segments, bool(stale_staging)


def insert_post_cut_erasure_tasks(
    cur: psycopg.Cursor,
    local_owner_id: int,
    pull_change_id: int,
) -> int:
    """Allocate erasure_num and transactional admitted_seq for follower post-cut physical cleanup."""
    cut_erasure_num = next_id(cur, "erasures")
    admitted_seq = next_id(cur, "erasures_admitted")
    cut_er_row = cur.execute(
        "INSERT INTO erasures (owner_id, erasure_num, change_id, status, physical_state, admitted_seq, reason, needles, decided_at) "
        "VALUES (%s, %s, %s, 1, 'pending', %s, 'follower post-cut segment cleanup', '[]'::JSONB, now()) "
        "RETURNING id",
        (local_owner_id, cut_erasure_num, pull_change_id, admitted_seq),
    ).fetchone()
    return int(cut_er_row[0])


def upsert_text_state(
    cur: psycopg.Cursor,
    t: dict,
    *,
    pull_change_id: int,
    lic_id_by_code: dict[str, int],
    kind_id_by_name: dict[str, int],
    notice_pk_by_upstream_id: dict[int, int],
) -> list[CountDelta]:
    t_oid = ensure_owner(cur, t["owner"])
    t_num = int(t["text_num"])
    tag_ids = sorted({ensure_tag(cur, tn) for tn in t["tags"]})
    lic_ids = sorted({lic_id_by_code[lc] for lc in t["licenses"]})
    new_status = int(t["status"])
    new_kind_id = kind_id_by_name[t["kind"]]
    new_len = int(t["content_length"])
    new_bytes = int(t["content_bytes"])
    local_notice_id = None if t["notice_id"] is None else notice_pk_by_upstream_id.get(int(t["notice_id"]))

    deltas: list[CountDelta] = []
    prev_row = cur.execute(
        """
        SELECT
            owner_id, text_num, revision, change_id, status, kind_id,
            content_version, content_length, content_bytes, licenses,
            notice_id, title, authors, address, tags, decision_ids
        FROM texts_current
        WHERE owner_id = %s AND text_num = %s
        FOR UPDATE
        """,
        (t_oid, t_num),
    ).fetchone()
    old_tag_set: set[int] = set()
    if prev_row is not None:
        if int(prev_row[2]) != int(t["revision"]):
            catalog_repo.archive_rows(cur, [prev_row])
        k_names = {v: k for k, v in kind_id_by_name.items()}
        l_codes = {v: k for k, v in lic_id_by_code.items()}
        t_names = {int(i): n for i, n in cur.execute("SELECT id, name FROM tags").fetchall()}
        old_status, old_kind_id, old_len, old_bytes, old_lics, old_tags = (
            prev_row[4],
            prev_row[5],
            prev_row[7],
            prev_row[8],
            prev_row[9],
            prev_row[14],
        )
        old_tag_set = {int(tid) for tid in old_tags}
        ol, ob = int(old_len), int(old_bytes)
        deltas.append(CountDelta("texts", "", -1, -ol, -ob))
        deltas.append(CountDelta("status", status_to_str(int(old_status)), -1, -ol, -ob))
        deltas.append(CountDelta("kind", k_names[int(old_kind_id)], -1, -ol, -ob))
        for tid in old_tags:
            deltas.append(CountDelta("tag", t_names[int(tid)], -1, -ol, -ob))
        for lid in old_lics:
            deltas.append(CountDelta("license", l_codes[int(lid)], -1, -ol, -ob))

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
            new_status,
            new_kind_id,
            int(t["content_version"]),
            new_len,
            new_bytes,
            tag_ids,
            lic_ids,
            local_notice_id,
            t["title"],
            None if t["authors"] is None else json.dumps(t["authors"]),
            t["address"],
        ),
    )

    deltas.append(CountDelta("texts", "", 1, new_len, new_bytes))
    deltas.append(CountDelta("status", status_to_str(new_status), 1, new_len, new_bytes))
    deltas.append(CountDelta("kind", t["kind"], 1, new_len, new_bytes))
    for tn in sorted(set(t["tags"])):
        deltas.append(CountDelta("tag", tn, 1, new_len, new_bytes))
    for lc in sorted(set(t["licenses"])):
        deltas.append(CountDelta("license", lc, 1, new_len, new_bytes))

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
    new_tag_set = set(tag_ids)
    removed_tags = sorted(old_tag_set - new_tag_set)
    added_tags = sorted(new_tag_set - old_tag_set)
    if removed_tags:
        ensure_history_partition(cur, pull_change_id)
        closed = cur.execute(
            """
            DELETE FROM taggings_open
            WHERE owner_id = %s AND text_num = %s AND tag_id = ANY(%s)
            RETURNING tag_id, joined_change
            """,
            (t_oid, t_num, removed_tags),
        ).fetchall()
        if closed:
            cur.executemany(
                """
                INSERT INTO taggings_history (owner_id, text_num, tag_id, joined_change, left_change, change_id)
                VALUES (%s, %s, %s, %s, %s, %s)
                """,
                [(t_oid, t_num, int(tid), int(jc), pull_change_id, pull_change_id) for tid, jc in closed],
            )
    if added_tags:
        cur.executemany(
            """
            INSERT INTO taggings_open (owner_id, text_num, tag_id, joined_change)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT DO NOTHING
            """,
            [(t_oid, t_num, tid, pull_change_id) for tid in added_tags],
        )

    old_scores = {
        int(sid)
        for (sid,) in cur.execute(
            "SELECT score_id FROM text_scores WHERE owner_id = %s AND text_num = %s",
            (t_oid, t_num),
        ).fetchall()
    }
    score_name_by_id = {int(i): n for i, n in cur.execute("SELECT id, name FROM score_names").fetchall()}
    cur.execute("DELETE FROM text_scores WHERE owner_id = %s AND text_num = %s", (t_oid, t_num))
    new_score_ids: set[int] = set()
    for sc in t.get("scores", []):
        sid = ensure_score_name(cur, sc["name"])
        score_name_by_id[sid] = sc["name"]
        new_score_ids.add(sid)
        cur.execute(
            """
            INSERT INTO text_scores (score_id, owner_id, text_num, value, content_version)
            VALUES (%s, %s, %s, %s, %s)
            """,
            (sid, t_oid, t_num, float(sc["value"]), int(sc["content_version"])),
        )
    for sid in old_scores - new_score_ids:
        if sid in score_name_by_id:
            deltas.append(CountDelta("score", score_name_by_id[sid], -1, 0, 0))
    for sid in new_score_ids - old_scores:
        deltas.append(CountDelta("score", score_name_by_id[sid], 1, 0, 0))
    return deltas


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
