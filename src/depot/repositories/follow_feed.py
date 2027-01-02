"""PostgreSQL repository for read-only commit-ordered upstream follow feeds."""

from collections.abc import Sequence

import psycopg


def fetch_latest_change_id(conn: psycopg.Connection) -> int:
    return int(conn.execute("SELECT COALESCE(MAX(id), 0) FROM changes").fetchone()[0])


def fetch_sealed_changes_page(conn: psycopg.Connection, since_seq: int, fetch_limit: int) -> list[tuple]:
    return conn.execute(
        """
        SELECT id, kind, made_at, commit_seq
        FROM changes
        WHERE commit_seq IS NOT NULL AND commit_seq > %s
        ORDER BY commit_seq ASC
        LIMIT %s
        """,
        (int(since_seq), fetch_limit),
    ).fetchall()


def fetch_reference_lookups(
    conn: psycopg.Connection,
) -> tuple[dict[int, str], dict[int, str], dict[int, str], list[dict], list[dict]]:
    tag_names = {int(i): n for i, n in conn.execute("SELECT id, name FROM tags").fetchall()}
    lic_codes = {int(i): c for i, c in conn.execute("SELECT id, code FROM licenses").fetchall()}
    score_names = {int(i): n for i, n in conn.execute("SELECT id, name FROM score_names").fetchall()}
    licenses_out = [
        {"code": c, "name": n, "text": t}
        for c, n, t in conn.execute("SELECT code, name, text FROM licenses ORDER BY code").fetchall()
    ]
    kinds_out = [
        {"name": n, "meaning": m, "schema": s}
        for n, m, s in conn.execute("SELECT name, meaning, schema FROM kinds ORDER BY name").fetchall()
    ]
    return tag_names, lic_codes, score_names, licenses_out, kinds_out


def fetch_decisions_for_changes(conn: psycopg.Connection, change_ids: Sequence[int]) -> list[tuple]:
    return conn.execute(
        """
        SELECT id, owner_id, decision_num, change_id, account_id, status, made_at, reason,
               signed_account, signed_by, signature
        FROM decisions
        WHERE change_id = ANY(%s)
        ORDER BY id
        """,
        (list(change_ids),),
    ).fetchall()


def fetch_decision_targets_for_ids(conn: psycopg.Connection, dec_ids: Sequence[int]) -> list[tuple]:
    if not dec_ids:
        return []
    return conn.execute(
        """
        SELECT decision_id, owner_id, bitmap, text_count
        FROM decision_targets
        WHERE decision_id = ANY(%s)
        ORDER BY decision_id, owner_id
        """,
        (list(dec_ids),),
    ).fetchall()


def fetch_opaque_accounts(conn: psycopg.Connection, account_ids: Sequence[int]) -> list[tuple]:
    if not account_ids:
        return []
    return conn.execute(
        "SELECT id, created_at FROM accounts WHERE id = ANY(%s) ORDER BY id",
        (sorted(set(account_ids)),),
    ).fetchall()


def fetch_touched_pairs_for_changes(conn: psycopg.Connection, change_ids: Sequence[int]) -> set[tuple[int, int]]:
    pairs: set[tuple[int, int]] = set()
    for oid, tnum in conn.execute(
        "SELECT owner_id, text_num FROM texts_current WHERE change_id = ANY(%s)",
        (list(change_ids),),
    ).fetchall():
        pairs.add((int(oid), int(tnum)))
    for oid, tnum in conn.execute(
        "SELECT DISTINCT owner_id, text_num FROM content_versions WHERE change_id = ANY(%s)",
        (list(change_ids),),
    ).fetchall():
        pairs.add((int(oid), int(tnum)))
    return pairs


def fetch_texts_and_scores_and_versions(
    conn: psycopg.Connection,
    pairs: Sequence[tuple[int, int]],
) -> tuple[list[tuple], list[tuple], list[tuple]]:
    if not pairs:
        return [], [], []
    ordered = sorted(pairs)
    owners_list = [p[0] for p in ordered]
    nums_list = [p[1] for p in ordered]
    t_rows = conn.execute(
        """
        SELECT t.owner_id, t.text_num, t.revision, t.change_id, t.status, t.kind_id,
               t.content_version, t.content_length, t.content_bytes,
               t.tags, t.licenses, t.notice_id, t.title, t.authors, t.address
        FROM unnest(%s::SMALLINT[], %s::BIGINT[]) AS q(owner_id, text_num)
        JOIN texts_current t ON t.owner_id = q.owner_id AND t.text_num = q.text_num
        ORDER BY t.owner_id, t.text_num
        """,
        (owners_list, nums_list),
    ).fetchall()
    score_rows = conn.execute(
        """
        SELECT ts.owner_id, ts.text_num, ts.score_id, ts.value, ts.content_version
        FROM unnest(%s::SMALLINT[], %s::BIGINT[]) AS q(owner_id, text_num)
        JOIN text_scores ts ON ts.owner_id = q.owner_id AND ts.text_num = q.text_num
        """,
        (owners_list, nums_list),
    ).fetchall()
    cv_rows = conn.execute(
        """
        SELECT cv.owner_id, cv.text_num, cv.version, cv.change_id, cv.kind_id,
               cv.parts, cv.char_length, cv.byte_length
        FROM unnest(%s::SMALLINT[], %s::BIGINT[]) AS q(owner_id, text_num)
        JOIN content_versions cv ON cv.owner_id = q.owner_id AND cv.text_num = q.text_num
        ORDER BY cv.owner_id, cv.text_num, cv.version
        """,
        (owners_list, nums_list),
    ).fetchall()
    return t_rows, score_rows, cv_rows


def fetch_notices_by_pks(conn: psycopg.Connection, notice_ids: Sequence[int]) -> list[tuple]:
    if not notice_ids:
        return []
    return conn.execute(
        """
        SELECT n.owner_id, n.notice_num, n.id, n.change_id, n.text
        FROM notices n
        WHERE n.id = ANY(%s)
        ORDER BY n.id
        """,
        (sorted(set(notice_ids)),),
    ).fetchall()


def fetch_erasures_for_changes(conn: psycopg.Connection, change_ids: Sequence[int]) -> list[tuple]:
    return conn.execute(
        """
        SELECT owner_id, erasure_num, change_id, status, physical_state, reason,
               needles, erased, removed_texts, asked_at, decided_at, cut_texts
        FROM erasures
        WHERE (change_id = ANY(%s) OR id IN (
            SELECT e.id FROM erasures e
            JOIN decisions d ON d.id = ANY(e.decision_ids)
            WHERE d.change_id = ANY(%s)
        ))
          AND needles <> '[]'::JSONB
        ORDER BY id
        """,
        (list(change_ids), list(change_ids)),
    ).fetchall()


def fetch_snapshots_for_changes(conn: psycopg.Connection, change_ids: Sequence[int]) -> list[tuple]:
    return conn.execute(
        """
        SELECT id, owner_id, snapshot_num, name, change_id, at_change_id, made_at,
               origin, note, texts, characters, bytes, digest, summary
        FROM snapshots
        WHERE change_id = ANY(%s)
        ORDER BY id
        """,
        (list(change_ids),),
    ).fetchall()


def fetch_snapshot_sets_by_pk(conn: psycopg.Connection, snapshot_pk: int) -> list[tuple]:
    return conn.execute(
        """
        SELECT part, owner_id, bound_change_id, bitmap, text_count
        FROM snapshot_sets
        WHERE snapshot_id = %s
        ORDER BY part, owner_id
        """,
        (snapshot_pk,),
    ).fetchall()
