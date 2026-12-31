"""PostgreSQL repository for catalog writes, reads, archives, quotes, and /v1/ public reads."""

import json
from collections import defaultdict
from collections.abc import Sequence

import psycopg
from pyroaring import BitMap

from ..domain import ids, parts, quotes
from ..domain.errors import NotFound, Refused
from ..ports.segment_store import SegmentStore
from .counts import CountDelta
from .lookups import ensure_history_partition, next_id, parse_entity_id
from .segment_compactor import stage_part, write_dedicated_segment
from .segment_dicts import ZstdDictStore

DEDICATED_PART_THRESHOLD = 16 << 20  # parts above 16 MiB go straight to dedicated segments


def fetch_current_rows(cur, text_ids: Sequence[str]) -> list[tuple]:
    """Fetch and FOR UPDATE lock texts_current rows for the given entity ids."""
    if not text_ids:
        return []
    pairs = [parse_entity_id(cur, tid) for tid in dict.fromkeys(text_ids)]
    return fetch_current_rows_by_pairs(cur, pairs)


def fetch_current_rows_by_pairs(cur, pairs: Sequence[tuple[int, int]]) -> list[tuple]:
    """Fetch and FOR UPDATE lock texts_current rows for (owner_id, text_num) pairs."""
    if not pairs:
        return []
    ordered = sorted(set((int(o), int(n)) for o, n in pairs))
    owners = [p[0] for p in ordered]
    nums = [p[1] for p in ordered]
    return cur.execute(
        """
        SELECT
            t.owner_id, t.text_num, t.revision, t.change_id, t.status, t.kind_id,
            t.content_version, t.content_length, t.content_bytes, t.licenses,
            t.notice_id, t.title, t.authors, t.address, t.tags, t.decision_ids
        FROM unnest(%s::SMALLINT[], %s::BIGINT[]) AS q(owner_id, text_num)
        JOIN texts_current t ON t.owner_id = q.owner_id AND t.text_num = q.text_num
        ORDER BY t.owner_id, t.text_num
        FOR UPDATE OF t
        """,
        (owners, nums),
    ).fetchall()


def fetch_text_kind_name(conn: psycopg.Connection, text_id: str) -> tuple[int, int, str] | None:
    """Look up (owner_id, text_num, kind_name) for a text_id without locking."""
    owner_name = ids.owner(text_id)
    text_num = ids.number(text_id)
    if text_num is None or text_num < 0 or text_id != ids.make(owner_name, text_num):
        return None
    row = conn.execute(
        """
        SELECT t.owner_id, t.text_num, k.name
        FROM texts_current t
        JOIN owners o ON o.id = t.owner_id
        JOIN kinds k ON k.id = t.kind_id
        WHERE o.name = %s AND t.text_num = %s
        """,
        (owner_name, text_num),
    ).fetchone()
    if row is None:
        return None
    return int(row[0]), int(row[1]), str(row[2])


def resolve_quote_target_pairs(cur, content_json: str) -> list[tuple[int, int]]:
    """Return sorted unique (owner_id, text_num) pairs quoted by a conversation JSON payload."""
    parsed = json.loads(content_json)
    targets = quotes.quoted(parsed)
    if not targets:
        return []
    owner_cache: dict[str, int | None] = {}
    pairs: set[tuple[int, int]] = set()
    for target_id in targets:
        o_name = ids.owner(target_id)
        t_num = ids.number(target_id)
        if t_num is None:
            continue
        if o_name not in owner_cache:
            row = cur.execute("SELECT id FROM owners WHERE name = %s", (o_name,)).fetchone()
            owner_cache[o_name] = None if row is None else int(row[0])
        oid = owner_cache[o_name]
        if oid is not None:
            pairs.add((oid, int(t_num)))
    return sorted(pairs)


def lock_texts_for_share(cur, pairs: Sequence[tuple[int, int]]) -> None:
    """Lock texts_current rows FOR SHARE in deterministic ascending (owner_id, text_num) order."""
    if not pairs:
        return
    ordered = sorted(set((int(o), int(n)) for o, n in pairs))
    owners = [p[0] for p in ordered]
    nums = [p[1] for p in ordered]
    cur.execute(
        """
        SELECT t.owner_id, t.text_num
        FROM unnest(%s::SMALLINT[], %s::BIGINT[]) AS q(owner_id, text_num)
        JOIN texts_current t ON t.owner_id = q.owner_id AND t.text_num = q.text_num
        ORDER BY t.owner_id, t.text_num
        FOR SHARE OF t
        """,
        (owners, nums),
    ).fetchall()


def lock_text_and_quoted_targets(
    cur,
    self_pair: tuple[int, int],
    quoted_pairs: Sequence[tuple[int, int]],
) -> list[tuple]:
    """Lock self_pair (FOR UPDATE) and quoted_pairs (FOR SHARE) in strict ascending order.

    Returns a single-element list with self_pair's texts_current row, or [] if missing.
    """
    self_key = (int(self_pair[0]), int(self_pair[1]))
    all_pairs = sorted({self_key} | {(int(o), int(n)) for o, n in quoted_pairs})
    self_row: tuple | None = None
    for pair in all_pairs:
        if pair == self_key:
            self_row = cur.execute(
                """
                SELECT
                    t.owner_id, t.text_num, t.revision, t.change_id, t.status, t.kind_id,
                    t.content_version, t.content_length, t.content_bytes, t.licenses,
                    t.notice_id, t.title, t.authors, t.address, t.tags, t.decision_ids
                FROM texts_current t
                WHERE t.owner_id = %s AND t.text_num = %s
                FOR UPDATE OF t
                """,
                pair,
            ).fetchone()
        else:
            cur.execute(
                """
                SELECT t.owner_id, t.text_num
                FROM texts_current t
                WHERE t.owner_id = %s AND t.text_num = %s
                FOR SHARE OF t
                """,
                pair,
            ).fetchone()
    return [] if self_row is None else [self_row]


def insert_decision_row(
    cur,
    *,
    owner_id: int,
    change_id: int,
    account_id: int,
    status_code: int,
    reason: str | None,
) -> tuple[int, int]:
    """Insert one decisions row and return (decision_id, decision_num)."""
    dec_num = next_id(cur, "decisions")
    row = cur.execute(
        """
        INSERT INTO decisions (owner_id, decision_num, change_id, account_id, status, reason)
        VALUES (%s, %s, %s, %s, %s, %s)
        RETURNING id
        """,
        (owner_id, dec_num, change_id, account_id, status_code, reason),
    ).fetchone()
    return int(row[0]), dec_num


def insert_decision_target_bitmap(cur, decision_id: int, owner_id: int, nums: Sequence[int]) -> None:
    """Pack text numbers into a roaring bitmap and insert into decision_targets."""
    bm = BitMap(nums)
    bm.run_optimize()
    cur.execute(
        """
        INSERT INTO decision_targets (decision_id, owner_id, bitmap, text_count)
        VALUES (%s, %s, %s, %s)
        """,
        (decision_id, owner_id, bm.serialize(), len(bm)),
    )


def record_decision(
    cur,
    *,
    owner_id: int,
    change_id: int,
    account_id: int,
    status_code: int,
    reason: str | None,
    targets: dict[int, list[int]],
) -> tuple[int, int]:
    """Insert one decisions row and unified roaring bitmaps in decision_targets."""
    decision_id, dec_num = insert_decision_row(
        cur,
        owner_id=owner_id,
        change_id=change_id,
        account_id=account_id,
        status_code=status_code,
        reason=reason,
    )
    for target_owner, nums in targets.items():
        insert_decision_target_bitmap(cur, decision_id, target_owner, nums)
    return decision_id, dec_num


def insert_notice(cur, owner_id: int, change_id: int, text: str) -> int:
    """Insert a new notice row and return its numeric primary key."""
    n_num = next_id(cur, "notices")
    row = cur.execute(
        """
        INSERT INTO notices (owner_id, notice_num, change_id, text)
        VALUES (%s, %s, %s, %s)
        RETURNING id
        """,
        (owner_id, n_num, change_id, text),
    ).fetchone()
    return int(row[0])


def insert_content_version(
    cur,
    *,
    owner_id: int,
    text_num: int,
    version: int,
    change_id: int,
    kind_id: int,
    part_list: list[dict],
    char_len: int,
    byte_len: int,
) -> None:
    cur.execute(
        """
        INSERT INTO content_versions (
            owner_id, text_num, version, change_id, kind_id, parts, char_length, byte_length
        )
        VALUES (%s, %s, %s, %s, %s, %s::JSONB, %s, %s)
        """,
        (owner_id, text_num, version, change_id, kind_id, json.dumps(part_list), char_len, byte_len),
    )


def fetch_content_version_parts(cur, owner_id: int, text_num: int, version: int) -> list[dict]:
    return cur.execute(
        "SELECT parts FROM content_versions WHERE owner_id = %s AND text_num = %s AND version = %s",
        (owner_id, text_num, version),
    ).fetchone()[0]


def insert_new_text(
    cur,
    *,
    owner_id: int,
    text_num: int,
    change_id: int,
    status_code: int,
    kind_id: int,
    char_len: int,
    byte_len: int,
    tag_ids: list[int],
    lic_ids: list[int],
    decision_id: int,
    notice_id: int | None,
    title: str | None,
    authors: list[str] | None,
    address: str | None,
) -> None:
    authors_json = json.dumps(authors) if authors is not None else None
    cur.execute(
        """
        INSERT INTO texts_current (
            owner_id, text_num, revision, change_id, status, kind_id,
            content_version, content_length, content_bytes,
            tags, licenses, decision_ids, notice_id, title, authors, address
        )
        VALUES (%s, %s, 1, %s, %s, %s, 1, %s, %s, %s, %s, %s, %s, %s, %s::JSONB, %s)
        """,
        (
            owner_id, text_num, change_id, status_code, kind_id,
            char_len, byte_len, tag_ids, lic_ids, [decision_id],
            notice_id, title, authors_json, address,
        ),
    )
    if title is not None:
        cur.execute(
            "INSERT INTO text_titles (owner_id, text_num, title) VALUES (%s, %s, %s)",
            (owner_id, text_num, title),
        )
    if tag_ids:
        cur.executemany(
            """
            INSERT INTO taggings_open (owner_id, text_num, tag_id, joined_change)
            VALUES (%s, %s, %s, %s)
            """,
            [(owner_id, text_num, tid, change_id) for tid in tag_ids],
        )


def upsert_text_title(cur, owner_id: int, text_num: int, title: str | None) -> None:
    if title is None:
        cur.execute("DELETE FROM text_titles WHERE owner_id = %s AND text_num = %s", (owner_id, text_num))
    else:
        cur.execute(
            """
            INSERT INTO text_titles (owner_id, text_num, title)
            VALUES (%s, %s, %s)
            ON CONFLICT (owner_id, text_num) DO UPDATE SET title = EXCLUDED.title
            """,
            (owner_id, text_num, title),
        )


def update_texts_decisions(cur, updates: Sequence[tuple]) -> None:
    cur.executemany(
        """
        UPDATE texts_current
        SET revision = %s, change_id = %s, status = %s, decision_ids = %s
        WHERE owner_id = %s AND text_num = %s
        """,
        updates,
    )


def update_text_content_row(
    cur,
    *,
    revision: int,
    change_id: int,
    status_code: int,
    content_version: int,
    char_len: int,
    byte_len: int,
    decision_id: int,
    owner_id: int,
    text_num: int,
) -> None:
    cur.execute(
        """
        UPDATE texts_current
        SET revision = %s, change_id = %s, status = %s,
            content_version = %s, content_length = %s, content_bytes = %s,
            decision_ids = array_append(decision_ids, %s)
        WHERE owner_id = %s AND text_num = %s
        """,
        (revision, change_id, status_code, content_version, char_len, byte_len, decision_id, owner_id, text_num),
    )


def update_texts_licenses(cur, updates: Sequence[tuple]) -> None:
    cur.executemany(
        """
        UPDATE texts_current
        SET revision = %s, change_id = %s, status = %s, licenses = %s,
            decision_ids = array_append(decision_ids, %s)
        WHERE owner_id = %s AND text_num = %s
        """,
        updates,
    )


def update_text_credits_row(
    cur,
    *,
    revision: int,
    change_id: int,
    notice_id: int | None,
    title: str | None,
    authors: list[str] | None,
    address: str | None,
    tag_ids: list[int],
    decision_id: int,
    owner_id: int,
    text_num: int,
) -> None:
    cur.execute(
        """
        UPDATE texts_current
        SET revision = %s, change_id = %s, notice_id = %s, title = %s,
            authors = %s::JSONB, address = %s, tags = %s,
            decision_ids = array_append(decision_ids, %s)
        WHERE owner_id = %s AND text_num = %s
        """,
        (
            revision, change_id, notice_id, title,
            json.dumps(authors) if authors is not None else None,
            address, tag_ids, decision_id, owner_id, text_num,
        ),
    )


def update_texts_tags(cur, updates: Sequence[tuple]) -> None:
    cur.executemany(
        """
        UPDATE texts_current
        SET tags = %s, decision_ids = array_append(decision_ids, %s)
        WHERE owner_id = %s AND text_num = %s
        """,
        updates,
    )


def append_texts_decision_id(cur, updates: Sequence[tuple[int, int, int]]) -> None:
    cur.executemany(
        """
        UPDATE texts_current
        SET decision_ids = array_append(decision_ids, %s)
        WHERE owner_id = %s AND text_num = %s
        """,
        updates,
    )


def fetch_tag_ids_by_names(cur, names: Sequence[str]) -> set[int]:
    if not names:
        return set()
    rows = cur.execute("SELECT id FROM tags WHERE name = ANY(%s)", (list(names),)).fetchall()
    return {int(r[0]) for r in rows}


def fetch_tag_names_by_ids(conn, tag_ids: Sequence[int]) -> list[str]:
    if not tag_ids:
        return []
    return [
        r[0]
        for r in conn.execute("SELECT name FROM tags WHERE id = ANY(%s) ORDER BY name", (list(tag_ids),)).fetchall()
    ]


def fetch_license_codes_by_ids(conn, lic_ids: Sequence[int]) -> list[str]:
    if not lic_ids:
        return []
    return [
        r[0]
        for r in conn.execute("SELECT code FROM licenses WHERE id = ANY(%s) ORDER BY code", (list(lic_ids),)).fetchall()
    ]


def fetch_license_code_map(conn) -> dict[int, str]:
    return {int(i): c for i, c in conn.execute("SELECT id, code FROM licenses").fetchall()}


def fetch_license_id_map_by_codes(conn, codes: Sequence[str]) -> dict[str, int]:
    if not codes:
        return {}
    return {c: int(i) for c, i in conn.execute("SELECT code, id FROM licenses WHERE code = ANY(%s)", (list(codes),)).fetchall()}


def delete_text_score(cur, score_id: int, owner_id: int, text_num: int) -> int:
    return int(
        cur.execute(
            "DELETE FROM text_scores WHERE score_id = %s AND owner_id = %s AND text_num = %s",
            (score_id, owner_id, text_num),
        ).rowcount
        or 0
    )


def upsert_text_score(cur, score_id: int, owner_id: int, text_num: int, value: float, content_ver: int) -> bool:
    """Insert or update a score row. Returns True if a new row was created."""
    existing = cur.execute(
        "SELECT 1 FROM text_scores WHERE score_id = %s AND owner_id = %s AND text_num = %s",
        (score_id, owner_id, text_num),
    ).fetchone()
    cur.execute(
        """
        INSERT INTO text_scores (score_id, owner_id, text_num, value, content_version)
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT (score_id, owner_id, text_num)
        DO UPDATE SET value = EXCLUDED.value, content_version = EXCLUDED.content_version
        """,
        (score_id, owner_id, text_num, float(value), content_ver),
    )
    return existing is None


def fetch_show_text_row(conn: psycopg.Connection, owner_id: int, text_num: int) -> tuple | None:
    return conn.execute(
        """
        SELECT
            t.revision, t.change_id, t.status, k.name, t.content_version,
            t.content_length, t.content_bytes, t.tags, t.licenses, t.decision_ids,
            t.notice_id, n.text, t.title, t.authors, t.address, cv.parts
        FROM texts_current t
        JOIN kinds k ON k.id = t.kind_id
        JOIN content_versions cv
          ON cv.owner_id = t.owner_id AND cv.text_num = t.text_num AND cv.version = t.content_version
        LEFT JOIN notices n ON n.id = t.notice_id
        WHERE t.owner_id = %s AND t.text_num = %s
        """,
        (owner_id, text_num),
    ).fetchone()


def fetch_decisions_by_ids(conn: psycopg.Connection, dec_ids: Sequence[int]) -> list[tuple]:
    if not dec_ids:
        return []
    return conn.execute(
        """
        SELECT id, owner_id, decision_num, change_id, account_id, status, made_at, reason
        FROM decisions
        WHERE id = ANY(%s)
        ORDER BY id
        """,
        (list(dec_ids),),
    ).fetchall()


def fetch_text_scores(conn: psycopg.Connection, owner_id: int, text_num: int) -> list[tuple]:
    return conn.execute(
        """
        SELECT sn.name, ts.value, ts.content_version
        FROM text_scores ts
        JOIN score_names sn ON sn.id = ts.score_id
        WHERE ts.owner_id = %s AND ts.text_num = %s
        ORDER BY sn.name
        """,
        (owner_id, text_num),
    ).fetchall()


def archive_rows(cur, rows: Sequence[tuple]) -> None:
    """Archive texts_current rows into partitioned texts_history before overwriting them."""
    if not rows:
        return
    seen_buckets = set()
    for row in rows:
        change_id = int(row[3])
        bucket = change_id // 10_000_000
        if bucket not in seen_buckets:
            ensure_history_partition(cur, change_id)
            seen_buckets.add(bucket)

    score_lookup: dict[tuple[int, int], list[dict]] = defaultdict(list)
    owners = [int(r[0]) for r in rows]
    nums = [int(r[1]) for r in rows]
    score_rows = cur.execute(
        """
        SELECT ts.owner_id, ts.text_num, sn.name, ts.value, ts.content_version
        FROM unnest(%s::SMALLINT[], %s::BIGINT[]) AS q(owner_id, text_num)
        JOIN text_scores ts ON ts.owner_id = q.owner_id AND ts.text_num = q.text_num
        JOIN score_names sn ON sn.id = ts.score_id
        ORDER BY sn.name
        """,
        (owners, nums),
    ).fetchall()
    for o_id, t_num, s_name, s_val, s_ver in score_rows:
        score_lookup[(int(o_id), int(t_num))].append(
            {"name": s_name, "value": float(s_val), "content_version": int(s_ver)}
        )

    cur.executemany(
        """
        INSERT INTO texts_history (
            owner_id, text_num, revision, change_id, status, kind_id,
            content_version, content_length, content_bytes, licenses,
            notice_id, title, authors, address, scores
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::JSONB, %s, %s::JSONB)
        ON CONFLICT (change_id, owner_id, text_num, revision) DO NOTHING
        """,
        [
            (
                int(r[0]), int(r[1]), int(r[2]), int(r[3]), int(r[4]), int(r[5]),
                int(r[6]), int(r[7]), int(r[8]), list(r[9]),
                r[10], r[11], json.dumps(r[12]) if r[12] is not None else None,
                r[13], json.dumps(score_lookup.get((int(r[0]), int(r[1])), [])),
            )
            for r in rows
        ],
    )


def index_quotes(cur, conv_owner_id: int, conv_num: int, version: int, content_json: str) -> None:
    """Replace indexed outgoing quote rows for one conversation content version."""
    cur.execute(
        "DELETE FROM quotes WHERE conv_owner_id = %s AND conv_num = %s AND version = %s",
        (conv_owner_id, conv_num, version),
    )
    parsed = json.loads(content_json)
    targets = sorted(
        {
            block["source"]
            for block in quotes.excerpts(parsed)
            if any(block["selector"].get(k) for k in ("exact", "prefix", "suffix"))
        }
    )
    if not targets:
        return
    owner_cache: dict[str, int] = {}
    rows = []
    for target_id in targets:
        o_name = ids.owner(target_id)
        t_num = ids.number(target_id)
        if t_num is None:
            continue
        if o_name not in owner_cache:
            row = cur.execute("SELECT id FROM owners WHERE name = %s", (o_name,)).fetchone()
            if row is None:
                continue
            owner_cache[o_name] = int(row[0])
        rows.append((conv_owner_id, conv_num, version, owner_cache[o_name], t_num))
    if rows:
        cur.executemany(
            """
            INSERT INTO quotes (conv_owner_id, conv_num, version, target_owner_id, target_num)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT DO NOTHING
            """,
            rows,
        )


def license_ids(cur, codes: Sequence[str]) -> list[int]:
    """Resolve license codes to sorted integer IDs, raising Refused if missing."""
    if not codes:
        raise Refused("a text must have at least one license")
    unique = list(dict.fromkeys(codes))
    found = fetch_license_id_map_by_codes(cur, unique)
    missing = [code for code in unique if code not in found]
    if missing:
        raise Refused(f"unknown license(s): {', '.join(missing)}")
    return sorted(found[code] for code in unique)


def store_content_parts(
    conn: psycopg.Connection,
    cur: psycopg.Cursor,
    store: SegmentStore | None,
    dict_store: ZstdDictStore | None,
    *,
    owner_id: int,
    text_num: int,
    export_key: int,
    text: str,
    dict_id: int | None = None,
) -> tuple[list[dict], int, int]:
    """Split text into parts and persist them in staging (or dedicated segment when huge)."""
    listed: list[dict] = []
    total_chars = 0
    total_bytes = 0
    for part in parts.parted(text):
        raw = part.value.encode("utf-8")
        if len(raw) >= DEDICATED_PART_THRESHOLD and store is not None:
            sha, raw_len, _ = write_dedicated_segment(
                conn,
                store,
                owner_id=owner_id,
                text_num=text_num,
                export_key=export_key,
                data=raw,
                codec="none",
            )
        else:
            sha, raw_len = stage_part(
                cur,
                owner_id=owner_id,
                text_num=text_num,
                export_key=export_key,
                raw_data=raw,
                codec="zstd",
                dict_store=dict_store,
                dict_id=dict_id,
                conn_for_dict=conn,
            )
        listed.append({"hash": sha.hex(), "length": part.length})
        total_chars += part.length
        total_bytes += raw_len
    return listed, total_chars, total_bytes


def apply_tag_diff(
    cur,
    owner_id: int,
    text_num: int,
    old_ids: set[int],
    new_ids: set[int],
    change_id: int,
    char_len: int,
    byte_len: int,
    deltas: list[CountDelta],
) -> None:
    """Apply tag additions/removals across taggings_open, taggings_history, and count deltas."""
    removed = sorted(old_ids - new_ids)
    added = sorted(new_ids - old_ids)
    if removed or added:
        all_names = dict(cur.execute("SELECT id, name FROM tags WHERE id = ANY(%s)", (removed + added,)).fetchall())
    else:
        return
    if removed:
        ensure_history_partition(cur, change_id)
        closed = cur.execute(
            """
            DELETE FROM taggings_open
            WHERE owner_id = %s AND text_num = %s AND tag_id = ANY(%s)
            RETURNING tag_id, joined_change
            """,
            (owner_id, text_num, removed),
        ).fetchall()
        cur.executemany(
            """
            INSERT INTO taggings_history (owner_id, text_num, tag_id, joined_change, left_change, change_id)
            VALUES (%s, %s, %s, %s, %s, %s)
            """,
            [(owner_id, text_num, int(tid), int(jc), change_id, change_id) for tid, jc in closed],
        )
        for tid in removed:
            deltas.append(CountDelta("tag", all_names[tid], -1, -char_len, -byte_len))
    if added:
        cur.executemany(
            """
            INSERT INTO taggings_open (owner_id, text_num, tag_id, joined_change)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT DO NOTHING
            """,
            [(owner_id, text_num, tid, change_id) for tid in added],
        )
        for tid in added:
            deltas.append(CountDelta("tag", all_names[tid], 1, char_len, byte_len))


def load_content_version_parts(
    conn: psycopg.Connection,
    owner_id: int,
    text_num: int,
    revision: int,
    text_id: str,
) -> tuple[str, int, list[dict]]:
    """Return (kind_name, char_length, parts_json) for a specific text revision."""
    row = conn.execute(
        """
        SELECT t.content_version, k.name
        FROM texts_current t
        JOIN kinds k ON k.id = t.kind_id
        WHERE t.owner_id = %s AND t.text_num = %s AND t.revision = %s
        """,
        (owner_id, text_num, revision),
    ).fetchone()
    if row is None:
        row = conn.execute(
            """
            SELECT h.content_version, k.name
            FROM texts_history h
            JOIN kinds k ON k.id = h.kind_id
            WHERE h.owner_id = %s AND h.text_num = %s AND h.revision = %s
            """,
            (owner_id, text_num, revision),
        ).fetchone()
    if row is None:
        raise NotFound(f"text {text_id} revision {revision} not found")
    c_ver, kind_name = int(row[0]), row[1]
    cv_row = conn.execute(
        """
        SELECT parts, char_length
        FROM content_versions
        WHERE owner_id = %s AND text_num = %s AND version = %s
        """,
        (owner_id, text_num, c_ver),
    ).fetchone()
    if cv_row is None:
        raise NotFound(f"content version {c_ver} for {text_id} not found")
    return kind_name, int(cv_row[1]), cv_row[0] or []


def load_credits_lookup_maps(conn: psycopg.Connection) -> tuple[dict[int, str], dict[int, str]]:
    """Return (tag_id_to_name, license_id_to_code) maps."""
    tag_names = {int(i): n for i, n in conn.execute("SELECT id, name FROM tags").fetchall()}
    lic_codes = {int(i): c for i, c in conn.execute("SELECT id, code FROM licenses").fetchall()}
    return tag_names, lic_codes


def load_text_credit_row(conn: psycopg.Connection, owner_id: int, text_num: int, revision: int, text_id: str) -> tuple:
    """Return (kind_id, title, authors, address, lic_ids, tag_ids, notice_id, score_rows)."""
    row = conn.execute(
        """
        SELECT kind_id, title, authors, address, licenses, tags, notice_id
        FROM texts_current
        WHERE owner_id = %s AND text_num = %s AND revision = %s
        """,
        (owner_id, text_num, revision),
    ).fetchone()
    if row is not None:
        kind_id, title, authors, address, lic_ids, tag_ids, notice_id = row
    else:
        h_row = conn.execute(
            """
            SELECT change_id, kind_id, title, authors, address, licenses, notice_id
            FROM texts_history
            WHERE owner_id = %s AND text_num = %s AND revision = %s
            """,
            (owner_id, text_num, revision),
        ).fetchone()
        if h_row is None:
            raise NotFound(f"text {text_id} revision {revision} not found")
        change_id, kind_id, title, authors, address, lic_ids, notice_id = h_row
        tag_rows = conn.execute(
            """
            SELECT tag_id FROM taggings_open
            WHERE owner_id = %s AND text_num = %s AND joined_change <= %s
            UNION
            SELECT tag_id FROM taggings_history
            WHERE owner_id = %s AND text_num = %s
              AND joined_change <= %s AND left_change > %s
            """,
            (owner_id, text_num, int(change_id), owner_id, text_num, int(change_id), int(change_id)),
        ).fetchall()
        tag_ids = sorted(int(r[0]) for r in tag_rows)
    score_rows = fetch_text_scores(conn, owner_id, text_num)
    return kind_id, title, authors, address, lic_ids, tag_ids, notice_id, score_rows


def load_licenses_by_codes(conn: psycopg.Connection, codes: Sequence[str]) -> dict[str, dict]:
    rows = conn.execute("SELECT code, name, text FROM licenses WHERE code = ANY(%s)", (list(codes),)).fetchall()
    return {c: {"id": c, "name": n, "text": t} for c, n, t in rows}


def load_notices_by_ids(conn: psycopg.Connection, num_ids: Sequence[int]) -> dict[str, str]:
    if not num_ids:
        return {}
    rows = conn.execute("SELECT id, text FROM notices WHERE id = ANY(%s)", (list(num_ids),)).fetchall()
    return {str(int(i)): t for i, t in rows}
