"""PostgreSQL repository for snapshots, snapshot sets, bound resolution, sizes, and partition drops."""

import json
import re
from collections import defaultdict
from collections.abc import Sequence
from datetime import datetime

import psycopg
from pyroaring import BitMap, FrozenBitMap

from .lookups import HISTORY_PARTITION_SPAN

_PART_RE = re.compile(r"^(texts_history|taggings_history)_p([0-9]+)$")


def set_repeatable_read_readonly(conn: psycopg.Connection) -> None:
    conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY", prepare=False)


def fetch_max_change_id(conn: psycopg.Connection) -> int:
    return int(conn.execute("SELECT COALESCE(MAX(id), 0) FROM changes").fetchone()[0])


def fetch_lookup_maps(conn: psycopg.Connection) -> tuple[dict[int, str], dict[int, str]]:
    tag_names = {int(i): n for i, n in conn.execute("SELECT id, name FROM tags").fetchall()}
    lic_codes = {int(i): c for i, c in conn.execute("SELECT id, code FROM licenses").fetchall()}
    return tag_names, lic_codes


def iter_admitted_texts(conn: psycopg.Connection, admitted_code: int):
    return conn.execute(
        """
        SELECT owner_id, text_num, kind_id, content_length, content_bytes, tags, licenses
        FROM texts_current
        WHERE status = %s
        ORDER BY owner_id, text_num
        """,
        (admitted_code,),
    )


def snapshot_name_exists(cur: psycopg.Cursor, owner_id: int, name: str) -> bool:
    return (
        cur.execute(
            "SELECT 1 FROM snapshots WHERE owner_id = %s AND name = %s",
            (owner_id, name),
        ).fetchone()
        is not None
    )


def insert_snapshot(
    cur: psycopg.Cursor,
    *,
    owner_id: int,
    snapshot_num: int,
    name: str,
    change_id: int,
    at_change_id: int,
    made_at: datetime,
    origin: dict,
    note: str | None,
    texts: int,
    characters: int,
    byte_count: int,
    digest: str,
    summary: dict,
    account_id: int,
) -> int:
    row = cur.execute(
        """
        INSERT INTO snapshots (
            owner_id, snapshot_num, name, change_id, at_change_id, made_at,
            origin, note, texts, characters, bytes, digest, summary, account_id
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s::JSONB, %s, %s, %s, %s, %s, %s::JSONB, %s)
        RETURNING id
        """,
        (
            owner_id,
            snapshot_num,
            name,
            change_id,
            at_change_id,
            made_at,
            json.dumps(origin),
            note,
            texts,
            characters,
            byte_count,
            digest,
            json.dumps(summary),
            account_id,
        ),
    ).fetchone()
    return int(row[0])


def insert_snapshot_set(
    cur: psycopg.Cursor,
    snapshot_pk: int,
    part: int,
    owner_id: int,
    bound_change_id: int,
    bm: BitMap,
) -> None:
    cur.execute(
        """
        INSERT INTO snapshot_sets (snapshot_id, part, owner_id, bound_change_id, bitmap, text_count)
        VALUES (%s, %s, %s, %s, %s, %s)
        """,
        (snapshot_pk, part, owner_id, bound_change_id, bm.serialize(), len(bm)),
    )


def fetch_snapshot_row(conn, owner_id: int, snapshot_num: int) -> tuple | None:
    return conn.execute(
        """
        SELECT id, snapshot_num, name, change_id, at_change_id, made_at,
               origin, note, texts, characters, bytes, digest, summary
        FROM snapshots
        WHERE owner_id = %s AND snapshot_num = %s
        """,
        (owner_id, snapshot_num),
    ).fetchone()


def fetch_all_snapshot_rows(conn) -> list[tuple]:
    return conn.execute(
        """
        SELECT id, snapshot_num, name, change_id, at_change_id, made_at,
               origin, note, texts, characters, bytes, digest, summary, owner_id
        FROM snapshots
        ORDER BY owner_id, snapshot_num
        """
    ).fetchall()


def fetch_snapshot_set_rows(conn, snapshot_pk: int) -> list[tuple[int, int, int, FrozenBitMap]]:
    rows = conn.execute(
        """
        SELECT part, owner_id, bound_change_id, bitmap
        FROM snapshot_sets
        WHERE snapshot_id = %s
        ORDER BY part, owner_id
        """,
        (snapshot_pk,),
    ).fetchall()
    return [(int(p), int(oid), int(b), FrozenBitMap.deserialize(bytes(blob))) for p, oid, b, blob in rows]


def fetch_current_texts_for_bound(conn, owner_id: int, nums: Sequence[int]) -> list[tuple]:
    return conn.execute(
        """
        SELECT t.text_num, t.revision, t.change_id, t.kind_id, t.content_version,
               COALESCE(cv.char_length, t.content_length),
               COALESCE(cv.byte_length, t.content_bytes),
               t.tags, t.licenses, t.notice_id, t.title, t.authors, t.address
        FROM texts_current t
        LEFT JOIN content_versions cv
          ON cv.owner_id = t.owner_id AND cv.text_num = t.text_num AND cv.version = t.content_version
        WHERE t.owner_id = %s AND t.text_num = ANY(%s)
        """,
        (owner_id, list(nums)),
    ).fetchall()


def fetch_history_texts_at_bound(conn, owner_id: int, nums: Sequence[int], bound_change_id: int) -> list[tuple]:
    return conn.execute(
        """
        SELECT DISTINCT ON (h.text_num)
            h.text_num, h.revision, h.change_id, h.kind_id, h.content_version,
            COALESCE(cv.char_length, h.content_length),
            COALESCE(cv.byte_length, h.content_bytes),
            h.licenses, h.notice_id, h.title, h.authors, h.address
        FROM texts_history h
        LEFT JOIN content_versions cv
          ON cv.owner_id = h.owner_id AND cv.text_num = h.text_num AND cv.version = h.content_version
        WHERE h.owner_id = %s AND h.text_num = ANY(%s) AND h.change_id <= %s
        ORDER BY h.text_num, h.revision DESC
        """,
        (owner_id, list(nums), bound_change_id),
    ).fetchall()


def fetch_tags_at_bound(
    conn,
    owner_id: int,
    nums: Sequence[int],
    bound_change_id: int,
    tag_names: dict[int, str],
) -> dict[int, list[str]]:
    tags_by_num: dict[int, list[str]] = defaultdict(list)
    open_tags = conn.execute(
        """
        SELECT text_num, tag_id FROM taggings_open
        WHERE owner_id = %s AND text_num = ANY(%s) AND joined_change <= %s
        """,
        (owner_id, list(nums), bound_change_id),
    ).fetchall()
    for t_num, tid in open_tags:
        tags_by_num[int(t_num)].append(tag_names[int(tid)])
    closed_tags = conn.execute(
        """
        SELECT text_num, tag_id FROM taggings_history
        WHERE owner_id = %s AND text_num = ANY(%s)
          AND joined_change <= %s AND left_change > %s
        """,
        (owner_id, list(nums), bound_change_id, bound_change_id),
    ).fetchall()
    for t_num, tid in closed_tags:
        tags_by_num[int(t_num)].append(tag_names[int(tid)])
    return tags_by_num


def fetch_current_rows_for_sizes_page(
    conn: psycopg.Connection,
    asked_pairs: Sequence[tuple[int, int]],
) -> dict[tuple[int, int], tuple]:
    if not asked_pairs:
        return {}
    rows = conn.execute(
        """
        SELECT t.owner_id, t.text_num, t.revision, k.name, t.title, t.content_length, t.content_bytes,
               t.status, cv.parts
        FROM unnest(%s::SMALLINT[], %s::BIGINT[]) AS q(owner_id, text_num)
        JOIN texts_current t ON t.owner_id = q.owner_id AND t.text_num = q.text_num
        JOIN kinds k ON k.id = t.kind_id
        JOIN content_versions cv
          ON cv.owner_id = t.owner_id AND cv.text_num = t.text_num AND cv.version = t.content_version
        """,
        ([p[0] for p in asked_pairs], [p[1] for p in asked_pairs]),
    ).fetchall()
    return {(int(r[0]), int(r[1])): r for r in rows}


def drop_old_history_partitions(
    conn: psycopg.Connection,
    *,
    keep_recent_snapshots: int = 2,
    min_keep_change_id: int | None = None,
) -> list[str]:
    """Drop history partitions older than both min_keep_change_id and every unfrozen snapshot."""
    unfrozen_min_row = conn.execute(
        """
        SELECT MIN(s.at_change_id)
        FROM snapshots s
        LEFT JOIN frozen_snapshots fs ON fs.snapshot_id = s.id
        WHERE fs.snapshot_id IS NULL OR fs.state <> 'ready'
        """
    ).fetchone()
    unfrozen_min = None if unfrozen_min_row[0] is None else int(unfrozen_min_row[0])

    recent_min = None
    if keep_recent_snapshots > 0:
        recent_rows = conn.execute(
            "SELECT at_change_id FROM snapshots ORDER BY id DESC LIMIT %s",
            (keep_recent_snapshots,),
        ).fetchall()
        if recent_rows:
            recent_min = min(int(r[0]) for r in recent_rows)

    candidates = [v for v in (min_keep_change_id, unfrozen_min, recent_min) if v is not None]
    if not candidates:
        return []
    safe_cutoff = min(candidates)

    part_rows = conn.execute(
        """
        SELECT c.relname
        FROM pg_inherits i
        JOIN pg_class c ON c.oid = i.inhrelid
        JOIN pg_class p ON p.oid = i.inhparent
        WHERE p.relname IN ('texts_history', 'taggings_history')
        ORDER BY c.relname
        """
    ).fetchall()

    dropped: list[str] = []
    with conn.transaction():
        for (relname,) in part_rows:
            match = _PART_RE.match(relname)
            if not match:
                continue
            bucket = int(match.group(2))
            high = (bucket + 1) * HISTORY_PARTITION_SPAN
            if high <= safe_cutoff:
                conn.execute(f'DROP TABLE IF EXISTS "{relname}"', prepare=False)
                dropped.append(relname)
    return dropped
