"""PostgreSQL repository for structured search filters and dynamic paginated queries."""

from collections.abc import Sequence

import psycopg


def fetch_kind_ids_by_names(conn: psycopg.Connection, names: Sequence[str]) -> list[int]:
    rows = conn.execute("SELECT id FROM kinds WHERE name = ANY(%s)", (list(names),)).fetchall()
    return [int(r[0]) for r in rows]


def fetch_tag_id_map_by_names(conn: psycopg.Connection, names: Sequence[str]) -> dict[str, int]:
    rows = conn.execute("SELECT name, id FROM tags WHERE name = ANY(%s)", (list(names),)).fetchall()
    return {n: int(i) for n, i in rows}


def fetch_license_ids_by_codes(conn: psycopg.Connection, codes: Sequence[str]) -> list[int]:
    rows = conn.execute("SELECT id FROM licenses WHERE code = ANY(%s)", (list(codes),)).fetchall()
    return [int(r[0]) for r in rows]


def fetch_decision_id(conn: psycopg.Connection, owner_id: int, decision_num: int) -> int | None:
    row = conn.execute(
        "SELECT id FROM decisions WHERE owner_id = %s AND decision_num = %s",
        (owner_id, decision_num),
    ).fetchone()
    return None if row is None else int(row[0])


def fetch_decision_targets(conn: psycopg.Connection, decision_id: int) -> list[tuple[int, bytes]]:
    rows = conn.execute(
        "SELECT owner_id, bitmap FROM decision_targets WHERE decision_id = %s",
        (decision_id,),
    ).fetchall()
    return [(int(o), bytes(bm)) for o, bm in rows]


def fetch_score_id_by_name(conn: psycopg.Connection, name: str) -> int | None:
    row = conn.execute("SELECT id FROM score_names WHERE name = %s", (name,)).fetchone()
    return None if row is None else int(row[0])


def query_texts_page(
    conn: psycopg.Connection,
    *,
    where_sql: str,
    order_sql: str,
    params: Sequence,
    fetch_limit: int,
) -> list[tuple]:
    """Execute the dynamic structured search query (prepare=False because clauses vary)."""
    return conn.execute(
        f"""
        SELECT
            t.owner_id, t.text_num, t.revision, t.status, k.name,
            t.content_version, t.content_length, t.content_bytes,
            t.tags, t.licenses, t.title, t.authors, cv.parts
        FROM texts_current t
        JOIN kinds k ON k.id = t.kind_id
        JOIN content_versions cv
          ON cv.owner_id = t.owner_id AND cv.text_num = t.text_num AND cv.version = t.content_version
        {where_sql}
        ORDER BY {order_sql}
        LIMIT %s
        """,
        (*params, fetch_limit),
        prepare=False,
    ).fetchall()


def fetch_tag_name_map_by_ids(conn: psycopg.Connection, tag_ids: Sequence[int]) -> dict[int, str]:
    if not tag_ids:
        return {}
    return {int(i): n for i, n in conn.execute("SELECT id, name FROM tags WHERE id = ANY(%s)", (list(tag_ids),)).fetchall()}


def fetch_license_code_map_by_ids(conn: psycopg.Connection, lic_ids: Sequence[int]) -> dict[int, str]:
    if not lic_ids:
        return {}
    return {int(i): c for i, c in conn.execute("SELECT id, code FROM licenses WHERE id = ANY(%s)", (list(lic_ids),)).fetchall()}
