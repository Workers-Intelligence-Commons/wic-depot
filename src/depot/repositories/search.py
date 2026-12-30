"""PostgreSQL repository for structured search filters and dynamic paginated queries."""

from collections.abc import Sequence
from dataclasses import dataclass

import psycopg

_ORDERS = frozenset({"id", "status", "length"})


@dataclass(frozen=True)
class ScoreQueryFilter:
    score_id: int
    low: float | None = None
    high: float | None = None


@dataclass(frozen=True)
class SearchQuerySpec:
    include_pairs: tuple[tuple[int, int], ...] | None = None
    exclude_pairs: tuple[tuple[int, int], ...] = ()
    status_codes: tuple[int, ...] = ()
    kind_ids: tuple[int, ...] = ()
    tag_ids: tuple[int, ...] = ()
    license_ids: tuple[int, ...] = ()
    decision_targets: tuple[tuple[int, tuple[int, ...]], ...] = ()
    score_filters: tuple[ScoreQueryFilter, ...] = ()
    title_tsquery: str | None = None
    order: str = "id"
    descending: bool = False
    cursor: tuple | None = None
    fetch_limit: int = 51


def _order_clause(order: str, descending: bool) -> tuple[str, tuple[str, ...]]:
    if order not in _ORDERS:
        raise ValueError(f"unsupported order {order!r}")
    direction = "DESC" if descending else "ASC"
    if order == "id":
        return f"t.owner_id {direction}, t.text_num {direction}", ("owner_id", "text_num")
    if order == "status":
        return (
            f"t.status {direction}, t.owner_id {direction}, t.text_num {direction}",
            ("status", "owner_id", "text_num"),
        )
    return (
        f"t.content_length {direction}, t.owner_id {direction}, t.text_num {direction}",
        ("content_length", "owner_id", "text_num"),
    )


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


def query_texts_page(conn: psycopg.Connection, spec: SearchQuerySpec) -> list[tuple]:
    """Assemble and run the dynamic structured search query (prepare=False because clauses vary)."""
    clauses: list[str] = []
    params: list = []

    if spec.include_pairs is not None:
        if not spec.include_pairs:
            return []
        clauses.append("(t.owner_id, t.text_num) IN (SELECT * FROM unnest(%s::SMALLINT[], %s::BIGINT[]))")
        params.extend([[p[0] for p in spec.include_pairs], [p[1] for p in spec.include_pairs]])

    if spec.exclude_pairs:
        clauses.append(
            "NOT EXISTS (SELECT 1 FROM unnest(%s::SMALLINT[], %s::BIGINT[]) AS u(o, n) "
            "WHERE t.owner_id = u.o AND t.text_num = u.n)"
        )
        params.extend([[p[0] for p in spec.exclude_pairs], [p[1] for p in spec.exclude_pairs]])

    if spec.status_codes:
        clauses.append("t.status = ANY(%s::SMALLINT[])")
        params.append(list(spec.status_codes))

    if spec.kind_ids:
        clauses.append("t.kind_id = ANY(%s::SMALLINT[])")
        params.append(list(spec.kind_ids))

    if spec.tag_ids:
        clauses.append("t.tags @> %s::SMALLINT[]")
        params.append(sorted(spec.tag_ids))

    if spec.license_ids:
        clauses.append("t.licenses && %s::SMALLINT[]")
        params.append(sorted(spec.license_ids))

    if spec.decision_targets:
        sub_clauses = []
        for t_owner, nums in spec.decision_targets:
            if nums:
                sub_clauses.append("(t.owner_id = %s AND t.text_num = ANY(%s::BIGINT[]))")
                params.extend([t_owner, list(nums)])
        if not sub_clauses:
            return []
        clauses.append(f"({' OR '.join(sub_clauses)})")

    for sf in spec.score_filters:
        conds = ["ts.score_id = %s", "ts.owner_id = t.owner_id", "ts.text_num = t.text_num"]
        params.append(sf.score_id)
        if sf.low is not None:
            conds.append("ts.value >= %s")
            params.append(float(sf.low))
        if sf.high is not None:
            conds.append("ts.value <= %s")
            params.append(float(sf.high))
        clauses.append(f"EXISTS (SELECT 1 FROM text_scores ts WHERE {' AND '.join(conds)})")

    if spec.title_tsquery is not None:
        clauses.append(
            "EXISTS (SELECT 1 FROM text_titles tt "
            "WHERE tt.owner_id = t.owner_id AND tt.text_num = t.text_num "
            "AND tt.title_tsv @@ to_tsquery('simple', %s))"
        )
        params.append(spec.title_tsquery)

    order_sql, cursor_fields = _order_clause(spec.order, spec.descending)
    if spec.cursor is not None:
        if len(spec.cursor) != len(cursor_fields):
            raise ValueError(f"cursor for order {spec.order!r} must have {len(cursor_fields)} values")
        cmp_op = "<" if spec.descending else ">"
        col_sql = ", ".join(f"t.{f}" for f in cursor_fields)
        ph_sql = ", ".join(["%s"] * len(cursor_fields))
        clauses.append(f"({col_sql}) {cmp_op} ({ph_sql})")
        params.extend(spec.cursor)

    where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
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
        (*params, spec.fetch_limit),
        prepare=False,
    ).fetchall()


def fetch_tag_name_map_by_ids(conn: psycopg.Connection, tag_ids: Sequence[int]) -> dict[int, str]:
    if not tag_ids:
        return {}
    return {
        int(i): n
        for i, n in conn.execute("SELECT id, name FROM tags WHERE id = ANY(%s)", (list(tag_ids),)).fetchall()
    }


def fetch_license_code_map_by_ids(conn: psycopg.Connection, lic_ids: Sequence[int]) -> dict[int, str]:
    if not lic_ids:
        return {}
    return {
        int(i): c
        for i, c in conn.execute("SELECT id, code FROM licenses WHERE id = ANY(%s)", (list(lic_ids),)).fetchall()
    }
