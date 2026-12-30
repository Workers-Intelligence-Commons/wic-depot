"""Lock-free append-only counter deltas and asynchronous aggregation into counts."""

from collections.abc import Sequence
from typing import NamedTuple

import psycopg


class CountDelta(NamedTuple):
    facet: str
    name: str
    texts: int = 0
    characters: int = 0
    bytes: int = 0


def record_deltas(cur: psycopg.Cursor, deltas: Sequence[CountDelta]) -> None:
    """Append non-zero counter deltas without locking any shared counter row."""
    rows = [
        (d.facet, d.name, d.texts, d.characters, d.bytes)
        for d in deltas
        if d.texts or d.characters or d.bytes
    ]
    if not rows:
        return
    cur.executemany(
        "INSERT INTO count_deltas (facet, name, texts, characters, bytes) VALUES (%s, %s, %s, %s, %s)",
        rows,
    )


def flush_count_deltas(conn: psycopg.Connection) -> int:
    """Aggregate all pending count_deltas into counts in one transaction.

    Rows whose texts count reaches zero are removed from counts. Returns the
    number of delta rows consumed.
    """
    with conn.transaction():
        row = conn.execute(
            """
            WITH taken AS (
                DELETE FROM count_deltas
                RETURNING facet, name, texts, characters, bytes
            ),
            agg AS (
                SELECT
                    facet,
                    name,
                    SUM(texts)::BIGINT AS texts,
                    SUM(characters)::BIGINT AS characters,
                    SUM(bytes)::BIGINT AS bytes
                FROM taken
                GROUP BY facet, name
            ),
            upserted AS (
                INSERT INTO counts (facet, name, texts, characters, bytes)
                SELECT facet, name, texts, characters, bytes
                FROM agg
                WHERE texts <> 0 OR characters <> 0 OR bytes <> 0
                ON CONFLICT (facet, name) DO UPDATE SET
                    texts = counts.texts + EXCLUDED.texts,
                    characters = counts.characters + EXCLUDED.characters,
                    bytes = counts.bytes + EXCLUDED.bytes
            )
            SELECT count(*)::BIGINT FROM taken
            """
        ).fetchone()
        # Separate statement in the same transaction so it sees the updated texts = 0 rows
        # (PostgreSQL data-modifying CTEs in one statement share the pre-statement snapshot).
        conn.execute("DELETE FROM counts WHERE texts = 0")
        return int(row[0])


def read_counts(
    conn: psycopg.Connection,
    facets: Sequence[str] | None = None,
    *,
    include_pending: bool = False,
) -> dict[str, dict[str, tuple[int, int, int]]]:
    """Read counts grouped as {facet: {name: (texts, characters, bytes)}}."""
    if include_pending:
        source = """
            SELECT facet, name, SUM(texts)::BIGINT, SUM(characters)::BIGINT, SUM(bytes)::BIGINT
            FROM (
                SELECT facet, name, texts, characters, bytes FROM counts
                UNION ALL
                SELECT facet, name, texts, characters, bytes FROM count_deltas
            ) s
        """
        group = " GROUP BY facet, name HAVING SUM(texts) <> 0"
    else:
        source = "SELECT facet, name, texts, characters, bytes FROM counts"
        group = ""

    params: tuple = ()
    where = ""
    if facets is not None:
        where = " WHERE facet = ANY(%s)"
        params = (list(facets),)

    rows = conn.execute(f"{source}{where}{group} ORDER BY facet, name", params, prepare=False).fetchall()
    found: dict[str, dict[str, tuple[int, int, int]]] = {}
    for facet, name, texts, characters, byte_count in rows:
        found.setdefault(facet, {})[name] = (int(texts), int(characters), int(byte_count))
    return found
