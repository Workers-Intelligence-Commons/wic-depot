"""Lock-free change recording and commit-ordered commit_seq sealing."""

import psycopg


def record_change(cur: psycopg.Cursor, kind: str) -> int:
    """Record a change stamped with pg_current_xact_id() and return its id."""
    row = cur.execute("INSERT INTO changes (kind) VALUES (%s) RETURNING id", (kind,)).fetchone()
    return int(row[0])


def advance_commit_seq(conn: psycopg.Connection, before=None) -> int:
    """Assign consecutive commit_seq numbers to committed changes below pg_snapshot_xmin().
    before(conn, change_ids): called in the same transaction, before they are sealed."""
    with conn.transaction():
        row = conn.execute("SELECT last_seq FROM commit_seq_state WHERE id = 1 FOR UPDATE").fetchone()
        last_seq = int(row[0])
        horizon = conn.execute("SELECT pg_snapshot_xmin(pg_current_snapshot())").fetchone()[0]
        pending = conn.execute(
            """
            SELECT id
            FROM changes
            WHERE commit_seq IS NULL AND xid < %s
            ORDER BY xid, id
            """,
            (horizon,),
        ).fetchall()
        if not pending:
            return 0
        if before is not None:
            before(conn, [int(change_id) for (change_id,) in pending])
        updates = [(last_seq + index, int(change_id)) for index, (change_id,) in enumerate(pending, start=1)]
        with conn.cursor() as cur:
            cur.executemany("UPDATE changes SET commit_seq = %s WHERE id = %s", updates)
        new_last = last_seq + len(updates)
        conn.execute("UPDATE commit_seq_state SET last_seq = %s WHERE id = 1", (new_last,))
        return len(updates)


def current_commit_seq(conn: psycopg.Connection) -> int:
    """Return the highest sealed commit_seq."""
    row = conn.execute("SELECT last_seq FROM commit_seq_state WHERE id = 1").fetchone()
    return int(row[0])


def latest_change_id(conn: psycopg.Connection) -> int:
    """Return the highest recorded change id (0 when empty)."""
    return int(conn.execute("SELECT COALESCE(MAX(id), 0) FROM changes").fetchone()[0])
