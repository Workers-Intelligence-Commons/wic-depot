"""PostgreSQL repository for physical erasure worker tasks, segment swaps, LISTEN, and VACUUM/pg_repack."""

import os
import re
import shutil
import subprocess

import psycopg

_IDENT_RE = re.compile(r"^[a-z_][a-z0-9_]*$")


class SegmentSwapRace(Exception):
    """Raised when a concurrent erasure deleted a row before swap_segment_pointers updated it."""


def open_listen_connection(dsn: str, channel: str) -> psycopg.Connection:
    """Open a dedicated autocommit LISTEN connection without prepared statements."""
    if not _IDENT_RE.match(channel):
        raise ValueError(f"invalid LISTEN channel {channel!r}")
    conn = psycopg.connect(dsn, autocommit=True, prepare_threshold=None)
    conn.execute(f"LISTEN {channel}", prepare=False)
    return conn


def set_repeatable_read_readonly(conn: psycopg.Connection) -> None:
    conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY", prepare=False)


def fetch_segment_metadata(conn: psycopg.Connection, segment_id: int) -> tuple | None:
    return conn.execute(
        """
        SELECT object_key, level, dedicated, state
        FROM segments
        WHERE id = %s
        """,
        (segment_id,),
    ).fetchone()


def lock_segment_for_update(conn: psycopg.Connection, segment_id: int) -> tuple | None:
    return conn.execute(
        """
        SELECT object_key, level, dedicated, state
        FROM segments
        WHERE id = %s
        FOR UPDATE
        """,
        (segment_id,),
    ).fetchone()


def fetch_pending_segment_task_ids_for_segment(conn: psycopg.Connection, segment_id: int) -> list[int]:
    rows = conn.execute(
        """
        SELECT id
        FROM erasure_segment_tasks
        WHERE segment_id = %s AND state = 'pending'
        ORDER BY id
        """,
        (segment_id,),
    ).fetchall()
    return [int(r[0]) for r in rows]


def count_matching_locations(
    conn: psycopg.Connection,
    segment_id: int,
    entries: list[tuple[int, int, bytes, int, int]],
) -> int:
    if not entries:
        return 0
    row = conn.execute(
        """
        SELECT count(*)
        FROM unnest(%s::SMALLINT[], %s::BIGINT[], %s::BYTEA[]) AS q(owner_id, text_num, sha256)
        JOIN content_locations cl
          ON cl.owner_id = q.owner_id AND cl.text_num = q.text_num AND cl.sha256 = q.sha256
        WHERE cl.storage = 'segment' AND cl.segment_id = %s
        """,
        ([e[0] for e in entries], [e[1] for e in entries], [e[2] for e in entries], segment_id),
    ).fetchone()
    return int(row[0]) if row else 0


def fetch_surviving_locations(conn: psycopg.Connection, segment_id: int) -> list[tuple]:
    return conn.execute(
        """
        SELECT owner_id, text_num, sha256, export_key, byte_offset, byte_length
        FROM content_locations
        WHERE storage = 'segment' AND segment_id = %s
        ORDER BY export_key, owner_id, text_num, sha256
        """,
        (segment_id,),
    ).fetchall()


def mark_segment_obsolete(conn: psycopg.Connection, segment_id: int) -> None:
    conn.execute(
        "UPDATE segments SET state = 'obsolete' WHERE id = %s AND state = 'active'",
        (segment_id,),
    )


def mark_segment_deleted_for_tasks(
    conn: psycopg.Connection,
    segment_id: int,
    captured_task_ids: list[int],
    *,
    redirect_segment_id: int | None = None,
) -> None:
    conn.execute("UPDATE segments SET state = 'deleted' WHERE id = %s", (segment_id,))
    if captured_task_ids:
        conn.execute(
            """
            UPDATE erasure_segment_tasks
            SET state = 'done', done_at = now()
            WHERE id = ANY(%s) AND state = 'pending'
            """,
            (captured_task_ids,),
        )
    if redirect_segment_id is not None:
        conn.execute(
            """
            UPDATE erasure_segment_tasks
            SET segment_id = %s
            WHERE segment_id = %s AND state = 'pending'
            """,
            (redirect_segment_id, segment_id),
        )


def mark_segment_deleted_and_tasks_done(conn: psycopg.Connection, segment_id: int) -> None:
    conn.execute("UPDATE segments SET state = 'deleted' WHERE id = %s", (segment_id,))
    conn.execute(
        """
        UPDATE erasure_segment_tasks
        SET state = 'done', done_at = now()
        WHERE segment_id = %s AND state = 'pending'
        """,
        (segment_id,),
    )


def swap_segment_pointers(
    conn: psycopg.Connection,
    *,
    old_segment_id: int,
    object_key: str,
    level: int,
    min_export_key: int,
    max_export_key: int,
    byte_size: int,
    part_count: int,
    sha256: bytes,
    dedicated: bool,
    entries: list[tuple[int, int, bytes, int, int]],
) -> int:
    new_seg_row = conn.execute(
        """
        INSERT INTO segments (
            object_key, level, min_export_key, max_export_key,
            byte_size, part_count, sha256, dedicated, state
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, 'active')
        RETURNING id
        """,
        (object_key, level, min_export_key, max_export_key, byte_size, part_count, sha256, dedicated),
    ).fetchone()
    new_seg_id = int(new_seg_row[0])
    updated_count = 0
    with conn.cursor() as cur:
        for o, n, h, off, ln in entries:
            cur.execute(
                """
                UPDATE content_locations
                SET segment_id = %s, byte_offset = %s, byte_length = %s
                WHERE owner_id = %s AND text_num = %s AND sha256 = %s
                  AND storage = 'segment' AND segment_id = %s
                """,
                (new_seg_id, off, ln, o, n, h, old_segment_id),
            )
            updated_count += int(cur.rowcount or 0)
    if updated_count < len(entries):
        raise SegmentSwapRace(f"expected to move {len(entries)} rows from segment {old_segment_id}, moved {updated_count}")
    mark_segment_obsolete(conn, old_segment_id)
    return new_seg_id


def fetch_obsolete_segments(conn: psycopg.Connection) -> list[tuple[int, str]]:
    rows = conn.execute("SELECT id, object_key FROM segments WHERE state = 'obsolete' ORDER BY id").fetchall()
    return [(int(seg_id), obj_key) for seg_id, obj_key in rows]


def fetch_obsolete_objects(conn: psycopg.Connection, erasure_id: int | None = None) -> list[tuple[int, str]]:
    if erasure_id is not None:
        rows = conn.execute(
            "SELECT id, object_key FROM obsolete_objects WHERE erasure_id = %s ORDER BY id",
            (erasure_id,),
        ).fetchall()
    else:
        rows = conn.execute("SELECT id, object_key FROM obsolete_objects ORDER BY id").fetchall()
    return [(int(oid), key) for oid, key in rows]


def delete_obsolete_object(conn: psycopg.Connection, obj_id: int) -> None:
    conn.execute("DELETE FROM obsolete_objects WHERE id = %s", (obj_id,))


def fetch_pending_erasure_ids(conn: psycopg.Connection, erasure_id: int | None) -> list[int]:
    if erasure_id is not None:
        rows = conn.execute(
            "SELECT id FROM erasures WHERE id = %s AND physical_state IN ('pending', 'running')",
            (erasure_id,),
        ).fetchall()
    else:
        rows = conn.execute(
            "SELECT id FROM erasures WHERE physical_state IN ('pending', 'running') ORDER BY id"
        ).fetchall()
    return [int(r[0]) for r in rows]


def fetch_retryable_pending_erasure_ids(
    conn: psycopg.Connection,
    *,
    failed_backoff_seconds: float = 60.0,
) -> list[int]:
    """Return pending erasures without an active job or a recently failed job."""
    rows = conn.execute(
        """
        SELECT e.id
        FROM erasures e
        WHERE e.physical_state IN ('pending', 'running')
          AND NOT EXISTS (
              SELECT 1 FROM jobs j
              WHERE j.dedup_key = 'erasure:' || e.id::TEXT
                AND j.state IN ('queued', 'running')
          )
          AND NOT EXISTS (
              SELECT 1 FROM jobs j
              WHERE j.dedup_key = 'erasure:' || e.id::TEXT
                AND j.state = 'failed'
                AND j.updated_at > now() - (%s * interval '1 second')
          )
        ORDER BY e.id
        """,
        (float(failed_backoff_seconds),),
    ).fetchall()
    return [int(r[0]) for r in rows]


def open_vacuum_connection(conn: psycopg.Connection) -> psycopg.Connection:
    return psycopg.connect(conn.info.dsn, password=conn.info.password, autocommit=True, prepare_threshold=None)


def set_erasure_physical_state(conn: psycopg.Connection, erasure_id: int, state: str, *, completed: bool = False) -> None:
    if completed:
        conn.execute(
            """
            UPDATE erasures
            SET physical_state = %s, physical_completed_at = now()
            WHERE id = %s
            """,
            (state, erasure_id),
        )
    else:
        conn.execute(
            "UPDATE erasures SET physical_state = %s WHERE id = %s",
            (state, erasure_id),
        )


def fetch_pending_segment_tasks(conn: psycopg.Connection, erasure_id: int) -> list[tuple[int, int]]:
    rows = conn.execute(
        """
        SELECT id, segment_id
        FROM erasure_segment_tasks
        WHERE erasure_id = %s AND state = 'pending'
        ORDER BY segment_id
        """,
        (erasure_id,),
    ).fetchall()
    return [(int(tid), int(sid)) for tid, sid in rows]


def mark_segment_task_skipped(conn: psycopg.Connection, task_id: int) -> None:
    conn.execute(
        "UPDATE erasure_segment_tasks SET state = 'skipped', done_at = now() WHERE id = %s",
        (task_id,),
    )


def fetch_pending_snapshot_tasks(conn: psycopg.Connection, erasure_id: int) -> list[tuple[int, str]]:
    rows = conn.execute(
        """
        SELECT id, snapshot_id
        FROM erasure_snapshot_tasks
        WHERE erasure_id = %s AND state = 'pending'
        ORDER BY id
        """,
        (erasure_id,),
    ).fetchall()
    return [(int(tid), sid) for tid, sid in rows]


def mark_snapshot_task_done(conn: psycopg.Connection, task_id: int) -> None:
    conn.execute(
        "UPDATE erasure_snapshot_tasks SET state = 'done', done_at = now() WHERE id = %s",
        (task_id,),
    )


def fetch_pending_repack_tasks(conn: psycopg.Connection, erasure_id: int) -> list[tuple[int, str]]:
    rows = conn.execute(
        """
        SELECT id, table_name
        FROM pg_repack_tasks
        WHERE erasure_id = %s AND state IN ('pending', 'failed')
        ORDER BY id
        """,
        (erasure_id,),
    ).fetchall()
    return [(int(tid), name) for tid, name in rows]


def mark_repack_task_failed(conn: psycopg.Connection, task_id: int, error: str) -> None:
    conn.execute(
        "UPDATE pg_repack_tasks SET state = 'failed', error = %s WHERE id = %s",
        (error, task_id),
    )


def mark_repack_task_vacuumed(conn: psycopg.Connection, task_id: int) -> None:
    conn.execute("UPDATE pg_repack_tasks SET vacuumed_at = now() WHERE id = %s", (task_id,))


def mark_repack_task_done(conn: psycopg.Connection, task_id: int, method: str) -> None:
    conn.execute(
        """
        UPDATE pg_repack_tasks
        SET state = 'done', repack_method = %s, repacked_at = now()
        WHERE id = %s
        """,
        (method, task_id),
    )


def count_remaining_tasks(conn: psycopg.Connection, erasure_id: int) -> tuple[int, int, int, int]:
    seg = int(
        conn.execute(
            "SELECT count(*) FROM erasure_segment_tasks WHERE erasure_id = %s AND state = 'pending'",
            (erasure_id,),
        ).fetchone()[0]
    )
    snap = int(
        conn.execute(
            "SELECT count(*) FROM erasure_snapshot_tasks WHERE erasure_id = %s AND state = 'pending'",
            (erasure_id,),
        ).fetchone()[0]
    )
    rep = int(
        conn.execute(
            "SELECT count(*) FROM pg_repack_tasks WHERE erasure_id = %s AND state IN ('pending', 'failed')",
            (erasure_id,),
        ).fetchone()[0]
    )
    obs = int(
        conn.execute(
            "SELECT count(*) FROM obsolete_objects WHERE erasure_id = %s",
            (erasure_id,),
        ).fetchone()[0]
    )
    return seg, snap, rep, obs


def resolve_physical_relations(vac_conn: psycopg.Connection, table_name: str) -> list[str]:
    """Return child partition names when table_name is partitioned, else [table_name]."""
    row = vac_conn.execute(
        "SELECT relkind FROM pg_class WHERE relname = %s AND relnamespace = current_schema()::regnamespace",
        (table_name,),
    ).fetchone()
    if row is None:
        return []
    if row[0] == "p":
        parts = vac_conn.execute(
            """
            SELECT c.relname
            FROM pg_inherits i
            JOIN pg_class c ON c.oid = i.inhrelid
            JOIN pg_class p ON p.oid = i.inhparent
            WHERE p.relname = %s AND p.relnamespace = current_schema()::regnamespace
            ORDER BY c.relname
            """,
            (table_name,),
        ).fetchall()
        return [r[0] for r in parts]
    return [table_name]


def vacuum_table(vac_conn: psycopg.Connection, table_name: str) -> None:
    if not _IDENT_RE.match(table_name):
        raise ValueError(f"invalid table identifier {table_name!r}")
    vac_conn.execute(f'VACUUM (ANALYZE) "{table_name}"', prepare=False)


def check_pg_repack_extension(conn: psycopg.Connection) -> bool:
    """Return whether the pg_repack extension is installed in the current database."""
    return conn.execute("SELECT 1 FROM pg_extension WHERE extname = 'pg_repack'").fetchone() is not None


def run_default_repack(
    vac_conn: psycopg.Connection,
    table_name: str,
    *,
    full_limit_bytes: int,
) -> str:
    """Run pg_repack (with PGPASSWORD env) or VACUUM FULL per physical relation/partition."""
    relations = resolve_physical_relations(vac_conn, table_name)
    if not relations:
        return "vacuum_only_no_relations"

    has_ext = check_pg_repack_extension(vac_conn)
    repack_bin = shutil.which("pg_repack")
    repack_failed = False
    remaining_relations = list(relations)
    if has_ext and repack_bin is not None:
        env = dict(os.environ)
        if vac_conn.info.password:
            env["PGPASSWORD"] = vac_conn.info.password
        done_relations: set[str] = set()
        for rel in relations:
            cmd = [repack_bin, "-d", vac_conn.info.dsn, "-t", rel]
            res = subprocess.run(cmd, env=env, capture_output=True, text=True, check=False)
            if res.returncode == 0:
                done_relations.add(rel)
            else:
                repack_failed = True
                break
        remaining_relations = [r for r in relations if r not in done_relations]
        if not remaining_relations:
            return "pg_repack"

    # Measure real physical size per remaining relation/partition (never 0 for partitioned parent tables).
    any_skipped_large = False
    for rel in remaining_relations:
        size_row = vac_conn.execute("SELECT pg_total_relation_size(%s)", (rel,)).fetchone()
        rel_bytes = int(size_row[0]) if size_row else 0
        if rel_bytes <= full_limit_bytes:
            vac_conn.execute(f'VACUUM FULL "{rel}"', prepare=False)
        else:
            vac_conn.execute(f'VACUUM (ANALYZE) "{rel}"', prepare=False)
            any_skipped_large = True
    if repack_failed:
        return "vacuum_only_pg_repack_failed" if any_skipped_large else "vacuum_full_after_repack_failed"
    return "vacuum_only_no_pg_repack" if any_skipped_large else "vacuum_full_fallback"
