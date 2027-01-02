"""PostgreSQL-backed job queue with SELECT ... FOR UPDATE SKIP LOCKED and lease recovery."""

import json
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

import psycopg
from pyroaring import BitMap

from ..domain.errors import DepotError, NotFound, Refused
from ..telemetry import jobs_restarted, trace_context

DEFAULT_LEASE_SECONDS = 300
FORBIDDEN_SPEC_KEYS = frozenset(
    {
        "text",
        "title",
        "content",
        "passage",
        "raw_text",
        "notice",
        "needle_text",
        "body",
        "excerpt",
    }
)


class JobBusy(DepotError):
    """An active queued or running job already exists for the same deduplication key."""


@dataclass(frozen=True)
class JobRecord:
    id: int
    kind: str
    state: str
    priority: int
    dedup_key: str | None
    spec: dict
    account_id: int | None
    decision_id: int | None
    cursor_owner_id: int | None
    cursor_text_num: int | None
    processed_count: int
    total_count: int
    cancel_requested: bool
    restarts: int
    worker_id: str | None
    lease_expires_at: datetime | None
    error: str | None
    created_at: datetime
    updated_at: datetime
    finished_at: datetime | None
    trace_context: str | None


_JOB_COLUMNS = """
    id, kind, state, priority, dedup_key, spec, account_id, decision_id,
    cursor_owner_id, cursor_text_num, processed_count, total_count,
    cancel_requested, restarts, worker_id, lease_expires_at, error,
    created_at, updated_at, finished_at, trace_context
"""


def _row_to_job(row: tuple) -> JobRecord:
    return JobRecord(
        id=int(row[0]),
        kind=row[1],
        state=row[2],
        priority=int(row[3]),
        dedup_key=row[4],
        spec=row[5] if isinstance(row[5], dict) else json.loads(row[5]),
        account_id=None if row[6] is None else int(row[6]),
        decision_id=None if row[7] is None else int(row[7]),
        cursor_owner_id=None if row[8] is None else int(row[8]),
        cursor_text_num=None if row[9] is None else int(row[9]),
        processed_count=int(row[10]),
        total_count=int(row[11]),
        cancel_requested=bool(row[12]),
        restarts=int(row[13]),
        worker_id=row[14],
        lease_expires_at=row[15],
        error=row[16],
        created_at=row[17],
        updated_at=row[18],
        finished_at=row[19],
        trace_context=row[20],
    )


def _check_spec_safe(value, path: str = "spec") -> None:
    """Refuse any job spec carrying raw text, titles, or erased passage keys."""
    if isinstance(value, dict):
        for key, inner in value.items():
            if isinstance(key, str) and key.lower() in FORBIDDEN_SPEC_KEYS:
                raise Refused(f"job spec must not contain raw content field {path}.{key}")
            _check_spec_safe(inner, f"{path}.{key}")
    elif isinstance(value, list):
        for idx, inner in enumerate(value):
            _check_spec_safe(inner, f"{path}[{idx}]")


def enqueue_job(
    conn_or_cur,
    *,
    kind: str,
    spec: dict,
    priority: int = 10,
    dedup_key: str | None = None,
    account_id: int | None = None,
    targets: dict[int, list[int] | BitMap] | None = None,
    ignore_existing: bool = False,
) -> int:
    """Insert a queued job and optional roaring bitmap targets.

    Raises JobBusy on active dedup conflict unless ignore_existing=True, in which
    case the existing active job ID is returned without aborting the transaction.
    """
    if not kind.strip():
        raise Refused("job kind must be non-empty")
    _check_spec_safe(spec)

    total = 0
    serialized_targets: list[tuple[int, bytes, int]] = []
    if targets:
        for owner_id, raw_nums in sorted(targets.items()):
            bm = raw_nums if isinstance(raw_nums, BitMap) else BitMap(raw_nums)
            if not len(bm):
                continue
            bm.run_optimize()
            serialized_targets.append((int(owner_id), bm.serialize(), len(bm)))
            total += len(bm)

    def _insert(cur) -> int:
        if ignore_existing and dedup_key is not None:
            row = cur.execute(
                """
                INSERT INTO jobs (kind, state, priority, dedup_key, spec, account_id, total_count, trace_context)
                VALUES (%s, 'queued', %s, %s, %s::JSONB, %s, %s, %s)
                ON CONFLICT (dedup_key) WHERE dedup_key IS NOT NULL AND state IN ('queued', 'running')
                DO NOTHING
                RETURNING id
                """,
                (kind.strip(), priority, dedup_key, json.dumps(spec), account_id, total, trace_context()),
            ).fetchone()
            if row is None:
                existing = cur.execute(
                    """
                    SELECT id FROM jobs
                    WHERE dedup_key = %s AND state IN ('queued', 'running')
                    """,
                    (dedup_key,),
                ).fetchone()
                if existing is None:
                    raise JobBusy(f"an active job conflicted on dedup key {dedup_key!r}")
                return int(existing[0])
        else:
            try:
                row = cur.execute(
                    """
                    INSERT INTO jobs (kind, state, priority, dedup_key, spec, account_id, total_count, trace_context)
                    VALUES (%s, 'queued', %s, %s, %s::JSONB, %s, %s, %s)
                    RETURNING id
                    """,
                    (kind.strip(), priority, dedup_key, json.dumps(spec), account_id, total, trace_context()),
                ).fetchone()
            except psycopg.errors.UniqueViolation as err:
                raise JobBusy(f"an active job already holds dedup key {dedup_key!r}") from err
        job_id = int(row[0])
        if serialized_targets:
            cur.executemany(
                """
                INSERT INTO job_targets (job_id, owner_id, bitmap, text_count)
                VALUES (%s, %s, %s, %s)
                """,
                [(job_id, oid, data, count) for oid, data, count in serialized_targets],
            )
        return job_id

    if isinstance(conn_or_cur, psycopg.Connection):
        with conn_or_cur.transaction(), conn_or_cur.cursor() as cur:
            return _insert(cur)
    return _insert(conn_or_cur)


def recover_expired_leases(conn: psycopg.Connection) -> int:
    """Re-queue running jobs whose worker lease expired, incrementing restarts."""
    with conn.transaction():
        row = conn.execute(
            """
            UPDATE jobs
            SET state = 'queued',
                worker_id = NULL,
                lease_expires_at = NULL,
                restarts = restarts + 1,
                updated_at = now()
            WHERE state = 'running'
              AND lease_expires_at IS NOT NULL
              AND lease_expires_at <= now()
            """
        )
        restarted = int(row.rowcount or 0)
    jobs_restarted(restarted)
    return restarted


def claim_next_job(
    conn: psycopg.Connection,
    worker_id: str,
    *,
    kinds: tuple[str, ...] | None = None,
    lease_seconds: int = DEFAULT_LEASE_SECONDS,
) -> JobRecord | None:
    """Atomically claim the highest-priority queued job using FOR UPDATE SKIP LOCKED."""
    if lease_seconds <= 0:
        raise ValueError("lease_seconds must be positive")
    expires_at = datetime.now(timezone.utc) + timedelta(seconds=lease_seconds)

    with conn.transaction():
        if kinds:
            row = conn.execute(
                f"""
                WITH picked AS (
                    SELECT id
                    FROM jobs
                    WHERE state = 'queued' AND kind = ANY(%s)
                    ORDER BY priority, id
                    FOR UPDATE SKIP LOCKED
                    LIMIT 1
                )
                UPDATE jobs j
                SET state = 'running',
                    worker_id = %s,
                    lease_expires_at = %s,
                    updated_at = now()
                FROM picked
                WHERE j.id = picked.id
                RETURNING {', '.join('j.' + c.strip() for c in _JOB_COLUMNS.split(','))}
                """,
                (list(kinds), worker_id, expires_at),
            ).fetchone()
        else:
            row = conn.execute(
                f"""
                WITH picked AS (
                    SELECT id
                    FROM jobs
                    WHERE state = 'queued'
                    ORDER BY priority, id
                    FOR UPDATE SKIP LOCKED
                    LIMIT 1
                )
                UPDATE jobs j
                SET state = 'running',
                    worker_id = %s,
                    lease_expires_at = %s,
                    updated_at = now()
                FROM picked
                WHERE j.id = picked.id
                RETURNING {', '.join('j.' + c.strip() for c in _JOB_COLUMNS.split(','))}
                """,
                (worker_id, expires_at),
            ).fetchone()
        return None if row is None else _row_to_job(row)


def renew_lease(conn: psycopg.Connection, job_id: int, worker_id: str, *, lease_seconds: int = DEFAULT_LEASE_SECONDS) -> None:
    """Extend the lease for a running job owned by worker_id."""
    expires_at = datetime.now(timezone.utc) + timedelta(seconds=lease_seconds)
    with conn.transaction():
        conn.execute(
            """
            UPDATE jobs
            SET lease_expires_at = %s, updated_at = now()
            WHERE id = %s AND state = 'running' AND worker_id = %s
            """,
            (expires_at, job_id, worker_id),
        )


def request_cancel(conn: psycopg.Connection, job_id: int) -> JobRecord:
    """Request cancellation of a queued or running job.

    Queued jobs cancel immediately. Running jobs set cancel_requested = TRUE so
    the worker stops cleanly before its next slice and records 'partial' when
    earlier slices already committed.
    """
    with conn.transaction():
        row = conn.execute(
            f"SELECT {_JOB_COLUMNS} FROM jobs WHERE id = %s FOR UPDATE",
            (job_id,),
        ).fetchone()
        if row is None:
            raise NotFound(f"job {job_id} not found")
        job = _row_to_job(row)
        if job.state == "queued":
            updated = conn.execute(
                f"""
                UPDATE jobs
                SET state = 'cancelled',
                    cancel_requested = TRUE,
                    finished_at = now(),
                    updated_at = now()
                WHERE id = %s
                RETURNING {_JOB_COLUMNS}
                """,
                (job_id,),
            ).fetchone()
            return _row_to_job(updated)
        if job.state == "running":
            updated = conn.execute(
                f"""
                UPDATE jobs
                SET cancel_requested = TRUE,
                    updated_at = now()
                WHERE id = %s
                RETURNING {_JOB_COLUMNS}
                """,
                (job_id,),
            ).fetchone()
            return _row_to_job(updated)
        return job


def finish_job(conn: psycopg.Connection, job_id: int, *, state: str = "done") -> JobRecord:
    """Transition a running job to a terminal state ('done', 'partial', 'cancelled')."""
    if state not in ("done", "partial", "cancelled"):
        raise ValueError(f"unexpected terminal state {state!r}")
    with conn.transaction():
        row = conn.execute(
            f"""
            UPDATE jobs
            SET state = %s,
                worker_id = NULL,
                lease_expires_at = NULL,
                finished_at = now(),
                updated_at = now()
            WHERE id = %s
            RETURNING {_JOB_COLUMNS}
            """,
            (state, job_id),
        ).fetchone()
        if row is None:
            raise NotFound(f"job {job_id} not found")
        return _row_to_job(row)


def requeue_job(conn: psycopg.Connection, job_id: int) -> JobRecord:
    """Return a running job to queued state without marking it failed."""
    with conn.transaction():
        row = conn.execute(
            f"""
            UPDATE jobs
            SET state = 'queued',
                worker_id = NULL,
                lease_expires_at = NULL,
                updated_at = now()
            WHERE id = %s
            RETURNING {_JOB_COLUMNS}
            """,
            (job_id,),
        ).fetchone()
        if row is None:
            raise NotFound(f"job {job_id} not found")
        return _row_to_job(row)


def fail_job(conn: psycopg.Connection, job_id: int, error: str) -> JobRecord:
    """Mark a job failed with a message (never raw text content)."""
    with conn.transaction():
        row = conn.execute(
            f"""
            UPDATE jobs
            SET state = 'failed',
                error = %s,
                worker_id = NULL,
                lease_expires_at = NULL,
                finished_at = now(),
                updated_at = now()
            WHERE id = %s
            RETURNING {_JOB_COLUMNS}
            """,
            (error[:2000], job_id),
        ).fetchone()
        if row is None:
            raise NotFound(f"job {job_id} not found")
        return _row_to_job(row)


def get_job(conn: psycopg.Connection, job_id: int) -> JobRecord:
    row = conn.execute(f"SELECT {_JOB_COLUMNS} FROM jobs WHERE id = %s", (job_id,)).fetchone()
    if row is None:
        raise NotFound(f"job {job_id} not found")
    return _row_to_job(row)


def list_jobs(
    conn: psycopg.Connection,
    *,
    state: str | None = None,
    limit: int = 50,
) -> list[JobRecord]:
    if state is not None:
        rows = conn.execute(
            f"SELECT {_JOB_COLUMNS} FROM jobs WHERE state = %s ORDER BY id DESC LIMIT %s",
            (state, limit),
        ).fetchall()
    else:
        rows = conn.execute(
            f"SELECT {_JOB_COLUMNS} FROM jobs ORDER BY id DESC LIMIT %s",
            (limit,),
        ).fetchall()
    return [_row_to_job(r) for r in rows]


# ---- Mass-update slice helpers ----


def load_job_targets(conn: psycopg.Connection, job_id: int) -> list[tuple[int, BitMap]]:
    """Return ordered (owner_id, BitMap) targets belonging to job_id."""
    rows = conn.execute(
        "SELECT owner_id, bitmap FROM job_targets WHERE job_id = %s ORDER BY owner_id",
        (job_id,),
    ).fetchall()
    return [(int(owner_id), BitMap.deserialize(bytes(blob))) for owner_id, blob in rows]


def fetch_texts_licenses_chunk(
    conn: psycopg.Connection,
    owner_id: int,
    text_nums: list[int],
) -> list[tuple[int, list[int]]]:
    rows = conn.execute(
        """
        SELECT text_num, licenses
        FROM texts_current
        WHERE owner_id = %s AND text_num = ANY(%s)
        """,
        (owner_id, text_nums),
    ).fetchall()
    return [(int(t_num), list(lic_ids)) for t_num, lic_ids in rows]


def fetch_decision_owner_and_num(cur: psycopg.Cursor, decision_id: int) -> tuple[str, int]:
    row = cur.execute(
        """
        SELECT o.name, d.decision_num
        FROM decisions d
        JOIN owners o ON o.id = d.owner_id
        WHERE d.id = %s
        """,
        (decision_id,),
    ).fetchone()
    return row[0], int(row[1])


def set_job_decision_id(cur: psycopg.Cursor, job_id: int, decision_id: int) -> None:
    cur.execute(
        "UPDATE jobs SET decision_id = %s, updated_at = now() WHERE id = %s",
        (decision_id, job_id),
    )


def merge_decision_targets(cur: psycopg.Cursor, decision_id: int, by_owner: dict[int, list[int]]) -> None:
    """Merge text numbers into decision_targets roaring bitmaps per owner."""
    for owner_id, nums in by_owner.items():
        if not nums:
            continue
        existing = cur.execute(
            "SELECT bitmap FROM decision_targets WHERE decision_id = %s AND owner_id = %s FOR UPDATE",
            (decision_id, owner_id),
        ).fetchone()
        bm = BitMap.deserialize(bytes(existing[0])) if existing is not None else BitMap()
        bm.update(nums)
        bm.run_optimize()
        cur.execute(
            """
            INSERT INTO decision_targets (decision_id, owner_id, bitmap, text_count)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (decision_id, owner_id)
            DO UPDATE SET bitmap = EXCLUDED.bitmap, text_count = EXCLUDED.text_count
            """,
            (decision_id, owner_id, bm.serialize(), len(bm)),
        )


def is_job_cancel_requested_for_update(cur: psycopg.Cursor, job_id: int) -> bool:
    row = cur.execute("SELECT cancel_requested FROM jobs WHERE id = %s FOR UPDATE", (job_id,)).fetchone()
    return bool(row and row[0])


def advance_job_progress(
    cur: psycopg.Cursor,
    job_id: int,
    last_owner: int,
    last_num: int,
    processed_delta: int,
) -> None:
    cur.execute(
        """
        UPDATE jobs
        SET cursor_owner_id = %s,
            cursor_text_num = %s,
            processed_count = processed_count + %s,
            updated_at = now()
        WHERE id = %s
        """,
        (last_owner, last_num, processed_delta, job_id),
    )
