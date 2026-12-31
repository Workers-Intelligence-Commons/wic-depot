"""Background worker running job queue, physical erasures, compaction, sequencer, and count flusher."""

import logging
import signal
import threading
import uuid

from depot.repositories.changes import advance_commit_seq
from depot.repositories.counts import flush_count_deltas
from depot.repositories.database import (
    MAINTENANCE_LOCK_KEY,
    DatabasePool,
    advisory_unlock,
    try_advisory_lock,
)
from depot.repositories.erasure_worker import fetch_retryable_pending_erasure_ids
from depot.repositories.jobs import claim_next_job, enqueue_job, fail_job, finish_job, recover_expired_leases, requeue_job
from depot.repositories.segment_compactor import compact_staging, merge_l0_segments
from depot.services.email_otp import purge_expired_otp_challenges
from depot.services.erasure_worker import run_physical_erasure_pass, sweep_obsolete_segments
from depot.services.jobs import run_mass_update_job
from depot.services.snapshot_freeze import freeze_snapshot, rewrite_frozen_snapshot_for_erasure
from depot.services.snapshot_sizes import build_sizes_cache

from .runtime import DepotRuntime

_logger = logging.getLogger(__name__)


def run_maintenance_tick(
    runtime: DepotRuntime,
    *,
    pool: DatabasePool | None = None,
    compact_min_bytes: int | None = None,
    erasure_retry_backoff_seconds: float = 60.0,
) -> dict:
    """Seal commit_seq, flush count_deltas, sweep obsolete segments, retry pending erasures, compact staging, and merge L0."""
    target_pool = runtime.worker_pool if pool is None else pool
    threshold = runtime.config.compact_min_bytes if compact_min_bytes is None else compact_min_bytes
    with target_pool.connection() as conn:
        if not try_advisory_lock(conn, MAINTENANCE_LOCK_KEY):
            return {"skipped": True}
        try:
            sealed = advance_commit_seq(conn)
            deltas_flushed = flush_count_deltas(conn)
            otp_purged = purge_expired_otp_challenges(conn)
            swept = sweep_obsolete_segments(conn, runtime.store)
            retry_ids = fetch_retryable_pending_erasure_ids(
                conn, failed_backoff_seconds=erasure_retry_backoff_seconds
            )
            for eid in retry_ids:
                enqueue_job(
                    conn,
                    kind="erasure",
                    spec={"erasure_id": eid},
                    priority=1,
                    dedup_key=f"erasure:{eid}",
                    ignore_existing=True,
                )
            compacted = compact_staging(conn, runtime.store, min_bytes=threshold)
            merged = merge_l0_segments(conn, runtime.store)
        finally:
            advisory_unlock(conn, MAINTENANCE_LOCK_KEY)
    return {
        "sealed": sealed,
        "deltas_flushed": deltas_flushed,
        "otp_purged": otp_purged,
        "obsolete_swept": swept,
        "erasures_requeued": len(retry_ids),
        "segments_compacted": len(compacted),
        "segments_merged": len(merged),
    }


def run_worker_once(
    runtime: DepotRuntime,
    *,
    pool: DatabasePool | None = None,
    worker_id: str | None = None,
) -> bool:
    """Recover expired leases and execute at most one claimed job. Returns True if a job ran."""
    target_pool = runtime.worker_pool if pool is None else pool
    wid = worker_id or f"worker-{uuid.uuid4().hex[:8]}"
    with target_pool.connection() as conn:
        recover_expired_leases(conn)
        job = claim_next_job(conn, wid)
        if job is None:
            return False

        try:
            if job.kind == "erasure":
                eid = int(job.spec["erasure_id"])
                report = run_physical_erasure_pass(
                    conn,
                    runtime.store,
                    erasure_id=eid,
                    snapshot_rewriter=rewrite_frozen_snapshot_for_erasure,
                )
                if report.erasures_deferred > 0:
                    requeue_job(conn, job.id)
                elif report.erasures_still_pending > 0:
                    fail_job(conn, job.id, "erasure still has pending tasks")
                else:
                    finish_job(conn, job.id, state="done")
            elif job.kind == "mass_update":
                run_mass_update_job(conn, job.id, wid)
            elif job.kind == "snapshot_freeze":
                freeze_snapshot(conn, runtime.store, str(job.spec["snapshot_id"]))
                finish_job(conn, job.id, state="done")
            elif job.kind == "snapshot_sizes":
                build_sizes_cache(conn, runtime.store, str(job.spec["snapshot_id"]))
                finish_job(conn, job.id, state="done")
            else:
                fail_job(conn, job.id, f"unsupported job kind {job.kind!r}")
        except Exception as err:
            fail_job(conn, job.id, str(err))
        return True


def run_worker_loop(
    runtime: DepotRuntime,
    stop: threading.Event,
    *,
    pool: DatabasePool | None = None,
    poll_seconds: float = 0.5,
    maintenance_seconds: float = 5.0,
) -> None:
    """Loop executing queued jobs and periodic maintenance until stop is set."""
    wid = f"worker-{uuid.uuid4().hex[:8]}"
    ticks_per_maint = max(1, int(maintenance_seconds / max(poll_seconds, 0.05)))
    idle_ticks = 0

    while not stop.is_set():
        ran = False
        try:
            ran = run_worker_once(runtime, pool=pool, worker_id=wid)
        except Exception:
            _logger.exception("worker job tick failed")
            stop.wait(poll_seconds)
            continue

        idle_ticks += 1
        if idle_ticks >= ticks_per_maint:
            try:
                run_maintenance_tick(runtime, pool=pool)
            except Exception:
                _logger.exception("worker maintenance tick failed")
            idle_ticks = 0

        if not ran:
            stop.wait(poll_seconds)


class EmbeddedWorker:
    """Daemon thread running the background job and maintenance loop inside depot serve."""

    def __init__(
        self,
        runtime: DepotRuntime,
        *,
        pool: DatabasePool | None = None,
        poll_seconds: float = 0.5,
        maintenance_seconds: float = 5.0,
    ):
        self._runtime = runtime
        self._pool = pool
        self._poll_seconds = poll_seconds
        self._maintenance_seconds = maintenance_seconds
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    @property
    def is_alive(self) -> bool:
        return self._thread is not None and self._thread.is_alive()

    def start(self) -> None:
        if self.is_alive:
            return
        self._stop.clear()
        self._thread = threading.Thread(
            target=run_worker_loop,
            args=(self._runtime, self._stop),
            kwargs={
                "pool": self._pool,
                "poll_seconds": self._poll_seconds,
                "maintenance_seconds": self._maintenance_seconds,
            },
            name="depot-embedded-worker",
            daemon=True,
        )
        self._thread.start()

    def stop(self, timeout: float = 5.0) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=timeout)
            self._thread = None


def run_worker_forever(runtime: DepotRuntime, *, poll_seconds: float = 0.5, maintenance_seconds: float = 5.0) -> None:
    """Run the standalone worker loop until SIGINT/SIGTERM."""
    stop = threading.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            signal.signal(sig, lambda *_args: stop.set())
        except ValueError:
            pass
    run_worker_loop(runtime, stop, poll_seconds=poll_seconds, maintenance_seconds=maintenance_seconds)
