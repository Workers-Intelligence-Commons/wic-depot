"""Background worker running job queue, physical erasures, compaction, sequencer, and count flusher."""

import signal
import threading
import uuid

from depot.repositories.changes import advance_commit_seq
from depot.repositories.counts import flush_count_deltas
from depot.repositories.jobs import claim_next_job, fail_job, finish_job, recover_expired_leases, requeue_job
from depot.repositories.segment_compactor import compact_staging, merge_l0_segments
from depot.services.email_otp import purge_expired_otp_challenges
from depot.services.erasure_worker import run_physical_erasure_pass, sweep_obsolete_segments
from depot.services.jobs import run_mass_update_job
from depot.services.snapshot_freeze import freeze_snapshot, rewrite_frozen_snapshot_for_erasure
from depot.services.snapshot_sizes import build_sizes_cache

from .runtime import DepotRuntime


def run_maintenance_tick(runtime: DepotRuntime, *, compact_min_bytes: int | None = None) -> dict:
    """Seal commit_seq, flush count_deltas, sweep obsolete segments, compact staging, and merge L0."""
    threshold = runtime.config.compact_min_bytes if compact_min_bytes is None else compact_min_bytes
    with runtime.pool.connection() as conn:
        sealed = advance_commit_seq(conn)
        deltas_flushed = flush_count_deltas(conn)
        otp_purged = purge_expired_otp_challenges(conn)
        swept = sweep_obsolete_segments(conn, runtime.store)
        compacted = compact_staging(conn, runtime.store, min_bytes=threshold)
        merged = merge_l0_segments(conn, runtime.store)
    return {
        "sealed": sealed,
        "deltas_flushed": deltas_flushed,
        "otp_purged": otp_purged,
        "obsolete_swept": swept,
        "segments_compacted": len(compacted),
        "segments_merged": len(merged),
    }


def run_worker_once(runtime: DepotRuntime, *, worker_id: str | None = None) -> bool:
    """Recover expired leases and execute at most one claimed job. Returns True if a job ran."""
    wid = worker_id or f"worker-{uuid.uuid4().hex[:8]}"
    with runtime.pool.connection() as conn:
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


def run_worker_forever(runtime: DepotRuntime, *, poll_seconds: float = 0.5, maintenance_seconds: float = 5.0) -> None:
    """Loop executing queued jobs and periodic maintenance until SIGINT/SIGTERM."""
    stop = threading.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            signal.signal(sig, lambda *_args: stop.set())
        except ValueError:
            pass

    wid = f"worker-{uuid.uuid4().hex[:8]}"
    ticks_per_maint = max(1, int(maintenance_seconds / max(poll_seconds, 0.05)))
    idle_ticks = 0

    while not stop.is_set():
        ran = run_worker_once(runtime, worker_id=wid)
        if ran:
            idle_ticks += 1
            if idle_ticks >= ticks_per_maint:
                run_maintenance_tick(runtime)
                idle_ticks = 0
            continue
        idle_ticks += 1
        if idle_ticks >= ticks_per_maint:
            run_maintenance_tick(runtime)
            idle_ticks = 0
        stop.wait(poll_seconds)
