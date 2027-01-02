"""LISTEN/NOTIFY RAM cache invalidation and physical erasure worker (zero SQL)."""

import json
import shutil
import threading
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field

import psycopg

from ..domain.lines import WARNING
from ..ports.segment_store import SegmentStore
from ..repositories import erasure_worker as repo
from ..repositories.segment_compactor import DEFAULT_MAX_COALESCED, DEFAULT_MERGE_GAP
from ..repositories.segment_reader import ContentReader
from ..telemetry import log
from .erasures import ERASURE_CHANNEL
from .snapshot_freeze import SnapshotFreezeInProgress

REPACKABLE_TABLES = frozenset(
    {
        "content_locations",
        "content_staging",
        "content_versions",
        "notices",
        "taggings_history",
        "text_scores",
        "text_titles",
        "texts_current",
        "texts_history",
    }
)

VACUUM_FULL_FALLBACK_LIMIT_BYTES = 64 << 20  # 64 MiB

SnapshotRewriter = Callable[[psycopg.Connection, SegmentStore, str, int], None]
RepackRunner = Callable[[psycopg.Connection, str], str]


def assert_pg_repack_available(conn: psycopg.Connection, *, require_cli: bool) -> None:
    """Fail fast at startup when the pg_repack extension (or CLI on workers) is missing."""
    missing: list[str] = []
    if not repo.check_pg_repack_extension(conn):
        missing.append("PostgreSQL extension pg_repack is not installed (run CREATE EXTENSION pg_repack)")
    if require_cli and shutil.which("pg_repack") is None:
        missing.append("pg_repack CLI binary is not available in PATH")
    if missing:
        raise RuntimeError(
            "Missing required pg_repack dependency: "
            + "; ".join(missing)
            + ". Set DEPOT_REQUIRE_PG_REPACK=false only for local development."
        )


class CacheInvalidator:
    """Background LISTEN daemon evicting erased texts from a ContentReader RAM cache."""

    def __init__(
        self,
        dsn: str,
        reader: ContentReader,
        *,
        channel: str = ERASURE_CHANNEL,
        on_invalidate: Callable[[list[tuple[int, int]]], None] | None = None,
    ):
        self._dsn = dsn
        self._reader = reader
        self._channel = channel
        self._on_invalidate = on_invalidate
        self._stop = threading.Event()
        self._ready = threading.Event()
        self._thread: threading.Thread | None = None
        self._conn: psycopg.Connection | None = None
        self._conn_lock = threading.Lock()

    def start(self) -> None:
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop.clear()
        self._ready.clear()
        self._thread = threading.Thread(target=self._run, name="depot-cache-invalidator", daemon=True)
        self._thread.start()

    def wait_ready(self, timeout: float = 5.0) -> bool:
        return self._ready.wait(timeout=timeout)

    def stop(self, timeout: float = 5.0) -> None:
        self._stop.set()
        with self._conn_lock:
            conn = self._conn
            if conn is not None and not conn.closed:
                try:
                    conn.cancel()
                except Exception:
                    pass
        if self._thread is not None:
            self._thread.join(timeout=timeout)
            self._thread = None

    def __enter__(self) -> "CacheInvalidator":
        self.start()
        if not self.wait_ready():
            self.stop()
            raise RuntimeError("CacheInvalidator did not become ready in time")
        return self

    def __exit__(self, *_exc) -> None:
        self.stop()

    def _run(self) -> None:
        lost = False
        while not self._stop.is_set():
            conn: psycopg.Connection | None = None
            try:
                conn = repo.open_listen_connection(self._dsn, self._channel)
                # Drop any cached parts that may have been erased while LISTEN was disconnected.
                self._reader.clear_cache()
                if self._on_invalidate is not None:
                    self._on_invalidate([])
                with self._conn_lock:
                    self._conn = conn
                self._ready.set()
                if lost:
                    log("cache invalidation listener restored")
                lost = False
                while not self._stop.is_set() and not conn.closed:
                    for notify in conn.notifies(timeout=0.25):
                        if self._stop.is_set():
                            break
                        self._handle_payload(notify.payload)
            except Exception as err:
                if self._stop.is_set():
                    break
                if not lost:
                    log("cache invalidation listener lost", level=WARNING, error=err)
                lost = True
                self._stop.wait(0.2)
            finally:
                with self._conn_lock:
                    if self._conn is conn:
                        self._conn = None
                if conn is not None and not conn.closed:
                    try:
                        conn.close()
                    except Exception:
                        pass

    def _handle_payload(self, payload: str) -> None:
        try:
            data = json.loads(payload)
        except json.JSONDecodeError:
            self._reader.clear_cache()
            return
        if data.get("clear") is True:
            self._reader.clear_cache()
            if self._on_invalidate is not None:
                self._on_invalidate([])
            return
        texts = data.get("texts")
        if not isinstance(texts, list):
            self._reader.clear_cache()
            return
        pairs: list[tuple[int, int]] = []
        for item in texts:
            if isinstance(item, list) and len(item) == 2:
                o_id, t_num = int(item[0]), int(item[1])
                self._reader.invalidate_text(o_id, t_num)
                pairs.append((o_id, t_num))
        if self._on_invalidate is not None and pairs:
            self._on_invalidate(pairs)


@dataclass
class PhysicalErasureReport:
    erasures_completed: int = 0
    erasures_still_pending: int = 0
    erasures_deferred: int = 0
    segments_rewritten: int = 0
    segments_deleted: int = 0
    snapshots_rewritten: int = 0
    repack_methods: dict[str, str] = field(default_factory=dict)


MAX_SEGMENT_REWRITE_ATTEMPTS = 8


def _finish_obsolete_segment(conn: psycopg.Connection, store: SegmentStore, segment_id: int, object_key: str) -> tuple[bool, bool]:
    """Delete an obsolete segment object and mark its DB state deleted and tasks done."""
    store.delete(object_key)
    with conn.transaction():
        repo.lock_segment_for_update(conn, segment_id)
        repo.mark_segment_deleted_and_tasks_done(conn, segment_id)
    return False, True


def _rewrite_segment(
    conn: psycopg.Connection,
    store: SegmentStore,
    segment_id: int,
) -> tuple[bool, bool]:
    for _attempt in range(MAX_SEGMENT_REWRITE_ATTEMPTS):
        with conn.transaction():
            repo.set_repeatable_read_readonly(conn)
            seg_row = repo.fetch_segment_metadata(conn, segment_id)
            if seg_row is None or seg_row[3] == "deleted":
                return False, False
            old_key, level, dedicated, state = seg_row[0], int(seg_row[1]), bool(seg_row[2]), seg_row[3]
            if state == "obsolete":
                captured_task_ids = []
                captured_set = set()
                surviving = []
            else:
                captured_task_ids = repo.fetch_pending_segment_task_ids_for_segment(conn, segment_id)
                captured_set = set(captured_task_ids)
                surviving = repo.fetch_surviving_locations(conn, segment_id)

        if state == "obsolete":
            return _finish_obsolete_segment(conn, store, segment_id, old_key)

        if not surviving:
            obsolete_key: str | None = None
            with conn.transaction():
                locked = repo.lock_segment_for_update(conn, segment_id)
                if locked is None or locked[3] == "deleted":
                    return False, False
                if locked[3] == "obsolete":
                    obsolete_key = locked[0]
                else:
                    if repo.fetch_surviving_locations(conn, segment_id):
                        continue
                    current_pending = repo.fetch_pending_segment_task_ids_for_segment(conn, segment_id)
                    if any(tid not in captured_set for tid in current_pending):
                        continue
                    repo.mark_segment_obsolete(conn, segment_id)
            if obsolete_key is not None:
                return _finish_obsolete_segment(conn, store, segment_id, obsolete_key)
            store.delete(old_key)
            with conn.transaction():
                repo.mark_segment_deleted_for_tasks(conn, segment_id, captured_task_ids)
            return False, True

        by_offset = sorted(
            [(int(off), int(ln), int(o), int(n), bytes(h), int(ek)) for o, n, h, ek, off, ln in surviving],
            key=lambda item: item[0],
        )
        raw_parts: dict[tuple[int, int, bytes], bytes] = {}
        span_start = by_offset[0][0]
        span_end = span_start + by_offset[0][1]
        span_items = [by_offset[0]]
        for item in by_offset[1:]:
            off, ln = item[0], item[1]
            if off - span_end <= DEFAULT_MERGE_GAP and (off + ln - span_start) <= DEFAULT_MAX_COALESCED:
                span_items.append(item)
                span_end = max(span_end, off + ln)
            else:
                blob = store.read_range(old_key, span_start, span_end - span_start)
                for s_off, s_ln, o, n, h, _ek in span_items:
                    raw_parts[(o, n, h)] = blob[s_off - span_start : s_off - span_start + s_ln]
                span_start, span_end = off, off + ln
                span_items = [item]
        blob = store.read_range(old_key, span_start, span_end - span_start)
        for s_off, s_ln, o, n, h, _ek in span_items:
            raw_parts[(o, n, h)] = blob[s_off - span_start : s_off - span_start + s_ln]

        buf = bytearray()
        entries: list[tuple[int, int, bytes, int, int]] = []
        for o, n, h, _ek, _old_off, _old_len in surviving:
            pk = (int(o), int(n), bytes(h))
            payload = raw_parts[pk]
            new_off = len(buf)
            buf.extend(payload)
            entries.append((pk[0], pk[1], pk[2], new_off, len(payload)))

        min_key = int(surviving[0][3])
        max_key = int(surviving[-1][3])
        prefix = "segments/dedicated" if dedicated else f"segments/l{level}"
        new_key = f"{prefix}/{uuid.uuid4().hex}.pack"
        stored = store.put(new_key, buf)

        retry = False
        new_seg_id: int | None = None
        aborted = False
        obsolete_old_key: str | None = None
        try:
            with conn.transaction():
                locked = repo.lock_segment_for_update(conn, segment_id)
                if locked is None or locked[3] == "deleted":
                    aborted = True
                elif locked[3] == "obsolete":
                    obsolete_old_key = locked[0]
                elif locked[3] != "active":
                    retry = True
                else:
                    current_pending = repo.fetch_pending_segment_task_ids_for_segment(conn, segment_id)
                    if any(tid not in captured_set for tid in current_pending) or (
                        repo.count_matching_locations(conn, segment_id, entries) != len(entries)
                    ):
                        retry = True
                    else:
                        new_seg_id = repo.swap_segment_pointers(
                            conn,
                            old_segment_id=segment_id,
                            object_key=stored.key,
                            level=level,
                            min_export_key=min_key,
                            max_export_key=max_key,
                            byte_size=stored.byte_size,
                            part_count=len(entries),
                            sha256=stored.sha256,
                            dedicated=dedicated,
                            entries=entries,
                        )
        except repo.SegmentSwapRace:
            retry = True

        if obsolete_old_key is not None:
            store.delete(stored.key)
            return _finish_obsolete_segment(conn, store, segment_id, obsolete_old_key)
        if aborted:
            store.delete(stored.key)
            return False, False
        if retry:
            store.delete(stored.key)
            continue

        assert new_seg_id is not None
        store.delete(old_key)
        with conn.transaction():
            repo.mark_segment_deleted_for_tasks(
                conn,
                segment_id,
                captured_task_ids,
                redirect_segment_id=new_seg_id,
            )
        return True, True

    raise RuntimeError(f"segment {segment_id} rewrite conflicted {MAX_SEGMENT_REWRITE_ATTEMPTS} times")


def sweep_obsolete_segments(conn: psycopg.Connection, store: SegmentStore) -> int:
    """Retry deleting any obsolete segments or snapshot objects stuck after a crash or S3 error."""
    deleted = 0
    for seg_id, obj_key in repo.fetch_obsolete_segments(conn):
        store.delete(obj_key)
        with conn.transaction():
            repo.mark_segment_deleted_and_tasks_done(conn, seg_id)
        deleted += 1
    for obj_id, obj_key in repo.fetch_obsolete_objects(conn):
        store.delete(obj_key)
        with conn.transaction():
            repo.delete_obsolete_object(conn, obj_id)
        deleted += 1
    return deleted


def run_physical_erasure_pass(
    conn: psycopg.Connection,
    store: SegmentStore,
    *,
    erasure_id: int | None = None,
    snapshot_rewriter: SnapshotRewriter | None = None,
    vacuum_conn: psycopg.Connection | None = None,
    repack_runner: RepackRunner | None = None,
) -> PhysicalErasureReport:
    """Execute physical segment rewrites, frozen snapshot rewrites, and VACUUM/pg_repack tasks."""
    report = PhysicalErasureReport()
    erasure_ids = repo.fetch_pending_erasure_ids(conn, erasure_id)
    if not erasure_ids:
        return report

    own_vac_conn = False
    vac_conn = vacuum_conn
    if vac_conn is None:
        vac_conn = repo.open_vacuum_connection(conn)
        own_vac_conn = True

    try:
        for eid in erasure_ids:
            with conn.transaction():
                repo.set_erasure_physical_state(conn, eid, "running")

            try:
                for task_id, seg_id in repo.fetch_pending_segment_tasks(conn, eid):
                    rewritten, deleted_old = _rewrite_segment(conn, store, seg_id)
                    if not rewritten and not deleted_old:
                        with conn.transaction():
                            repo.mark_segment_task_skipped(conn, task_id)
                    if rewritten:
                        report.segments_rewritten += 1
                    if deleted_old:
                        report.segments_deleted += 1

                if snapshot_rewriter is not None:
                    for task_id, snap_id in repo.fetch_pending_snapshot_tasks(conn, eid):
                        try:
                            snapshot_rewriter(conn, store, snap_id, eid)
                        except SnapshotFreezeInProgress:
                            report.erasures_deferred += 1
                            continue
                        with conn.transaction():
                            repo.mark_snapshot_task_done(conn, task_id)
                        report.snapshots_rewritten += 1

                for obj_id, obj_key in repo.fetch_obsolete_objects(conn, erasure_id=eid):
                    store.delete(obj_key)
                    with conn.transaction():
                        repo.delete_obsolete_object(conn, obj_id)

                for task_id, table_name in repo.fetch_pending_repack_tasks(conn, eid):
                    if table_name not in REPACKABLE_TABLES:
                        with conn.transaction():
                            repo.mark_repack_task_failed(conn, task_id, f"disallowed table name {table_name!r}")
                        continue
                    repo.vacuum_table(vac_conn, table_name)
                    with conn.transaction():
                        repo.mark_repack_task_vacuumed(conn, task_id)
                    method = (
                        repack_runner(vac_conn, table_name)
                        if repack_runner is not None
                        else repo.run_default_repack(
                            vac_conn, table_name, full_limit_bytes=VACUUM_FULL_FALLBACK_LIMIT_BYTES
                        )
                    )
                    report.repack_methods[table_name] = method
                    with conn.transaction():
                        if method.startswith("vacuum_only_") and method != "vacuum_only_no_relations":
                            repo.mark_repack_task_failed(
                                conn, task_id, f"physical page rewrite incomplete: {method}"
                            )
                        else:
                            repo.mark_repack_task_done(conn, task_id, method)

                remaining_seg, remaining_snap, remaining_repack, remaining_obs = repo.count_remaining_tasks(conn, eid)
                if remaining_seg == 0 and remaining_snap == 0 and remaining_repack == 0 and remaining_obs == 0:
                    with conn.transaction():
                        repo.set_erasure_physical_state(conn, eid, "completed", completed=True)
                    report.erasures_completed += 1
                else:
                    with conn.transaction():
                        repo.set_erasure_physical_state(conn, eid, "pending")
                    report.erasures_still_pending += 1
            except BaseException:
                try:
                    with conn.transaction():
                        repo.set_erasure_physical_state(conn, eid, "pending")
                except Exception:
                    pass
                raise
    finally:
        if own_vac_conn and vac_conn is not None and not vac_conn.closed:
            vac_conn.close()

    return report
