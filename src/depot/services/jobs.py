"""Chunked mass-update service with upfront validation, resume cursor, and partial cancellation (zero SQL)."""

import math
from collections.abc import Sequence
from dataclasses import dataclass

import psycopg
from pyroaring import BitMap

from ..domain import ids, licenses, policy
from ..domain.errors import NotFound, Refused
from ..domain.lines import WARNING
from ..domain.policy import combine_status
from ..domain.status import ADMITTED, RESERVED, UNDER_REVIEW, status_to_int, status_to_str
from ..repositories import catalog as catalog_repo
from ..repositories import jobs as repo
from ..repositories.changes import record_change
from ..repositories.counts import CountDelta, record_deltas
from ..repositories.jobs import DEFAULT_LEASE_SECONDS, JobBusy, JobRecord, get_job, list_jobs, request_cancel
from ..repositories.lookups import ensure_score_name, ensure_tag, get_about, owner_id_by_name, owner_names
from ..telemetry import log

from .snapshots import get_snapshot

DEFAULT_SLICE_SIZE = 500


@dataclass(frozen=True)
class MassUpdateResult:
    job: JobRecord
    decision_id_str: str | None
    slices_run: int
    processed_this_run: int


def enqueue_mass_update(
    conn: psycopg.Connection,
    *,
    account_id: int,
    action: str,
    params: dict,
    text_ids: Sequence[str],
    dedup_key: str | None = None,
) -> JobRecord:
    """Resolve owner IDs in one query and enqueue a durable mass-update job."""
    owner_id_by_name_map = {name: oid for oid, name in owner_names(conn).items()}
    targets: dict[int, list[int]] = {}
    for tid in text_ids:
        num = ids.number(tid)
        if num is None:
            raise Refused(f"invalid text id {tid!r}")
        owner_name = ids.owner(tid)
        oid = owner_id_by_name_map.get(owner_name)
        if oid is None:
            raise NotFound(f"owner {owner_name!r} not found for {tid!r}")
        targets.setdefault(oid, []).append(num)
    job_id = repo.enqueue_job(
        conn,
        kind="mass_update",
        spec={"action": action, "params": params},
        priority=10,
        dedup_key=dedup_key,
        account_id=account_id,
        targets=targets,
    )
    return get_job(conn, job_id)


def enqueue_snapshot_freeze(
    conn: psycopg.Connection,
    *,
    snapshot_id: str,
    account_id: int | None = None,
) -> JobRecord:
    """Validate snapshot existence and enqueue a background Parquet freeze job."""
    get_snapshot(conn, snapshot_id)
    job_id = repo.enqueue_job(
        conn,
        kind="snapshot_freeze",
        spec={"snapshot_id": snapshot_id},
        priority=5,
        dedup_key=f"snapshot_freeze:{snapshot_id}",
        account_id=account_id,
    )
    return get_job(conn, job_id)


def enqueue_snapshot_sizes(
    conn: psycopg.Connection,
    *,
    snapshot_id: str,
    account_id: int | None = None,
) -> JobRecord:
    """Validate snapshot existence and enqueue a background sizes-cache build job."""
    get_snapshot(conn, snapshot_id)
    job_id = repo.enqueue_job(
        conn,
        kind="snapshot_sizes",
        spec={"snapshot_id": snapshot_id},
        priority=5,
        dedup_key=f"snapshot_sizes:{snapshot_id}",
        account_id=account_id,
    )
    return get_job(conn, job_id)


def _next_slice(
    targets: list[tuple[int, BitMap]],
    cursor_owner: int | None,
    cursor_num: int | None,
    slice_size: int,
) -> list[tuple[int, int]]:
    picked: list[tuple[int, int]] = []
    for owner_id, bm in targets:
        if cursor_owner is not None and owner_id < cursor_owner:
            continue
        start_num = None
        if cursor_owner is not None and owner_id == cursor_owner and cursor_num is not None:
            start_num = cursor_num + 1
        for num in bm:
            if start_num is not None and num < start_num:
                continue
            picked.append((owner_id, int(num)))
            if len(picked) >= slice_size:
                return picked
    return picked


def _validate_upfront(
    conn: psycopg.Connection,
    action: str,
    params: dict,
    targets: list[tuple[int, BitMap]],
) -> dict:
    if not targets:
        raise Refused("mass update job has no targets")

    if action == "decide":
        status_str = params.get("status")
        new_code = status_to_int(status_str)
        reason = params.get("reason")
        if reason is not None and policy.starts_over(reason):
            raise Refused("reason must not begin with a reserved depot prefix")
        stored_reason = (
            policy.review_again(reason) if new_code == UNDER_REVIEW else (None if reason is None else str(reason).strip())
        )
        if new_code in (ADMITTED, RESERVED):  # both go into snapshots, which are published
            lic_code_by_id = catalog_repo.fetch_license_code_map(conn)
            o_names = owner_names(conn)
            for owner_id, bm in targets:
                nums = [int(n) for n in bm]
                for offset in range(0, len(nums), 5000):
                    chunk = nums[offset : offset + 5000]
                    for t_num, lic_ids in repo.fetch_texts_licenses_chunk(conn, owner_id, chunk):
                        codes = [lic_code_by_id[int(lid)] for lid in lic_ids]
                        if not licenses.any_allowed(codes):
                            tid = ids.make(o_names[owner_id], int(t_num))
                            raise Refused(f"cannot decide {status_str} for {tid}: no allowed license among {codes}")
        return {"status_code": new_code, "reason": stored_reason}

    if action == "relicense":
        raw_licenses = params.get("licenses") or []
        if not raw_licenses:
            raise Refused("relicense requires at least one license")
        codes = sorted(dict.fromkeys(str(c).strip() for c in raw_licenses if str(c).strip()))
        found = catalog_repo.fetch_license_id_map_by_codes(conn, codes)
        missing = [c for c in codes if c not in found]
        if missing:
            raise Refused(f"unknown license(s): {', '.join(missing)}")
        return {"codes": codes, "license_ids": sorted(found[c] for c in codes)}

    if action == "retag":
        add_clean = sorted({str(t).strip() for t in (params.get("add_tags") or []) if str(t).strip()})
        rem_clean = sorted({str(t).strip() for t in (params.get("remove_tags") or []) if str(t).strip()})
        overlap = set(add_clean) & set(rem_clean)
        if overlap:
            raise Refused(f"cannot add and remove the same tag(s): {', '.join(sorted(overlap))}")
        if not add_clean and not rem_clean:
            raise Refused("retag requires at least one tag to add or remove")
        return {"add_tags": add_clean, "remove_tags": rem_clean}

    if action == "score":
        scores = params.get("scores") or {}
        if not isinstance(scores, dict) or not scores:
            raise Refused("score update requires a non-empty scores mapping")
        cleaned: dict[str, float | None] = {}
        for name, val in scores.items():
            clean_name = str(name).strip()
            if not clean_name:
                raise Refused("score name must be non-empty")
            if val is None:
                cleaned[clean_name] = None
            elif isinstance(val, bool) or not math.isfinite(float(val)):
                raise Refused(f"score {clean_name!r} must be a finite number")
            else:
                cleaned[clean_name] = float(val)
        return {"scores": cleaned}

    raise Refused(f"unsupported mass update action {action!r}")


def _ensure_decision(
    cur: psycopg.Cursor,
    job: JobRecord,
    *,
    owner_name: str,
    account_id: int,
    action: str,
    validated: dict,
    change_id: int,
) -> tuple[int, str]:
    if job.decision_id is not None:
        d_owner_name, d_num = repo.fetch_decision_owner_and_num(cur, job.decision_id)
        return job.decision_id, ids.make(d_owner_name, d_num)

    owner_id = owner_id_by_name(cur, owner_name)
    if action == "decide":
        dec_status = validated["status_code"]
        reason = validated["reason"]
    elif action == "relicense":
        dec_status = UNDER_REVIEW
        reason = policy.license_change(["multiple"], validated["codes"])
    elif action == "retag":
        dec_status = UNDER_REVIEW
        reason = policy.tags_change(validated["add_tags"], validated["remove_tags"])
    else:
        dec_status = UNDER_REVIEW
        set_names = sorted(k for k, v in validated["scores"].items() if v is not None)
        rem_names = sorted(k for k, v in validated["scores"].items() if v is None)
        reason = policy.scores_change(set_names, rem_names)

    dec_id, dec_num = catalog_repo.insert_decision_row(
        cur,
        owner_id=owner_id,
        change_id=change_id,
        account_id=account_id,
        status_code=dec_status,
        reason=reason,
    )
    repo.set_job_decision_id(cur, job.id, dec_id)
    return dec_id, ids.make(owner_name, dec_num)


def _apply_slice(
    cur: psycopg.Cursor,
    *,
    action: str,
    validated: dict,
    decision_id: int,
    decision_id_str: str,
    change_id: int,
    slice_pairs: list[tuple[int, int]],
) -> int:
    rows = catalog_repo.fetch_current_rows_by_pairs(cur, slice_pairs)
    if not rows:
        return 0

    deltas: list[CountDelta] = []
    by_owner: dict[int, list[int]] = {}
    affected = 0

    if action == "decide":
        new_code = validated["status_code"]
        stored_reason = validated["reason"]
        catalog_repo.archive_rows(cur, rows)
        updates = []
        for r in rows:
            t_owner, t_num, rev, old_status = int(r[0]), int(r[1]), int(r[2]), int(r[4])
            char_len, byte_len = int(r[7]), int(r[8])
            resulting = combine_status(old_status, new_code, stored_reason)
            dec_ids = list(r[15])
            if decision_id not in dec_ids:
                dec_ids.append(decision_id)
            updates.append((rev + 1, change_id, resulting, dec_ids, t_owner, t_num))
            by_owner.setdefault(t_owner, []).append(t_num)
            if resulting != old_status:
                deltas.append(CountDelta("status", status_to_str(old_status), -1, -char_len, -byte_len))
                deltas.append(CountDelta("status", status_to_str(resulting), 1, char_len, byte_len))
        catalog_repo.update_texts_decisions(cur, updates)
        affected = len(updates)

    elif action == "relicense":
        new_lic_ids = validated["license_ids"]
        new_codes = validated["codes"]
        lic_code_by_id = catalog_repo.fetch_license_code_map(cur)
        changed = [r for r in rows if sorted(r[9]) != new_lic_ids]
        if changed:
            catalog_repo.archive_rows(cur, changed)
            updates = []
            for r in changed:
                t_owner, t_num, rev, old_status = int(r[0]), int(r[1]), int(r[2]), int(r[4])
                char_len, byte_len = int(r[7]), int(r[8])
                old_lic_ids = list(r[9])
                updates.append((rev + 1, change_id, UNDER_REVIEW, new_lic_ids, decision_id, t_owner, t_num))
                by_owner.setdefault(t_owner, []).append(t_num)
                deltas.append(CountDelta("status", status_to_str(old_status), -1, -char_len, -byte_len))
                deltas.append(CountDelta("status", status_to_str(UNDER_REVIEW), 1, char_len, byte_len))
                for lid in old_lic_ids:
                    deltas.append(CountDelta("license", lic_code_by_id[int(lid)], -1, -char_len, -byte_len))
                for code in new_codes:
                    deltas.append(CountDelta("license", code, 1, char_len, byte_len))
            catalog_repo.update_texts_licenses(cur, updates)
            affected = len(updates)

    elif action == "retag":
        add_ids = {ensure_tag(cur, t) for t in validated["add_tags"]}
        rem_ids = catalog_repo.fetch_tag_ids_by_names(cur, validated["remove_tags"])
        updates = []
        for r in rows:
            t_owner, t_num = int(r[0]), int(r[1])
            char_len, byte_len = int(r[7]), int(r[8])
            old_set = set(r[14])
            new_set = (old_set | add_ids) - rem_ids
            if new_set == old_set:
                continue
            catalog_repo.apply_tag_diff(cur, t_owner, t_num, old_set, new_set, change_id, char_len, byte_len, deltas)
            updates.append((sorted(new_set), decision_id, t_owner, t_num))
            by_owner.setdefault(t_owner, []).append(t_num)
        if updates:
            catalog_repo.update_texts_tags(cur, updates)
            affected = len(updates)

    elif action == "score":
        score_map: dict[str, float | None] = validated["scores"]
        score_ids = {name: ensure_score_name(cur, name) for name in score_map}
        updates = []
        for r in rows:
            t_owner, t_num, content_ver = int(r[0]), int(r[1]), int(r[6])
            by_owner.setdefault(t_owner, []).append(t_num)
            for name, val in score_map.items():
                sid = score_ids[name]
                if val is None:
                    if catalog_repo.delete_text_score(cur, sid, t_owner, t_num):
                        deltas.append(CountDelta("score", name, -1, 0, 0))
                else:
                    if catalog_repo.upsert_text_score(cur, sid, t_owner, t_num, val, content_ver):
                        deltas.append(CountDelta("score", name, 1, 0, 0))
            updates.append((decision_id, t_owner, t_num))
        catalog_repo.append_texts_decision_id(cur, updates)
        affected = len(updates)

    if affected:
        repo.merge_decision_targets(cur, decision_id, by_owner)
        deltas.append(CountDelta("decision", decision_id_str, affected, 0, 0))
    record_deltas(cur, deltas)
    return affected


def run_mass_update_job(
    conn: psycopg.Connection,
    job_id: int,
    worker_id: str,
    *,
    slice_size: int = DEFAULT_SLICE_SIZE,
    max_slices: int | None = None,
    lease_seconds: int = DEFAULT_LEASE_SECONDS,
) -> MassUpdateResult:
    """Execute or resume a claimed mass_update job slice by slice."""
    if slice_size <= 0:
        raise ValueError("slice_size must be positive")

    job = get_job(conn, job_id)
    action = job.spec.get("action")
    params = job.spec.get("params") or {}
    targets = repo.load_job_targets(conn, job_id)

    try:
        validated = _validate_upfront(conn, action, params, targets)
    except Exception as err:
        log("mass update refused", {"depot.job.id": job_id}, level=WARNING, error=err)
        failed = repo.fail_job(conn, job_id, str(err))
        return MassUpdateResult(job=failed, decision_id_str=None, slices_run=0, processed_this_run=0)

    if job.account_id is None:
        failed = repo.fail_job(conn, job_id, "mass_update job requires account_id")
        return MassUpdateResult(job=failed, decision_id_str=None, slices_run=0, processed_this_run=0)

    about = get_about(conn)
    owner_name = about["name"]
    decision_id_str: str | None = None
    slices_run = 0
    processed_this_run = 0

    while True:
        job = get_job(conn, job_id)
        if job.cancel_requested:
            terminal = "partial" if job.processed_count > 0 else "cancelled"
            finished = repo.finish_job(conn, job_id, state=terminal)
            return MassUpdateResult(
                job=finished,
                decision_id_str=decision_id_str,
                slices_run=slices_run,
                processed_this_run=processed_this_run,
            )

        if max_slices is not None and slices_run >= max_slices:
            return MassUpdateResult(
                job=job,
                decision_id_str=decision_id_str,
                slices_run=slices_run,
                processed_this_run=processed_this_run,
            )

        slice_pairs = _next_slice(targets, job.cursor_owner_id, job.cursor_text_num, slice_size)
        if not slice_pairs:
            finished = repo.finish_job(conn, job_id, state="done")
            return MassUpdateResult(
                job=finished,
                decision_id_str=decision_id_str,
                slices_run=slices_run,
                processed_this_run=processed_this_run,
            )

        with conn.transaction(), conn.cursor() as cur:
            if repo.is_job_cancel_requested_for_update(cur, job_id):
                continue_cancel = True
            else:
                continue_cancel = False
                change_id = record_change(cur, f"mass_{action}")
                dec_id, decision_id_str = _ensure_decision(
                    cur,
                    job,
                    owner_name=owner_name,
                    account_id=job.account_id,
                    action=action,
                    validated=validated,
                    change_id=change_id,
                )
                affected = _apply_slice(
                    cur,
                    action=action,
                    validated=validated,
                    decision_id=dec_id,
                    decision_id_str=decision_id_str,
                    change_id=change_id,
                    slice_pairs=slice_pairs,
                )
                last_owner, last_num = slice_pairs[-1]
                repo.advance_job_progress(cur, job_id, last_owner, last_num, len(slice_pairs))
                processed_this_run += affected

        if continue_cancel:
            current = get_job(conn, job_id)
            terminal = "partial" if current.processed_count > 0 else "cancelled"
            finished = repo.finish_job(conn, job_id, state=terminal)
            return MassUpdateResult(
                job=finished,
                decision_id_str=decision_id_str,
                slices_run=slices_run,
                processed_this_run=processed_this_run,
            )

        slices_run += 1
        repo.renew_lease(conn, job_id, worker_id, lease_seconds=lease_seconds)


__all__ = [
    "DEFAULT_LEASE_SECONDS",
    "DEFAULT_SLICE_SIZE",
    "JobBusy",
    "JobRecord",
    "MassUpdateResult",
    "enqueue_mass_update",
    "get_job",
    "list_jobs",
    "request_cancel",
    "run_mass_update_job",
]
