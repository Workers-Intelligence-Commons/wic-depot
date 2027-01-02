"""Thin CLI controller for wic-depot (zero SQL queries; delegates to depot.services)."""

import argparse
import json
import sys

from depot.domain.errors import DepotError
from depot.domain.keys import DepotKeys
from depot.services.accounts import lookup_account_contacts, lookup_decision_contacts_by_id
from depot.services.admin import initialize_depot, migrate_database, prune_history_partitions
from depot.services.follow_sync import pull_from_upstream
from depot.services.jobs import list_jobs, request_cancel
from depot.services.signatures import verify_decisions
from depot.services.snapshot_freeze import freeze_snapshot
from depot.services.snapshot_sizes import build_sizes_cache
from depot.services.snapshots import create_snapshot, list_snapshots

from .. import telemetry
from ..config import ServiceConfig, build_segment_store
from ..runtime import DepotRuntime, build_follow_transport, open_db_pool, open_db_pool_at
from ..worker import run_worker_forever


def _config() -> ServiceConfig:
    return ServiceConfig.from_env()


def _db_pool(cfg: ServiceConfig):
    return open_db_pool(cfg)


def cmd_init(args) -> int:
    cfg = _config()
    pool = _db_pool(cfg)
    try:
        with pool.connection() as conn:
            result = initialize_depot(
                conn,
                name=args.name,
                maintainer=args.maintainer,
                takedown_contact=args.takedown_contact,
                upstream_url=args.upstream,
                if_not_exists=args.if_not_exists,
            )
    finally:
        pool.close()
    if result is None:
        print("depot already initialized")
    else:
        print(f"initialized depot {args.name!r}")
    return 0


def cmd_maintenance_prune_history(args) -> int:
    cfg = _config()
    pool = _db_pool(cfg)
    try:
        with pool.connection() as conn:
            dropped = prune_history_partitions(
                conn,
                keep_recent_snapshots=args.keep_recent_snapshots,
                min_keep_change_id=args.min_keep_change_id,
            )
    finally:
        pool.close()
    print(json.dumps({"dropped": dropped}))
    return 0


def cmd_migrate(_args) -> int:
    cfg = _config()
    pool = _db_pool(cfg)
    try:
        with pool.connection() as conn:
            applied = migrate_database(conn, keys=DepotKeys(cfg.identity_secret))
    finally:
        pool.close()
    print(json.dumps({"applied": applied}))
    return 0


def cmd_serve(args) -> int:
    from granian import Granian
    from granian.constants import Interfaces

    server = Granian(
        "depot.controllers.http.asgi:create_asgi_app",
        address=args.host,
        port=args.port,
        interface=Interfaces.ASGI,
        factory=True,
        workers=args.workers,
        log_dictconfig={
            "formatters": {
                "generic": {"()": "depot.telemetry.LineFormatter"},
                "access": {"()": "depot.telemetry.LineFormatter"},
            }
        },
    )
    server.serve()
    return 0


def cmd_worker(args) -> int:
    started = telemetry.start("worker")
    cfg = _config()
    rt = DepotRuntime(cfg, store=build_segment_store(cfg))
    try:
        if cfg.auto_migrate:
            with rt.pool.connection() as conn:
                migrate_database(conn, keys=DepotKeys(cfg.identity_secret))
        rt.check_pg_repack(require_cli=True)
        run_worker_forever(rt, poll_seconds=args.poll)
    finally:
        rt.close()
        started.close()
    return 0


def cmd_account_contact(args) -> int:
    cfg = _config()
    pool = _db_pool(cfg)
    try:
        with pool.connection() as conn:
            contacts = lookup_account_contacts(conn, args.account_id, by=args.by, keys=DepotKeys(cfg.identity_secret))
    finally:
        pool.close()
    print(json.dumps({"account_id": int(args.account_id), "contacts": contacts}, indent=2))
    return 0


def cmd_decision_contact(args) -> int:
    cfg = _config()
    pool = _db_pool(cfg)
    try:
        with pool.connection() as conn:
            info = lookup_decision_contacts_by_id(conn, args.decision_id, by=args.by, keys=DepotKeys(cfg.identity_secret))
    finally:
        pool.close()
    print(json.dumps(info, indent=2))
    return 0


def cmd_decisions_verify(args) -> int:
    """Check a copy of a depot with a public key alone: no DEPOT_IDENTITY_SECRET is needed."""
    import os

    dsn = os.environ.get("DEPOT_POSTGRES_DSN")
    if not dsn:
        raise DepotError("DEPOT_POSTGRES_DSN must name the database to check")
    pool = open_db_pool_at(dsn)
    try:
        with pool.connection() as conn:
            report = verify_decisions(conn, args.public_key)
    finally:
        pool.close()
    print(json.dumps(report, indent=2))
    return 1 if report["failed"] else 0


def cmd_jobs_list(args) -> int:
    cfg = _config()
    pool = _db_pool(cfg)
    try:
        with pool.connection() as conn:
            jobs = list_jobs(conn, state=args.state, limit=args.limit)
    finally:
        pool.close()
    for j in jobs:
        print(
            json.dumps(
                {
                    "id": j.id,
                    "kind": j.kind,
                    "state": j.state,
                    "processed_count": j.processed_count,
                    "total_count": j.total_count,
                    "restarts": j.restarts,
                    "error": j.error,
                }
            )
        )
    return 0


def cmd_jobs_cancel(args) -> int:
    cfg = _config()
    pool = _db_pool(cfg)
    try:
        with pool.connection() as conn:
            j = request_cancel(conn, int(args.job_id))
    finally:
        pool.close()
    print(json.dumps({"id": j.id, "state": j.state, "cancel_requested": j.cancel_requested}))
    return 0


def cmd_snapshot_new(args) -> int:
    cfg = _config()
    if args.build_sizes:
        rt = DepotRuntime(cfg, store=build_segment_store(cfg))
        try:
            with rt.pool.connection() as conn:
                snap = create_snapshot(conn, args.by, note=args.note, name=args.name)
                build_sizes_cache(conn, rt.store, snap["id"])
        finally:
            rt.close()
    else:
        pool = _db_pool(cfg)
        try:
            with pool.connection() as conn:
                snap = create_snapshot(conn, args.by, note=args.note, name=args.name)
        finally:
            pool.close()
    print(json.dumps(snap, indent=2))
    return 0


def cmd_snapshot_list(_args) -> int:
    cfg = _config()
    pool = _db_pool(cfg)
    try:
        with pool.connection() as conn:
            snaps = list_snapshots(conn)
    finally:
        pool.close()
    for s in snaps:
        print(json.dumps(s))
    return 0


def cmd_snapshot_freeze(args) -> int:
    cfg = _config()
    rt = DepotRuntime(cfg, store=build_segment_store(cfg))
    try:
        with rt.pool.connection() as conn:
            manifest = freeze_snapshot(conn, rt.store, args.snapshot_id)
    finally:
        rt.close()
    print(json.dumps(manifest, indent=2))
    return 0


def cmd_pull(args) -> int:
    cfg = _config()
    rt = DepotRuntime(cfg, store=build_segment_store(cfg))
    try:
        with rt.pool.connection() as conn:
            result = pull_from_upstream(conn, rt.store, rt.dict_store, build_follow_transport(args.upstream_url))
    finally:
        rt.close()
    print(json.dumps(result, indent=2))
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="depot", description="wic-depot CLI")
    sub = parser.add_subparsers(dest="command", required=True)

    p_init = sub.add_parser("init", help="apply migrations and initialize depot metadata")
    p_init.add_argument("--name", required=True)
    p_init.add_argument("--maintainer", required=True)
    p_init.add_argument("--takedown-contact", required=True)
    p_init.add_argument("--upstream")
    p_init.add_argument("--if-not-exists", action="store_true")
    p_init.set_defaults(func=cmd_init, traced=True)

    p_mig = sub.add_parser("migrate", help="apply pending SQL migrations")
    p_mig.set_defaults(func=cmd_migrate, traced=True)

    p_serve = sub.add_parser("serve", help="serve /v1/, /api/, and web UI via Granian")
    p_serve.add_argument("--host", default="0.0.0.0")
    p_serve.add_argument("--port", type=int, default=8000)
    p_serve.add_argument("--workers", type=int, default=1)
    p_serve.set_defaults(func=cmd_serve)

    p_worker = sub.add_parser("worker", help="run background jobs, erasures, compaction, and maintenance")
    p_worker.add_argument("--poll", type=float, default=0.5)
    p_worker.set_defaults(func=cmd_worker)

    p_acct = sub.add_parser("account", help="CLI-only private account administration")
    acct_sub = p_acct.add_subparsers(dest="action", required=True)
    p_acct_c = acct_sub.add_parser("contact", help="print private verified contacts linked to an account id")
    p_acct_c.add_argument("account_id", type=int)
    p_acct_c.add_argument("--by", type=int, required=True, metavar="ACCOUNT_ID", help="your own account id, recorded as responsible")
    p_acct_c.set_defaults(func=cmd_account_contact)

    p_dec = sub.add_parser("decision", help="CLI-only private decision administration")
    dec_sub = p_dec.add_subparsers(dest="action", required=True)
    p_dec_c = dec_sub.add_parser("contact", help="print private verified contacts behind a decision id")
    p_dec_c.add_argument("decision_id")
    p_dec_c.add_argument("--by", type=int, required=True, metavar="ACCOUNT_ID", help="your own account id, recorded as responsible")
    p_dec_c.set_defaults(func=cmd_decision_contact)

    p_decs = sub.add_parser("decisions", help="check the signatures of the decisions of a depot, or of a copy of one")
    decs_sub = p_decs.add_subparsers(dest="action", required=True)
    p_decs_v = decs_sub.add_parser("verify", help="check every decision against a public key, as /v1/about gives it")
    p_decs_v.add_argument("--public-key", required=True, metavar="HEX")
    p_decs_v.set_defaults(func=cmd_decisions_verify)

    p_jobs = sub.add_parser("jobs", help="inspect or cancel durable background jobs")
    jobs_sub = p_jobs.add_subparsers(dest="action", required=True)
    p_jl = jobs_sub.add_parser("list")
    p_jl.add_argument("--state")
    p_jl.add_argument("--limit", type=int, default=50)
    p_jl.set_defaults(func=cmd_jobs_list)
    p_jc = jobs_sub.add_parser("cancel")
    p_jc.add_argument("job_id", type=int)
    p_jc.set_defaults(func=cmd_jobs_cancel)

    p_snap = sub.add_parser("snapshot", help="create, list, or freeze snapshots")
    snap_sub = p_snap.add_subparsers(dest="action", required=True)
    p_sn = snap_sub.add_parser("new")
    p_sn.add_argument("--note")
    p_sn.add_argument("--name")
    p_sn.add_argument("--build-sizes", action="store_true")
    p_sn.add_argument("--by", type=int, required=True, metavar="ACCOUNT_ID", help="your own account id, recorded as responsible")
    p_sn.set_defaults(func=cmd_snapshot_new, traced=True)
    p_sl = snap_sub.add_parser("list")
    p_sl.set_defaults(func=cmd_snapshot_list)
    p_sf = snap_sub.add_parser("freeze")
    p_sf.add_argument("snapshot_id")
    p_sf.set_defaults(func=cmd_snapshot_freeze, traced=True)

    p_pull = sub.add_parser("pull", help="pull sealed changes from an upstream depot over HTTP")
    p_pull.add_argument("upstream_url")
    p_pull.set_defaults(func=cmd_pull, traced=True)

    p_maint = sub.add_parser("maintenance", help="run administrative maintenance commands")
    maint_sub = p_maint.add_subparsers(dest="action", required=True)
    p_ph = maint_sub.add_parser("prune-history", help="drop old history partitions covered by ready frozen snapshots")
    p_ph.add_argument("--keep-recent-snapshots", type=int, default=2)
    p_ph.add_argument("--min-keep-change-id", type=int)
    p_ph.set_defaults(func=cmd_maintenance_prune_history, traced=True)

    return parser


def _run_traced(args) -> int:
    started = telemetry.start("command")
    try:
        with telemetry.span(" ".join(filter(None, ["depot", args.command, getattr(args, "action", None)]))):
            return int(args.func(args))
    finally:
        started.close()


def entry(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return _run_traced(args) if getattr(args, "traced", False) else int(args.func(args))
    except (DepotError, LookupError, ValueError) as err:
        print(f"error: {err}", file=sys.stderr)
        return 2
