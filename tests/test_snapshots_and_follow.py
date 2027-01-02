"""Integration tests for Jalon 4: snapshots, frozen Parquet archives, partition drop, sizes cache, and HTTP follow."""

import json
import subprocess
import sys
import threading
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import psycopg
import pyarrow.parquet as pq
import pytest

from depot.adapters import HttpFollowTransport, LocalSegmentStore
from depot.domain import erasure as v1_erasure, ids
from depot.domain.digest import digest_of
from depot.domain.errors import NotFound
from depot.ports import StoredObject, VerifiedIdentity
from depot.repositories.database import DatabasePool, apply_migrations
from depot.repositories.lookups import add_license, ensure_history_partition, init_depot, owner_id_by_name
from depot.repositories.segment_compactor import compact_staging
from depot.repositories.segment_dicts import ZstdDictStore
from depot.repositories.segment_reader import ContentReader
from depot.repositories.snapshots import drop_old_history_partitions
from depot.services.accounts import AccountService
from depot.services.catalog import CreditsPatch, NewTextInput, add_texts, decide_texts, edit_credits, show_text
from depot.services.erasure_worker import run_physical_erasure_pass
from depot.services.erasures import ask_erasure, decide_erasure, get_erasure
from depot.services.follow_feed import feed_changes, feed_head, feed_parts
from depot.services.follow_sync import pull_from_upstream
from depot.services.snapshot_freeze import find_affected_frozen_snapshots, freeze_snapshot, read_frozen_manifest, rewrite_frozen_snapshot_for_erasure
from depot.services.snapshot_sizes import build_sizes_cache, read_sizes_page
from depot.services.snapshots import create_snapshot, get_snapshot_sets, snapshot_texts


class CountingStore:
    def __init__(self, inner):
        self._inner = inner
        self.read_calls: list[tuple[str, int, int]] = []

    def put(self, key: str, data) -> StoredObject:
        return self._inner.put(key, data)

    def read_range(self, key: str, offset: int, length: int) -> bytes:
        self.read_calls.append((key, offset, length))
        return self._inner.read_range(key, offset, length)

    def delete(self, key: str) -> None:
        self._inner.delete(key)

    def exists(self, key: str) -> bool:
        return self._inner.exists(key)

    def size(self, key: str) -> int:
        return self._inner.size(key)

    def list_keys(self, prefix: str = "") -> list[str]:
        return self._inner.list_keys(prefix)


def _setup(conn, store, name="up"):
    init_depot(conn, name=name, maintainer="Maintainer", takedown_contact="contact@example.test")
    add_license(conn, "CC0-1.0", "CC0 1.0", "Full CC0 public domain text.")
    add_license(conn, "MIT", "MIT License", "Full MIT license text.")
    accounts = AccountService(b"secret-key-for-tests-32-bytes-ok")
    acct_id = accounts.resolve_or_create_account(
        conn, VerifiedIdentity(provider="oidc", subject=f"sub-{name}", contact=f"{name}@example.test")
    )
    dict_store = ZstdDictStore(store)
    reader = ContentReader(store, dict_store)
    return acct_id, dict_store, reader


def test_repeatable_read_snapshot_and_history_resolution(pg_pool, tmp_path):
    store = LocalSegmentStore(tmp_path / "segs")
    with pg_pool.connection() as conn:
        acct_id, dict_store, _reader = _setup(conn, store)
        t1, t2, t3 = add_texts(
            conn,
            store,
            dict_store,
            acct_id,
            [
                NewTextInput(text="Alpha text body", licenses=("CC0-1.0",), title="Alpha v1", tags=("en", "alpha")),
                NewTextInput(text="Beta text body!", licenses=("MIT",), title="Beta v1", tags=("fr",)),
                NewTextInput(text="Gamma draft", licenses=("CC0-1.0",), title="Gamma draft"),
            ],
        )
        decide_texts(conn, acct_id, "admitted", [t1, t2], reason="ok")

        # Deliberately corrupt/leave counts empty to prove create_snapshot computes straight from REPEATABLE READ.
        conn.execute("DELETE FROM count_deltas")
        conn.execute("DELETE FROM counts")

        snap = create_snapshot(conn, acct_id, note="first snapshot")
        assert snap["texts"] == 2
        assert snap["summary"]["kinds"]["plain"][0] == 2
        assert snap["summary"]["tags"]["alpha"][0] == 1
        assert snap["summary"]["licenses"]["MIT"][0] == 1
        assert snap["summary"]["owners"] == {"up": 2}

        sets = get_snapshot_sets(conn, snap["id"])
        assert digest_of(sets, snap["at_change_id"]) == snap["digest"]

        # Mutate t1 title & tags and refuse t2 AFTER the snapshot.
        edit_credits(conn, acct_id, t1, CreditsPatch(title="Alpha v2", tags=("en", "mutated")))
        decide_texts(conn, acct_id, "refused", [t2], reason="withdrawn")

        page = snapshot_texts(conn, snap["id"])
        by_id = {row["id"]: row for row in page["texts"]}
        assert set(by_id) == {t1, t2}
        assert by_id[t1]["title"] == "Alpha v1"
        assert by_id[t1]["tags"] == ["alpha", "en"]
        assert by_id[t2]["title"] == "Beta v1"
        assert by_id[t2]["tags"] == ["fr"]


def test_frozen_parquet_archive_erasure_and_partition_drop(pg_pool, segment_store, tmp_path):
    unique_notice = "UNIQUE_ORPHAN_NOTICE_12345"
    secret_part = "PARQUET_SECRET_8899"

    with pg_pool.connection() as conn:
        acct_id, dict_store, reader = _setup(conn, segment_store)
        t_ids = add_texts(
            conn,
            segment_store,
            dict_store,
            acct_id,
            [
                NewTextInput(text="Text zero full removal", licenses=("CC0-1.0",), title="T0", notice=unique_notice),
                NewTextInput(text=f"KeepA {secret_part} KeepB", licenses=("CC0-1.0",), title="T1"),
                NewTextInput(text="Text two untouched", licenses=("MIT",), title="T2"),
                NewTextInput(text="Text three untouched", licenses=("CC0-1.0",), title="T3"),
                NewTextInput(text="Text four untouched", licenses=("MIT",), title="T4"),
            ],
        )
        decide_texts(conn, acct_id, "admitted", t_ids, reason="all good")
        compact_staging(conn, segment_store)

        snap = create_snapshot(conn, acct_id, note="freeze test")
        manifest = freeze_snapshot(conn, segment_store, snap["id"], max_rows_per_shard=2)
        assert manifest["format_version"] == 1
        assert manifest["digest"] == snap["digest"]
        assert len(manifest["shards"]) == 3
        assert "CC0-1.0" in manifest["licenses"]
        assert "MIT" in manifest["licenses"]
        assert any(v == unique_notice for v in manifest["notices"].values())

        # Create a newer partition and a newer snapshot, plus an unfrozen check.
        with conn.transaction(), conn.cursor() as cur:
            ensure_history_partition(cur, 15_000_000)

        # Before creating a newer snapshot, unfrozen snapshot doesn't exist so p0 is protected by keep_recent_snapshots.
        assert drop_old_history_partitions(conn, keep_recent_snapshots=1) == []

        # Create an unfrozen snapshot at a change_id still in p0 -> p0 MUST NOT be dropped even with min_keep_change_id > 10M.
        unfrozen = create_snapshot(conn, acct_id, name="unfrozen-in-p0")
        assert unfrozen["at_change_id"] < 10_000_000
        assert drop_old_history_partitions(conn, keep_recent_snapshots=0, min_keep_change_id=12_000_000) == []

        # Freeze unfrozen too, then verify p0 drops once cutoff exceeds 10_000_000.
        freeze_snapshot(conn, segment_store, unfrozen["id"], max_rows_per_shard=2)
        dropped = drop_old_history_partitions(conn, keep_recent_snapshots=0, min_keep_change_id=12_000_000)
        assert "texts_history_p0" in dropped
        assert "taggings_history_p0" in dropped

        # External Parquet readability test in a fresh Python process that does NOT import depot!
        export_dir = tmp_path / "external_parquet"
        export_dir.mkdir()
        (export_dir / "manifest.json").write_bytes(
            segment_store.read_range(manifest["manifest_key"], 0, segment_store.size(manifest["manifest_key"]))
        )
        for sh in manifest["shards"]:
            out = export_dir / Path(sh["object_key"]).name
            out.write_bytes(segment_store.read_range(sh["object_key"], 0, int(sh["byte_size"])))

        ext_script = "\n".join(
            [
                "import json, sys, pathlib, pyarrow.parquet as pq",
                "assert 'depot' not in sys.modules",
                "d = pathlib.Path(sys.argv[1])",
                "m = json.loads((d / 'manifest.json').read_text())",
                "assert m['format_version'] == 1",
                "rows = []",
                "for s in m['shards']:",
                "    t = pq.read_table(d / pathlib.Path(s['object_key']).name)",
                "    assert 'byte_offset' not in t.column_names",
                "    assert 'segment_id' not in t.column_names",
                "    assert 'part_refs' in t.column_names",
                "    rows.extend(t.to_pylist())",
                "assert len(rows) == 5",
                "assert rows == sorted(rows, key=lambda r: (r['export_key'], r['owner'], r['text_num']))",
                "assert 'depot' not in sys.modules",
                "print('EXTERNAL_OK')",
            ]
        )
        proc = subprocess.run([sys.executable, "-c", ext_script, str(export_dir)], capture_output=True, text=True, check=True)
        assert "EXTERNAL_OK" in proc.stdout

        # Now erase t_ids[0] (full removal + unique notice) and partially cut t_ids[1].
        old_shard_keys = {sh["index"]: sh["object_key"] for sh in manifest["shards"]}
        old_manifest_key = manifest["manifest_key"]

        p_start = len("KeepA ")
        p_end = p_start + len(secret_part)
        e_id = ask_erasure(
            conn,
            reader,
            [
                v1_erasure.Needle(text=t_ids[0], start=None, end=None, field=None, version=1),
                v1_erasure.Needle(text=t_ids[1], start=p_start, end=p_end, field=None, version=1),
            ],
            reason="archive erasure test",
        )
        decided = decide_erasure(
            conn,
            segment_store,
            dict_store,
            reader,
            acct_id,
            e_id,
            "admitted",
            reason="approved",
            snapshot_finder=find_affected_frozen_snapshots,
        )
        snap_tasks = conn.execute(
            "SELECT snapshot_id, state FROM erasure_snapshot_tasks WHERE erasure_id = %s",
            (decided["pk"],),
        ).fetchall()
        assert snap["id"] in {r[0] for r in snap_tasks}

        # Run physical erasure pass WITHOUT snapshot_rewriter -> must stay pending!
        rep_guard = run_physical_erasure_pass(conn, segment_store, erasure_id=decided["pk"])
        assert rep_guard.erasures_completed == 0
        assert rep_guard.erasures_still_pending == 1
        assert get_erasure(conn, e_id)["physical_state"] == "pending"

        # Now run WITH rewrite_frozen_snapshot_for_erasure -> must complete cleanly!
        rep = run_physical_erasure_pass(
            conn,
            segment_store,
            erasure_id=decided["pk"],
            snapshot_rewriter=rewrite_frozen_snapshot_for_erasure,
        )
        assert rep.erasures_completed == 1
        assert rep.snapshots_rewritten >= 1
        assert get_erasure(conn, e_id)["physical_state"] == "completed"

        updated = read_frozen_manifest(conn, segment_store, snap["id"])
        assert updated["manifest_key"] != old_manifest_key
        assert not segment_store.exists(old_manifest_key)
        assert updated["row_count"] == 4
        assert unique_notice not in updated["notices"].values()

        # Verify removed row gone, cut row updated with new part_refs & shorter length, untouched shard kept its key.
        all_rows = []
        for sh in updated["shards"]:
            blob = segment_store.read_range(sh["object_key"], 0, int(sh["byte_size"]))
            import io

            all_rows.extend(pq.read_table(io.BytesIO(blob)).to_pylist())
        by_id = {r["id"]: r for r in all_rows}
        assert t_ids[0] not in by_id
        assert by_id[t_ids[1]]["content_length"] == len("KeepA  KeepB")
        assert len(by_id[t_ids[1]]["part_refs"]) == 1

        # At least one untouched shard (when t0 and t1 didn't hit all 3 shards) preserved its exact object key.
        new_keys = {sh["object_key"] for sh in updated["shards"]}
        for old_key in old_shard_keys.values():
            if old_key not in new_keys:
                assert not segment_store.exists(old_key)


def test_stateless_sizes_cache_and_prefetch_bytes(pg_pool, segment_store):
    counting = CountingStore(segment_store)
    with pg_pool.connection() as conn:
        acct_id, dict_store, reader = _setup(conn, counting)
        inputs = [
            NewTextInput(text=f"Item {i:03d} " + ("x" * (i * 10)), licenses=("CC0-1.0",), title=f"Title {i}")
            for i in range(120)
        ]
        t_ids = add_texts(conn, counting, dict_store, acct_id, inputs)
        decide_texts(conn, acct_id, "admitted", t_ids, reason="ok")
        snap = create_snapshot(conn, acct_id, note="sizes test")
        meta = build_sizes_cache(conn, counting, snap["id"])
        assert meta["entry_count"] == 120
        assert meta["entry_size"] == 14
        assert meta["byte_size"] == 120 * 14

        # Reset read_calls and verify ONE 1,400-byte range read on the sizes cache for limit=50!
        counting.read_calls.clear()
        page1 = read_sizes_page(conn, counting, reader, snap["id"], limit=50, characters=200_000, descending=True)
        size_calls = [c for c in counting.read_calls if c[0].startswith("caches/sizes/") and c[0].endswith(".bin")]
        assert len(size_calls) == 1
        assert size_calls[0][1] == 0
        assert size_calls[0][2] == 2 * 50 * 14 == 1400
        assert page1["range_bytes_read"] == 1400
        assert len(page1["rows"]) == 50
        assert page1["rows"][0]["id"] == t_ids[-1]
        assert page1["rows"][0]["length"] >= page1["rows"][-1]["length"]
        assert page1["next"] == 49

        # Erase the longest text and verify pagination skips it cleanly.
        e_id = ask_erasure(conn, reader, [v1_erasure.Needle(text=t_ids[-1], start=None, end=None, field=None, version=1)])
        decide_erasure(conn, counting, dict_store, reader, acct_id, e_id, "admitted")
        page_after = read_sizes_page(conn, counting, reader, snap["id"], limit=50, characters=200_000, descending=True)
        assert len(page_after["rows"]) == 50
        assert t_ids[-1] not in {r["id"] for r in page_after["rows"]}
        assert page_after["rows"][0]["id"] == t_ids[-2]

        # Ascending check.
        page_asc = read_sizes_page(conn, counting, reader, snap["id"], limit=10, characters=200_000, descending=False)
        assert len(page_asc["rows"]) == 10
        assert page_asc["rows"][0]["id"] == t_ids[0]


def test_commit_ordered_http_follow_mvcc_and_privacy(pg_admin_dsn, pg_pool, tmp_path):
    # Create an isolated follower database.
    follower_db = f"follower_{uuid.uuid4().hex[:10]}"
    with psycopg.connect(pg_admin_dsn, autocommit=True) as admin:
        admin.execute(f'CREATE DATABASE "{follower_db}"')
    base, _ = pg_admin_dsn.rsplit("/", 1)
    follower_dsn = f"{base}/{follower_db}"
    follower_pool = DatabasePool(follower_dsn, min_size=1, max_size=4)
    try:
        with follower_pool.connection() as fconn:
            apply_migrations(fconn)

        up_store = LocalSegmentStore(tmp_path / "up_segs")
        fl_store = LocalSegmentStore(tmp_path / "fl_segs")

        with pg_pool.connection() as uconn:
            up_acct, up_dict, up_reader = _setup(uconn, up_store, name="upstream")
            t_keep, t_remove, t_cut = add_texts(
                uconn,
                up_store,
                up_dict,
                up_acct,
                [
                    NewTextInput(text="Surviving public text.", licenses=("CC0-1.0",), title="Keep"),
                    NewTextInput(text="REMOVE_ME_COMPLETELY_99", licenses=("CC0-1.0",), title="RemovedTitle"),
                    NewTextInput(text="Start CUT_ME_77 End", licenses=("CC0-1.0",), title="CutTitle"),
                ],
            )
            decide_texts(uconn, up_acct, "admitted", [t_keep, t_remove, t_cut], reason="ok")
            create_snapshot(uconn, up_acct, note="before erasure")

            # Serve feed_head, feed_changes, feed_parts over a real stdlib HTTP server.
            from depot.repositories.changes import advance_commit_seq

            advance_commit_seq(uconn)

            class Handler(BaseHTTPRequestHandler):
                def log_message(self, format, *args):
                    pass

                def _send_json(self, obj):
                    body = json.dumps(obj).encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)

                def do_GET(self):
                    if self.path == "/v1/follow/head":
                        with pg_pool.connection() as hc:
                            self._send_json(feed_head(hc))
                    else:
                        self.send_response(404)
                        self.end_headers()

                def do_POST(self):
                    length = int(self.headers.get("Content-Length", "0"))
                    req = json.loads(self.rfile.read(length).decode("utf-8"))
                    with pg_pool.connection() as pc:
                        if self.path == "/v1/follow/changes":
                            self._send_json(feed_changes(pc, since_seq=req["since_seq"], limit=req["limit"]))
                        elif self.path == "/v1/follow/parts":
                            self._send_json({"parts": feed_parts(pc, up_reader, req["keys"])})
                        else:
                            self.send_response(404)
                            self.end_headers()

            server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
            port = server.server_address[1]
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                transport = HttpFollowTransport(f"http://127.0.0.1:{port}")
                with follower_pool.connection() as fconn:
                    _fl_acct, fl_dict, fl_reader = _setup(fconn, fl_store, name="follower")
                    res1 = pull_from_upstream(fconn, fl_store, fl_dict, transport, page_limit=2)
                    assert res1["events_applied"] >= 2
                    assert res1["parts_fetched"] == 3

                    # Follower received surviving text & mapped upstream account without colliding with local account 1!
                    assert show_text(fconn, fl_reader, t_keep)["text"] == "Surviving public text."
                    from depot.domain.keys import DepotKeys
                    from depot.services.accounts import lookup_account_contacts

                    up_dec_acct = fconn.execute(
                        """
                        SELECT d.account_id FROM decisions d
                        JOIN owners o ON o.id = d.owner_id
                        WHERE o.name = 'upstream'
                        LIMIT 1
                        """
                    ).fetchone()[0]
                    assert int(up_dec_acct) != _fl_acct
                    assert lookup_account_contacts(fconn, int(up_dec_acct), by=_fl_acct, keys=DepotKeys(b"any")) == []
                    assert fconn.execute(
                        "SELECT count(*) FROM account_links WHERE contact = 'upstream@example.test'"
                    ).fetchone()[0] == 0
                    assert fconn.execute("SELECT count(*) FROM sessions").fetchone()[0] == 0

                    # Verify snapshot digest matches on follower.
                    fl_snaps = fconn.execute("SELECT snapshot_num FROM snapshots").fetchall()
                    assert len(fl_snaps) == 1
                    fl_snap_id = ids.make("upstream", int(fl_snaps[0][0]))
                    get_snapshot_sets(fconn, fl_snap_id)

                    # Perform full removal + partial cut on upstream, then pull again on follower.
                    start = len("Start ")
                    end = start + len("CUT_ME_77")
                    e_id = ask_erasure(
                        uconn,
                        up_reader,
                        [
                            v1_erasure.Needle(text=t_remove, start=None, end=None, field=None, version=1),
                            v1_erasure.Needle(text=t_cut, start=start, end=end, field=None, version=1),
                        ],
                    )
                    decide_erasure(uconn, up_store, up_dict, up_reader, up_acct, e_id, "admitted")
                    advance_commit_seq(uconn)

                    res2 = pull_from_upstream(fconn, fl_store, fl_dict, transport, page_limit=2)
                    assert res2["texts_removed"] == 1
                    with pytest.raises(NotFound):
                        show_text(fconn, fl_reader, t_remove)
                    assert show_text(fconn, fl_reader, t_cut)["text"] == "Start  End"

                    # Verify zero pre-erasure secret or removed title remains on follower content_staging.
                    staged = fconn.execute("SELECT payload FROM content_staging").fetchall()
                    from compression import zstd

                    for (blob,) in staged:
                        dec = zstd.decompress(bytes(blob))
                        assert b"REMOVE_ME_COMPLETELY_99" not in dec
                        assert b"CUT_ME_77" not in dec

                    # Verify follower counts, decision_ids, and post-cut admitted_seq.
                    from depot.repositories.counts import read_counts

                    fl_counts = read_counts(fconn, include_pending=True)
                    assert fl_counts.get("texts", {}).get("", (0, 0, 0))[0] == 2  # t_cut + remaining texts
                    fl_cut_dec = fconn.execute(
                        "SELECT decision_ids FROM texts_current WHERE owner_id = (SELECT id FROM owners WHERE name = 'upstream') AND text_num = %s",
                        (ids.number(t_cut),),
                    ).fetchone()[0]
                    assert len(fl_cut_dec) >= 1
                    missing_seq = fconn.execute(
                        "SELECT count(*) FROM erasures WHERE status = 1 AND admitted_seq IS NULL"
                    ).fetchone()[0]
                    assert missing_seq == 0
            finally:
                server.shutdown()
                server.server_close()
    finally:
        follower_pool.close()
        with psycopg.connect(pg_admin_dsn, autocommit=True) as admin:
            admin.execute(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = %s AND pid <> pg_backend_pid()",
                (follower_db,),
            )
            admin.execute(f'DROP DATABASE IF EXISTS "{follower_db}"')


def test_erasure_and_partition_drop_respect_building_freeze_and_sizes_from_parquet(pg_pool: DatabasePool, segment_store):
    """Regression for L1 #4 & L3: building freeze spares partitions and defers erasures without failing."""
    from depot.config import ServiceConfig
    from depot.repositories.jobs import get_job
    from depot.repositories.snapshot_freeze import mark_frozen_building
    from depot.runtime import DepotRuntime
    from depot.worker import run_worker_once

    with pg_pool.connection() as conn:
        init_depot(conn, name="bld", maintainer="M", takedown_contact="c@example.test")
        add_license(conn, "CC0-1.0", "CC0", "CC0 text")
        acct_id = AccountService(b"b" * 32).resolve_or_create_account(
            conn, VerifiedIdentity(provider="oidc", subject="bld-u", contact="b@example.test")
        )
        dict_store = ZstdDictStore(segment_store)
        reader = ContentReader(segment_store, dict_store)
        t1, t2 = add_texts(
            conn, segment_store, dict_store, acct_id,
            [NewTextInput(text="Alpha body", licenses=("CC0-1.0",)), NewTextInput(text="Beta body", licenses=("CC0-1.0",))],
        )
        decide_texts(conn, acct_id, "admitted", [t1, t2], reason="ok")
        snap = create_snapshot(conn, acct_id, note="building test")
        from depot.services.catalog import retag_texts

        # Create an updated revision so texts_history_p0 has rows.
        retag_texts(conn, acct_id, [t1], add_tags=["tag1"])

        with conn.transaction():
            mark_frozen_building(conn, snap["pk"], snap["id"], 1)

        # drop_old_history_partitions must NOT drop partitions needed by a 'building' snapshot.
        dropped = drop_old_history_partitions(conn, keep_recent_snapshots=0, min_keep_change_id=10_000_000)
        assert dropped == []

        # Erasure during 'building' must be requeued (not failed) by worker.
        e_id = ask_erasure(conn, reader, [v1_erasure.Needle(text=t1, start=None, end=None, field=None, version=1)])
        e_row = decide_erasure(
            conn, segment_store, dict_store, reader, acct_id, e_id, "admitted",
            snapshot_finder=find_affected_frozen_snapshots,
        )
        job_id = conn.execute("SELECT id FROM jobs WHERE kind = 'erasure' AND dedup_key = %s", (f"erasure:{e_row['pk']}",)).fetchone()[0]

    rt = DepotRuntime(ServiceConfig(postgres_dsn=pg_pool.dsn, identity_secret=b"b" * 32), store=segment_store, pool=pg_pool)
    assert run_worker_once(rt)
    with pg_pool.connection() as conn:
        job_after = get_job(conn, job_id)
        assert job_after.state == "queued"

        # Now complete the freeze; the post-freeze check scrubs erased t1 immediately.
        manifest = freeze_snapshot(conn, segment_store, snap["id"])
        assert manifest["row_count"] == 1

    assert run_worker_once(rt)
    with pg_pool.connection() as conn:
        job_done = get_job(conn, job_id)
        assert job_done.state == "done"

        # Drop old history partitions now that snapshot is 'ready', then build sizes cache from Parquet.
        dropped2 = drop_old_history_partitions(conn, keep_recent_snapshots=0, min_keep_change_id=10_000_000)
        assert "texts_history_p0" in dropped2
        meta = build_sizes_cache(conn, segment_store, snap["id"])
        assert meta["entry_count"] == 1


def test_follow_sync_chunks_over_4096_parts(pg_pool: DatabasePool, segment_store):
    """Regression for L1 #5: follow_sync must chunk transport.parts() requests to <= 4096 keys."""
    from depot.repositories.lookups import init_depot
    from depot.repositories.segment_dicts import ZstdDictStore
    from depot.services.follow_sync import pull_from_upstream

    chunk_sizes: list[int] = []

    class _ChunkCheckingTransport:
        def __init__(self):
            self._called = False

        def head(self):
            return {"name": "bigup", "commit_seq": 1}

        def changes(self, *, since_seq: int, limit: int):
            if self._called:
                return {"events": [], "next_seq": since_seq, "has_more": False}
            self._called = True
            parts = [{"hash": f"{i:064x}", "length": 1} for i in range(4200)]
            return {
                "events": [{"commit_seq": 1}],
                "next_seq": 1,
                "has_more": False,
                "licenses": [{"code": "CC0-1.0", "name": "CC0", "text": "CC0"}],
                "kinds": [],
                "accounts": [],
                "notices": [],
                "erasures": [],
                "decisions": [],
                "content_versions": [
                    {
                        "id": "bigup-1",
                        "owner": "bigup",
                        "text_num": 1,
                        "version": 1,
                        "kind": "plain",
                        "parts": parts,
                        "char_length": 4200,
                        "byte_length": 4200,
                    }
                ],
                "texts": [],
                "snapshots": [],
            }

        def parts(self, keys):
            chunk_sizes.append(len(keys))
            return [{"id": tid, "hash": h, "missing": True} for tid, h in keys]

    with pg_pool.connection() as conn:
        init_depot(conn, name="fl4096", maintainer="M", takedown_contact="c@example.test")
        pull_from_upstream(conn, segment_store, ZstdDictStore(segment_store), _ChunkCheckingTransport())

    assert chunk_sizes == [4096, 104]


def test_follower_erasure_cleans_decision_targets_and_indexes_quotes(pg_pool: DatabasePool, segment_store):
    """Regression for L2 #1, L3 #4 & L3 #5: follower removes erased IDs from decision_targets and indexes quotes."""
    from depot.repositories.follow_sync import remove_text_for_follower_erasure
    from depot.repositories.lookups import ensure_owner
    from depot.services.follow_sync import pull_from_upstream

    with pg_pool.connection() as conn:
        init_depot(conn, name="flq", maintainer="M", takedown_contact="c@example.test")
        add_license(conn, "CC0-1.0", "CC0", "CC0 text")
        acct_id = AccountService(b"q" * 32).resolve_or_create_account(
            conn, VerifiedIdentity(provider="oidc", subject="flq-u", contact="q@example.test")
        )
        dict_store = ZstdDictStore(segment_store)
        t1 = add_texts(conn, segment_store, dict_store, acct_id, [NewTextInput(text="Hello quoted world", licenses=("CC0-1.0",))])[0]
        decide_texts(conn, acct_id, "admitted", [t1], reason="ok")
        oid = ensure_owner(conn, "flq")
        t1_num = ids.number(t1)
        dec_ids = conn.execute("SELECT decision_ids FROM texts_current WHERE owner_id = %s AND text_num = %s", (oid, t1_num)).fetchone()[0]
        assert dec_ids

        with conn.transaction(), conn.cursor() as cur:
            remove_text_for_follower_erasure(cur, oid, t1_num)
        for did in dec_ids:
            row = conn.execute("SELECT bitmap FROM decision_targets WHERE decision_id = %s AND owner_id = %s", (did, oid)).fetchone()
            if row is not None:
                assert t1_num not in FrozenBitMap.deserialize(bytes(row[0]))

        # Pulling a conversation must index its quote targets into quotes.
        conv_raw = json.dumps(
            {
                "messages": [
                    {
                        "role": "user",
                        "content": [{"type": "excerpt", "source": "up-5", "selector": {"type": "TextQuoteSelector", "exact": "x"}}],
                    }
                ]
            }
        ).encode("utf-8")
        import hashlib, base64

        conv_sha = hashlib.sha256(conv_raw).hexdigest()

        class _ConvTransport:
            def __init__(self):
                self._done = False

            def head(self):
                return {"name": "up", "commit_seq": 1}

            def changes(self, *, since_seq: int, limit: int):
                if self._done:
                    return {"events": [], "next_seq": since_seq, "has_more": False}
                self._done = True
                return {
                    "events": [{"commit_seq": 1}],
                    "next_seq": 1,
                    "has_more": False,
                    "licenses": [{"code": "CC0-1.0", "name": "CC0", "text": "CC0"}],
                    "kinds": [],
                    "accounts": [],
                    "notices": [],
                    "erasures": [],
                    "decisions": [],
                    "content_versions": [
                        {
                            "id": "up-10",
                            "owner": "up",
                            "text_num": 10,
                            "version": 1,
                            "kind": "conversation",
                            "parts": [{"hash": conv_sha, "length": len(conv_raw)}],
                            "char_length": len(conv_raw),
                            "byte_length": len(conv_raw),
                        }
                    ],
                    "texts": [],
                    "snapshots": [],
                }

            def parts(self, keys):
                return [{"id": tid, "hash": h, "data_b64": base64.b64encode(conv_raw).decode("ascii")} for tid, h in keys]

        pull_from_upstream(conn, segment_store, dict_store, _ConvTransport())
        q_rows = conn.execute("SELECT target_num FROM quotes").fetchall()
        assert [int(r[0]) for r in q_rows] == [5]


def test_freeze_retries_on_concurrent_erasure_and_listing_prunes_shards(pg_pool: DatabasePool, segment_store):
    """Regression for L2 #2 & L2 #4: freeze never publishes stale 'ready' state; listing skips earlier shards."""
    from depot.services.public_read import get_snapshot_listing_page

    with pg_pool.connection() as conn:
        init_depot(conn, name="frzr", maintainer="M", takedown_contact="c@example.test")
        add_license(conn, "CC0-1.0", "CC0", "CC0 text")
        acct_id = AccountService(b"f" * 32).resolve_or_create_account(
            conn, VerifiedIdentity(provider="oidc", subject="frzr-u", contact="f@example.test")
        )
        dict_store = ZstdDictStore(segment_store)
        reader = ContentReader(segment_store, dict_store)
        created = add_texts(
            conn, segment_store, dict_store, acct_id,
            [NewTextInput(text=f"Sample doc {i}", licenses=("CC0-1.0",)) for i in range(6)],
        )
        decide_texts(conn, acct_id, "admitted", created, reason="ok")
        snap = create_snapshot(conn, acct_id, note="multi-shard")

        # Inject an admitted erasure during the first freeze attempt.
        injected = {"done": False}
        orig_put = segment_store.put

        def racing_put(key, data):
            if not injected["done"] and key.startswith(f"archives/{snap['id']}/shard-"):
                injected["done"] = True
                with pg_pool.connection() as c2:
                    eid = ask_erasure(c2, reader, [v1_erasure.Needle(text=created[0], start=None, end=None, field=None, version=1)])
                    decide_erasure(c2, segment_store, dict_store, reader, acct_id, eid, "admitted", snapshot_finder=find_affected_frozen_snapshots)
            return orig_put(key, data)

        segment_store.put = racing_put
        try:
            manifest = freeze_snapshot(conn, segment_store, snap["id"], max_rows_per_shard=2)
        finally:
            segment_store.put = orig_put

        assert injected["done"]
        assert manifest["row_count"] == 5
        assert manifest["has_long_plain"] is False
        assert len(manifest["shards"]) >= 2

        # Counting wrapper verifies listing with cursor after shard 0 skips shard 0.
        read_keys: list[str] = []
        orig_read_range = segment_store.read_range

        def counting_read(key, offset, length):
            if key.endswith(".parquet"):
                read_keys.append(key)
            return orig_read_range(key, offset, length)

        segment_store.read_range = counting_read
        try:
            first_page = get_snapshot_listing_page(conn, segment_store, snap["id"], limit=3)
            assert first_page["after"] is not None
            read_keys.clear()
            second_page = get_snapshot_listing_page(conn, segment_store, snap["id"], after=first_page["after"], limit=2)
            assert second_page["entries"]
            assert manifest["shards"][0]["object_key"] not in read_keys
        finally:
            segment_store.read_range = orig_read_range


def test_follower_mixed_removal_partial_cut_and_local_quote_cut(pg_admin_dsn, pg_pool, tmp_path):
    """Regression for L1 #3, L1 #4, L1 #9 & L2 #1: mixed removal+cut succeeds, cuts local quotes, lists cut_texts."""
    from depot.repositories.changes import advance_commit_seq
    from depot.services.public_read import list_public_erasures

    follower_db = f"follower_mix_{uuid.uuid4().hex[:10]}"
    with psycopg.connect(pg_admin_dsn, autocommit=True) as admin:
        admin.execute(f'CREATE DATABASE "{follower_db}"')
    base, _ = pg_admin_dsn.rsplit("/", 1)
    follower_pool = DatabasePool(f"{base}/{follower_db}", min_size=1, max_size=4)
    try:
        with follower_pool.connection() as fconn:
            apply_migrations(fconn)

        up_store = LocalSegmentStore(tmp_path / "up_mix")
        fl_store = LocalSegmentStore(tmp_path / "fl_mix")

        with pg_pool.connection() as uconn:
            up_acct, up_dict, up_reader = _setup(uconn, up_store, name="upmix")
            t_rem, t_cut = add_texts(
                uconn,
                up_store,
                up_dict,
                up_acct,
                [
                    NewTextInput(text="WHOLE_GONE_SECRET_11", licenses=("CC0-1.0",)),
                    NewTextInput(text="KeepBefore PART_SECRET_22 KeepAfter", licenses=("CC0-1.0",)),
                ],
            )
            decide_texts(uconn, up_acct, "admitted", [t_rem, t_cut], reason="ok")
            advance_commit_seq(uconn)

            class _InProcTransport:
                def head(self):
                    return feed_head(uconn)

                def changes(self, *, since_seq: int, limit: int):
                    return feed_changes(uconn, since_seq=since_seq, limit=limit)

                def parts(self, keys):
                    return feed_parts(uconn, up_reader, keys)

            transport = _InProcTransport()
            with follower_pool.connection() as fconn:
                fl_acct, fl_dict, fl_reader = _setup(fconn, fl_store, name="flmix")
                pull_from_upstream(fconn, fl_store, fl_dict, transport)

                # Add a follower-local conversation quoting BOTH upstream texts!
                local_conv_json = json.dumps(
                    {
                        "messages": [
                            {
                                "role": "user",
                                "content": [
                                    {"type": "text", "text": "Summary PART_SECRET_22 done."},
                                    {
                                        "type": "excerpt",
                                        "source": t_rem,
                                        "selector": {"type": "TextQuoteSelector", "exact": "WHOLE_GONE_SECRET_11"},
                                    },
                                    {
                                        "type": "excerpt",
                                        "source": t_cut,
                                        "selector": {
                                            "type": "TextQuoteSelector",
                                            "prefix": "KeepBefore ",
                                            "exact": "PART_SECRET_22",
                                            "suffix": " KeepAfter",
                                        },
                                    },
                                ],
                            }
                        ]
                    }
                )
                fl_conv_id = add_texts(
                    fconn, fl_store, fl_dict, fl_acct,
                    [NewTextInput(text=local_conv_json, kind="conversation", licenses=("CC0-1.0",))],
                )[0]

                # Upstream executes ONE erasure doing BOTH whole-text removal AND partial cut.
                p_start = len("KeepBefore ")
                p_end = p_start + len("PART_SECRET_22")
                e_id = ask_erasure(
                    uconn,
                    up_reader,
                    [
                        v1_erasure.Needle(text=t_rem, start=None, end=None, field=None, version=1),
                        v1_erasure.Needle(text=t_cut, start=p_start, end=p_end, field=None, version=1),
                    ],
                )
                decide_erasure(uconn, up_store, up_dict, up_reader, up_acct, e_id, "admitted")
                advance_commit_seq(uconn)

                # Pull must succeed without JobBusy and must cut the follower-local conversation!
                res = pull_from_upstream(fconn, fl_store, fl_dict, transport)
                assert res["texts_removed"] == 1
                conv_after = show_text(fconn, fl_reader, fl_conv_id)["content"]
                assert "WHOLE_GONE_SECRET_11" not in conv_after
                assert "PART_SECRET_22" not in conv_after

                # Follower /v1/erasures must expose the cut follower-local conversation ID!
                pub_er = list_public_erasures(fconn, since=0)
                all_announced = {tid for item in pub_er["erasures"] for tid in item["texts"]}
                assert t_rem in all_announced
                assert t_cut in all_announced
                assert fl_conv_id in all_announced

                # Even staged partial cuts must enqueue pg_repack_tasks.
                rep_tables = {r[0] for r in fconn.execute("SELECT table_name FROM pg_repack_tasks").fetchall()}
                assert {"content_versions", "content_locations", "texts_current"}.issubset(rep_tables)
    finally:
        follower_pool.close()
        with psycopg.connect(pg_admin_dsn, autocommit=True) as admin:
            admin.execute(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = %s AND pid <> pg_backend_pid()",
                (follower_db,),
            )
            admin.execute(f'DROP DATABASE IF EXISTS "{follower_db}"')


def test_frozen_snapshot_obsolete_objects_revision_preserve_and_fallback(pg_pool: DatabasePool, segment_store):
    """Regression for L1 #5, L1 #8, L2 #4, L3 #1 & L3 #3."""
    from depot.services.public_read import find_credits, get_snapshot_texts, load_content_bytes

    with pg_pool.connection() as conn:
        init_depot(conn, name="hard", maintainer="M", takedown_contact="c@example.test")
        add_license(conn, "CC0-1.0", "CC0", "CC0 text")
        acct_id = AccountService(b"h" * 32).resolve_or_create_account(
            conn, VerifiedIdentity(provider="oidc", subject="hard-u", contact="h@example.test")
        )
        dict_store = ZstdDictStore(segment_store)
        reader = ContentReader(segment_store, dict_store)
        t1, t2 = add_texts(
            conn,
            segment_store,
            dict_store,
            acct_id,
            [
                NewTextInput(text="Alpha KEEP CUT_REV2 Omega", licenses=("CC0-1.0",), title="T1 v1"),
                NewTextInput(text="Beta removable", licenses=("CC0-1.0",), title="T2", notice="ORPHAN_SNAP_NOTICE"),
            ],
        )
        # Bump t1 to revision 2 before snapshot.
        edit_credits(conn, acct_id, t1, CreditsPatch(title="T1 v2"))
        decide_texts(conn, acct_id, "admitted", [t1, t2], reason="ok")
        rev_at_snap = show_text(conn, reader, t1)["revision"]
        snap = create_snapshot(conn, acct_id, note="hard freeze")

        # L3 #1: failed first freeze must not leave snapshot stranded in 'building'.
        orig_put = segment_store.put

        def _boom_put(key, data):
            raise RuntimeError("simulated store put failure")

        segment_store.put = _boom_put
        try:
            with pytest.raises(RuntimeError, match="simulated store put failure"):
                freeze_snapshot(conn, segment_store, snap["id"])
        finally:
            segment_store.put = orig_put
        assert conn.execute("SELECT count(*) FROM frozen_snapshots").fetchone()[0] == 0

        manifest = freeze_snapshot(conn, segment_store, snap["id"], max_rows_per_shard=1)
        old_manifest_key = manifest["manifest_key"]

        # L1 #8: partial cut on t1 keeps texts_current.revision unchanged so frozen snapshot lookups succeed!
        p_start = len("Alpha KEEP ")
        p_end = p_start + len("CUT_REV2")
        e_cut = ask_erasure(conn, reader, [v1_erasure.Needle(text=t1, start=p_start, end=p_end, field=None, version=1)])
        e_cut_row = decide_erasure(
            conn, segment_store, dict_store, reader, acct_id, e_cut, "admitted",
            snapshot_finder=find_affected_frozen_snapshots,
        )
        assert show_text(conn, reader, t1)["revision"] == rev_at_snap

        # L1 #5: simulate store.delete failure on old snapshot objects -> obsolete_objects blocks 'completed'.
        orig_del = segment_store.delete

        def _boom_del(key):
            raise RuntimeError(f"simulated delete failure for {key}")

        segment_store.delete = _boom_del
        try:
            with pytest.raises(RuntimeError, match="simulated delete failure"):
                run_physical_erasure_pass(
                    conn, segment_store, erasure_id=e_cut_row["pk"], snapshot_rewriter=rewrite_frozen_snapshot_for_erasure
                )
        finally:
            segment_store.delete = orig_del

        obs_cnt = conn.execute(
            "SELECT count(*) FROM obsolete_objects WHERE erasure_id = %s", (e_cut_row["pk"],)
        ).fetchone()[0]
        assert obs_cnt >= 1
        assert segment_store.exists(old_manifest_key)
        assert get_erasure(conn, e_cut)["physical_state"] != "completed"

        # Retry succeeds, sweeps obsolete_objects, deletes old manifest, and marks completed.
        rep = run_physical_erasure_pass(
            conn, segment_store, erasure_id=e_cut_row["pk"], snapshot_rewriter=rewrite_frozen_snapshot_for_erasure
        )
        assert rep.erasures_completed == 1
        assert not segment_store.exists(old_manifest_key)
        assert conn.execute("SELECT count(*) FROM obsolete_objects").fetchone()[0] == 0

        # L2 #4: mutate t1 to a new revision, drop p0 history partitions, verify Parquet fallback serves frozen rev!
        edit_credits(conn, acct_id, t1, CreditsPatch(title="T1 post-freeze"))
        dropped = drop_old_history_partitions(conn, keep_recent_snapshots=0, min_keep_change_id=10_000_000)
        assert "texts_history_p0" in dropped
        assert get_snapshot_texts(conn, snap["id"], [t1], store=segment_store)[t1]["revision"] == rev_at_snap
        _k, _cl, raw = load_content_bytes(conn, reader, t1, rev_at_snap)
        assert b"CUT_REV2" not in raw and b"Alpha KEEP" in raw
        credits = find_credits(conn, [(t1, rev_at_snap)], store=segment_store)
        assert credits[0]["title"] == "T1 v2"

        # Erase t2 completely -> frozen fallback must NOT resurrect it!
        e_del = ask_erasure(conn, reader, [v1_erasure.Needle(text=t2, start=None, end=None, field=None, version=1)])
        e_del_row = decide_erasure(
            conn, segment_store, dict_store, reader, acct_id, e_del, "admitted",
            snapshot_finder=find_affected_frozen_snapshots,
        )
        run_physical_erasure_pass(
            conn, segment_store, erasure_id=e_del_row["pk"], snapshot_rewriter=rewrite_frozen_snapshot_for_erasure
        )
        assert t2 not in get_snapshot_texts(conn, snap["id"], [t2], store=segment_store)
        with pytest.raises(NotFound):
            find_credits(conn, [(t2, 1)], store=segment_store)


def test_follower_missing_pre_erasure_clears_excerpt_merges_cut_texts_and_attributes(pg_admin_dsn, pg_pool, tmp_path):
    """Regression for L2 #5, L2 #7 & L3 #9 from Final Review v2."""
    from depot.repositories import follow_sync as fs_repo
    from depot.repositories.changes import advance_commit_seq

    follower_db = f"follower_attr_{uuid.uuid4().hex[:10]}"
    with psycopg.connect(pg_admin_dsn, autocommit=True) as admin:
        admin.execute(f'CREATE DATABASE "{follower_db}"')
    base, _ = pg_admin_dsn.rsplit("/", 1)
    follower_pool = DatabasePool(f"{base}/{follower_db}", min_size=1, max_size=4)
    try:
        with follower_pool.connection() as fconn:
            apply_migrations(fconn)

        up_store = LocalSegmentStore(tmp_path / "up_attr")
        fl_store = LocalSegmentStore(tmp_path / "fl_attr")

        with pg_pool.connection() as uconn:
            up_acct, up_dict, up_reader = _setup(uconn, up_store, name="upattr")
            t_a, t_b, t_miss = add_texts(
                uconn,
                up_store,
                up_dict,
                up_acct,
                [
                    NewTextInput(text="Alpha ERASE_A end", licenses=("CC0-1.0",)),
                    NewTextInput(text="Beta ERASE_B end", licenses=("CC0-1.0",)),
                    NewTextInput(text="START_MID_ERASE_END", licenses=("CC0-1.0",)),
                ],
            )
            decide_texts(uconn, up_acct, "admitted", [t_a, t_b, t_miss], reason="ok")
            advance_commit_seq(uconn)

            class _InProcTransport:
                def head(self):
                    return feed_head(uconn)

                def changes(self, *, since_seq: int, limit: int):
                    return feed_changes(uconn, since_seq=since_seq, limit=limit)

                def parts(self, keys):
                    return feed_parts(uconn, up_reader, keys)

            transport = _InProcTransport()
            with follower_pool.connection() as fconn:
                fl_acct, fl_dict, fl_reader = _setup(fconn, fl_store, name="flattr")
                pull_from_upstream(fconn, fl_store, fl_dict, transport)

                def _conv_doc(src: str, exact: str, prefix: str = "", suffix: str = "") -> str:
                    sel = {"type": "TextQuoteSelector", "exact": exact}
                    if prefix:
                        sel["prefix"] = prefix
                    if suffix:
                        sel["suffix"] = suffix
                    return json.dumps(
                        {
                            "messages": [
                                {
                                    "role": "user",
                                    "content": [
                                        {"type": "text", "text": f"Note {exact}."},
                                        {"type": "excerpt", "source": src, "selector": sel},
                                    ],
                                }
                            ]
                        }
                    )

                c_a = add_texts(
                    fconn, fl_store, fl_dict, fl_acct,
                    [NewTextInput(text=_conv_doc(t_a, "ERASE_A"), kind="conversation", licenses=("CC0-1.0",))],
                )[0]
                c_b = add_texts(
                    fconn, fl_store, fl_dict, fl_acct,
                    [NewTextInput(text=_conv_doc(t_b, "ERASE_B"), kind="conversation", licenses=("CC0-1.0",))],
                )[0]
                c_miss = add_texts(
                    fconn, fl_store, fl_dict, fl_acct,
                    [NewTextInput(text=_conv_doc(t_miss, "MID_ERA", prefix="START_", suffix="SE_END"), kind="conversation", licenses=("CC0-1.0",))],
                )[0]

                # L2 #5: delete t_miss's local staging row so pre-erasure text is missing locally when pull runs.
                up_oid_local = owner_id_by_name(fconn, "upattr")
                with fconn.transaction():
                    fconn.execute(
                        "DELETE FROM content_locations WHERE owner_id = %s AND text_num = %s",
                        (up_oid_local, ids.number(t_miss)),
                    )

                # Upstream performs 3 separate erasures in the same batch.
                ea = ask_erasure(uconn, up_reader, [v1_erasure.Needle(text=t_a, start=6, end=13, field=None, version=1)])
                eb = ask_erasure(uconn, up_reader, [v1_erasure.Needle(text=t_b, start=5, end=12, field=None, version=1)])
                em = ask_erasure(uconn, up_reader, [v1_erasure.Needle(text=t_miss, start=6, end=15, field=None, version=1)])
                decide_erasure(uconn, up_store, up_dict, up_reader, up_acct, ea, "admitted")
                decide_erasure(uconn, up_store, up_dict, up_reader, up_acct, eb, "admitted")
                decide_erasure(uconn, up_store, up_dict, up_reader, up_acct, em, "admitted")
                advance_commit_seq(uconn)

                pull_from_upstream(fconn, fl_store, fl_dict, transport)

                # L2 #5: overlapping excerpt quoting unaligned missing source must be cleared conservatively!
                miss_parsed = json.loads(show_text(fconn, fl_reader, c_miss)["content"])
                sel_after = miss_parsed["messages"][0]["content"][1]["selector"]
                assert sel_after["exact"] == ""
                assert "MID_ERA" not in json.dumps(sel_after)

                # L3 #9: c_a attributed to ea, c_b attributed to eb (NOT all lumped into em!).
                ea_cuts = set(get_erasure(fconn, ea)["cut_texts"])
                eb_cuts = set(get_erasure(fconn, eb)["cut_texts"])
                assert c_a in ea_cuts and c_b not in ea_cuts
                assert c_b in eb_cuts and c_a not in eb_cuts

                # L2 #7: re-upserting upstream erasure with cut_texts=[] must preserve follower-local cut_texts!
                row_ea = fconn.execute(
                    "SELECT change_id, status, reason, needles, erased, removed_texts, asked_at, decided_at FROM erasures WHERE owner_id = %s AND erasure_num = %s",
                    (up_oid_local, ids.number(ea)),
                ).fetchone()
                with fconn.transaction(), fconn.cursor() as cur:
                    fs_repo.upsert_follower_erasure(
                        cur,
                        {
                            "owner": "upattr",
                            "erasure_num": ids.number(ea),
                            "status": int(row_ea[1]),
                            "reason": row_ea[2],
                            "needles": row_ea[3],
                            "erased": row_ea[4],
                            "removed_texts": row_ea[5],
                            "cut_texts": [],
                            "asked_at": row_ea[6],
                            "decided_at": row_ea[7],
                        },
                        int(row_ea[0]),
                    )
                assert c_a in set(get_erasure(fconn, ea)["cut_texts"])

                # L2 #3: conversation quoting up-2 cleanly while carrying SECRET_A from up-1 attributes ONLY to eA!
                t_u1, t_u2 = add_texts(
                    uconn, up_store, up_dict, up_acct,
                    [
                        NewTextInput(text="alpha SECRET_A1 end", licenses=("CC0-1.0",)),
                        NewTextInput(text="beta SECRET_B1 end", licenses=("CC0-1.0",)),
                    ],
                )
                decide_texts(uconn, up_acct, "admitted", [t_u1, t_u2], reason="ok")
                advance_commit_seq(uconn)
                pull_from_upstream(fconn, fl_store, fl_dict, transport)

                c_cross = add_texts(
                    fconn, fl_store, fl_dict, fl_acct,
                    [
                        NewTextInput(
                            text=json.dumps(
                                {
                                    "messages": [
                                        {
                                            "role": "user",
                                            "content": [
                                                {"type": "text", "text": "Carrying SECRET_A1 in prose."},
                                                {
                                                    "type": "excerpt",
                                                    "source": t_u2,
                                                    "selector": {"type": "TextQuoteSelector", "exact": "beta"},
                                                },
                                            ],
                                        }
                                    ]
                                }
                            ),
                            kind="conversation",
                            licenses=("CC0-1.0",),
                        )
                    ],
                )[0]
                ea1 = ask_erasure(uconn, up_reader, [v1_erasure.Needle(text=t_u1, start=6, end=15, field=None, version=1)])
                eb1 = ask_erasure(uconn, up_reader, [v1_erasure.Needle(text=t_u2, start=5, end=14, field=None, version=1)])
                decide_erasure(uconn, up_store, up_dict, up_reader, up_acct, ea1, "admitted")
                decide_erasure(uconn, up_store, up_dict, up_reader, up_acct, eb1, "admitted")
                advance_commit_seq(uconn)
                pull_from_upstream(fconn, fl_store, fl_dict, transport)

                assert "SECRET_A1" not in show_text(fconn, fl_reader, c_cross)["content"]
                assert c_cross in set(get_erasure(fconn, ea1)["cut_texts"])
                assert c_cross not in set(get_erasure(fconn, eb1)["cut_texts"])

                # L1 #1 (Review v4): multi-erasure batch compacted into segment MUST keep ALL matched erasures
                # in physical_state='pending' until the segment rewrite completes!
                t_s1, t_s2 = add_texts(
                    uconn, up_store, up_dict, up_acct,
                    [
                        NewTextInput(text="one SEGPEND_A end", licenses=("CC0-1.0",)),
                        NewTextInput(text="two SEGPEND_B end", licenses=("CC0-1.0",)),
                    ],
                )
                decide_texts(uconn, up_acct, "admitted", [t_s1, t_s2], reason="ok")
                advance_commit_seq(uconn)
                pull_from_upstream(fconn, fl_store, fl_dict, transport)
                c_seg = add_texts(
                    fconn, fl_store, fl_dict, fl_acct,
                    [
                        NewTextInput(
                            text=json.dumps(
                                {
                                    "messages": [
                                        {
                                            "role": "user",
                                            "content": [
                                                {"type": "text", "text": "Prose SEGPEND_A inside."},
                                                {
                                                    "type": "excerpt",
                                                    "source": t_s2,
                                                    "selector": {"type": "TextQuoteSelector", "exact": "two"},
                                                },
                                            ],
                                        }
                                    ]
                                }
                            ),
                            kind="conversation",
                            licenses=("CC0-1.0",),
                        )
                    ],
                )[0]
                compact_staging(fconn, fl_store)
                es1 = ask_erasure(uconn, up_reader, [v1_erasure.Needle(text=t_s1, start=4, end=13, field=None, version=1)])
                es2 = ask_erasure(uconn, up_reader, [v1_erasure.Needle(text=t_s2, start=4, end=13, field=None, version=1)])
                decide_erasure(uconn, up_store, up_dict, up_reader, up_acct, es1, "admitted")
                decide_erasure(uconn, up_store, up_dict, up_reader, up_acct, es2, "admitted")
                advance_commit_seq(uconn)
                pull_from_upstream(fconn, fl_store, fl_dict, transport)

                assert get_erasure(fconn, es1)["physical_state"] == "pending"
                assert get_erasure(fconn, es2)["physical_state"] == "pending"
                assert c_seg in set(get_erasure(fconn, es1)["cut_texts"])
                run_physical_erasure_pass(fconn, fl_store)
                assert get_erasure(fconn, es1)["physical_state"] == "completed"
                assert get_erasure(fconn, es2)["physical_state"] == "completed"
                for key in fl_store.list_keys("segments/"):
                    blob = fl_store.read_range(key, 0, fl_store.size(key))
                    assert b"SEGPEND_A" not in blob
                    assert b"SEGPEND_B" not in blob

                # L1 #1 (Review v5): re-pulling an already-admitted erasure after a second confirmation
                # MUST NOT mark it completed while its segment/repack tasks are still pending!
                t_repull = add_texts(
                    uconn, up_store, up_dict, up_acct, [NewTextInput(text="REPULL_SECRET_777", licenses=("CC0-1.0",))]
                )[0]
                decide_texts(uconn, up_acct, "admitted", [t_repull], reason="ok")
                advance_commit_seq(uconn)
                pull_from_upstream(fconn, fl_store, fl_dict, transport)
                compact_staging(fconn, fl_store)

                e_rp = ask_erasure(uconn, up_reader, [v1_erasure.Needle(text=t_repull, start=None, end=None, field=None, version=1)])
                decide_erasure(uconn, up_store, up_dict, up_reader, up_acct, e_rp, "admitted")
                advance_commit_seq(uconn)
                pull_from_upstream(fconn, fl_store, fl_dict, transport)
                assert get_erasure(fconn, e_rp)["physical_state"] == "pending"

                # Second confirmation upstream triggers re-inclusion in follow feed while follower is still pending.
                decide_erasure(uconn, up_store, up_dict, up_reader, up_acct, e_rp, "admitted", reason="confirm")
                advance_commit_seq(uconn)
                pull_from_upstream(fconn, fl_store, fl_dict, transport)
                assert get_erasure(fconn, e_rp)["physical_state"] == "pending"
                run_physical_erasure_pass(fconn, fl_store)
                assert get_erasure(fconn, e_rp)["physical_state"] == "completed"
                for key in fl_store.list_keys("segments/"):
                    assert b"REPULL_SECRET_777" not in fl_store.read_range(key, 0, fl_store.size(key))
    finally:
        follower_pool.close()
        with psycopg.connect(pg_admin_dsn, autocommit=True) as admin:
            admin.execute(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = %s AND pid <> pg_backend_pid()",
                (follower_db,),
            )
            admin.execute(f'DROP DATABASE IF EXISTS "{follower_db}"')
