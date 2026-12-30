"""Integration tests for Jalon 3: durable job queue, mass updates, and complete physical erasures."""

import json
import threading
import time
from compression import zstd
from datetime import datetime, timedelta, timezone

import pytest
from pyroaring import BitMap

from depot.domain import erasure as v1_erasure, ids
from depot.domain.errors import NotFound, Refused
from depot.ports import VerifiedIdentity
from depot.repositories.counts import flush_count_deltas, read_counts
from depot.repositories.jobs import JobBusy, claim_next_job, enqueue_job, finish_job, get_job, recover_expired_leases, request_cancel
from depot.repositories.lookups import add_license, init_depot, owner_id_by_name
from depot.repositories.segment_compactor import compact_staging
from depot.repositories.segment_dicts import ZstdDictStore
from depot.repositories.segment_reader import ContentReader
from depot.services.accounts import AccountService
from depot.services.catalog import NewTextInput, add_texts, show_text
from depot.services.erasure_worker import CacheInvalidator, run_physical_erasure_pass
from depot.services.erasures import ask_erasure, decide_erasure, get_erasure
from depot.services.jobs import run_mass_update_job


def _setup_depot(conn, store):
    init_depot(conn, name="test", maintainer="Maintainer", takedown_contact="contact@example.test")
    add_license(conn, "CC0-1.0", "CC0 1.0", "Public domain dedication.")
    add_license(conn, "CC-BY-NC-4.0", "CC BY-NC 4.0", "Non-commercial license.")
    accounts = AccountService(b"test-secret-key-32-bytes-minimum!")
    acct_id = accounts.resolve_or_create_account(
        conn, VerifiedIdentity(provider="oidc", subject="sub-1", contact="person@example.test")
    )
    dict_store = ZstdDictStore(store)
    reader = ContentReader(store, dict_store)
    return acct_id, dict_store, reader


def _decompress_if_zstd(blob: bytes) -> bytes:
    """Best-effort scan helper for concatenated segments containing raw or zstd frames."""
    found = bytearray(blob)
    # Scan every zstd magic header inside the concatenated segment object.
    magic = b"\x28\xb5\x2f\xfd"
    pos = 0
    while True:
        idx = blob.find(magic, pos)
        if idx == -1:
            break
        try:
            dctx = zstd.ZstdDecompressor()
            chunk = dctx.decompress(blob[idx:])
            found.extend(b"\n")
            found.extend(chunk)
        except Exception:
            pass
        pos = idx + 4
    return bytes(found)


def test_job_queue_skip_locked_dedup_forbidden_keys_and_lease_recovery(pg_pool):
    with pg_pool.connection() as conn:
        init_depot(conn, name="test", maintainer="Maintainer", takedown_contact="contact@example.test")

        # Forbidden raw text/title keys rejected in spec.
        for bad_spec in (
            {"title": "secret"},
            {"nested": [{"passage": "raw excerpt"}]},
            {"text": "full text"},
        ):
            with pytest.raises(Refused):
                enqueue_job(conn, kind="mass_update", spec=bad_spec)

        # Active dedup key enforced; allowed again once job reaches a terminal state.
        j_first = enqueue_job(conn, kind="mass_update", spec={"action": "retag"}, priority=10, dedup_key="job-a")
        with pytest.raises(JobBusy):
            enqueue_job(conn, kind="mass_update", spec={"action": "retag"}, priority=10, dedup_key="job-a")

        j_erasure = enqueue_job(conn, kind="erasure", spec={"erasure_id": 1}, priority=1)
        j_other_1 = enqueue_job(conn, kind="mass_update", spec={"action": "score"}, priority=10)
        j_other_2 = enqueue_job(conn, kind="mass_update", spec={"action": "score"}, priority=10)

    # Concurrent SKIP LOCKED workers claim distinct jobs, priority 1 first.
    claimed: list[tuple[str, int]] = []
    lock = threading.Lock()
    barrier = threading.Barrier(4)

    def worker(wid: str):
        with pg_pool.connection() as wconn:
            barrier.wait()
            job = claim_next_job(wconn, wid, lease_seconds=60)
            if job is not None:
                with lock:
                    claimed.append((wid, job.id))

    threads = [threading.Thread(target=worker, args=(f"w-{i}",)) for i in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    claimed_ids = [jid for _, jid in claimed]
    assert sorted(claimed_ids) == sorted([j_erasure, j_first, j_other_1, j_other_2])

    with pg_pool.connection() as conn:
        # Priority 1 erasure job gets picked first on single-threaded check.
        j_hi = enqueue_job(conn, kind="erasure", spec={"erasure_id": 2}, priority=1)
        enqueue_job(conn, kind="mass_update", spec={"action": "score"}, priority=10)
        assert claim_next_job(conn, "solo").id == j_hi

        # Finishing j_first releases dedup key "job-a".
        finish_job(conn, j_first, state="done")
        j_again = enqueue_job(conn, kind="mass_update", spec={"action": "retag"}, priority=10, dedup_key="job-a")
        assert j_again != j_first

        # Lease expiry recovery increments restarts and re-queues the job.
        past = datetime.now(timezone.utc) - timedelta(seconds=10)
        with conn.transaction():
            conn.execute("UPDATE jobs SET lease_expires_at = %s WHERE id = %s", (past, j_other_1))
        recovered = recover_expired_leases(conn)
        assert recovered >= 1
        rec_job = get_job(conn, j_other_1)
        assert rec_job.state == "queued"
        assert rec_job.restarts == 1
        assert rec_job.worker_id is None


def test_mass_update_upfront_refusal_resume_and_partial_cancel(pg_pool, tmp_path):
    from depot.adapters import LocalSegmentStore

    store = LocalSegmentStore(tmp_path / "segs")
    with pg_pool.connection() as conn:
        acct_id, dict_store, _reader = _setup_depot(conn, store)
        owner_id = owner_id_by_name(conn, "test")

        # 6 CC0 texts + 1 disallowed text.
        cc0_ids = add_texts(
            conn,
            store,
            dict_store,
            acct_id,
            [NewTextInput(text=f"Clean public domain text {i}.", licenses=("CC0-1.0",)) for i in range(6)],
        )
        bad_id = add_texts(
            conn,
            store,
            dict_store,
            acct_id,
            [NewTextInput(text="Non-commercial text.", licenses=("CC-BY-NC-4.0",))],
        )[0]
        flush_count_deltas(conn)

        # 1. Upfront refusal: mixing disallowed text fails before slice 1 writes anything.
        all_nums = [ids.number(t) for t in (*cc0_ids, bad_id)]
        bad_job_id = enqueue_job(
            conn,
            kind="mass_update",
            spec={"action": "decide", "params": {"status": "admitted", "reason": "batch check"}},
            account_id=acct_id,
            targets={owner_id: all_nums},
        )
        claim_next_job(conn, "w-bad")
        bad_res = run_mass_update_job(conn, bad_job_id, "w-bad", slice_size=2)
        assert bad_res.job.state == "failed"
        assert bad_res.job.decision_id is None
        assert bad_res.job.processed_count == 0
        counts = read_counts(conn, facets=["status"], include_pending=True)
        assert counts["status"].get("admitted") is None
        assert counts["status"]["under review"][0] == 7

        # 2. Multi-slice execution with simulated crash after 2 slices, then resume under 1 decision_id.
        cc0_nums = [ids.number(t) for t in cc0_ids]
        ok_job_id = enqueue_job(
            conn,
            kind="mass_update",
            spec={"action": "decide", "params": {"status": "admitted", "reason": "public domain verified"}},
            account_id=acct_id,
            targets={owner_id: cc0_nums},
        )
        claim_next_job(conn, "w-1")
        part1 = run_mass_update_job(conn, ok_job_id, "w-1", slice_size=2, max_slices=2)
        assert part1.slices_run == 2
        assert part1.job.processed_count == 4
        assert part1.job.state == "running"
        assert part1.job.decision_id is not None

        # Simulate worker crash & lease expiry, then resume with w-2.
        past = datetime.now(timezone.utc) - timedelta(seconds=5)
        with conn.transaction():
            conn.execute("UPDATE jobs SET lease_expires_at = %s WHERE id = %s", (past, ok_job_id))
        assert recover_expired_leases(conn) == 1
        reclaimed = claim_next_job(conn, "w-2")
        assert reclaimed.id == ok_job_id
        assert reclaimed.restarts == 1

        part2 = run_mass_update_job(conn, ok_job_id, "w-2", slice_size=2)
        assert part2.job.state == "done"
        assert part2.job.processed_count == 6
        assert part2.job.decision_id == part1.job.decision_id
        assert part2.decision_id_str == part1.decision_id_str

        # Single decision_targets roaring bitmap holds all 6 texts.
        dt_blob = conn.execute(
            "SELECT bitmap FROM decision_targets WHERE decision_id = %s AND owner_id = %s",
            (part2.job.decision_id, owner_id),
        ).fetchone()[0]
        assert sorted(BitMap.deserialize(bytes(dt_blob))) == sorted(cc0_nums)

        flush_count_deltas(conn)
        counts = read_counts(conn, facets=["status"])
        assert counts["status"]["admitted"][0] == 6
        assert counts["status"]["under review"][0] == 1

        # 3. Mid-run cancel stops cleanly with explicit 'partial' terminal state and no inverse writes.
        tag_job_id = enqueue_job(
            conn,
            kind="mass_update",
            spec={"action": "retag", "params": {"add_tags": ["reviewed"], "remove_tags": []}},
            account_id=acct_id,
            targets={owner_id: cc0_nums},
        )
        claim_next_job(conn, "w-tag")
        step1 = run_mass_update_job(conn, tag_job_id, "w-tag", slice_size=2, max_slices=1)
        assert step1.job.processed_count == 2
        request_cancel(conn, tag_job_id)
        step2 = run_mass_update_job(conn, tag_job_id, "w-tag", slice_size=2)
        assert step2.job.state == "partial"
        assert step2.job.processed_count == 2

        tagged_count = conn.execute(
            "SELECT count(*) FROM taggings_open"
        ).fetchone()[0]
        assert tagged_count == 2


def test_physical_erasure_complete_local_and_s3(pg_dsn, pg_pool, segment_store):
    secret_full = "SECRET_FULL_9f3a"
    secret_part = "SECRET_PART_4a9c"
    title_full = "TITLE_FULL_8e1b"
    notice_full = "NOTICE_FULL_7c2d"

    with pg_pool.connection() as conn:
        acct_id, dict_store, reader1 = _setup_depot(conn, segment_store)

        victim_full, victim_partial, neighbor = add_texts(
            conn,
            segment_store,
            dict_store,
            acct_id,
            [
                NewTextInput(
                    text=f"Intro {secret_full} outro.",
                    licenses=("CC0-1.0",),
                    title=title_full,
                    notice=notice_full,
                ),
                NewTextInput(
                    text=f"KEEP_BEFORE {secret_part} KEEP_AFTER",
                    licenses=("CC0-1.0",),
                    title="Safe Partial Title",
                ),
                NewTextInput(
                    text="INNOCENT_NEIGHBOR_CONTENT stays untouched forever.",
                    licenses=("CC0-1.0",),
                    title="Neighbor Title",
                ),
            ],
        )
        conv_payload = {
            "messages": [
                {
                    "role": "user",
                    "content": [
                        {
                            "type": "excerpt",
                            "source": victim_partial,
                            "selector": {
                                "type": "TextQuoteSelector",
                                "prefix": "KEEP_BEFORE ",
                                "exact": secret_part,
                                "suffix": " KEEP_AFTER",
                            },
                        },
                        {
                            "type": "excerpt",
                            "source": victim_full,
                            "selector": {
                                "type": "TextQuoteSelector",
                                "prefix": "Intro ",
                                "exact": secret_full,
                                "suffix": " outro.",
                            },
                        },
                    ],
                },
                {
                    "role": "assistant",
                    "content": [
                        {"type": "text", "text": f"Repeating {secret_part} inside assistant reply."}
                    ],
                },
            ]
        }
        conv_id = add_texts(
            conn,
            segment_store,
            dict_store,
            acct_id,
            [NewTextInput(text=json.dumps(conv_payload), kind="conversation", licenses=("CC0-1.0",))],
        )[0]

        # Seal ALL parts into one L0 immutable segment.
        l0_ids = compact_staging(conn, segment_store)
        assert len(l0_ids) == 1
        old_seg_key = conn.execute("SELECT object_key FROM segments WHERE id = %s", (l0_ids[0],)).fetchone()[0]
        assert segment_store.exists(old_seg_key)
        assert conn.execute("SELECT count(*) FROM content_staging").fetchone()[0] == 0

        # Confirm the sealed segment physically contains both secrets BEFORE erasure.
        old_seg_size = conn.execute("SELECT byte_size FROM segments WHERE id = %s", (l0_ids[0],)).fetchone()[0]
        pre_blob = _decompress_if_zstd(segment_store.read_range(old_seg_key, 0, int(old_seg_size)))
        assert secret_full.encode() in pre_blob
        assert secret_part.encode() in pre_blob

        # Warm a second stateless ContentReader protected by CacheInvalidator (LISTEN/NOTIFY).
        reader2 = ContentReader(segment_store, dict_store)
        show_text(conn, reader2, victim_full)
        show_text(conn, reader2, victim_partial)
        show_text(conn, reader2, conv_id)
        show_text(conn, reader2, neighbor)

        notified_pairs: list[tuple[int, int]] = []
        notified_event = threading.Event()

        def on_inv(pairs):
            notified_pairs.extend(pairs)
            notified_event.set()

        start_idx = len("KEEP_BEFORE ")
        end_idx = start_idx + len(secret_part)
        needles = [
            v1_erasure.Needle(text=victim_full, start=None, end=None, field=None, version=1),
            v1_erasure.Needle(text=victim_partial, start=start_idx, end=end_idx, field=None, version=1),
        ]

        with CacheInvalidator(pg_dsn, reader2, on_invalidate=on_inv):
            erasure_id = ask_erasure(conn, reader1, needles, reason="privacy removal")
            before_row = get_erasure(conn, erasure_id)
            serialized_before = json.dumps(before_row)
            for forbidden in (secret_full, secret_part, title_full, notice_full):
                assert forbidden not in serialized_before

            # Decide and admit erasure.
            after_row = decide_erasure(
                conn,
                segment_store,
                dict_store,
                reader1,
                acct_id,
                erasure_id,
                "admitted",
                reason="approved removal",
            )
            assert after_row["status"] == "admitted"
            assert after_row["physical_state"] == "pending"

            # Wait for LISTEN/NOTIFY delivery to the second stateless reader.
            assert notified_event.wait(timeout=5.0), "CacheInvalidator did not receive pg_notify"
            time.sleep(0.05)

            # Verify no raw secret or title leaked into erasures or jobs tables.
            jobs_dump = json.dumps([r[0] for r in conn.execute("SELECT spec FROM jobs").fetchall()])
            for forbidden in (secret_full, secret_part, title_full, notice_full):
                assert forbidden not in json.dumps(after_row)
                assert forbidden not in jobs_dump

            # Verify reader2 RAM cache evicted victim_full, victim_partial, and conv, but kept neighbor.
            owner_id = owner_id_by_name(conn, "test")
            cached_owners_nums = {(k[0], k[1]) for k in reader2._cache.keys()}
            assert (owner_id, ids.number(victim_full)) not in cached_owners_nums
            assert (owner_id, ids.number(victim_partial)) not in cached_owners_nums
            assert (owner_id, ids.number(conv_id)) not in cached_owners_nums
            assert (owner_id, ids.number(neighbor)) in cached_owners_nums

            # Logical verification: victim_full gone, notice orphaned & deleted, partial cut, conv cut.
            with pytest.raises(NotFound):
                show_text(conn, reader2, victim_full)
            assert conn.execute("SELECT count(*) FROM notices WHERE text = %s", (notice_full,)).fetchone()[0] == 0
            assert conn.execute("SELECT count(*) FROM text_titles WHERE title = %s", (title_full,)).fetchone()[0] == 0
            assert conn.execute("SELECT count(*) FROM texts_history WHERE title = %s", (title_full,)).fetchone()[0] == 0

            # Decision target roaring bitmap no longer references victim_full.
            v_num = ids.number(victim_full)
            for (blob,) in conn.execute("SELECT bitmap FROM decision_targets").fetchall():
                assert v_num not in BitMap.deserialize(bytes(blob))

            partial_shown = show_text(conn, reader2, victim_partial)
            assert partial_shown["text"] == "KEEP_BEFORE  KEEP_AFTER"
            assert secret_part not in partial_shown["text"]

            conv_shown = json.loads(show_text(conn, reader2, conv_id)["content"])
            assert secret_part not in json.dumps(conv_shown)
            assert secret_full not in json.dumps(conv_shown)
            assert conv_shown["messages"][0]["content"][0]["selector"]["exact"] == ""
            assert conv_shown["messages"][0]["content"][1]["selector"]["exact"] == ""
            assert conv_shown["messages"][1]["content"][0]["text"] == "Repeating  inside assistant reply."

            # Run physical erasure pass (rewrite sealed segment + delete old + VACUUM/repack).
            report = run_physical_erasure_pass(conn, segment_store, erasure_id=after_row["pk"])
            assert report.erasures_completed == 1
            assert report.erasures_still_pending == 0
            assert report.segments_rewritten == 1
            assert report.segments_deleted == 1

            # Old sealed segment is physically gone from SegmentStore.
            assert not segment_store.exists(old_seg_key)
            old_seg_state = conn.execute("SELECT state FROM segments WHERE id = %s", (l0_ids[0],)).fetchone()[0]
            assert old_seg_state == "deleted"

            final_erasure = get_erasure(conn, erasure_id)
            assert final_erasure["physical_state"] == "completed"
            assert final_erasure["physical_completed_at"] is not None

            # Every pg_repack_task ran VACUUM and recorded an honest repack_method.
            repack_rows = conn.execute(
                "SELECT table_name, state, vacuumed_at, repacked_at, repack_method FROM pg_repack_tasks"
            ).fetchall()
            assert repack_rows
            for _tname, state, vac_at, rep_at, method in repack_rows:
                assert state == "done"
                assert vac_at is not None
                assert rep_at is not None
                assert method in ("pg_repack", "vacuum_full_fallback", "vacuum_only_no_pg_repack")

            # Raw byte scan of EVERY remaining object in SegmentStore (raw + zstd-decompressed).
            seg_sizes = dict(
                conn.execute("SELECT object_key, byte_size FROM segments WHERE state = 'active'").fetchall()
            )
            remaining_keys = segment_store.list_keys()
            assert remaining_keys
            for key in remaining_keys:
                raw_obj = segment_store.read_range(key, 0, int(seg_sizes[key]))
                scanned = _decompress_if_zstd(raw_obj)
                for forbidden in (secret_full, secret_part, title_full, notice_full):
                    assert forbidden.encode("utf-8") not in scanned, f"found {forbidden!r} in {key}"

            # Innocent neighbor remains readable after segment rewrite and cache clear.
            reader2.clear_cache()
            neighbor_shown = show_text(conn, reader2, neighbor)
            assert "INNOCENT_NEIGHBOR_CONTENT" in neighbor_shown["text"]
            assert show_text(conn, reader2, victim_partial)["text"] == "KEEP_BEFORE  KEEP_AFTER"


def test_concurrent_erasure_on_same_segment_never_leaks_secret(pg_dsn: str, pg_pool: DatabasePool, segment_store):
    """Regression for L1 #1: E2 arriving during E1's segment rewrite must retry and erase E2's bytes."""
    init_kwargs = dict(name="race", maintainer="M", takedown_contact="c@example.test")
    with pg_pool.connection() as conn:
        init_depot(conn, **init_kwargs)
        add_license(conn, "CC0-1.0", "CC0", "CC0 text")
        acct_id = AccountService(b"r" * 32).resolve_or_create_account(
            conn, VerifiedIdentity(provider="oidc", subject="race-u", contact="r@example.test")
        )
        dict_store = ZstdDictStore(segment_store)
        reader = ContentReader(segment_store, dict_store)
        secret_e1 = "SECRET_E1_UNIQUE_AAA_999"
        secret_e2 = "SECRET_E2_UNIQUE_BBB_888"
        keep_txt = "SURVIVING_NEIGHBOR_CCC_777"
        t1, t2, t3 = add_texts(
            conn,
            segment_store,
            dict_store,
            acct_id,
            [
                NewTextInput(text=secret_e1, licenses=("CC0-1.0",)),
                NewTextInput(text=secret_e2, licenses=("CC0-1.0",)),
                NewTextInput(text=keep_txt, licenses=("CC0-1.0",)),
            ],
        )
        compact_staging(conn, segment_store)

        e1 = ask_erasure(conn, reader, [v1_erasure.Needle(text=t1, start=None, end=None, field=None, version=1)])
        e1_row = decide_erasure(conn, segment_store, dict_store, reader, acct_id, e1, "admitted")

        injected = {"done": False}
        e2_pk_holder: dict[str, int] = {}
        orig_put = segment_store.put

        def racing_put(key, data):
            if not injected["done"] and key.startswith("segments/l"):
                injected["done"] = True
                with pg_pool.connection() as c2:
                    e2 = ask_erasure(c2, reader, [v1_erasure.Needle(text=t2, start=None, end=None, field=None, version=1)])
                    e2_row = decide_erasure(c2, segment_store, dict_store, reader, acct_id, e2, "admitted")
                    e2_pk_holder["pk"] = e2_row["pk"]
            return orig_put(key, data)

        segment_store.put = racing_put
        try:
            run_physical_erasure_pass(conn, segment_store, erasure_id=e1_row["pk"])
            assert injected["done"]
            run_physical_erasure_pass(conn, segment_store, erasure_id=e2_pk_holder["pk"])
        finally:
            segment_store.put = orig_put

        for obj_key in segment_store.list_keys("segments/"):
            blob = _decompress_if_zstd(segment_store.read_range(obj_key, 0, segment_store.size(obj_key)))
            assert secret_e1.encode() not in blob
            assert secret_e2.encode() not in blob
            assert keep_txt.encode() in blob

        e2_state = conn.execute("SELECT physical_state FROM erasures WHERE id = %s", (e2_pk_holder["pk"],)).fetchone()[0]
        assert e2_state == "completed"
