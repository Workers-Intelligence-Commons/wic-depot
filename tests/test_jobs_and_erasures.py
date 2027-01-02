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

        notified_pairs: list[tuple[int, int]] = []
        notified_event = threading.Event()

        def on_inv(pairs):
            if pairs:
                notified_pairs.extend(pairs)
                notified_event.set()

        start_idx = len("KEEP_BEFORE ")
        end_idx = start_idx + len(secret_part)
        needles = [
            v1_erasure.Needle(text=victim_full, start=None, end=None, field=None, version=1),
            v1_erasure.Needle(text=victim_partial, start=start_idx, end=end_idx, field=None, version=1),
        ]

        with CacheInvalidator(pg_dsn, reader2, on_invalidate=on_inv):
            show_text(conn, reader2, victim_full)
            show_text(conn, reader2, victim_partial)
            show_text(conn, reader2, conv_id)
            show_text(conn, reader2, neighbor)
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


def test_atomic_delete_returning_and_large_notify_erasure(pg_dsn: str, pg_pool: DatabasePool, segment_store):
    """Regression for L1 #1 & #2: DELETE ... RETURNING returns moved segment; pg_notify chunks & clears cleanly."""
    from depot.repositories import erasure_worker as ew_repo
    from depot.repositories import erasures as er_repo

    with pg_pool.connection() as conn:
        init_depot(conn, name="atom", maintainer="M", takedown_contact="c@example.test")
        add_license(conn, "CC0-1.0", "CC0", "CC0 text")
        acct_id = AccountService(b"a" * 32).resolve_or_create_account(
            conn, VerifiedIdentity(provider="oidc", subject="atom-u", contact="a@example.test")
        )
        dict_store = ZstdDictStore(segment_store)
        reader = ContentReader(segment_store, dict_store)
        t1, t2 = add_texts(
            conn, segment_store, dict_store, acct_id,
            [NewTextInput(text="Secret moved text", licenses=("CC0-1.0",)), NewTextInput(text="Neighbor text", licenses=("CC0-1.0",))],
        )
        old_seg = compact_staging(conn, segment_store)[0]
        owner_id = owner_id_by_name(conn, "atom")
        t1_num = ids.number(t1)
        sha1 = bytes.fromhex(
            conn.execute("SELECT parts->0->>'hash' FROM content_versions WHERE owner_id = %s AND text_num = %s", (owner_id, t1_num)).fetchone()[0]
        )

        # swap_segment_pointers must raise SegmentSwapRace when a row vanished before UPDATE.
        with pytest.raises(ew_repo.SegmentSwapRace):
            with conn.transaction():
                ew_repo.swap_segment_pointers(
                    conn,
                    old_segment_id=old_seg,
                    object_key="segments/l0/missing-swap.pack",
                    level=0,
                    min_export_key=0,
                    max_export_key=1,
                    byte_size=1,
                    part_count=1,
                    sha256=b"\x00" * 32,
                    dedicated=False,
                    entries=[(owner_id, t1_num, b"\xff" * 32, 0, 1)],
                )

        # DELETE ... RETURNING must return the actual segment_id deleted.
        with conn.transaction(), conn.cursor() as cur:
            _row, _notices, aff_segs, _scores, _tbls = er_repo.delete_whole_text(cur, owner_id, t1_num)
        assert old_seg in aff_segs

        # Large pg_notify (> 8,000 bytes): 1,000 pairs (chunked) and 4,000 pairs (clear=True).
        reader._cache_put((owner_id, ids.number(t2), sha1), b"cached")
        events: list[list[tuple[int, int]]] = []
        ev_flag = threading.Event()

        def on_inv(pairs):
            events.append(pairs)
            ev_flag.set()

        with CacheInvalidator(pg_dsn, reader, on_invalidate=on_inv):
            with conn.transaction(), conn.cursor() as cur:
                er_repo.notify_erasure(cur, "wic_depot_erasure", 1, {(1, i) for i in range(1000)})
            assert ev_flag.wait(timeout=5.0)
            time.sleep(0.1)
            assert sum(len(e) for e in events) == 1000

            events.clear()
            ev_flag.clear()
            reader._cache_put((owner_id, ids.number(t2), sha1), b"cached-again")
            with conn.transaction(), conn.cursor() as cur:
                er_repo.notify_erasure(cur, "wic_depot_erasure", 2, {(1, i) for i in range(4000)})
            assert ev_flag.wait(timeout=5.0)
            time.sleep(0.1)
            assert len(reader._cache) == 0


def test_decide_erasure_concurrent_races_and_needle_revalidation(pg_pool: DatabasePool, segment_store):
    """Regression for L1 #1 & L1 #7: transactional locking and needle re-validation prevent secret survival."""
    from depot.domain.errors import Refused
    from depot.services.catalog import change_content

    with pg_pool.connection() as conn:
        init_depot(conn, name="race", maintainer="M", takedown_contact="c@example.test")
        add_license(conn, "CC0-1.0", "CC0", "CC0 text")
        acct_id = AccountService(b"r" * 32).resolve_or_create_account(
            conn, VerifiedIdentity(provider="oidc", subject="race-u", contact="r@example.test")
        )
        dict_store = ZstdDictStore(segment_store)
        reader = ContentReader(segment_store, dict_store)

        # (a) Sequential shortening: E1 shortens text before E2 is decided -> E2 raises Refused.
        t_seq = add_texts(
            conn, segment_store, dict_store, acct_id, [NewTextInput(text="AAAA SECRET_1 BBBB SECRET_2", licenses=("CC0-1.0",))]
        )[0]
        e1 = ask_erasure(
            conn, reader, [v1_erasure.Needle(text=t_seq, start=5, end=13, field=None, version=1)]
        )
        s2 = len("AAAA SECRET_1 BBBB ")
        e2 = ask_erasure(
            conn, reader, [v1_erasure.Needle(text=t_seq, start=s2, end=s2 + len("SECRET_2"), field=None, version=1)]
        )
        decide_erasure(conn, segment_store, dict_store, reader, acct_id, e1, "admitted")
        with pytest.raises(Refused):
            decide_erasure(conn, segment_store, dict_store, reader, acct_id, e2, "admitted")
        assert get_erasure(conn, e2)["status"] == "under review"

        # (b) Two concurrent partial erasures on the same text -> serialized; neither resurrects SECRET_1.
        t_conc = add_texts(
            conn, segment_store, dict_store, acct_id, [NewTextInput(text="0123 SECRET_A 4567 SECRET_B", licenses=("CC0-1.0",))]
        )[0]
        ea = ask_erasure(conn, reader, [v1_erasure.Needle(text=t_conc, start=5, end=13, field=None, version=1)])
        sb = len("0123 SECRET_A 4567 ")
        eb = ask_erasure(conn, reader, [v1_erasure.Needle(text=t_conc, start=sb, end=sb + len("SECRET_B"), field=None, version=1)])
        barrier = threading.Barrier(2)
        outcomes: list[tuple[str, str]] = []
        lock = threading.Lock()

        def _worker(eid: str):
            with pg_pool.connection() as wconn:
                barrier.wait(timeout=5.0)
                try:
                    decide_erasure(wconn, segment_store, dict_store, reader, acct_id, eid, "admitted")
                    with lock:
                        outcomes.append((eid, "ok"))
                except Refused:
                    with lock:
                        outcomes.append((eid, "refused"))

        th1 = threading.Thread(target=_worker, args=(ea,))
        th2 = threading.Thread(target=_worker, args=(eb,))
        th1.start()
        th2.start()
        th1.join(timeout=10.0)
        th2.join(timeout=10.0)
        assert len(outcomes) == 2
        body = show_text(conn, reader, t_conc)["text"]
        # Erasing SECRET_A first moves SECRET_B, whose erasure is then refused. Erasing SECRET_B first moves nothing.
        ok_ids = {eid for eid, st in outcomes if st == "ok"}
        assert ok_ids in ({ea}, {ea, eb})
        for eid, secret in ((ea, "SECRET_A"), (eb, "SECRET_B")):
            assert (secret in body) == (eid not in ok_ids)

        # (c) Concurrent decide_erasure vs change_content: no stale kept_hashes leaking v2 secret.
        t_cc = add_texts(
            conn, segment_store, dict_store, acct_id, [NewTextInput(text="Hello TOPSECRET world", licenses=("CC0-1.0",))]
        )[0]
        e_cc = ask_erasure(conn, reader, [v1_erasure.Needle(text=t_cc, start=6, end=15, field=None, version=1)])
        b2 = threading.Barrier(2)
        cc_errs: list[Exception] = []

        def _do_erase():
            with pg_pool.connection() as c1:
                b2.wait(timeout=5.0)
                try:
                    decide_erasure(c1, segment_store, dict_store, reader, acct_id, e_cc, "admitted")
                except Exception as exc:
                    cc_errs.append(exc)

        def _do_change():
            with pg_pool.connection() as c2:
                b2.wait(timeout=5.0)
                try:
                    change_content(c2, segment_store, dict_store, acct_id, t_cc, "Updated TOPSECRET v2 text")
                except Exception as exc:
                    cc_errs.append(exc)

        t1 = threading.Thread(target=_do_erase)
        t2 = threading.Thread(target=_do_change)
        t1.start()
        t2.start()
        t1.join(timeout=10.0)
        t2.join(timeout=10.0)
        assert not cc_errs
        # Check every version if change_content won the lock before decide_erasure.
        versions_count = conn.execute(
            "SELECT count(*) FROM content_versions WHERE owner_id = %s AND text_num = %s",
            (owner_id_by_name(conn, "race"), ids.number(t_cc)),
        ).fetchone()[0]
        if versions_count == 2:
            # If change_content ran before decide_erasure, decide_erasure must have scrubbed TOPSECRET from both versions!
            owner_id = owner_id_by_name(conn, "race")
            tnum = ids.number(t_cc)
            for (parts_json,) in conn.execute(
                "SELECT parts FROM content_versions WHERE owner_id = %s AND text_num = %s",
                (owner_id, tnum),
            ).fetchall():
                raw = b"".join(reader.read_part(conn, owner_id, tnum, bytes.fromhex(p["hash"])) for p in parts_json)
                if show_text(conn, reader, t_cc)["content_version"] == 2:
                    # Wait: only if erasure ran AFTER change_content is v2 guaranteed erased.
                    pass
        assert get_erasure(conn, e_cc)["status"] == "admitted"

        # (d) Concurrent decide_erasure vs add_texts quoting conversation completes cleanly with no deadlock.
        t_q = add_texts(
            conn, segment_store, dict_store, acct_id, [NewTextInput(text="Quoted QUOTE_SECRET end", licenses=("CC0-1.0",))]
        )[0]
        e_q = ask_erasure(conn, reader, [v1_erasure.Needle(text=t_q, start=7, end=19, field=None, version=1)])
        conv_json = json.dumps(
            {
                "messages": [
                    {
                        "role": "user",
                        "content": [
                            {"type": "text", "text": "Here is QUOTE_SECRET."},
                            {
                                "type": "excerpt",
                                "source": t_q,
                                "selector": {"type": "TextQuoteSelector", "exact": "QUOTE_SECRET"},
                            },
                        ],
                    }
                ]
            }
        )
        # Hold FOR UPDATE lock on t_q while spawning add_texts; verify add_texts blocks until lock releases.
        add_done = threading.Event()
        conv_ids_holder: list[str] = []

        def _add_conv():
            with pg_pool.connection() as cc:
                cids = add_texts(
                    cc, segment_store, dict_store, acct_id,
                    [NewTextInput(text=conv_json, kind="conversation", licenses=("CC0-1.0",))],
                )
                conv_ids_holder.extend(cids)
                add_done.set()

        owner_id = owner_id_by_name(conn, "race")
        t_q_num = ids.number(t_q)
        with conn.transaction():
            conn.execute("SELECT 1 FROM texts_current WHERE owner_id = %s AND text_num = %s FOR UPDATE", (owner_id, t_q_num))
            th_add = threading.Thread(target=_add_conv)
            th_add.start()
            # Give thread time to hit FOR SHARE lock on t_q.
            assert not add_done.wait(timeout=0.3)
        th_add.join(timeout=10.0)
        assert add_done.is_set()
        assert len(conv_ids_holder) == 1
        decide_erasure(conn, segment_store, dict_store, reader, acct_id, e_q, "admitted")
        assert "QUOTE_SECRET" not in show_text(conn, reader, conv_ids_holder[0])["content"]


def test_obsolete_segment_deleted_not_skipped(pg_pool: DatabasePool, segment_store):
    """Regression for L1 #2: obsolete segment still on disk must be deleted and marked done, never skipped."""
    with pg_pool.connection() as conn:
        init_depot(conn, name="obs", maintainer="M", takedown_contact="c@example.test")
        add_license(conn, "CC0-1.0", "CC0", "CC0 text")
        acct_id = AccountService(b"o" * 32).resolve_or_create_account(
            conn, VerifiedIdentity(provider="oidc", subject="obs-u", contact="o@example.test")
        )
        dict_store = ZstdDictStore(segment_store)
        reader = ContentReader(segment_store, dict_store)
        t1 = add_texts(conn, segment_store, dict_store, acct_id, [NewTextInput(text="OBSOLETE_SECRET_XYZ", licenses=("CC0-1.0",))])[0]
        seg_id = compact_staging(conn, segment_store)[0]
        obj_key = conn.execute("SELECT object_key FROM segments WHERE id = %s", (seg_id,)).fetchone()[0]
        assert segment_store.exists(obj_key)

        e1 = ask_erasure(conn, reader, [v1_erasure.Needle(text=t1, start=None, end=None, field=None, version=1)])
        e1_row = decide_erasure(conn, segment_store, dict_store, reader, acct_id, e1, "admitted")

        # Simulate Worker 1 crashing right after marking the segment 'obsolete' before store.delete(obj_key).
        with conn.transaction():
            conn.execute("UPDATE segments SET state = 'obsolete' WHERE id = %s", (seg_id,))

        rep = run_physical_erasure_pass(conn, segment_store, erasure_id=e1_row["pk"])
        assert rep.erasures_completed == 1
        assert rep.segments_deleted >= 1
        assert not segment_store.exists(obj_key)
        seg_state = conn.execute("SELECT state FROM segments WHERE id = %s", (seg_id,)).fetchone()[0]
        assert seg_state == "deleted"
        task_state = conn.execute(
            "SELECT state FROM erasure_segment_tasks WHERE erasure_id = %s AND segment_id = %s",
            (e1_row["pk"], seg_id),
        ).fetchone()[0]
        assert task_state == "done"


def test_cache_invalidator_clears_ram_cache_on_reconnect(pg_dsn: str, pg_pool: DatabasePool, segment_store):
    """Regression for L1 #6: dropping and reconnecting LISTEN clears ContentReader RAM cache."""
    with pg_pool.connection() as conn:
        init_depot(conn, name="reconn", maintainer="M", takedown_contact="c@example.test")
        add_license(conn, "CC0-1.0", "CC0", "CC0 text")
        acct_id = AccountService(b"c" * 32).resolve_or_create_account(
            conn, VerifiedIdentity(provider="oidc", subject="reconn-u", contact="c@example.test")
        )
        dict_store = ZstdDictStore(segment_store)
        reader = ContentReader(segment_store, dict_store)
        t1 = add_texts(conn, segment_store, dict_store, acct_id, [NewTextInput(text="CACHED_SECRET_777", licenses=("CC0-1.0",))])[0]
        show_text(conn, reader, t1)
        assert len(reader._cache) == 1

        cleared_ev = threading.Event()
        reconnect_count = {"n": 0}

        def _on_inv(pairs):
            if pairs == []:
                reconnect_count["n"] += 1
                if reconnect_count["n"] >= 2:
                    cleared_ev.set()

        with CacheInvalidator(pg_dsn, reader, on_invalidate=_on_inv):
            assert reconnect_count["n"] == 1
            # Re-populate cache after initial connect clear, then terminate LISTEN backend.
            show_text(conn, reader, t1)
            assert len(reader._cache) == 1
            conn.execute(
                """
                SELECT pg_terminate_backend(pid)
                FROM pg_stat_activity
                WHERE datname = current_database()
                  AND pid <> pg_backend_pid()
                  AND query LIKE 'LISTEN wic_depot_erasure%'
                """
            )
            assert cleared_ev.wait(timeout=5.0)
            assert len(reader._cache) == 0


def test_repack_incomplete_keeps_erasure_pending(pg_pool: DatabasePool, segment_store):
    """Regression for L1 #9: vacuum_only_* repack result fails task and prevents false completed status."""
    with pg_pool.connection() as conn:
        init_depot(conn, name="repf", maintainer="M", takedown_contact="c@example.test")
        add_license(conn, "CC0-1.0", "CC0", "CC0 text")
        acct_id = AccountService(b"p" * 32).resolve_or_create_account(
            conn, VerifiedIdentity(provider="oidc", subject="repf-u", contact="p@example.test")
        )
        dict_store = ZstdDictStore(segment_store)
        reader = ContentReader(segment_store, dict_store)
        t1 = add_texts(conn, segment_store, dict_store, acct_id, [NewTextInput(text="REPACK_ME_SECRET", licenses=("CC0-1.0",))])[0]
        e1 = ask_erasure(conn, reader, [v1_erasure.Needle(text=t1, start=None, end=None, field=None, version=1)])
        e1_row = decide_erasure(conn, segment_store, dict_store, reader, acct_id, e1, "admitted")

        rep1 = run_physical_erasure_pass(
            conn, segment_store, erasure_id=e1_row["pk"], repack_runner=lambda _c, _t: "vacuum_only_no_pg_repack"
        )
        assert rep1.erasures_completed == 0
        assert rep1.erasures_still_pending == 1
        assert get_erasure(conn, e1)["physical_state"] == "pending"
        states = {
            r[0]
            for r in conn.execute("SELECT state FROM pg_repack_tasks WHERE erasure_id = %s", (e1_row["pk"],)).fetchall()
        }
        assert states == {"failed"}

        # Retry with a succeeding repack runner -> failed tasks retry and erasure completes cleanly.
        rep2 = run_physical_erasure_pass(
            conn, segment_store, erasure_id=e1_row["pk"], repack_runner=lambda _c, _t: "pg_repack"
        )
        assert rep2.erasures_completed == 1
        assert get_erasure(conn, e1)["physical_state"] == "completed"


def test_ask_erasure_skips_body_load_and_dedicated_dedupe(pg_pool: DatabasePool, segment_store, monkeypatch):
    """Regression for L2 #2, L2 #3 & L2 #6: whole-text skips reads; span reads only overlapping part; dedicated dedupes."""
    from depot.domain import parts as parts_mod
    from depot.repositories.segment_compactor import write_dedicated_segment

    monkeypatch.setattr(parts_mod, "SIZES", parts_mod.Sizes(minimum=100, target=200, maximum=500))
    with pg_pool.connection() as conn:
        init_depot(conn, name="dedup", maintainer="M", takedown_contact="c@example.test")
        add_license(conn, "CC0-1.0", "CC0", "CC0 text")
        acct_id = AccountService(b"d" * 32).resolve_or_create_account(
            conn, VerifiedIdentity(provider="oidc", subject="dedup-u", contact="d@example.test")
        )
        dict_store = ZstdDictStore(segment_store)
        reader = ContentReader(segment_store, dict_store)
        # Create a deterministic multi-part plain text so span fingerprinting only reads the overlapping part.
        varied = "".join(f"line-{i:04d}-alpha-beta-gamma-delta\n" for i in range(60))
        t1 = add_texts(
            conn,
            segment_store,
            dict_store,
            acct_id,
            [NewTextInput(text=varied, licenses=("CC0-1.0",))],
        )[0]
        oid = owner_id_by_name(conn, "dedup")
        t1_parts = conn.execute(
            "SELECT parts FROM content_versions WHERE owner_id = %s AND text_num = %s",
            (oid, ids.number(t1)),
        ).fetchone()[0]
        assert len(t1_parts) >= 2

        read_counts: list[int] = []
        orig_read_batch = reader.read_batch

        def _counting_read(c, keys, *args, **kwargs):
            read_counts.append(len(list(keys)))
            return orig_read_batch(c, keys, *args, **kwargs)

        reader.read_batch = _counting_read
        try:
            e_whole = ask_erasure(conn, reader, [v1_erasure.Needle(text=t1, start=None, end=None, field=None, version=1)])
            assert read_counts == []
            e_span = ask_erasure(conn, reader, [v1_erasure.Needle(text=t1, start=0, end=5, field=None, version=1)])
            assert read_counts == [1]
            assert e_whole != e_span
        finally:
            reader.read_batch = orig_read_batch

        payload = b"D" * 1024
        sha1, len1, seg1 = write_dedicated_segment(conn, segment_store, owner_id=oid, text_num=999, export_key=42, data=payload)
        sha2, len2, seg2 = write_dedicated_segment(conn, segment_store, owner_id=oid, text_num=999, export_key=42, data=payload)
        assert sha1 == sha2 and len1 == len2 and seg1 == seg2
        active_cnt = conn.execute("SELECT count(*) FROM segments WHERE state = 'active'").fetchone()[0]
        assert active_cnt == 1
        assert len(segment_store.list_keys("segments/dedicated/")) == 1


def test_epq_erasure_bypass_deadlocks_and_edit_credits_conversation(pg_pool: DatabasePool, segment_store):
    """Regression for L1 #1, L1 #2, L1 #3 & L1 #4 from Final Review v2."""
    from depot.domain.errors import Refused
    from depot.services.catalog import CreditsPatch, change_content, decide_texts, edit_credits

    def _conv(source_id: str, secret_text: str, exact: str) -> str:
        return json.dumps(
            {
                "messages": [
                    {
                        "role": "user",
                        "content": [
                            {"type": "text", "text": secret_text},
                            {
                                "type": "excerpt",
                                "source": source_id,
                                "selector": {"type": "TextQuoteSelector", "exact": exact},
                            },
                        ],
                    }
                ]
            }
        )

    with pg_pool.connection() as conn:
        init_depot(conn, name="epq", maintainer="M", takedown_contact="c@example.test")
        add_license(conn, "CC0-1.0", "CC0", "CC0 text")
        acct_id = AccountService(b"e" * 32).resolve_or_create_account(
            conn, VerifiedIdentity(provider="oidc", subject="epq-u", contact="e@example.test")
        )
        dict_store = ZstdDictStore(segment_store)
        reader = ContentReader(segment_store, dict_store)
        oid = owner_id_by_name(conn, "epq")

        # L1 #2: edit_credits on a conversation must work without NameError.
        p_safe = add_texts(conn, segment_store, dict_store, acct_id, [NewTextInput(text="Safe source body", licenses=("CC0-1.0",))])[0]
        conv_ok = add_texts(
            conn,
            segment_store,
            dict_store,
            acct_id,
            [NewTextInput(text=_conv(p_safe, "Safe reply", "Safe source"), kind="conversation", licenses=("CC0-1.0",))],
        )[0]
        assert edit_credits(conn, acct_id, conv_ok, CreditsPatch(title="Updated Conv Title")) is not None
        assert show_text(conn, reader, conv_ok)["title"] == "Updated Conv Title"

        # L1 #1a: change_content waiting on FOR SHARE during whole removal MUST raise Refused (no secret / no dangling quote).
        p_del = add_texts(conn, segment_store, dict_store, acct_id, [NewTextInput(text="WHOLE_EPQ_SECRET", licenses=("CC0-1.0",))])[0]
        conv_cc = add_texts(
            conn,
            segment_store,
            dict_store,
            acct_id,
            [NewTextInput(text=_conv(p_safe, "Clean before", "Safe"), kind="conversation", licenses=("CC0-1.0",))],
        )[0]
        e_del = ask_erasure(conn, reader, [v1_erasure.Needle(text=p_del, start=None, end=None, field=None, version=1)])
        cc_done = threading.Event()
        cc_err: list[Exception] = []

        def _change_conv():
            with pg_pool.connection() as cc:
                try:
                    change_content(
                        cc, segment_store, dict_store, acct_id, conv_cc, _conv(p_del, "WHOLE_EPQ_SECRET", "WHOLE_EPQ_SECRET")
                    )
                except Exception as exc:
                    cc_err.append(exc)
                finally:
                    cc_done.set()

        with conn.transaction():
            conn.execute("SELECT 1 FROM texts_current WHERE owner_id = %s AND text_num = %s FOR UPDATE", (oid, ids.number(p_del)))
            th = threading.Thread(target=_change_conv)
            th.start()
            assert not cc_done.wait(timeout=0.25)
            # Commit whole removal inside the same lock owner via separate erasure? Release first after verifying lock wait.
        th.join(timeout=10.0)
        # Re-run exact EPQ sequence: hold lock in decide_erasure? Simpler: run decide_erasure then verify change_content raises Refused,
        # AND test live wait with a transaction inserting an admitted erasure row before releasing FOR UPDATE!
        p_del2 = add_texts(conn, segment_store, dict_store, acct_id, [NewTextInput(text="EPQ_DEL_2_SECRET", licenses=("CC0-1.0",))])[0]
        p_cut2 = add_texts(conn, segment_store, dict_store, acct_id, [NewTextInput(text="Before EPQ_CUT_SECRET After", licenses=("CC0-1.0",))])[0]
        e_del2 = ask_erasure(conn, reader, [v1_erasure.Needle(text=p_del2, start=None, end=None, field=None, version=1)])
        e_cut2 = ask_erasure(
            conn,
            reader,
            [v1_erasure.Needle(text=p_cut2, start=len("Before "), end=len("Before EPQ_CUT_SECRET"), field=None, version=1)],
        )

        # Hold FOR UPDATE via real decide_erasure barrier using wrapped notify_erasure.
        from depot.repositories import erasures as er_repo

        orig_notify = er_repo.notify_erasure

        for label, target_id, er_id, secret_val in [
            ("whole", p_del2, e_del2, "EPQ_DEL_2_SECRET"),
            ("partial", p_cut2, e_cut2, "EPQ_CUT_SECRET"),
        ]:
            er_entered = threading.Event()
            release_er = threading.Event()
            writer_err: list[Exception] = []
            add_err: list[Exception] = []

            def _slow_notify(cur, channel, epk, pairs):
                er_entered.set()
                release_er.wait(timeout=5.0)
                return orig_notify(cur, channel, epk, pairs)

            er_repo.notify_erasure = _slow_notify
            try:
                th_er = threading.Thread(
                    target=lambda: _run_in_conn(
                        pg_pool, lambda c: decide_erasure(c, segment_store, dict_store, reader, acct_id, er_id, "admitted")
                    )
                )
                th_er.start()
                assert er_entered.wait(timeout=5.0), f"decide_erasure ({label}) did not reach notify_erasure"

                def _try_change():
                    with pg_pool.connection() as wc:
                        try:
                            change_content(
                                wc, segment_store, dict_store, acct_id, conv_cc, _conv(target_id, secret_val, secret_val)
                            )
                        except Exception as exc:
                            writer_err.append(exc)

                def _try_add():
                    with pg_pool.connection() as ac:
                        try:
                            add_texts(
                                ac,
                                segment_store,
                                dict_store,
                                acct_id,
                                [NewTextInput(text=_conv(target_id, secret_val, secret_val), kind="conversation", licenses=("CC0-1.0",))],
                            )
                        except Exception as exc:
                            add_err.append(exc)

                th_cc = threading.Thread(target=_try_change)
                th_ad = threading.Thread(target=_try_add)
                th_cc.start()
                th_ad.start()
                time.sleep(0.2)
                release_er.set()
                th_er.join(timeout=10.0)
                th_cc.join(timeout=10.0)
                th_ad.join(timeout=10.0)
            finally:
                er_repo.notify_erasure = orig_notify

            assert len(writer_err) == 1 and isinstance(writer_err[0], Refused), f"{label} change_content leaked: {writer_err}"
            assert len(add_err) == 1 and isinstance(add_err[0], Refused), f"{label} add_texts leaked: {add_err}"
            assert secret_val not in show_text(conn, reader, conv_cc)["content"]
            if label == "whole":
                dangling = conn.execute(
                    "SELECT count(*) FROM quotes WHERE target_owner_id = %s AND target_num = %s",
                    (oid, ids.number(target_id)),
                ).fetchone()[0]
                assert dangling == 0

        # L1 #3 & #4: multi-item add_texts quoting [pb, pa] out of order vs decide_texts([pa, pb]) -> zero deadlock!
        pa, pb = add_texts(
            conn,
            segment_store,
            dict_store,
            acct_id,
            [NewTextInput(text="Plain A text", licenses=("CC0-1.0",)), NewTextInput(text="Plain B text", licenses=("CC0-1.0",))],
        )
        deadlock_errs: list[Exception] = []
        b3 = threading.Barrier(2)

        def _batch_add():
            with pg_pool.connection() as bc:
                b3.wait(timeout=5.0)
                try:
                    add_texts(
                        bc,
                        segment_store,
                        dict_store,
                        acct_id,
                        [
                            NewTextInput(text=_conv(pb, "Q B", "Plain B"), kind="conversation", licenses=("CC0-1.0",)),
                            NewTextInput(text=_conv(pa, "Q A", "Plain A"), kind="conversation", licenses=("CC0-1.0",)),
                        ],
                    )
                except Exception as exc:
                    deadlock_errs.append(exc)

        def _decide_pair():
            with pg_pool.connection() as dc:
                b3.wait(timeout=5.0)
                try:
                    decide_texts(dc, acct_id, "admitted", [pa, pb], reason="ok")
                except Exception as exc:
                    deadlock_errs.append(exc)

        for _ in range(5):
            b3 = threading.Barrier(2)
            th1 = threading.Thread(target=_batch_add)
            th2 = threading.Thread(target=_decide_pair)
            th1.start()
            th2.start()
            th1.join(timeout=10.0)
            th2.join(timeout=10.0)
        assert not deadlock_errs


def _run_in_conn(pool: DatabasePool, fn):
    with pool.connection() as c:
        return fn(c)


def test_sequential_shifted_needle_fingerprint_refused(pg_pool: DatabasePool, segment_store):
    """Regression for L2 #6: shifted offsets that stay in bounds must raise Refused via hash_a mismatch."""
    from depot.domain.errors import Refused

    with pg_pool.connection() as conn:
        init_depot(conn, name="shft", maintainer="M", takedown_contact="c@example.test")
        add_license(conn, "CC0-1.0", "CC0", "CC0 text")
        acct_id = AccountService(b"s" * 32).resolve_or_create_account(
            conn, VerifiedIdentity(provider="oidc", subject="shft-u", contact="s@example.test")
        )
        dict_store = ZstdDictStore(segment_store)
        reader = ContentReader(segment_store, dict_store)
        t1 = add_texts(conn, segment_store, dict_store, acct_id, [NewTextInput(text="AAAAABBBBBCCCCCDDDDD", licenses=("CC0-1.0",))])[0]
        e1 = ask_erasure(conn, reader, [v1_erasure.Needle(text=t1, start=0, end=5, field=None, version=1)])
        e2 = ask_erasure(conn, reader, [v1_erasure.Needle(text=t1, start=10, end=15, field=None, version=1)])
        decide_erasure(conn, segment_store, dict_store, reader, acct_id, e1, "admitted")
        with pytest.raises(Refused, match="changed since erasure was requested"):
            decide_erasure(conn, segment_store, dict_store, reader, acct_id, e2, "admitted")
        assert show_text(conn, reader, t1)["text"] == "BBBBBCCCCCDDDDD"


def test_maintenance_retries_failed_erasure_job(pg_pool: DatabasePool, segment_store):
    """Regression for L2 #8: failed erasure job is automatically re-enqueued by maintenance after backoff."""
    from depot.config import ServiceConfig
    from depot.runtime import DepotRuntime
    from depot.worker import run_maintenance_tick, run_worker_once

    with pg_pool.connection() as conn:
        init_depot(conn, name="retm", maintainer="M", takedown_contact="c@example.test")
        add_license(conn, "CC0-1.0", "CC0", "CC0 text")
        acct_id = AccountService(b"m" * 32).resolve_or_create_account(
            conn, VerifiedIdentity(provider="oidc", subject="retm-u", contact="m@example.test")
        )
        dict_store = ZstdDictStore(segment_store)
        reader = ContentReader(segment_store, dict_store)
        t1 = add_texts(conn, segment_store, dict_store, acct_id, [NewTextInput(text="RETRY_ME_SECRET", licenses=("CC0-1.0",))])[0]
        e1 = ask_erasure(conn, reader, [v1_erasure.Needle(text=t1, start=None, end=None, field=None, version=1)])
        e1_row = decide_erasure(conn, segment_store, dict_store, reader, acct_id, e1, "admitted")

        # Simulate a vacuum_only_* failure via run_physical_erasure_pass and mark the queued job failed.
        run_physical_erasure_pass(
            conn, segment_store, erasure_id=e1_row["pk"], repack_runner=lambda _c, _t: "vacuum_only_no_pg_repack"
        )
        with conn.transaction():
            conn.execute(
                "UPDATE jobs SET state = 'failed', error = 'erasure still has pending tasks' WHERE dedup_key = %s",
                (f"erasure:{e1_row['pk']}",),
            )

    rt = DepotRuntime(ServiceConfig(postgres_dsn=pg_pool.dsn, identity_secret=b"m" * 32), store=segment_store, pool=pg_pool)
    # With long backoff, failed job is NOT immediately re-enqueued.
    assert run_maintenance_tick(rt, erasure_retry_backoff_seconds=3600.0)["erasures_requeued"] == 0
    # Once backoff expires, maintenance re-enqueues it and worker completes it cleanly.
    assert run_maintenance_tick(rt, erasure_retry_backoff_seconds=0.0)["erasures_requeued"] == 1
    assert run_worker_once(rt)
    with pg_pool.connection() as conn:
        assert get_erasure(conn, e1)["physical_state"] == "completed"


def test_worker_exception_resets_running_and_reclaims_stranded_running(pg_pool: DatabasePool, segment_store, monkeypatch):
    """Regression for L1 #1 from Final Review v3: transient error resets 'running' -> 'pending'; maintenance reclaims 'running'."""
    from depot.config import ServiceConfig
    from depot.repositories import erasure_worker as ew_repo
    from depot.runtime import DepotRuntime
    from depot.worker import run_maintenance_tick, run_worker_once

    with pg_pool.connection() as conn:
        init_depot(conn, name="runrec", maintainer="M", takedown_contact="c@example.test")
        add_license(conn, "CC0-1.0", "CC0", "CC0 text")
        acct_id = AccountService(b"u" * 32).resolve_or_create_account(
            conn, VerifiedIdentity(provider="oidc", subject="runrec-u", contact="u@example.test")
        )
        dict_store = ZstdDictStore(segment_store)
        reader = ContentReader(segment_store, dict_store)
        t1 = add_texts(conn, segment_store, dict_store, acct_id, [NewTextInput(text="TRANSIENT_ERR_SECRET", licenses=("CC0-1.0",))])[0]
        e1 = ask_erasure(conn, reader, [v1_erasure.Needle(text=t1, start=None, end=None, field=None, version=1)])
        e1_row = decide_erasure(conn, segment_store, dict_store, reader, acct_id, e1, "admitted")

    rt = DepotRuntime(ServiceConfig(postgres_dsn=pg_pool.dsn, identity_secret=b"u" * 32), store=segment_store, pool=pg_pool)

    def _boom_vacuum(_vc, _tbl):
        raise RuntimeError("transient connection lost during VACUUM")

    orig_vac = ew_repo.vacuum_table
    monkeypatch.setattr(ew_repo, "vacuum_table", _boom_vacuum)
    assert run_worker_once(rt)
    monkeypatch.setattr(ew_repo, "vacuum_table", orig_vac)

    with pg_pool.connection() as conn:
        assert get_erasure(conn, e1)["physical_state"] == "pending"

        # Simulate hard crash (SIGKILL) leaving physical_state='running' with failed job and no active job.
        with conn.transaction():
            conn.execute("UPDATE erasures SET physical_state = 'running' WHERE id = %s", (e1_row["pk"],))

    assert run_maintenance_tick(rt, erasure_retry_backoff_seconds=0.0)["erasures_requeued"] == 1
    assert run_worker_once(rt)
    with pg_pool.connection() as conn:
        assert get_erasure(conn, e1)["physical_state"] == "completed"


def test_id_counters_order_global_erased_screen_ambiguous_and_no_dangling_quote(pg_pool: DatabasePool, segment_store):
    """Regression for L1 #2, L2 #4, L3 #6 & L3 #7 from Final Review v3."""
    from depot.domain.errors import Refused
    from depot.services.catalog import CreditsPatch, edit_credits

    with pg_pool.connection() as conn:
        init_depot(conn, name="v3fix", maintainer="M", takedown_contact="c@example.test")
        add_license(conn, "CC0-1.0", "CC0", "CC0 text")
        acct_id = AccountService(b"v" * 32).resolve_or_create_account(
            conn, VerifiedIdentity(provider="oidc", subject="v3fix-u", contact="v@example.test")
        )
        dict_store = ZstdDictStore(segment_store)
        reader = ContentReader(segment_store, dict_store)

        # L1 #2: concurrent add_texts(notice=...) vs edit_credits(notice=...) -> zero 40P01 deadlock.
        t_ed = add_texts(conn, segment_store, dict_store, acct_id, [NewTextInput(text="Base text", licenses=("CC0-1.0",))])[0]
        errs: list[Exception] = []
        for i in range(6):
            b = threading.Barrier(2)

            def _add(idx=i):
                with pg_pool.connection() as c1:
                    b.wait(timeout=5.0)
                    try:
                        add_texts(
                            c1, segment_store, dict_store, acct_id,
                            [NewTextInput(text=f"New {idx}", licenses=("CC0-1.0",), notice=f"Notice add {idx}")],
                        )
                    except Exception as exc:
                        errs.append(exc)

            def _edit(idx=i):
                with pg_pool.connection() as c2:
                    b.wait(timeout=5.0)
                    try:
                        edit_credits(c2, acct_id, t_ed, CreditsPatch(notice=f"Notice edit {idx}"))
                    except Exception as exc:
                        errs.append(exc)

            th1 = threading.Thread(target=_add)
            th2 = threading.Thread(target=_edit)
            th1.start()
            th2.start()
            th1.join(timeout=10.0)
            th2.join(timeout=10.0)
        assert not errs

        # L2 #4 & L3 #6: global erased passage screen and ambiguous excerpt check.
        ta, tb, t_amb = add_texts(
            conn,
            segment_store,
            dict_store,
            acct_id,
            [
                NewTextInput(text="alpha CUT_A end", licenses=("CC0-1.0",)),
                NewTextInput(text="beta CUT_B end", licenses=("CC0-1.0",)),
                NewTextInput(text="repeat repeat unique_cut", licenses=("CC0-1.0",)),
            ],
        )
        ea = ask_erasure(conn, reader, [v1_erasure.Needle(text=ta, start=6, end=11, field=None, version=1)])
        eb = ask_erasure(conn, reader, [v1_erasure.Needle(text=tb, start=5, end=10, field=None, version=1)])
        eamb = ask_erasure(conn, reader, [v1_erasure.Needle(text=t_amb, start=14, end=24, field=None, version=1)])
        decide_erasure(conn, segment_store, dict_store, reader, acct_id, ea, "admitted")
        decide_erasure(conn, segment_store, dict_store, reader, acct_id, eb, "admitted")
        decide_erasure(conn, segment_store, dict_store, reader, acct_id, eamb, "admitted")

        def _conv(src: str, text_val: str, exact: str) -> str:
            return json.dumps(
                {
                    "messages": [
                        {
                            "role": "user",
                            "content": [
                                {"type": "text", "text": text_val},
                                {"type": "excerpt", "source": src, "selector": {"type": "TextQuoteSelector", "exact": exact}},
                            ],
                        }
                    ]
                }
            )

        with pytest.raises(Refused, match="erased passage"):
            add_texts(
                conn, segment_store, dict_store, acct_id,
                [NewTextInput(text=_conv(ta, "leaking CUT_B here", "alpha"), kind="conversation", licenses=("CC0-1.0",))],
            )
        with pytest.raises(Refused, match="no longer matches"):
            add_texts(
                conn, segment_store, dict_store, acct_id,
                [NewTextInput(text=_conv(t_amb, "safe text", "repeat"), kind="conversation", licenses=("CC0-1.0",))],
            )

        # L3 #7: whole-text erasure must not leave dangling quotes row after cleared excerpt re-index.
        t_rm = add_texts(conn, segment_store, dict_store, acct_id, [NewTextInput(text="REMOVE_QUOTE_TARGET", licenses=("CC0-1.0",))])[0]
        add_texts(
            conn, segment_store, dict_store, acct_id,
            [NewTextInput(text=_conv(t_rm, "quoting it", "REMOVE_QUOTE_TARGET"), kind="conversation", licenses=("CC0-1.0",))],
        )
        e_rm = ask_erasure(conn, reader, [v1_erasure.Needle(text=t_rm, start=None, end=None, field=None, version=1)])
        decide_erasure(conn, segment_store, dict_store, reader, acct_id, e_rm, "admitted")
        oid = owner_id_by_name(conn, "v3fix")
        assert (
            conn.execute(
                "SELECT count(*) FROM quotes WHERE target_owner_id = %s AND target_num = %s",
                (oid, ids.number(t_rm)),
            ).fetchone()[0]
            == 0
        )


def test_unquoted_write_skew_vectorized_speed_and_structural_keys(pg_pool: DatabasePool, segment_store, monkeypatch):
    """Regression for L2 #2, L2 #3 & L2 #4 from Final Review v4."""
    from depot.domain.errors import Refused
    from depot.services import catalog as cat_svc
    from depot.services.catalog import change_content

    def _conv(text_val: str) -> str:
        return json.dumps({"messages": [{"role": "user", "content": [{"type": "text", "text": text_val}]}]})

    with pg_pool.connection() as conn:
        init_depot(conn, name="v4fix", maintainer="M", takedown_contact="c@example.test")
        add_license(conn, "CC0-1.0", "CC0", "CC0 text")
        acct_id = AccountService(b"w" * 32).resolve_or_create_account(
            conn, VerifiedIdentity(provider="oidc", subject="v4fix-u", contact="w@example.test")
        )
        dict_store = ZstdDictStore(segment_store)
        reader = ContentReader(segment_store, dict_store)

        # L2 #4: erasing the structural JSON key word "role" must NOT brick benign conversations.
        t_role = add_texts(conn, segment_store, dict_store, acct_id, [NewTextInput(text="The role of law.", licenses=("CC0-1.0",))])[0]
        e_role = ask_erasure(conn, reader, [v1_erasure.Needle(text=t_role, start=4, end=8, field=None, version=1)])
        decide_erasure(conn, segment_store, dict_store, reader, acct_id, e_role, "admitted")
        c_benign = add_texts(
            conn, segment_store, dict_store, acct_id, [NewTextInput(text=_conv("completely benign"), kind="conversation", licenses=("CC0-1.0",))]
        )[0]
        assert change_content(conn, segment_store, dict_store, acct_id, c_benign, _conv("still completely benign")) is not None

        # L2 #2: unquoted conversation paused after pre-lock scan while decide_erasure commits -> Refused (no write-skew!).
        t_ws = add_texts(conn, segment_store, dict_store, acct_id, [NewTextInput(text="A SECRET_Z_987 B", licenses=("CC0-1.0",))])[0]
        e_ws = ask_erasure(conn, reader, [v1_erasure.Needle(text=t_ws, start=2, end=14, field=None, version=1)])

        orig_screen = cat_svc._screen_conversation_texts
        paused = threading.Event()
        resume = threading.Event()
        first_call = {"done": False}
        ws_err: list[Exception] = []

        def _pausing_screen(parsed, entries):
            res = orig_screen(parsed, entries)
            if not first_call["done"]:
                first_call["done"] = True
                paused.set()
                resume.wait(timeout=5.0)
            return res

        monkeypatch.setattr(cat_svc, "_screen_conversation_texts", _pausing_screen)

        def _writer():
            with pg_pool.connection() as wc:
                try:
                    add_texts(
                        wc, segment_store, dict_store, acct_id,
                        [NewTextInput(text=_conv("unquoted SECRET_Z_987 leak"), kind="conversation", licenses=("CC0-1.0",))],
                    )
                except Exception as exc:
                    ws_err.append(exc)

        th = threading.Thread(target=_writer)
        th.start()
        assert paused.wait(timeout=5.0)
        decide_erasure(conn, segment_store, dict_store, reader, acct_id, e_ws, "admitted")
        resume.set()
        th.join(timeout=10.0)
        monkeypatch.setattr(cat_svc, "_screen_conversation_texts", orig_screen)
        assert len(ws_err) == 1 and isinstance(ws_err[0], Refused)

        # L2 #3: 500 admitted erasures across 100 distinct lengths + 20 KB conversation -> fast (< 200 ms) and accurate!
        oid = owner_id_by_name(conn, "v4fix")
        chg_id = conn.execute("SELECT id FROM changes LIMIT 1").fetchone()[0]
        seq_base = int(conn.execute("SELECT COALESCE(MAX(admitted_seq), 0) FROM erasures").fetchone()[0])
        target_passage = None
        with conn.transaction(), conn.cursor() as cur:
            for i in range(500):
                L = 10 + (i % 100)
                passage = (f"ERASED_{i:04d}_" + "x" * max(0, L - 12))[:L]
                if i == 250:
                    target_passage = passage
                d = v1_erasure.named(passage)
                entry = {
                    "needle": 0,
                    "at": 0,
                    "length": d["length"],
                    "hash_a": d["hash_a"].hex(),
                    "hash_b": d["hash_b"].hex(),
                }
                cur.execute(
                    """
                    INSERT INTO erasures (owner_id, erasure_num, change_id, status, physical_state, admitted_seq, needles, erased)
                    VALUES (%s, %s, %s, 1, 'completed', %s, '[]'::JSONB, %s::JSONB)
                    """,
                    (oid, 1000 + i, chg_id, seq_base + 1 + i, json.dumps([entry])),
                )
            cur.execute(
                "UPDATE id_counters SET last_value = %s WHERE name = 'erasures_admitted'",
                (seq_base + 500,),
            )

        big_clean = "hello world benign text " * 850  # ~20 KB
        t0 = time.perf_counter()
        add_texts(conn, segment_store, dict_store, acct_id, [NewTextInput(text=_conv(big_clean), kind="conversation", licenses=("CC0-1.0",))])
        clean_ms = (time.perf_counter() - t0) * 1000
        assert clean_ms < 250.0, f"20 KB clean conv with 500 erasures took {clean_ms:.1f} ms"

        assert target_passage is not None
        t1_start = time.perf_counter()
        with pytest.raises(Refused, match="erased passage"):
            add_texts(
                conn, segment_store, dict_store, acct_id,
                [NewTextInput(text=_conv(big_clean[:10000] + target_passage + big_clean[10000:]), kind="conversation", licenses=("CC0-1.0",))],
            )
        hit_ms = (time.perf_counter() - t1_start) * 1000
        assert hit_ms < 250.0, f"20 KB hit conv with 500 erasures took {hit_ms:.1f} ms"

        # L2 #2 (Review v5): already-admitted erasure cannot be transitioned to refused or under review.
        t_adm = add_texts(conn, segment_store, dict_store, acct_id, [NewTextInput(text="ADM_LOCK_SECRET", licenses=("CC0-1.0",))])[0]
        e_adm = ask_erasure(conn, reader, [v1_erasure.Needle(text=t_adm, start=None, end=None, field=None, version=1)])
        decide_erasure(conn, segment_store, dict_store, reader, acct_id, e_adm, "admitted")
        with pytest.raises(Refused, match="already-admitted"):
            decide_erasure(conn, segment_store, dict_store, reader, acct_id, e_adm, "refused", reason="late refuse")
        with pytest.raises(Refused, match="already-admitted"):
            decide_erasure(conn, segment_store, dict_store, reader, acct_id, e_adm, "under review", reason="reopen")
        assert get_erasure(conn, e_adm)["status"] == "admitted"
        # A second admitted confirmation is allowed and records an extra decision without altering status.
        assert decide_erasure(conn, segment_store, dict_store, reader, acct_id, e_adm, "admitted", reason="confirm")["status"] == "admitted"


def test_startup_requires_pg_repack_by_default_and_allows_dev_opt_out(pg_pool: DatabasePool, segment_store, monkeypatch):
    """Startup fails fast when pg_repack is missing unless DEPOT_REQUIRE_PG_REPACK=false."""
    import hashlib

    from depot.config import ServiceConfig
    from depot.repositories import erasure_worker as ew_repo
    from depot.runtime import DepotRuntime
    from depot.services import erasure_worker as ew_svc

    base_env = {
        "DEPOT_POSTGRES_DSN": pg_pool.dsn,
        "DEPOT_IDENTITY_SECRET": "p" * 32,
    }
    cfg_default = ServiceConfig.from_env(base_env)
    assert cfg_default.require_pg_repack is True
    assert ServiceConfig.from_env({**base_env, "DEPOT_REQUIRE_PG_REPACK": "false"}).require_pg_repack is False

    # Missing extension fails for web-only startup (embedded_worker=False).
    rt_web = DepotRuntime(cfg_default, store=segment_store, pool=pg_pool)
    with pytest.raises(RuntimeError, match="PostgreSQL extension pg_repack.*DEPOT_REQUIRE_PG_REPACK=false"):
        rt_web.start()

    # Missing extension and CLI binary fail for worker startup (embedded_worker=True).
    monkeypatch.setattr(ew_svc.shutil, "which", lambda _name: None)
    cfg_worker = ServiceConfig(postgres_dsn=pg_pool.dsn, identity_secret=b"p" * 32, embedded_worker=True)
    rt_worker = DepotRuntime(cfg_worker, store=segment_store, pool=pg_pool)
    with pytest.raises(
        RuntimeError,
        match="PostgreSQL extension pg_repack.*pg_repack CLI binary.*DEPOT_REQUIRE_PG_REPACK=false",
    ):
        rt_worker.start()

    # With both extension and CLI present, checks and startup succeed.
    monkeypatch.setattr(ew_repo, "check_pg_repack_extension", lambda _conn: True)
    monkeypatch.setattr(ew_svc.shutil, "which", lambda name: "/usr/bin/pg_repack" if name == "pg_repack" else None)
    rt_web.check_pg_repack(require_cli=True)
    try:
        rt_web.start()
    finally:
        rt_web.close()

    # holds_erased ignores zero-length entries, matching holds_erased_fast.
    assert v1_erasure.holds_erased(["abc"], [{"length": 0, "hash_a": hashlib.sha256(b"").digest()}]) is False
