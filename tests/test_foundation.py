"""Real integration tests for wic-depot v2 Milestone 1 (PostgreSQL + local/S3 SegmentStore)."""

import hashlib
import io
import threading
import uuid
from pathlib import Path

import psycopg
import pytest

from depot.adapters import S3Config, S3SegmentStore
from depot.domain import ids
from depot.ports import InvalidKey, PartNotFound, RangeOutOfBounds, SegmentNotFound, StoredObject, VersioningEnabledError, validate_key
from depot.repositories.changes import advance_commit_seq, current_commit_seq, record_change
from depot.repositories.counts import CountDelta, flush_count_deltas, read_counts, record_deltas
from depot.repositories.database import DEFAULT_MIGRATIONS_DIR, DatabasePool, MigrationChecksumMismatch, apply_migrations
from depot.repositories.segment_compactor import compact_staging, merge_l0_segments, stage_part, write_dedicated_segment
from depot.repositories.segment_dicts import ZstdDictStore
from depot.repositories.segment_reader import ContentReader


class CountingStore:
    """Thin pass-through wrapper that counts real read_range calls without mocking."""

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


def _seed_owner(conn: psycopg.Connection, name: str = "wpt") -> int:
    with conn.transaction():
        row = conn.execute(
            "INSERT INTO owners (name) VALUES (%s) ON CONFLICT (name) DO UPDATE SET name = EXCLUDED.name RETURNING id",
            (name,),
        ).fetchone()
    return int(row[0])


def _public_domain_samples() -> list[bytes]:
    base = (
        "The quick brown fox jumps over the lazy dog in a public domain library catalogue. "
        "Chapter one describes rivers, mountains, astronomy, botany, and civic archives in plain prose. "
    )
    return [f"Article {i:03d}: {base * 3} Section {i % 7}: notes on history and geography.\n".encode() for i in range(60)]


def test_migrations_idempotent_and_detect_checksum_mismatch(pg_dsn: str, tmp_path: Path):
    expected = sorted(p.name for p in DEFAULT_MIGRATIONS_DIR.glob("*.sql"))
    assert "0001_foundation.sql" in expected
    with psycopg.connect(pg_dsn) as conn:
        first = apply_migrations(conn)
        assert first == expected
        second = apply_migrations(conn)
        assert second == []

    # Copy migration and tamper with it to verify checksum mismatch refusal.
    bad_dir = tmp_path / "migrations"
    bad_dir.mkdir()
    (bad_dir / "0001_foundation.sql").write_text("-- tampered\n", encoding="utf-8")
    with psycopg.connect(pg_dsn) as conn:
        with pytest.raises(MigrationChecksumMismatch):
            apply_migrations(conn, migrations_dir=bad_dir)

    # Verify DatabasePool enables real PostgreSQL prepared statements on pooled connections.
    from depot.repositories.lookups import owner_names

    with DatabasePool(pg_dsn, min_size=1, max_size=2) as pool:
        with pool.connection() as conn:
            owner_names(conn)
            prepared = conn.execute("SELECT count(*) FROM pg_prepared_statements", prepare=False).fetchone()[0]
            assert int(prepared) > 0


@pytest.mark.parametrize("bad_key", ["", "/leading", "trailing/", "../escape", "a/../b", "a//b", "a\\b", "a\x00b"])
def test_validate_key_rejects_unsafe_keys(bad_key: str):
    with pytest.raises(InvalidKey):
        validate_key(bad_key)


def test_segment_store_contract(segment_store):
    payload = b"0123456789abcdefghijklmnopqrstuvwxyz"
    expected_sha = hashlib.sha256(payload).digest()

    assert not segment_store.exists("segments/l0/one.pack")
    with pytest.raises(SegmentNotFound):
        segment_store.read_range("segments/l0/one.pack", 0, 4)

    stored = segment_store.put("segments/l0/one.pack", payload)
    assert stored == StoredObject("segments/l0/one.pack", len(payload), expected_sha)
    assert segment_store.exists("segments/l0/one.pack")

    stream_payload = b"streamed-segment-content-" * 10
    stored_stream = segment_store.put("segments/l1/two.pack", io.BytesIO(stream_payload))
    assert stored_stream.byte_size == len(stream_payload)
    assert stored_stream.sha256 == hashlib.sha256(stream_payload).digest()

    assert segment_store.read_range("segments/l0/one.pack", 0, len(payload)) == payload
    assert segment_store.read_range("segments/l0/one.pack", 10, 6) == b"abcdef"
    assert segment_store.read_range("segments/l0/one.pack", 5, 0) == b""

    with pytest.raises(RangeOutOfBounds):
        segment_store.read_range("segments/l0/one.pack", -1, 4)
    with pytest.raises(RangeOutOfBounds):
        segment_store.read_range("segments/l0/one.pack", 0, -1)
    with pytest.raises(RangeOutOfBounds):
        segment_store.read_range("segments/l0/one.pack", len(payload) - 2, 10)

    assert segment_store.list_keys("segments/l0/") == ["segments/l0/one.pack"]
    assert segment_store.list_keys("segments/") == ["segments/l0/one.pack", "segments/l1/two.pack"]

    segment_store.delete("segments/l0/one.pack")
    assert not segment_store.exists("segments/l0/one.pack")
    # Deleting again must be idempotent.
    segment_store.delete("segments/l0/one.pack")
    with pytest.raises(SegmentNotFound):
        segment_store.read_range("segments/l0/one.pack", 0, 1)


def test_s3_auto_creates_missing_bucket_and_streams_multipart(s3_endpoint):
    from depot.adapters import S3Config, S3SegmentStore
    from depot.config import ServiceConfig, build_segment_store

    endpoint, access_key, secret_key, _bucket = s3_endpoint
    fresh_bucket = f"autocreate-{uuid.uuid4().hex[:10]}"
    cfg = ServiceConfig(
        postgres_dsn="postgresql://unused",
        identity_secret=b"s" * 32,
        segment_backend="s3",
        s3_config=S3Config(
            endpoint_url=endpoint,
            bucket=fresh_bucket,
            access_key=access_key,
            secret_key=secret_key,
            multipart_threshold=6 << 20,
        ),
        s3_auto_create_bucket=True,
    )
    store = build_segment_store(cfg)
    assert isinstance(store, S3SegmentStore)
    assert store.list_keys() == []

    # Stream > part_size through a BinaryIO without buffering whole stream via .read().
    class _ChunkedStream:
        def __init__(self, data: bytes):
            self._buf = io.BytesIO(data)
            self.max_read_arg = 0

        def read(self, n: int = -1) -> bytes:
            if n == -1:
                raise AssertionError("S3SegmentStore.put must not call unbounded data.read()")
            self.max_read_arg = max(self.max_read_arg, n)
            return self._buf.read(n)

    payload = (b"0123456789ABCDEF" * 64) * (6 * 1024)  # 6 MiB > 5 MiB part_size
    stream = _ChunkedStream(payload)
    stored = store.put("segments/dedicated/streamed.pack", stream)
    assert stored.byte_size == len(payload)
    assert stored.sha256 == hashlib.sha256(payload).digest()
    assert stream.max_read_arg <= (6 << 20)
    assert store.read_range("segments/dedicated/streamed.pack", 0, len(payload)) == payload


def test_content_reader_invalidation_epoch_blocks_stale_fill(pg_pool: DatabasePool, segment_store):
    from depot.repositories.lookups import add_license, init_depot
    from depot.repositories.segment_dicts import ZstdDictStore
    from depot.repositories.segment_reader import ContentReader
    from depot.services.accounts import AccountService
    from depot.ports import VerifiedIdentity
    from depot.services.catalog import NewTextInput, add_texts
    from depot.domain import ids

    with pg_pool.connection() as conn:
        init_depot(conn, name="epoch", maintainer="M", takedown_contact="c@example.test")
        add_license(conn, "CC0-1.0", "CC0", "CC0 text")
        accts = AccountService(b"e" * 32)
        aid = accts.resolve_or_create_account(conn, VerifiedIdentity(provider="oidc", subject="s", contact="e@example.test"))
        tid = add_texts(conn, segment_store, ZstdDictStore(segment_store), aid, [NewTextInput(text="secret payload", licenses=("CC0-1.0",))])[0]
        owner_id = conn.execute("SELECT id FROM owners WHERE name = 'epoch'").fetchone()[0]
        t_num = ids.number(tid)
        sha = bytes.fromhex(conn.execute("SELECT parts->0->>'hash' FROM content_versions WHERE owner_id = %s AND text_num = %s", (owner_id, t_num)).fetchone()[0])

        reader = ContentReader(segment_store, ZstdDictStore(segment_store))
        orig_decompress = reader.dict_store.decompress

        def _race_decompress(*args, **kwargs):
            reader.invalidate_text(owner_id, t_num)
            return orig_decompress(*args, **kwargs)

        reader.dict_store.decompress = _race_decompress
        got = reader.read_part(conn, owner_id, t_num, sha)
        assert got == b"secret payload"
        # Stale in-flight read must NOT repopulate cache after invalidate_text fired.
        assert (owner_id, t_num, sha) not in reader._cache


def test_s3_assert_versioning_disabled(s3_endpoint):
    endpoint, access_key, secret_key, bucket = s3_endpoint
    store = S3SegmentStore(
        S3Config(endpoint_url=endpoint, bucket=bucket, access_key=access_key, secret_key=secret_key)
    )
    store.assert_versioning_disabled()

    versioned_bucket = f"versioned-{uuid.uuid4().hex[:8]}"
    store._client.create_bucket(Bucket=versioned_bucket)
    try:
        store._client.put_bucket_versioning(
            Bucket=versioned_bucket,
            VersioningConfiguration={"Status": "Enabled"},
        )
        versioned_store = S3SegmentStore(
            S3Config(
                endpoint_url=endpoint,
                bucket=versioned_bucket,
                access_key=access_key,
                secret_key=secret_key,
            )
        )
        with pytest.raises(VersioningEnabledError):
            versioned_store.assert_versioning_disabled()
    finally:
        # Clean up test bucket.
        store._client.put_bucket_versioning(
            Bucket=versioned_bucket,
            VersioningConfiguration={"Status": "Suspended"},
        )
        store._client.delete_bucket(Bucket=versioned_bucket)


def test_staging_compaction_coalescing_dict_and_dedicated_media(pg_pool: DatabasePool, segment_store):
    counting = CountingStore(segment_store)
    dict_store = ZstdDictStore(counting)
    samples = _public_domain_samples()

    with pg_pool.connection() as conn:
        owner_id = _seed_owner(conn)
        with pytest.raises(ValueError):
            dict_store.train_and_store(conn, samples, source_note="   ")
        dict_id = dict_store.train_and_store(
            conn,
            samples,
            source_note="synthetic public-domain test fixtures",
            dict_size=8192,
        )

        # Stage 20 parts whose export_keys are naturally shuffled relative to text_num.
        parts: dict[tuple[int, int, bytes], tuple[int, bytes]] = {}
        with conn.transaction():
            with conn.cursor() as cur:
                for text_num in range(1, 21):
                    text_id = ids.make("wpt", text_num)
                    ek = ids.export_key(text_id)
                    raw = samples[text_num]
                    sha, raw_len = stage_part(
                        cur,
                        owner_id=owner_id,
                        text_num=text_num,
                        export_key=ek,
                        raw_data=raw,
                        codec="zstd",
                        dict_store=dict_store,
                        dict_id=dict_id,
                        conn_for_dict=conn,
                    )
                    assert raw_len == len(raw)
                    # Duplicate staging for the same (owner_id, text_num, sha256) must reuse the part.
                    sha2, raw_len2 = stage_part(
                        cur,
                        owner_id=owner_id,
                        text_num=text_num,
                        export_key=ek,
                        raw_data=raw,
                        codec="zstd",
                        dict_store=dict_store,
                        dict_id=dict_id,
                        conn_for_dict=conn,
                    )
                    assert (sha2, raw_len2) == (sha, raw_len)
                    parts[(owner_id, text_num, sha)] = (ek, raw)

        # Read from staging using a fresh cold ZstdDictStore + ContentReader.
        cold_reader = ContentReader(counting, ZstdDictStore(counting))
        got_staged = cold_reader.read_batch(conn, list(parts.keys()))
        for key, (_ek, raw) in parts.items():
            assert got_staged[key] == raw

        # Compact staging into export_key-sorted L0 segment.
        created = compact_staging(conn, counting)
        assert len(created) == 1
        assert conn.execute("SELECT count(*) FROM content_staging").fetchone()[0] == 0

        # Verify stored offsets follow export_key ascending order.
        loc_order = conn.execute(
            """
            SELECT export_key, byte_offset
            FROM content_locations
            WHERE storage = 'segment' AND segment_id = %s
            ORDER BY byte_offset
            """,
            (created[0],),
        ).fetchall()
        eks = [int(row[0]) for row in loc_order]
        assert eks == sorted(eks)

        # A fresh ContentReader must coalesce all 20 adjacent parts into ONE read_range call.
        counting.read_calls.clear()
        fresh_dict_store = ZstdDictStore(counting)
        fresh_reader = ContentReader(counting, fresh_dict_store)
        ordered_keys = [k for k, _ in sorted(parts.items(), key=lambda kv: kv[1][0])]
        got_seg = fresh_reader.read_batch(conn, ordered_keys)
        seg_reads = [call for call in counting.read_calls if call[0].startswith("segments/l0/")]
        assert len(seg_reads) == 1
        for key, (_ek, raw) in parts.items():
            assert got_seg[key] == raw

        # Cache invalidation drops entries cleanly and subsequent reads still succeed.
        first_key = ordered_keys[0]
        fresh_reader.invalidate_text(first_key[0], first_key[1])
        fresh_reader.clear_cache()
        assert fresh_reader.read_part(conn, *first_key) == parts[first_key][1]

        # Missing part raises typed PartNotFound.
        with pytest.raises(PartNotFound):
            fresh_reader.read_part(conn, owner_id, 999999, b"\x00" * 32)

        # Dedicated large-media segment (codec='none').
        media_bytes = b"\x00\x01\x02MEDIA" * 4096
        media_ek = ids.export_key("wpt-500")
        media_sha, media_len, media_seg_id = write_dedicated_segment(
            conn,
            counting,
            owner_id=owner_id,
            text_num=500,
            export_key=media_ek,
            data=media_bytes,
            codec="none",
        )
        assert media_len == len(media_bytes)
        is_dedicated = conn.execute("SELECT dedicated FROM segments WHERE id = %s", (media_seg_id,)).fetchone()[0]
        assert is_dedicated is True
        assert fresh_reader.read_part(conn, owner_id, 500, media_sha) == media_bytes


def test_l0_to_l1_merge_sorts_ranges_and_deletes_old_segments(pg_pool: DatabasePool, segment_store):
    dict_store = ZstdDictStore(segment_store)
    expected: dict[tuple[int, int, bytes], tuple[int, bytes]] = {}
    old_keys: list[str] = []

    with pg_pool.connection() as conn:
        owner_id = _seed_owner(conn)
        # Create 16 separate L0 segments (each with 2 parts).
        for batch in range(16):
            with conn.transaction():
                with conn.cursor() as cur:
                    for offset in range(2):
                        text_num = batch * 2 + offset + 1
                        ek = ids.export_key(ids.make("wpt", text_num))
                        raw = f"merge-item-{text_num}-" .encode() * 40
                        sha, _ = stage_part(
                            cur,
                            owner_id=owner_id,
                            text_num=text_num,
                            export_key=ek,
                            raw_data=raw,
                            codec="zstd",
                            dict_store=dict_store,
                        )
                        expected[(owner_id, text_num, sha)] = (ek, raw)
            created = compact_staging(conn, segment_store)
            assert len(created) == 1
            old_key = conn.execute("SELECT object_key FROM segments WHERE id = %s", (created[0],)).fetchone()[0]
            old_keys.append(old_key)

        assert len(old_keys) == 16
        # Below threshold: no merge.
        assert merge_l0_segments(conn, segment_store, min_l0_count=17) == []

        # At threshold: merge into L1 segments sorted by export_key.
        l1_ids = merge_l0_segments(conn, segment_store, min_l0_count=16, target_bytes=4096)
        assert len(l1_ids) >= 1

        # Old L0 segments must be marked deleted and physically removed from the store.
        states = conn.execute(
            "SELECT state FROM segments WHERE object_key = ANY(%s)", (old_keys,)
        ).fetchall()
        assert all(row[0] == "deleted" for row in states)
        for key in old_keys:
            assert not segment_store.exists(key)

        # Every L1 segment must hold keys in ascending export_key order across segments too.
        l1_ranges = conn.execute(
            """
            SELECT id, min_export_key, max_export_key
            FROM segments
            WHERE id = ANY(%s)
            ORDER BY min_export_key
            """,
            (l1_ids,),
        ).fetchall()
        for prev, curr in zip(l1_ranges, l1_ranges[1:]):
            assert int(prev[2]) <= int(curr[1])

        reader = ContentReader(segment_store, ZstdDictStore(segment_store))
        got = reader.read_batch(conn, list(expected.keys()))
        for key, (_ek, raw) in expected.items():
            assert got[key] == raw


def test_commit_seq_orders_late_mvcc_commits_without_skipping(pg_dsn: str):
    with psycopg.connect(pg_dsn) as setup_conn:
        apply_migrations(setup_conn)

    conn1 = psycopg.connect(pg_dsn, autocommit=False)
    conn2 = psycopg.connect(pg_dsn, autocommit=False)
    seq_conn = psycopg.connect(pg_dsn, autocommit=False)
    try:
        # Tx1 starts first and stays open.
        with conn1.cursor() as cur1:
            c1 = record_change(cur1, "add")

        # Tx2 starts later and commits while Tx1 is still open.
        with conn2.cursor() as cur2:
            c2 = record_change(cur2, "retag")
        conn2.commit()

        # Sequencer must NOT seal C2 while Tx1 holds pg_snapshot_xmin back.
        assert advance_commit_seq(seq_conn) == 0
        assert current_commit_seq(seq_conn) == 0

        # Now Tx1 commits; sequencer seals both with consecutive commit_seq values.
        conn1.commit()
        sealed = advance_commit_seq(seq_conn)
        assert sealed == 2
        assert current_commit_seq(seq_conn) == 2

        rows = seq_conn.execute(
            "SELECT id, commit_seq FROM changes ORDER BY commit_seq"
        ).fetchall()
        assert {int(r[0]) for r in rows} == {c1, c2}
        assert [int(r[1]) for r in rows] == [1, 2]

        # Re-running sequencer is a no-op.
        assert advance_commit_seq(seq_conn) == 0
    finally:
        conn1.close()
        conn2.close()
        seq_conn.close()


def test_concurrent_count_deltas_flush_exactly_and_prune_zero(pg_pool: DatabasePool):
    barrier = threading.Barrier(6)
    errors: list[BaseException] = []

    def worker(idx: int) -> None:
        try:
            with pg_pool.transaction() as conn, conn.cursor() as cur:
                barrier.wait(timeout=10)
                record_deltas(
                    cur,
                    [
                        CountDelta("status", "under_review", texts=10, characters=100, bytes=120),
                        CountDelta("tag", "book", texts=5 if idx % 2 == 0 else -5, characters=0, bytes=0),
                        CountDelta("tag", "essay", texts=1, characters=10, bytes=12),
                        CountDelta("tag", "zeroed", texts=0, characters=0, bytes=0),
                    ],
                )
        except BaseException as exc:
            errors.append(exc)

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(6)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=20)
    assert not errors

    with pg_pool.connection() as conn:
        pending = read_counts(conn, include_pending=True)
        assert pending["status"]["under_review"] == (60, 600, 720)
        assert "book" not in pending.get("tag", {})

        consumed = flush_count_deltas(conn)
        assert consumed == 18  # 3 non-zero deltas * 6 threads
        assert conn.execute("SELECT count(*) FROM count_deltas").fetchone()[0] == 0

        flushed = read_counts(conn)
        assert flushed["status"]["under_review"] == (60, 600, 720)
        assert flushed["tag"]["essay"] == (6, 60, 72)
        assert "book" not in flushed.get("tag", {})
        assert "zeroed" not in flushed.get("tag", {})

        # Negative delta bringing an existing row to zero prunes it from counts.
        with conn.transaction(), conn.cursor() as cur:
            record_deltas(cur, [CountDelta("tag", "essay", texts=-6, characters=-60, bytes=-72)])
        flush_count_deltas(conn)
        after = read_counts(conn, facets=["tag"])
        assert after == {}
