"""Texts reserved for testing: held apart in every snapshot, never in what a snapshot is made with."""

import itertools
import uuid

import psycopg
import pytest
from fastapi.testclient import TestClient

from depot.adapters import LocalSegmentStore
from depot.config import ServiceConfig
from depot.controllers.http import create_app
from depot.domain import erasure as v1_erasure
from depot.domain import policy
from depot.domain.errors import Refused
from depot.domain.status import status_to_int
from depot.ports import VerifiedIdentity
from depot.repositories.changes import advance_commit_seq
from depot.repositories.database import DatabasePool, apply_migrations
from depot.repositories.lookups import add_license, init_depot
from depot.repositories.segment_dicts import ZstdDictStore
from depot.repositories.segment_reader import ContentReader
from depot.runtime import DepotRuntime
from depot.services.accounts import AccountService
from depot.services.catalog import NewTextInput, add_texts, decide_texts, show_text
from depot.services.erasures import ask_erasure, decide_erasure
from depot.services.follow_feed import feed_changes, feed_head, feed_parts
from depot.services.follow_sync import pull_from_upstream
from depot.services.snapshot_freeze import freeze_snapshot
from depot.services.snapshots import RESERVED_PART, create_snapshot, get_snapshot_sets

STATUSES = ("under review", "admitted", "refused", "reserved for testing")
SECRET = b"reserved-test-secret-32-bytes-ok"


def _setup(conn, store, name="up"):
    init_depot(conn, name=name, maintainer="Maintainer", takedown_contact="contact@example.test")
    add_license(conn, "CC0-1.0", "CC0 1.0", "Full CC0 public domain text.")
    add_license(conn, "MIT", "MIT License", "Full MIT license text.")
    account = AccountService(SECRET).resolve_or_create_account(
        conn, VerifiedIdentity(provider="oidc", subject=f"sub-{name}", contact=f"{name}@example.test")
    )
    dict_store = ZstdDictStore(store)
    return account, dict_store, ContentReader(store, dict_store)


def _make_runtime(pg_dsn, store, pg_pool):
    config = ServiceConfig(
        postgres_dsn=pg_dsn,
        identity_secret=SECRET,
        cookie_secure=False,
        require_pg_repack=False,
        public_url="http://127.0.0.1:8000",
        allowed_hosts=frozenset({"testserver"}),
    )
    return DepotRuntime(config, store=store, pool=pg_pool)


def test_the_status_of_every_sequence_of_decisions_is_the_same_decided_at_once_or_one_by_one():
    """The status kept on a text, changed at each decision, is the one its decisions give when read together."""
    for length in range(1, 5):
        for sequence in itertools.product(STATUSES, repeat=length):
            decisions = [
                {"status": s, "reason": policy.review_again(None) if s == "under review" else None} for s in sequence
            ]
            kept = status_to_int("under review")
            for one in decisions:
                kept = policy.combine_status(kept, status_to_int(one["status"]), one["reason"])
            assert kept == status_to_int(policy.status(decisions)), sequence


@pytest.mark.parametrize(
    ("sequence", "status"),
    [
        (["reserved for testing", "admitted"], "reserved for testing"),
        (["admitted", "reserved for testing"], "reserved for testing"),
        (["reserved for testing", "under review", "admitted"], "admitted"),
        (["reserved for testing", "refused"], "refused"),
        (["refused", "reserved for testing"], "refused"),
    ],
)
def test_only_a_text_put_back_under_review_leaves_its_reservation(sequence, status):
    decisions = [{"status": s, "reason": policy.review_again(None) if s == "under review" else None} for s in sequence]
    assert policy.status(decisions) == status
    assert policy.admitted(decisions) == (status == "admitted")


class _InProcess:
    """A follow transport that asks an upstream depot's pool directly."""

    def __init__(self, pool, reader):
        self.pool, self.reader = pool, reader

    def head(self):
        with self.pool.connection() as conn:
            return feed_head(conn)

    def changes(self, *, since_seq, limit):
        with self.pool.connection() as conn:
            return feed_changes(conn, since_seq=since_seq, limit=limit)

    def parts(self, keys):
        with self.pool.connection() as conn:
            return feed_parts(conn, self.reader, keys)


def test_a_snapshot_holds_reserved_texts_apart_and_a_follower_gets_them_so(pg_dsn, pg_admin_dsn, pg_pool, tmp_path):
    store = LocalSegmentStore(tmp_path / "segs")
    rt = _make_runtime(pg_dsn, store, pg_pool)
    with pg_pool.connection() as conn:
        acct, _dict, reader = _setup(conn, store)
        add_license(conn, "CC-BY-NC-4.0", "CC BY-NC 4.0", "Full CC BY-NC 4.0 text.")
        trained, reserved, unlicensed = add_texts(
            conn,
            store,
            rt.dict_store,
            acct,
            [
                NewTextInput(text="A text to train on.", licenses=("CC0-1.0",)),
                NewTextInput(text="A text to measure with.", licenses=("MIT",)),
                NewTextInput(text="A text without an allowed license.", licenses=("CC-BY-NC-4.0",)),
            ],
        )
        decide_texts(conn, acct, "admitted", [trained], reason="ok")
        decide_texts(conn, acct, "reserved for testing", [reserved], reason="kept to measure")
        decide_texts(conn, acct, "admitted", [reserved], reason="a second person admits it")
        with pytest.raises(Refused, match="no allowed license"):
            decide_texts(conn, acct, "reserved for testing", [unlicensed], reason="kept to measure")
        assert show_text(conn, reader, reserved)["status"] == "reserved for testing"

        erasure = ask_erasure(conn, reader, [v1_erasure.Needle(text=trained, start=0, end=1, field=None, version=1)])
        with pytest.raises(Refused, match="never reserved"):
            decide_erasure(conn, store, rt.dict_store, reader, acct, erasure, "reserved for testing")

        snap = create_snapshot(conn, acct, note="with a reserved text")
        assert snap["texts"] == 1
        assert snap["summary"]["reserved"] == [1, len("A text to measure with."), len("A text to measure with.")]
        assert [(p, len(bm)) for p, _o, _b, bm in get_snapshot_sets(conn, snap["id"])] == [(0, 1)]
        assert [(p, len(bm)) for p, _o, _b, bm in get_snapshot_sets(conn, snap["id"], RESERVED_PART)] == [(1, 1)]

    with TestClient(create_app(rt)) as client:

        def read(route):
            answer = client.post(f"/v1/snapshots/{snap['id']}/{route}", json={"limit": 10})
            assert answer.status_code == 200, answer.text
            return [entry["id"] for entry in answer.json()["entries"]]

        def everything_but_the_reserved_listing():
            assert read("listing") == [trained]
            assert read("reserved-listing") == [reserved]
            assert client.get(f"/v1/snapshots/{snap['id']}/listing-size").json()["entries"] == 1
            assert [e["id"] for e in client.get(f"/v1/snapshots/{snap['id']}/sample?points=10").json()] == [trained]
            ids = {"ids": [trained, reserved]}
            assert client.post(f"/v1/snapshots/{snap['id']}/held", json=ids).json() == [trained]
            assert list(client.post(f"/v1/snapshots/{snap['id']}/texts", json=ids).json()) == [trained]

        everything_but_the_reserved_listing()
        with pg_pool.connection() as conn:
            freeze_snapshot(conn, store, snap["id"])
        everything_but_the_reserved_listing()

    follower_db = f"follower_{uuid.uuid4().hex[:10]}"
    with psycopg.connect(pg_admin_dsn, autocommit=True) as admin:
        admin.execute(f'CREATE DATABASE "{follower_db}"')
    follower = DatabasePool(f"{pg_admin_dsn.rsplit('/', 1)[0]}/{follower_db}", min_size=1, max_size=2)
    try:
        with pg_pool.connection() as conn:
            advance_commit_seq(conn)
        with follower.connection() as fconn:
            apply_migrations(fconn)
            f_store = LocalSegmentStore(tmp_path / "follower")
            _f_acct, f_dict, f_reader = _setup(fconn, f_store, name="follower")
            pull_from_upstream(fconn, f_store, f_dict, _InProcess(pg_pool, reader))
            assert show_text(fconn, f_reader, reserved)["status"] == "reserved for testing"
            assert [len(bm) for *_, bm in get_snapshot_sets(fconn, snap["id"])] == [1]
            assert [len(bm) for *_, bm in get_snapshot_sets(fconn, snap["id"], RESERVED_PART)] == [1]
    finally:
        follower.close()
        with psycopg.connect(pg_admin_dsn, autocommit=True) as admin:
            admin.execute(f'DROP DATABASE IF EXISTS "{follower_db}" WITH (FORCE)')


def test_a_snapshot_whose_reserved_part_changed_no_longer_reads(pg_pool, tmp_path):
    store = LocalSegmentStore(tmp_path / "segs")
    with pg_pool.connection() as conn:
        acct, dict_store, _reader = _setup(conn, store)
        trained, reserved = add_texts(
            conn,
            store,
            dict_store,
            acct,
            [NewTextInput(text="Trained.", licenses=("CC0-1.0",)), NewTextInput(text="Measured.", licenses=("CC0-1.0",))],
        )
        decide_texts(conn, acct, "admitted", [trained], reason="ok")
        decide_texts(conn, acct, "reserved for testing", [reserved], reason="kept to measure")
        snap = create_snapshot(conn, acct)
        conn.execute("DELETE FROM snapshot_sets WHERE part = 1")
        with pytest.raises(Refused, match="digest"):
            get_snapshot_sets(conn, snap["id"])


def test_the_migration_that_adds_the_status_changes_nothing_run_again(pg_pool):
    with pg_pool.connection() as conn:
        checks = "SELECT conname, pg_get_constraintdef(oid) FROM pg_constraint WHERE conname LIKE '%status_check' ORDER BY 1"
        before = conn.execute(checks).fetchall()
        assert apply_migrations(conn) == []
        assert conn.execute(checks).fetchall() == before
        assert {name for name, definition in before if "3" in definition} == {
            "decisions_status_check",
            "texts_current_status_check",
            "texts_history_status_check",
        }
