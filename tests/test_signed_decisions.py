"""Signed decisions and sealed contacts: a copy of a depot's database can be published, checked by anyone with the
depot's public key, and read by no one for its contacts."""

import json
import os
import subprocess
import sys
import uuid

import psycopg
import pytest
from fastapi.testclient import TestClient

from depot.adapters import LocalSegmentStore
from depot.config import ServiceConfig
from depot.controllers.http import create_app
from depot.domain.errors import Refused
from depot.domain.keys import DepotKeys, decision_message, verified
from depot.ports import VerifiedIdentity
from depot.repositories.changes import advance_commit_seq
from depot.repositories.database import DatabasePool, apply_migrations
from depot.repositories.lookups import add_license, init_depot
from depot.repositories.segment_dicts import ZstdDictStore
from depot.runtime import DepotRuntime
from depot.services.accounts import lookup_account_contacts
from depot.services.admin import migrate_database
from depot.services.catalog import NewTextInput, add_texts, decide_texts
from depot.services.email_otp import EmailOtpAuthProvider
from depot.services.follow_feed import feed_changes, feed_head, feed_parts
from depot.services.follow_sync import pull_from_upstream
from depot.worker import run_maintenance_tick

SECRET = b"signed-test-secret-32-bytes-ok!!"
OIDC_MAIL, CODE_MAIL = "zqoidc7310@example.test", "zqcode7311@example.test"


def test_a_key_pair_signs_what_only_its_public_key_verifies_and_seals_what_only_its_secret_opens():
    keys, other = DepotKeys(SECRET), DepotKeys(b"another secret")
    assert DepotKeys(SECRET).public_key == keys.public_key != other.public_key
    message = b"a decision"
    assert verified(keys.public_key, message, keys.sign(message))
    assert not verified(keys.public_key, message + b"!", keys.sign(message))
    assert not verified(other.public_key, message, keys.sign(message))
    first, second = keys.seal(OIDC_MAIL), keys.seal(OIDC_MAIL)
    assert first != second and OIDC_MAIL not in first
    assert keys.open(first) == keys.open(second) == OIDC_MAIL
    with pytest.raises(Refused):
        other.open(first)


def _runtime(pg_dsn, pg_pool, store, codes):
    config = ServiceConfig(
        postgres_dsn=pg_dsn,
        identity_secret=SECRET,
        cookie_secure=False,
        require_pg_repack=False,
        public_url="http://127.0.0.1:8000",
        allowed_hosts=frozenset({"testserver"}),
    )
    otp = EmailOtpAuthProvider(SECRET, sink=lambda address, code: codes.append(code))
    return DepotRuntime(config, store=store, pool=pg_pool, otp_provider=otp)


def _tables_holding(conn, value: str) -> list[str]:
    tables = [name for (name,) in conn.execute("SELECT tablename FROM pg_tables WHERE schemaname = 'public'")]
    return [
        name
        for name in tables
        if conn.execute(f'SELECT count(*) FROM "{name}" AS r WHERE r::text LIKE %s', (f"%{value}%",)).fetchone()[0]
    ]


class _InProcess:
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


def test_a_copy_of_a_depot_holds_no_readable_contact_and_its_decisions_check_against_its_public_key(
    pg_dsn, pg_admin_dsn, pg_pool, tmp_path
):
    store, codes = LocalSegmentStore(tmp_path / "segs"), []
    rt = _runtime(pg_dsn, pg_pool, store, codes)
    with pg_pool.connection() as conn:
        init_depot(conn, name="up", maintainer="Maintainer", takedown_contact="takedown@example.test")
        add_license(conn, "CC0-1.0", "CC0 1.0", "Full CC0 public domain text.")
        alice = rt.accounts.resolve_or_create_account(
            conn, VerifiedIdentity(provider="oidc", subject="alice", contact=OIDC_MAIL)
        )
        assert _tables_holding(conn, OIDC_MAIL) == []
        rt.otp.send_code(conn, CODE_MAIL)
        assert _tables_holding(conn, CODE_MAIL) == []  # while the code waits to be given back
        bob = rt.accounts.resolve_or_create_account(conn, rt.otp.verify_code(conn, CODE_MAIL, codes[-1]))
        assert _tables_holding(conn, CODE_MAIL) == []
        # A contact stored before contacts were sealed, and a decision made before decisions were signed.
        conn.execute("UPDATE account_links SET contact = %s WHERE account_id = %s", (OIDC_MAIL, alice))
        first, second = add_texts(
            conn,
            store,
            rt.dict_store,
            alice,
            [NewTextInput(text="One.", licenses=("CC0-1.0",)), NewTextInput(text="Two.", licenses=("CC0-1.0",))],
        )
        decide_texts(conn, alice, "admitted", [first], reason="checked")
        advance_commit_seq(conn)

        migrate_database(conn, keys=rt.keys)
        decide_texts(conn, bob, "refused", [second], reason="not what it says")
        assert run_maintenance_tick(rt)["sealed"] >= 1

        assert _tables_holding(conn, OIDC_MAIL) == _tables_holding(conn, CODE_MAIL) == []
        found = {c["contact"] for who in (alice, bob) for c in lookup_account_contacts(conn, who, by=alice, keys=rt.keys)}
        assert found == {OIDC_MAIL, CODE_MAIL}

    with TestClient(create_app(rt)) as client:
        public_key = client.get("/v1/about").json()["public_key"]
    assert public_key == rt.keys.public_key.hex()

    def verify(dsn, key=public_key):
        """The command, as anyone who holds a copy runs it: with no setting but the database."""
        env = {name: value for name, value in os.environ.items() if not name.startswith("DEPOT_")}
        ended = subprocess.run(
            [sys.executable, "-c", "import sys; from depot.controllers.cli import entry; sys.exit(entry())",
             "decisions", "verify", "--public-key", key],
            env=env | {"DEPOT_POSTGRES_DSN": dsn}, capture_output=True, text=True, timeout=60,
        )
        return ended.returncode, json.loads(ended.stdout) if ended.stdout else ended.stderr

    with pg_pool.connection() as conn:
        decisions = conn.execute("SELECT count(*) FROM decisions").fetchone()[0]
    assert verify(pg_dsn) == (0, {"verified": decisions, "failed": [], "unsigned": 0, "other_keys": 0})
    assert verify(pg_dsn, DepotKeys(b"another secret").public_key.hex())[1]["other_keys"] == decisions

    follower_db = f"follower_{uuid.uuid4().hex[:10]}"
    with psycopg.connect(pg_admin_dsn, autocommit=True) as admin:
        admin.execute(f'CREATE DATABASE "{follower_db}"')
    follower_dsn = f"{pg_admin_dsn.rsplit('/', 1)[0]}/{follower_db}"
    follower = DatabasePool(follower_dsn, min_size=1, max_size=2)
    try:
        with follower.connection() as fconn:
            apply_migrations(fconn)
            init_depot(fconn, name="follower", maintainer="M", takedown_contact="t@example.test")
            f_store = LocalSegmentStore(tmp_path / "f")
            pull_from_upstream(fconn, f_store, ZstdDictStore(f_store), _InProcess(pg_pool, rt.reader))
            assert _tables_holding(fconn, OIDC_MAIL) == _tables_holding(fconn, CODE_MAIL) == []
        assert verify(follower_dsn) == (0, {"verified": decisions, "failed": [], "unsigned": 0, "other_keys": 0})
    finally:
        follower.close()
        with psycopg.connect(pg_admin_dsn, autocommit=True) as admin:
            admin.execute(f'DROP DATABASE IF EXISTS "{follower_db}" WITH (FORCE)')

    last = "decision_num = (SELECT max(decision_num) FROM decisions)"
    with pg_pool.connection() as conn:
        kept = conn.execute(f"SELECT reason, status, account_id FROM decisions WHERE {last}").fetchone()
        for change in ("reason = 'something else'", "status = 1", f"account_id = {alice}"):
            conn.execute(f"UPDATE decisions SET {change} WHERE {last}")
            returned, report = verify(pg_dsn)
            assert returned == 1 and len(report["failed"]) == 1, change
            conn.execute(f"UPDATE decisions SET reason = %s, status = %s, account_id = %s WHERE {last}", kept)
            assert verify(pg_dsn)[0] == 0, change


def test_the_message_a_decision_is_signed_over_is_the_same_wherever_its_time_is_read():
    from datetime import UTC, datetime, timedelta, timezone

    made = datetime(2027, 1, 2, 15, 4, 5, 123456, tzinfo=UTC)
    fields = {"depot": "up", "number": 3, "account": "up:1", "status": 2, "reason": "why"}
    elsewhere = made.astimezone(timezone(timedelta(hours=5)))
    assert decision_message(made_at=made, **fields) == decision_message(made_at=elsewhere, **fields)
    assert decision_message(made_at=made, **fields) != decision_message(made_at=made, **fields | {"reason": None})
