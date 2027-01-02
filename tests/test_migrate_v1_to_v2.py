"""Integration test for Jalon 6: standalone SQLite v1-to-v2 transfer script."""

import hashlib
import importlib.util
import json
from compression import zstd
from pathlib import Path

import apsw
from pyroaring import BitMap

from depot.domain import ids, kinds as v1_kinds
from depot.domain.digest import digest_of
from depot.repositories.segment_dicts import ZstdDictStore
from depot.repositories.segment_reader import ContentReader
from depot.domain.keys import DepotKeys
from depot.services.accounts import lookup_account_contacts, lookup_decision_contacts
from depot.services.catalog import show_text
from depot.services.snapshots import get_snapshot, snapshot_texts

SCRIPT_PATH = Path(__file__).resolve().parents[1] / "tools" / "migrate_v1_to_v2.py"


def _load_migrator():
    spec = importlib.util.spec_from_file_location("migrate_v1_to_v2", SCRIPT_PATH)
    mod = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(mod)
    return mod


def _build_v1_sqlite(db_path: Path) -> dict:
    con = apsw.Connection(str(db_path))
    try:
        con.execute(
            """
            CREATE TABLE about_revisions (revision INTEGER, change INTEGER, name TEXT, maintainer TEXT, takedown_contact TEXT, upstream TEXT, format INTEGER);
            CREATE TABLE changes (id INTEGER PRIMARY KEY, kind TEXT, made_at TEXT);
            CREATE TABLE numbers (name TEXT PRIMARY KEY, last INTEGER);
            CREATE TABLE licenses (id TEXT PRIMARY KEY, name TEXT, text TEXT);
            CREATE TABLE kinds (id TEXT PRIMARY KEY, meaning TEXT, schema TEXT);
            CREATE TABLE notices (id TEXT PRIMARY KEY, change INTEGER, text TEXT);
            CREATE TABLE decisions (id TEXT PRIMARY KEY, change INTEGER, status TEXT, name TEXT, email TEXT, accepted INTEGER, made_at TEXT, reason TEXT);
            CREATE TABLE text_decisions (text TEXT, decision TEXT, change INTEGER);
            CREATE TABLE content_lists (id TEXT, version INTEGER, change INTEGER, kind TEXT, parts TEXT, length INTEGER, bytes INTEGER);
            CREATE TABLE parts (id TEXT, hash BLOB, change INTEGER, value BLOB);
            CREATE TABLE texts_revisions (
                id TEXT, revision INTEGER, change INTEGER, latest INTEGER, licenses TEXT, notice TEXT,
                title TEXT, authors TEXT, address TEXT, content_version INTEGER, scores TEXT,
                status TEXT, content_kind TEXT, content_length INTEGER, content_bytes INTEGER, current_tags TEXT
            );
            CREATE TABLE taggings (text TEXT, tag TEXT, joined_change INTEGER, left_change INTEGER, change INTEGER);
            CREATE TABLE text_scores (name TEXT, text TEXT, value REAL, content_version INTEGER);
            CREATE TABLE quotes (conversation TEXT, version INTEGER, text TEXT);
            CREATE TABLE erasures_revisions (id TEXT, revision INTEGER, change INTEGER, latest INTEGER, reason TEXT, decisions TEXT, needles TEXT, erased TEXT);
            CREATE TABLE snapshots (id TEXT PRIMARY KEY, change INTEGER, name TEXT, at_change INTEGER, made_at TEXT, origin TEXT, note TEXT, texts INTEGER, characters INTEGER, bytes INTEGER, digest TEXT, summary TEXT);
            CREATE TABLE snapshot_sets (snapshot TEXT, part INTEGER, owner TEXT, bound INTEGER, bitmap BLOB, texts INTEGER);
            CREATE TABLE pulls (depot TEXT, change INTEGER, upstream TEXT, upstream_change INTEGER);
            """
        )
        con.execute(
            "INSERT INTO about_revisions VALUES (1, 1, 'legacy', 'Legacy Maintainer', 'takedown@example.test', NULL, 16)"
        )
        for chg, kind in ((1, "init"), (2, "add"), (3, "decide"), (4, "snapshot"), (5, "edit"), (6, "erasure")):
            con.execute("INSERT INTO changes VALUES (?, ?, ?)", (chg, kind, f"2026-10-0{chg}T12:00:00Z"))
        for k in v1_kinds.starting_rows():
            con.execute("INSERT INTO kinds VALUES (?, ?, ?)", (k["id"], k["meaning"], k["schema"]))
        con.execute("INSERT INTO licenses VALUES ('CC0-1.0', 'CC0 1.0', 'Full CC0 public domain text.')")
        con.execute("INSERT INTO numbers VALUES ('texts', 3), ('decisions', 2), ('notices', 1), ('snapshots', 1), ('erasures', 1)")

        # Two decisions by the SAME (name, email) -> must deduplicate into ONE opaque account!
        con.execute(
            "INSERT INTO decisions VALUES ('legacy-1', 2, 'under review', 'Alice Martin', 'alice@example.org', 1, '2026-10-02T12:00:00Z', 'initial import')"
        )
        con.execute(
            "INSERT INTO decisions VALUES ('legacy-2', 3, 'admitted', 'Alice Martin', 'alice@example.org', 1, '2026-10-03T12:00:00Z', 'public domain ok')"
        )
        con.execute("INSERT INTO notices VALUES ('legacy-1', 2, 'Scanned from 19th-century edition.')")

        text1 = "First legacy public domain book text."
        text2 = "Second legacy text with revised title later."
        for num, body in ((1, text1), (2, text2)):
            raw = body.encode("utf-8")
            sha = hashlib.sha256(raw).digest()
            comp = zstd.compress(raw, level=3)
            tid = f"legacy-{num}"
            con.execute("INSERT INTO parts VALUES (?, ?, 2, ?)", (tid, sha, comp))
            con.execute(
                "INSERT INTO content_lists VALUES (?, 1, 2, 'plain', ?, ?, ?)",
                (tid, json.dumps([{"hash": sha.hex(), "length": len(body)}]), len(body), len(raw)),
            )
            con.execute("INSERT INTO text_decisions VALUES (?, 'legacy-1', 2)", (tid,))
            con.execute("INSERT INTO text_decisions VALUES (?, 'legacy-2', 3)", (tid,))

        # Text 1: single current revision.
        con.execute(
            "INSERT INTO texts_revisions VALUES ('legacy-1', 1, 2, 1, '[\"CC0-1.0\"]', 'legacy-1', 'Book One', '[\"Anon\"]', 'https://example.test/1', 1, NULL, 'admitted', 'plain', ?, ?, '[\"history\"]')",
            (len(text1), len(text1.encode("utf-8"))),
        )
        # Text 2: historical rev 1 + current rev 2 (title & tag mutated AFTER snapshot at change 4).
        con.execute(
            "INSERT INTO texts_revisions VALUES ('legacy-2', 1, 2, 0, '[\"CC0-1.0\"]', NULL, 'Book Two Old', NULL, NULL, 1, NULL, 'admitted', 'plain', ?, ?, NULL)",
            (len(text2), len(text2.encode("utf-8"))),
        )
        con.execute(
            "INSERT INTO texts_revisions VALUES ('legacy-2', 2, 5, 1, '[\"CC0-1.0\"]', NULL, 'Book Two New', NULL, NULL, 1, NULL, 'admitted', 'plain', ?, ?, '[\"modern\"]')",
            (len(text2), len(text2.encode("utf-8"))),
        )
        con.execute("INSERT INTO taggings VALUES ('legacy-1', 'history', 2, NULL, 2)")
        con.execute("INSERT INTO taggings VALUES ('legacy-2', 'oldtag', 2, 5, 5)")
        con.execute("INSERT INTO taggings VALUES ('legacy-2', 'modern', 5, NULL, 5)")
        con.execute("INSERT INTO text_scores VALUES ('quality', 'legacy-1', 0.95, 1)")

        # Canonical wpt-snapshot-1 digest with NUL byte inside plain_tagsets summary key (like real v1!).
        bm = BitMap([1, 2])
        bm.run_optimize()
        snap_digest = digest_of([(0, "legacy", 4, bm)], 4)
        summary = {"version": 1, "kinds": {"plain": [2, len(text1) + len(text2), len(text1) + len(text2)]}, "plain_tagsets": {"a\x00b": [1, 10, 10]}}
        con.execute(
            "INSERT INTO snapshots VALUES ('legacy-1', 4, '2026-10-04T12-00-00Z', 4, '2026-10-04T12:00:00Z', '{\"kind\":\"made\"}', 'v1 snap', 2, ?, ?, ?, ?)",
            (len(text1) + len(text2), len(text1) + len(text2), snap_digest, json.dumps(summary)),
        )
        con.execute("INSERT INTO snapshot_sets VALUES ('legacy-1', 0, 'legacy', 4, ?, 2)", (bm.serialize(),))
        return {"text1": text1, "text2": text2, "snap_digest": snap_digest}
    finally:
        con.close()


def test_migrate_v1_sqlite_to_v2_preserves_data_digests_and_privacy(pg_dsn, pg_pool, segment_store, tmp_path):
    migrator = _load_migrator()
    sq_path = tmp_path / "v1_depot.sqlite"
    expected = _build_v1_sqlite(sq_path)
    src_sha_before = hashlib.sha256(sq_path.read_bytes()).hexdigest()

    report = migrator.transfer_v1_to_v2(
        sq_path,
        pg_dsn,
        segment_store,
        b"migration-hmac-secret-32-bytes!!",
        verify=True,
    )
    assert report["source_format"] == 16
    assert report["accounts_created"] == 1  # deduplicated (name, email)
    assert report["decisions_migrated"] == 2
    assert report["parts_migrated"] == 2
    assert report["segments_written"] == 1
    assert report["snapshots_migrated"] == 1
    assert report["verification"]["parts_verified"] == 2
    assert report["verification"]["snapshots_verified"] == 1

    # Source SQLite file must stay strictly unmodified (opened read-only).
    assert hashlib.sha256(sq_path.read_bytes()).hexdigest() == src_sha_before

    with pg_pool.connection() as conn:
        reader = ContentReader(segment_store, ZstdDictStore(segment_store))
        t1 = show_text(conn, reader, "legacy-1")
        assert t1["text"] == expected["text1"]
        assert t1["notice"] == "Scanned from 19th-century edition."
        assert t1["scores"][0]["name"] == "quality"
        assert "alice@example.org" not in json.dumps(t1)
        assert "Alice Martin" not in json.dumps(t1)

        # Historical revision at snapshot bound (change 4) preserved verbatim!
        snap = get_snapshot(conn, "legacy-1")
        assert snap["digest"] == expected["snap_digest"]
        snap_page = snapshot_texts(conn, "legacy-1")
        by_id = {r["id"]: r for r in snap_page["texts"]}
        assert by_id["legacy-2"]["title"] == "Book Two Old"
        assert by_id["legacy-2"]["tags"] == ["oldtag"]

        # CLI-only contact lookup resolves private account_links!
        acct_id = t1["decisions"][0]["account_id"]
        contacts = lookup_account_contacts(conn, acct_id, by=acct_id, keys=DepotKeys(b"any"))
        assert len(contacts) == 1
        assert contacts[0]["provider"] == "legacy_import"
        assert "Alice Martin" in contacts[0]["contact"]
        assert "alice@example.org" in contacts[0]["contact"]

        dec_info = lookup_decision_contacts(conn, "legacy", 2, by=acct_id, keys=DepotKeys(b"any"))
        assert dec_info["decision_id"] == "legacy-2"
        assert dec_info["contacts"][0]["contact"] == contacts[0]["contact"]
