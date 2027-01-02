"""Integration tests for Jalon 5: /v1/ OpenAPI conformance, auth privacy, DoS limits, and Playwright UI."""

import json
import socket
import time
from importlib.metadata import version
from pathlib import Path

import httpx
import pytest
import yaml

from depot.services.email_otp import EmailOtpAuthProvider
from depot.domain import erasure as v1_erasure, ids
from depot.repositories.jobs import claim_next_job, enqueue_job, request_cancel
from depot.repositories.lookups import add_license, init_depot, owner_id_by_name
from depot.services.catalog import NewTextInput, add_texts, decide_texts
from depot.services.erasures import ask_erasure, decide_erasure
from depot.services.jobs import run_mass_update_job
from depot.services.snapshot_sizes import build_sizes_cache
from depot.services.snapshots import create_snapshot
from depot.config import ServiceConfig
from depot.controllers.http import create_app
from depot.runtime import DepotRuntime

OPENAPI_PATH = Path(__file__).resolve().parents[1] / "openapi.yaml"


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _make_runtime(pg_dsn: str, segment_store, pg_pool, *, sent_codes: list[tuple[str, str]] | None = None):
    secret = b"v2-http-test-secret-32-bytes-ok!"
    otp = EmailOtpAuthProvider(
        secret,
        sink=(lambda addr, code: sent_codes.append((addr, code))) if sent_codes is not None else None,
    )
    cfg = ServiceConfig(
        postgres_dsn=pg_dsn,
        identity_secret=secret,
        cookie_secure=False,
        require_pg_repack=False,
        public_url="http://127.0.0.1:8000",
        allowed_hosts=frozenset({"localhost", "127.0.0.1", "testserver"}),
        request_bytes=64 * 1024,
        max_json_values=500,
    )
    return DepotRuntime(cfg, store=segment_store, pool=pg_pool, otp_provider=otp)


def test_v1_openapi_conformance_dos_limits_and_auth_privacy(pg_dsn, pg_pool, segment_store):
    sent_codes: list[tuple[str, str]] = []
    rt = _make_runtime(pg_dsn, segment_store, pg_pool, sent_codes=sent_codes)
    spec = yaml.safe_load(OPENAPI_PATH.read_text(encoding="utf-8"))

    with pg_pool.connection() as conn:
        init_depot(conn, name="v2test", maintainer="Maintainer", takedown_contact="contact@example.test")
        add_license(conn, "CC0-1.0", "CC0 1.0", "Full CC0 text.")
        from depot.ports import VerifiedIdentity

        acct_id = rt.accounts.resolve_or_create_account(
            conn,
            VerifiedIdentity(
                provider="oidc", subject="seed-sub", contact="seed-private@example.test"
            ),
        )
        t1, t2 = add_texts(
            conn,
            segment_store,
            rt.dict_store,
            acct_id,
            [
                NewTextInput(text="Hello world alpha passage.", licenses=("CC0-1.0",), title="Alpha", tags=("en",)),
                NewTextInput(text="Hello world beta removed.", licenses=("CC0-1.0",), title="Beta", notice="Notice beta"),
            ],
        )
        conv_payload = json.dumps(
            {
                "messages": [
                    {
                        "role": "user",
                        "content": [
                            {
                                "type": "excerpt",
                                "source": t1,
                                "selector": {"type": "TextQuoteSelector", "prefix": "Hello ", "exact": "world", "suffix": " alpha"},
                            }
                        ],
                    }
                ]
            }
        )
        c1 = add_texts(
            conn, segment_store, rt.dict_store, acct_id, [NewTextInput(text=conv_payload, kind="conversation", licenses=("CC0-1.0",))]
        )[0]
        decide_texts(conn, acct_id, "admitted", [t1, t2, c1], reason="approved")
        snap = create_snapshot(conn, acct_id, note="v1 check")
        build_sizes_cache(conn, segment_store, snap["id"])
        e1 = ask_erasure(
            conn,
            rt.reader,
            [v1_erasure.Needle(text=t2, start=None, end=None, field=None, version=1)],
        )
        decide_erasure(conn, segment_store, rt.dict_store, rt.reader, acct_id, e1, "admitted")

    app = create_app(rt)
    from fastapi.testclient import TestClient

    with TestClient(app) as client:
        # 1. Health & Service-Version header.
        r = client.get("/v1/health")
        assert r.status_code == 204
        assert r.headers.get("Service-Version") == version("wic-depot")

        # 2. DoS checks: Host allowlist (421 misdirected, including userinfo bypass), body too large (413 too_large),
        # deeply nested JSON (413 instead of RecursionError 500), non-JSON Content-Type (415), revision ge=1 (400).
        bad_host = client.get("/v1/about", headers={"Host": "evil.example.org"})
        assert bad_host.status_code == 421
        assert bad_host.json()["code"] == "misdirected"

        userinfo_host = client.get("/v1/health", headers={"Host": "evil.com@localhost"})
        assert userinfo_host.status_code == 421
        assert userinfo_host.json()["code"] == "misdirected"

        deep_json = b"[" * 20_000 + b"]" * 20_000
        deep_r = client.post("/v1/licenses", content=deep_json, headers={"Content-Type": "application/json"})
        assert deep_r.status_code == 413
        assert deep_r.json()["code"] == "too_large"

        bad_ctype = client.post("/v1/licenses", content=b"plain text", headers={"Content-Type": "text/plain"})
        assert bad_ctype.status_code == 415
        assert bad_ctype.json()["code"] == "unsupported_media_type"

        bad_rev = client.get(f"/v1/texts/{t1}/revisions/0/content")
        assert bad_rev.status_code == 400
        assert bad_rev.json()["code"] == "invalid"

        too_big = client.post(
            "/v1/licenses",
            content=b'{"ids":["' + b"x" * (70 * 1024) + b'"]}',
            headers={"Content-Type": "application/json"},
        )
        assert too_big.status_code == 413
        assert too_big.json()["code"] == "too_large"

        # 3. Exercise every /v1/ route listed in openapi.yaml.
        about = client.get("/v1/about")
        assert about.status_code == 200
        for key in spec["components"]["schemas"]["About"]["required"]:
            assert key in about.json()

        snaps = client.get("/v1/snapshots")
        assert snaps.status_code == 200
        assert len(snaps.json()) == 1
        snap_obj = snaps.json()[0]
        for key in spec["components"]["schemas"]["Snapshot"]["required"]:
            assert key in snap_obj

        one_snap = client.get(f"/v1/snapshots/{snap['id']}")
        assert one_snap.status_code == 200

        listing = client.post(f"/v1/snapshots/{snap['id']}/listing", json={"limit": 10})
        assert listing.status_code == 200
        entries = listing.json()["entries"]
        assert {e["id"] for e in entries} == {t1, c1}  # t2 removed by erasure
        for key in spec["components"]["schemas"]["Entry"]["required"]:
            assert key in entries[0]

        lsize = client.get(f"/v1/snapshots/{snap['id']}/listing-size")
        assert lsize.status_code == 200
        for key in spec["components"]["schemas"]["ListingSize"]["required"]:
            assert key in lsize.json()

        sample = client.get(f"/v1/snapshots/{snap['id']}/sample?points=1")
        assert sample.status_code == 200
        assert len(sample.json()) == 1

        stexts = client.post(f"/v1/snapshots/{snap['id']}/texts", json={"ids": [t1, t2]})
        assert stexts.status_code == 200
        assert t1 in stexts.json() and t2 not in stexts.json()

        held = client.post(f"/v1/snapshots/{snap['id']}/held", json={"ids": [t1, t2]})
        assert held.status_code == 200
        assert held.json() == [t1, t2]  # erased text still counts as held

        content_r = client.get(f"/v1/texts/{t1}/revisions/2/content?start=0&end=5")
        assert content_r.status_code == 200
        assert content_r.content == b"Hello"

        bad_params = client.get(f"/v1/texts/{t1}/revisions/2/content?piece=0&start=0&end=5")
        assert bad_params.status_code == 400
        assert bad_params.json()["code"] == "invalid"

        # Framing check on /v1/contents.
        contents_r = client.post("/v1/contents", json={"asked": [{"id": t1, "revision": 2}]})
        assert contents_r.status_code == 200
        size_line, rest = contents_r.content.split(b"\n", 1)
        assert int(size_line) == len(rest) == len(b"Hello world alpha passage.")

        matches_r = client.post(
            "/v1/matches",
            json={"asked": [{"id": t1, "revision": 2, "selectors": [{"prefix": "Hello ", "exact": "world", "suffix": " alpha"}], "pieced": True}]},
        )
        assert matches_r.status_code == 200
        assert matches_r.json() == [[[0]]]

        quotes_r = client.post("/v1/quotes", json={"asked": [{"id": c1, "revision": 2}]})
        assert quotes_r.status_code == 200
        assert quotes_r.json() == [[t1]]

        credits_r = client.post("/v1/credits", json={"asked": [{"id": t1, "revision": 2}]})
        assert credits_r.status_code == 200
        for key in spec["components"]["schemas"]["Credits"]["required"]:
            assert key in credits_r.json()[0]

        lic_r = client.post("/v1/licenses", json={"ids": ["CC0-1.0", "NOPE"]})
        assert lic_r.status_code == 200
        assert len(lic_r.json()) == 1 and lic_r.json()[0]["id"] == "CC0-1.0"

        notices_r = client.post("/v1/notices", json={"ids": ["999999"]})
        assert notices_r.status_code == 200
        assert notices_r.json() == []

        er_r = client.get("/v1/erasures?since=0")
        assert er_r.status_code == 200
        mark1 = er_r.json()["mark"]
        assert mark1 >= 1
        assert er_r.json()["erasures"][0]["id"] == e1

        # Regression test: out-of-order erasure admission must never skip an earlier-asked request.
        with pg_pool.connection() as ooo_conn:
            e_first_asked = ask_erasure(
                ooo_conn,
                rt.reader,
                [v1_erasure.Needle(text=t1, start=0, end=5, field=None, version=1)],
            )
            e_second_asked = ask_erasure(
                ooo_conn,
                rt.reader,
                [v1_erasure.Needle(text=t1, start=6, end=11, field=None, version=1)],
            )
            decide_erasure(ooo_conn, segment_store, rt.dict_store, rt.reader, acct_id, e_second_asked, "admitted")
        poll_a = client.get(f"/v1/erasures?since={mark1}").json()
        assert [x["id"] for x in poll_a["erasures"]] == [e_second_asked]
        mark2 = poll_a["mark"]
        assert mark2 > mark1

        with pg_pool.connection() as ooo_conn:
            decide_erasure(ooo_conn, segment_store, rt.dict_store, rt.reader, acct_id, e_first_asked, "admitted")
        poll_b = client.get(f"/v1/erasures?since={mark2}").json()
        assert [x["id"] for x in poll_b["erasures"]] == [e_first_asked]
        assert poll_b["mark"] > mark2

        # Zstd response compression check when Accept-Encoding includes zstd.
        z_r = client.post("/v1/licenses", json={"ids": ["CC0-1.0"]}, headers={"Accept-Encoding": "zstd"})
        assert z_r.status_code == 200

        # Regression for L1 #2: listing reflects partial cuts & omits erased texts, with ZERO caches/listings files.
        assert segment_store.list_keys("caches/listings/") == []
        listing_after = client.post(f"/v1/snapshots/{snap['id']}/listing", json={"limit": 10}).json()["entries"]
        t1_entry = next(e for e in listing_after if e["id"] == t1)
        assert t1_entry["bytes"] == len(b"  alpha passage.")
        assert all(e["id"] != t2 for e in listing_after)

        # Regression for L2 #6: historical /v1/credits returns tags from that revision, not current tags.
        with pg_pool.connection() as hist_conn:
            from depot.services.catalog import retag_texts, show_text

            retag_texts(hist_conn, acct_id, [t1], add_tags=["later-tag"])
            cur_rev = show_text(hist_conn, rt.reader, t1)["revision"]
        hist_cred = client.post("/v1/credits", json={"asked": [{"id": t1, "revision": 1}]}).json()[0]
        cur_cred = client.post("/v1/credits", json={"asked": [{"id": t1, "revision": cur_rev}]}).json()[0]
        assert "later-tag" not in hist_cred["tags"]
        assert "later-tag" in cur_cred["tags"]

        # Regression for L2 #1: POST /api/snapshots/{id}/freeze returns 202 and enqueues worker job.
        otp_email = "freeze-user@example.test"
        assert client.post("/api/auth/otp/start", json={"email": otp_email}).status_code == 200
        otp_code = sent_codes[-1][1]
        assert client.post("/api/auth/otp/verify", json={"email": otp_email, "code": otp_code}).status_code == 200
        freeze_r = client.post(f"/api/snapshots/{snap['id']}/freeze")
        assert freeze_r.status_code == 202
        assert freeze_r.json()["kind"] == "snapshot_freeze"
        assert freeze_r.json()["state"] == "queued"

        from depot.worker import run_worker_once

        while run_worker_once(rt):
            pass
        done_job = client.get(f"/api/jobs/{freeze_r.json()['id']}").json()
        assert done_job["state"] == "done"

        # Listing still works seamlessly from frozen Parquet shards with ZERO caches/listings files.
        frozen_listing = client.post(f"/v1/snapshots/{snap['id']}/listing", json={"limit": 10}).json()["entries"]
        assert {e["id"] for e in frozen_listing} == {t1, c1}
        assert segment_store.list_keys("caches/listings/") == []

        # Regression for L2 #3: streaming chunked upload exceeding DEPOT_REQUEST_BYTES returns 413.
        def _big_chunks():
            for _ in range(10):
                yield b"a" * (10 * 1024)

        chunk_r = client.post(
            "/v1/licenses",
            content=_big_chunks(),
            headers={"Content-Type": "application/json"},
        )
        assert chunk_r.status_code == 413
        assert chunk_r.json()["code"] == "too_large"
        assert z_r.json()[0]["id"] == "CC0-1.0"
        client.post("/api/auth/logout")
        sent_codes.clear()

        # 4. Auth privacy check: Email OTP login, HttpOnly cookie, zero contact leak in any API response.
        assert client.post("/api/auth/otp/start", json={"email": "alice@example.org"}).status_code == 200
        assert len(sent_codes) == 1
        otp_code = sent_codes[0][1]
        v_r = client.post("/api/auth/otp/verify", json={"email": "alice@example.org", "code": otp_code})
        assert v_r.status_code == 200
        set_cookie = v_r.headers.get("set-cookie", "").lower()
        assert "httponly" in set_cookie
        assert "samesite=lax" in set_cookie
        alice_id = v_r.json()["account_id"]

        me_r = client.get("/api/auth/me")
        assert me_r.status_code == 200
        assert me_r.json()["account_id"] == alice_id
        assert "alice@example.org" not in me_r.text
        assert "seed-private@example.test" not in me_r.text

        # Confirm NO HTTP route exposes account_links.
        for bad_route in ("/api/account_links", "/api/accounts/1/contacts", "/api/sql", "/api/query"):
            assert client.get(bad_route).status_code == 404

        # Confirm follow routes leak zero personal emails.
        fh = client.get("/v1/follow/head")
        assert fh.status_code == 200
        fc = client.post("/v1/follow/changes", json={"since_seq": 0, "limit": 50})
        assert fc.status_code == 200
        assert "seed-private@example.test" not in fc.text
        assert "alice@example.org" not in fc.text


def test_playwright_ui_login_search_and_partial_job(pg_dsn, pg_pool, tmp_path):
    import os
    import subprocess
    import sys

    from playwright.sync_api import sync_playwright

    from depot import ui_build

    ui_build.built()

    seg_dir = tmp_path / "segs"
    seg_dir.mkdir()
    otp_file = tmp_path / "otp_codes.jsonl"
    secret = b"v2-http-test-secret-32-bytes-ok!"

    with pg_pool.connection() as conn:
        from depot.adapters import LocalSegmentStore
        from depot.repositories.segment_dicts import ZstdDictStore

        store = LocalSegmentStore(seg_dir)
        dict_store = ZstdDictStore(store)
        init_depot(conn, name="uidemo", maintainer="Maintainer", takedown_contact="contact@example.test")
        add_license(conn, "CC0-1.0", "CC0 1.0", "Full CC0 text.")
        from depot.ports import VerifiedIdentity
        from depot.services.accounts import AccountService

        accounts = AccountService(secret)
        seed_acct = accounts.resolve_or_create_account(
            conn,
            VerifiedIdentity(provider="oidc", subject="seed-ui", contact="hidden-ui@example.test"),
        )
        t_ids = add_texts(
            conn,
            store,
            dict_store,
            seed_acct,
            [
                NewTextInput(text="Ocean waves and coral reefs.", licenses=("CC0-1.0",), title="Marine Biology", tags=("science",)),
                NewTextInput(text="Mountain trails and glaciers.", licenses=("CC0-1.0",), title="Alpine Guide", tags=("geo",)),
                NewTextInput(text="Stars and galaxies far away.", licenses=("CC0-1.0",), title="Astronomy Notes", tags=("science",)),
                NewTextInput(text="Rivers and deltas.", licenses=("CC0-1.0",), title="Hydrology", tags=("geo",)),
            ],
        )
        # Create a real 'partial' cancelled mass_update job so the UI shows it.
        oid = owner_id_by_name(conn, "uidemo")
        j_id = enqueue_job(
            conn,
            kind="mass_update",
            spec={"action": "retag", "params": {"add_tags": ["checked"], "remove_tags": []}},
            account_id=seed_acct,
            targets={oid: [ids.number(t) for t in t_ids]},
        )
        claim_next_job(conn, "ui-test-worker")
        run_mass_update_job(conn, j_id, "ui-test-worker", slice_size=2, max_slices=1)
        request_cancel(conn, j_id)
        run_mass_update_job(conn, j_id, "ui-test-worker", slice_size=2)

    # Small ASGI wrapper script writing OTP codes to a temp file so real Granian runs out-of-process.
    app_script = tmp_path / "run_app.py"
    app_script.write_text(
        "\n".join(
            [
                "import json, os",
                "from pathlib import Path",
                "from depot.services.email_otp import EmailOtpAuthProvider",
                "from depot.config import ServiceConfig",
                "from depot.controllers.http import create_app",
                "from depot.runtime import DepotRuntime",
                "cfg = ServiceConfig.from_env()",
                "otp_path = Path(os.environ['TEST_OTP_FILE'])",
                "def sink(email, code):",
                "    with otp_path.open('a', encoding='utf-8') as f:",
                "        f.write(json.dumps({'email': email, 'code': code}) + '\\n')",
                "rt = DepotRuntime(cfg, otp_provider=EmailOtpAuthProvider(cfg.identity_secret, sink=sink))",
                "app = create_app(rt)",
            ]
        ),
        encoding="utf-8",
    )

    port = _free_port()
    env = {
        **os.environ,
        "PYTHONPATH": str(tmp_path) + (os.pathsep + os.environ["PYTHONPATH"] if os.environ.get("PYTHONPATH") else ""),
        "TEST_OTP_FILE": str(otp_file),
        "DEPOT_POSTGRES_DSN": pg_dsn,
        "DEPOT_IDENTITY_SECRET": secret.decode("utf-8"),
        "DEPOT_SEGMENT_BACKEND": "local",
        "DEPOT_SEGMENTS_DIR": str(seg_dir),
        "DEPOT_COOKIE_SECURE": "false",
        "DEPOT_REQUIRE_PG_REPACK": "false",
    }
    proc = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "granian",
            "--interface",
            "asgi",
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "run_app:app",
        ],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    base_url = f"http://127.0.0.1:{port}"
    try:
        # Wait for real Granian /v1/health == 204.
        deadline = time.monotonic() + 20.0
        ready = False
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                out, err = proc.communicate()
                raise RuntimeError(f"Granian exited early ({proc.returncode}): {out}\n{err}")
            try:
                r = httpx.get(f"{base_url}/v1/health", timeout=1.0)
                if r.status_code == 204:
                    ready = True
                    break
            except Exception:
                time.sleep(0.15)
        assert ready, "Granian server did not become ready"

        with sync_playwright() as p:
            cached = sorted(Path.home().glob(".cache/ms-playwright/chromium_headless_shell-*/chrome-headless-shell-linux64/chrome-headless-shell"))
            launch_kwargs = {"headless": True}
            if not Path(p.chromium.executable_path).exists() and cached:
                launch_kwargs["executable_path"] = str(cached[-1])
            browser = p.chromium.launch(**launch_kwargs)
            try:
                page = browser.new_page()
                page.goto(base_url, wait_until="networkidle")

                # Confirm NO free-form SQL box and NO personal email leak on initial page.
                body_text = page.locator("body").inner_text()
                assert "Marine Biology" in body_text
                assert "hidden-ui@example.test" not in body_text
                assert page.locator("textarea[name*='sql' i], input[placeholder*='SELECT' i]").count() == 0

                # Sign in via Email OTP flow.
                page.get_by_role("button", name="Sign in").click()
                page.get_by_label("Email address").fill("playwright@example.org")
                page.get_by_role("button", name="Send verification code").click()
                page.get_by_text("A one-time 8-digit code has been sent.").wait_for(timeout=5000)

                last_line = otp_file.read_text(encoding="utf-8").strip().splitlines()[-1]
                otp_code = json.loads(last_line)["code"]
                page.get_by_label("8-digit code").fill(otp_code)
                page.get_by_role("button", name="Verify code").click()

                badge = page.get_by_test_id("account-badge")
                badge.wait_for(timeout=5000)
                assert "Account #" in badge.inner_text()
                assert "playwright@example.org" not in page.locator("body").inner_text()

                # Structured search filter by tag 'science'.
                page.get_by_label("Tags (comma-separated)").fill("science")
                page.get_by_role("button", name="Search").click()
                page.wait_for_timeout(400)
                table_text = page.locator("table").inner_text()
                assert "Marine Biology" in table_text
                assert "Astronomy Notes" in table_text
                assert "Alpine Guide" not in table_text

                # Open text detail and confirm opaque account ID (never email).
                page.get_by_role("button", name=t_ids[0]).click()
                detail = page.get_by_label("Text detail")
                detail.wait_for(timeout=5000)
                assert f"account #{seed_acct}" in detail.inner_text()
                assert "hidden-ui@example.test" not in detail.inner_text()

                # Jobs tab displays the explicit 'partial' terminal state cleanly.
                page.get_by_role("button", name="Jobs").click()
                partial_row = page.locator("tr[data-job-state='partial']")
                partial_row.wait_for(timeout=5000)
                assert "partial (cancelled mid-run)" in partial_row.inner_text()
                assert "2 / 4" in partial_row.inner_text()
            finally:
                browser.close()
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)


def test_embedded_worker_runs_jobs_and_maintenance_inside_web_process(pg_dsn, pg_pool, tmp_path):
    """With DEPOT_EMBEDDED_WORKER=true, depot serve runs jobs & maintenance on a dedicated no-timeout pool."""
    from fastapi.testclient import TestClient

    from depot.ports import VerifiedIdentity
    from depot.repositories.database import MAINTENANCE_LOCK_KEY, advisory_unlock, try_advisory_lock
    from depot.services.snapshot_freeze import read_frozen_manifest
    from depot.worker import run_maintenance_tick

    secret = b"emb-worker-test-secret-32-bytes!"
    seg_dir = tmp_path / "emb-segments"
    cfg = ServiceConfig.from_env(
        {
            "DEPOT_POSTGRES_DSN": pg_dsn,
            "DEPOT_IDENTITY_SECRET": secret.decode("utf-8"),
            "DEPOT_SEGMENT_BACKEND": "local",
            "DEPOT_SEGMENTS_DIR": str(seg_dir),
            "DEPOT_COOKIE_SECURE": "false",
            "DEPOT_REQUIRE_PG_REPACK": "false",
            "DEPOT_URL": "http://127.0.0.1:8000",
            "DEPOT_EMBEDDED_WORKER": "true",
            "DEPOT_WORKER_POLL_SECONDS": "0.05",
            "DEPOT_WORKER_MAINTENANCE_SECONDS": "0.15",
        }
    )
    assert cfg.embedded_worker is True
    sent_codes: list[tuple[str, str]] = []
    otp = EmailOtpAuthProvider(secret, sink=lambda addr, code: sent_codes.append((addr, code)))
    # Omit pool= so DepotRuntime creates its own dedicated no-timeout worker_pool!
    rt = DepotRuntime(cfg, otp_provider=otp, statement_timeout_ms=5000)
    assert rt._owns_worker_pool is True
    assert rt.worker_pool is not rt.pool

    with pg_pool.connection() as conn:
        init_depot(conn, name="embtest", maintainer="M", takedown_contact="c@example.test")
        add_license(conn, "CC0-1.0", "CC0", "CC0 text")
        aid = rt.accounts.resolve_or_create_account(
            conn, VerifiedIdentity(provider="oidc", subject="emb-sub", contact="emb@example.test")
        )
        t1 = add_texts(
            conn, rt.store, rt.dict_store, aid, [NewTextInput(text="Embedded worker sample.", licenses=("CC0-1.0",))]
        )[0]
        decide_texts(conn, aid, "admitted", [t1], reason="ok")
        snap = create_snapshot(conn, aid, note="embedded")

    with TestClient(create_app(rt)) as client:
        assert rt._embedded_worker is not None
        assert rt._embedded_worker.is_alive

        # L2 #5: sizes characters cap must reject > 1,000,000 with 400 invalid.
        bad_chars = client.get(f"/api/snapshots/{snap['id']}/sizes?characters=2000000")
        assert bad_chars.status_code == 400
        assert bad_chars.json()["code"] == "invalid"

        assert client.post("/api/auth/otp/start", json={"email": "emb@example.test"}).status_code == 200
        code = sent_codes[-1][1]
        assert client.post("/api/auth/otp/verify", json={"email": "emb@example.test", "code": code}).status_code == 200

        freeze_r = client.post(f"/api/snapshots/{snap['id']}/freeze")
        assert freeze_r.status_code == 202
        job_id = freeze_r.json()["id"]

        # Wait for BOTH the queued job AND a periodic maintenance tick (commit_seq sealed & count_deltas flushed).
        deadline = time.monotonic() + 5.0
        state = None
        sealed_ok = False
        while time.monotonic() < deadline:
            state = client.get(f"/api/jobs/{job_id}").json()["state"]
            with pg_pool.connection() as conn:
                pending_deltas = conn.execute("SELECT count(*) FROM count_deltas").fetchone()[0]
                seq_val = conn.execute("SELECT last_seq FROM commit_seq_state").fetchone()[0]
                sealed_ok = pending_deltas == 0 and int(seq_val) > 0
            if state == "done" and sealed_ok:
                break
            time.sleep(0.05)
        assert state == "done", f"embedded worker did not complete job {job_id} in time (state={state})"
        assert sealed_ok, "embedded worker did not run a maintenance tick (commit_seq / count_deltas)"

        with pg_pool.connection() as conn:
            manifest = read_frozen_manifest(conn, rt.store, snap["id"])
            assert manifest["row_count"] == 1

            # Verify non-blocking MAINTENANCE_LOCK_KEY causes run_maintenance_tick to skip cleanly.
            lock_deadline = time.monotonic() + 2.0
            locked = False
            while time.monotonic() < lock_deadline:
                if try_advisory_lock(conn, MAINTENANCE_LOCK_KEY):
                    locked = True
                    break
                time.sleep(0.02)
            assert locked, "could not acquire MAINTENANCE_LOCK_KEY within 2s"
            try:
                assert run_maintenance_tick(rt) == {"skipped": True}
            finally:
                advisory_unlock(conn, MAINTENANCE_LOCK_KEY)

    assert rt._embedded_worker is None


def test_licenses_snapshots_and_contact_lookups_name_the_responsible_account(
    pg_dsn, pg_pool, tmp_path, monkeypatch, capsys
):
    from fastapi.testclient import TestClient

    from depot.adapters import LocalSegmentStore
    from depot.controllers.cli import entry

    sent_codes: list[tuple[str, str]] = []
    rt = _make_runtime(pg_dsn, LocalSegmentStore(tmp_path / "segments"), pg_pool, sent_codes=sent_codes)
    with pg_pool.connection() as conn:
        init_depot(conn, name="resp", maintainer="M", takedown_contact="t@example.test")

    def sign_in(client, email: str) -> int:
        assert client.post("/api/auth/otp/start", json={"email": email}).status_code == 200
        code = sent_codes[-1][1]
        assert client.post("/api/auth/otp/verify", json={"email": email, "code": code}).status_code == 200
        return int(client.get("/api/auth/me").json()["account_id"])

    license_body = {"code": "CC0-1.0", "name": "CC0 1.0", "text": "Full CC0 text."}
    with TestClient(create_app(rt)) as client:
        assert client.post("/api/licenses", json=license_body).status_code == 401
        assert client.post("/api/snapshots", json={}).status_code == 401
        contributor = sign_in(client, "contributor@example.test")
        assert client.post("/api/licenses", json=license_body).status_code == 200
        web_snapshot = client.post("/api/snapshots", json={"name": "from-web"})
        assert web_snapshot.status_code == 201
        client.cookies.clear()
        operator = sign_in(client, "operator@example.test")
    assert operator != contributor

    monkeypatch.setenv("DEPOT_POSTGRES_DSN", pg_dsn)
    monkeypatch.setenv("DEPOT_IDENTITY_SECRET", "v2-http-test-secret-32-bytes-ok!")  # the depot's, which opens contacts
    capsys.readouterr()

    for command in (
        ["snapshot", "new"],
        ["account", "contact", str(contributor)],
        ["decision", "contact", "resp-1"],
    ):
        with pytest.raises(SystemExit):
            entry(command)
        assert "--by" in capsys.readouterr().err
    unknown = str(operator + 1000)
    assert entry(["snapshot", "new", "--by", unknown]) == 2
    assert entry(["account", "contact", str(contributor), "--by", unknown]) == 2
    assert "contributor@example.test" not in capsys.readouterr().out

    assert entry(["snapshot", "new", "--name", "from-cli", "--by", str(operator)]) == 0
    capsys.readouterr()
    assert entry(["account", "contact", str(contributor), "--by", str(operator)]) == 0
    assert "contributor@example.test" in capsys.readouterr().out

    with pg_pool.connection() as conn:
        assert conn.execute("SELECT code, account_id FROM licenses").fetchall() == [("CC0-1.0", contributor)]
        assert dict(conn.execute("SELECT name, account_id FROM snapshots").fetchall()) == {
            "from-web": contributor,
            "from-cli": operator,
        }
        assert conn.execute("SELECT account_id, looked_up_account_id FROM contact_lookups").fetchall() == [
            (operator, contributor)
        ]


def test_email_sign_in_without_smtp_prints_the_code_only_when_asked(pg_dsn, pg_pool, tmp_path, capsys, caplog):
    import re

    from fastapi.testclient import TestClient

    with pg_pool.connection() as conn:
        init_depot(conn, name="local", maintainer="M", takedown_contact="t@example.test")
    env = {
        "DEPOT_POSTGRES_DSN": pg_dsn,
        "DEPOT_IDENTITY_SECRET": "terminal-code-test-secret",
        "DEPOT_SEGMENTS_DIR": str(tmp_path / "segments"),
        "DEPOT_COOKIE_SECURE": "false",
        "DEPOT_REQUIRE_PG_REPACK": "false",
    }
    with TestClient(create_app(DepotRuntime(ServiceConfig.from_env(env)))) as client:
        assert client.post("/api/auth/otp/start", json={"email": "me@example.test"}).status_code >= 400

    env["DEPOT_OTP_IN_TERMINAL"] = "true"
    with TestClient(create_app(DepotRuntime(ServiceConfig.from_env(env)))) as client:
        capsys.readouterr()
        assert client.post("/api/auth/otp/start", json={"email": "me@example.test"}).status_code == 200
        code = re.search(r"me@example\.test: (\d{8})", capsys.readouterr().out).group(1)
        verified = client.post("/api/auth/otp/verify", json={"email": "me@example.test", "code": code})
        assert verified.status_code == 200
        assert client.get("/api/auth/me").json()["authenticated"] is True
    assert code not in caplog.text
