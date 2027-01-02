"""Real integration tests for Milestone 2: AuthProvider, opaque accounts, catalog, and structured search."""

import base64
import json
import threading
import time
import urllib.parse
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import jwt
import pytest
from cryptography.hazmat.primitives.asymmetric import rsa

from depot.adapters import LocalSegmentStore, OidcAuthProvider, OidcConfig, generate_pkce_pair
from depot.domain.errors import BadContent, Refused
from depot.domain.status import ADMITTED, REFUSED, UNDER_REVIEW
from depot.ports import ChallengeExpired, InvalidCredentials, LinkConflict, TooManyAttempts, Unauthenticated
from depot.repositories.counts import flush_count_deltas
from depot.repositories.database import DatabasePool
from depot.repositories.lookups import add_license, init_depot
from depot.repositories.segment_compactor import compact_staging
from depot.repositories.segment_dicts import ZstdDictStore
from depot.repositories.segment_reader import ContentReader
from depot.services.accounts import AccountService, lookup_account_contacts, lookup_decision_contacts, public_account
from depot.services.email_otp import EmailOtpAuthProvider
from depot.services.catalog import (
    CreditsPatch,
    NewTextInput,
    add_texts,
    change_content,
    decide_texts,
    edit_credits,
    relicense_texts,
    retag_texts,
    set_scores,
    show_text,
)
from depot.services.search import ScoreFilter, SearchFilter, search_texts


def _b64u_uint(n: int) -> str:
    raw = n.to_bytes((n.bit_length() + 7) // 8, "big")
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


@pytest.fixture(scope="module")
def local_oidc_server():
    """Real local HTTP OIDC server issuing RS256-signed ID tokens verified via JWKS."""
    private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    pub = private_key.public_key().public_numbers()
    kid = "test-kid-1"
    jwks = {
        "keys": [
            {
                "kty": "RSA",
                "use": "sig",
                "alg": "RS256",
                "kid": kid,
                "n": _b64u_uint(pub.n),
                "e": _b64u_uint(pub.e),
            }
        ]
    }
    issued_codes: dict[str, dict] = {}
    server_holder: list[ThreadingHTTPServer] = []

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format, *args):
            return

        def _json(self, status: int, body: dict):
            data = json.dumps(body).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):
            issuer = f"http://127.0.0.1:{server_holder[0].server_port}"
            if self.path == "/.well-known/openid-configuration":
                self._json(
                    200,
                    {
                        "issuer": issuer,
                        "authorization_endpoint": f"{issuer}/authorize",
                        "token_endpoint": f"{issuer}/token",
                        "jwks_uri": f"{issuer}/jwks",
                        "userinfo_endpoint": f"{issuer}/userinfo",
                    },
                )
            elif self.path == "/jwks":
                self._json(200, jwks)
            elif self.path == "/userinfo":
                self._json(200, {"sub": "user-123", "email": "alice@example.org"})
            else:
                self._json(404, {"error": "not_found"})

        def do_POST(self):
            if self.path != "/token":
                self._json(404, {"error": "not_found"})
                return
            length = int(self.headers.get("Content-Length", "0"))
            form = urllib.parse.parse_qs(self.rfile.read(length).decode("utf-8"))
            code = form.get("code", [""])[0]
            info = issued_codes.pop(code, None)
            if info is None:
                self._json(400, {"error": "invalid_grant"})
                return
            issuer = f"http://127.0.0.1:{server_holder[0].server_port}"
            now = int(time.time())
            claims = {
                "iss": issuer,
                "aud": "wic-depot-test",
                "sub": info["sub"],
                "email": info["email"],
                "email_verified": info.get("email_verified", True),
                "nonce": info["nonce"],
                "iat": now,
                "exp": now + 300,
            }
            id_token = jwt.encode(claims, private_key, algorithm="RS256", headers={"kid": kid})
            self._json(200, {"id_token": id_token, "access_token": "tok-123", "token_type": "Bearer"})

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    server_holder.append(server)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}", issued_codes
    finally:
        server.shutdown()
        server.server_close()


def test_oidc_email_otp_linking_sessions_and_privacy(pg_pool: DatabasePool, local_oidc_server):
    issuer, issued_codes = local_oidc_server
    secret = b"test-identity-secret-32-bytes!!!"
    accounts = AccountService(secret, session_ttl=timedelta(hours=1))
    oidc = OidcAuthProvider(
        OidcConfig(
            issuer=issuer,
            client_id="wic-depot-test",
            client_secret="secret",
            redirect_uri="http://127.0.0.1/callback",
        )
    )
    sent_codes: dict[str, str] = {}
    email_otp = EmailOtpAuthProvider(
        secret,
        sink=lambda addr, code: sent_codes.__setitem__(addr, code),
        max_attempts=3,
    )

    with pg_pool.connection() as conn:
        # 1. OIDC login creates an opaque account and hashed session token.
        verifier, challenge = generate_pkce_pair()
        auth_url = oidc.authorization_url(state="s1", nonce="n1", code_challenge=challenge)
        assert "code_challenge_method=S256" in auth_url

        # Unverified OIDC email claim must be rejected.
        issued_codes["code-unverified"] = {
            "sub": "oidc-sub-unver",
            "email": "unver@example.org",
            "email_verified": False,
            "nonce": "nu",
        }
        with pytest.raises(InvalidCredentials):
            oidc.exchange_and_verify(code="code-unverified", code_verifier=verifier, expected_nonce="nu")

        issued_codes["code-alice-1"] = {"sub": "oidc-sub-alice", "email": "alice@example.org", "nonce": "n1"}
        ident_alice = oidc.exchange_and_verify(code="code-alice-1", code_verifier=verifier, expected_nonce="n1")
        alice_id = accounts.resolve_or_create_account(conn, ident_alice)

        # Second login as same OIDC user returns identical account_id.
        issued_codes["code-alice-2"] = {"sub": "oidc-sub-alice", "email": "alice@example.org", "nonce": "n2"}
        ident_alice_2 = oidc.exchange_and_verify(code="code-alice-2", code_verifier=verifier, expected_nonce="n2")
        assert accounts.resolve_or_create_account(conn, ident_alice_2) == alice_id

        # Wrong nonce is refused.
        issued_codes["code-bad-nonce"] = {"sub": "oidc-sub-alice", "email": "alice@example.org", "nonce": "expected"}
        with pytest.raises(InvalidCredentials):
            oidc.exchange_and_verify(code="code-bad-nonce", code_verifier=verifier, expected_nonce="wrong")

        # Session token stored only as SHA-256 hash in PostgreSQL.
        tok = accounts.create_session(conn, alice_id)
        assert accounts.verify_session(conn, tok) == alice_id
        raw_hits = conn.execute(
            "SELECT count(*) FROM sessions WHERE encode(token_hash, 'hex') = %s", (tok,)
        ).fetchone()[0]
        assert raw_hits == 0

        accounts.revoke_session(conn, tok)
        with pytest.raises(Unauthenticated):
            accounts.verify_session(conn, tok)

        # 2. Email OTP challenge, wrong code, TooManyAttempts, expiry, and cross-device recovery.
        email_otp.send_code(conn, "Bob@Example.ORG")
        with pytest.raises(InvalidCredentials):
            email_otp.verify_code(conn, "bob@example.org", "00000000")
        with pytest.raises(InvalidCredentials):
            email_otp.verify_code(conn, "bob@example.org", "11111111")
        with pytest.raises(TooManyAttempts):
            email_otp.verify_code(conn, "bob@example.org", "22222222")

        # Fresh code within the 15-minute window cannot reset the failed-attempt cap.
        email_otp.send_code(conn, "bob@example.org")
        with pytest.raises(TooManyAttempts):
            email_otp.verify_code(conn, "bob@example.org", sent_codes["bob@example.org"])

        # After the cooldown window passes, a fresh code recovers the account across logins.
        with conn.transaction():
            conn.execute(
                "UPDATE email_otp_challenges SET created_at = now() - interval '20 minutes' WHERE attempts > 0"
            )
        bob_ident_1 = email_otp.verify_code(conn, "bob@example.org", sent_codes["bob@example.org"])
        # Consumed OTP challenge must blank plaintext contact email immediately.
        remaining_contacts = conn.execute(
            "SELECT count(*) FROM email_otp_challenges WHERE consumed_at IS NOT NULL AND contact <> ''"
        ).fetchone()[0]
        assert int(remaining_contacts) == 0
        bob_id = accounts.resolve_or_create_account(conn, bob_ident_1)
        assert bob_id != alice_id
        # Consumed code cannot be reused.
        with pytest.raises(ChallengeExpired):
            email_otp.verify_code(conn, "bob@example.org", sent_codes["bob@example.org"])

        # Expired challenge is refused.
        email_otp.send_code(conn, "bob@example.org")
        with conn.transaction():
            conn.execute(
                "UPDATE email_otp_challenges SET expires_at = %s WHERE consumed_at IS NULL",
                (datetime.now(UTC) - timedelta(minutes=1),),
            )
        with pytest.raises(ChallengeExpired):
            email_otp.verify_code(conn, "bob@example.org", sent_codes["bob@example.org"])

        # Cross-device login with new code yields same bob_id.
        email_otp.send_code(conn, "bob@example.org")
        bob_ident_2 = email_otp.verify_code(conn, "bob@example.org", sent_codes["bob@example.org"])
        assert accounts.resolve_or_create_account(conn, bob_ident_2) == bob_id

        # 3. Multi-method linking: attach Alice's email to her OIDC account.
        email_otp.send_code(conn, "alice.personal@example.org")
        alice_email_ident = email_otp.verify_code(conn, "alice.personal@example.org", sent_codes["alice.personal@example.org"])
        assert accounts.resolve_or_create_account(conn, alice_email_ident, link_to_account_id=alice_id) == alice_id

        # Linking Bob's already-claimed email to Alice raises LinkConflict.
        with pytest.raises(LinkConflict):
            accounts.resolve_or_create_account(conn, bob_ident_2, link_to_account_id=alice_id)

        # 4. Public account exposes ZERO personal data; CLI lookup returns all verified contacts.
        pub = public_account(conn, alice_id)
        assert set(pub.keys()) == {"id", "created_at"}
        contacts = lookup_account_contacts(conn, alice_id, by=bob_id, keys=accounts.keys)
        assert {c["provider"] for c in contacts} == {"oidc", "email"}
        assert {c["contact"] for c in contacts} == {"alice@example.org", "alice.personal@example.org"}


def test_catalog_lifecycle_privacy_and_structured_search(pg_pool: DatabasePool, tmp_path):
    store = LocalSegmentStore(tmp_path / "segments")
    dict_store = ZstdDictStore(store)
    reader = ContentReader(store, dict_store)
    accounts = AccountService(b"catalog-test-secret-bytes-123456")

    with pg_pool.connection() as conn:
        init_depot(
            conn,
            name="wpt",
            maintainer="Inaya",
            takedown_contact="takedown@example.org",
        )
        add_license(conn, "CC0-1.0", "CC0 1.0 Universal", "Public domain dedication text.")
        add_license(conn, "MIT", "MIT License", "Permission is hereby granted...")
        add_license(conn, "Proprietary", "Proprietary", "All rights reserved.")

        # Create verified account (email stays strictly in account_links).
        from depot.ports import VerifiedIdentity

        acct_id = accounts.resolve_or_create_account(
            conn, VerifiedIdentity("email", "reviewer@example.org", "reviewer@example.org")
        )

        # Invalid conversation JSON is refused before anything is written.
        with pytest.raises(BadContent):
            add_texts(
                conn,
                store,
                dict_store,
                acct_id,
                [NewTextInput(text='{"bad": true}', kind="conversation", licenses=("CC0-1.0",))],
            )

        # Add plain texts.
        t1, t2, t3 = add_texts(
            conn,
            store,
            dict_store,
            acct_id,
            [
                NewTextInput(
                    text="Rivers flow down from alpine valleys toward the sea.",
                    licenses=("CC0-1.0",),
                    title="Alpine Rivers Guide",
                    tags=("geography", "en"),
                    authors=("A. Author",),
                    notice="Dedicated to public domain.",
                ),
                NewTextInput(
                    text="Algorithms for balanced trees and graph traversal in Python.",
                    licenses=("MIT",),
                    title="Balanced Trees Handbook",
                    tags=("cs", "en"),
                ),
                NewTextInput(
                    text="Internal draft without an allowed license.",
                    licenses=("Proprietary",),
                    title="Private Draft",
                    tags=("draft",),
                ),
            ],
        )

        # Add a conversation quoting t1 and verify quotes table populated.
        conv_json = json.dumps(
            {
                "messages": [
                    {
                        "role": "user",
                        "content": [
                            {
                                "type": "excerpt",
                                "source": t1,
                                "selector": {"type": "TextQuoteSelector", "exact": "alpine valleys"},
                            }
                        ],
                    },
                    {"role": "assistant", "content": [{"type": "text", "text": "Those are high mountain valleys."}]},
                ]
            }
        )
        [t4] = add_texts(
            conn,
            store,
            dict_store,
            acct_id,
            [NewTextInput(text=conv_json, kind="conversation", licenses=("CC0-1.0",), title="Valley Quote Chat")],
        )
        assert conn.execute("SELECT count(*) FROM quotes").fetchone()[0] == 1

        # Compact staging into segment so show_text verifies compacted read too.
        compact_staging(conn, store)

        shown = show_text(conn, reader, t1)
        assert shown["status"] == "under review"
        assert shown["text"] == "Rivers flow down from alpine valleys toward the sea."
        assert shown["tags"] == ["en", "geography"]
        assert shown["licenses"] == ["CC0-1.0"]
        assert shown["notice"] == "Dedicated to public domain."
        # No personal data leaks in public decisions.
        assert "reviewer@example.org" not in json.dumps(shown)
        assert shown["decisions"][0]["account_id"] == acct_id

        # CLI contact lookup resolves the account behind the decision.
        dec_id = shown["decisions"][0]["id"]
        dec_num = int(dec_id.rsplit("-", 1)[1])
        contact_info = lookup_decision_contacts(conn, "wpt", dec_num, by=acct_id, keys=accounts.keys)
        assert contact_info["contacts"][0]["contact"] == "reviewer@example.org"

        # Admitting Proprietary license is refused.
        with pytest.raises(Refused):
            decide_texts(conn, acct_id, "admitted", [t3])

        # Admit t1 & t2, refuse t3, verify decision_targets bitmap count.
        admit_dec = decide_texts(conn, acct_id, "admitted", [t1, t2], reason="Verified public licenses")
        decide_texts(conn, acct_id, "refused", [t3], reason="Not allowed")
        assert show_text(conn, reader, t1)["status"] == "admitted"
        assert show_text(conn, reader, t3)["status"] == "refused"
        admit_num = int(admit_dec.rsplit("-", 1)[1])
        bm_count = conn.execute(
            """
            SELECT dt.text_count
            FROM decision_targets dt
            JOIN decisions d ON d.id = dt.decision_id
            WHERE d.decision_num = %s
            """,
            (admit_num,),
        ).fetchone()[0]
        assert bm_count == 2

        # Back-to-review starts over; edit_credits keeps status and skips text_titles update if title unchanged.
        decide_texts(conn, acct_id, "under review", [t2], reason="Double-check attribution")
        assert show_text(conn, reader, t2)["status"] == "under review"

        # Edit credits without changing title keeps admitted status and leaves title_tsv intact.
        edit_credits(conn, acct_id, t1, CreditsPatch(authors=("B. Editor",), tags=("geography", "hydrology")))
        s1 = show_text(conn, reader, t1)
        assert s1["status"] == "admitted"
        assert s1["authors"] == ["B. Editor"]
        assert s1["tags"] == ["geography", "hydrology"]
        # Removed tag 'en' moved into taggings_history.
        assert conn.execute("SELECT count(*) FROM taggings_history").fetchone()[0] == 1

        # Retag texts and set scores.
        retag_texts(conn, acct_id, [t1, t2], add_tags=("reviewed",), remove_tags=("draft",))
        set_scores(conn, acct_id, {t1: {"quality": 0.92}, t2: {"quality": 0.55}})
        assert show_text(conn, reader, t1)["scores"] == [{"name": "quality", "value": pytest.approx(0.92), "content_version": 1}]

        # Content change resets status to under review and keeps old revision in texts_history.
        hist_before = conn.execute("SELECT count(*) FROM texts_history").fetchone()[0]
        change_content(conn, store, dict_store, acct_id, t1, "Rivers flow down from steep alpine valleys toward the sea.")
        s1_after = show_text(conn, reader, t1)
        assert s1_after["status"] == "under review"
        assert s1_after["content_version"] == 2
        assert conn.execute("SELECT count(*) FROM texts_history").fetchone()[0] > hist_before

        # Relicense resets status to under review.
        decide_texts(conn, acct_id, "admitted", [t2])
        assert show_text(conn, reader, t2)["status"] == "admitted"
        relicense_texts(conn, acct_id, [t2], ["CC0-1.0"])
        assert show_text(conn, reader, t2)["status"] == "under review"

        # Flush count deltas so search counts planning sees exact totals.
        flush_count_deltas(conn)

        # Structured search checks.
        by_tag = search_texts(conn, reader, SearchFilter(tags=("reviewed",)))
        assert [r["id"] for r in by_tag["rows"]] == [t1, t2]

        by_lic = search_texts(conn, reader, SearchFilter(licenses=("CC0-1.0",)))
        assert {r["id"] for r in by_lic["rows"]} == {t1, t2, t4}

        by_kind = search_texts(conn, reader, SearchFilter(kinds=("conversation",)))
        assert [r["id"] for r in by_kind["rows"]] == [t4]

        by_decision = search_texts(conn, reader, SearchFilter(decision_id=admit_dec))
        assert {r["id"] for r in by_decision["rows"]} == {t1, t2}

        by_score = search_texts(conn, reader, SearchFilter(scores=(ScoreFilter("quality", low=0.8),)))
        assert [r["id"] for r in by_score["rows"]] == [t1]

        # tsvector prefix search on text_titles ('balanc' matches 'Balanced').
        by_title = search_texts(conn, reader, SearchFilter(search="balanc tree"))
        assert [r["id"] for r in by_title["rows"]] == [t2]

        # Pagination by length descending + keyset after/before.
        p1 = search_texts(conn, reader, SearchFilter(), limit=2, order="length", descending=True)
        assert len(p1["rows"]) == 2
        assert p1["next"] is not None
        p2 = search_texts(conn, reader, SearchFilter(), limit=2, order="length", descending=True, after=p1["next"])
        assert len(p2["rows"]) == 2
        assert p2["previous"] is not None
        all_ids = [r["id"] for r in p1["rows"]] + [r["id"] for r in p2["rows"]]
        assert set(all_ids) == {t1, t2, t3, t4}
        assert p1["rows"][0]["length"] >= p1["rows"][1]["length"] >= p2["rows"][0]["length"]

        # Bounded window sets partial=True.
        bounded = search_texts(conn, reader, SearchFilter(), limit=3, window=2)
        assert bounded["partial"] is True
        assert len(bounded["rows"]) == 2

        # in_text refused without narrowing filter (and verified against untagged broad query).
        with pytest.raises(Refused):
            search_texts(conn, reader, SearchFilter(search="steep", in_text=True))

        # in_text allowed when narrowed by tag filter.
        in_body = search_texts(conn, reader, SearchFilter(tags=("reviewed",), search="steep", in_text=True))
        assert [r["id"] for r in in_body["rows"]] == [t1]
