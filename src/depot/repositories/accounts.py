"""PostgreSQL repository for opaque accounts, private links, sessions, and OTP challenges."""

from datetime import datetime

import psycopg


def find_account_by_link(conn: psycopg.Connection, provider: str, sub_hash: bytes) -> int | None:
    row = conn.execute(
        """
        SELECT account_id
        FROM account_links
        WHERE provider = %s AND subject_hash = %s
        """,
        (provider, sub_hash),
    ).fetchone()
    return None if row is None else int(row[0])


def touch_account_link(conn: psycopg.Connection, provider: str, sub_hash: bytes, contact: str) -> None:
    conn.execute(
        """
        UPDATE account_links
        SET contact = %s, verified_at = now()
        WHERE provider = %s AND subject_hash = %s
        """,
        (contact, provider, sub_hash),
    )


def account_exists(conn: psycopg.Connection, account_id: int) -> bool:
    return conn.execute("SELECT 1 FROM accounts WHERE id = %s", (account_id,)).fetchone() is not None


def insert_account(conn: psycopg.Connection) -> int:
    row = conn.execute("INSERT INTO accounts DEFAULT VALUES RETURNING id").fetchone()
    return int(row[0])


def insert_account_link(
    conn: psycopg.Connection,
    account_id: int,
    provider: str,
    sub_hash: bytes,
    contact: str,
) -> None:
    conn.execute(
        """
        INSERT INTO account_links (account_id, provider, subject_hash, contact)
        VALUES (%s, %s, %s, %s)
        """,
        (account_id, provider, sub_hash, contact),
    )


def insert_session(conn: psycopg.Connection, digest: bytes, account_id: int, expires_at: datetime) -> None:
    conn.execute(
        """
        INSERT INTO sessions (token_hash, account_id, expires_at)
        VALUES (%s, %s, %s)
        """,
        (digest, account_id, expires_at),
    )


def find_active_session_account(conn: psycopg.Connection, digest: bytes) -> int | None:
    row = conn.execute(
        """
        SELECT account_id
        FROM sessions
        WHERE token_hash = %s AND revoked_at IS NULL AND expires_at > now()
        """,
        (digest,),
    ).fetchone()
    return None if row is None else int(row[0])


def revoke_session_by_hash(conn: psycopg.Connection, digest: bytes) -> None:
    conn.execute(
        "UPDATE sessions SET revoked_at = now() WHERE token_hash = %s AND revoked_at IS NULL",
        (digest,),
    )


def fetch_public_account(conn: psycopg.Connection, account_id: int) -> tuple | None:
    return conn.execute(
        "SELECT id, created_at FROM accounts WHERE id = %s",
        (account_id,),
    ).fetchone()


def fetch_linked_provider_names(conn: psycopg.Connection, account_id: int) -> list[str]:
    rows = conn.execute(
        "SELECT DISTINCT provider FROM account_links WHERE account_id = %s ORDER BY provider",
        (account_id,),
    ).fetchall()
    return [r[0] for r in rows]


def fetch_account_contacts(conn: psycopg.Connection, account_id: int) -> list[tuple]:
    return conn.execute(
        """
        SELECT provider, contact, verified_at
        FROM account_links
        WHERE account_id = %s
        ORDER BY verified_at, provider
        """,
        (account_id,),
    ).fetchall()


def insert_contact_lookup(conn: psycopg.Connection, account_id: int, looked_up_account_id: int) -> None:
    conn.execute(
        "INSERT INTO contact_lookups (account_id, looked_up_account_id) VALUES (%s, %s)",
        (account_id, looked_up_account_id),
    )


def fetch_decision_for_contact(conn: psycopg.Connection, owner_name: str, decision_num: int) -> tuple | None:
    return conn.execute(
        """
        SELECT d.id, d.account_id, d.status, d.made_at, d.reason
        FROM decisions d
        JOIN owners o ON o.id = d.owner_id
        WHERE o.name = %s AND d.decision_num = %s
        """,
        (owner_name, decision_num),
    ).fetchone()


# ---- Email OTP challenges ----


def count_recent_otp_challenges(conn: psycopg.Connection, email_digest: bytes) -> int:
    row = conn.execute(
        """
        SELECT count(*)
        FROM email_otp_challenges
        WHERE email_hash = %s AND created_at > now() - interval '15 minutes'
        """,
        (email_digest,),
    ).fetchone()
    return int(row[0])


def insert_otp_challenge(
    conn: psycopg.Connection,
    email_digest: bytes,
    code_digest: bytes,
    contact: str,
    expires_at: datetime,
) -> int:
    row = conn.execute(
        """
        INSERT INTO email_otp_challenges (email_hash, code_hash, contact, expires_at)
        VALUES (%s, %s, %s, %s)
        RETURNING id
        """,
        (email_digest, code_digest, contact, expires_at),
    ).fetchone()
    return int(row[0])


def fetch_latest_otp_challenge_for_update(conn: psycopg.Connection, email_digest: bytes) -> tuple | None:
    return conn.execute(
        """
        SELECT id, code_hash, contact, attempts, expires_at, consumed_at
        FROM email_otp_challenges
        WHERE email_hash = %s
        ORDER BY created_at DESC, id DESC
        LIMIT 1
        FOR UPDATE
        """,
        (email_digest,),
    ).fetchone()


def sum_recent_otp_attempts(conn: psycopg.Connection, email_digest: bytes) -> int:
    row = conn.execute(
        """
        SELECT COALESCE(SUM(attempts), 0)
        FROM email_otp_challenges
        WHERE email_hash = %s AND created_at > now() - interval '15 minutes'
        """,
        (email_digest,),
    ).fetchone()
    return int(row[0])


def increment_otp_attempts(conn: psycopg.Connection, challenge_id: int) -> None:
    conn.execute(
        "UPDATE email_otp_challenges SET attempts = attempts + 1 WHERE id = %s",
        (challenge_id,),
    )


def consume_otp_challenge(conn: psycopg.Connection, challenge_id: int) -> None:
    conn.execute(
        "UPDATE email_otp_challenges SET consumed_at = now(), contact = '' WHERE id = %s",
        (challenge_id,),
    )


def purge_expired_otp_challenges(conn: psycopg.Connection) -> int:
    """Blank contacts on consumed/expired challenges and delete rows older than 1 hour."""
    with conn.transaction():
        conn.execute(
            """
            UPDATE email_otp_challenges
            SET contact = ''
            WHERE (consumed_at IS NOT NULL OR expires_at <= now()) AND contact <> ''
            """
        )
        cur = conn.execute(
            """
            DELETE FROM email_otp_challenges
            WHERE (consumed_at IS NOT NULL OR expires_at <= now())
              AND created_at < now() - interval '1 hour'
            """
        )
        return int(cur.rowcount or 0)
