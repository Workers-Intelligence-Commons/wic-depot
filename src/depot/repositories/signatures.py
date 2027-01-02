"""PostgreSQL repository for the signatures of decisions and the sealing of private contacts."""

from collections.abc import Sequence

import psycopg


def fetch_unsigned_decisions(conn: psycopg.Connection, owner_id: int, change_ids: Sequence[int] | None) -> list[tuple]:
    """(id, decision_num, account_id, status, made_at, reason) of owner_id's unsigned decisions, of those changes or
    of all of them."""
    return conn.execute(
        """
        SELECT id, decision_num, account_id, status, made_at, reason
        FROM decisions
        WHERE owner_id = %s AND signature IS NULL AND (%s::BIGINT[] IS NULL OR change_id = ANY(%s::BIGINT[]))
        ORDER BY id
        """,
        (owner_id, None if change_ids is None else list(change_ids), None if change_ids is None else list(change_ids)),
    ).fetchall()


def set_decision_signature(conn: psycopg.Connection, decision_pk: int, account: str, key: str, signature: bytes) -> None:
    conn.execute(
        "UPDATE decisions SET signed_account = %s, signed_by = %s, signature = %s WHERE id = %s",
        (account, key, signature, decision_pk),
    )


def fetch_decisions_to_verify(conn: psycopg.Connection) -> list[tuple]:
    """(owner name, decision_num, account_id, status, made_at, reason, signed_account, signed_by, signature). A mass
    decision is one row, whatever the texts it reached."""
    return conn.execute(
        """
        SELECT o.name, d.decision_num, d.account_id, d.status, d.made_at, d.reason,
               d.signed_account, d.signed_by, d.signature
        FROM decisions d JOIN owners o ON o.id = d.owner_id
        ORDER BY d.id
        """
    ).fetchall()


def fetch_unsealed_contacts(conn: psycopg.Connection, prefix: str) -> list[tuple]:
    return conn.execute(
        "SELECT id, contact FROM account_links WHERE NOT starts_with(contact, %s)", (prefix,)
    ).fetchall()


def set_contact(conn: psycopg.Connection, link_id: int, contact: str) -> None:
    conn.execute("UPDATE account_links SET contact = %s WHERE id = %s", (contact, link_id))
