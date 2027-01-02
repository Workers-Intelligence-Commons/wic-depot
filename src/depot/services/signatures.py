"""Signing decisions, checking a copy of a depot against a public key, and sealing private contacts."""

from collections.abc import Sequence

import psycopg

from ..domain import ids
from ..domain.keys import SEALED, DepotKeys, decision_message, key_id, verified
from ..repositories import signatures as repo
from ..repositories.lookups import get_about, owner_id_by_name


def sign_decisions(conn: psycopg.Connection, keys: DepotKeys, change_ids: Sequence[int] | None = None) -> int:
    """Sign this depot's unsigned decisions of those changes, or all of them. How many it signed."""
    depot = get_about(conn)["name"]
    with conn.cursor() as cur:
        owner_id = owner_id_by_name(cur, depot)
    rows = repo.fetch_unsigned_decisions(conn, owner_id, change_ids)
    for pk, number, account_id, status, made_at, reason in rows:
        account = f"{depot}:{int(account_id)}"
        message = decision_message(
            depot=depot, number=number, account=account, status=status, made_at=made_at, reason=reason
        )
        repo.set_decision_signature(conn, int(pk), account, keys.key_id, keys.sign(message))
    return len(rows)


def verify_decisions(conn: psycopg.Connection, public_key_hex: str) -> dict:
    """What the public key says of every decision: verified, failed (their ids), unsigned, or signed by another key.
    A decision of this depot fails too when its account is not the one its signature names."""
    public_key = bytes.fromhex(public_key_hex)
    wanted = key_id(public_key)
    depot = get_about(conn)["name"]
    report = {"verified": 0, "failed": [], "unsigned": 0, "other_keys": 0}
    for name, number, account_id, status, made_at, reason, account, key, signature in repo.fetch_decisions_to_verify(conn):
        if signature is None:
            report["unsigned"] += 1
        elif key != wanted:
            report["other_keys"] += 1
        elif verified(
            public_key,
            decision_message(depot=name, number=number, account=account, status=status, made_at=made_at, reason=reason),
            bytes(signature),
        ) and (name != depot or account == f"{depot}:{int(account_id)}"):
            report["verified"] += 1
        else:
            report["failed"].append(ids.make(name, int(number)))
    return report


def seal_contacts(conn: psycopg.Connection, keys: DepotKeys) -> int:
    """Seal the contacts stored before contacts were sealed. How many it sealed."""
    rows = repo.fetch_unsealed_contacts(conn, SEALED)
    for link_id, contact in rows:
        repo.set_contact(conn, int(link_id), keys.seal(contact))
    return len(rows)
