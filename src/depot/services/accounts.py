"""Account, session, linked-provider, and CLI-only private contact lookup services."""

import secrets
from datetime import UTC, datetime, timedelta

import psycopg

from ..domain.errors import NotFound
from ..domain.keys import DepotKeys
from ..ports.auth_provider import LinkConflict, Unauthenticated, VerifiedIdentity, subject_hash, token_hash
from ..repositories import accounts as repo
from ..repositories.lookups import owner_name_by_id, parse_entity_id

DEFAULT_SESSION_TTL = timedelta(days=30)


class AccountService:
    """Manages opaque public accounts, private account_links, and hashed sessions."""

    def __init__(self, identity_secret: bytes, *, session_ttl: timedelta = DEFAULT_SESSION_TTL):
        if not identity_secret:
            raise ValueError("DEPOT_IDENTITY_SECRET must be non-empty")
        self.identity_secret = bytes(identity_secret)
        self.keys = DepotKeys(self.identity_secret)
        self.session_ttl = session_ttl

    def resolve_or_create_account(
        self,
        conn: psycopg.Connection,
        identity: VerifiedIdentity,
        *,
        link_to_account_id: int | None = None,
    ) -> int:
        """Find or create an opaque account for a verified identity."""
        sub_hash = subject_hash(self.identity_secret, identity.provider, identity.subject)

        with conn.transaction():
            existing_account_id = repo.find_account_by_link(conn, identity.provider, sub_hash)
            if existing_account_id is not None:
                if link_to_account_id is not None and existing_account_id != link_to_account_id:
                    raise LinkConflict(
                        f"login method {identity.provider!r} is already linked to another account"
                    )
                repo.touch_account_link(conn, identity.provider, sub_hash, self.keys.seal(identity.contact))
                return existing_account_id

            if link_to_account_id is not None:
                if not repo.account_exists(conn, link_to_account_id):
                    raise Unauthenticated(f"account {link_to_account_id} does not exist")
                account_id = link_to_account_id
            else:
                account_id = repo.insert_account(conn)

            repo.insert_account_link(conn, account_id, identity.provider, sub_hash, self.keys.seal(identity.contact))
            return account_id

    def create_session(self, conn: psycopg.Connection, account_id: int) -> str:
        """Issue a random session token and store only its SHA-256 hash."""
        raw_token = secrets.token_urlsafe(32)
        digest = token_hash(raw_token)
        expires_at = datetime.now(UTC) + self.session_ttl
        with conn.transaction():
            repo.insert_session(conn, digest, account_id, expires_at)
        return raw_token

    def verify_session(self, conn: psycopg.Connection, raw_token: str | None) -> int:
        """Validate a browser session token and return its opaque account_id."""
        if not raw_token:
            raise Unauthenticated("missing session token")
        digest = token_hash(raw_token)
        account_id = repo.find_active_session_account(conn, digest)
        if account_id is None:
            raise Unauthenticated("invalid or expired session token")
        return account_id

    def revoke_session(self, conn: psycopg.Connection, raw_token: str) -> None:
        """Revoke an active session idempotently."""
        digest = token_hash(raw_token)
        with conn.transaction():
            repo.revoke_session_by_hash(conn, digest)


def public_account(conn: psycopg.Connection, account_id: int) -> dict:
    """Return strictly non-personal public fields of an account."""
    row = repo.fetch_public_account(conn, account_id)
    if row is None:
        raise LookupError(f"account {account_id} not found")
    return {"id": int(row[0]), "created_at": row[1].isoformat()}


def linked_providers(conn: psycopg.Connection, account_id: int) -> list[str]:
    """Return provider names linked to account_id without exposing contacts or hashes."""
    return repo.fetch_linked_provider_names(conn, account_id)


def lookup_account_contacts(conn: psycopg.Connection, account_id: int, *, by: int, keys: DepotKeys) -> list[dict]:
    """CLI-only admin lookup of an account's private contacts, recorded under the operator's account `by`."""
    for wanted in (by, account_id):
        if not repo.account_exists(conn, wanted):
            raise LookupError(f"account {wanted} not found")
    with conn.transaction():
        repo.insert_contact_lookup(conn, by, account_id)
        rows = repo.fetch_account_contacts(conn, account_id)
    return [
        {"provider": provider, "contact": keys.open(contact), "verified_at": verified_at.isoformat()}
        for provider, contact, verified_at in rows
    ]


def lookup_decision_contacts(
    conn: psycopg.Connection, owner_name: str, decision_num: int, *, by: int, keys: DepotKeys
) -> dict:
    """CLI-only admin lookup returning verified contacts behind a decision."""
    row = repo.fetch_decision_for_contact(conn, owner_name, decision_num)
    if row is None:
        raise LookupError(f"decision {owner_name}-{decision_num} not found")
    account_id = int(row[1])
    return {
        "decision_id": f"{owner_name}-{decision_num}",
        "account_id": account_id,
        "status": int(row[2]),
        "made_at": row[3].isoformat(),
        "reason": row[4],
        "contacts": lookup_account_contacts(conn, account_id, by=by, keys=keys),
    }


def lookup_decision_contacts_by_id(conn: psycopg.Connection, decision_id: str, *, by: int, keys: DepotKeys) -> dict:
    """CLI-only admin lookup accepting a formatted decision id like 'depot-1'."""
    owner_id, dec_num = parse_entity_id(conn, decision_id)
    try:
        owner_name = owner_name_by_id(conn, owner_id)
    except NotFound as err:
        raise LookupError(str(err)) from err
    return lookup_decision_contacts(conn, owner_name, dec_num, by=by, keys=keys)
