"""Administrative and catalog-setup services called by CLI and HTTP controllers."""

from pathlib import Path

import psycopg

from ..domain.keys import DepotKeys
from ..repositories import snapshots as snapshots_repo
from ..repositories.counts import read_counts
from ..repositories.database import apply_migrations
from ..domain.errors import NotFound
from ..repositories.lookups import add_license, get_about, init_depot, list_licenses
from .signatures import seal_contacts, sign_decisions


def initialize_depot(
    conn: psycopg.Connection,
    *,
    name: str,
    maintainer: str,
    takedown_contact: str,
    upstream_url: str | None = None,
    if_not_exists: bool = False,
) -> int | None:
    """Apply pending migrations and initialize depot metadata."""
    apply_migrations(conn)
    if if_not_exists:
        try:
            get_about(conn)
            return None
        except Exception:
            pass
    return init_depot(
        conn,
        name=name,
        maintainer=maintainer,
        takedown_contact=takedown_contact,
        upstream_url=upstream_url,
    )


def prune_history_partitions(
    conn: psycopg.Connection,
    *,
    keep_recent_snapshots: int = 2,
    min_keep_change_id: int | None = None,
) -> list[str]:
    """Drop old history partitions covered by ready frozen snapshots."""
    return snapshots_repo.drop_old_history_partitions(
        conn,
        keep_recent_snapshots=keep_recent_snapshots,
        min_keep_change_id=min_keep_change_id,
    )


def migrate_database(
    conn: psycopg.Connection, migrations_dir: Path | None = None, *, keys: DepotKeys | None = None
) -> list[str]:
    """Apply pending SQL migrations and return their filenames. With keys, also seal the contacts stored before
    contacts were sealed, and sign this depot's decisions made before decisions were signed."""
    applied = apply_migrations(conn, migrations_dir)
    if keys is not None:
        with conn.transaction():
            seal_contacts(conn, keys)
            try:
                sign_decisions(conn, keys)
            except NotFound:  # no depot yet, so no decision
                pass
    return applied


def get_counts(conn: psycopg.Connection, *, include_pending: bool = True) -> dict:
    """Return depot facet counts including optional pending deltas."""
    return read_counts(conn, include_pending=include_pending)


def create_license(
    conn: psycopg.Connection,
    account_id: int,
    code: str,
    name: str,
    text: str,
    *,
    allow_update: bool = False,
) -> int:
    """Add a license text to the depot, rejecting overwrites by default."""
    return add_license(conn, code, name, text, allow_update=allow_update, account_id=account_id)


def get_licenses(conn: psycopg.Connection) -> list[dict]:
    """Return all licenses registered on the depot."""
    return list_licenses(conn)
