"""Lookup tables, depot initialization, ID counters, and history partition management."""

import json

import psycopg

from ..domain import ids, kinds
from ..domain.errors import NotFound, Refused

HISTORY_PARTITION_SPAN = 10_000_000
PLAIN_KIND_ID = 1


def init_depot(
    conn: psycopg.Connection,
    *,
    name: str,
    maintainer: str,
    takedown_contact: str,
    upstream_url: str | None = None,
) -> int:
    """Initialize depot_about, primary owner, and starting kinds (plain gets id = 1)."""
    ids.check_name(name)
    if not maintainer.strip() or not takedown_contact.strip():
        raise Refused("maintainer and takedown_contact must be non-empty")

    with conn.transaction():
        existing = conn.execute("SELECT 1 FROM depot_about WHERE id = 1").fetchone()
        if existing is not None:
            raise Refused("depot is already initialized")
        conn.execute(
            """
            INSERT INTO depot_about (id, name, maintainer, takedown_contact, upstream_url)
            VALUES (1, %s, %s, %s, %s)
            """,
            (name, maintainer.strip(), takedown_contact.strip(), upstream_url),
        )
        owner_id = ensure_owner(conn, name)
        # Insert 'plain' first so its GENERATED IDENTITY id is 1 (matching texts_current_kind).
        rows = kinds.starting_rows()
        rows.sort(key=lambda r: (0 if r["id"] == kinds.PLAIN else 1, r["id"]))
        for row in rows:
            inserted = conn.execute(
                """
                INSERT INTO kinds (name, meaning, schema)
                VALUES (%s, %s, %s::JSONB)
                RETURNING id
                """,
                (row["id"], row["meaning"], row["schema"]),
            ).fetchone()
            if row["id"] == kinds.PLAIN and int(inserted[0]) != PLAIN_KIND_ID:
                raise Refused(f"expected plain kind id to be {PLAIN_KIND_ID}, got {inserted[0]}")
        for counter in ("texts", "decisions", "notices", "erasures", "erasures_admitted", "snapshots"):
            conn.execute(
                "INSERT INTO id_counters (name, last_value) VALUES (%s, 0) ON CONFLICT (name) DO NOTHING",
                (counter,),
            )
    return owner_id


def get_about(conn: psycopg.Connection) -> dict:
    row = conn.execute(
        "SELECT name, maintainer, takedown_contact, upstream_url, updated_at FROM depot_about WHERE id = 1"
    ).fetchone()
    if row is None:
        raise NotFound("depot is not initialized")
    return {
        "name": row[0],
        "maintainer": row[1],
        "takedown_contact": row[2],
        "upstream_url": row[3],
        "updated_at": row[4].isoformat(),
    }


def ensure_owner(cur, name: str) -> int:
    row = cur.execute(
        """
        INSERT INTO owners (name) VALUES (%s)
        ON CONFLICT (name) DO UPDATE SET name = EXCLUDED.name
        RETURNING id
        """,
        (name,),
    ).fetchone()
    return int(row[0])


def owner_id_by_name(conn, name: str) -> int:
    row = conn.execute("SELECT id FROM owners WHERE name = %s", (name,)).fetchone()
    if row is None:
        raise NotFound(f"unknown owner depot {name!r}")
    return int(row[0])


def owner_names(conn) -> dict[int, str]:
    return {int(i): n for i, n in conn.execute("SELECT id, name FROM owners").fetchall()}


def ensure_tag(cur, name: str) -> int:
    clean = name.strip()
    if not clean:
        raise Refused("tag name must be non-empty")
    row = cur.execute(
        """
        INSERT INTO tags (name) VALUES (%s)
        ON CONFLICT (name) DO UPDATE SET name = EXCLUDED.name
        RETURNING id
        """,
        (clean,),
    ).fetchone()
    return int(row[0])


def ensure_score_name(cur, name: str) -> int:
    clean = name.strip()
    if not clean:
        raise Refused("score name must be non-empty")
    row = cur.execute(
        """
        INSERT INTO score_names (name) VALUES (%s)
        ON CONFLICT (name) DO UPDATE SET name = EXCLUDED.name
        RETURNING id
        """,
        (clean,),
    ).fetchone()
    return int(row[0])


def add_license(
    conn: psycopg.Connection,
    code: str,
    name: str,
    text: str,
    *,
    allow_update: bool = True,
    account_id: int | None = None,
) -> int:
    clean_code = code.strip()
    if not clean_code or not name.strip() or not text.strip():
        raise Refused("license code, name, and text must be non-empty")
    with conn.transaction():
        if not allow_update:
            existing = conn.execute("SELECT 1 FROM licenses WHERE code = %s", (clean_code,)).fetchone()
            if existing is not None:
                raise Refused(f"license {clean_code!r} already exists")
        row = conn.execute(
            """
            INSERT INTO licenses (code, name, text, account_id)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (code) DO UPDATE
            SET name = EXCLUDED.name, text = EXCLUDED.text, account_id = EXCLUDED.account_id
            RETURNING id
            """,
            (clean_code, name.strip(), text, account_id),
        ).fetchone()
        return int(row[0])


def list_licenses(conn: psycopg.Connection) -> list[dict]:
    rows = conn.execute("SELECT id, code, name, text FROM licenses ORDER BY code").fetchall()
    return [{"id": int(i), "code": c, "name": n, "text": t} for i, c, n, t in rows]


def kind_map(conn) -> dict[str, tuple[int, str]]:
    """Return {kind_name: (kind_id, schema_json_str)}."""
    rows = conn.execute("SELECT id, name, schema FROM kinds").fetchall()
    return {name: (int(kid), json.dumps(schema)) for kid, name, schema in rows}


def kind_names(conn) -> dict[int, str]:
    return {int(i): n for i, n in conn.execute("SELECT id, name FROM kinds").fetchall()}


def next_id(cur, counter_name: str, count: int = 1) -> int:
    """Reserve count consecutive numeric IDs and return the first allocated number."""
    if count < 1:
        raise ValueError("count must be >= 1")
    row = cur.execute(
        """
        INSERT INTO id_counters (name, last_value) VALUES (%s, %s)
        ON CONFLICT (name) DO UPDATE SET last_value = id_counters.last_value + EXCLUDED.last_value
        RETURNING last_value
        """,
        (counter_name, count),
    ).fetchone()
    return int(row[0]) - count + 1


def parse_entity_id(conn, entity_id: str) -> tuple[int, int]:
    """Parse '<owner>-<num>' into (owner_id, entity_num)."""
    owner_name = ids.owner(entity_id)
    num = ids.number(entity_id)
    if num is None or num < 0 or entity_id != ids.make(owner_name, num):
        raise NotFound(f"invalid id {entity_id!r}")
    return owner_id_by_name(conn, owner_name), num


def ensure_history_partition(cur, change_id: int) -> None:
    """Create range partitions for texts_history and taggings_history covering change_id."""
    bucket = change_id // HISTORY_PARTITION_SPAN
    low = bucket * HISTORY_PARTITION_SPAN
    high = low + HISTORY_PARTITION_SPAN
    for table in ("texts_history", "taggings_history"):
        part_name = f"{table}_p{bucket}"
        cur.execute(
            f"CREATE TABLE IF NOT EXISTS {part_name} PARTITION OF {table} "
            f"FOR VALUES FROM ({low}) TO ({high})",
            prepare=False,
        )


def owner_name_by_id(conn: psycopg.Connection, owner_id: int) -> str:
    """Return owner name for owner_id, raising NotFound if missing."""
    row = conn.execute("SELECT name FROM owners WHERE id = %s", (owner_id,)).fetchone()
    if row is None:
        raise NotFound(f"owner {owner_id} not found")
    return row[0]
