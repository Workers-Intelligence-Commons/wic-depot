"""PostgreSQL connection pool, migration runner, and typed database failures."""

import hashlib
import os
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import psycopg
from psycopg_pool import ConnectionPool

DEFAULT_MIGRATIONS_DIR = Path(__file__).resolve().parents[3] / "migrations"
ADVISORY_LOCK_KEY = 0x5749435F444550  # "WIC_DEP"
MAINTENANCE_LOCK_KEY = 0x5749435F4D4149  # "WIC_MAI"


class PgError(Exception):
    """Base failure for PostgreSQL infrastructure operations."""


class MigrationError(PgError):
    """A schema migration could not be applied cleanly."""


class MigrationChecksumMismatch(MigrationError):
    """An already-applied migration file changed on disk."""


class DatabasePool:
    """Manages pooled psycopg v3 connections with autocommit and prepared statements."""

    def __init__(
        self,
        dsn: str,
        *,
        min_size: int = 1,
        max_size: int = 10,
        open_pool: bool = True,
        statement_timeout_ms: int | None = None,
    ):
        self.dsn = dsn

        def _configure(conn: psycopg.Connection) -> None:
            conn.prepared_max = 200
            if statement_timeout_ms is not None and statement_timeout_ms > 0:
                conn.execute(f"SET statement_timeout = {int(statement_timeout_ms)}", prepare=False)

        self._pool = ConnectionPool(
            conninfo=dsn,
            min_size=min_size,
            max_size=max_size,
            open=open_pool,
            kwargs={"autocommit": True, "prepare_threshold": 0},
            configure=_configure,
        )

    @contextmanager
    def connection(self) -> Iterator[psycopg.Connection]:
        """Yield a pooled connection."""
        with self._pool.connection() as conn:
            yield conn

    @contextmanager
    def transaction(self) -> Iterator[psycopg.Connection]:
        """Yield a pooled connection inside an explicit transaction."""
        with self._pool.connection() as conn, conn.transaction():
            yield conn

    def close(self) -> None:
        """Close all pooled connections."""
        self._pool.close()

    def __enter__(self) -> "DatabasePool":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()


def apply_migrations(conn: psycopg.Connection, migrations_dir: Path | None = None) -> list[str]:
    """Apply pending *.sql migrations in filename order under an advisory lock."""
    env_dir = os.environ.get("DEPOT_MIGRATIONS_DIR")
    folder = (
        Path(migrations_dir)
        if migrations_dir is not None
        else (Path(env_dir) if env_dir else DEFAULT_MIGRATIONS_DIR)
    )
    if not folder.is_dir():
        raise MigrationError(f"migrations directory does not exist: {folder}")

    files = sorted(path for path in folder.iterdir() if path.is_file() and path.suffix == ".sql")
    applied: list[str] = []

    with conn.transaction():
        conn.execute("SELECT pg_advisory_lock(%s)", (ADVISORY_LOCK_KEY,), prepare=False)

    try:
        with conn.transaction():
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS schema_migrations (
                    version TEXT PRIMARY KEY,
                    sha256 TEXT NOT NULL,
                    applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
                )
                """,
                prepare=False,
            )
            existing = dict(conn.execute("SELECT version, sha256 FROM schema_migrations").fetchall())

        for path in files:
            version = path.name
            sql = path.read_text(encoding="utf-8")
            digest = hashlib.sha256(sql.encode("utf-8")).hexdigest()
            if version in existing:
                if existing[version] != digest:
                    raise MigrationChecksumMismatch(
                        f"migration {version} checksum mismatch: applied {existing[version]}, disk {digest}"
                    )
                continue
            with conn.transaction():
                conn.execute(sql, prepare=False)
                conn.execute(
                    "INSERT INTO schema_migrations (version, sha256) VALUES (%s, %s)",
                    (version, digest),
                )
            applied.append(version)
    finally:
        with conn.transaction():
            conn.execute("SELECT pg_advisory_unlock(%s)", (ADVISORY_LOCK_KEY,), prepare=False)

    return applied


def ping(conn: psycopg.Connection) -> None:
    """Execute a lightweight connectivity check."""
    conn.execute("SELECT 1")


def try_advisory_lock(conn: psycopg.Connection, key: int) -> bool:
    """Try acquiring a non-blocking session-level PostgreSQL advisory lock."""
    row = conn.execute("SELECT pg_try_advisory_lock(%s)", (key,), prepare=False).fetchone()
    return bool(row and row[0])


def advisory_unlock(conn: psycopg.Connection, key: int) -> None:
    """Release a session-level PostgreSQL advisory lock held on conn."""
    conn.execute("SELECT pg_advisory_unlock(%s)", (key,), prepare=False)
