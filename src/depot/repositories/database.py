"""PostgreSQL connection pool, migration runner, and typed database failures."""

import hashlib
import os
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import psycopg
from psycopg_pool import ConnectionPool

from ..telemetry import call, log

DEFAULT_MIGRATIONS_DIR = Path(__file__).resolve().parents[3] / "migrations"
ADVISORY_LOCK_KEY = 0x5749435F444550  # "WIC_DEP"
MAINTENANCE_LOCK_KEY = 0x5749435F4D4149  # "WIC_MAI"
REPOSITORIES = "depot.repositories."
SQL_VERBS = frozenset({"SELECT", "INSERT", "UPDATE", "DELETE", "WITH", "SET", "LISTEN", "VACUUM"})


class PgError(Exception):
    """Base failure for PostgreSQL infrastructure operations."""


class MigrationError(PgError):
    """A schema migration could not be applied cleanly."""


class MigrationChecksumMismatch(MigrationError):
    """An already-applied migration file changed on disk."""


class ObservedCursor(psycopg.Cursor):
    """Times and traces each statement under the repository function that sent it, never its SQL or values."""

    def execute(self, query, params=None, **options):
        with call("postgresql", *_statement(query)):
            return super().execute(query, params, **options)

    def executemany(self, query, params_seq, **options):
        with call("postgresql", *_statement(query)):
            return super().executemany(query, params_seq, **options)


def _statement(query) -> tuple[str, str | None]:
    """The SQL verb of a statement, and the repository function it comes from."""
    words = query.split(None, 1) if isinstance(query, str) else []
    verb = words[0].upper() if words and words[0].upper() in SQL_VERBS else "OTHER"
    frame = sys._getframe(2)
    while frame is not None:
        module = frame.f_globals.get("__name__", "")
        if module.startswith(REPOSITORIES) and module != __name__:
            return verb, f"{module.removeprefix(REPOSITORIES)}.{frame.f_code.co_name}"
        frame = frame.f_back
    return verb, None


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
            kwargs={"autocommit": True, "prepare_threshold": 0, "cursor_factory": ObservedCursor},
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

    def get_stats(self) -> dict[str, int]:
        """Return the pool's connection counts."""
        return self._pool.get_stats()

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
            log("migration applied", {"depot.migration": version})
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
