"""Runtime container owning pooled DB connections, SegmentStore, auth providers, and invalidator."""

from depot import telemetry
from depot.adapters import HttpFollowTransport, ObservedSegmentStore, OidcAuthProvider, SmtpEmailSender, TerminalEmailSender
from depot.ports import EmailSender, FollowTransport, OidcProvider, OtpProvider, SegmentStore
from depot.repositories.database import DatabasePool, apply_migrations
from depot.repositories.segment_dicts import ZstdDictStore
from depot.repositories.segment_reader import ContentReader
from depot.services.accounts import AccountService
from depot.services.email_otp import EmailOtpAuthProvider
from depot.services.erasure_worker import CacheInvalidator, assert_pg_repack_available

from .config import ServiceConfig, build_segment_store


def open_db_pool(config: ServiceConfig, *, min_size: int = 1, max_size: int = 4) -> DatabasePool:
    """Open a lightweight PostgreSQL connection pool for DB-only CLI commands."""
    return DatabasePool(config.postgres_dsn, min_size=min_size, max_size=max_size)


def open_db_pool_at(dsn: str) -> DatabasePool:
    """A one-connection pool on a database named by its DSN alone, for commands that need no other setting."""
    return DatabasePool(dsn, min_size=1, max_size=1)


def build_follow_transport(upstream_url: str) -> FollowTransport:
    """Construct the HTTP adapter targeting an upstream depot's /v1/follow/* endpoints."""
    return HttpFollowTransport(upstream_url)


def build_email_sender(config: ServiceConfig) -> EmailSender | None:
    """Return the SMTP sender, else the terminal one when asked for, else None: no email login."""
    if config.smtp_config is not None:
        return SmtpEmailSender(config.smtp_config)
    if config.otp_in_terminal:
        return TerminalEmailSender()
    return None


class DepotRuntime:
    """Shared stateless service state attached to FastAPI lifespan and worker processes."""

    def __init__(
        self,
        config: ServiceConfig,
        *,
        store: SegmentStore | None = None,
        pool: DatabasePool | None = None,
        otp_provider: OtpProvider | None = None,
        oidc_provider: OidcProvider | None = None,
        statement_timeout_ms: int | None = None,
    ):
        self.config = config
        self._owns_pool = pool is None
        self.pool = (
            pool
            if pool is not None
            else DatabasePool(
                config.postgres_dsn,
                min_size=1,
                max_size=16,
                statement_timeout_ms=statement_timeout_ms,
            )
        )
        # Embedded workers run long jobs/compactions without the HTTP statement_timeout.
        self._owns_worker_pool = pool is None and config.embedded_worker
        self.worker_pool = (
            DatabasePool(config.postgres_dsn, min_size=1, max_size=2, statement_timeout_ms=None)
            if self._owns_worker_pool
            else self.pool
        )
        telemetry.watch_pool("main", self.pool)
        if self.worker_pool is not self.pool:
            telemetry.watch_pool("worker", self.worker_pool)
        self.store: SegmentStore = ObservedSegmentStore(store if store is not None else build_segment_store(config))
        self.dict_store = ZstdDictStore(self.store)
        self.reader = ContentReader(self.store, self.dict_store)
        self.accounts = AccountService(config.identity_secret)
        self.keys = self.accounts.keys
        self.oidc: OidcProvider | None = (
            oidc_provider
            if oidc_provider is not None
            else (OidcAuthProvider(config.oidc_config) if config.oidc_config is not None else None)
        )
        email_sender = build_email_sender(config)
        self.otp: OtpProvider | None = (
            otp_provider
            if otp_provider is not None
            else (
                EmailOtpAuthProvider(config.identity_secret, sender=email_sender)
                if email_sender is not None
                else None
            )
        )
        self.invalidator = CacheInvalidator(config.postgres_dsn, self.reader)
        self._embedded_worker = None
        self._started = False

    def check_pg_repack(self, *, require_cli: bool) -> None:
        if not self.config.require_pg_repack:
            return
        with self.pool.connection() as conn:
            assert_pg_repack_available(conn, require_cli=require_cli)

    def start(self) -> None:
        if self._started:
            return
        if self.config.auto_migrate:
            with self.pool.connection() as conn:
                apply_migrations(conn)
        self.check_pg_repack(require_cli=self.config.embedded_worker)
        self.invalidator.start()
        if not self.invalidator.wait_ready(timeout=10.0):
            self.invalidator.stop()
            raise RuntimeError("CacheInvalidator did not become ready")
        if self.config.embedded_worker:
            from .worker import EmbeddedWorker

            self._embedded_worker = EmbeddedWorker(
                self,
                pool=self.worker_pool,
                poll_seconds=self.config.worker_poll_seconds,
                maintenance_seconds=self.config.worker_maintenance_seconds,
            )
            self._embedded_worker.start()
        self._started = True

    def close(self) -> None:
        if self._embedded_worker is not None:
            self._embedded_worker.stop(timeout=30.0)
            self._embedded_worker = None
        self.invalidator.stop()
        if self._owns_worker_pool:
            self.worker_pool.close()
        if self._owns_pool:
            self.pool.close()
        self._started = False
