"""Environment configuration for the stateless wic-depot service and worker."""

import os
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import urlparse

from depot.adapters import LocalSegmentStore, OidcConfig, S3Config, S3SegmentStore, SmtpConfig
from depot.ports import SegmentStore


def _parse_bool(value: str | None, default: bool) -> bool:
    if value is None or not value.strip():
        return default
    return value.strip().lower() in ("1", "true", "yes", "on")


def _parse_hosts(public_url: str | None, extra: str | None) -> frozenset[str]:
    hosts = {"localhost", "127.0.0.1", "::1", "[::1]", "testserver"}
    if public_url:
        parsed = urlparse(public_url)
        if parsed.hostname:
            hosts.add(parsed.hostname.lower())
    if extra:
        for item in extra.split(","):
            clean = item.strip().lower()
            if clean:
                hosts.add(clean)
    return frozenset(hosts)


@dataclass(frozen=True)
class ServiceConfig:
    postgres_dsn: str
    identity_secret: bytes
    segment_backend: str = "local"
    segments_dir: Path = Path("/data/segments")
    s3_config: S3Config | None = None
    oidc_config: OidcConfig | None = None
    smtp_config: SmtpConfig | None = None
    otp_in_terminal: bool = False
    cookie_secure: bool = True
    public_url: str | None = None
    allowed_hosts: frozenset[str] = field(
        default_factory=lambda: frozenset({"localhost", "127.0.0.1", "::1", "[::1]", "testserver"})
    )
    request_bytes: int = 16 << 20
    max_json_values: int = 1_000_000
    request_seconds: float = 90.0
    max_concurrent_requests: int = 256
    s3_auto_create_bucket: bool = True
    embedded_worker: bool = False
    worker_poll_seconds: float = 0.5
    worker_maintenance_seconds: float = 5.0
    auto_migrate: bool = False
    require_pg_repack: bool = True
    compact_min_bytes: int = 64 << 20

    @classmethod
    def from_env(cls, env: dict[str, str] | None = None) -> "ServiceConfig":
        src = os.environ if env is None else env
        dsn = (src.get("DEPOT_POSTGRES_DSN") or src.get("DATABASE_URL") or "").strip()
        if not dsn:
            raise ValueError("DEPOT_POSTGRES_DSN must be set")

        raw_secret = src.get("DEPOT_IDENTITY_SECRET") or ""
        if not raw_secret:
            raise ValueError("DEPOT_IDENTITY_SECRET must be set")
        secret = raw_secret.encode("utf-8")

        backend = (src.get("DEPOT_SEGMENT_BACKEND") or "local").strip().lower()
        if backend not in ("local", "s3"):
            raise ValueError(f"DEPOT_SEGMENT_BACKEND must be 'local' or 's3', got {backend!r}")

        segments_dir = Path(src.get("DEPOT_SEGMENTS_DIR") or "/data/segments")
        s3_cfg = None
        if backend == "s3":
            endpoint = (src.get("DEPOT_S3_ENDPOINT") or "").strip()
            bucket = (src.get("DEPOT_S3_BUCKET") or "").strip()
            access = (src.get("DEPOT_S3_ACCESS_KEY") or "").strip()
            skey = (src.get("DEPOT_S3_SECRET_KEY") or "").strip()
            if not (endpoint and bucket and access and skey):
                raise ValueError(
                    "DEPOT_S3_ENDPOINT, DEPOT_S3_BUCKET, DEPOT_S3_ACCESS_KEY, and DEPOT_S3_SECRET_KEY are required for S3"
                )
            s3_cfg = S3Config(
                endpoint_url=endpoint,
                bucket=bucket,
                access_key=access,
                secret_key=skey,
                region=(src.get("DEPOT_S3_REGION") or "us-east-1").strip(),
                prefix=(src.get("DEPOT_S3_PREFIX") or "").strip(),
            )

        oidc_cfg = None
        issuer = (src.get("DEPOT_OIDC_ISSUER") or "").strip()
        client_id = (src.get("DEPOT_OIDC_CLIENT_ID") or "").strip()
        redirect_uri = (src.get("DEPOT_OIDC_REDIRECT_URI") or "").strip()
        if issuer and client_id and redirect_uri:
            oidc_cfg = OidcConfig(
                issuer=issuer,
                client_id=client_id,
                redirect_uri=redirect_uri,
                client_secret=(src.get("DEPOT_OIDC_CLIENT_SECRET") or None),
            )

        smtp_cfg = None
        smtp_host = (src.get("DEPOT_SMTP_HOST") or "").strip()
        smtp_from = (src.get("DEPOT_SMTP_FROM") or "").strip()
        if smtp_host and smtp_from:
            smtp_cfg = SmtpConfig(
                host=smtp_host,
                port=int(src.get("DEPOT_SMTP_PORT") or "587"),
                sender=smtp_from,
                username=(src.get("DEPOT_SMTP_USER") or None),
                password=(src.get("DEPOT_SMTP_PASSWORD") or None),
                use_tls=_parse_bool(src.get("DEPOT_SMTP_STARTTLS"), True),
            )

        public_url = (src.get("DEPOT_URL") or "").strip() or None
        allowed_hosts = _parse_hosts(public_url, src.get("DEPOT_HOSTS"))
        return cls(
            postgres_dsn=dsn,
            identity_secret=secret,
            segment_backend=backend,
            segments_dir=segments_dir,
            s3_config=s3_cfg,
            oidc_config=oidc_cfg,
            smtp_config=smtp_cfg,
            otp_in_terminal=_parse_bool(src.get("DEPOT_OTP_IN_TERMINAL"), False),
            cookie_secure=_parse_bool(src.get("DEPOT_COOKIE_SECURE"), True),
            public_url=public_url,
            allowed_hosts=allowed_hosts,
            request_bytes=int(src.get("DEPOT_REQUEST_BYTES") or str(16 << 20)),
            max_json_values=int(src.get("DEPOT_MAX_JSON_VALUES") or "1000000"),
            request_seconds=float(src.get("DEPOT_REQUEST_SECONDS") or "90"),
            max_concurrent_requests=int(src.get("DEPOT_CONNECTIONS") or "256"),
            s3_auto_create_bucket=_parse_bool(src.get("DEPOT_S3_AUTO_CREATE_BUCKET"), True),
            embedded_worker=_parse_bool(src.get("DEPOT_EMBEDDED_WORKER"), False),
            worker_poll_seconds=float(src.get("DEPOT_WORKER_POLL_SECONDS") or "0.5"),
            worker_maintenance_seconds=float(src.get("DEPOT_WORKER_MAINTENANCE_SECONDS") or "5.0"),
            auto_migrate=_parse_bool(src.get("DEPOT_AUTO_MIGRATE"), False),
            require_pg_repack=_parse_bool(src.get("DEPOT_REQUIRE_PG_REPACK"), True),
            compact_min_bytes=int(src.get("DEPOT_COMPACT_MIN_BYTES") or str(64 << 20)),
        )


def build_segment_store(config: ServiceConfig) -> SegmentStore:
    """Instantiate the configured SegmentStore adapter and verify S3 versioning is disabled."""
    if config.segment_backend == "s3":
        if config.s3_config is None:
            raise ValueError("s3_config is required when segment_backend == 's3'")
        store = S3SegmentStore(config.s3_config)
        if config.s3_auto_create_bucket:
            store.ensure_bucket_exists()
        store.assert_versioning_disabled()
        return store
    return LocalSegmentStore(config.segments_dir)
