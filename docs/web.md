# Web service and worker

The v2 web service runs FastAPI under Granian (`depot.controllers.http.asgi:create_asgi_app` with `--factory`). Any number of web instances can share one PostgreSQL 19 database and one immutable segment store (a shared local folder or an S3-compatible bucket, for example RustFS, Garage, or SeaweedFS). Object versioning must stay disabled on the S3-compatible bucket.

## Process layout

The web process (`depot serve`) serves `/v1/`, `/v1/follow/*`, `/api/`, and the compiled browser interface built from `ui/src/` into `src/depot/interface/`. It keeps a bounded in-RAM LRU cache inside `ContentReader` and runs a `LISTEN wic_depot_erasure` daemon thread (`CacheInvalidator`) that evicts erased texts when an erasure commits.

The worker process (`depot worker`, or a daemon thread inside `depot serve` when `DEPOT_EMBEDDED_WORKER=true`) claims durable jobs from PostgreSQL with `SELECT ... FOR UPDATE SKIP LOCKED` and priority ordering. Erasures run at priority 1, snapshot freeze and sizes-cache jobs run at priority 5, and mass updates run at priority 10. Maintenance ticks take a non-blocking PostgreSQL advisory lock so multiple workers never run maintenance at the same time. Both `depot serve` and `depot worker` check at startup that the `pg_repack` PostgreSQL extension is installed (and that the `pg_repack` CLI binary is in `PATH` on workers), failing immediately unless `DEPOT_REQUIRE_PG_REPACK=false` is set for local development. The worker handles expired lease recovery, chunked mass updates with upfront validation and the `partial` terminal state on cancellation, physical erasure rewrites of sealed segments and frozen Parquet archives, `VACUUM` with `pg_repack` when available (or `VACUUM FULL` on small tables and `VACUUM` alone on larger ones when `pg_repack` is absent), staging compaction, L0-to-L1 segment merging, `commit_seq` sealing, and `count_deltas` aggregation.

## Security and request limits

- The server checks the `Host` header against `localhost`, loopback addresses, `DEPOT_URL`, and `DEPOT_HOSTS`. It returns `421 misdirected` for unknown hosts.
- `DEPOT_REQUEST_BYTES` (default 16 MiB) caps request bodies, and `DEPOT_MAX_JSON_VALUES` (default 1,000,000) caps JSON payloads. The server returns `413 too_large` when a request exceeds either limit.
- Session cookies use `HttpOnly`, `SameSite=Lax`, and `Secure` (controlled by `DEPOT_COOKIE_SECURE`). The `sessions` table stores only the SHA-256 hash of each cookie token.
- No HTTP endpoint executes free-form SQL, and no HTTP endpoint exposes `account_links` or personal contacts.

## Web interface routes (`/api/`)

- Authentication: `GET /api/auth/providers`, `GET /api/auth/me` (opaque `account_id` and linked provider names only), `POST /api/auth/oidc/start`, `GET /api/auth/oidc/callback`, `POST /api/auth/otp/start`, `POST /api/auth/otp/verify`, `POST /api/auth/logout`.
- Reads: `GET /api/about`, `GET /api/counts`, `GET /api/licenses`, `POST /api/search` (structured filters only, and `in_text` requires narrowing filters matching at most 10,000 candidates), `GET /api/texts/{id}`, `GET /api/snapshots`, `GET /api/snapshots/{id}`, `GET /api/snapshots/{id}/sizes`, `GET /api/erasures`, `GET /api/erasures/{id}`, `GET /api/jobs`, `GET /api/jobs/{id}`.
- Writes (session cookie required except for public erasure requests): `POST /api/texts`, `POST /api/texts/{id}/content`, `POST /api/texts/{id}/credits`, `POST /api/licenses`, `POST /api/jobs/mass-update`, `POST /api/snapshots`, `POST /api/snapshots/{id}/freeze`, `POST /api/erasures`, `POST /api/erasures/{id}/decide`.
