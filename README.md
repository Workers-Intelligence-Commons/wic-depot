# wic-depot

A depot stores texts and structured items for model training, with their licenses, credits, decisions, erasures, and snapshots. Every item carries its license and its credits. Only a human admits or refuses an item. A snapshot freezes the set of texts admitted at one moment so later work can read the same set again. An admitted erasure removes the targeted passages from PostgreSQL, sealed segments, caches, and frozen Parquet archives.

A v2 depot stores metadata in PostgreSQL 19 and content in immutable object segments. Those segments live in a local directory or an S3-compatible store, for example RustFS, Garage, or SeaweedFS. A stateless FastAPI and Granian process serves HTTP requests, and a background worker runs either as an embedded thread inside `depot serve` or as a separate `depot worker` process.

## Authentication and privacy

Writing to the depot requires a verified session cookie issued through OpenID Connect (SSO) or an 8-digit email one-time code. People can link more than one login method to one account.

Public tables, HTTP responses, snapshots, exports, and `follow` feeds expose only an opaque numeric `account_id`. Verified contacts live only in the instance-local private table `account_links`, sealed with a key drawn from `DEPOT_IDENTITY_SECRET`, and no HTTP route exposes that table. Operators look up who made a decision only from the command line. These commands perform that lookup:

```sh
depot account contact <account_id> --by <your_account_id>
depot decision contact <decision_id> --by <your_account_id>
```

Each lookup is recorded in the private table `contact_lookups` with the account given to `--by`, before the contact is printed.

## Local development with Docker Compose

Clone the repository with submodules and start the local development stack (PostgreSQL 19, RustFS, and a single `depot` container on `http://127.0.0.1:8000` with `DEPOT_EMBEDDED_WORKER=true`):

```sh
git clone --recurse-submodules https://github.com/Workers-Intelligence-Commons/wic-depot
cd wic-depot
docker compose -f compose.dev.yaml up -d --build --wait
```

All settings already have local-development defaults in `compose.dev.yaml`. Copy `.env.example` to `.env` only when overriding them (for example to configure OIDC or SMTP). To sign in without an SMTP server, enter any email address in the web app and read the code with `docker compose -f compose.dev.yaml logs depot`. Production deployment configuration lives outside this repository. The container image excludes `apsw`, SQLite code, and the one-shot v1-to-v2 transfer script.

## Running without Docker

Running without Docker requires Python 3.14, [uv](https://docs.astral.sh/uv/), PostgreSQL 19, and [Bun](https://bun.sh) for building the browser interface.

```sh
uv sync
cd ui && bun run build && cd ..
export DEPOT_POSTGRES_DSN="postgresql://depot:secret@127.0.0.1:5432/depot"
export DEPOT_IDENTITY_SECRET="$(openssl rand -hex 32)"
export DEPOT_SEGMENT_BACKEND=local
export DEPOT_SEGMENTS_DIR="$PWD/segments"
uv run depot init --name my-depot --maintainer "Your name" --takedown-contact you@example.org
uv run depot serve --host 127.0.0.1 --port 8000
```

Run the background worker in a second shell:

```sh
uv run depot worker
```

Run `uv run depot --help` for the full command list (`init`, `migrate`, `serve`, `worker`, `account contact`, `decision contact`, `jobs list`, `jobs cancel`, `snapshot new`, `snapshot list`, `snapshot freeze`, `pull`).

## Migrating a v1 SQLite depot

The one-shot transfer script lives at `tools/migrate_v1_to_v2.py`, outside the production image. Install the optional `migrate` extra on the operator machine to get `apsw`:

```sh
uv sync --extra migrate
uv run python tools/migrate_v1_to_v2.py path/to/v1-depot.sqlite \
  --pg-dsn "$DEPOT_POSTGRES_DSN" \
  --identity-secret "$DEPOT_IDENTITY_SECRET" \
  --backend local --segments-dir ./segments
```

The script opens the source SQLite file read-only. It packs content parts into immutable segments sorted by `export_key`. It converts each unique `(name, email)` pair from v1 decisions into an opaque `accounts` row and a private `account_links` row. Before exiting, it verifies row counts, snapshot digests, readable content parts, and that legacy emails do not appear in public tables.

## Calling the HTTP API

`openapi.yaml` describes the read-only `/v1/` routes and their limits, including `GET /v1/health` (204 with `Service-Version`). The `/v1/follow/*` endpoints expose the commit-ordered HTTP replication protocol, returning post-erasure state without `account_links`, `sessions`, or `email_otp_challenges`.

The web interface uses `/api/` for session login, structured search, content writes, mass-update jobs (including the `partial` terminal state on cancellation), snapshots, and erasures.

## Settings

| Variable | Purpose |
| --- | --- |
| `DEPOT_POSTGRES_DSN` | PostgreSQL 19 connection URI |
| `DEPOT_IDENTITY_SECRET` | Secret that hashes sign-in subjects, seals contacts, and signs decisions. A depot with another secret finds no account by its sign-in, reads no contact, and signs with another key |
| `DEPOT_SEGMENT_BACKEND` | `s3` (default in Compose) or `local` |
| `DEPOT_SEGMENTS_DIR` | Local directory when `DEPOT_SEGMENT_BACKEND=local` |
| `DEPOT_S3_ENDPOINT`, `DEPOT_S3_BUCKET`, `DEPOT_S3_ACCESS_KEY`, `DEPOT_S3_SECRET_KEY`, `DEPOT_S3_REGION`, `DEPOT_S3_PREFIX` | S3-compatible bucket settings (versioning must stay disabled) |
| `DEPOT_OIDC_ISSUER`, `DEPOT_OIDC_CLIENT_ID`, `DEPOT_OIDC_CLIENT_SECRET`, `DEPOT_OIDC_REDIRECT_URI` | Optional OIDC SSO login provider |
| `DEPOT_SMTP_HOST`, `DEPOT_SMTP_PORT`, `DEPOT_SMTP_FROM`, `DEPOT_SMTP_USER`, `DEPOT_SMTP_PASSWORD`, `DEPOT_SMTP_STARTTLS` | Optional SMTP settings for 8-digit email OTP login |
| `DEPOT_OTP_IN_TERMINAL` | Print email OTP codes in the depot's output when no SMTP server is set (default `false`; `true` in `compose.dev.yaml`). Whoever reads that output can sign in as anyone: keep it `false` on a shared depot. |
| `DEPOT_COOKIE_SECURE` | Sets `Secure` on session cookies (default `true`). Set it to `false` only for local plain HTTP. |
| `DEPOT_URL`, `DEPOT_HOSTS` | Public URL and allowed `Host` header names |
| `DEPOT_REQUEST_BYTES`, `DEPOT_MAX_JSON_VALUES`, `DEPOT_REQUEST_SECONDS` | Request body size, JSON value count, and timeout limits enforced on incoming HTTP requests |
| `DEPOT_EMBEDDED_WORKER` | Run the background job and maintenance loop inside `depot serve` as a daemon thread (default `false`; `true` in `compose.dev.yaml`). When `false`, run `depot worker` separately. |
| `DEPOT_REQUIRE_PG_REPACK` | Fail fast at startup when the PostgreSQL `pg_repack` extension (and the `pg_repack` CLI binary on workers) is missing (default `true`; `false` in `compose.dev.yaml` for local dev). |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | Address of an OpenTelemetry collector that takes OTLP over HTTP, for example `http://127.0.0.1:4318`. Traces, metrics and logs are sent there. Nothing is sent when it is unset. The other standard `OTEL_*` variables of the Python SDK apply too. |
| `DEPOT_MIGRATIONS_DIR` | Override location of numbered `.sql` migration files |

## Backups

`wic-depot` does not include backup or restore commands. Operators back up PostgreSQL and the segment store with external tools. The depot writes new immutable objects before PostgreSQL commits pointers to them, and it deletes obsolete objects only after PostgreSQL commits the swap.

A copy of the database can be published. It holds no readable contact, since only `DEPOT_IDENTITY_SECRET` opens them. Leave out the `sessions` table: a session of the copy would let its cookie in. Anyone checks the decisions of a copy against the public key that `/v1/about` gives, with no other setting:

```sh
DEPOT_POSTGRES_DSN=postgresql://... depot decisions verify --public-key KEY
```

The command lists each decision that its signature no longer matches, and exits with 1 when there is one. A signature covers a decision's depot, number, account, status, time and reason, not the texts it reached, since an admitted erasure removes some of them.

## Documents

- [Requirements](docs/requirements.md): rules every decision must satisfy
- [Licenses](docs/licenses.md): accepted licenses and rules
- [Conversations](docs/chat-format.md): JSON format for conversation items
- [HTTP contract](docs/api.md): `/v1/` and `/v1/follow/*` routes and error codes
- [Web service](docs/web.md): stateless FastAPI/Granian server, workers, and limits
- [Contributing](CONTRIBUTING.md): development and commit sign-off rules

## License

Code and documentation are licensed under [AGPL-3.0-or-later](LICENSE). Monograms from [wic-design-system](https://github.com/Workers-Intelligence-Commons/wic-design-system) retain all rights, and you must replace them if you redistribute the web interface under another name.
