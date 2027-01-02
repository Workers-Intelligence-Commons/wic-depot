# HTTP contract (`/v1/` and `/v1/follow/*`)

Other services reach a depot only over HTTP under `/v1/`. [openapi.yaml](../openapi.yaml) describes the core read-only routes, and `/v1/follow/*` handles replication. Every `/v1/` route only reads and accepts unauthenticated requests. Error responses use `application/problem+json` with `{status, code, detail}`, where `code` is one of `invalid` (400), `not_found` (404), `refused` (422), `internal` (500), `unavailable` (503), `too_large` (413), `unsupported_media_type` (415), `misdirected` (421), or `timeout` (504).

The server compresses responses of at least 256 bytes with `zstd` when `Accept-Encoding` includes `zstd`.

## Depot and health

- `GET /v1/health` returns `204` with the service's version in the `Service-Version` header.
- `GET /v1/about` returns `name`, `maintainer`, `takedown_contact`, `upstream`, `format` (`2`), `revision`, `change`, and `public_key`, the Ed25519 key in hexadecimal that checks the signature of each decision the depot made.

## Snapshots

- `GET /v1/snapshots` lists snapshots newest first, filtered optionally by `owner`, `name`, and `limit` (1 to 1000).
- `GET /v1/snapshots/{snapshot}` returns one snapshot with its `wpt-snapshot-1` SHA-256 `digest` and `summary`.
- `POST /v1/snapshots/{snapshot}/listing` returns `{entries, after}` ordered by `(export_key, owner, number, piece)`. Plain texts longer than 1,048,576 characters split into pieces named `<id>#<piece>`. Removed texts are skipped.
- `POST /v1/snapshots/{snapshot}/reserved-listing` returns, in the same form, the texts reserved for testing that the snapshot holds apart. No other route of a snapshot gives them, and its `texts`, `characters` and `bytes` leave them out.
- `GET /v1/snapshots/{snapshot}/listing-size` returns `{entries, long_texts, pieces, piece_characters}`.
- `GET /v1/snapshots/{snapshot}/sample?points=N` returns up to `N` whole texts spread across the listing.
- `POST /v1/snapshots/{snapshot}/texts` maps requested IDs to `{revision, kind, tags, bytes}` at the snapshot bound. It omits erased texts.
- `POST /v1/snapshots/{snapshot}/held` returns the requested IDs recorded in the snapshot bitmaps, including texts erased afterwards.

## Content, matches, quotes, credits, and erasures

- `GET /v1/texts/{text}/revisions/{revision}/content` returns UTF-8 bytes for a text revision and accepts either `piece` or both `start` and `end`.
- `POST /v1/contents` returns length-prefixed frames (`<byte_len>\n<utf8_bytes>`) after confirming every requested item exists.
- `POST /v1/matches` evaluates quote selectors (`exact`, `prefix`, `suffix`) and optionally returns matching piece indices when `pieced` is true.
- `POST /v1/quotes` returns the plain text IDs quoted by each requested conversation.
- `POST /v1/credits` returns `{kind, title, authors, address, licenses, tags, notice, scores}` for each requested `{id, revision}`.
- `POST /v1/licenses` and `POST /v1/notices` return stored texts for existing IDs in the requested order.
- `GET /v1/erasures?since=MARK` returns `{mark, erasures}` for admitted erasures with `admitted_seq > MARK`.

## Follow protocol

Followers replicate an upstream depot over read-only HTTP routes ordered by sealed monotonic `commit_seq`. The worker advances `commit_seq` during maintenance.

- `GET /v1/follow/head` returns `{name, format, commit_seq, latest_change_id}` for already-sealed changes.
- `POST /v1/follow/changes` accepts `{since_seq, limit}` and returns sealed events and current post-erasure rows for `texts`, `content_versions`, `decisions`, `erasures`, `snapshots`, `licenses`, `kinds`, `notices`, and opaque `accounts` (never `account_links`, `sessions`, or `email_otp_challenges`).
- `POST /v1/follow/parts` returns base64-encoded current content parts (or `missing: true` if erased since).
