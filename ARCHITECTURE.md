# Target storage and serving architecture for wic-depot

`wic-depot` v2 replaces its single SQLite file with PostgreSQL for relational metadata and immutable segments for content bytes. That split lets stateless web servers scale across machines.

A single SQLite file can no longer hold both metadata and content bytes at the current scale. On OVH, `wpt-depot.sqlite` stores 166,988,720 texts in 1.7 TB, which already fills 84% of a 3.5 TB NVMe RAID. Because content bytes and metadata share that file, maintenance, backups, and upgrades run at terabyte scale, while write-ahead logging, checkpoints, and changesets amplify writes and push metadata out of memory. Separating them removes that terabyte-scale overhead and keeps database operations sized to the metadata.

## Hardware priorities and functional boundaries

`wic-depot` v2 ranks disk capacity per euro first, ahead of client latency (CPU and memory) and write concurrency. Paid cloud object buckets are outside the budget, so `wic-depot` must run on the current 3.5 TB all-NVMe dedicated server and later expand onto additional dedicated or rack servers that combine NVMe with hard drives or self-hosted object storage.

Any split between NVMe and hard drives must keep the current state of every item hot regardless of status. In practice, contributors tag, review, and admit items under review every day as much as they read admitted ones. In the live depot, 139.3 million texts are under review, 27.6 million are admitted, and 30.5 thousand are refused. Because items under review make up most of the depot and stay active every day, cold storage holds only superseded revisions and closed tag intervals.

The storage layout must satisfy these functional requirements:

- Every past content version stays readable from the same depot.
- Physical erasures remove targeted data for both full removals and partial cuts across every store `wic-depot` reaches, including metadata stored in frozen snapshots.
- Mass updates run as chunked batch operations inside the depot.
- Clones and incremental pulls stay consistent across depots through an abstract HTTP protocol.
- Public decisions link to opaque verified account identifiers with no legal names, emails, or personal data.
- The segment store supports future multimodal media (images, audio, and video) alongside plain text and JSON items, while the v2 web interface handles only text and JSON items.

Free-form user SQL queries do not carry over. The web interface replaces them with structured filters, so the internal PostgreSQL schema can evolve without breaking saved queries. Even with structured filters, content search (`in_text`) runs only when other filters have already narrowed the selection.

Backups and restores live outside both `wic-depot` and `wic-dock`. External operations tools such as `pg_dump`, `pgBackRest`, `rclone`, or `restic` handle them. To keep hot backups consistent, `wic-depot` writes new segments before committing their metadata pointers and commits pointer removals before deleting old segments. `wic-dock` keeps its role as an external store for machine outputs such as corpora, models, and translation models.

## Stateless application tier, stack, and job workers

Web processes and background workers keep no local state on disk, so operators can run multiple instances on one machine or across machines behind Caddy or nginx. The application tier keeps no `.sqlite`, `.jobs`, or `.waiting` files.

The Python stack stays thin and explicit, so a future rewrite in Go (with `sqlc`) or Rust (with Axum, Tokio, and `sqlx`) can reuse PostgreSQL, the migrations, and the stored segments without changing any data format. It consists of:

- FastAPI defines routes and validation on top of Granian, an async HTTP server written in Rust.
- `psycopg` v3 runs hand-written SQL grouped by role, with no ORM.
- Numbered `.sql` files in `migrations/` define every schema change, with no Python migration scripts such as Alembic.
- The `SegmentStore` interface isolates segment storage from business logic as a ports-and-adapters boundary.
- The `AuthProvider` interface isolates identity verification from business logic as a ports-and-adapters boundary.
- A standalone transfer script handles the one-shot import from SQLite v1 to v2 and stays outside the production Docker image.

Background jobs (mass updates, snapshots, compaction, erasures, and large imports) run from a PostgreSQL queue table. Stateless worker processes claim jobs with `SELECT ... FOR UPDATE SKIP LOCKED`, which prevents two workers across hosts from claiming the same job. The queue table stores only references such as IDs and filters, never raw content or titles, so pending jobs keep no copy of data that an erasure must remove.

## Content storage in immutable segments

Content bytes live outside PostgreSQL in immutable segments of 64 to 128 MiB, which work the same way on a local directory and on S3-compatible object storage. In a stratified sample of 501 texts from the live depot, 86.7% of compressed content parts are under 4 KiB (median 1.1 KiB compressed and 2.4 KiB uncompressed, with 0.2% at or above 1 MiB). Storing parts that small as individual files would waste most of every 4 KiB filesystem block, so a compactor packs them end to end inside each segment.

Small writes pass through a PostgreSQL staging table before compaction, so web servers avoid local disk and leave no orphan bytes after a failed transaction. Each write follows this path:

1. When a contributor adds or edits a small text, the web process writes its compressed bytes into `content_staging` inside the same PostgreSQL transaction as the metadata, so the write is durable as soon as the transaction commits.
2. A background compactor sorts staged rows by `export_key`, packs them into a sealed, immutable segment of 64 to 128 MiB, writes the segment to `SegmentStore`, updates the `content_locations` table to point at `(segment_id, offset, length, sha256, codec, dict_id)`, and deletes the compacted rows from `content_staging`.

Large media files such as long videos bypass staging and stream into dedicated immutable segments. Readers can fetch byte ranges from those segments, and workers can delete them.

Segments are sorted by `export_key` so batched corpus reads stay sequential on NVMe, self-hosted S3, and hard drives without changing `openapi.yaml` or `freight`. The initial migration writes segments sorted by `export_key`, and a background merge pass combines accumulated recent segments into `export_key`-range segments. Together, recent segments and range-sorted segments form a two-level layout.

A single `ContentReader` boundary hides whether a content part currently lives in `content_staging` or in `SegmentStore`. For a part stored in a segment, `ContentReader` fetches only the requested byte range `(segment_id, offset, length)` with `pread` on disk or HTTP `Range` requests on S3. During batched corpus reads (`/v1/contents`), `ContentReader` coalesces nearby byte ranges within a segment (for example ranges separated by less than 64 KiB) into larger sequential reads.

`SegmentStore` defines three operations on immutable objects (`put`, `read_range`, and `delete`). Configuration selects either a local directory adapter for single-host deployments or a self-hosted S3-compatible adapter for networked or multi-node storage. When operators use S3-compatible storage, object versioning must stay disabled on the segment bucket so deleting an obsolete segment does not leave an old object version behind. Among self-hosted S3 servers maintained in 2026, RustFS (Apache 2.0, Rust, erasure coding), Garage (Rust, under 1 GiB RAM), and SeaweedFS (Apache 2.0, Go, erasure coding) fit this role. MinIO Community Edition was archived in April 2026, so `wic-depot` does not target it.

Each content part records a `codec` flag. Small text parts use `zstd` with shared dictionaries stored as immutable versioned objects (`dicts/<dict_id>.zdict`) inside `SegmentStore`, so parts compressed in 2027 remain readable in 2037. Shared `zstd` dictionaries are trained strictly on verified safe public-domain texts, so erased passages cannot survive inside a dictionary. Already-compressed media formats use `none` because recompressing them wastes CPU.

Every storage transition follows a fixed write order, so external backups stay consistent without locking the depot. When sealing or replacing a segment, workers call `put` and wait for completion before committing the new `content_locations` rows in PostgreSQL. When removing an obsolete segment after an erasure, workers commit the updated pointers in PostgreSQL before calling `delete` on the old segment. So when operators back up PostgreSQL and then sync the segment store, the backup captures every segment referenced by the database snapshot, and operators can remove leftover unreferenced objects later.

## Physical erasures

Physical erasures remove targeted bytes from staging, sealed segments, frozen snapshot files, server memory caches, and dead PostgreSQL pages. Workers record erasure progress in PostgreSQL, so if a worker stops mid-run, another worker resumes the job until every targeted copy is removed.

When `wic-depot` accepts an erasure, one PostgreSQL transaction deletes or cuts all affected rows (including every version of quoting conversations tracked in `quotes` and orphaned rows in `notices`) and emits a PostgreSQL `LISTEN/NOTIFY` signal so every stateless web server clears its `ContentReader` and metadata RAM caches as soon as the signal arrives.

A high-priority background worker then removes remaining physical copies from immutable files. When targeted bytes live in a sealed segment, whether for a full removal or a partial cut, the worker batches pending erasures that touch that segment, writes a new immutable segment without the erased byte ranges, updates `content_locations` (including any changed `sha256` hash, size, or replacement content version) in one PostgreSQL transaction, and then deletes the old segment. When an erasure touches frozen snapshots, whether through a full removal or a partial cut (which changes part `sha256` hashes and sizes), the worker batches pending erasures per affected Parquet shard, rewrites those shards, and removes any orphaned notices from `manifest.json`. Segments of 64 to 128 MiB and Parquet shards of roughly 5 to 10 MiB limit how many bytes each rewrite moves while every stored file stays immutable. An erasure reaches its physically completed state only after the worker writes every replacement file and deletes every obsolete file.

Inside PostgreSQL, workers run a non-blocking `VACUUM` on touched tables and schedule `pg_repack` after erasures to rewrite affected tables or partitions physically and remove residual bytes from dead pages.

External backups already copied off-host and third-party clones sit outside `wic-depot`'s direct reach. Clones apply accepted erasures on their next pull.

## Hot and cold metadata in PostgreSQL

PostgreSQL stores metadata on NVMe and separates hot current state from cold history. In the 501-text sample from the live depot, each text averaged 3.98 revisions and 2.15 content versions, so keeping superseded revisions alongside active rows would fill hot tables, indexes, and RAM cache with inactive rows.

These hot tables serve daily reads, tagging, and review:

- `texts_current` holds one row per item with compact integer columns and arrays (`(owner_id, text_num)`, `status`, `kind_id`, `tags smallint[]`, `licenses smallint[]`, `decision_ids BIGINT[]`, `content_length`, current `content_version`, and current change reference). Integer keys and arrays keep rows narrow instead of storing text strings or separate `text_tags` and `text_licenses` join tables. Storing `decision_ids` directly lets `Depot.show` read a text's decisions in one lookup.
- `text_scores` stays a narrow separate table keyed as `(score_id, value, owner_id, text_num)` for numeric range queries.
- `text_titles` lives in its own table with a PostgreSQL `tsvector` index for word and prefix search, so mass updates to status or tags do not rewrite `text_titles` or its search index.
- `content_locations` maps `(owner_id, text_num, sha256)` to either a staging reference or `(segment_id, offset, length, sha256, codec, dict_id)`, so current, history, and snapshot reads share one indirection table.
- `decision_targets` stores one roaring bitmap per decision for both mass and single-item decisions. In the live depot, 32,455 decisions produced 768 million rows under the one-row-per-text layout, whereas one bitmap per decision keeps 32,455 rows in one uniform format.

`texts_current` carries four compact B-tree indexes on `(owner_id, text_num)`, `(status, owner_id, text_num)`, and `(status, content_length, owner_id, text_num)`, plus a partial index on `(kind_id, owner_id, text_num)` excluding `plain`. It also carries GIN indexes on `tags` and `licenses`. `Depot.search` reads `counts` to choose between selective indexes (GIN, `decision_targets`, `text_scores`, or `text_titles`) and a bounded cursor scan over a sorted B-tree index, and it keeps the existing `partial: true` behavior on sparse wide filters. These indexes replace the separate `text_tags` and `text_licenses` tables (saving 40 to 80 GB on NVMe) and custom leapfrog intersection code.

`wic-depot` separates counter writes from aggregation to avoid row-level lock contention. Each write transaction adds its deltas to an append-only `count_deltas` table without locking a shared counter row. A background worker then aggregates pending deltas into `counts` every 1 to 2 seconds.

Past revisions and closed tag intervals move into cold tables (`texts_history` and `taggings_history`) partitioned by `change_id` range. In the live depot, `taggings` alone holds 532 million rows, so moving closed intervals into partitioned history keeps historical volume out of the hot tables. Historical queries stay available inside the same depot (from those partitions for recent history, and from frozen snapshots once older partitions are dropped), while daily work reads only the hot tables.

## Chunked mass updates

Mass updates run in slices of 10,000 to 20,000 items per transaction under one logical decision, so large edits do not block other contributors or stall the commit sequence.

Workers validate business rules before writing and persist enough state in PostgreSQL to resume after a crash or stop cleanly on cancellation. Before committing the first slice, the worker checks the business rules so rule errors fail with zero rows modified. To support recovery, the PostgreSQL job queue stores the frozen selection and a resume cursor. If a worker crashes or restarts, another worker picks up the next slice under the same logical decision. If an operator cancels or stops the job mid-run, committed slices stay in place with no automatic inverse writes, and the job enters an explicit partial terminal state that records how many items were processed.

## Recent snapshots and self-contained frozen archives

Recent snapshots (for example the latest three) stay queryable in PostgreSQL while their history partitions remain attached, and older snapshots freeze into self-contained archives. `wic-depot` v2 includes snapshot freezing and partition removal from the start, because an archive frozen in 2027 must remain readable in 2037 even after the internal PostgreSQL schema changes.

When a worker creates a snapshot, it runs a read-only PostgreSQL `REPEATABLE READ` transaction that computes both the roaring bitmaps and the exact summary by kind, tag, and license from one consistent view. That transaction blocks no writers and does not depend on the asynchronously updated `counts` table.

Each frozen snapshot combines these files:

- Sharded Apache Parquet files divide the snapshot by `export_key` range (for example 64 to 128 shards of roughly 5 to 10 MiB each, sorted by `export_key`). Parquet is an open columnar format with an embedded schema and dictionary compression for repeated columns (`kind`, `licenses`, and `tags`), so standard Parquet tools can read the shards without `wic-depot` code. `/v1/listing` reads from frozen Parquet shards directly (or from PostgreSQL for unfrozen snapshots) without storing a monolithic JSON listing cache on disk, and point lookups (`api.texts`, `credits`) compute `export_key(id)` to open only one shard.
- `manifest.json` carries the archive format version, the snapshot digest, the census summary, the shard boundaries, and the full text of every license and notice referenced by the snapshot.

Frozen entries reference content parts by immutable `(text_id, sha256)` rather than physical `(segment_id, offset, length)`, so rewriting a segment to erase another item leaves older snapshots valid. Once older snapshots are frozen as self-contained archives, operators drop `texts_history` and `taggings_history` partitions outside the recent snapshot window to reclaim NVMe space.

The snapshot length view (`sizes`) runs without local disk state. A background worker builds one immutable binary index of 14 bytes per item (`length`, `owner_id`, `text_num`) from PostgreSQL for recent snapshots or from the frozen Parquet shards for older ones, and writes it to `SegmentStore` under `caches/sizes/<snapshot_id>.bin`. For each page of 50 items, web servers prefetch `2 x 50 = 100` entries of 14 bytes in one `read_range` call (roughly 1.4 KiB) to skip erased items. Erasures do not rewrite the index because it stores no text or title, and operators can purge and rebuild it at any time from those same sources.

## Verified accounts and privacy-preserving decisions

`wic-depot` v2 ties every decision to a verified account while keeping personal data out of public tables, web pages, exports, and clones. Public reads and `/v1/` routes stay unauthenticated, and only write operations require a verified account session.

Account data splits across three PostgreSQL tables by visibility:

- `accounts` is public and replicated in `follow` and exports. It stores only an opaque identifier and creation timestamp (`id`, `created_at`), with no legal names, emails, or personal data. `decisions.account_id` references this table.
- `account_links` is private and local to the depot instance. It is never exposed over HTTP, never replicated in `follow`, and never written into frozen archives. Each row links one `account_id` to a verified login method (`provider`, `subject_hash = HMAC-SHA256(DEPOT_IDENTITY_SECRET, provider + ":" + subject)`, and the verified contact), so one person can attach multiple login methods to the same account and recover the same identity across machines.
- `sessions` is local to the depot instance and stores only SHA-256 hashes of random session tokens issued to browsers in `HttpOnly; Secure` cookies.

The `AuthProvider` interface defines a ports-and-adapters boundary with two configurable adapters. `OidcAuthProvider` delegates authentication and contact verification to the organization's SSO server or any standard OIDC provider. `EmailOtpAuthProvider` serves smaller depots without SSO by sending temporary verification codes over SMTP (or printing them in the terminal of a local depot without SMTP, when `DEPOT_OTP_IN_TERMINAL` is `true`).

When an operator must contact a contributor about an incident, the operator looks up the contact through CLI admin commands only (`depot account contact <id> --by <operator account id>` and `depot decision contact <id> --by <operator account id>`). Each lookup adds a row to the private table `contact_lookups`, with the operator's `account_id`, the account looked up, and the time. The operator's account is declared on the command line, not verified. No HTTP route exposes private contacts, and `wic-depot` has no web administrator role.

## Telemetry

A depot describes its own work in traces, metrics and logs, in OpenTelemetry form. Each process sends them over OTLP to the collector that `OTEL_EXPORTER_OTLP_ENDPOINT` names, and sends nothing without it. Log lines also go to standard error.

`src/depot/telemetry.py` is the only way in. A job continues the trace of the request that queued it, through `jobs.trace_context`. A caller's own trace headers are ignored.

Telemetry can be lost and is not kept forever, so it is never the record of who did what. That record is in PostgreSQL. Telemetry carries the numbers of jobs, decisions, erasures and snapshots, which lead to it.

Telemetry may leave the machine. Never put content, a title, a search, a written reason, a contact, an IP address, a token, an account id, a raw URL, an SQL value or the message of an exception in it. FastAPI's own traces and logs stay off, because they carry raw URLs and exception messages.

Counters and durations add up across processes. The gauges `depot.jobs.*`, `depot.erasures.*`, `depot.changes.*` and `depot.maintenance.last_success` do not: each process that runs maintenance reports the same facts, so read their maximum.

## Commit-ordered clones and pulls

Clones and incremental pulls read changes in commit order through an abstract HTTP follow protocol independent of internal PostgreSQL tables. The follow protocol reads current post-erasure metadata and content rather than duplicating raw text or titles in a separate event log, and it replicates `accounts` without `account_links` or `sessions`. Under PostgreSQL MVCC, concurrent transactions can start in one order and commit in another, so filtering pulls on a sequence assigned at transaction start could skip a transaction that committed late.

To guarantee commit order without a global write lock, each write transaction records PostgreSQL's internal `xid8`. A sequencer polls `pg_snapshot_xmin()` and assigns permanent, monotonic `commit_seq` numbers to newly visible transactions whose `xid8` is below that value. Pull clients advance by `commit_seq`, so they do not skip late commits. Unlike `xid8`, which resets on restore, `commit_seq` values survive PostgreSQL restores.

`wic-depot` v2 maintains no SQLite follower engine. A local clone runs the same PostgreSQL and `SegmentStore` stack (typically with the local directory adapter).

## One-shot production migration

A standalone script outside the production Docker image migrates an existing SQLite v1 depot to PostgreSQL and `SegmentStore`. It opens `wpt-depot.sqlite` read-only, writes sealed segments sorted by `export_key` and zstd dictionaries to `SegmentStore`, converts the 32,455 historical v1 `(name, email)` decision pairs into opaque `accounts` rows plus private `account_links` entries, loads metadata into PostgreSQL, and verifies snapshot digests and counts before cutover.

The full migration can run in one shot on the existing OVH server (`ns31245164.ip-51-178-74.eu`) once operators clear an old deduplication folder. On `/dev/md4` (3.5 TB total), 560 GB are free, `~/depot/wpt-depot.sqlite` occupies 1.7 TB, and `/home/ubuntu/freight-home-dups` holds 976 GB of old scratch files. Deleting that scratch folder brings free space to roughly 1.54 TB, which fits the estimated 600 to 850 GB of compacted segments and PostgreSQL metadata. Until the v2 depot passes verification, `wpt-depot.sqlite` stays intact on the same server.
