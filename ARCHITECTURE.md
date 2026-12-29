# Target storage and serving architecture for wic-depot

`wic-depot` separates its content bytes from its relational metadata so stateless web servers can scale across machines.

This split removes the single-machine ceiling of the live depot on OVH, where one 1.7 TB SQLite file already uses 84% of a 3.5 TB NVMe RAID for 166,988,720 texts. Because content bytes and metadata share that file, every backup and write-ahead log checkpoint has to move terabytes of content alongside relational rows.

## Hardware priorities and functional boundaries

The storage split puts disk capacity per euro first, ahead of client latency (CPU and memory) and write concurrency. Paid cloud object buckets such as S3 are outside the budget, so `wic-depot` must run on the current all-NVMe dedicated server (3.5 to 4 TB) and later expand onto additional dedicated or rack servers that combine NVMe with hard drives.

Any split between NVMe and hard drives has to keep the current state of every text hot regardless of status. Contributors spend their daily work tagging, reviewing, and admitting items under review as much as working with admitted ones. In the live depot, those unreviewed items account for 139.3 million texts alongside 27.6 million admitted and 30.5 thousand refused. Cold storage therefore holds superseded revisions and closed tag intervals.

Across this storage layout, `wic-depot` must satisfy five functional requirements:

- Every past content version stays readable from the same depot.
- Physical erasures remove the targeted data completely.
- Mass updates over large selections continue to run as batch operations inside the depot.
- Clones and incremental pulls keep working across depots.
- Future item kinds cover multimodal media (images, audio, and video) alongside plain text and JSON items.

Unlike those five requirements, free-form user SQL queries do not carry over. The web interface replaces them with structured filters so the internal schema can change without breaking user queries.

`wic-dock` stays outside `wic-depot`'s primary storage in its current role as an external store for machine outputs. It continues to hold backups, models, and generated corpora, which keeps backups independent of the live storage engine.

## Stateless web servers and job workers

`wic-depot`'s web processes behind Caddy and its background workers keep no local state on disk, so operators can run multiple instances on one machine or across machines. Because those processes hold no local disk state, the application tier no longer keeps local `.sqlite`, `.jobs`, or `.waiting` files.

Each web process connects directly to PostgreSQL for metadata and accesses content segments through a `SegmentStore` interface with three operations: `append`, `read`, and `wipe`. On one host, `SegmentStore` reads and writes the local segment directory directly with no extra storage daemon. When web servers run across multiple machines, the same interface can instead sit over a private network mount (such as NFSv4) or an internal HTTP range service backed by storage nodes in a rack.

Background jobs (mass updates, snapshots, and large imports) move into a PostgreSQL queue table. From that table, stateless worker processes claim jobs with `SELECT ... FOR UPDATE SKIP LOCKED`, which prevents two workers from running the same job across hosts.

## Content storage in append-only segments

Content bytes move out of PostgreSQL into append-only segment files of 256 MiB to 1 GiB, like Git packfiles. In a stratified sample of 501 texts from the live depot, 86.7% of compressed content parts are under 4 KiB (median 1.1 KiB compressed and 2.4 KiB uncompressed, with 0.2% at or above 1 MiB). Individual files for parts that small would waste most of every 4 KiB filesystem block, so each segment packs chunks end to end instead. This layout also keeps content writes out of PostgreSQL's write-ahead log and page cache.

Writers and readers access segments concurrently without locking each other out. Each writing process or worker appends to its own open segment file (for example `seg-<worker>-<sequence>.pack`), so concurrent writers do not contend on a shared file lock. Meanwhile, every process reads all segments in parallel. Readers fetch only the byte range `(segment_id, offset, length)` with `pread` on disk or HTTP `Range` requests over a network, so reading one item does not load a whole segment.

The same segment store handles both text and multimodal media. Each stored chunk carries a `codec` flag. Small text chunks use `zstd` with a shared dictionary trained on the corpus to recover space on 1 KiB payloads. By contrast, already-compressed media formats (such as JPEG, WebP, PNG, MP4, AV1, Opus, and FLAC) use `none` so writers do not spend CPU on incompressible bytes. For large media files such as long videos, writers either split the file into multi-megabyte chunks for streaming and range reads or place it in a dedicated segment so an erasure can unlink that file directly.

Once closed, a segment stays immutable except during an erasure. Backup jobs therefore copy each closed segment once instead of repeatedly copying a multi-terabyte database file.

## Physical erasures in append-only segments

Physical erasures wipe targeted content bytes in place inside append-only segments. Revisions and snapshots resolve segment byte ranges through an indirection table (`content_locations`), so an erasure updates pointers in one place. When an erasure runs, the depot appends any replacement content version to the open segment, updates `content_locations` to point at the new byte range, and overwrites the old byte range in place with zeros via `pwrite` and `fsync`.

Because segment files sit outside PostgreSQL transactions, the depot records each erasure's progress in PostgreSQL before wiping disk bytes. If a worker stops mid-run, another worker retries the erasure from that record until every targeted byte range is zeroed.

## Hot and cold metadata in PostgreSQL

PostgreSQL stores relational metadata on NVMe and splits hot operational state from cold history. On NVMe, PostgreSQL gives stateless web servers network access, native MVCC, and multi-core query execution. In the 501-text sample from the live depot, each text averaged 3.98 revisions and 2.15 content versions, so superseded revisions would bloat active tables, indexes, and RAM cache if they stayed with current rows.

Two hot tables store the current state of every item regardless of status:

- `texts_current` holds one row per item with its status, current `content_version`, kind, size, title, licenses, scores, current change reference, and current tags as a GIN-indexed integer array. That layout removes the separate `text_tags` table as well as the 167 million `text_licenses` rows and 80 million `text_scores` rows found in the live depot.
- `content_locations` maps `(text_id, content_version, part_index)` to `(segment_id, offset, length, sha256, codec)` so current reads, history reads, and snapshot reads all resolve through one table.

Two other hot tables change shape to avoid MVCC write contention and row-header bloat. In the live depot, 32,455 decisions produced 768 million `text_decisions` rows, so mass decisions store their covered IDs compactly (for example as roaring bitmaps or ID ranges) while single-item decisions stay direct rows. For aggregate `counts`, workers update totals asynchronously or in micro-batches instead of locking a shared counter row on every write, so concurrent transactions commit without colliding on global totals.

Past revisions and closed tag intervals (532 million `taggings` rows in the live depot) move into cold tables (`texts_history` and `taggings_history`) partitioned by change range. That split keeps historical queries available inside the same depot while daily tagging and review hit only the hot tables.

## Mass updates without blocking other writers

Mass updates run as chunked batch operations inside PostgreSQL so large edits do not block other writers. Workers apply each mass update in slices of 10,000 to 20,000 items per transaction under one logical decision, which keeps a single human decision intact instead of splitting it across separate web requests. Because each slice commits as a bounded transaction under PostgreSQL MVCC, other contributors can read and write concurrently instead of waiting behind a database-wide write lock.

## Hot recent snapshots and frozen archives

Recent snapshots are served directly from PostgreSQL, while older ones can be frozen into compact archive files. Both forms rely on the same minimal source of truth (roaring bitmaps of item IDs plus the reference change point), so schema changes do not break existing snapshots. As long as the latest snapshots (for example the latest three) keep their history partitions in PostgreSQL, readers query them directly.

Older snapshots can be frozen into compact binary files described by a versioned JSON schema, or into a columnar format such as Parquet that carries its own versioned schema and compresses repeated columns (`kind`, `licenses`, and `tags`). Because a frozen snapshot stores only metadata and `(id, content_version)` references, it duplicates no content segments and leaves `texts_current` untouched in PostgreSQL.

Once older snapshots are frozen, operators can drop old partitions of `texts_history` and `taggings_history` beyond the recent snapshot window to reclaim NVMe space. Only intermediate revisions and closed tag intervals that belonged to no snapshot are removed from PostgreSQL, while every frozen snapshot stays readable.

Frozen snapshot files must still respect physical erasures because they store item metadata outside PostgreSQL. To enforce that, readers filter frozen snapshots against the erased-item list (or the depot rewrites the snapshot file after a full-item erasure) so erased metadata such as titles does not reappear.

## Commit-ordered clones and pulls

Clones and incremental pulls read changes in commit order so concurrent PostgreSQL MVCC transactions do not cause skipped updates. Under MVCC, concurrent transactions can start in one order and commit in another. A pull that filters on a sequence number assigned at transaction start could therefore miss a transaction that started earlier and committed after the pull's cutoff. To prevent skipped changes, incremental pulls read a strictly ordered commit stream in PostgreSQL (either a commit-ordered change log or commit-time visibility tracking) that exposes each change only in its final commit order.

The HTTP follow protocol exposes that commit stream independently of the storage engine. Because the protocol hides the backend layout, small local clones can keep running on SQLite while the public depot runs on PostgreSQL and append-only segment files.
