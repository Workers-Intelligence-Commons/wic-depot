-- Snapshots, frozen sharded Parquet archives, and abstract follow tracking.
-- Pure PostgreSQL DDL reusable by future Go (sqlc) or Rust (sqlx) services.

CREATE TABLE snapshots (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    owner_id SMALLINT NOT NULL REFERENCES owners(id),
    snapshot_num BIGINT NOT NULL,
    name TEXT NOT NULL,
    change_id BIGINT NOT NULL REFERENCES changes(id),
    at_change_id BIGINT NOT NULL,
    made_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    origin JSONB NOT NULL DEFAULT '{"kind":"made"}'::JSONB,
    note TEXT,
    texts BIGINT NOT NULL,
    characters BIGINT NOT NULL,
    bytes BIGINT NOT NULL,
    digest TEXT NOT NULL,
    summary JSONB NOT NULL,
    UNIQUE (owner_id, snapshot_num),
    UNIQUE (owner_id, name)
);

CREATE TABLE snapshot_sets (
    snapshot_id BIGINT NOT NULL REFERENCES snapshots(id) ON DELETE CASCADE,
    part SMALLINT NOT NULL DEFAULT 0,
    owner_id SMALLINT NOT NULL REFERENCES owners(id),
    bound_change_id BIGINT NOT NULL,
    bitmap BYTEA NOT NULL,
    text_count BIGINT NOT NULL,
    PRIMARY KEY (snapshot_id, part, owner_id)
);

-- Metadata for snapshots frozen into self-contained sharded Parquet archives in SegmentStore.
CREATE TABLE frozen_snapshots (
    snapshot_id BIGINT PRIMARY KEY REFERENCES snapshots(id) ON DELETE CASCADE,
    format_version SMALLINT NOT NULL DEFAULT 1,
    manifest_key TEXT NOT NULL UNIQUE,
    manifest_sha256 BYTEA NOT NULL,
    shard_count INTEGER NOT NULL,
    frozen_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE frozen_snapshot_shards (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    snapshot_id BIGINT NOT NULL REFERENCES frozen_snapshots(snapshot_id) ON DELETE CASCADE,
    shard_index INTEGER NOT NULL,
    object_key TEXT NOT NULL UNIQUE,
    min_export_key BIGINT NOT NULL,
    max_export_key BIGINT NOT NULL,
    row_count INTEGER NOT NULL,
    byte_size BIGINT NOT NULL,
    sha256 BYTEA NOT NULL,
    UNIQUE (snapshot_id, shard_index)
);

-- Follower progress ordered by the upstream's sealed monotonic commit_seq.
CREATE TABLE pulls (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    depot_owner_id SMALLINT NOT NULL REFERENCES owners(id),
    change_id BIGINT NOT NULL REFERENCES changes(id),
    upstream_name TEXT NOT NULL,
    upstream_commit_seq BIGINT NOT NULL,
    pulled_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX pulls_upstream ON pulls (depot_owner_id, id DESC);
