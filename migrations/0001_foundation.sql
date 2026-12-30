-- Foundation schema for wic-depot v2.
-- Pure PostgreSQL DDL so future Go (sqlc) or Rust (sqlx) services reuse the same migrations.

CREATE TABLE owners (
    id SMALLINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name TEXT NOT NULL UNIQUE
);

CREATE TABLE kinds (
    id SMALLINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name TEXT NOT NULL UNIQUE,
    meaning TEXT NOT NULL,
    schema JSONB NOT NULL
);

CREATE TABLE licenses (
    id SMALLINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    code TEXT NOT NULL UNIQUE,
    name TEXT NOT NULL,
    text TEXT NOT NULL
);

CREATE TABLE tags (
    id SMALLINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name TEXT NOT NULL UNIQUE
);

CREATE TABLE score_names (
    id SMALLINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name TEXT NOT NULL UNIQUE
);

CREATE TABLE depot_about (
    id SMALLINT PRIMARY KEY CHECK (id = 1),
    name TEXT NOT NULL,
    maintainer TEXT NOT NULL,
    takedown_contact TEXT NOT NULL,
    upstream_url TEXT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE id_counters (
    name TEXT PRIMARY KEY,
    last_value BIGINT NOT NULL
);

-- Commit-ordered change log: writers record xid8 with no global lock;
-- the sequencer seals committed rows with xid < pg_snapshot_xmin() into commit_seq.
CREATE TABLE changes (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    kind TEXT NOT NULL,
    made_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    xid xid8 NOT NULL DEFAULT pg_current_xact_id(),
    commit_seq BIGINT UNIQUE
);

CREATE INDEX changes_unsealed ON changes (xid, id) WHERE commit_seq IS NULL;

CREATE TABLE commit_seq_state (
    id SMALLINT PRIMARY KEY CHECK (id = 1),
    last_seq BIGINT NOT NULL DEFAULT 0
);

INSERT INTO commit_seq_state (id, last_seq) VALUES (1, 0);

-- Immutable versioned zstd dictionaries stored in SegmentStore.
-- Dictionaries are trained strictly on verified safe public-domain texts.
CREATE TABLE zstd_dicts (
    id SMALLINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    object_key TEXT NOT NULL UNIQUE,
    byte_size INTEGER NOT NULL,
    sha256 BYTEA NOT NULL,
    source_note TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Immutable segment objects (64 to 128 MiB typical, or dedicated media segments).
CREATE TABLE segments (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    object_key TEXT NOT NULL UNIQUE,
    level SMALLINT NOT NULL DEFAULT 0,
    min_export_key BIGINT,
    max_export_key BIGINT,
    byte_size BIGINT NOT NULL,
    part_count INTEGER NOT NULL DEFAULT 0,
    sha256 BYTEA NOT NULL,
    dedicated BOOLEAN NOT NULL DEFAULT FALSE,
    state TEXT NOT NULL DEFAULT 'active' CHECK (state IN ('active', 'obsolete', 'deleted')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX segments_active_level ON segments (level, min_export_key)
    WHERE state = 'active' AND NOT dedicated;

-- Staging table for small writes committed alongside metadata before compaction.
CREATE TABLE content_staging (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    owner_id SMALLINT NOT NULL REFERENCES owners(id),
    text_num BIGINT NOT NULL,
    export_key BIGINT NOT NULL,
    sha256 BYTEA NOT NULL,
    codec TEXT NOT NULL CHECK (codec IN ('none', 'zstd')),
    dict_id SMALLINT REFERENCES zstd_dicts(id),
    payload BYTEA NOT NULL,
    raw_bytes INTEGER NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (owner_id, text_num, sha256)
);

CREATE INDEX content_staging_export_order ON content_staging (export_key, owner_id, text_num, sha256);

-- Single indirection table for every content part (staged or inside an immutable segment).
CREATE TABLE content_locations (
    owner_id SMALLINT NOT NULL REFERENCES owners(id),
    text_num BIGINT NOT NULL,
    sha256 BYTEA NOT NULL,
    export_key BIGINT NOT NULL,
    storage TEXT NOT NULL CHECK (storage IN ('staging', 'segment')),
    staging_id BIGINT REFERENCES content_staging(id) ON DELETE SET NULL,
    segment_id BIGINT REFERENCES segments(id),
    byte_offset BIGINT,
    byte_length INTEGER,
    raw_bytes INTEGER NOT NULL,
    codec TEXT NOT NULL CHECK (codec IN ('none', 'zstd')),
    dict_id SMALLINT REFERENCES zstd_dicts(id),
    PRIMARY KEY (owner_id, text_num, sha256),
    CHECK (
        (storage = 'staging' AND staging_id IS NOT NULL AND segment_id IS NULL)
        OR (storage = 'segment' AND segment_id IS NOT NULL AND byte_offset IS NOT NULL AND byte_length IS NOT NULL)
    )
);

CREATE INDEX content_locations_segment ON content_locations (segment_id, byte_offset)
    WHERE storage = 'segment';

CREATE INDEX content_locations_staging ON content_locations (staging_id)
    WHERE storage = 'staging';

CREATE TABLE content_versions (
    owner_id SMALLINT NOT NULL REFERENCES owners(id),
    text_num BIGINT NOT NULL,
    version INTEGER NOT NULL,
    change_id BIGINT NOT NULL REFERENCES changes(id),
    kind_id SMALLINT NOT NULL REFERENCES kinds(id),
    parts JSONB NOT NULL,
    char_length BIGINT NOT NULL,
    byte_length BIGINT NOT NULL,
    PRIMARY KEY (owner_id, text_num, version)
);

CREATE INDEX content_versions_long ON content_versions (owner_id, text_num, version)
    WHERE char_length > 1048576;

-- Lock-free append-only counter deltas aggregated asynchronously into counts.
CREATE TABLE count_deltas (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    facet TEXT NOT NULL,
    name TEXT NOT NULL,
    texts BIGINT NOT NULL DEFAULT 0,
    characters BIGINT NOT NULL DEFAULT 0,
    bytes BIGINT NOT NULL DEFAULT 0
);

CREATE TABLE counts (
    facet TEXT NOT NULL,
    name TEXT NOT NULL,
    texts BIGINT NOT NULL,
    characters BIGINT NOT NULL DEFAULT 0,
    bytes BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (facet, name)
);
