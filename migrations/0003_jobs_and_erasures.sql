-- Durable job queue, roaring job targets, physical erasure tracking, and pg_repack tasks.
-- Pure PostgreSQL DDL reusable by future Go (sqlc) or Rust (sqlx) services.

CREATE TABLE jobs (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    kind TEXT NOT NULL,
    state TEXT NOT NULL DEFAULT 'queued'
        CHECK (state IN ('queued', 'running', 'done', 'partial', 'failed', 'cancelled')),
    priority SMALLINT NOT NULL DEFAULT 10,
    dedup_key TEXT,
    spec JSONB NOT NULL,
    account_id BIGINT REFERENCES accounts(id),
    decision_id BIGINT REFERENCES decisions(id),
    cursor_owner_id SMALLINT,
    cursor_text_num BIGINT,
    processed_count BIGINT NOT NULL DEFAULT 0,
    total_count BIGINT NOT NULL DEFAULT 0,
    cancel_requested BOOLEAN NOT NULL DEFAULT FALSE,
    restarts INTEGER NOT NULL DEFAULT 0,
    worker_id TEXT,
    lease_expires_at TIMESTAMPTZ,
    error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at TIMESTAMPTZ
);

CREATE INDEX jobs_claimable ON jobs (priority, id) WHERE state = 'queued';

CREATE UNIQUE INDEX jobs_active_dedup ON jobs (dedup_key)
    WHERE dedup_key IS NOT NULL AND state IN ('queued', 'running');

-- Target sets for chunked jobs stored as compact roaring bitmaps per owner depot.
CREATE TABLE job_targets (
    job_id BIGINT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    owner_id SMALLINT NOT NULL REFERENCES owners(id),
    bitmap BYTEA NOT NULL,
    text_count BIGINT NOT NULL,
    PRIMARY KEY (job_id, owner_id)
);

-- Erasure requests and their public metadata (no raw text or titles ever stored).
-- Status codes: 0 = under review, 1 = admitted, 2 = refused.
CREATE TABLE erasures (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    owner_id SMALLINT NOT NULL REFERENCES owners(id),
    erasure_num BIGINT NOT NULL,
    change_id BIGINT NOT NULL REFERENCES changes(id),
    status SMALLINT NOT NULL DEFAULT 0 CHECK (status IN (0, 1, 2)),
    physical_state TEXT NOT NULL DEFAULT 'none'
        CHECK (physical_state IN ('none', 'pending', 'running', 'completed', 'failed')),
    reason TEXT,
    needles JSONB NOT NULL,
    erased JSONB,
    removed_texts JSONB NOT NULL DEFAULT '[]'::JSONB,
    decision_ids BIGINT[] NOT NULL DEFAULT '{}',
    asked_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    decided_at TIMESTAMPTZ,
    physical_completed_at TIMESTAMPTZ,
    UNIQUE (owner_id, erasure_num)
);

CREATE INDEX erasures_physical_pending ON erasures (id)
    WHERE physical_state IN ('pending', 'running');

-- Sealed segments that still hold old bytes of an admitted erasure and must be rewritten.
CREATE TABLE erasure_segment_tasks (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    erasure_id BIGINT NOT NULL REFERENCES erasures(id) ON DELETE CASCADE,
    segment_id BIGINT NOT NULL REFERENCES segments(id),
    state TEXT NOT NULL DEFAULT 'pending' CHECK (state IN ('pending', 'done', 'skipped')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    done_at TIMESTAMPTZ,
    UNIQUE (erasure_id, segment_id)
);

-- Frozen Parquet snapshot archives affected by an admitted erasure.
CREATE TABLE erasure_snapshot_tasks (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    erasure_id BIGINT NOT NULL REFERENCES erasures(id) ON DELETE CASCADE,
    snapshot_id TEXT NOT NULL,
    state TEXT NOT NULL DEFAULT 'pending' CHECK (state IN ('pending', 'done', 'skipped')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    done_at TIMESTAMPTZ,
    UNIQUE (erasure_id, snapshot_id)
);

-- Deferred VACUUM / pg_repack work to reclaim dead PostgreSQL heap/TOAST pages after erasures.
CREATE TABLE pg_repack_tasks (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    erasure_id BIGINT REFERENCES erasures(id) ON DELETE SET NULL,
    table_name TEXT NOT NULL,
    state TEXT NOT NULL DEFAULT 'pending' CHECK (state IN ('pending', 'done', 'failed')),
    repack_method TEXT,
    vacuumed_at TIMESTAMPTZ,
    repacked_at TIMESTAMPTZ,
    error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX pg_repack_pending ON pg_repack_tasks (id) WHERE state = 'pending';
