-- Review fixes: monotonic erasure admission sequence, follower account mapping, and freeze state.
-- Pure PostgreSQL DDL reusable by future Go (sqlc) or Rust (sqlx) services.

CREATE SEQUENCE IF NOT EXISTS erasures_admitted_seq;

ALTER TABLE erasures
    ADD COLUMN IF NOT EXISTS admitted_seq BIGINT UNIQUE;

-- Backfill any already-admitted erasures in existing order.
UPDATE erasures
SET admitted_seq = nextval('erasures_admitted_seq')
WHERE status = 1 AND admitted_seq IS NULL;

CREATE INDEX IF NOT EXISTS erasures_admitted_seq_idx
    ON erasures (admitted_seq)
    WHERE status = 1 AND admitted_seq IS NOT NULL;

-- Maps upstream opaque account IDs to follower-local account IDs to avoid PK collisions.
CREATE TABLE IF NOT EXISTS follower_accounts (
    upstream_owner_id SMALLINT NOT NULL REFERENCES owners(id),
    upstream_account_id BIGINT NOT NULL,
    local_account_id BIGINT NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
    PRIMARY KEY (upstream_owner_id, upstream_account_id)
);

-- Tracks in-progress snapshot freezes so concurrent erasures never miss an archive being built.
ALTER TABLE frozen_snapshots
    ADD COLUMN IF NOT EXISTS state TEXT NOT NULL DEFAULT 'ready'
        CHECK (state IN ('building', 'ready'));
