-- Erasure hardening: durable obsolete object sweep table, cut_texts tracking,
-- and transactional monotonic admitted_seq allocation via id_counters.
-- Pure PostgreSQL DDL reusable by future Go (sqlc) or Rust (sqlx) services.

CREATE TABLE IF NOT EXISTS obsolete_objects (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    object_key TEXT NOT NULL UNIQUE,
    erasure_id BIGINT REFERENCES erasures(id) ON DELETE SET NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS obsolete_objects_erasure_idx
    ON obsolete_objects (erasure_id)
    WHERE erasure_id IS NOT NULL;

ALTER TABLE erasures
    ADD COLUMN IF NOT EXISTS cut_texts JSONB NOT NULL DEFAULT '[]'::JSONB;

INSERT INTO id_counters (name, last_value)
VALUES (
    'erasures_admitted',
    COALESCE((SELECT MAX(admitted_seq) FROM erasures WHERE admitted_seq IS NOT NULL), 0)
)
ON CONFLICT (name) DO UPDATE
SET last_value = GREATEST(id_counters.last_value, EXCLUDED.last_value);

CREATE INDEX IF NOT EXISTS erasures_removed_texts_gin
    ON erasures USING GIN (removed_texts)
    WHERE status = 1;

CREATE INDEX IF NOT EXISTS erasures_cut_texts_gin
    ON erasures USING GIN (cut_texts)
    WHERE status = 1;

CREATE INDEX IF NOT EXISTS erasures_admitted_erased_idx
    ON erasures (admitted_seq)
    WHERE status = 1 AND erased IS NOT NULL AND erased <> '[]'::JSONB;
