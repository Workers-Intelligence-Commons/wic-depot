-- Verified accounts, opaque public decisions, catalog tables, search indexes, and partitioned history.
-- Pure PostgreSQL DDL reusable by future Go (sqlc) or Rust (sqlx) services.

-- Public opaque accounts (no legal names, emails, or personal data).
CREATE TABLE accounts (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Strictly private, instance-local verified login links.
-- Never exposed over HTTP, never replicated in follow, never exported to Parquet.
CREATE TABLE account_links (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    account_id BIGINT NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
    provider TEXT NOT NULL,
    subject_hash BYTEA NOT NULL,
    contact TEXT NOT NULL,
    verified_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (provider, subject_hash)
);

CREATE INDEX account_links_account ON account_links (account_id);

-- Instance-local browser sessions storing only SHA-256 hashes of opaque cookie tokens.
CREATE TABLE sessions (
    token_hash BYTEA PRIMARY KEY,
    account_id BIGINT NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at TIMESTAMPTZ NOT NULL,
    revoked_at TIMESTAMPTZ
);

CREATE INDEX sessions_active_account ON sessions (account_id) WHERE revoked_at IS NULL;

-- Instance-local email OTP verification challenges storing only hashes.
CREATE TABLE email_otp_challenges (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    email_hash BYTEA NOT NULL,
    code_hash BYTEA NOT NULL,
    contact TEXT NOT NULL,
    attempts SMALLINT NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at TIMESTAMPTZ NOT NULL,
    consumed_at TIMESTAMPTZ
);

CREATE INDEX email_otp_active ON email_otp_challenges (email_hash, created_at DESC)
    WHERE consumed_at IS NULL;

CREATE TABLE notices (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    owner_id SMALLINT NOT NULL REFERENCES owners(id),
    notice_num BIGINT NOT NULL,
    change_id BIGINT NOT NULL REFERENCES changes(id),
    text TEXT NOT NULL,
    UNIQUE (owner_id, notice_num)
);

-- Status codes: 0 = under review, 1 = admitted, 2 = refused.
CREATE TABLE decisions (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    owner_id SMALLINT NOT NULL REFERENCES owners(id),
    decision_num BIGINT NOT NULL,
    change_id BIGINT NOT NULL REFERENCES changes(id),
    account_id BIGINT NOT NULL REFERENCES accounts(id),
    status SMALLINT NOT NULL CHECK (status IN (0, 1, 2)),
    made_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    reason TEXT,
    UNIQUE (owner_id, decision_num)
);

CREATE INDEX decisions_change ON decisions (change_id);

-- Unified decision target map: one roaring bitmap per (decision_id, owner_id),
-- for both mass and single-item decisions.
CREATE TABLE decision_targets (
    decision_id BIGINT NOT NULL REFERENCES decisions(id) ON DELETE CASCADE,
    owner_id SMALLINT NOT NULL REFERENCES owners(id),
    bitmap BYTEA NOT NULL,
    text_count BIGINT NOT NULL,
    PRIMARY KEY (decision_id, owner_id)
);

-- Hot current state of every item regardless of status.
CREATE TABLE texts_current (
    owner_id SMALLINT NOT NULL REFERENCES owners(id),
    text_num BIGINT NOT NULL,
    revision INTEGER NOT NULL,
    change_id BIGINT NOT NULL REFERENCES changes(id),
    status SMALLINT NOT NULL CHECK (status IN (0, 1, 2)),
    kind_id SMALLINT NOT NULL REFERENCES kinds(id),
    content_version INTEGER NOT NULL,
    content_length BIGINT NOT NULL,
    content_bytes BIGINT NOT NULL,
    tags SMALLINT[] NOT NULL DEFAULT '{}',
    licenses SMALLINT[] NOT NULL DEFAULT '{}',
    decision_ids BIGINT[] NOT NULL DEFAULT '{}',
    notice_id BIGINT REFERENCES notices(id),
    title TEXT,
    authors JSONB,
    address TEXT,
    PRIMARY KEY (owner_id, text_num)
);

CREATE INDEX texts_current_status ON texts_current (status, owner_id, text_num);
CREATE INDEX texts_current_length ON texts_current (status, content_length, owner_id, text_num);
-- kind_id = 1 is reserved for 'plain' during init_depot.
CREATE INDEX texts_current_kind ON texts_current (kind_id, owner_id, text_num) WHERE kind_id <> 1;
CREATE INDEX texts_current_tags ON texts_current USING GIN (tags);
CREATE INDEX texts_current_licenses ON texts_current USING GIN (licenses);

-- Narrow separate score table for numeric range queries.
CREATE TABLE text_scores (
    score_id SMALLINT NOT NULL REFERENCES score_names(id),
    owner_id SMALLINT NOT NULL REFERENCES owners(id),
    text_num BIGINT NOT NULL,
    value REAL NOT NULL,
    content_version INTEGER NOT NULL,
    PRIMARY KEY (score_id, owner_id, text_num)
);

CREATE INDEX text_scores_value ON text_scores (score_id, value, owner_id, text_num);

-- Separate title search table so mass status/tag updates never rewrite the tsvector index.
CREATE TABLE text_titles (
    owner_id SMALLINT NOT NULL REFERENCES owners(id),
    text_num BIGINT NOT NULL,
    title TEXT NOT NULL,
    title_tsv TSVECTOR GENERATED ALWAYS AS (to_tsvector('simple', title)) STORED,
    PRIMARY KEY (owner_id, text_num)
);

CREATE INDEX text_titles_tsv ON text_titles USING GIN (title_tsv);

-- Conversation excerpt references used by erasures to locate quoting conversations.
CREATE TABLE quotes (
    conv_owner_id SMALLINT NOT NULL REFERENCES owners(id),
    conv_num BIGINT NOT NULL,
    version INTEGER NOT NULL,
    target_owner_id SMALLINT NOT NULL REFERENCES owners(id),
    target_num BIGINT NOT NULL,
    PRIMARY KEY (conv_owner_id, conv_num, version, target_owner_id, target_num)
);

CREATE INDEX quotes_target ON quotes (target_owner_id, target_num);

-- Currently open tag assignments (closed intervals move into taggings_history).
CREATE TABLE taggings_open (
    owner_id SMALLINT NOT NULL REFERENCES owners(id),
    text_num BIGINT NOT NULL,
    tag_id SMALLINT NOT NULL REFERENCES tags(id),
    joined_change BIGINT NOT NULL,
    PRIMARY KEY (owner_id, text_num, tag_id)
);

-- Partitioned cold history tables (by change_id range, dropped once older snapshots are frozen).
CREATE TABLE texts_history (
    owner_id SMALLINT NOT NULL,
    text_num BIGINT NOT NULL,
    revision INTEGER NOT NULL,
    change_id BIGINT NOT NULL,
    status SMALLINT NOT NULL CHECK (status IN (0, 1, 2)),
    kind_id SMALLINT NOT NULL,
    content_version INTEGER NOT NULL,
    content_length BIGINT NOT NULL,
    content_bytes BIGINT NOT NULL,
    licenses SMALLINT[] NOT NULL DEFAULT '{}',
    notice_id BIGINT,
    title TEXT,
    authors JSONB,
    address TEXT,
    scores JSONB,
    PRIMARY KEY (change_id, owner_id, text_num, revision)
) PARTITION BY RANGE (change_id);

CREATE INDEX texts_history_lookup ON texts_history (owner_id, text_num, revision);

CREATE TABLE texts_history_p0 PARTITION OF texts_history
    FOR VALUES FROM (0) TO (10000000);

CREATE TABLE taggings_history (
    owner_id SMALLINT NOT NULL,
    text_num BIGINT NOT NULL,
    tag_id SMALLINT NOT NULL,
    joined_change BIGINT NOT NULL,
    left_change BIGINT NOT NULL,
    change_id BIGINT NOT NULL,
    PRIMARY KEY (change_id, owner_id, text_num, tag_id, joined_change)
) PARTITION BY RANGE (change_id);

CREATE INDEX taggings_history_text ON taggings_history (owner_id, text_num, joined_change);

CREATE TABLE taggings_history_p0 PARTITION OF taggings_history
    FOR VALUES FROM (0) TO (10000000);
