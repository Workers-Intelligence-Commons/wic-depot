-- The account responsible for each license, snapshot and private contact lookup.
-- account_id is the same opaque account as in decisions. It is NULL on a row
-- whose account this depot does not know.

ALTER TABLE licenses
    ADD COLUMN IF NOT EXISTS account_id BIGINT REFERENCES accounts(id);

ALTER TABLE snapshots
    ADD COLUMN IF NOT EXISTS account_id BIGINT REFERENCES accounts(id);

-- Private to this depot, as account_links is: never served over HTTP nor replicated.
CREATE TABLE IF NOT EXISTS contact_lookups (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    account_id BIGINT NOT NULL REFERENCES accounts(id),
    looked_up_account_id BIGINT NOT NULL REFERENCES accounts(id),
    made_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
