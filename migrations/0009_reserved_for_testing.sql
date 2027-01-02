-- Status 3: reserved for testing. A snapshot holds such texts apart from
-- those it is trained on, so models are measured on them.
-- Status codes: 0 = under review, 1 = admitted, 2 = refused, 3 = reserved for testing.
-- An erasure keeps to 0, 1 and 2.

ALTER TABLE decisions DROP CONSTRAINT IF EXISTS decisions_status_check;
ALTER TABLE decisions ADD CONSTRAINT decisions_status_check CHECK (status IN (0, 1, 2, 3));

ALTER TABLE texts_current DROP CONSTRAINT IF EXISTS texts_current_status_check;
ALTER TABLE texts_current ADD CONSTRAINT texts_current_status_check CHECK (status IN (0, 1, 2, 3));

ALTER TABLE texts_history DROP CONSTRAINT IF EXISTS texts_history_status_check;
ALTER TABLE texts_history ADD CONSTRAINT texts_history_status_check CHECK (status IN (0, 1, 2, 3));
