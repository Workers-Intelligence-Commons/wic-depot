-- Each decision is signed by the depot that made it, with the key whose
-- public part /v1/about gives. signed_account names the account as that depot
-- knew it, `<depot>:<account_id>`, since a follower renumbers accounts.
-- NULL on a decision made before decisions were signed.
ALTER TABLE decisions ADD COLUMN IF NOT EXISTS signed_account TEXT;
ALTER TABLE decisions ADD COLUMN IF NOT EXISTS signed_by TEXT;
ALTER TABLE decisions ADD COLUMN IF NOT EXISTS signature BYTEA;

-- A sign-in code no longer keeps the address it was sent to: the person gives it again with the code.
UPDATE email_otp_challenges SET contact = '' WHERE contact <> '';
