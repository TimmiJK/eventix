DROP TABLE email_verifications;
ALTER TABLE users DROP COLUMN email_verified_at;
DROP TABLE email_jobs;
DROP TABLE auth_outbox;