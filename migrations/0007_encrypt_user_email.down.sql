ALTER TABLE users
    DROP COLUMN email_ciphertext bytea NOT NULL,
    DROP COLUMN email_lookup bytea NOT NULL,
    ADD COLUMN email VARCHAR(255) NOT NULL,
    ADD CONSTRAINT users_email_key UNIQUE (email),
    DROP CONSTRAINT users_email_lookup_key,
    DROP CONSTRAINT users_email_lookup_length;
