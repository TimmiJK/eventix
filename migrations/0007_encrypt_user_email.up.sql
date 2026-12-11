ALTER TABLE users
    ADD COLUMN email_ciphertext bytea NOT NULL,
    ADD COLUMN email_lookup bytea NOT NULL,
    ADD CONSTRAINT users_email_lookup_key UNIQUE (email_lookup),
    ADD CONSTRAINT users_email_lookup_length
        CHECK (octet_length(email_lookup) = 32),
    DROP COLUMN email;