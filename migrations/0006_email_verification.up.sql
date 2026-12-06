ALTER TABLE users ADD COLUMN email_verified_at timestamptz;

CREATE TABLE email_verifications (
    id uuid PRIMARY KEY,
    user_id uuid NOT NULL UNIQUE REFERENCES users(id) ON DELETE CASCADE,
    expires_at timestamptz NOT NULL,
    attempts integer NOT NULL DEFAULT 0 CHECK (attempts BETWEEN 0 AND 5),
    consumed_at timestamptz,
    code_mac bytea CHECK (octet_length(code_mac) = 32),
    issued_at timestamptz NOT NULL DEFAULT now(),
    resend_window_started_at timestamptz NOT NULL DEFAULT now(),
    resend_count integer NOT NULL DEFAULT 0 CHECK (resend_count BETWEEN 0 AND 5)
);

CREATE TABLE auth_outbox (
    message_id uuid PRIMARY KEY,
    verification_id uuid NOT NULL,
    message_type text NOT NULL,
    payload jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    published_at timestamptz,
    attempts integer NOT NULL DEFAULT 0,
    next_attempt_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX auth_outbox_pending_idx
    ON auth_outbox (next_attempt_at, created_at, message_id)
    WHERE published_at IS NULL;

CREATE TABLE email_jobs (
    message_id uuid PRIMARY KEY,
    payload bytea,
    expires_at timestamptz NOT NULL,
    state text NOT NULL DEFAULT 'pending'
        CHECK (state IN ('pending', 'accepted', 'failed', 'expired')),
    attempts integer NOT NULL DEFAULT 0,
    next_attempt_at timestamptz NOT NULL DEFAULT now(),
    sender text NOT NULL,
    provider_id text,
    finished_at timestamptz,

    CHECK ((state = 'pending') = (payload IS NOT NULL)),
    CHECK ((state = 'accepted') = (provider_id IS NOT NULL))
);

CREATE INDEX email_jobs_pending_idx
    ON email_jobs (next_attempt_at, message_id)
    WHERE state = 'pending';