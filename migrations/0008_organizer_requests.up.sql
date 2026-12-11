CREATE TABLE organizer_requests (
    id          uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id     uuid NOT NULL REFERENCES users(id),
    reason      text NOT NULL CHECK (char_length(btrim(reason)) BETWEEN 1 AND 500),
    status      text NOT NULL DEFAULT 'pending'
                CHECK (status IN ('pending', 'approved', 'rejected')),
    created_at  timestamptz NOT NULL DEFAULT now(),
    reviewed_by uuid REFERENCES users(id),
    reviewed_at timestamptz,

    CHECK (
        (status = 'pending' AND reviewed_by IS NULL AND reviewed_at IS NULL)
        OR
        (status IN ('approved', 'rejected')
            AND reviewed_by IS NOT NULL AND reviewed_at IS NOT NULL)
    )
);

CREATE UNIQUE INDEX organizer_requests_one_pending_per_user
    ON organizer_requests (user_id)
    WHERE status = 'pending';

CREATE INDEX organizer_requests_pending_queue
    ON organizer_requests (created_at, id)
    WHERE status = 'pending';