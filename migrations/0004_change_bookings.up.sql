BEGIN;

DROP TABLE bookings;

CREATE TABLE bookings (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id uuid NOT NULL REFERENCES users (id) ON DELETE RESTRICT,
    event_id uuid NOT NULL REFERENCES events (id) ON DELETE RESTRICT,
    status text NOT NULL DEFAULT 'HELD',
    expires_at timestamptz NOT NULL,
    unit_price_minor bigint NOT NULL CHECK (unit_price_minor > 0),
    total_amount_minor bigint NOT NULL CHECK (total_amount_minor > 0),
    currency text NOT NULL CHECK (currency = 'RUB'),
    idempotency_key text NOT NULL CHECK (btrim(idempotency_key) <> ''),
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),

    CONSTRAINT bookings_status_valid
        CHECK (status IN ('HELD', 'CONFIRMED', 'CANCELLED', 'EXPIRED')),
    CONSTRAINT bookings_id_event_unique UNIQUE (id, event_id),
    CONSTRAINT bookings_user_idempotency_unique UNIQUE (user_id, idempotency_key)
);

CREATE INDEX idx_bookings_user_id ON bookings (user_id);
CREATE INDEX idx_bookings_event_id ON bookings (event_id);
CREATE INDEX idx_bookings_status ON bookings (status);
CREATE INDEX idx_bookings_held_expires_at
    ON bookings (expires_at, id) WHERE status = 'HELD';

CREATE TABLE event_inventory (
    event_id uuid PRIMARY KEY REFERENCES events (id) ON DELETE CASCADE,
    inventory_version bigint NOT NULL DEFAULT 0 CHECK (inventory_version >= 0)
);

CREATE TABLE event_seats (
    event_id uuid NOT NULL REFERENCES event_inventory (event_id) ON DELETE CASCADE,
    seat_number bigint NOT NULL CHECK (seat_number > 0),
    seat_status text NOT NULL DEFAULT 'AVAILABLE',
    current_booking_id uuid,

    PRIMARY KEY (event_id, seat_number),

    FOREIGN KEY (current_booking_id, event_id)
        REFERENCES bookings (id, event_id) ON DELETE RESTRICT,

    CONSTRAINT event_seats_assignment_valid CHECK (
        (seat_status = 'AVAILABLE' AND current_booking_id IS NULL)
        OR (seat_status IN ('HELD', 'SOLD') AND current_booking_id IS NOT NULL)
    )
);

CREATE TABLE booking_seats (
    booking_id uuid NOT NULL,
    event_id uuid NOT NULL,
    seat_number bigint NOT NULL,

    PRIMARY KEY (booking_id, seat_number),

    FOREIGN KEY (booking_id, event_id)
        REFERENCES bookings (id, event_id) ON DELETE CASCADE,

    FOREIGN KEY (event_id, seat_number)
        REFERENCES event_seats (event_id, seat_number) ON DELETE RESTRICT
);

CREATE TABLE inventory_add_operations (
    event_id uuid NOT NULL REFERENCES event_inventory (event_id) ON DELETE CASCADE,
    operation_id uuid NOT NULL,
    quantity bigint NOT NULL CHECK (quantity > 0),
    inventory_version bigint NOT NULL CHECK (inventory_version > 0),

    PRIMARY KEY (event_id, operation_id)
);

ALTER TABLE events
    ALTER COLUMN total_seats TYPE bigint,
    ALTER COLUMN available_seats TYPE bigint,
    ADD COLUMN held_seats bigint NOT NULL DEFAULT 0,
    ADD COLUMN sold_seats bigint NOT NULL DEFAULT 0,
    ADD COLUMN inventory_version bigint NOT NULL DEFAULT 0,
    ADD CONSTRAINT events_inventory_version_valid CHECK (inventory_version >= 0),
    ADD CONSTRAINT events_inventory_counts_valid CHECK (
        held_seats >= 0 AND sold_seats >= 0
        AND total_seats = available_seats::numeric + held_seats + sold_seats
    );

CREATE TABLE booking_outbox (
    message_id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    event_id uuid NOT NULL,
    message_type text NOT NULL,
    payload jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    published_at timestamptz,
    attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    next_attempt_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX idx_booking_outbox_pending
    ON booking_outbox (next_attempt_at, created_at, message_id)
    WHERE published_at IS NULL;

CREATE TABLE catalog_outbox (LIKE booking_outbox INCLUDING ALL);

CREATE TABLE catalog_inbox (
    consumer_name text NOT NULL,
    message_id uuid NOT NULL,
    processed_at timestamptz NOT NULL DEFAULT now(),

    PRIMARY KEY (consumer_name, message_id)
);

CREATE TABLE booking_inbox (LIKE catalog_inbox INCLUDING ALL);

COMMIT;