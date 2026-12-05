BEGIN;

DROP TABLE booking_inbox, catalog_inbox, catalog_outbox, booking_outbox;
DROP TABLE inventory_add_operations, booking_seats, event_seats, event_inventory;
DROP TABLE bookings;

ALTER TABLE events
    DROP CONSTRAINT events_inventory_counts_valid,
    DROP CONSTRAINT events_inventory_version_valid,
    DROP COLUMN held_seats,
    DROP COLUMN sold_seats,
    DROP COLUMN inventory_version,
    ALTER COLUMN total_seats TYPE integer USING total_seats::integer,
    ALTER COLUMN available_seats TYPE integer USING available_seats::integer;

CREATE TABLE bookings (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id uuid NOT NULL REFERENCES users (id) ON DELETE CASCADE,
    event_id uuid NOT NULL REFERENCES events (id) ON DELETE RESTRICT,
    seats integer[] NOT NULL,
    status varchar(50) NOT NULL DEFAULT 'pending',
    total_amount numeric(10, 2) NOT NULL,
    created_at timestamptz DEFAULT CURRENT_TIMESTAMP,
    updated_at timestamptz DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_bookings_user_id ON bookings (user_id);
CREATE INDEX idx_bookings_event_id ON bookings (event_id);
CREATE INDEX idx_bookings_status ON bookings (status);

COMMIT;
