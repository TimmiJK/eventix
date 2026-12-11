\getenv auth_role AUTH_DB_USER
\getenv catalog_role CATALOG_DB_USER
\getenv booking_role BOOKING_DB_USER
\getenv notification_role NOTIFICATION_DB_USER

BEGIN;

GRANT USAGE ON SCHEMA public
TO :"auth_role", :"catalog_role", :"booking_role", :"notification_role";

GRANT SELECT, INSERT ON users TO :"auth_role";
GRANT UPDATE (email_verified_at) ON users TO :"auth_role";
GRANT SELECT, INSERT, UPDATE ON email_verifications, auth_outbox TO :"auth_role";

GRANT SELECT (id, role) ON users TO :"catalog_role", :"booking_role";

GRANT SELECT, INSERT, UPDATE, DELETE ON events TO :"catalog_role";
GRANT SELECT, INSERT, UPDATE ON catalog_outbox TO :"catalog_role";
GRANT SELECT, INSERT ON catalog_inbox TO :"catalog_role";

GRANT SELECT ON events TO :"booking_role";
GRANT UPDATE (updated_at) ON events TO :"booking_role";
GRANT SELECT, INSERT, UPDATE
ON bookings, event_inventory, event_seats, booking_outbox TO :"booking_role";
GRANT SELECT, INSERT
ON booking_seats, booking_inbox, inventory_add_operations TO :"booking_role";

GRANT SELECT, INSERT, UPDATE ON email_jobs TO :"notification_role";
GRANT INSERT ON kafka_quarantine
TO :"catalog_role", :"booking_role", :"notification_role";

GRANT SELECT, INSERT ON organizer_requests TO :"auth_role";
GRANT UPDATE (status, reviewed_by, reviewed_at)
    ON organizer_requests TO :"auth_role";
GRANT UPDATE (role, updated_at) ON users TO :"auth_role";

COMMIT;
