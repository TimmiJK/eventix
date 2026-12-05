SELECT 'eventix_booking_outbox_oldest_pending_seconds',
       coalesce(extract(epoch FROM now() - min(created_at)), 0)
FROM booking_outbox WHERE published_at IS NULL
UNION ALL

SELECT 'eventix_catalog_outbox_oldest_pending_seconds',
       coalesce(extract(epoch FROM now() - min(created_at)), 0)
FROM catalog_outbox WHERE published_at IS NULL
UNION ALL

SELECT 'eventix_booking_oldest_expired_hold_seconds',
       coalesce(extract(epoch FROM now() - min(expires_at)), 0)
FROM bookings WHERE status = 'HELD' AND expires_at <= now()
UNION ALL

SELECT 'eventix_kafka_quarantine_rows_total', count(*)
FROM kafka_quarantine;