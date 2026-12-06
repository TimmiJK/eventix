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

UNION ALL
SELECT 'eventix_auth_outbox_oldest_pending_seconds',
       coalesce(extract(epoch FROM now() - min(created_at)), 0)
FROM auth_outbox
WHERE published_at IS NULL

UNION ALL
SELECT 'eventix_email_jobs_oldest_due_seconds',
       coalesce(extract(epoch FROM now() - min(next_attempt_at)), 0)
FROM email_jobs
WHERE state = 'pending' AND next_attempt_at <= now()

UNION ALL
SELECT 'eventix_email_jobs_failed_last_15m', count(*)
FROM email_jobs
WHERE state = 'failed' AND finished_at >= now() - interval '15 minutes'

UNION ALL
SELECT 'eventix_email_jobs_expired_last_15m', count(*)
FROM email_jobs
WHERE state = 'expired' AND finished_at >= now() - interval '15 minutes';