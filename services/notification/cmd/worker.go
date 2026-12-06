package main

import (
	"context"
	"database/sql"
	"errors"
	"eventix/pkg/emailverification"
	"eventix/pkg/kafkaevent"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/google/uuid"
)

type worker struct {
	db     *sql.DB
	codec  *emailverification.Codec
	logger *slog.Logger
	client *http.Client
	apiKey string
	from   string
}

type emailJob struct {
	id        uuid.UUID
	payload   []byte
	sender    string
	expiresAt time.Time
	attempt   int
}

func (w *worker) enqueue(ctx context.Context, id uuid.UUID, payload []byte) error {
	delivery, err := w.codec.Open(id, payload)
	if err != nil {
		return fmt.Errorf("%w: invalid encrypted email job", kafkaevent.ErrInvalidMessage)
	}

	_, err = w.db.ExecContext(ctx,
		`
		INSERT INTO email_jobs (message_id, payload, sender, expires_at)
		VALUES ($1, $2, $3, $4)
		ON CONFLICT (message_id) DO NOTHING
		`,
		id,
		payload,
		w.from,
		delivery.ExpiresAt,
	)

	return err
}

func (w *worker) processNext(ctx context.Context) (bool, error) {
	var job emailJob
	err := w.db.QueryRowContext(ctx,
		`
		WITH candidate AS (
			SELECT message_id
			FROM email_jobs
			WHERE state = 'pending' AND next_attempt_at <= now()
			ORDER BY next_attempt_at, message_id
			LIMIT 1
			FOR UPDATE SKIP LOCKED
		)
		UPDATE email_jobs AS j
		SET attempts = j.attempts + 1,
		    next_attempt_at = now() + interval '30 seconds'
		FROM candidate c
		WHERE j.message_id = c.message_id
		RETURNING j.message_id, j.payload, j.sender, j.expires_at, j.attempts
		`,
	).Scan(
		&job.id,
		&job.payload,
		&job.sender,
		&job.expiresAt,
		&job.attempt,
	)

	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !time.Now().Before(job.expiresAt) {
		return true, w.finish(ctx, job, "expired", "")
	}

	delivery, err := w.codec.Open(job.id, job.payload)
	if err != nil {
		w.logger.ErrorContext(ctx, "Cannot decrypt email job", "message_id", job.id)
		return true, w.finish(ctx, job, "failed", "")
	}

	sendCtx, cancel := context.WithDeadline(ctx, job.expiresAt)
	result := w.send(sendCtx, job, delivery)
	cancel()

	switch {
	case result.providerID != "":
		return true, w.finish(ctx, job, "accepted", result.providerID)
	case !time.Now().Before(job.expiresAt):
		return true, w.finish(ctx, job, "expired", "")
	case !result.retry:
		w.logger.WarnContext(ctx, "Resend rejected email", "message_id", job.id, "http_status", result.httpStatus)
		return true, w.finish(ctx, job, "failed", "")
	default:
		delay := max(time.Duration(1<<min(job.attempt, 6))*time.Second, result.retryAfter)
		_, err := w.db.ExecContext(ctx,
			`
			UPDATE email_jobs
			SET next_attempt_at = LEAST(expires_at, $3)
			WHERE message_id = $1 AND attempts = $2 AND state = 'pending'
			`,
			job.id,
			job.attempt,
			time.Now().Add(delay),
		)

		return true, err
	}
}

func (w *worker) finish(ctx context.Context, job emailJob, state, providerID string) error {
	_, err := w.db.ExecContext(ctx,
		`
		UPDATE email_jobs
		SET state = $3, provider_id = NULLIF($4, ''),
		    finished_at = now(), payload = NULL
		WHERE message_id = $1 AND attempts = $2 AND state = 'pending'
		`,
		job.id,
		job.attempt,
		state,
		providerID,
	)

	return err
}

func (w *worker) runDelivery(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	for ctx.Err() == nil {
		found, err := w.processNext(ctx)
		if err != nil && ctx.Err() == nil {
			w.logger.ErrorContext(ctx, "Email worker failed", "error", err)
		}
		if found && err == nil {
			continue
		}

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
