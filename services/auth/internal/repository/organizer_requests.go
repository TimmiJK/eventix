package repository

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/google/uuid"
)

var (
	ErrOrganizerRequestUnavailable = errors.New("organizer request is unavailable")
	ErrOrganizerRequestReviewed    = errors.New("organizer request already reviewed")
	ErrOrganizerAdminRequired      = errors.New("administrator role required")
)

type OrganizerRequest struct {
	ID     uuid.UUID
	UserID uuid.UUID
	Reason string
}

func (ps *PostgresStorage) CreateOrganizerRequest(ctx context.Context, userID uuid.UUID, reason string) (uuid.UUID, error) {
	var id uuid.UUID

	err := ps.db.QueryRowContext(ctx,
		`
		WITH applicant AS MATERIALIZED (
			SELECT id FROM users
			WHERE id = $1
			  AND role = 'user'
			  AND email_verified_at IS NOT NULL
			FOR UPDATE
		)
		INSERT INTO organizer_requests (user_id, reason)
		SELECT id, $2 FROM applicant
		ON CONFLICT (user_id) WHERE status = 'pending' DO NOTHING
		RETURNING id
		`,
		userID,
		reason,
	).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return uuid.Nil, ErrOrganizerRequestUnavailable
	}
	if err != nil {
		return uuid.Nil, fmt.Errorf("create organizer request: %w", err)
	}

	return id, nil
}

func (ps *PostgresStorage) ListPendingOrganizerRequests(ctx context.Context, adminID uuid.UUID) ([]OrganizerRequest, error) {
	var role string
	err := ps.db.QueryRowContext(ctx,
		`SELECT role FROM users WHERE id = $1`,
		adminID,
	).Scan(&role)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrOrganizerAdminRequired
	}
	if err != nil {
		return nil, fmt.Errorf("read reviewer role: %w", err)
	}
	if role != "admin" {
		return nil, ErrOrganizerAdminRequired
	}

	rows, err := ps.db.QueryContext(ctx,
		`
		SELECT id, user_id, reason
		FROM organizer_requests
		WHERE status = 'pending'
		ORDER BY created_at, id
		LIMIT 100
		`,
	)
	if err != nil {
		return nil, fmt.Errorf("list organizer requests: %w", err)
	}
	defer func() { _ = rows.Close() }()

	requests := make([]OrganizerRequest, 0)
	for rows.Next() {
		var request OrganizerRequest
		if err := rows.Scan(&request.ID, &request.UserID, &request.Reason); err != nil {
			return nil, fmt.Errorf("read organizer request: %w", err)
		}
		requests = append(requests, request)
	}

	return requests, rows.Err()
}

func (ps *PostgresStorage) ReviewOrganizerRequest(ctx context.Context, adminID, requestID uuid.UUID, approve bool) error {
	tx, err := ps.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	var adminRole string
	err = tx.QueryRowContext(ctx,
		`
		SELECT role FROM users WHERE id = $1 FOR UPDATE
		`,
		adminID,
	).Scan(&adminRole)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrOrganizerAdminRequired
	}
	if err != nil {
		return fmt.Errorf("lock reviewer: %w", err)
	}
	if adminRole != "admin" {
		return ErrOrganizerAdminRequired
	}

	var applicantID uuid.UUID
	err = tx.QueryRowContext(ctx,
		`
		SELECT u.id
		FROM organizer_requests AS r
		JOIN users AS u ON u.id = r.user_id
		WHERE r.id = $1
		FOR UPDATE OF u
		`,
		requestID,
	).Scan(&applicantID)
	if err != nil {
		return fmt.Errorf("lock applicant: %w", err)
	}

	decision := "rejected"
	if approve {
		decision = "approved"
	}

	var reviewedID uuid.UUID
	err = tx.QueryRowContext(ctx,
		`
		UPDATE organizer_requests
		SET status = $2, reviewed_by = $3, reviewed_at = now()
		WHERE id = $1 AND status = 'pending'
		RETURNING id
		`,
		requestID,
		decision,
		adminID,
	).Scan(&reviewedID)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrOrganizerRequestReviewed
	}
	if err != nil {
		return fmt.Errorf("review organizer request: %w", err)
	}

	if approve {
		var promotedID uuid.UUID
		err = tx.QueryRowContext(ctx,
			`
			UPDATE users
			SET role = 'organizer', updated_at = now()
			WHERE id = $1 AND role = 'user' AND email_verified_at IS NOT NULL
			RETURNING id
			`,
			applicantID,
		).Scan(&promotedID)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrOrganizerRequestUnavailable
		}
		if err != nil {
			return fmt.Errorf("promote organizer: %w", err)
		}
	}

	return tx.Commit()
}
