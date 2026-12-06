package repository

import (
	"context"
	"crypto/hmac"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"eventix/pkg/emailverification"
	"eventix/services/auth/internal/models"

	"github.com/google/uuid"
	"github.com/lib/pq"
)

type Repository interface {
	CreateUser(ctx context.Context, email string, name string, role string, password []byte) (uuid.UUID, error)
	GetUserByEmail(ctx context.Context, email string) (models.User, error)
	GetUserByID(ctx context.Context, userID uuid.UUID) (models.User, error)
	CreatePendingUser(ctx context.Context, email, name string, hash []byte, v models.EmailVerification) error
	PendingEmail(ctx context.Context, id uuid.UUID) (string, error)
	RotateEmailVerification(ctx context.Context, v models.EmailVerification) error
	VerifyEmailCode(ctx context.Context, id uuid.UUID, candidateMAC []byte) (bool, error)
}

type PostgresStorage struct {
	db *sql.DB
}

func NewPostgresStorage(db *sql.DB) *PostgresStorage {
	return &PostgresStorage{db: db}
}

var ErrEmailTaken = errors.New("email is already taken")

func (ps *PostgresStorage) CreateUser(ctx context.Context, email string, name string, role string, password []byte) (uuid.UUID, error) {
	var id uuid.UUID

	err := ps.db.QueryRowContext(
		ctx,
		`
		INSERT INTO users(email, password_hash, name, role) 
		VALUES($1, $2, $3, $4) 
		RETURNING id
		`,
		email,
		password,
		name,
		role,
	).Scan(&id)

	if err != nil {
		var pqErr *pq.Error
		if errors.As(err, &pqErr) && pqErr.Code == "23505" && pqErr.Constraint == "users_email_key" {
			return uuid.Nil, fmt.Errorf("%w: %w", ErrEmailTaken, err)
		}
		return uuid.UUID{}, fmt.Errorf("db create error: %w", err)
	}

	return id, nil
}

func (ps *PostgresStorage) GetUserByEmail(ctx context.Context, email string) (models.User, error) {
	usr := models.User{}

	err := ps.db.QueryRowContext(
		ctx,
		`SELECT id, email, password_hash, role, email_verified_at 
		FROM users 
		WHERE email = $1`,
		email,
	).Scan(
		&usr.ID,
		&usr.Email,
		&usr.Password,
		&usr.Role,
		&usr.EmailVerifiedAt,
	)

	if err != nil {
		if err == sql.ErrNoRows {
			return models.User{}, fmt.Errorf("user not found by email: %w", err)
		}
		return models.User{}, err
	}

	return usr, nil

}

func (ps *PostgresStorage) GetUserByID(ctx context.Context, userID uuid.UUID) (models.User, error) {
	usr := models.User{}

	err := ps.db.QueryRowContext(
		ctx,
		`SELECT id, email, password_hash, name, role, created_at
		FROM users 
		WHERE id = $1`,
		userID,
	).Scan(
		&usr.ID,
		&usr.Email,
		&usr.Password,
		&usr.Name,
		&usr.Role,
		&usr.CreatedAt,
	)

	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return models.User{}, fmt.Errorf("user not found by ID: %w", err)
		}
		return models.User{}, err
	}

	return usr, nil
}

func (ps *PostgresStorage) CreatePendingUser(ctx context.Context, email, name string, hash []byte, v models.EmailVerification) error {
	_, err := ps.db.ExecContext(ctx,
		`
		WITH new_user AS (
			INSERT INTO users (email, password_hash, name, role)
			VALUES ($1, $2, $3, 'user')
			ON CONFLICT (email) DO NOTHING
			RETURNING id
		), challenge AS (
			INSERT INTO email_verifications (id, user_id, expires_at, code_mac)
			SELECT $4, id, $5, $6 FROM new_user
			RETURNING id
		)
		INSERT INTO auth_outbox (message_id, verification_id, message_type, payload)
		SELECT $7, id, $8, $9::jsonb FROM challenge
		`,
		email,
		hash,
		name,
		v.ID,
		v.ExpiresAt,
		v.CodeMAC,
		v.MessageID,
		emailverification.MessageType,
		string(v.Payload),
	)

	return err
}

func (ps *PostgresStorage) PendingEmail(ctx context.Context, id uuid.UUID) (string, error) {
	var email string
	err := ps.db.QueryRowContext(ctx,
		`
		SELECT u.email
		FROM email_verifications v
		JOIN users u ON u.id = v.user_id
		WHERE v.id = $1 AND v.consumed_at IS NULL
		`,
		id,
	).Scan(&email)

	return email, err
}

func (ps *PostgresStorage) RotateEmailVerification(ctx context.Context, v models.EmailVerification) error {
	_, err := ps.db.ExecContext(ctx,
		`
		WITH rotated AS (
			UPDATE email_verifications
			SET code_mac = $2,
			    expires_at = $3,
			    attempts = 0,
			    issued_at = now(),
			    resend_count = CASE
			        WHEN resend_window_started_at <= now() - interval '1 hour' THEN 1
			        ELSE resend_count + 1
			    END,
			    resend_window_started_at = CASE
			        WHEN resend_window_started_at <= now() - interval '1 hour' THEN now()
			        ELSE resend_window_started_at
			    END
			WHERE id = $1 AND consumed_at IS NULL
			  AND issued_at <= now() - interval '60 seconds'
			  AND code_mac IS DISTINCT FROM $2
			  AND (
			      resend_count < 5 OR
			      resend_window_started_at <= now() - interval '1 hour'
			  )
			RETURNING id
		)
		INSERT INTO auth_outbox (message_id, verification_id, message_type, payload)
		SELECT $4, id, $5, $6::jsonb FROM rotated
		`,
		v.ID,
		v.CodeMAC,
		v.ExpiresAt,
		v.MessageID,
		emailverification.MessageType,
		string(v.Payload),
	)

	return err
}

func (ps *PostgresStorage) VerifyEmailCode(ctx context.Context, id uuid.UUID, candidateMAC []byte) (bool, error) {
	tx, err := ps.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback() }()

	var userID uuid.UUID
	var storedMAC []byte
	var expiresAt time.Time
	var attempts int
	var consumedAt sql.NullTime

	err = tx.QueryRowContext(ctx,
		`
		SELECT user_id, code_mac, expires_at, attempts, consumed_at
		FROM email_verifications
		WHERE id = $1
		FOR UPDATE
		`,
		id,
	).Scan(
		&userID,
		&storedMAC,
		&expiresAt,
		&attempts,
		&consumedAt,
	)

	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if consumedAt.Valid || !time.Now().Before(expiresAt) || attempts >= 5 || len(storedMAC) == 0 {
		return false, nil
	}

	if !hmac.Equal(storedMAC, candidateMAC) {
		_, err = tx.ExecContext(ctx,
			`
			UPDATE email_verifications SET attempts = attempts + 1 WHERE id = $1
			`,
			id,
		)
		if err != nil {
			return false, err
		}

		return false, tx.Commit()
	}

	if _, err := tx.ExecContext(ctx,
		`
		UPDATE email_verifications
		SET consumed_at = now(), code_mac = NULL
		WHERE id = $1
		`, id); err != nil {

		return false, err
	}
	if _, err := tx.ExecContext(ctx,
		`
		UPDATE users SET email_verified_at = now() WHERE id = $1
		`, userID); err != nil {

		return false, err
	}

	if err := tx.Commit(); err != nil {
		return false, err
	}

	return true, nil
}
