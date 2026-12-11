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
	PendingEmail(ctx context.Context, verificationID uuid.UUID) (string, error)
	RotateEmailVerification(ctx context.Context, v models.EmailVerification) error
	VerifyEmailCode(ctx context.Context, verificationID uuid.UUID, candidateMAC []byte) (bool, error)
	CreateOrganizerRequest(context.Context, uuid.UUID, string) (uuid.UUID, error)
	ListPendingOrganizerRequests(context.Context, uuid.UUID) ([]OrganizerRequest, error)
	ReviewOrganizerRequest(context.Context, uuid.UUID, uuid.UUID, bool) error
}

type PostgresStorage struct {
	db     *sql.DB
	emails *emailverification.UserEmailCodec
}

func NewPostgresStorage(db *sql.DB, emails *emailverification.UserEmailCodec) *PostgresStorage {
	return &PostgresStorage{db: db, emails: emails}
}

var ErrEmailTaken = errors.New("email is already taken")

func (ps *PostgresStorage) CreateUser(ctx context.Context, email string, name string, role string, password []byte) (uuid.UUID, error) {
	id := uuid.New()

	_, err := ps.db.ExecContext(ctx,
		`
		INSERT INTO users (
			id, email_ciphertext, email_lookup, password_hash, name, role
		)
		VALUES ($1, $2, $3, $4, $5, $6)
		`,
		id,
		ps.emails.Seal(id, email),
		ps.emails.Lookup(email),
		password,
		name,
		role,
	)

	if err != nil {
		var pqErr *pq.Error
		if errors.As(err, &pqErr) && pqErr.Code == "23505" &&
			pqErr.Constraint == "users_email_lookup_key" {
			return uuid.Nil, fmt.Errorf("%w: %w", ErrEmailTaken, err)
		}
		return uuid.Nil, fmt.Errorf("create user: %w", err)
	}

	return id, nil
}

const userColumns = `
	id, email_ciphertext, password_hash, name, role, created_at, email_verified_at
`

func (ps *PostgresStorage) scanUser(row *sql.Row) (models.User, error) {
	var user models.User
	var encrypted []byte

	if err := row.Scan(
		&user.ID, &encrypted, &user.Password, &user.Name,
		&user.Role, &user.CreatedAt, &user.EmailVerifiedAt,
	); err != nil {
		return models.User{}, fmt.Errorf("read user: %w", err)
	}

	email, err := ps.emails.Open(user.ID, encrypted)
	if err != nil {
		return models.User{}, err
	}

	user.Email = email

	return user, nil
}

func (ps *PostgresStorage) GetUserByEmail(ctx context.Context, email string) (models.User, error) {
	return ps.scanUser(ps.db.QueryRowContext(ctx,
		`SELECT `+userColumns+` FROM users WHERE email_lookup = $1`,
		ps.emails.Lookup(email),
	))

}

func (ps *PostgresStorage) GetUserByID(ctx context.Context, userID uuid.UUID) (models.User, error) {
	return ps.scanUser(ps.db.QueryRowContext(ctx,
		`SELECT `+userColumns+` FROM users WHERE id = $1`, userID,
	))
}

func (ps *PostgresStorage) CreatePendingUser(ctx context.Context, email, name string, hash []byte, v models.EmailVerification) error {
	userID := uuid.New()

	_, err := ps.db.ExecContext(ctx,
		`
		WITH new_user AS (
			INSERT INTO users (
				id, email_ciphertext, email_lookup, password_hash, name, role
			)
			VALUES ($1, $2, $3, $4, $5, 'user')
			ON CONFLICT (email_lookup) DO NOTHING
			RETURNING id
		), challenge AS (
			INSERT INTO email_verifications (id, user_id, expires_at, code_mac)
			SELECT $6, id, $7, $8 FROM new_user
			RETURNING id
		)
		INSERT INTO auth_outbox (message_id, verification_id, message_type, payload)
		SELECT $9, id, $10, $11::jsonb FROM challenge
		`,
		userID,
		ps.emails.Seal(userID, email),
		ps.emails.Lookup(email),
		hash,
		name,
		v.ID,
		v.ExpiresAt,
		v.CodeMAC,
		v.MessageID,
		emailverification.MessageType,
		string(v.Payload),
	)
	if err != nil {
		return fmt.Errorf("create pending user: %w", err)
	}

	return nil
}

func (ps *PostgresStorage) PendingEmail(ctx context.Context, verificationID uuid.UUID) (string, error) {
	var userID uuid.UUID
	var encrypted []byte

	err := ps.db.QueryRowContext(ctx,
		`
		SELECT u.id, u.email_ciphertext
		FROM email_verifications v
		JOIN users u ON u.id = v.user_id
		WHERE v.id = $1 AND v.consumed_at IS NULL
		`,
		verificationID,
	).Scan(&userID, &encrypted)
	if err != nil {
		return "", fmt.Errorf("read pending email: %w", err)
	}

	return ps.emails.Open(userID, encrypted)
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

func (ps *PostgresStorage) VerifyEmailCode(ctx context.Context, verificationID uuid.UUID, candidateMAC []byte) (bool, error) {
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
		verificationID,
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
			verificationID,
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
		`, verificationID); err != nil {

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
