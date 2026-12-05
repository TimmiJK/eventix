package repository

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"eventix/services/auth/internal/models"

	"github.com/google/uuid"
	"github.com/lib/pq"
)

type Repository interface {
	CreateUser(ctx context.Context, email string, name string, role string, password []byte) (uuid.UUID, error)
	GetUserByEmail(ctx context.Context, email string) (models.User, error)
	GetUserByID(ctx context.Context, userID uuid.UUID) (models.User, error)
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
		`SELECT id, email, password_hash, role 
		FROM users 
		WHERE email = $1`,
		email,
	).Scan(
		&usr.ID,
		&usr.Email,
		&usr.Password,
		&usr.Role,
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
