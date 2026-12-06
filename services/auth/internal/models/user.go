package models

import (
	"time"

	"github.com/google/uuid"
)

type User struct {
	ID              uuid.UUID
	Email           string
	Name            string
	Role            string
	Password        []byte
	CreatedAt       time.Time
	EmailVerifiedAt *time.Time
}
