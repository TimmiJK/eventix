package models

import (
	"time"

	"github.com/google/uuid"
)

type EmailVerification struct {
	ID        uuid.UUID
	MessageID uuid.UUID
	ExpiresAt time.Time
	CodeMAC   []byte
	Payload   []byte
}
