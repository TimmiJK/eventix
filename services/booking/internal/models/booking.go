package models

import (
	"time"

	"github.com/google/uuid"
)

type Booking struct {
	ID               uuid.UUID `json:"id"`
	UserID           uuid.UUID `json:"user_id"`
	EventID          uuid.UUID `json:"event_id"`
	Status           string    `json:"status"`
	ExpiresAt        time.Time `json:"expires_at"`
	UnitPriceMinor   int64     `json:"unit_price_minor"`
	TotalAmountMinor int64     `json:"total_amount_minor"`
	Currency         string    `json:"currency"`
	CreatedAt        time.Time `json:"created_at"`
	UpdatedAt        time.Time `json:"updated_at"`
	SeatNumbers      []int64   `json:"seat_numbers"`
}

type EventSeat struct {
	Number int64
	Status string
}

type ExpiredBookingCandidate struct {
	BookingID uuid.UUID
	EventID   uuid.UUID
}
