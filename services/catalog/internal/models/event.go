package models

import (
	"time"

	"github.com/google/uuid"
)

type Event struct {
	ID               uuid.UUID `json:"event_id"`
	Title            string    `json:"title"`
	Description      string    `json:"description"`
	Venue            string    `json:"venue"`
	EventDate        time.Time `json:"event_date"`
	TotalSeats       int64     `json:"total_seats"`
	AvailableSeats   int64     `json:"available_seats"`
	PriceMinor       int64     `json:"price_minor"`
	CreatedAt        time.Time `json:"created_at"`
	UpdatedAt        time.Time `json:"updated_at"`
	Currency         string    `json:"currency"`
	Version          int64     `json:"version"`
	HeldSeats        int64     `json:"held_seats"`
	SoldSeats        int64     `json:"sold_seats"`
	InventoryVersion int64     `json:"inventory_version"`
	Status           string    `json:"status"`
}

type EventPatch struct {
	Title       *string
	Description *string
	Venue       *string
	EventDate   *time.Time
	TotalSeats  *int64
	PriceMinor  *int64
	Currency    *string
	Version     *int64
}

type InventorySnapshot struct {
	EventID          uuid.UUID `json:"event_id"`
	InventoryVersion int64     `json:"inventory_version"`
	TotalSeats       int64     `json:"total_seats"`
	AvailableSeats   int64     `json:"available_seats"`
	HeldSeats        int64     `json:"held_seats"`
	SoldSeats        int64     `json:"sold_seats"`
}
