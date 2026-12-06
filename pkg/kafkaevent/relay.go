package kafkaevent

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/segmentio/kafka-go"
)

const (
	AuthEmailTopic        = "auth.email-verification.v1"
	BookingInventoryTopic = "booking.inventory.v1"
	CatalogEventsTopic    = "catalog.events.v1"
)

type Relay struct {
	db        *sql.DB
	writer    *kafka.Writer
	logger    *slog.Logger
	table     string
	keyColumn string
}

func NewBookingRelay(db *sql.DB, broker string, logger *slog.Logger, transport *kafka.Transport) *Relay {
	return newRelay(db, broker, "booking_outbox", "event_id", BookingInventoryTopic, logger, transport)
}

func NewCatalogRelay(db *sql.DB, broker string, logger *slog.Logger, transport *kafka.Transport) *Relay {
	return newRelay(db, broker, "catalog_outbox", "event_id", CatalogEventsTopic, logger, transport)
}

func NewAuthEmailRelay(db *sql.DB, broker string, logger *slog.Logger, transport *kafka.Transport) *Relay {
	return newRelay(db, broker, "auth_outbox", "verification_id", AuthEmailTopic, logger, transport)
}

func newRelay(db *sql.DB, broker, table, keyColumn, topic string, logger *slog.Logger, transport *kafka.Transport) *Relay {
	return &Relay{
		db:        db,
		table:     table,
		keyColumn: keyColumn,
		writer: &kafka.Writer{
			Addr:         kafka.TCP(broker),
			Topic:        topic,
			Balancer:     &kafka.Hash{},
			RequiredAcks: kafka.RequireAll,
			BatchSize:    1,
			MaxAttempts:  1,
			WriteTimeout: 5 * time.Second,
			Transport:    transport,
		},
		logger: logger,
	}
}

func (r *Relay) Close() error {
	return r.writer.Close()
}

func (r *Relay) PublishNext(ctx context.Context) (bool, error) {
	var messageID, messageKey, messageType string
	var payload []byte

	err := r.db.QueryRowContext(ctx, fmt.Sprintf(
		`
		SELECT message_id::text, %s::text, message_type, payload
		FROM %s
		WHERE published_at IS NULL AND next_attempt_at <= now()
		ORDER BY next_attempt_at, created_at, message_id
		LIMIT 1
		`,
		r.keyColumn,
		r.table,
	)).Scan(
		&messageID,
		&messageKey,
		&messageType,
		&payload,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("read %s: %w", r.table, err)
	}

	sendCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	err = r.writer.WriteMessages(sendCtx, kafka.Message{
		Key:   []byte(messageKey),
		Value: payload,
		Headers: []kafka.Header{
			{Key: "message_id", Value: []byte(messageID)},
			{Key: "message_type", Value: []byte(messageType)},
		},
	})
	cancel()

	if err != nil {
		publishErr := fmt.Errorf("publish outbox message %s: %w", messageID, err)
		if ctx.Err() != nil {
			return true, publishErr
		}

		_, retryErr := r.db.ExecContext(ctx, fmt.Sprintf(
			`
			UPDATE %s
			SET attempts = attempts + 1,
			    next_attempt_at = now() + interval '5 seconds'
			WHERE message_id = $1 AND published_at IS NULL
			`, r.table),
			messageID,
		)
		if retryErr != nil {
			return true, errors.Join(publishErr, fmt.Errorf("schedule outbox retry: %w", retryErr))
		}
		return true, publishErr
	}

	_, err = r.db.ExecContext(ctx, fmt.Sprintf(
		`
		UPDATE %s
		SET published_at = now()
		WHERE message_id = $1 AND published_at IS NULL
		`, r.table),
		messageID,
	)
	if err != nil {
		return true, fmt.Errorf("mark outbox message %s published: %w", messageID, err)
	}

	return true, nil
}

func (r *Relay) Run(ctx context.Context) {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()

	for ctx.Err() == nil {
		found, err := r.PublishNext(ctx)
		if err != nil && ctx.Err() == nil {
			r.logger.ErrorContext(ctx, "Booking outbox iteration failed", "error", err)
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
