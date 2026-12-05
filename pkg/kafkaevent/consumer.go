package kafkaevent

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/segmentio/kafka-go"
)

var (
	ErrInvalidMessage = errors.New("invalid Kafka message")
)

func RunConsumer(ctx context.Context, db *sql.DB, logger *slog.Logger, broker, topic, groupID, expectedType string, dialer *kafka.Dialer, apply func(context.Context, uuid.UUID, []byte) error) {
	for ctx.Err() == nil {
		reader := kafka.NewReader(kafka.ReaderConfig{
			Brokers:        []string{broker},
			Topic:          topic,
			GroupID:        groupID,
			StartOffset:    kafka.FirstOffset,
			CommitInterval: 0,
			Dialer:         dialer,
		})

		err := consume(ctx, db, reader, groupID, expectedType, apply)
		if closeErr := reader.Close(); closeErr != nil && ctx.Err() == nil {
			logger.Warn("Close Kafka reader failed", "topic", topic, "error", closeErr)
		}
		if ctx.Err() != nil {
			return
		}
		logger.Error("Kafka consumer stopped; retrying", "topic", topic, "error", err)

		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Second):
		}
	}
}

func consume(ctx context.Context, db *sql.DB, reader *kafka.Reader, groupID, expectedType string, apply func(context.Context, uuid.UUID, []byte) error) error {
	for {
		msg, err := reader.FetchMessage(ctx)
		if err != nil {
			return fmt.Errorf("fetch Kafka message: %w", err)
		}

		var rawID, messageType string
		for _, header := range msg.Headers {
			switch header.Key {
			case "message_id":
				rawID = string(header.Value)
			case "message_type":
				messageType = string(header.Value)
			}
		}

		messageID, parseErr := uuid.Parse(rawID)
		switch {
		case parseErr != nil || messageID == uuid.Nil:
			err = fmt.Errorf("%w: invalid message_id", ErrInvalidMessage)
		case messageType != expectedType:
			err = fmt.Errorf("%w: unexpected message_type %q", ErrInvalidMessage, messageType)
		default:
			err = apply(ctx, messageID, msg.Value)
		}

		switch {
		case errors.Is(err, ErrInvalidMessage):
			_, saveErr := db.ExecContext(ctx,
				`
                INSERT INTO kafka_quarantine (
                    consumer_group, topic, partition_id, message_offset,
                    message_key, payload, reason
                )
                VALUES ($1, $2, $3, $4, $5, $6, $7)
                ON CONFLICT DO NOTHING
				`,
				groupID,
				msg.Topic,
				msg.Partition,
				msg.Offset,
				msg.Key,
				msg.Value,
				err.Error(),
			)
			if saveErr != nil {
				return fmt.Errorf("save Kafka message to quarantine: %w", saveErr)
			}

		case err != nil:
			return fmt.Errorf("apply Kafka message %s: %w", messageID, err)
		}

		if err := reader.CommitMessages(ctx, msg); err != nil {
			return fmt.Errorf("commit Kafka message at %s/%d/%d: %w",
				msg.Topic, msg.Partition, msg.Offset, err)
		}
	}
}
