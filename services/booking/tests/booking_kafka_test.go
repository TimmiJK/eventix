package tests

import (
	"context"
	"eventix/pkg/helpers"
	"eventix/pkg/kafkaevent"
	"eventix/services/booking/internal/repository"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBookingRelay_PublishesInventorySnapshot(t *testing.T) {
	db := helpers.StartTestPostgres(t)
	identity := helpers.NewTestKafkaTLS(t)
	broker := helpers.StartTestKafka(t, identity, kafkaevent.BookingInventoryTopic)
	organizerID, _ := bookingActor(t, db, "organizer")
	eventID := bookingEvent(t, db, organizerID, "PUBLISHED")
	repo := repository.NewPostgresStorage(db)
	require.NoError(t, repo.InitializeEventInventory(t.Context(), uuid.New(), eventID, 2))
	var messageID string
	require.NoError(t, db.QueryRowContext(t.Context(),
		"SELECT message_id FROM booking_outbox WHERE event_id = $1", eventID,
	).Scan(&messageID))

	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	transport := &kafka.Transport{TLS: identity.Config}
	t.Cleanup(transport.CloseIdleConnections)
	relay := kafkaevent.NewBookingRelay(db, broker, slog.New(slog.DiscardHandler), transport)
	t.Cleanup(func() { assert.NoError(t, relay.Close()) })
	published, err := relay.PublishNext(ctx)
	require.NoError(t, err)
	require.True(t, published)

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:   []string{broker},
		Topic:     kafkaevent.BookingInventoryTopic,
		Partition: 0,
		Dialer:    &kafka.Dialer{TLS: identity.Config},
	})
	t.Cleanup(func() { assert.NoError(t, reader.Close()) })
	require.NoError(t, reader.SetOffset(kafka.FirstOffset))
	msg, err := reader.ReadMessage(ctx)
	require.NoError(t, err)
	assert.Equal(t, eventID.String(), string(msg.Key))
	headers := make(map[string]string, len(msg.Headers))
	for _, header := range msg.Headers {
		headers[header.Key] = string(header.Value)
	}
	assert.Equal(t, messageID, headers["message_id"])
	assert.Equal(t, "EventInventoryChanged.v1", headers["message_type"])
	assert.JSONEq(t, `{"event_id":"`+eventID.String()+`","inventory_version":1,
		"total_seats":2,"available_seats":2,"held_seats":0,"sold_seats":0}`, string(msg.Value))

	var markedPublished bool
	require.NoError(t, db.QueryRowContext(ctx,
		"SELECT published_at IS NOT NULL FROM booking_outbox WHERE message_id = $1", messageID,
	).Scan(&markedPublished))
	assert.True(t, markedPublished)
	published, err = relay.PublishNext(ctx)
	require.NoError(t, err)
	assert.False(t, published)
}
