package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"eventix/pkg/emailverification"
	"eventix/pkg/helpers"
	"eventix/pkg/kafkaevent"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type resendTestTransport func(*http.Request) (*http.Response, error)

func (fn resendTestTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return fn(req)
}

func TestEmailDeliveryRetriesAndDeduplicates(t *testing.T) {
	db := helpers.StartTestPostgres(t)
	identity := helpers.NewTestKafkaTLS(t)
	broker := helpers.StartTestKafka(t, identity, kafkaevent.AuthEmailTopic)
	logger := slog.New(slog.DiscardHandler)
	transport := &kafka.Transport{TLS: identity.Config}
	t.Cleanup(transport.CloseIdleConnections)
	relay := kafkaevent.NewAuthEmailRelay(db, broker, logger, transport)
	t.Cleanup(func() { assert.NoError(t, relay.Close()) })

	var bodies [][]byte
	var keys []string
	w := &worker{
		db: db, codec: helpers.TestEmailCodec(t), logger: logger,
		from: "Eventix <accounts@example.test>", apiKey: "test-key",
		client: &http.Client{Transport: resendTestTransport(func(req *http.Request) (*http.Response, error) {
			assert.Equal(t, "https://api.resend.com/emails", req.URL.String())
			assert.Equal(t, http.MethodPost, req.Method)
			defer func() { _ = req.Body.Close() }()
			body, err := io.ReadAll(req.Body)
			if err != nil {
				return nil, err
			}
			bodies = append(bodies, body)
			keys = append(keys, req.Header.Get("Idempotency-Key"))
			if len(bodies) == 1 {
				return &http.Response{
					StatusCode: http.StatusTooManyRequests, Header: http.Header{"Retry-After": {"10"}},
					Body: io.NopCloser(strings.NewReader(`{}`)),
				}, nil
			}
			return &http.Response{
				StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(`{"id":"resend-id"}`)),
			}, nil
		})},
	}

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	processed := make(chan error, 3)
	done := make(chan struct{})
	go func() {
		defer close(done)
		kafkaevent.RunConsumer(ctx, db, logger, broker, kafkaevent.AuthEmailTopic, "notification-email-test",
			emailverification.MessageType, &kafka.Dialer{TLS: identity.Config, Timeout: 5 * time.Second},
			func(ctx context.Context, id uuid.UUID, payload []byte) error {
				err := w.enqueue(ctx, id, payload)
				select {
				case processed <- err:
				case <-ctx.Done():
				}
				return err
			})
	}()
	defer func() {
		cancel()
		<-done
	}()

	id := uuid.New()
	payload, err := w.codec.Seal(id, emailverification.Delivery{
		Recipient: "buyer@example.test", Code: "012345", ExpiresAt: time.Now().Add(time.Minute),
	})
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, `
		INSERT INTO auth_outbox (message_id, verification_id, message_type, payload)
		VALUES ($1, $2, $3, $4::jsonb)
	`, id, uuid.New(), emailverification.MessageType, string(payload))
	require.NoError(t, err)

	publishAndWait := func() {
		t.Helper()
		published, err := relay.PublishNext(ctx)
		require.NoError(t, err)
		require.True(t, published)
		select {
		case err := <-processed:
			require.NoError(t, err)
		case <-ctx.Done():
			t.Fatal("email delivery was not queued")
		}
	}
	replay := func() {
		t.Helper()
		_, err := db.ExecContext(ctx, `UPDATE auth_outbox SET published_at = NULL WHERE message_id = $1`, id)
		require.NoError(t, err)
		publishAndWait()
	}

	publishAndWait()
	replay()
	found, err := w.processNext(ctx)
	require.NoError(t, err)
	require.True(t, found)

	var state string
	var attempts int
	var deferred bool
	require.NoError(t, db.QueryRowContext(ctx, `
		SELECT state, attempts, next_attempt_at > now() + interval '8 seconds'
		FROM email_jobs WHERE message_id = $1
	`, id).Scan(&state, &attempts, &deferred))
	assert.Equal(t, "pending", state)
	assert.Equal(t, 1, attempts)
	assert.True(t, deferred)
	found, err = w.processNext(ctx)
	require.NoError(t, err)
	assert.False(t, found)

	_, err = db.ExecContext(ctx, `UPDATE email_jobs SET next_attempt_at = now() WHERE message_id = $1`, id)
	require.NoError(t, err)
	found, err = w.processNext(ctx)
	require.NoError(t, err)
	require.True(t, found)
	replay()
	found, err = w.processNext(ctx)
	require.NoError(t, err)
	assert.False(t, found)

	var providerID string
	var payloadRemoved bool
	require.NoError(t, db.QueryRowContext(ctx, `
		SELECT state, attempts, provider_id, payload IS NULL FROM email_jobs WHERE message_id = $1
	`, id).Scan(&state, &attempts, &providerID, &payloadRemoved))
	assert.Equal(t, "accepted", state)
	assert.Equal(t, 2, attempts)
	assert.Equal(t, "resend-id", providerID)
	assert.True(t, payloadRemoved)
	assert.Equal(t, []string{"verify-email/" + id.String(), "verify-email/" + id.String()}, keys)
	require.Len(t, bodies, 2)
	assert.Equal(t, bodies[0], bodies[1])

	var message struct {
		To   []string `json:"to"`
		HTML string   `json:"html"`
		Text string   `json:"text"`
	}
	require.NoError(t, json.Unmarshal(bodies[0], &message))
	assert.Equal(t, []string{"buyer@example.test"}, message.To)
	assert.Contains(t, message.HTML, "012345")
	assert.Contains(t, message.Text, "012345")
}

func TestEmailDeliverySkipsExpiredCode(t *testing.T) {
	db := helpers.StartTestPostgres(t)
	w := &worker{
		db: db, codec: helpers.TestEmailCodec(t), logger: slog.New(slog.DiscardHandler),
		from: "accounts@example.test",
		client: &http.Client{Transport: resendTestTransport(func(*http.Request) (*http.Response, error) {
			t.Fatal("expired verification code was sent")
			return nil, nil
		})},
	}
	id := uuid.New()
	payload, err := w.codec.Seal(id, emailverification.Delivery{
		Recipient: "buyer@example.test", Code: "012345", ExpiresAt: time.Now().Add(-time.Minute),
	})
	require.NoError(t, err)
	require.NoError(t, w.enqueue(t.Context(), id, payload))
	found, err := w.processNext(t.Context())
	require.NoError(t, err)
	require.True(t, found)

	var state string
	var providerID sql.NullString
	require.NoError(t, db.QueryRowContext(t.Context(),
		`SELECT state, provider_id FROM email_jobs WHERE message_id = $1`, id).Scan(&state, &providerID))
	assert.Equal(t, "expired", state)
	assert.False(t, providerID.Valid)
}
