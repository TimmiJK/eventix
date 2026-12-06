package emailverification_test

import (
	"eventix/pkg/emailverification"
	"eventix/pkg/helpers"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDeliveryCodec(t *testing.T) {
	codec := helpers.TestEmailCodec(t)
	id := uuid.New()
	expiry := time.Now().UTC().Truncate(time.Second).Add(time.Minute)
	delivery := emailverification.Delivery{
		Recipient: "test@example.test", Code: "001234", ExpiresAt: expiry,
	}

	payload, err := codec.Seal(id, delivery)
	require.NoError(t, err)
	assert.NotContains(t, string(payload), delivery.Recipient)
	got, err := codec.Open(id, payload)
	require.NoError(t, err)
	assert.Equal(t, delivery, got)

	_, err = codec.Open(uuid.New(), payload)
	assert.Error(t, err)

	wrongKey, err := emailverification.NewCodec(helpers.TestEmailHMACKey)
	require.NoError(t, err)
	_, err = wrongKey.Open(id, payload)
	assert.Error(t, err)
}
