package helpers

import (
	"database/sql"
	"eventix/pkg/emailverification"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

const (
	TestEmailHMACKey       = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="
	TestEmailDeliveryKey   = "AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE="
	TestEmailEncryptionKey = "AgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgI="
	TestEmailLookupKey     = "AwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwM="
)

func TestUserEmailCodec(t *testing.T) *emailverification.UserEmailCodec {
	t.Helper()
	codec, err := emailverification.NewUserEmailCodec(TestEmailEncryptionKey, TestEmailLookupKey)
	require.NoError(t, err)
	return codec
}

func TestEmailCodec(t *testing.T) *emailverification.Codec {
	t.Helper()
	codec, err := emailverification.NewCodec(TestEmailDeliveryKey)
	require.NoError(t, err)
	return codec
}

func ReadTestVerificationCode(t *testing.T, db *sql.DB, verificationID string) string {
	t.Helper()
	var messageID uuid.UUID
	var payload []byte
	require.NoError(t, db.QueryRowContext(t.Context(), `
		SELECT message_id, payload FROM auth_outbox
		WHERE verification_id = $1
		ORDER BY created_at DESC, message_id DESC
		LIMIT 1
	`, verificationID).Scan(&messageID, &payload))
	delivery, err := TestEmailCodec(t).Open(messageID, payload)
	require.NoError(t, err)
	return delivery.Code
}
