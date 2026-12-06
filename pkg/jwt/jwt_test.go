package jwtTokens

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIssuedRefreshTokenCanBeValidated(t *testing.T) {
	const secret = "test-secret"
	userID, sessionID, refreshID := uuid.New(), uuid.New(), uuid.New()
	now := time.Now()
	_, token, err := CreateSessionTokenPair(userID, sessionID, refreshID, "user@example.test", "user", secret,
		now, now.Add(time.Minute), now.Add(time.Hour))
	require.NoError(t, err)

	claims, err := ValidateRefreshToken(token, secret)
	require.NoError(t, err)
	assert.Equal(t, refreshID.String(), claims.ID)
	assert.Equal(t, userID.String(), claims.Subject)
	assert.Equal(t, sessionID.String(), claims.SessionID)
}
