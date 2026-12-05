package helpers

import (
	"context"
	jwtTokens "eventix/pkg/jwt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

type TestTokens struct {
	Access, Refresh      string
	SessionID, RefreshID uuid.UUID
}

func IssueTestTokens(t *testing.T, userID uuid.UUID, email, role, secret string, accessTTL, refreshTTL time.Duration) TestTokens {
	t.Helper()
	now := time.Now().UTC()
	sid, jti := uuid.New(), uuid.New()
	access, refresh, err := jwtTokens.CreateSessionTokenPair(
		userID, sid, jti, email, role, secret, now, now.Add(accessTTL), now.Add(refreshTTL),
	)
	require.NoError(t, err)
	return TestTokens{Access: access, Refresh: refresh, SessionID: sid, RefreshID: jti}
}

type ActiveSessionFunc func(context.Context, uuid.UUID, uuid.UUID) error

func (check ActiveSessionFunc) RequireActive(ctx context.Context, userID, sid uuid.UUID) error {
	return check(ctx, userID, sid)
}
