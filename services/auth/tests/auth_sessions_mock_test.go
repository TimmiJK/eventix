package tests

import (
	"context"
	"database/sql"
	"errors"
	"eventix/pkg/helpers"
	jwtTokens "eventix/pkg/jwt"
	"eventix/pkg/session"
	"eventix/proto/auth/pb"
	"eventix/services/auth/internal/models"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type mockSessions struct {
	session.SessionStore
	createErr  error
	activeErr  error
	refreshErr error
	change     func(userID, sid, oldID, newID uuid.UUID) error
}

func (s *mockSessions) Create(context.Context, uuid.UUID, uuid.UUID, uuid.UUID, time.Time, time.Time) error {
	return s.createErr
}

func (s *mockSessions) RequireActive(context.Context, uuid.UUID, uuid.UUID) error {
	return s.activeErr
}

func (s *mockSessions) RequireRefresh(context.Context, uuid.UUID, uuid.UUID, uuid.UUID) error {
	return s.refreshErr
}

func (s *mockSessions) ChangeRefresh(_ context.Context, userID, sid, oldID, newID uuid.UUID) error {
	return s.change(userID, sid, oldID, newID)
}

func TestAuthManager_RefreshToken(t *testing.T) {
	const secret = "test-secret"
	userID := uuid.New()
	tokens := helpers.IssueTestTokens(t, userID, "user", secret, time.Minute, time.Hour)
	logger := slog.New(slog.DiscardHandler)
	for _, tc := range []struct {
		name     string
		raw      string
		storeErr error
		code     codes.Code
	}{
		{"Success", tokens.Refresh, nil, codes.OK},
		{"Revoked", tokens.Refresh, session.ErrInactive, codes.Unauthenticated},
		{"Unavailable", tokens.Refresh, errors.New("Redis offline"), codes.Unavailable},
		{"InvalidJWT", "invalid", nil, codes.Unauthenticated},
		{"WrongTokenUse", tokens.Access, nil, codes.Unauthenticated},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := &MockRepository{MockGetUserByID: func(_ context.Context, id uuid.UUID) (models.User, error) {
				require.Equal(t, codes.OK, tc.code, "must reject before loading user")
				assert.Equal(t, userID, id)
				return models.User{ID: id, Email: "test@example.com", Role: "organizer"}, nil
			}}
			sessions := &mockSessions{refreshErr: tc.storeErr}
			var newRefreshID uuid.UUID
			sessions.change = func(id, sid, oldID, newID uuid.UUID) error {
				require.Equal(t, codes.OK, tc.code)
				assert.Equal(t, userID, id)
				assert.Equal(t, tokens.SessionID, sid)
				assert.Equal(t, tokens.RefreshID, oldID)
				assert.NotEqual(t, oldID, newID)
				newRefreshID = newID
				return nil
			}

			manager := newTestAuthManager(t, repo, logger, secret, time.Minute, time.Hour, sessions)
			resp, err := manager.RefreshToken(t.Context(), &pb.RefreshTokenRequest{RefreshToken: tc.raw})
			require.Equal(t, tc.code, status.Code(err))
			if tc.code != codes.OK {
				assert.Nil(t, resp)
				return
			}
			refresh, err := jwtTokens.ValidateRefreshToken(resp.GetRefreshToken(), secret)
			require.NoError(t, err)
			assert.Equal(t, tokens.SessionID.String(), refresh.SessionID)
			assert.Equal(t, newRefreshID.String(), refresh.ID)
			oldRefresh, err := jwtTokens.ValidateRefreshToken(tokens.Refresh, secret)
			require.NoError(t, err)
			assert.Equal(t, oldRefresh.ExpiresAt.Time, refresh.ExpiresAt.Time)
			access, err := jwtTokens.ValidateAccessToken(resp.GetAccessToken(), secret)
			require.NoError(t, err)
			assert.Equal(t, "organizer", access.Role)
			assert.Equal(t, refresh.SessionID, access.SessionID)
		})
	}
}

func TestAuthManager_Logout(t *testing.T) {
	const secret = "test-secret"
	userID := uuid.New()
	tokens := helpers.IssueTestTokens(t, userID, "user", secret, time.Minute, time.Hour)
	for _, tc := range []struct {
		name     string
		raw      string
		storeErr error
		code     codes.Code
	}{
		{"Success", tokens.Refresh, nil, codes.OK},
		{"AlreadyRevoked", tokens.Refresh, session.ErrInactive, codes.Unauthenticated},
		{"Unavailable", tokens.Refresh, errors.New("Redis offline"), codes.Unavailable},
		{"InvalidJWT", "bad token", nil, codes.Unauthenticated},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sessions := &mockSessions{change: func(id, sid, oldID, newID uuid.UUID) error {
				require.Equal(t, tokens.Refresh, tc.raw)
				assert.Equal(t, userID, id)
				assert.Equal(t, tokens.SessionID, sid)
				assert.Equal(t, tokens.RefreshID, oldID)
				assert.Equal(t, uuid.Nil, newID)
				return tc.storeErr
			}}
			manager := newTestAuthManager(t, &MockRepository{}, slog.New(slog.DiscardHandler), secret, time.Minute, time.Hour, sessions)
			resp, err := manager.Logout(t.Context(), &pb.LogoutRequest{RefreshToken: tc.raw})
			require.Equal(t, tc.code, status.Code(err))
			assert.Equal(t, tc.code == codes.OK, resp.GetSuccess())
		})
	}
}

func TestAuthManager_ValidateToken(t *testing.T) {
	const secret = "test-secret"
	userID := uuid.New()
	tokens := helpers.IssueTestTokens(t, userID, "user", secret, time.Minute, time.Hour)
	wrong := helpers.IssueTestTokens(t, userID, "user", "other-secret", time.Minute, time.Hour)
	unknownUser := helpers.IssueTestTokens(t, uuid.Nil, "user", secret, time.Minute, time.Hour)
	missingClaims := helpers.IssueTestTokens(t, userID, "", secret, time.Minute, time.Hour)
	for _, tc := range []struct {
		name     string
		raw      string
		storeErr error
		repoErr  error
		code     codes.Code
	}{
		{name: "Access", raw: tokens.Access},
		{name: "Refresh", raw: tokens.Refresh},
		{name: "RevokedAccess", raw: tokens.Access, storeErr: session.ErrInactive, code: codes.Unauthenticated},
		{name: "RevokedRefresh", raw: tokens.Refresh, storeErr: session.ErrInactive, code: codes.Unauthenticated},
		{name: "RedisUnavailable", raw: tokens.Access, storeErr: errors.New("Redis offline"), code: codes.Unavailable},
		{name: "WrongSecret", raw: wrong.Access, code: codes.Unauthenticated},
		{name: "Malformed", raw: "invalid", code: codes.Unauthenticated},
		{name: "AccessWithoutUser", raw: unknownUser.Access, code: codes.Unauthenticated},
		{name: "RefreshWithoutUser", raw: unknownUser.Refresh, code: codes.Unauthenticated},
		{name: "AccessWithoutRole", raw: missingClaims.Access, code: codes.Unauthenticated},
		{name: "DeletedUserAccess", raw: tokens.Access, repoErr: sql.ErrNoRows, code: codes.Unauthenticated},
		{name: "DeletedUserRefresh", raw: tokens.Refresh, repoErr: sql.ErrNoRows, code: codes.Unauthenticated},
		{name: "UserLookupFailure", raw: tokens.Refresh, repoErr: errors.New("database offline"), code: codes.Internal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := &MockRepository{MockGetUserByID: func(_ context.Context, id uuid.UUID) (models.User, error) {
				require.Equal(t, userID, id)
				require.Contains(t, []string{tokens.Access, tokens.Refresh}, tc.raw)
				require.NoError(t, tc.storeErr)
				return models.User{ID: id, Email: "test@example.com", Role: "user"}, tc.repoErr
			}}
			manager := newTestAuthManager(t, repo, slog.New(slog.DiscardHandler), secret, time.Minute, time.Hour,
				&mockSessions{activeErr: tc.storeErr, refreshErr: tc.storeErr})
			resp, err := manager.ValidateToken(t.Context(), &pb.ValidateTokenRequest{Token: tc.raw})
			require.Equal(t, tc.code, status.Code(err))
			if tc.code == codes.OK {
				assert.True(t, resp.GetIsValid())
				assert.Equal(t, userID.String(), resp.GetUserId())
				assert.Equal(t, "test@example.com", resp.GetEmail())
			} else {
				assert.Nil(t, resp)
			}
		})
	}
}
