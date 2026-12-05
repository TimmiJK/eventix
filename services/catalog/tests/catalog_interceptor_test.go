package tests

import (
	"context"
	"database/sql"
	"errors"
	"eventix/pkg/helpers"
	"eventix/pkg/session"
	"eventix/proto/catalog/pb"
	"eventix/services/catalog/internal/catalogctx"
	"eventix/services/catalog/internal/interceptor"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestAuthInterceptor_AllowsPublicReads(t *testing.T) {
	check := interceptor.AuthInterceptor("test-secret", nil, nil)

	testCases := []struct {
		name   string
		method string
	}{
		{"GetEvent", pb.CatalogService_GetEvent_FullMethodName},
		{"ListEvents", pb.CatalogService_ListEvents_FullMethodName},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			info := &grpc.UnaryServerInfo{FullMethod: tc.method}

			resp, err := check(ctx, nil, info, func(ctx context.Context, _ any) (any, error) {
				_, hasUser := catalogctx.UserID(ctx)
				_, hasRole := catalogctx.UserRole(ctx)
				assert.False(t, hasUser)
				assert.False(t, hasRole)
				return "ok", nil
			})
			require.NoError(t, err)
			assert.Equal(t, "ok", resp)
		})
	}
}

func TestAuthInterceptor_PassesVerifiedIdentityToMutation(t *testing.T) {
	secret := "test-secret"
	userID := uuid.New()

	testCases := []struct {
		name   string
		method string
		role   string
	}{
		{"CreateEvent as organizer", pb.CatalogService_CreateEvent_FullMethodName, "organizer"},
		{"UpdateEvent as user", pb.CatalogService_UpdateEvent_FullMethodName, "user"},
		{"DeleteEvent as admin", pb.CatalogService_DeleteEvent_FullMethodName, "admin"},
		{"PublishEvent as organizer", pb.CatalogService_PublishEvent_FullMethodName, "organizer"},
		{"GetManagedEvent as organizer", pb.CatalogService_GetManagedEvent_FullMethodName, "organizer"},
		{"CancelEvent as admin", pb.CatalogService_CancelEvent_FullMethodName, "admin"},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			token := helpers.IssueTestTokens(t, userID, "test@example.com", "admin", secret, time.Minute, time.Hour).Access
			check := interceptor.AuthInterceptor(secret, helpers.ActiveSessionFunc(func(context.Context, uuid.UUID, uuid.UUID) error {
				return nil
			}), func(_ context.Context, id uuid.UUID) (string, error) {
				assert.Equal(t, userID, id)
				return tc.role, nil
			})

			md := metadata.Pairs("authorization", "Bearer "+token, "x-user-id", uuid.NewString(), "x-user-role", "other-role")
			ctx := metadata.NewIncomingContext(context.Background(), md)
			info := &grpc.UnaryServerInfo{FullMethod: tc.method}

			resp, err := check(ctx, nil, info, func(ctx context.Context, _ any) (any, error) {
				id, ok := catalogctx.UserID(ctx)
				require.True(t, ok)
				assert.Equal(t, userID, id)
				role, ok := catalogctx.UserRole(ctx)
				require.True(t, ok)
				assert.Equal(t, tc.role, role)
				return "ok", nil
			})
			require.NoError(t, err)
			assert.Equal(t, "ok", resp)
		})
	}
}

func TestAuthInterceptor_DeniesMutationWithoutValidAccessToken(t *testing.T) {
	secret := "test-secret"
	check := interceptor.AuthInterceptor(secret, nil, nil)
	userID := uuid.New()

	expired := helpers.IssueTestTokens(t, userID, "test@example.com", "admin", secret, -time.Minute, time.Hour).Access
	refresh := helpers.IssueTestTokens(t, userID, "buyer@example.com", "user", secret, time.Minute, time.Minute).Refresh

	testCases := []struct {
		name string
		md   metadata.MD
	}{
		{"No metadata", nil},
		{"Metadata without Bearer", metadata.Pairs("x-user-id", userID.String(), "x-user-role", "admin")},
		{"Malformed header", metadata.Pairs("authorization", "Bearer")},
		{"Invalid token", metadata.Pairs("authorization", "Bearer invalid")},
		{"Expired access token", metadata.Pairs("authorization", "Bearer "+expired)},
		{"Refresh token", metadata.Pairs("authorization", "Bearer "+refresh)},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			if tc.md != nil {
				ctx = metadata.NewIncomingContext(ctx, tc.md)
			}
			for _, method := range []string{
				pb.CatalogService_CreateEvent_FullMethodName,
				pb.CatalogService_PublishEvent_FullMethodName,
				pb.CatalogService_GetManagedEvent_FullMethodName,
				pb.CatalogService_CancelEvent_FullMethodName,
			} {
				resp, err := check(ctx, nil, &grpc.UnaryServerInfo{FullMethod: method}, func(context.Context, any) (any, error) {
					t.Fatalf("handler for %s should not be called", method)
					return nil, nil
				})
				require.Error(t, err)
				assert.Nil(t, resp)
				assert.Equal(t, codes.Unauthenticated, status.Code(err), method)
			}
		})
	}
}

func TestAuthInterceptor_DeniesUnknownMethod(t *testing.T) {
	check := interceptor.AuthInterceptor("test-secret", nil, nil)
	info := &grpc.UnaryServerInfo{FullMethod: "/catalog.CatalogService/Unknown"}

	resp, err := check(context.Background(), nil, info, func(context.Context, any) (any, error) {
		t.Fatal("handler should not be called")
		return nil, nil
	})
	require.Error(t, err)
	assert.Nil(t, resp)
	assert.Equal(t, codes.PermissionDenied, status.Code(err))
}

func TestAuthInterceptor_SessionUnavailableOrRevoked(t *testing.T) {
	const secret = "test-secret"
	userID := uuid.New()
	tokens := helpers.IssueTestTokens(t, userID, "test@example.com", "organizer", secret, time.Minute, time.Hour)
	for _, tc := range []struct {
		name string
		err  error
		code codes.Code
	}{
		{"Revoked", session.ErrInactive, codes.Unauthenticated},
		{"RedisUnavailable", errors.New("Redis offline"), codes.Unavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			check := interceptor.AuthInterceptor(secret, helpers.ActiveSessionFunc(func(_ context.Context, owner, sid uuid.UUID) error {
				assert.Equal(t, userID, owner)
				assert.Equal(t, tokens.SessionID, sid)
				return tc.err
			}), nil)
			ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs("authorization", "Bearer "+tokens.Access))
			resp, err := check(ctx, nil, &grpc.UnaryServerInfo{FullMethod: pb.CatalogService_PublishEvent_FullMethodName}, func(context.Context, any) (any, error) {
				t.Fatal("handler ran without an active session")
				return nil, nil
			})
			assert.Nil(t, resp)
			assert.Equal(t, tc.code, status.Code(err))
		})
	}
}

func TestAuthInterceptor_RejectsRequestWhenRoleCannotBeLoaded(t *testing.T) {
	const secret = "test-secret"
	userID := uuid.New()
	token := helpers.IssueTestTokens(t, userID, "test@example.com", "admin", secret, time.Minute, time.Hour).Access
	for _, tc := range []struct {
		name string
		err  error
		code codes.Code
	}{
		{"Missing account", sql.ErrNoRows, codes.Unauthenticated},
		{"Database unavailable", errors.New("database offline"), codes.Unavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			check := interceptor.AuthInterceptor(secret, helpers.ActiveSessionFunc(func(context.Context, uuid.UUID, uuid.UUID) error {
				return nil
			}), func(_ context.Context, id uuid.UUID) (string, error) {
				require.Equal(t, userID, id)
				return "", tc.err
			})
			ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs("authorization", "Bearer "+token))
			resp, err := check(ctx, nil, &grpc.UnaryServerInfo{FullMethod: pb.CatalogService_CreateEvent_FullMethodName}, func(context.Context, any) (any, error) {
				t.Fatal("handler ran without an authoritative role")
				return nil, nil
			})
			assert.Nil(t, resp)
			assert.Equal(t, tc.code, status.Code(err))
		})
	}
}
