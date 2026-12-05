package tests

import (
	"context"
	"errors"
	"eventix/pkg/helpers"
	"eventix/pkg/session"
	"eventix/proto/booking/pb"
	"eventix/services/booking/internal/bookingctx"
	"eventix/services/booking/internal/interceptor"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestAuthInterceptor_MethodPolicy(t *testing.T) {
	const secret = "test-secret"
	userID := uuid.New()
	token := helpers.IssueTestTokens(t, userID, "buyer@example.com", "user", secret, time.Minute, time.Hour).Access
	check := interceptor.AuthInterceptor(secret, helpers.ActiveSessionFunc(func(context.Context, uuid.UUID, uuid.UUID) error { return nil }))

	for _, method := range []string{
		pb.BookingService_CreateBooking_FullMethodName,
		pb.BookingService_GetBooking_FullMethodName,
		pb.BookingService_ConfirmBooking_FullMethodName,
		pb.BookingService_CancelBooking_FullMethodName,
		pb.BookingService_AddEventSeats_FullMethodName,
	} {
		t.Run(method, func(t *testing.T) {
			info := &grpc.UnaryServerInfo{FullMethod: method}
			resp, err := check(t.Context(), nil, info, func(context.Context, any) (any, error) {
				t.Fatal("handler called without an access token")
				return nil, nil
			})
			assert.Nil(t, resp)
			assert.Equal(t, codes.Unauthenticated, status.Code(err))

			ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs(
				"authorization", "bearer "+token, "x-user-id", uuid.NewString(),
			))
			resp, err = check(ctx, nil, info, func(ctx context.Context, _ any) (any, error) {
				id, ok := bookingctx.UserID(ctx)
				require.True(t, ok)
				assert.Equal(t, userID, id)
				return "ok", nil
			})
			require.NoError(t, err)
			assert.Equal(t, "ok", resp)
		})
	}

	t.Run("PublicHealthCheck", func(t *testing.T) {
		req := &grpc_health_v1.HealthCheckRequest{}
		info := &grpc.UnaryServerInfo{FullMethod: grpc_health_v1.Health_Check_FullMethodName}
		expected := &grpc_health_v1.HealthCheckResponse{Status: grpc_health_v1.HealthCheckResponse_SERVING}
		resp, err := check(t.Context(), req, info, func(ctx context.Context, input any) (any, error) {
			_, ok := bookingctx.UserID(ctx)
			assert.False(t, ok)
			assert.Same(t, req, input)
			return expected, nil
		})
		require.NoError(t, err)
		assert.Same(t, expected, resp)
	})

	t.Run("PublicSeatMap", func(t *testing.T) {
		check := interceptor.AuthInterceptor(secret, helpers.ActiveSessionFunc(func(context.Context, uuid.UUID, uuid.UUID) error {
			t.Fatal("public seat map checked Redis")
			return nil
		}))
		info := &grpc.UnaryServerInfo{FullMethod: pb.BookingService_ListEventSeats_FullMethodName}
		expected := &pb.ListEventSeatsResponse{}
		resp, err := check(t.Context(), &pb.ListEventSeatsRequest{}, info, func(ctx context.Context, _ any) (any, error) {
			_, ok := bookingctx.UserID(ctx)
			assert.False(t, ok)
			return expected, nil
		})
		require.NoError(t, err)
		assert.Same(t, expected, resp)
	})
}

func TestAuthInterceptor_InvalidAccessToken(t *testing.T) {
	const secret = "test-secret"
	userID := uuid.New()
	access := helpers.IssueTestTokens(t, userID, "buyer@example.com", "user", secret, time.Minute, time.Hour).Access
	expired := helpers.IssueTestTokens(t, userID, "buyer@example.com", "user", secret, -time.Minute, time.Hour).Access
	refresh := helpers.IssueTestTokens(t, userID, "buyer@example.com", "user", secret, time.Minute, time.Minute).Refresh
	wrongSecret := helpers.IssueTestTokens(t, userID, "buyer@example.com", "user", "other-secret", time.Minute, time.Hour).Access
	nilUser := helpers.IssueTestTokens(t, uuid.Nil, "buyer@example.com", "user", secret, time.Minute, time.Hour).Access

	check := interceptor.AuthInterceptor(secret, helpers.ActiveSessionFunc(func(context.Context, uuid.UUID, uuid.UUID) error { return nil }))
	info := &grpc.UnaryServerInfo{FullMethod: pb.BookingService_CreateBooking_FullMethodName}
	for _, tc := range []struct {
		name        string
		headers     []string
		wantMessage string
	}{
		{"MissingAuthorization", nil, "authentication required"},
		{"DuplicateAuthorization", []string{"Bearer " + access, "Bearer " + access}, "authentication required"},
		{"EmptyBearer", []string{"Bearer"}, "invalid authorization header"},
		{"WrongScheme", []string{"Basic " + access}, "invalid authorization header"},
		{"MalformedToken", []string{"Bearer invalid"}, "invalid or revoked access token"},
		{"ExpiredToken", []string{"Bearer " + expired}, "invalid or revoked access token"},
		{"WrongSecret", []string{"Bearer " + wrongSecret}, "invalid or revoked access token"},
		{"RefreshToken", []string{"Bearer " + refresh}, "invalid or revoked access token"},
		{"NilUserID", []string{"Bearer " + nilUser}, "invalid or revoked access token"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := metadata.NewIncomingContext(t.Context(), metadata.MD{"authorization": tc.headers})
			resp, err := check(ctx, &pb.CreateBookingRequest{}, info, func(context.Context, any) (any, error) {
				t.Fatal("handler called without a valid access token")
				return nil, nil
			})
			assert.Nil(t, resp)
			assert.Equal(t, codes.Unauthenticated, status.Code(err))
			assert.Equal(t, tc.wantMessage, status.Convert(err).Message())
		})
	}
}

func TestAuthInterceptor_SessionUnavailableOrRevoked(t *testing.T) {
	const secret = "test-secret"
	userID := uuid.New()
	tokens := helpers.IssueTestTokens(t, userID, "test@example.com", "user", secret, time.Minute, time.Hour)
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
			}))
			ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs("authorization", "Bearer "+tokens.Access))
			resp, err := check(ctx, nil, &grpc.UnaryServerInfo{FullMethod: pb.BookingService_CreateBooking_FullMethodName}, func(context.Context, any) (any, error) {
				t.Fatal("handler ran without an active session")
				return nil, nil
			})
			assert.Nil(t, resp)
			assert.Equal(t, tc.code, status.Code(err))
		})
	}
}
