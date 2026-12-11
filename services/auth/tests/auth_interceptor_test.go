package tests

import (
	"context"
	"errors"
	"eventix/pkg/helpers"
	"eventix/pkg/session"
	"eventix/proto/auth/pb"
	"eventix/services/auth/internal/authctx"
	interceptor "eventix/services/auth/internal/interceptor"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type rateLimitRedis struct {
	redis.Scripter
	eval func(ctx context.Context, keys []string, args ...any) *redis.Cmd
}

func TestPasswordWorkLimit(t *testing.T) {
	check := interceptor.PasswordWorkLimit(1)
	login := &grpc.UnaryServerInfo{FullMethod: pb.AuthService_Login_FullMethodName}
	register := &grpc.UnaryServerInfo{FullMethod: pb.AuthService_Register_FullMethodName}
	getMe := &grpc.UnaryServerInfo{FullMethod: pb.AuthService_GetMe_FullMethodName}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	entered := make(chan struct{})
	release := make(chan struct{})
	done := make(chan error, 1)

	go func() {
		_, err := check(ctx, nil, login, func(context.Context, any) (any, error) {
			close(entered)
			select {
			case <-release:
				return nil, status.Error(codes.Unauthenticated, "invalid credentials")
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		})
		done <- err
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("login handler did not start")
	}

	unexpectedHandler := func(context.Context, any) (any, error) {
		t.Fatal("handler ran without a free slot")
		return nil, nil
	}
	_, err := check(ctx, nil, register, unexpectedHandler)
	assert.Equal(t, codes.ResourceExhausted, status.Code(err))

	okHandler := func(context.Context, any) (any, error) { return "ok", nil }
	resp, err := check(ctx, nil, getMe, okHandler)
	require.NoError(t, err)
	assert.Equal(t, "ok", resp)

	close(release)
	require.Equal(t, codes.Unauthenticated, status.Code(<-done))
	resp, err = check(ctx, nil, register, okHandler)
	require.NoError(t, err)
	assert.Equal(t, "ok", resp)

	cancelled, stop := context.WithCancel(ctx)
	stop()
	_, err = check(cancelled, nil, login, unexpectedHandler)
	assert.Equal(t, codes.Canceled, status.Code(err))
}

func (r rateLimitRedis) EvalSha(ctx context.Context, _ string, keys []string, args ...any) *redis.Cmd {
	return r.eval(ctx, keys, args...)
}

func TestAuthRateLimit(t *testing.T) {
	emailDigest := helpers.TestUserEmailCodec(t).RateLimitDigest
	t.Run("Limits the same email per operation", func(t *testing.T) {
		attempts := make(map[string]int64)
		check := interceptor.AuthRateLimit(rateLimitRedis{eval: func(ctx context.Context, keys []string, args ...any) *redis.Cmd {
			_, hasDeadline := ctx.Deadline()
			assert.True(t, hasDeadline)
			require.Len(t, keys, 1)
			assert.NotContains(t, keys[0], "@example.com")
			assert.Equal(t, []any{int64(60_000)}, args)
			attempts[keys[0]]++
			return redis.NewCmdResult(attempts[keys[0]], nil)
		}}, emailDigest)
		calls := 0
		handler := func(context.Context, any) (any, error) {
			calls++
			return "ok", nil
		}
		login := &grpc.UnaryServerInfo{FullMethod: pb.AuthService_Login_FullMethodName}
		for i := 0; i < 5; i++ {
			_, err := check(t.Context(), &pb.LoginRequest{Email: "User@Example.com"}, login, handler)
			require.NoError(t, err)
		}
		resp, err := check(t.Context(), &pb.LoginRequest{Email: " user@example.com "}, login, handler)
		assert.Nil(t, resp)
		require.Equal(t, codes.ResourceExhausted, status.Code(err))

		_, err = check(t.Context(), &pb.LoginRequest{Email: "other@example.com"}, login, handler)
		require.NoError(t, err)
		register := &grpc.UnaryServerInfo{FullMethod: pb.AuthService_Register_FullMethodName}
		_, err = check(t.Context(), &pb.RegisterRequest{Email: "user@example.com"}, register, handler)
		require.NoError(t, err)
		assert.Equal(t, 7, calls)
	})

	t.Run("Rejects login when Redis is unavailable", func(t *testing.T) {
		check := interceptor.AuthRateLimit(rateLimitRedis{eval: func(context.Context, []string, ...any) *redis.Cmd {
			return redis.NewCmdResult(nil, errors.New("redis unavailable"))
		}}, emailDigest)
		resp, err := check(t.Context(), &pb.LoginRequest{Email: "user@example.com"},
			&grpc.UnaryServerInfo{FullMethod: pb.AuthService_Login_FullMethodName},
			func(context.Context, any) (any, error) {
				t.Fatal("login handler should not be called")
				return nil, nil
			})
		assert.Nil(t, resp)
		assert.Equal(t, codes.Unavailable, status.Code(err))
	})

	t.Run("Other methods bypass the limiter", func(t *testing.T) {
		check := interceptor.AuthRateLimit(nil, emailDigest)
		resp, err := check(t.Context(), &pb.GetMeRequest{},
			&grpc.UnaryServerInfo{FullMethod: pb.AuthService_GetMe_FullMethodName},
			func(context.Context, any) (any, error) { return "ok", nil })
		require.NoError(t, err)
		assert.Equal(t, "ok", resp)
	})
}

func TestAuthInterceptor_GetMe(t *testing.T) {
	secret := "test-secret"
	userID := uuid.New()
	access := helpers.IssueTestTokens(t, userID, "user", secret, time.Minute, time.Hour).Access
	expired := helpers.IssueTestTokens(t, userID, "user", secret, -time.Minute, time.Hour).Access
	refresh := helpers.IssueTestTokens(t, userID, "user", secret, time.Minute, time.Minute).Refresh
	wrongSecret := helpers.IssueTestTokens(t, userID, "user", "other-secret", time.Minute, time.Hour).Access

	check := interceptor.AuthInterceptor(secret, helpers.ActiveSessionFunc(func(context.Context, uuid.UUID, uuid.UUID) error { return nil }))
	info := &grpc.UnaryServerInfo{FullMethod: pb.AuthService_GetMe_FullMethodName}
	req := &pb.GetMeRequest{}

	t.Run("Success", func(t *testing.T) {
		ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", "bearer "+access))
		expected := &pb.GetMeResponse{UserId: userID.String()}

		resp, err := check(ctx, req, info, func(ctx context.Context, input any) (any, error) {
			id, ok := authctx.UserID(ctx)
			require.True(t, ok)
			assert.Equal(t, userID, id)
			assert.Same(t, req, input)
			return expected, nil
		})
		require.NoError(t, err)
		assert.Same(t, expected, resp)
	})

	cases := []struct {
		name    string
		headers []string
	}{
		{"MissingMetadata", nil},
		{"WrongScheme", []string{"Basic " + access}},
		{"DuplicateAuthorization", []string{"Bearer " + access, "Bearer " + access}},
		{"MalformedToken", []string{"Bearer invalid"}},
		{"ExpiredAccessToken", []string{"Bearer " + expired}},
		{"WrongSecret", []string{"Bearer " + wrongSecret}},
		{"RefreshToken", []string{"Bearer " + refresh}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			if tc.headers != nil {
				ctx = metadata.NewIncomingContext(ctx, metadata.MD{"authorization": tc.headers})
			}
			resp, err := check(ctx, req, info, func(context.Context, any) (any, error) {
				t.Fatal("handler called without valid access token")
				return nil, nil
			})
			assert.Nil(t, resp)
			assert.Equal(t, codes.Unauthenticated, status.Code(err))
		})
	}
}

func TestAuthInterceptor_MethodPolicy(t *testing.T) {
	check := interceptor.AuthInterceptor("test-secret", helpers.ActiveSessionFunc(func(context.Context, uuid.UUID, uuid.UUID) error { return nil }))

	for _, tc := range []struct {
		name   string
		method string
		req    any
	}{
		{"RefreshDoesNotRequireAccessToken", pb.AuthService_RefreshToken_FullMethodName, &pb.RefreshTokenRequest{}},
		{"VerifyEmailDoesNotRequireAccessToken", pb.AuthService_VerifyEmail_FullMethodName, &pb.VerifyEmailRequest{}},
		{"ResendVerificationDoesNotRequireAccessToken", pb.AuthService_ResendVerification_FullMethodName, &pb.ResendVerificationRequest{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			info := &grpc.UnaryServerInfo{FullMethod: tc.method}
			resp, err := check(t.Context(), tc.req, info, func(ctx context.Context, input any) (any, error) {
				_, authenticated := authctx.UserID(ctx)
				assert.False(t, authenticated)
				assert.Same(t, tc.req, input)
				return "ok", nil
			})
			require.NoError(t, err)
			assert.Equal(t, "ok", resp)
		})
	}

	t.Run("UnknownMethod", func(t *testing.T) {
		info := &grpc.UnaryServerInfo{FullMethod: "/auth.AuthService/Unknown"}
		resp, err := check(context.Background(), nil, info, func(context.Context, any) (any, error) {
			t.Fatal("handler called for unknown method")
			return nil, nil
		})
		assert.Nil(t, resp)
		assert.Equal(t, codes.PermissionDenied, status.Code(err))
	})
}

func TestAuthInterceptor_OrganizerRequestsRequireActiveSession(t *testing.T) {
	const secret = "test-secret"
	userID := uuid.New()
	tokens := helpers.IssueTestTokens(t, userID, "user", secret, time.Minute, time.Hour)

	for _, method := range []string{
		pb.AuthService_SubmitOrganizerRequest_FullMethodName,
		pb.AuthService_ListOrganizerRequests_FullMethodName,
		pb.AuthService_ReviewOrganizerRequest_FullMethodName,
	} {
		t.Run(method, func(t *testing.T) {
			info := &grpc.UnaryServerInfo{FullMethod: method}
			check := interceptor.AuthInterceptor(secret, helpers.ActiveSessionFunc(func(_ context.Context, id, sessionID uuid.UUID) error {
				assert.Equal(t, userID, id)
				assert.Equal(t, tokens.SessionID, sessionID)
				return nil
			}))

			_, err := check(t.Context(), nil, info, func(context.Context, any) (any, error) {
				t.Fatal("handler called without an access token")
				return nil, nil
			})
			require.Equal(t, codes.Unauthenticated, status.Code(err))

			ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs("authorization", "Bearer "+tokens.Access))
			result, err := check(ctx, nil, info, func(ctx context.Context, _ any) (any, error) {
				id, ok := authctx.UserID(ctx)
				require.True(t, ok)
				assert.Equal(t, userID, id)
				return "ok", nil
			})
			require.NoError(t, err)
			assert.Equal(t, "ok", result)

			checkRevoked := interceptor.AuthInterceptor(secret, helpers.ActiveSessionFunc(func(context.Context, uuid.UUID, uuid.UUID) error {
				return session.ErrInactive
			}))
			_, err = checkRevoked(ctx, nil, info, func(context.Context, any) (any, error) {
				t.Fatal("handler called with a revoked session")
				return nil, nil
			})
			assert.Equal(t, codes.Unauthenticated, status.Code(err))
		})
	}
}

func TestAuthInterceptor_SessionUnavailableOrRevoked(t *testing.T) {
	const secret = "test-secret"
	userID := uuid.New()
	tokens := helpers.IssueTestTokens(t, userID, "user", secret, time.Minute, time.Hour)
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
			resp, err := check(ctx, nil, &grpc.UnaryServerInfo{FullMethod: pb.AuthService_GetMe_FullMethodName}, func(context.Context, any) (any, error) {
				t.Fatal("handler ran without an active session")
				return nil, nil
			})
			assert.Nil(t, resp)
			assert.Equal(t, tc.code, status.Code(err))
		})
	}
}
