package intercaptor

import (
	"context"
	"errors"
	"eventix/pkg/session"
	"eventix/proto/auth/pb"
	"eventix/services/auth/internal/authctx"
	"fmt"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func AuthInterceptor(secret string, sessions session.ActiveReader) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		switch info.FullMethod {
		case pb.AuthService_GetMe_FullMethodName, pb.AuthService_ListSessions_FullMethodName, pb.AuthService_RevokeSession_FullMethodName,
			pb.AuthService_SubmitOrganizerRequest_FullMethodName, pb.AuthService_ListOrganizerRequests_FullMethodName,
			pb.AuthService_ReviewOrganizerRequest_FullMethodName:
		case pb.AuthService_Register_FullMethodName, pb.AuthService_Login_FullMethodName, pb.AuthService_Logout_FullMethodName,
			pb.AuthService_RefreshToken_FullMethodName, pb.AuthService_ValidateToken_FullMethodName, pb.AuthService_VerifyEmail_FullMethodName,
			pb.AuthService_ResendVerification_FullMethodName, grpc_health_v1.Health_Check_FullMethodName:
			return handler(ctx, req)
		default:
			return nil, status.Error(codes.PermissionDenied, "method is not allowed")
		}

		md, ok := metadata.FromIncomingContext(ctx)
		if !ok {
			return nil, status.Error(codes.Unauthenticated, "authentication required")
		}

		headers := md.Get("authorization")
		if len(headers) != 1 {
			return nil, status.Error(codes.Unauthenticated, "authentication required")
		}

		parts := strings.Fields(headers[0])
		if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") {
			return nil, status.Error(codes.Unauthenticated, "invalid authorization header")
		}

		_, userID, err := session.VerifyAccess(ctx, sessions, parts[1], secret)
		switch {
		case errors.Is(err, session.ErrInvalidAccess), errors.Is(err, session.ErrInactive):
			return nil, status.Error(codes.Unauthenticated, "invalid or revoked access token")
		case err != nil:
			return nil, status.Error(codes.Unavailable, "session storage unavailable")
		}

		return handler(authctx.WithUserID(ctx, userID), req)
	}
}

var authRateScript = redis.NewScript(
	`
    local count = redis.call("INCR", KEYS[1])
    if count == 1 then
        redis.call("PEXPIRE", KEYS[1], ARGV[1])
    end
    return count
	`,
)

func AuthRateLimit(client redis.Scripter, emailDigest func(string) []byte) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		var email, operation string
		var maxAttempts int64

		switch info.FullMethod {
		case pb.AuthService_Login_FullMethodName:
			email = req.(*pb.LoginRequest).GetEmail()
			operation, maxAttempts = "login", 5
		case pb.AuthService_Register_FullMethodName:
			email = req.(*pb.RegisterRequest).GetEmail()
			operation, maxAttempts = "register", 5
		default:
			return handler(ctx, req)
		}

		email = strings.ToLower(strings.TrimSpace(email))
		if email == "" || len(email) > 254 {
			return nil, status.Error(codes.InvalidArgument, "invalid email")
		}

		key := fmt.Sprintf("auth:rate:%s:%x", operation, emailDigest(email))

		redisCtx, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
		defer cancel()

		count, err := authRateScript.Run(redisCtx, client, []string{key}, (time.Minute).Milliseconds()).Int64()
		if err != nil {
			return nil, status.Error(codes.Unavailable, "authentication temporarily unavailable")
		}
		if count > maxAttempts {
			return nil, status.Error(codes.ResourceExhausted, "too many attempts, try again later")
		}

		return handler(ctx, req)
	}
}

func PasswordWorkLimit(maxConcurrent int) grpc.UnaryServerInterceptor {
	slots := make(chan struct{}, maxConcurrent)

	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		switch info.FullMethod {
		case pb.AuthService_Login_FullMethodName,
			pb.AuthService_Register_FullMethodName:
		default:
			return handler(ctx, req)
		}

		if err := ctx.Err(); err != nil {
			return nil, status.FromContextError(err).Err()
		}

		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
			return handler(ctx, req)
		default:
			return nil, status.Error(codes.ResourceExhausted, "authentication is busy, try again later")
		}
	}
}
