package interceptor

import (
	"context"
	"database/sql"
	"errors"
	"eventix/pkg/session"
	"eventix/proto/catalog/pb"
	"eventix/services/catalog/internal/catalogctx"
	"strings"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func AuthInterceptor(secret string, sessions session.ActiveReader, roleLookup func(context.Context, uuid.UUID) (string, error)) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		switch info.FullMethod {
		case pb.CatalogService_CreateEvent_FullMethodName, pb.CatalogService_UpdateEvent_FullMethodName, pb.CatalogService_DeleteEvent_FullMethodName, pb.CatalogService_PublishEvent_FullMethodName,
			pb.CatalogService_GetManagedEvent_FullMethodName, pb.CatalogService_CancelEvent_FullMethodName:
		case pb.CatalogService_GetEvent_FullMethodName, pb.CatalogService_ListEvents_FullMethodName, grpc_health_v1.Health_Check_FullMethodName:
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

		role, err := roleLookup(ctx, userID)
		switch {
		case errors.Is(err, sql.ErrNoRows):
			return nil, status.Error(codes.Unauthenticated, "account is unavailable")
		case err != nil:
			return nil, status.Error(codes.Unavailable, "authorization temporarily unavailable")
		}

		return handler(catalogctx.WithUserIDAndRole(ctx, userID, role), req)
	}
}
