package interceptor

import (
	"context"
	"errors"
	"eventix/pkg/session"
	"eventix/proto/booking/pb"
	"eventix/services/booking/internal/bookingctx"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func AuthInterceptor(secret string, sessions session.ActiveReader) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		switch info.FullMethod {
		case pb.BookingService_AddEventSeats_FullMethodName, pb.BookingService_ConfirmBooking_FullMethodName, pb.BookingService_CancelBooking_FullMethodName,
			pb.BookingService_CreateBooking_FullMethodName, pb.BookingService_GetBooking_FullMethodName:
		case grpc_health_v1.Health_Check_FullMethodName, pb.BookingService_ListEventSeats_FullMethodName:
			return handler(ctx, req)
		default:
			return nil, status.Error(codes.PermissionDenied, "method is not allowed")
		}

		headers := metadata.ValueFromIncomingContext(ctx, "authorization")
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

		return handler(bookingctx.WithUserID(ctx, userID), req)
	}
}
