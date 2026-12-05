package graph

import (
	"context"
	"eventix/gateway/graph/model"
	bookingPb "eventix/proto/booking/pb"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func authorizedGRPCContext(ctx context.Context) (context.Context, error) {
	token, _ := ctx.Value("accessTokenKey").(string)
	if token == "" {
		return nil, handleGRPCError(status.Error(codes.Unauthenticated, "authentication required"))
	}

	md, _ := metadata.FromOutgoingContext(ctx)
	md = md.Copy()
	md.Set("authorization", "Bearer "+token)
	return metadata.NewOutgoingContext(ctx, md), nil
}

func mapBooking(response interface{ GetBooking() *bookingPb.Booking }, err error) (*model.Booking, error) {
	if err != nil {
		return nil, handleGRPCError(err)
	}

	b := response.GetBooking()
	if b == nil {
		return nil, handleGRPCError(status.Error(codes.Internal, "missing booking"))
	}

	bookingStatus := model.BookingStatus(
		strings.TrimPrefix(b.GetStatus().String(), "BOOKING_STATUS_"),
	)
	if !bookingStatus.IsValid() {
		return nil, handleGRPCError(status.Error(codes.Internal, "invalid booking status"))
	}

	return &model.Booking{
		ID:               b.GetId(),
		UserID:           b.GetUserId(),
		EventID:          b.GetEventId(),
		Status:           bookingStatus,
		ExpiresAt:        b.GetExpiresAt(),
		UnitPriceMinor:   b.GetUnitPriceMinor(),
		TotalAmountMinor: b.GetTotalAmountMinor(),
		Currency:         b.GetCurrency(),
		CreatedAt:        b.GetCreatedAt(),
		UpdatedAt:        b.GetUpdatedAt(),
		SeatNumbers:      b.GetSeatNumbers(),
	}, nil
}
