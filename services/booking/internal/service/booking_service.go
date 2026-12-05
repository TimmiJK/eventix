package booking

import (
	"context"
	"database/sql"
	"errors"
	"eventix/pkg/eventlimits"
	"eventix/proto/booking/pb"
	"eventix/services/booking/internal/bookingctx"
	"eventix/services/booking/internal/models"
	"eventix/services/booking/internal/repository"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type BookingManager struct {
	repo   repository.Repository
	logger *slog.Logger
	pb.UnimplementedBookingServiceServer
}

func NewBookingManager(repo repository.Repository, logger *slog.Logger) *BookingManager {
	return &BookingManager{
		repo:   repo,
		logger: logger,
	}
}

func (bm *BookingManager) CreateBooking(ctx context.Context, req *pb.CreateBookingRequest) (*pb.CreateBookingResponse, error) {
	bm.logger.InfoContext(ctx, "CreateBooking attempt", "event_id", req.GetEventId(), "seat_numbers", req.GetSeatNumbers())

	userID, ok := bookingctx.UserID(ctx)
	if !ok {
		return nil, status.Error(codes.Unauthenticated, "authentication required")
	}

	eventID, err := uuid.Parse(req.GetEventId())
	if err != nil || eventID == uuid.Nil {
		return nil, status.Error(codes.InvalidArgument, "invalid event id")
	}

	key := strings.TrimSpace(req.GetIdempotencyKey())
	if key == "" || len(key) > eventlimits.MaxIdempotencyKey {
		return nil, status.Error(codes.InvalidArgument, "invalid idempotency key length")
	}

	requested := req.GetSeatNumbers()
	if len(requested) == 0 || len(requested) > eventlimits.MaxSeatsPerBooking {
		return nil, status.Error(codes.InvalidArgument, "invalid number of seats")
	}
	seats := slices.Clone(requested)
	slices.Sort(seats)
	for i, seat := range seats {
		if seat <= 0 {
			return nil, status.Error(codes.InvalidArgument, "invalid seat number")
		}
		if i > 0 && seats[i-1] == seat {
			return nil, status.Error(codes.InvalidArgument, "duplicate seat number")
		}
	}

	bookingReq := models.Booking{
		UserID:      userID,
		EventID:     eventID,
		SeatNumbers: seats,
	}

	booking, err := bm.repo.CreateBooking(ctx, bookingReq, key)

	switch {
	case errors.Is(err, repository.ErrEventNotFound):
		return nil, status.Error(codes.NotFound, "event not found")
	case errors.Is(err, repository.ErrInventoryNotReady):
		return nil, status.Error(codes.FailedPrecondition, "event inventory is not ready")
	case errors.Is(err, repository.ErrEventNotBookable):
		return nil, status.Error(codes.FailedPrecondition, "event is not bookable")
	case errors.Is(err, repository.ErrSeatsUnavailable):
		return nil, status.Error(codes.Aborted, "one or more seats are unavailable")
	case errors.Is(err, repository.ErrIdempotencyConflict):
		return nil, status.Error(codes.AlreadyExists, "idempotency key already used")
	case errors.Is(err, repository.ErrBookingAmountTooHigh):
		return nil, status.Error(codes.FailedPrecondition, "booking amount is too high")
	case errors.Is(err, repository.ErrUserSeatLimit):
		return nil, status.Error(codes.ResourceExhausted, "seat limit reached for this event")
	case err != nil:
		bm.logger.ErrorContext(ctx, "CreateBooking failed", "event_id", eventID.String(), "error", err)
		return nil, status.Error(codes.Internal, "failed to create booking")
	}

	bookingStatus, ok := pb.BookingStatus_value["BOOKING_STATUS_"+booking.Status]
	if !ok {
		bm.logger.ErrorContext(ctx, "Unknown booking status", "booking_id", booking.ID.String(), "status", booking.Status)
		return nil, status.Error(codes.Internal, "invalid stored booking status")
	}

	return &pb.CreateBookingResponse{
		Booking: &pb.Booking{
			Id:               booking.ID.String(),
			UserId:           booking.UserID.String(),
			EventId:          booking.EventID.String(),
			Status:           pb.BookingStatus(bookingStatus),
			ExpiresAt:        booking.ExpiresAt.Format(time.RFC3339Nano),
			UnitPriceMinor:   booking.UnitPriceMinor,
			TotalAmountMinor: booking.TotalAmountMinor,
			Currency:         booking.Currency,
			CreatedAt:        booking.CreatedAt.Format(time.RFC3339Nano),
			UpdatedAt:        booking.UpdatedAt.Format(time.RFC3339Nano),
			SeatNumbers:      booking.SeatNumbers,
		},
	}, nil
}

func (bm *BookingManager) GetBooking(ctx context.Context, req *pb.GetBookingRequest) (*pb.GetBookingResponse, error) {
	bm.logger.InfoContext(ctx, "GetBooking attempt", "booking_id", req.GetBookingId())

	userID, ok := bookingctx.UserID(ctx)
	if !ok {
		return nil, status.Error(codes.Unauthenticated, "authentication required")
	}

	bookingID, err := uuid.Parse(req.GetBookingId())
	if err != nil || bookingID == uuid.Nil {
		return nil, status.Error(codes.InvalidArgument, "invalid booking id")
	}

	booking, err := bm.repo.GetBooking(ctx, bookingID, userID)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return nil, status.Error(codes.NotFound, "booking not found")
	case err != nil:
		bm.logger.ErrorContext(ctx, "Booking operation failed", "booking_id", bookingID, "error", err)
		return nil, status.Error(codes.Internal, "booking operation failed")
	}

	bookingStatus, ok := pb.BookingStatus_value["BOOKING_STATUS_"+booking.Status]
	if !ok {
		bm.logger.ErrorContext(ctx, "Unknown booking status", "booking_id", booking.ID.String(), "status", booking.Status)
		return nil, status.Error(codes.Internal, "invalid stored booking status")
	}

	return &pb.GetBookingResponse{
		Booking: &pb.Booking{
			Id:               booking.ID.String(),
			UserId:           booking.UserID.String(),
			EventId:          booking.EventID.String(),
			Status:           pb.BookingStatus(bookingStatus),
			ExpiresAt:        booking.ExpiresAt.Format(time.RFC3339Nano),
			UnitPriceMinor:   booking.UnitPriceMinor,
			TotalAmountMinor: booking.TotalAmountMinor,
			Currency:         booking.Currency,
			CreatedAt:        booking.CreatedAt.Format(time.RFC3339Nano),
			UpdatedAt:        booking.UpdatedAt.Format(time.RFC3339Nano),
			SeatNumbers:      booking.SeatNumbers,
		},
	}, nil
}

func (bm *BookingManager) ConfirmBooking(ctx context.Context, req *pb.ConfirmBookingRequest) (*pb.ConfirmBookingResponse, error) {
	bm.logger.InfoContext(ctx, "ConfirmBooking attempt", "booking_id", req.GetBookingId())

	userID, ok := bookingctx.UserID(ctx)
	if !ok {
		return nil, status.Error(codes.Unauthenticated, "authentication required")
	}

	bookingID, err := uuid.Parse(req.GetBookingId())
	if err != nil || bookingID == uuid.Nil {
		return nil, status.Error(codes.InvalidArgument, "invalid booking id")
	}

	booking, err := bm.repo.ConfirmBooking(ctx, bookingID, userID)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return nil, status.Error(codes.NotFound, "booking not found")
	case errors.Is(err, repository.ErrBookingExpired):
		return nil, status.Error(codes.FailedPrecondition, "booking hold has expired")
	case errors.Is(err, repository.ErrBookingNotConfirmable):
		return nil, status.Error(codes.FailedPrecondition, "booking cannot be confirmed")
	case errors.Is(err, repository.ErrInventoryNotReady):
		return nil, status.Error(codes.FailedPrecondition, "event inventory is not ready")
	case err != nil:
		bm.logger.ErrorContext(ctx, "Booking operation failed", "booking_id", bookingID, "error", err)
		return nil, status.Error(codes.Internal, "booking operation failed")
	}

	bookingStatus, ok := pb.BookingStatus_value["BOOKING_STATUS_"+booking.Status]
	if !ok {
		bm.logger.ErrorContext(ctx, "Unknown booking status", "booking_id", booking.ID.String(), "status", booking.Status)
		return nil, status.Error(codes.Internal, "invalid stored booking status")
	}

	return &pb.ConfirmBookingResponse{Booking: &pb.Booking{
		Id:               booking.ID.String(),
		UserId:           booking.UserID.String(),
		EventId:          booking.EventID.String(),
		Status:           pb.BookingStatus(bookingStatus),
		ExpiresAt:        booking.ExpiresAt.Format(time.RFC3339Nano),
		UnitPriceMinor:   booking.UnitPriceMinor,
		TotalAmountMinor: booking.TotalAmountMinor,
		Currency:         booking.Currency,
		CreatedAt:        booking.CreatedAt.Format(time.RFC3339Nano),
		UpdatedAt:        booking.UpdatedAt.Format(time.RFC3339Nano),
		SeatNumbers:      booking.SeatNumbers,
	}}, nil
}

func (bm *BookingManager) CancelBooking(ctx context.Context, req *pb.CancelBookingRequest) (*pb.CancelBookingResponse, error) {
	bm.logger.InfoContext(ctx, "CancelBooking attempt", "booking_id", req.GetBookingId())

	userID, ok := bookingctx.UserID(ctx)
	if !ok {
		return nil, status.Error(codes.Unauthenticated, "authentication required")
	}

	bookingID, err := uuid.Parse(req.GetBookingId())
	if err != nil || bookingID == uuid.Nil {
		return nil, status.Error(codes.InvalidArgument, "invalid booking id")
	}

	booking, err := bm.repo.CancelBooking(ctx, bookingID, userID)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return nil, status.Error(codes.NotFound, "booking not found")
	case errors.Is(err, repository.ErrBookingExpired):
		return nil, status.Error(codes.FailedPrecondition, "booking hold has expired")
	case errors.Is(err, repository.ErrBookingNotCancellable):
		return nil, status.Error(codes.FailedPrecondition, "booking cannot be cancelled")
	case errors.Is(err, repository.ErrInventoryNotReady):
		return nil, status.Error(codes.FailedPrecondition, "event inventory is not ready")
	case err != nil:
		bm.logger.ErrorContext(ctx, "Booking operation failed", "booking_id", bookingID, "error", err)
		return nil, status.Error(codes.Internal, "booking operation failed")
	}

	bookingStatus, ok := pb.BookingStatus_value["BOOKING_STATUS_"+booking.Status]
	if !ok {
		bm.logger.ErrorContext(ctx, "Unknown booking status", "booking_id", booking.ID.String(), "status", booking.Status)
		return nil, status.Error(codes.Internal, "invalid stored booking status")
	}

	return &pb.CancelBookingResponse{Booking: &pb.Booking{
		Id:               booking.ID.String(),
		UserId:           booking.UserID.String(),
		EventId:          booking.EventID.String(),
		Status:           pb.BookingStatus(bookingStatus),
		ExpiresAt:        booking.ExpiresAt.Format(time.RFC3339Nano),
		UnitPriceMinor:   booking.UnitPriceMinor,
		TotalAmountMinor: booking.TotalAmountMinor,
		Currency:         booking.Currency,
		CreatedAt:        booking.CreatedAt.Format(time.RFC3339Nano),
		UpdatedAt:        booking.UpdatedAt.Format(time.RFC3339Nano),
		SeatNumbers:      booking.SeatNumbers,
	}}, nil
}

func (bm *BookingManager) ListEventSeats(ctx context.Context, req *pb.ListEventSeatsRequest) (*pb.ListEventSeatsResponse, error) {
	bm.logger.InfoContext(ctx, "ListEventSeats attempt", "event_id", req.GetEventId())

	eventID, err := uuid.Parse(req.GetEventId())
	if err != nil || eventID == uuid.Nil {
		return nil, status.Error(codes.InvalidArgument, "invalid event id")
	}

	after := req.GetAfterSeatNumber()
	pageSize := req.GetPageSize()

	if after < 0 || pageSize < 0 || pageSize > 200 {
		return nil, status.Error(codes.InvalidArgument, "invalid seat pagination")
	}
	if pageSize == 0 {
		pageSize = 100
	}

	seats, err := bm.repo.ListEventSeats(ctx, eventID, after, pageSize+1)
	switch {
	case errors.Is(err, repository.ErrEventNotFound):
		return nil, status.Error(codes.NotFound, "event not found")
	case errors.Is(err, repository.ErrInventoryNotReady):
		return nil, status.Error(codes.FailedPrecondition, "event inventory is not ready")
	case err != nil:
		bm.logger.ErrorContext(ctx, "Failed to list event seats", "event_id", eventID, "error", err)
		return nil, status.Error(codes.Internal, "failed to list event seats")
	}

	var nextAfter *int64
	if len(seats) > int(pageSize) {
		seats = seats[:pageSize]
		last := seats[len(seats)-1].Number
		nextAfter = &last
	}

	var pbSeats []*pb.EventSeat
	for _, seat := range seats {
		eventSeatStatus, ok := pb.EventSeatStatus_value["EVENT_SEAT_STATUS_"+seat.Status]
		if !ok {
			bm.logger.ErrorContext(ctx, "Unknown event seat status", "event_id", eventID, "status", seat.Status)
			return nil, status.Error(codes.Internal, "invalid stored event seat status")
		}
		pbSeats = append(pbSeats, &pb.EventSeat{
			SeatNumber: seat.Number,
			Status:     pb.EventSeatStatus(eventSeatStatus),
		})
	}

	return &pb.ListEventSeatsResponse{
		Seats:               pbSeats,
		NextAfterSeatNumber: nextAfter,
	}, nil
}

func (bm *BookingManager) AddEventSeats(ctx context.Context, req *pb.AddEventSeatsRequest) (*pb.AddEventSeatsResponse, error) {
	userID, ok := bookingctx.UserID(ctx)
	if !ok {
		return nil, status.Error(codes.Unauthenticated, "authentication required")
	}

	eventID, err := uuid.Parse(req.GetEventId())
	if err != nil || eventID == uuid.Nil {
		return nil, status.Error(codes.InvalidArgument, "invalid event id")
	}

	operationID, err := uuid.Parse(req.GetOperationId())
	if err != nil || operationID == uuid.Nil {
		return nil, status.Error(codes.InvalidArgument, "invalid operation id")
	}

	quantity := req.GetQuantity()
	if quantity <= 0 {
		return nil, status.Error(codes.InvalidArgument, "invalid seat quantity")
	}

	version, err := bm.repo.AddEventSeats(ctx, eventID, userID, operationID, quantity)
	switch {
	case errors.Is(err, repository.ErrEventNotFound):
		return nil, status.Error(codes.NotFound, "event not found")
	case errors.Is(err, repository.ErrEventPermissionDenied):
		return nil, status.Error(codes.PermissionDenied, "cannot manage this event")
	case errors.Is(err, repository.ErrInventoryNotReady):
		return nil, status.Error(codes.FailedPrecondition, "event inventory is not ready")
	case errors.Is(err, repository.ErrEventNotBookable):
		return nil, status.Error(codes.FailedPrecondition, "cannot add seats to a cancelled event")
	case errors.Is(err, repository.ErrSeatCapacityExceeded):
		return nil, status.Error(codes.FailedPrecondition, "event seat capacity exceeded")
	case errors.Is(err, repository.ErrIdempotencyConflict):
		return nil, status.Error(codes.AlreadyExists, "operation id already used with a different quantity")
	case err != nil:
		bm.logger.ErrorContext(ctx, "AddEventSeats failed", "event_id", eventID, "error", err)
		return nil, status.Error(codes.Internal, "failed to add event seats")
	}

	return &pb.AddEventSeatsResponse{InventoryVersion: version}, nil
}

func (bm *BookingManager) RunBookingExpiration(ctx context.Context) {
	const batchSize = 10

	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	for ctx.Err() == nil {
		candidates, err := bm.repo.GetExpiredBookings(ctx, batchSize)
		if err != nil && ctx.Err() == nil {
			bm.logger.ErrorContext(ctx, "Failed to list expired bookings", "error", err)
		}

		if err == nil {
			for _, candidate := range candidates {
				if ctx.Err() != nil {
					return
				}

				err := bm.repo.ExpireBooking(ctx, candidate.BookingID, candidate.EventID)
				if err != nil && ctx.Err() == nil {
					bm.logger.ErrorContext(ctx, "Failed to expire booking",
						"booking_id", candidate.BookingID,
						"event_id", candidate.EventID,
						"error", err,
					)
				}
			}
		}

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
