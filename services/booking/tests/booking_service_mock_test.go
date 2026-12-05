package tests

import (
	"context"
	"database/sql"
	"errors"
	"eventix/pkg/eventlimits"
	"eventix/proto/booking/pb"
	"eventix/services/booking/internal/bookingctx"
	"eventix/services/booking/internal/models"
	"eventix/services/booking/internal/repository"
	booking "eventix/services/booking/internal/service"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type MockRepository struct {
	MockCreateBooking      func(context.Context, models.Booking, string) (models.Booking, error)
	MockGetBooking         func(context.Context, uuid.UUID, uuid.UUID) (models.Booking, error)
	MockConfirmBooking     func(context.Context, uuid.UUID, uuid.UUID) (models.Booking, error)
	MockCancelBooking      func(context.Context, uuid.UUID, uuid.UUID) (models.Booking, error)
	MockListEventSeats     func(context.Context, uuid.UUID, int64, int32) ([]models.EventSeat, error)
	MockAddEventSeats      func(context.Context, uuid.UUID, uuid.UUID, uuid.UUID, int64) (int64, error)
	MockGetExpiredBookings func(context.Context, int) ([]models.ExpiredBookingCandidate, error)
	MockExpireBooking      func(context.Context, uuid.UUID, uuid.UUID) error
}

func (m *MockRepository) CreateBooking(ctx context.Context, b models.Booking, key string) (models.Booking, error) {
	return m.MockCreateBooking(ctx, b, key)
}

func (m *MockRepository) GetBooking(ctx context.Context, bookingID, userID uuid.UUID) (models.Booking, error) {
	return m.MockGetBooking(ctx, bookingID, userID)
}

func (m *MockRepository) ConfirmBooking(ctx context.Context, bookingID, userID uuid.UUID) (models.Booking, error) {
	return m.MockConfirmBooking(ctx, bookingID, userID)
}

func (m *MockRepository) CancelBooking(ctx context.Context, bookingID, userID uuid.UUID) (models.Booking, error) {
	return m.MockCancelBooking(ctx, bookingID, userID)
}

func (m *MockRepository) ListEventSeats(ctx context.Context, eventID uuid.UUID, after int64, limit int32) ([]models.EventSeat, error) {
	return m.MockListEventSeats(ctx, eventID, after, limit)
}

func (m *MockRepository) AddEventSeats(ctx context.Context, eventID, userID, operationID uuid.UUID, quantity int64) (int64, error) {
	return m.MockAddEventSeats(ctx, eventID, userID, operationID, quantity)
}

func (m *MockRepository) GetExpiredBookings(ctx context.Context, limit int) ([]models.ExpiredBookingCandidate, error) {
	return m.MockGetExpiredBookings(ctx, limit)
}

func (m *MockRepository) ExpireBooking(ctx context.Context, bookingID, eventID uuid.UUID) error {
	return m.MockExpireBooking(ctx, bookingID, eventID)
}

func TestBookingManager_CreateBooking(t *testing.T) {
	eventID, userID, bookingID := uuid.New(), uuid.New(), uuid.New()
	ctx := bookingctx.WithUserID(t.Context(), userID)
	now := time.Date(2030, 1, 1, 12, 0, 0, 123000000, time.UTC)

	t.Run("Success", func(t *testing.T) {
		repo := &MockRepository{
			MockCreateBooking: func(_ context.Context, b models.Booking, key string) (models.Booking, error) {
				assert.Equal(t, "request-1", key)
				assert.Equal(t, userID, b.UserID)
				assert.Equal(t, eventID, b.EventID)
				assert.Equal(t, []int64{2, 1 << 31}, b.SeatNumbers)
				b.ID, b.Status = bookingID, "HELD"
				b.UnitPriceMinor, b.TotalAmountMinor, b.Currency = 1500, 3000, "RUB"
				b.CreatedAt, b.UpdatedAt, b.ExpiresAt = now, now, now.Add(10*time.Minute)
				return b, nil
			},
		}
		manager := booking.NewBookingManager(repo, slog.New(slog.DiscardHandler))
		req := &pb.CreateBookingRequest{
			EventId: eventID.String(), IdempotencyKey: " request-1 ", SeatNumbers: []int64{1 << 31, 2},
		}
		resp, err := manager.CreateBooking(ctx, req)
		require.NoError(t, err)
		assert.Equal(t, &pb.Booking{
			Id: bookingID.String(), UserId: userID.String(), EventId: eventID.String(),
			Status: pb.BookingStatus_BOOKING_STATUS_HELD, SeatNumbers: []int64{2, 1 << 31},
			UnitPriceMinor: 1500, TotalAmountMinor: 3000, Currency: "RUB",
			CreatedAt: "2030-01-01T12:00:00.123Z", UpdatedAt: "2030-01-01T12:00:00.123Z",
			ExpiresAt: "2030-01-01T12:10:00.123Z",
		}, resp.GetBooking())
		assert.Equal(t, []int64{1 << 31, 2}, req.GetSeatNumbers())
	})

	for _, tc := range []struct {
		name        string
		eventID     string
		key         string
		seats       []int64
		wantMessage string
	}{
		{"InvalidEventID", "invalid", "key", []int64{1}, "invalid event id"},
		{"EmptyKey", eventID.String(), " ", []int64{1}, "invalid idempotency key length"},
		{"LongKey", eventID.String(), strings.Repeat("a", eventlimits.MaxIdempotencyKey+1), []int64{1}, "invalid idempotency key length"},
		{"EmptySeats", eventID.String(), "key", nil, "invalid number of seats"},
		{"TooManySeats", eventID.String(), "key", make([]int64, eventlimits.MaxSeatsPerBooking+1), "invalid number of seats"},
		{"NonPositiveSeat", eventID.String(), "key", []int64{0}, "invalid seat number"},
		{"DuplicateSeat", eventID.String(), "key", []int64{3, 1, 3}, "duplicate seat number"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			manager := booking.NewBookingManager(&MockRepository{}, slog.New(slog.DiscardHandler))
			resp, err := manager.CreateBooking(ctx, &pb.CreateBookingRequest{
				EventId: tc.eventID, IdempotencyKey: tc.key, SeatNumbers: tc.seats,
			})
			assert.Nil(t, resp)
			assert.Equal(t, codes.InvalidArgument, status.Code(err))
			assert.Equal(t, tc.wantMessage, status.Convert(err).Message())
		})
	}

	for _, tc := range []struct {
		name string
		err  error
		code codes.Code
	}{
		{"EventNotFound", repository.ErrEventNotFound, codes.NotFound},
		{"InventoryNotReady", repository.ErrInventoryNotReady, codes.FailedPrecondition},
		{"EventNotBookable", repository.ErrEventNotBookable, codes.FailedPrecondition},
		{"SeatsUnavailable", repository.ErrSeatsUnavailable, codes.Aborted},
		{"KeyConflict", repository.ErrIdempotencyConflict, codes.AlreadyExists},
		{"AmountOverflow", repository.ErrBookingAmountTooHigh, codes.FailedPrecondition},
		{"DatabaseError", errors.New("database unavailable"), codes.Internal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := &MockRepository{
				MockCreateBooking: func(context.Context, models.Booking, string) (models.Booking, error) {
					return models.Booking{}, tc.err
				},
			}
			manager := booking.NewBookingManager(repo, slog.New(slog.DiscardHandler))
			resp, err := manager.CreateBooking(ctx, &pb.CreateBookingRequest{
				EventId: eventID.String(), IdempotencyKey: "key", SeatNumbers: []int64{1},
			})
			assert.Nil(t, resp)
			assert.Equal(t, tc.code, status.Code(err))
		})
	}
}

func TestBookingManager_GetConfirmAndCancelBooking(t *testing.T) {
	userID, bookingID := uuid.New(), uuid.New()
	ctx := bookingctx.WithUserID(t.Context(), userID)
	for _, tc := range []struct {
		name       string
		method     string
		repoStatus string
		repoError  error
		wantStatus pb.BookingStatus
		wantCode   codes.Code
	}{
		{name: "GetSuccess", method: "GetBooking", repoStatus: "HELD", wantStatus: pb.BookingStatus_BOOKING_STATUS_HELD},
		{name: "GetNotFound", method: "GetBooking", repoError: sql.ErrNoRows, wantCode: codes.NotFound},
		{name: "StoredStatusIsInvalid", method: "GetBooking", repoStatus: "UNKNOWN", wantCode: codes.Internal},
		{name: "ConfirmSuccess", method: "ConfirmBooking", repoStatus: "CONFIRMED", wantStatus: pb.BookingStatus_BOOKING_STATUS_CONFIRMED},
		{name: "ConfirmExpired", method: "ConfirmBooking", repoError: repository.ErrBookingExpired, wantCode: codes.FailedPrecondition},
		{name: "ConfirmCancelled", method: "ConfirmBooking", repoError: repository.ErrBookingNotConfirmable, wantCode: codes.FailedPrecondition},
		{name: "CancelSuccess", method: "CancelBooking", repoStatus: "CANCELLED", wantStatus: pb.BookingStatus_BOOKING_STATUS_CANCELLED},
		{name: "CancelConfirmed", method: "CancelBooking", repoError: repository.ErrBookingNotCancellable, wantCode: codes.FailedPrecondition},
		{name: "CancelNotFound", method: "CancelBooking", repoError: sql.ErrNoRows, wantCode: codes.NotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mockOperation := func(_ context.Context, id, actorID uuid.UUID) (models.Booking, error) {
				assert.Equal(t, bookingID, id)
				assert.Equal(t, userID, actorID)
				return models.Booking{ID: id, UserID: actorID, Status: tc.repoStatus}, tc.repoError
			}
			repo := &MockRepository{}
			switch tc.method {
			case "GetBooking":
				repo.MockGetBooking = mockOperation
			case "ConfirmBooking":
				repo.MockConfirmBooking = mockOperation
			case "CancelBooking":
				repo.MockCancelBooking = mockOperation
			}
			manager := booking.NewBookingManager(repo, slog.New(slog.DiscardHandler))
			var resp interface{ GetBooking() *pb.Booking }
			var err error
			switch tc.method {
			case "GetBooking":
				resp, err = manager.GetBooking(ctx, &pb.GetBookingRequest{BookingId: bookingID.String()})
			case "ConfirmBooking":
				resp, err = manager.ConfirmBooking(ctx, &pb.ConfirmBookingRequest{BookingId: bookingID.String()})
			case "CancelBooking":
				resp, err = manager.CancelBooking(ctx, &pb.CancelBookingRequest{BookingId: bookingID.String()})
			}
			require.Equal(t, tc.wantCode, status.Code(err))
			if tc.wantCode == codes.OK {
				require.NotNil(t, resp.GetBooking())
				assert.Equal(t, bookingID.String(), resp.GetBooking().GetId())
				assert.Equal(t, tc.wantStatus, resp.GetBooking().GetStatus())
			} else {
				assert.Nil(t, resp.GetBooking())
			}
		})
	}
}

func TestBookingManager_ListEventSeats(t *testing.T) {
	eventID := uuid.New()
	for _, tc := range []struct {
		name      string
		seats     []models.EventSeat
		repoError error
		wantCode  codes.Code
		want      []pb.EventSeatStatus
	}{
		{name: "Success", seats: []models.EventSeat{{Number: 1, Status: "AVAILABLE"}, {Number: 2, Status: "HELD"}, {Number: 3, Status: "SOLD"}},
			want: []pb.EventSeatStatus{pb.EventSeatStatus_EVENT_SEAT_STATUS_AVAILABLE, pb.EventSeatStatus_EVENT_SEAT_STATUS_HELD, pb.EventSeatStatus_EVENT_SEAT_STATUS_SOLD}},
		{name: "EmptyInventory"},
		{name: "EventNotFound", repoError: repository.ErrEventNotFound, wantCode: codes.NotFound},
		{name: "InventoryNotReady", repoError: repository.ErrInventoryNotReady, wantCode: codes.FailedPrecondition},
		{name: "InvalidStoredStatus", seats: []models.EventSeat{{Number: 1, Status: "UNKNOWN"}}, wantCode: codes.Internal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := &MockRepository{
				MockListEventSeats: func(_ context.Context, id uuid.UUID, after int64, limit int32) ([]models.EventSeat, error) {
					assert.Equal(t, eventID, id)
					assert.Zero(t, after)
					assert.Equal(t, int32(101), limit)
					return tc.seats, tc.repoError
				},
			}
			manager := booking.NewBookingManager(repo, slog.New(slog.DiscardHandler))
			resp, err := manager.ListEventSeats(t.Context(), &pb.ListEventSeatsRequest{EventId: eventID.String()})
			require.Equal(t, tc.wantCode, status.Code(err))
			if tc.wantCode != codes.OK {
				assert.Nil(t, resp)
				return
			}
			require.NotNil(t, resp)
			assert.Nil(t, resp.NextAfterSeatNumber)
			require.Len(t, resp.GetSeats(), len(tc.want))
			for i, want := range tc.want {
				assert.Equal(t, tc.seats[i].Number, resp.GetSeats()[i].GetSeatNumber())
				assert.Equal(t, want, resp.GetSeats()[i].GetStatus())
			}
		})
	}
}

func TestBookingManager_ListEventSeatsPagination(t *testing.T) {
	eventID := uuid.New()
	for _, tc := range []struct {
		name     string
		after    int64
		size     int32
		wantCode codes.Code
	}{
		{name: "NextPage", after: 12, size: 2},
		{name: "NegativeCursor", after: -1, wantCode: codes.InvalidArgument},
		{name: "NegativePageSize", size: -1, wantCode: codes.InvalidArgument},
		{name: "PageTooLarge", size: 201, wantCode: codes.InvalidArgument},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := &MockRepository{}
			if tc.wantCode == codes.OK {
				repo.MockListEventSeats = func(_ context.Context, id uuid.UUID, after int64, limit int32) ([]models.EventSeat, error) {
					assert.Equal(t, eventID, id)
					assert.Equal(t, int64(12), after)
					assert.Equal(t, int32(3), limit)
					return []models.EventSeat{{Number: 14, Status: "AVAILABLE"}, {Number: 17, Status: "HELD"}, {Number: 21, Status: "SOLD"}}, nil
				}
			}
			manager := booking.NewBookingManager(repo, slog.New(slog.DiscardHandler))
			resp, err := manager.ListEventSeats(t.Context(), &pb.ListEventSeatsRequest{
				EventId: eventID.String(), AfterSeatNumber: tc.after, PageSize: tc.size,
			})
			require.Equal(t, tc.wantCode, status.Code(err))
			if tc.wantCode != codes.OK {
				assert.Nil(t, resp)
				return
			}
			require.Len(t, resp.GetSeats(), 2)
			assert.Equal(t, int64(14), resp.GetSeats()[0].GetSeatNumber())
			assert.Equal(t, int64(17), resp.GetSeats()[1].GetSeatNumber())
			require.NotNil(t, resp.NextAfterSeatNumber)
			assert.Equal(t, int64(17), resp.GetNextAfterSeatNumber())
		})
	}
}

func TestBookingManager_AddEventSeats(t *testing.T) {
	eventID, userID, operationID := uuid.New(), uuid.New(), uuid.New()
	ctx := bookingctx.WithUserID(t.Context(), userID)
	for _, tc := range []struct {
		name        string
		operationID string
		quantity    int64
		repoError   error
		wantCall    bool
		wantCode    codes.Code
	}{
		{name: "Success", operationID: operationID.String(), quantity: 3, wantCall: true},
		{name: "InvalidOperationID", operationID: "invalid", quantity: 3, wantCode: codes.InvalidArgument},
		{name: "ZeroQuantity", operationID: operationID.String(), wantCode: codes.InvalidArgument},
		{name: "PermissionDenied", operationID: operationID.String(), quantity: 3, repoError: repository.ErrEventPermissionDenied, wantCall: true, wantCode: codes.PermissionDenied},
		{name: "OperationConflict", operationID: operationID.String(), quantity: 3, repoError: repository.ErrIdempotencyConflict, wantCall: true, wantCode: codes.AlreadyExists},
		{name: "CapacityOverflow", operationID: operationID.String(), quantity: 3, repoError: repository.ErrSeatCapacityExceeded, wantCall: true, wantCode: codes.FailedPrecondition},
	} {
		t.Run(tc.name, func(t *testing.T) {
			called := false
			repo := &MockRepository{
				MockAddEventSeats: func(_ context.Context, event, actor, operation uuid.UUID, quantity int64) (int64, error) {
					called = true
					assert.Equal(t, eventID, event)
					assert.Equal(t, userID, actor)
					assert.Equal(t, operationID, operation)
					assert.Equal(t, tc.quantity, quantity)
					return 4, tc.repoError
				},
			}
			manager := booking.NewBookingManager(repo, slog.New(slog.DiscardHandler))
			resp, err := manager.AddEventSeats(ctx, &pb.AddEventSeatsRequest{
				EventId: eventID.String(), OperationId: tc.operationID, Quantity: tc.quantity,
			})
			assert.Equal(t, tc.wantCall, called)
			require.Equal(t, tc.wantCode, status.Code(err))
			if tc.wantCode == codes.OK {
				assert.Equal(t, int64(4), resp.GetInventoryVersion())
			} else {
				assert.Nil(t, resp)
			}
		})
	}
}

func TestBookingManager_RunBookingExpiration(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	first := models.ExpiredBookingCandidate{BookingID: uuid.New(), EventID: uuid.New()}
	second := models.ExpiredBookingCandidate{BookingID: uuid.New(), EventID: uuid.New()}
	var processed []models.ExpiredBookingCandidate
	repo := &MockRepository{
		MockGetExpiredBookings: func(_ context.Context, limit int) ([]models.ExpiredBookingCandidate, error) {
			assert.Positive(t, limit)
			return []models.ExpiredBookingCandidate{first, second}, nil
		},
		MockExpireBooking: func(_ context.Context, bookingID, eventID uuid.UUID) error {
			processed = append(processed, models.ExpiredBookingCandidate{BookingID: bookingID, EventID: eventID})
			if bookingID == first.BookingID {
				return errors.New("temporary database error")
			}
			cancel()
			return nil
		},
	}
	manager := booking.NewBookingManager(repo, slog.New(slog.DiscardHandler))
	manager.RunBookingExpiration(ctx)
	assert.Equal(t, []models.ExpiredBookingCandidate{first, second}, processed)
}
