package tests

import (
	"context"
	"database/sql"
	"eventix/pkg/eventlimits"
	"eventix/pkg/helpers"
	"eventix/proto/booking/pb"
	"eventix/services/booking/internal/interceptor"
	"eventix/services/booking/internal/models"
	"eventix/services/booking/internal/repository"
	booking "eventix/services/booking/internal/service"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

const bookingTestSecret = "booking-test-secret"

func bookingClient(t *testing.T, manager *booking.BookingManager) pb.BookingServiceClient {
	t.Helper()
	listener := bufconn.Listen(1024 * 1024)
	server := grpc.NewServer(grpc.UnaryInterceptor(interceptor.AuthInterceptor(bookingTestSecret, helpers.ActiveSessionFunc(func(context.Context, uuid.UUID, uuid.UUID) error { return nil }))))
	pb.RegisterBookingServiceServer(server, manager)
	t.Cleanup(server.Stop)
	go func() { _ = server.Serve(listener) }()

	conn, err := grpc.NewClient("passthrough:///booking-test",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return listener.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, conn.Close()) })
	return pb.NewBookingServiceClient(conn)
}

func bookingActor(t *testing.T, db *sql.DB, role string) (uuid.UUID, context.Context) {
	t.Helper()
	id := uuid.New()
	email := id.String() + "@example.test"
	codec := helpers.TestUserEmailCodec(t)
	_, err := db.ExecContext(t.Context(), `
		INSERT INTO users (id, email_ciphertext, email_lookup, password_hash, name, role)
		VALUES ($1, $2, $3, $4, 'Booking test', $5)
	`, id, codec.Seal(id, email), codec.Lookup(email), []byte("unused"), role)
	require.NoError(t, err)
	token := helpers.IssueTestTokens(t, id, role, bookingTestSecret, time.Minute, time.Hour).Access
	return id, metadata.AppendToOutgoingContext(t.Context(), "authorization", "Bearer "+token)
}

func bookingEvent(t *testing.T, db *sql.DB, organizerID uuid.UUID, eventStatus string) uuid.UUID {
	t.Helper()
	eventID := uuid.New()
	_, err := db.ExecContext(t.Context(), `
		INSERT INTO events (
			id, title, venue, event_date, total_seats, available_seats,
			price_minor, currency, organizer_id, status
		)
		VALUES ($1, $2, 'Hall', now() + interval '1 day', 0, 0, 1599, 'RUB', $3, $4)
	`, eventID, eventID.String(), organizerID, eventStatus)
	require.NoError(t, err)
	return eventID
}

func requireBookingSnapshot(t *testing.T, db *sql.DB, eventID uuid.UUID, version, available, held, sold int64) {
	t.Helper()
	var messageType, payloadEventID string
	var snapshots, gotVersion, totalSeats, gotAvailable, gotHeld, gotSold int64
	require.NoError(t, db.QueryRowContext(t.Context(), `
		SELECT message_type, payload->>'event_id', count(*) OVER (),
		       (payload->>'inventory_version')::bigint, (payload->>'total_seats')::bigint,
		       (payload->>'available_seats')::bigint, (payload->>'held_seats')::bigint,
		       (payload->>'sold_seats')::bigint
		FROM booking_outbox WHERE event_id = $1 AND published_at IS NULL
		ORDER BY (payload->>'inventory_version')::bigint DESC LIMIT 1
	`, eventID).Scan(&messageType, &payloadEventID, &snapshots, &gotVersion,
		&totalSeats, &gotAvailable, &gotHeld, &gotSold))
	assert.Equal(t, "EventInventoryChanged.v1", messageType)
	assert.Equal(t, eventID.String(), payloadEventID)
	assert.Equal(t, version, snapshots)
	assert.Equal(t, version, gotVersion)
	assert.Equal(t, available+held+sold, totalSeats)
	assert.Equal(t, []int64{available, held, sold}, []int64{gotAvailable, gotHeld, gotSold})
}

func TestGRPCServiceBooking(t *testing.T) {
	db := helpers.StartTestPostgres(t)
	repo := repository.NewPostgresStorage(db)
	manager := booking.NewBookingManager(repo, slog.New(slog.DiscardHandler))
	client := bookingClient(t, manager)

	t.Run("ConcurrentReservationsRespectUserSeatLimit", func(t *testing.T) {
		organizerID, _ := bookingActor(t, db, "organizer")
		_, buyer := bookingActor(t, db, "user")
		_, other := bookingActor(t, db, "user")
		eventID := bookingEvent(t, db, organizerID, "PUBLISHED")
		const limit = eventlimits.MaxSeatsPerUserPerEvent
		require.NoError(t, repo.InitializeEventInventory(t.Context(), uuid.New(), eventID, limit+1))

		seats := make([]int64, limit-1)
		for i := range seats {
			seats[i] = int64(i + 1)
		}
		held, err := client.CreateBooking(buyer, &pb.CreateBookingRequest{
			EventId: eventID.String(), IdempotencyKey: "initial", SeatNumbers: seats,
		})
		require.NoError(t, err)
		_, err = client.ConfirmBooking(buyer, &pb.ConfirmBookingRequest{BookingId: held.GetBooking().GetId()})
		require.NoError(t, err)

		ctx, cancel := context.WithTimeout(buyer, 10*time.Second)
		defer cancel()
		type result struct {
			seat int64
			code codes.Code
		}
		start := make(chan struct{})
		results := make(chan result, 2)
		for _, seat := range []int64{limit, limit + 1} {
			go func() {
				<-start
				_, err := client.CreateBooking(ctx, &pb.CreateBookingRequest{
					EventId: eventID.String(), IdempotencyKey: uuid.NewString(), SeatNumbers: []int64{seat},
				})
				results <- result{seat: seat, code: status.Code(err)}
			}()
		}
		close(start)
		first, second := <-results, <-results
		require.ElementsMatch(t, []codes.Code{codes.OK, codes.ResourceExhausted}, []codes.Code{first.code, second.code})
		rejected := first
		if second.code == codes.ResourceExhausted {
			rejected = second
		}
		requireBookingSnapshot(t, db, eventID, 4, 1, 1, limit-1)

		_, err = client.CreateBooking(other, &pb.CreateBookingRequest{
			EventId: eventID.String(), IdempotencyKey: "other-buyer", SeatNumbers: []int64{rejected.seat},
		})
		require.NoError(t, err)
	})

	t.Run("ConcurrentReservationAndOutbox", func(t *testing.T) {
		organizerID, _ := bookingActor(t, db, "organizer")
		_, buyer := bookingActor(t, db, "user")
		_, other := bookingActor(t, db, "user")
		eventID := bookingEvent(t, db, organizerID, "PUBLISHED")
		require.NoError(t, repo.InitializeEventInventory(t.Context(), uuid.New(), eventID, 2))
		req := &pb.CreateBookingRequest{EventId: eventID.String(), IdempotencyKey: "request-1", SeatNumbers: []int64{1}}

		type result struct {
			ctx  context.Context
			resp *pb.CreateBookingResponse
			err  error
		}
		start := make(chan struct{})
		results := make(chan result, 2)
		for _, actor := range []context.Context{buyer, other} {
			go func() {
				<-start
				resp, err := client.CreateBooking(actor, req)
				results <- result{actor, resp, err}
			}()
		}
		close(start)
		winner, loser := <-results, <-results
		if winner.err != nil {
			winner, loser = loser, winner
		}
		require.NoError(t, winner.err)
		require.Equal(t, codes.Aborted, status.Code(loser.err))
		assert.Equal(t, pb.BookingStatus_BOOKING_STATUS_HELD, winner.resp.GetBooking().GetStatus())
		assert.Equal(t, int64(1599), winner.resp.GetBooking().GetTotalAmountMinor())

		retry, err := client.CreateBooking(winner.ctx, req)
		require.NoError(t, err)
		assert.Equal(t, winner.resp.GetBooking().GetId(), retry.GetBooking().GetId())
		_, err = client.CreateBooking(winner.ctx, &pb.CreateBookingRequest{
			EventId: eventID.String(), IdempotencyKey: req.GetIdempotencyKey(), SeatNumbers: []int64{2},
		})
		require.Equal(t, codes.AlreadyExists, status.Code(err))
		_, err = client.CreateBooking(loser.ctx, &pb.CreateBookingRequest{
			EventId: eventID.String(), IdempotencyKey: "request-2", SeatNumbers: []int64{1, 2},
		})
		require.Equal(t, codes.Aborted, status.Code(err))

		seats, err := client.ListEventSeats(buyer, &pb.ListEventSeatsRequest{EventId: eventID.String()})
		require.NoError(t, err)
		require.Len(t, seats.GetSeats(), 2)
		assert.Equal(t, pb.EventSeatStatus_EVENT_SEAT_STATUS_AVAILABLE, seats.GetSeats()[1].GetStatus())
		var bookingCount int
		require.NoError(t, db.QueryRowContext(t.Context(),
			"SELECT count(*) FROM bookings WHERE event_id = $1", eventID,
		).Scan(&bookingCount))
		assert.Equal(t, 1, bookingCount)
		requireBookingSnapshot(t, db, eventID, 2, 1, 1, 0)
	})

	t.Run("GetConfirmAndCancelBooking", func(t *testing.T) {
		organizerID, _ := bookingActor(t, db, "organizer")
		buyerID, buyer := bookingActor(t, db, "user")
		_, other := bookingActor(t, db, "user")
		eventID := bookingEvent(t, db, organizerID, "PUBLISHED")
		require.NoError(t, repo.InitializeEventInventory(t.Context(), uuid.New(), eventID, 2))
		confirmedHold, err := client.CreateBooking(buyer, &pb.CreateBookingRequest{
			EventId: eventID.String(), IdempotencyKey: "confirm", SeatNumbers: []int64{1},
		})
		require.NoError(t, err)
		bookingID := confirmedHold.GetBooking().GetId()
		got, err := client.GetBooking(buyer, &pb.GetBookingRequest{BookingId: bookingID})
		require.NoError(t, err)
		assert.Equal(t, buyerID.String(), got.GetBooking().GetUserId())

		_, err = client.GetBooking(other, &pb.GetBookingRequest{BookingId: bookingID})
		require.Equal(t, codes.NotFound, status.Code(err))
		_, err = client.ConfirmBooking(other, &pb.ConfirmBookingRequest{BookingId: bookingID})
		require.Equal(t, codes.NotFound, status.Code(err))
		_, err = client.CancelBooking(other, &pb.CancelBookingRequest{BookingId: bookingID})
		require.Equal(t, codes.NotFound, status.Code(err))

		for i := 0; i < 2; i++ {
			confirmed, err := client.ConfirmBooking(buyer, &pb.ConfirmBookingRequest{BookingId: bookingID})
			require.NoError(t, err)
			assert.Equal(t, pb.BookingStatus_BOOKING_STATUS_CONFIRMED, confirmed.GetBooking().GetStatus())
		}
		_, err = client.CancelBooking(buyer, &pb.CancelBookingRequest{BookingId: bookingID})
		require.Equal(t, codes.FailedPrecondition, status.Code(err))
		requireBookingSnapshot(t, db, eventID, 3, 1, 0, 1)

		cancelledHold, err := client.CreateBooking(buyer, &pb.CreateBookingRequest{
			EventId: eventID.String(), IdempotencyKey: "cancel", SeatNumbers: []int64{2},
		})
		require.NoError(t, err)
		cancelledID := cancelledHold.GetBooking().GetId()
		for i := 0; i < 2; i++ {
			cancelled, err := client.CancelBooking(buyer, &pb.CancelBookingRequest{BookingId: cancelledID})
			require.NoError(t, err)
			assert.Equal(t, pb.BookingStatus_BOOKING_STATUS_CANCELLED, cancelled.GetBooking().GetStatus())
		}
		_, err = client.ConfirmBooking(buyer, &pb.ConfirmBookingRequest{BookingId: cancelledID})
		require.Equal(t, codes.FailedPrecondition, status.Code(err))
		requireBookingSnapshot(t, db, eventID, 5, 1, 0, 1)

		seats, err := client.ListEventSeats(buyer, &pb.ListEventSeatsRequest{EventId: eventID.String()})
		require.NoError(t, err)
		require.Len(t, seats.GetSeats(), 2)
		assert.Equal(t, pb.EventSeatStatus_EVENT_SEAT_STATUS_SOLD, seats.GetSeats()[0].GetStatus())
		assert.Equal(t, pb.EventSeatStatus_EVENT_SEAT_STATUS_AVAILABLE, seats.GetSeats()[1].GetStatus())
	})

	t.Run("ExpiredBookingReleasesSeat", func(t *testing.T) {
		organizerID, _ := bookingActor(t, db, "organizer")
		_, buyer := bookingActor(t, db, "user")
		_, other := bookingActor(t, db, "user")
		eventID := bookingEvent(t, db, organizerID, "PUBLISHED")
		require.NoError(t, repo.InitializeEventInventory(t.Context(), uuid.New(), eventID, 1))
		req := &pb.CreateBookingRequest{EventId: eventID.String(), IdempotencyKey: "hold", SeatNumbers: []int64{1}}
		held, err := client.CreateBooking(buyer, req)
		require.NoError(t, err)
		bookingID := uuid.MustParse(held.GetBooking().GetId())
		candidates, err := repo.GetExpiredBookings(t.Context(), 10)
		require.NoError(t, err)
		require.Empty(t, candidates)

		_, err = db.ExecContext(t.Context(), "UPDATE bookings SET expires_at = now() - interval '1 second' WHERE id = $1", bookingID)
		require.NoError(t, err)
		_, err = client.ConfirmBooking(buyer, &pb.ConfirmBookingRequest{BookingId: bookingID.String()})
		require.Equal(t, codes.FailedPrecondition, status.Code(err))
		candidates, err = repo.GetExpiredBookings(t.Context(), 10)
		require.NoError(t, err)
		require.Equal(t, []models.ExpiredBookingCandidate{{BookingID: bookingID, EventID: eventID}}, candidates)

		require.NoError(t, repo.ExpireBooking(t.Context(), bookingID, eventID))
		require.NoError(t, repo.ExpireBooking(t.Context(), bookingID, eventID))
		expired, err := client.GetBooking(buyer, &pb.GetBookingRequest{BookingId: bookingID.String()})
		require.NoError(t, err)
		assert.Equal(t, pb.BookingStatus_BOOKING_STATUS_EXPIRED, expired.GetBooking().GetStatus())
		requireBookingSnapshot(t, db, eventID, 3, 1, 0, 0)

		rebooked, err := client.CreateBooking(other, req)
		require.NoError(t, err)
		assert.NotEqual(t, bookingID.String(), rebooked.GetBooking().GetId())
	})

	t.Run("AddEventSeats", func(t *testing.T) {
		organizerID, organizer := bookingActor(t, db, "organizer")
		_, otherOrganizer := bookingActor(t, db, "organizer")
		_, admin := bookingActor(t, db, "admin")
		eventID := bookingEvent(t, db, organizerID, "PUBLISHED")
		require.NoError(t, repo.InitializeEventInventory(t.Context(), uuid.New(), eventID, 1))
		operationID := uuid.NewString()
		req := &pb.AddEventSeatsRequest{EventId: eventID.String(), OperationId: operationID, Quantity: 2}

		_, err := client.AddEventSeats(otherOrganizer, req)
		require.Equal(t, codes.PermissionDenied, status.Code(err))
		added, err := client.AddEventSeats(organizer, req)
		require.NoError(t, err)
		assert.Equal(t, int64(2), added.GetInventoryVersion())

		addedByAdmin, err := client.AddEventSeats(admin, &pb.AddEventSeatsRequest{
			EventId: eventID.String(), OperationId: uuid.NewString(), Quantity: 1,
		})
		require.NoError(t, err)
		assert.Equal(t, int64(3), addedByAdmin.GetInventoryVersion())
		retry, err := client.AddEventSeats(organizer, req)
		require.NoError(t, err)
		assert.Equal(t, added.GetInventoryVersion(), retry.GetInventoryVersion())
		_, err = client.AddEventSeats(organizer, &pb.AddEventSeatsRequest{
			EventId: eventID.String(), OperationId: operationID, Quantity: 3,
		})
		require.Equal(t, codes.AlreadyExists, status.Code(err))

		seats, err := client.ListEventSeats(organizer, &pb.ListEventSeatsRequest{EventId: eventID.String()})
		require.NoError(t, err)
		require.Len(t, seats.GetSeats(), 4)
		for i, seat := range seats.GetSeats() {
			assert.Equal(t, int64(i+1), seat.GetSeatNumber())
			assert.Equal(t, pb.EventSeatStatus_EVENT_SEAT_STATUS_AVAILABLE, seat.GetStatus())
		}
		requireBookingSnapshot(t, db, eventID, 3, 4, 0, 0)
	})

	t.Run("ConcurrentSeatAdditionsRespectCapacity", func(t *testing.T) {
		organizerID, organizer := bookingActor(t, db, "organizer")
		eventID := bookingEvent(t, db, organizerID, "PUBLISHED")
		require.NoError(t, repo.InitializeEventInventory(t.Context(), uuid.New(), eventID, eventlimits.MaxSeatsPerEvent-1))

		start := make(chan struct{})
		results := make(chan codes.Code, 2)
		for i := 0; i < 2; i++ {
			go func() {
				<-start
				_, err := client.AddEventSeats(organizer, &pb.AddEventSeatsRequest{
					EventId: eventID.String(), OperationId: uuid.NewString(), Quantity: 1,
				})
				results <- status.Code(err)
			}()
		}
		close(start)
		assert.ElementsMatch(t, []codes.Code{codes.OK, codes.FailedPrecondition}, []codes.Code{<-results, <-results})
		requireBookingSnapshot(t, db, eventID, 2, eventlimits.MaxSeatsPerEvent, 0, 0)
	})

	t.Run("InitializeEventInventoryIsIdempotent", func(t *testing.T) {
		organizerID, _ := bookingActor(t, db, "organizer")
		_, buyer := bookingActor(t, db, "user")
		eventID := bookingEvent(t, db, organizerID, "DRAFT")
		list := &pb.ListEventSeatsRequest{EventId: eventID.String()}
		_, err := client.ListEventSeats(buyer, list)
		require.Equal(t, codes.NotFound, status.Code(err))

		firstID, secondID := uuid.New(), uuid.New()
		require.NoError(t, repo.InitializeEventInventory(t.Context(), firstID, eventID, 2))
		require.NoError(t, repo.InitializeEventInventory(t.Context(), firstID, eventID, 5))
		require.NoError(t, repo.InitializeEventInventory(t.Context(), secondID, eventID, 5))
		_, err = client.ListEventSeats(buyer, list)
		require.Equal(t, codes.NotFound, status.Code(err))
		requireBookingSnapshot(t, db, eventID, 1, 2, 0, 0)

		var processed int
		require.NoError(t, db.QueryRowContext(t.Context(),
			"SELECT count(*) FROM booking_inbox WHERE message_id IN ($1, $2)", firstID, secondID,
		).Scan(&processed))
		assert.Equal(t, 2, processed)

		_, err = client.CreateBooking(buyer, &pb.CreateBookingRequest{
			EventId: eventID.String(), IdempotencyKey: "draft-booking", SeatNumbers: []int64{1},
		})
		require.Equal(t, codes.FailedPrecondition, status.Code(err))
		assert.Equal(t, "event is not bookable", status.Convert(err).Message())

		_, err = db.ExecContext(t.Context(), "UPDATE events SET status = 'PUBLISHED' WHERE id = $1", eventID)
		require.NoError(t, err)
		seats, err := client.ListEventSeats(buyer, list)
		require.NoError(t, err)
		require.Len(t, seats.GetSeats(), 2)
	})

	t.Run("CancelledEventReleasesHoldAndPreservesConfirmation", func(t *testing.T) {
		organizerID, _ := bookingActor(t, db, "organizer")
		_, buyer := bookingActor(t, db, "user")
		eventID := bookingEvent(t, db, organizerID, "PUBLISHED")
		_, err := client.ListEventSeats(buyer, &pb.ListEventSeatsRequest{EventId: eventID.String()})
		require.Equal(t, codes.FailedPrecondition, status.Code(err))
		require.NoError(t, repo.InitializeEventInventory(t.Context(), uuid.New(), eventID, 2))

		reserve := func(key string, seat int64) string {
			t.Helper()
			held, err := client.CreateBooking(buyer, &pb.CreateBookingRequest{
				EventId: eventID.String(), IdempotencyKey: key, SeatNumbers: []int64{seat},
			})
			require.NoError(t, err)
			return held.GetBooking().GetId()
		}
		confirmedID := reserve("confirm-before-cancel", 1)
		_, err = client.ConfirmBooking(buyer, &pb.ConfirmBookingRequest{BookingId: confirmedID})
		require.NoError(t, err)
		heldID := reserve("release-on-event-cancel", 2)

		_, err = db.ExecContext(t.Context(), "UPDATE events SET status = 'CANCELLED' WHERE id = $1", eventID)
		require.NoError(t, err)
		_, err = client.ConfirmBooking(buyer, &pb.ConfirmBookingRequest{BookingId: heldID})
		require.Equal(t, codes.FailedPrecondition, status.Code(err))
		_, err = client.ListEventSeats(buyer, &pb.ListEventSeatsRequest{EventId: eventID.String()})
		require.Equal(t, codes.NotFound, status.Code(err))

		candidate := models.ExpiredBookingCandidate{BookingID: uuid.MustParse(heldID), EventID: eventID}
		candidates, err := repo.GetExpiredBookings(t.Context(), 10)
		require.NoError(t, err)
		require.Contains(t, candidates, candidate)
		require.NoError(t, repo.ExpireBooking(t.Context(), candidate.BookingID, eventID))
		require.NoError(t, repo.ExpireBooking(t.Context(), candidate.BookingID, eventID))
		cancelled, err := client.GetBooking(buyer, &pb.GetBookingRequest{BookingId: heldID})
		require.NoError(t, err)
		assert.Equal(t, pb.BookingStatus_BOOKING_STATUS_CANCELLED, cancelled.GetBooking().GetStatus())
		confirmed, err := client.GetBooking(buyer, &pb.GetBookingRequest{BookingId: confirmedID})
		require.NoError(t, err)
		assert.Equal(t, pb.BookingStatus_BOOKING_STATUS_CONFIRMED, confirmed.GetBooking().GetStatus())
		requireBookingSnapshot(t, db, eventID, 5, 1, 0, 1)
	})
}
