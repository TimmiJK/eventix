package repository

import (
	"context"
	"database/sql"
	"errors"
	"eventix/pkg/eventlimits"
	"eventix/services/booking/internal/models"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/google/uuid"
	"github.com/lib/pq"
)

type Repository interface {
	CreateBooking(ctx context.Context, booking models.Booking, idempotencyKey string) (models.Booking, error)
	GetBooking(ctx context.Context, bookingID, userID uuid.UUID) (models.Booking, error)
	ConfirmBooking(ctx context.Context, bookingID, userID uuid.UUID) (models.Booking, error)
	CancelBooking(ctx context.Context, bookingID, userID uuid.UUID) (models.Booking, error)
	ListEventSeats(ctx context.Context, eventID uuid.UUID, after int64, limit int32) ([]models.EventSeat, error)
	AddEventSeats(ctx context.Context, eventID, userID, operationID uuid.UUID, quantity int64) (int64, error)
	GetExpiredBookings(ctx context.Context, limit int) ([]models.ExpiredBookingCandidate, error)
	ExpireBooking(ctx context.Context, bookingID, eventID uuid.UUID) error
}

type bookingQuerier interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

type PostgresStorage struct {
	db *sql.DB
}

func NewPostgresStorage(db *sql.DB) *PostgresStorage {
	return &PostgresStorage{db: db}
}

var (
	ErrEventNotFound         = errors.New("event not found")
	ErrInventoryNotReady     = errors.New("event inventory is not ready")
	ErrEventNotBookable      = errors.New("event is not bookable")
	ErrSeatsUnavailable      = errors.New("one or more seats are unavailable")
	ErrIdempotencyConflict   = errors.New("idempotency key already used for a different request")
	ErrBookingAmountTooHigh  = errors.New("booking amount is too high")
	ErrBookingExpired        = errors.New("booking hold has expired")
	ErrBookingNotConfirmable = errors.New("booking cannot be confirmed")
	ErrBookingNotCancellable = errors.New("booking cannot be cancelled")
	ErrEventPermissionDenied = errors.New("cannot manage this event")
	ErrSeatCapacityExceeded  = errors.New("event seat capacity exceeded")
	ErrUserSeatLimit         = errors.New("seat limit per user for this event exceeded")
)

func (ps *PostgresStorage) CreateBooking(ctx context.Context, booking models.Booking, idempotencyKey string) (models.Booking, error) {
	tx, err := ps.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return models.Booking{}, fmt.Errorf("begin booking transaction: %w", err)
	}
	defer func() {
		_ = tx.Rollback()
	}()

	existing, err := findMatchingBooking(ctx, tx, booking, idempotencyKey)
	if !errors.Is(err, sql.ErrNoRows) {
		return existing, err
	}

	var unitPriceMinor int64
	var currency, eventStatus string
	var eventDate time.Time
	err = tx.QueryRowContext(ctx,
		`
		SELECT price_minor, currency, event_date, status
		FROM events
		WHERE id = $1
		FOR SHARE
		`,
		booking.EventID,
	).Scan(
		&unitPriceMinor,
		&currency,
		&eventDate,
		&eventStatus,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return models.Booking{}, ErrEventNotFound
	}
	if err != nil {
		return models.Booking{}, fmt.Errorf("lock event for booking: %w", err)
	}

	var inventoryVersion int64
	err = tx.QueryRowContext(ctx,
		`
        SELECT inventory_version
        FROM event_inventory
        WHERE event_id = $1
        FOR UPDATE
		`,
		booking.EventID,
	).Scan(&inventoryVersion)
	if errors.Is(err, sql.ErrNoRows) {
		var exists bool
		lookupErr := tx.QueryRowContext(ctx, `
            SELECT EXISTS (SELECT 1 FROM events WHERE id = $1)
        `, booking.EventID).Scan(&exists)
		if lookupErr != nil {
			return models.Booking{}, fmt.Errorf("check event existence: %w", lookupErr)
		}
		if !exists {
			return models.Booking{}, ErrEventNotFound
		}
		return models.Booking{}, ErrInventoryNotReady
	}
	if err != nil {
		return models.Booking{}, fmt.Errorf("lock event inventory: %w", err)
	}

	existing, err = findMatchingBooking(ctx, tx, booking, idempotencyKey)
	if !errors.Is(err, sql.ErrNoRows) {
		return existing, err
	}

	var now time.Time
	if err := tx.QueryRowContext(ctx, `SELECT clock_timestamp()`).Scan(&now); err != nil {
		return models.Booking{}, fmt.Errorf("read booking clock: %w", err)
	}
	if eventStatus != "PUBLISHED" || !eventDate.After(now) {
		return models.Booking{}, ErrEventNotBookable
	}

	var occupied int64
	if err := tx.QueryRowContext(ctx,
		`
		SELECT COUNT(*)
		FROM bookings AS b
		JOIN booking_seats AS bs ON bs.booking_id = b.id
		WHERE b.user_id = $1
		AND b.event_id = $2
		AND (
			b.status = 'CONFIRMED'
			OR (b.status = 'HELD' AND b.expires_at > $3)
		)
		`,
		booking.UserID,
		booking.EventID,
		now,
	).Scan(&occupied); err != nil {
		return models.Booking{}, fmt.Errorf("count seats reserved by user: %w", err)
	}

	if occupied+int64(len(booking.SeatNumbers)) > eventlimits.MaxSeatsPerUserPerEvent {
		return models.Booking{}, ErrUserSeatLimit
	}

	quantity := int64(len(booking.SeatNumbers))
	if quantity > math.MaxInt64/unitPriceMinor {
		return models.Booking{}, ErrBookingAmountTooHigh
	}

	expiresAt := now.Add(10 * time.Minute)
	if eventDate.Before(expiresAt) {
		expiresAt = eventDate
	}

	var bookingID uuid.UUID
	err = tx.QueryRowContext(ctx,
		`
        INSERT INTO bookings (
            user_id, event_id, status, expires_at, unit_price_minor,
            total_amount_minor, currency, idempotency_key
        )
        VALUES ($1, $2, 'HELD', $3, $4, $5, $6, $7)
        ON CONFLICT (user_id, idempotency_key) DO NOTHING
        RETURNING id
    	`,
		booking.UserID,
		booking.EventID,
		expiresAt,
		unitPriceMinor,
		unitPriceMinor*quantity,
		currency,
		idempotencyKey,
	).Scan(&bookingID)

	if errors.Is(err, sql.ErrNoRows) {
		return findMatchingBooking(ctx, tx, booking, idempotencyKey)
	}
	if err != nil {
		return models.Booking{}, fmt.Errorf("insert booking: %w", err)
	}

	seatNumbers := pq.Array(booking.SeatNumbers)
	result, err := tx.ExecContext(ctx,
		`
        UPDATE event_seats
        SET seat_status = 'HELD', current_booking_id = $2
        WHERE event_id = $1
          AND seat_number = ANY($3::bigint[])
          AND seat_status = 'AVAILABLE'
		`,
		booking.EventID,
		bookingID,
		seatNumbers,
	)
	if err != nil {
		return models.Booking{}, fmt.Errorf("hold booking seats: %w", err)
	}

	affected, err := result.RowsAffected()
	if err != nil {
		return models.Booking{}, fmt.Errorf("count held seats: %w", err)
	}
	if affected != quantity {
		return models.Booking{}, ErrSeatsUnavailable
	}

	_, err = tx.ExecContext(ctx,
		`
        INSERT INTO booking_seats (booking_id, event_id, seat_number)
        SELECT $1::uuid, $2::uuid, seat_number
        FROM unnest($3::bigint[]) AS seats(seat_number)
    	`,
		bookingID,
		booking.EventID,
		seatNumbers,
	)
	if err != nil {
		return models.Booking{}, fmt.Errorf("insert booking seats: %w", err)
	}

	err = tx.QueryRowContext(ctx,
		`
        UPDATE event_inventory
        SET inventory_version = inventory_version + 1
        WHERE event_id = $1
        RETURNING inventory_version
		`,
		booking.EventID,
	).Scan(&inventoryVersion)
	if err != nil {
		return models.Booking{}, fmt.Errorf("advance inventory version: %w", err)
	}

	_, err = tx.ExecContext(ctx,
		`
        INSERT INTO booking_outbox (event_id, message_type, payload)
        SELECT $1::uuid, 'EventInventoryChanged.v1', jsonb_build_object(
            'event_id', $1::uuid,
            'inventory_version', $2::bigint,
            'total_seats', COUNT(*),
            'available_seats', COUNT(*) FILTER (WHERE seat_status = 'AVAILABLE'),
            'held_seats', COUNT(*) FILTER (WHERE seat_status = 'HELD'),
            'sold_seats', COUNT(*) FILTER (WHERE seat_status = 'SOLD')
        )
        FROM event_seats
        WHERE event_id = $1
		`,
		booking.EventID,
		inventoryVersion,
	)
	if err != nil {
		return models.Booking{}, fmt.Errorf("write inventory outbox message: %w", err)
	}

	created, err := findMatchingBooking(ctx, tx, booking, idempotencyKey)
	if err != nil {
		return models.Booking{}, fmt.Errorf("read created booking: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return models.Booking{}, fmt.Errorf("commit booking: %w", err)
	}

	return created, nil
}

func findMatchingBooking(ctx context.Context, tx *sql.Tx, requested models.Booking, idempotencyKey string) (models.Booking, error) {
	var stored models.Booking

	err := tx.QueryRowContext(ctx,
		`
        SELECT b.id, b.user_id, b.event_id, b.status, b.expires_at,
               b.unit_price_minor, b.total_amount_minor, b.currency,
               b.created_at, b.updated_at,
               ARRAY(
                   SELECT bs.seat_number::bigint
                   FROM booking_seats AS bs
                   WHERE bs.booking_id = b.id
                   ORDER BY bs.seat_number
               )
        FROM bookings AS b
        WHERE b.user_id = $1 AND b.idempotency_key = $2
		`,
		requested.UserID,
		idempotencyKey,
	).Scan(
		&stored.ID,
		&stored.UserID,
		&stored.EventID,
		&stored.Status,
		&stored.ExpiresAt,
		&stored.UnitPriceMinor,
		&stored.TotalAmountMinor,
		&stored.Currency,
		&stored.CreatedAt,
		&stored.UpdatedAt,
		pq.Array(&stored.SeatNumbers),
	)
	if errors.Is(err, sql.ErrNoRows) {
		return models.Booking{}, sql.ErrNoRows
	}
	if err != nil {
		return models.Booking{}, fmt.Errorf("read booking by idempotency key: %w", err)
	}

	if stored.EventID != requested.EventID || !slices.Equal(stored.SeatNumbers, requested.SeatNumbers) {
		return models.Booking{}, ErrIdempotencyConflict
	}

	return stored, nil
}

func (ps *PostgresStorage) GetBooking(ctx context.Context, bookingID, userID uuid.UUID) (models.Booking, error) {
	return readBooking(ctx, ps.db, bookingID, userID)
}

func readBooking(ctx context.Context, q bookingQuerier, bookingID, userID uuid.UUID) (models.Booking, error) {
	var booking models.Booking

	err := q.QueryRowContext(ctx,
		`
		SELECT b.id, b.user_id, b.event_id, b.status, b.expires_at,
		       b.unit_price_minor, b.total_amount_minor, b.currency,
		       b.created_at, b.updated_at,
		       ARRAY(
		           SELECT bs.seat_number::bigint
		           FROM booking_seats AS bs
		           WHERE bs.booking_id = b.id
		           ORDER BY bs.seat_number
		       )
		FROM bookings AS b
		WHERE b.id = $1 AND b.user_id = $2
		`,
		bookingID,
		userID,
	).Scan(
		&booking.ID,
		&booking.UserID,
		&booking.EventID,
		&booking.Status,
		&booking.ExpiresAt,
		&booking.UnitPriceMinor,
		&booking.TotalAmountMinor,
		&booking.Currency,
		&booking.CreatedAt,
		&booking.UpdatedAt,
		pq.Array(&booking.SeatNumbers),
	)
	if err != nil {
		return models.Booking{}, fmt.Errorf("read booking: %w", err)
	}
	return booking, nil
}

func (ps *PostgresStorage) ConfirmBooking(ctx context.Context, bookingID, userID uuid.UUID) (models.Booking, error) {
	tx, err := ps.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return models.Booking{}, fmt.Errorf("begin confirm booking: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var eventID uuid.UUID
	err = tx.QueryRowContext(ctx,
		`
		SELECT event_id FROM bookings
		WHERE id = $1 AND user_id = $2
		`,
		bookingID,
		userID,
	).Scan(&eventID)
	if err != nil {
		return models.Booking{}, fmt.Errorf("find booking event: %w", err)
	}

	var eventDate time.Time
	var eventStatus string
	err = tx.QueryRowContext(ctx,
		`
		SELECT event_date, status
		FROM events
		WHERE id = $1
		FOR SHARE
		`,
		eventID,
	).Scan(&eventDate, &eventStatus)
	if err != nil {
		return models.Booking{}, fmt.Errorf("lock event for confirmation: %w", err)
	}

	var lockedEventID uuid.UUID
	err = tx.QueryRowContext(ctx,
		`
		SELECT event_id FROM event_inventory
		WHERE event_id = $1
		FOR UPDATE
		`,
		eventID,
	).Scan(&lockedEventID)
	if errors.Is(err, sql.ErrNoRows) {
		return models.Booking{}, ErrInventoryNotReady
	}
	if err != nil {
		return models.Booking{}, fmt.Errorf("lock event inventory: %w", err)
	}

	booking, err := readBooking(ctx, tx, bookingID, userID)
	if err != nil {
		return models.Booking{}, err
	}

	switch booking.Status {
	case "CONFIRMED":
		return booking, nil
	case "HELD":
		if eventStatus != "PUBLISHED" {
			return models.Booking{}, ErrBookingNotConfirmable
		}

		err = tx.QueryRowContext(ctx,
			`
			UPDATE bookings
			SET status = 'CONFIRMED', updated_at = clock_timestamp()
			WHERE id = $1
			AND user_id = $2
			AND status = 'HELD'
			AND LEAST(expires_at, $3::timestamptz) > clock_timestamp()
			RETURNING updated_at
			`,
			bookingID,
			userID,
			eventDate,
		).Scan(&booking.UpdatedAt)
		if errors.Is(err, sql.ErrNoRows) {
			return models.Booking{}, ErrBookingExpired
		}
		if err != nil {
			return models.Booking{}, fmt.Errorf("confirm booking: %w", err)
		}

		result, err := tx.ExecContext(ctx,
			`
			UPDATE event_seats AS es
			SET seat_status = 'SOLD'
			FROM booking_seats AS bs
			WHERE bs.booking_id = $1
			AND bs.event_id = $2
			AND es.event_id = bs.event_id
			AND es.seat_number = bs.seat_number
			AND es.current_booking_id = bs.booking_id
			AND es.seat_status = 'HELD'
		  	`,
			bookingID,
			eventID,
		)
		if err != nil {
			return models.Booking{}, fmt.Errorf("mark booking seats sold: %w", err)
		}

		affected, err := result.RowsAffected()
		if err != nil {
			return models.Booking{}, fmt.Errorf("count sold seats: %w", err)
		}
		if affected == 0 || affected != int64(len(booking.SeatNumbers)) {
			return models.Booking{}, fmt.Errorf("held seats do not match booking %s", bookingID)
		}

		if err := writeInventorySnapshot(ctx, tx, eventID); err != nil {
			return models.Booking{}, err
		}
		if err := tx.Commit(); err != nil {
			return models.Booking{}, fmt.Errorf("commit booking confirmation: %w", err)
		}

		booking.Status = "CONFIRMED"
		return booking, nil
	case "EXPIRED":
		return models.Booking{}, ErrBookingExpired
	default:
		return models.Booking{}, ErrBookingNotConfirmable
	}
}

func writeInventorySnapshot(ctx context.Context, tx *sql.Tx, eventID uuid.UUID) error {
	var version int64

	err := tx.QueryRowContext(ctx,
		`
		UPDATE event_inventory
		SET inventory_version = inventory_version + 1
		WHERE event_id = $1
		RETURNING inventory_version
		`,
		eventID,
	).Scan(&version)
	if err != nil {
		return fmt.Errorf("advance inventory version: %w", err)
	}

	_, err = tx.ExecContext(ctx,
		`
		INSERT INTO booking_outbox (event_id, message_type, payload)
		SELECT $1::uuid, 'EventInventoryChanged.v1', jsonb_build_object(
			'event_id', $1::uuid,
			'inventory_version', $2::bigint,
			'total_seats', COUNT(*),
			'available_seats', COUNT(*) FILTER (WHERE seat_status = 'AVAILABLE'),
			'held_seats', COUNT(*) FILTER (WHERE seat_status = 'HELD'),
			'sold_seats', COUNT(*) FILTER (WHERE seat_status = 'SOLD')
		)
		FROM event_seats
		WHERE event_id = $1
		`,
		eventID,
		version,
	)
	if err != nil {
		return fmt.Errorf("write inventory outbox message: %w", err)
	}
	return nil
}

func (ps *PostgresStorage) CancelBooking(ctx context.Context, bookingID, userID uuid.UUID) (models.Booking, error) {
	tx, err := ps.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return models.Booking{}, fmt.Errorf("begin cancel booking: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var eventID uuid.UUID
	err = tx.QueryRowContext(ctx,
		`
		SELECT event_id FROM bookings
		WHERE id = $1 AND user_id = $2
		`,
		bookingID,
		userID,
	).Scan(&eventID)
	if err != nil {
		return models.Booking{}, fmt.Errorf("find booking event: %w", err)
	}

	var lockedEventID uuid.UUID
	err = tx.QueryRowContext(ctx,
		`
		SELECT event_id FROM event_inventory
		WHERE event_id = $1
		FOR UPDATE
		`,
		eventID,
	).Scan(&lockedEventID)
	if errors.Is(err, sql.ErrNoRows) {
		return models.Booking{}, ErrInventoryNotReady
	}
	if err != nil {
		return models.Booking{}, fmt.Errorf("lock event inventory: %w", err)
	}

	booking, err := readBooking(ctx, tx, bookingID, userID)
	if err != nil {
		return models.Booking{}, err
	}

	switch booking.Status {
	case "CANCELLED":
		return booking, nil
	case "HELD":
		err = tx.QueryRowContext(ctx,
			`
			UPDATE bookings
			SET status = 'CANCELLED', updated_at = clock_timestamp()
			WHERE id = $1 AND user_id = $2
			AND status = 'HELD'
			AND expires_at > clock_timestamp()
			RETURNING updated_at
			`,
			bookingID,
			userID,
		).Scan(&booking.UpdatedAt)
		if errors.Is(err, sql.ErrNoRows) {
			return models.Booking{}, ErrBookingExpired
		}
		if err != nil {
			return models.Booking{}, fmt.Errorf("cancel booking: %w", err)
		}

		result, err := tx.ExecContext(ctx,
			`
			UPDATE event_seats AS es
			SET seat_status = 'AVAILABLE', current_booking_id = NULL
			FROM booking_seats AS bs
			WHERE bs.booking_id = $1
			AND bs.event_id = $2
			AND es.event_id = bs.event_id
			AND es.seat_number = bs.seat_number
			AND es.current_booking_id = bs.booking_id
			AND es.seat_status = 'HELD'
		  	`,
			bookingID,
			eventID,
		)
		if err != nil {
			return models.Booking{}, fmt.Errorf("release booking seats: %w", err)
		}

		affected, err := result.RowsAffected()
		if err != nil {
			return models.Booking{}, fmt.Errorf("count sold seats: %w", err)
		}
		if affected == 0 || affected != int64(len(booking.SeatNumbers)) {
			return models.Booking{}, fmt.Errorf("held seats do not match booking %s", bookingID)
		}

		if err := writeInventorySnapshot(ctx, tx, eventID); err != nil {
			return models.Booking{}, err
		}
		if err := tx.Commit(); err != nil {
			return models.Booking{}, fmt.Errorf("commit booking confirmation: %w", err)
		}

		booking.Status = "CANCELLED"
		return booking, nil
	case "EXPIRED":
		return models.Booking{}, ErrBookingExpired
	default:
		return models.Booking{}, ErrBookingNotCancellable
	}
}

func (ps *PostgresStorage) ListEventSeats(ctx context.Context, eventID uuid.UUID, after int64, limit int32) ([]models.EventSeat, error) {
	rows, err := ps.db.QueryContext(ctx,
		`
        SELECT i.event_id IS NOT NULL, page.seat_number, page.seat_status
        FROM events AS e
        LEFT JOIN event_inventory AS i ON i.event_id = e.id
        LEFT JOIN LATERAL (
            SELECT es.seat_number, es.seat_status
            FROM event_seats AS es
            WHERE es.event_id = i.event_id AND es.seat_number > $2
            ORDER BY es.seat_number
            LIMIT $3
        ) AS page ON true
        WHERE e.id = $1 AND e.status = 'PUBLISHED'
        ORDER BY page.seat_number
		`,
		eventID,
		after,
		limit,
	)
	if err != nil {
		return nil, fmt.Errorf("query event seats: %w", err)
	}
	defer func() { _ = rows.Close() }()

	seats := make([]models.EventSeat, 0)
	found := false
	for rows.Next() {
		found = true

		var inventoryReady bool
		var number sql.NullInt64
		var seatStatus sql.NullString

		if err := rows.Scan(&inventoryReady, &number, &seatStatus); err != nil {
			return nil, fmt.Errorf("scan event seat: %w", err)
		}
		if !inventoryReady {
			return nil, ErrInventoryNotReady
		}
		if number.Valid {
			seats = append(seats, models.EventSeat{
				Number: number.Int64,
				Status: seatStatus.String,
			})
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate event seats: %w", err)
	}
	if !found {
		return nil, ErrEventNotFound
	}

	return seats, nil
}

func (ps *PostgresStorage) AddEventSeats(ctx context.Context, eventID, userID, operationID uuid.UUID, quantity int64) (int64, error) {
	tx, err := ps.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return 0, fmt.Errorf("begin add seats: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var eventStatus string
	var canManage bool
	err = tx.QueryRowContext(ctx,
		`
		SELECT e.status,
		       COALESCE(u.role = 'admin' OR 
			   (u.role = 'organizer' AND e.organizer_id = u.id), false)
		FROM events AS e
		LEFT JOIN users AS u ON u.id = $2
		WHERE e.id = $1
		FOR SHARE OF e
		`,
		eventID,
		userID,
	).Scan(&eventStatus, &canManage)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, ErrEventNotFound
	}
	if err != nil {
		return 0, fmt.Errorf("check event owner: %w", err)
	}
	if !canManage {
		return 0, ErrEventPermissionDenied
	}

	var version int64
	err = tx.QueryRowContext(ctx,
		`
		SELECT inventory_version
		FROM event_inventory
		WHERE event_id = $1
		FOR UPDATE
		`,
		eventID,
	).Scan(&version)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, ErrInventoryNotReady
	}
	if err != nil {
		return 0, fmt.Errorf("lock event inventory: %w", err)
	}

	var previousQuantity int64
	err = tx.QueryRowContext(ctx,
		`
		SELECT quantity, inventory_version
		FROM inventory_add_operations
		WHERE event_id = $1 AND operation_id = $2
		`,
		eventID,
		operationID,
	).Scan(&previousQuantity, &version)

	switch {
	case err == nil:
		if previousQuantity != quantity {
			return 0, ErrIdempotencyConflict
		}
		return version, nil
	case !errors.Is(err, sql.ErrNoRows):
		return 0, fmt.Errorf("read previous seat addition: %w", err)
	}

	if eventStatus == "CANCELLED" {
		return 0, ErrEventNotBookable
	}

	var lastSeatNumber int64
	err = tx.QueryRowContext(ctx,
		`
		SELECT COALESCE(MAX(seat_number), 0)
		FROM event_seats
		WHERE event_id = $1
		`,
		eventID,
	).Scan(&lastSeatNumber)
	if err != nil {
		return 0, fmt.Errorf("read last seat number: %w", err)
	}
	if quantity <= 0 || quantity > eventlimits.MaxSeatsPerAddition || quantity > int64(eventlimits.MaxSeatsPerEvent)-lastSeatNumber {
		return 0, ErrSeatCapacityExceeded
	}

	_, err = tx.ExecContext(ctx,
		`
		INSERT INTO event_seats (event_id, seat_number)
		SELECT $1::uuid, seat_number
		FROM generate_series(
			$2::bigint + 1,
			$2::bigint + $3::bigint
		) AS seats(seat_number)
		`,
		eventID,
		lastSeatNumber,
		quantity,
	)
	if err != nil {
		return 0, fmt.Errorf("insert event seats: %w", err)
	}

	if err := writeInventorySnapshot(ctx, tx, eventID); err != nil {
		return 0, err
	}

	err = tx.QueryRowContext(ctx,
		`
		INSERT INTO inventory_add_operations (
			event_id, operation_id, quantity, inventory_version
		)
		SELECT event_id, $2::uuid, $3::bigint, inventory_version
		FROM event_inventory
		WHERE event_id = $1
		RETURNING inventory_version
		`,
		eventID,
		operationID,
		quantity,
	).Scan(&version)
	if err != nil {
		return 0, fmt.Errorf("save seat addition operation: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("commit seat addition: %w", err)
	}

	return version, nil
}

func (ps *PostgresStorage) GetExpiredBookings(ctx context.Context, limit int) ([]models.ExpiredBookingCandidate, error) {
	if limit <= 0 {
		return nil, fmt.Errorf("expired bookings limit must be positive")
	}

	rows, err := ps.db.QueryContext(ctx,
		`
		SELECT b.id, b.event_id
		FROM bookings AS b
		JOIN events AS e ON e.id = b.event_id
		WHERE b.status = 'HELD'
		AND (b.expires_at <= now() OR e.status = 'CANCELLED')
		ORDER BY b.expires_at, b.id
		LIMIT $1;
		`,
		limit,
	)
	if err != nil {
		return nil, fmt.Errorf("query expired bookings: %w", err)
	}
	defer rows.Close()

	candidates := make([]models.ExpiredBookingCandidate, 0, limit)
	for rows.Next() {
		var candidate models.ExpiredBookingCandidate
		if err := rows.Scan(&candidate.BookingID, &candidate.EventID); err != nil {
			return nil, fmt.Errorf("scan expired booking: %w", err)
		}
		candidates = append(candidates, candidate)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate expired bookings: %w", err)
	}

	return candidates, nil
}

func (ps *PostgresStorage) ExpireBooking(ctx context.Context, bookingID, eventID uuid.UUID) error {
	tx, err := ps.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return fmt.Errorf("begin booking expiration: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var eventCancelled bool
	err = tx.QueryRowContext(ctx,
		`
		SELECT status = 'CANCELLED'
		FROM events
		WHERE id = $1
		FOR SHARE
		`,
		eventID,
	).Scan(&eventCancelled)
	if err != nil {
		return fmt.Errorf("lock event for releasing booking: %w", err)
	}

	var lockedEventID uuid.UUID
	err = tx.QueryRowContext(ctx, `
		SELECT event_id
		FROM event_inventory
		WHERE event_id = $1
		FOR UPDATE
	`, eventID).Scan(&lockedEventID)
	if err != nil {
		return fmt.Errorf("lock event inventory: %w", err)
	}

	var expectedSeats int64
	err = tx.QueryRowContext(ctx,
		`
		UPDATE bookings AS b
		SET status = CASE WHEN $3::boolean THEN 'CANCELLED' ELSE 'EXPIRED' END,
			updated_at = clock_timestamp()
		WHERE b.id = $1
		AND b.event_id = $2
		AND b.status = 'HELD'
		AND ($3::boolean OR b.expires_at <= clock_timestamp())
		RETURNING (
			SELECT COUNT(*) FROM booking_seats AS bs WHERE bs.booking_id = b.id
		)
		`,
		bookingID,
		eventID,
		eventCancelled,
	).Scan(&expectedSeats)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("expire booking: %w", err)
	}

	result, err := tx.ExecContext(ctx,
		`
		UPDATE event_seats
		SET seat_status = 'AVAILABLE', current_booking_id = NULL
		WHERE event_id = $1
		  AND current_booking_id = $2
		  AND seat_status = 'HELD'
		`,
		eventID,
		bookingID,
	)
	if err != nil {
		return fmt.Errorf("release expired booking seats: %w", err)
	}

	released, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("count released seats: %w", err)
	}
	if expectedSeats == 0 || released != expectedSeats {
		return fmt.Errorf("booking %s: expected to release %d seats, released %d",
			bookingID, expectedSeats, released)
	}

	if err := writeInventorySnapshot(ctx, tx, eventID); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit booking expiration: %w", err)
	}
	return nil
}

func (ps *PostgresStorage) InitializeEventInventory(ctx context.Context, messageID, eventID uuid.UUID, initialSeats int64) error {
	if messageID == uuid.Nil || eventID == uuid.Nil || initialSeats < 0 {
		return errors.New("invalid event inventory initialization")
	}

	tx, err := ps.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin inventory initialization: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	result, err := tx.ExecContext(ctx,
		`
		INSERT INTO booking_inbox (consumer_name, message_id)
		VALUES ('booking-event-created', $1)
		ON CONFLICT (consumer_name, message_id) DO NOTHING
		`,
		messageID,
	)
	if err != nil {
		return fmt.Errorf("record event created message: %w", err)
	}

	inboxInserted, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("check booking inbox insert: %w", err)
	}
	if inboxInserted == 0 {
		return nil
	}

	result, err = tx.ExecContext(ctx,
		`
		INSERT INTO event_inventory (event_id)
		SELECT id FROM events WHERE id = $1
		ON CONFLICT (event_id) DO NOTHING
		`,
		eventID,
	)
	if err != nil {
		return fmt.Errorf("initialize event inventory: %w", err)
	}

	inventoryInserted, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("check event inventory insert: %w", err)
	}

	if inventoryInserted == 1 {
		_, err = tx.ExecContext(ctx,
			`
			INSERT INTO event_seats (event_id, seat_number)
			SELECT $1::uuid, seat_number
			FROM generate_series(1, $2::bigint) AS seats(seat_number)
			`,
			eventID,
			initialSeats,
		)
		if err != nil {
			return fmt.Errorf("initialize event seats: %w", err)
		}

		if err := writeInventorySnapshot(ctx, tx, eventID); err != nil {
			return err
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit inventory initialization: %w", err)
	}

	return nil
}
