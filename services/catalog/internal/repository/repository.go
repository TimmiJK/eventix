package repository

import (
	"context"
	"database/sql"
	"errors"
	"eventix/services/catalog/internal/models"
	"fmt"
	"regexp"
	"slices"
	"strings"

	"github.com/google/uuid"
	"github.com/lib/pq"
)

type Repository interface {
	GetEventByID(ctx context.Context, eventID uuid.UUID) (models.Event, error)
	GetEvents(ctx context.Context, page int32, pageSize int32, searchQuery string) ([]models.Event, int32, error)
	CreateEvent(ctx context.Context, event *models.Event, eventOwnerID uuid.UUID) (models.Event, error)
	UpdateEvent(ctx context.Context, id uuid.UUID, event *models.EventPatch, expectedVersion int64, userID uuid.UUID, roleAdmin bool) (models.Event, error)
	DeleteEvent(ctx context.Context, eventID uuid.UUID, expectedVersion int64, actorID uuid.UUID, isAdmin bool) error
	PublishEvent(ctx context.Context, eventID uuid.UUID, expectedVersion int64, actorID uuid.UUID, isAdmin bool) (int64, error)
	GetManagedEvent(ctx context.Context, eventID, actorID uuid.UUID, isAdmin bool) (models.Event, error)
	CancelEvent(ctx context.Context, eventID uuid.UUID, expectedVersion int64, actorID uuid.UUID, isAdmin bool) (int64, error)
}

type PostgresStorage struct {
	db *sql.DB
}

func NewPostgresStorage(db *sql.DB) *PostgresStorage {
	return &PostgresStorage{db: db}
}

func escapeILikePattern(s string) string {
	re := regexp.MustCompile(`([%_\\])`)
	return re.ReplaceAllString(s, `\$1`)
}

var (
	ErrEventTitleTaken      = errors.New("event title is already taken")
	ErrEventVersionConflict = errors.New("event version conflict")
	ErrEventNotEditable     = errors.New("event is not editable")
	ErrEventNotDeletable    = errors.New("event can't be deleted")
	ErrEventNotPublishable  = errors.New("event is not publishable")
	ErrEventNotCancellable  = errors.New("event cannot be cancelled")
)

const eventColumns = `
	id, title, description, venue, event_date,
	total_seats, available_seats, price_minor, currency,
	created_at, updated_at, version, held_seats, sold_seats, inventory_version, status
	`

func scanEvent(row interface{ Scan(...any) error }) (models.Event, error) {
	var event models.Event
	err := row.Scan(
		&event.ID,
		&event.Title,
		&event.Description,
		&event.Venue,
		&event.EventDate,
		&event.TotalSeats,
		&event.AvailableSeats,
		&event.PriceMinor,
		&event.Currency,
		&event.CreatedAt,
		&event.UpdatedAt,
		&event.Version,
		&event.HeldSeats,
		&event.SoldSeats,
		&event.InventoryVersion,
		&event.Status,
	)
	return event, err
}

func (ps *PostgresStorage) GetEventByID(ctx context.Context, eventID uuid.UUID) (models.Event, error) {
	event, err := scanEvent(ps.db.QueryRowContext(ctx,
		`
		SELECT `+eventColumns+`
		FROM events
		WHERE id = $1
		AND status = 'PUBLISHED'
		`,
		eventID,
	))
	if err != nil {
		return models.Event{}, fmt.Errorf("read event: %w", err)
	}
	return event, nil
}

func (ps *PostgresStorage) GetEvents(ctx context.Context, page int32, pageSize int32, searchQuery string) ([]models.Event, int32, error) {
	whereClause := " WHERE status = 'PUBLISHED'"
	var countArgs []any

	if query := strings.TrimSpace(searchQuery); query != "" {
		whereClause += " AND (title ILIKE $1 OR description ILIKE $1 OR venue ILIKE $1)"
		countArgs = append(countArgs, "%"+escapeILikePattern(query)+"%")
	}

	var totalCount int32
	countQuery := "SELECT COUNT(*) FROM events" + whereClause
	err := ps.db.QueryRowContext(ctx, countQuery, countArgs...).Scan(&totalCount)
	if err != nil {
		return nil, 0, fmt.Errorf("db count error: %w", err)
	}

	argIndex := len(countArgs) + 1
	offset := (int64(page) - 1) * int64(pageSize)
	dataArgs := append(slices.Clone(countArgs), offset, pageSize)

	dataQuery := fmt.Sprintf(
		`
		SELECT %s
		FROM events%s
		ORDER BY event_date DESC, id DESC
		OFFSET $%d LIMIT $%d
		`,
		eventColumns,
		whereClause,
		argIndex,
		argIndex+1,
	)

	rows, err := ps.db.QueryContext(ctx, dataQuery, dataArgs...)
	if err != nil {
		return nil, 0, fmt.Errorf("db query error: %w", err)
	}
	defer func() { _ = rows.Close() }()

	events := make([]models.Event, 0)
	for rows.Next() {
		event, err := scanEvent(rows)
		if err != nil {
			return nil, 0, fmt.Errorf("db scan error: %w", err)
		}
		events = append(events, event)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, fmt.Errorf("db rows iteration error: %w", err)
	}

	return events, totalCount, nil
}

func (ps *PostgresStorage) CreateEvent(ctx context.Context, event *models.Event, eventOwnerID uuid.UUID) (models.Event, error) {
	tx, err := ps.db.BeginTx(ctx, nil)
	if err != nil {
		return models.Event{}, fmt.Errorf("begin event creation: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	created, err := scanEvent(tx.QueryRowContext(ctx,
		`
		INSERT INTO events (
			title, description, venue, event_date,
			total_seats, available_seats, price_minor, currency, organizer_id
		)
		VALUES ($1, $2, $3, $4, 0, 0, $5, $6, $7)
		RETURNING `+eventColumns,
		event.Title,
		event.Description,
		event.Venue,
		event.EventDate,
		event.PriceMinor,
		event.Currency,
		eventOwnerID,
	))
	if err != nil {
		var pqErr *pq.Error
		if errors.As(err, &pqErr) && pqErr.Code == "23505" && pqErr.Constraint == "events_title_key" {
			return models.Event{}, fmt.Errorf("%w: %w", ErrEventTitleTaken, err)
		}
		return models.Event{}, fmt.Errorf("insert event: %w", err)
	}

	_, err = tx.ExecContext(ctx, `
		INSERT INTO catalog_outbox (event_id, message_type, payload)
		VALUES ($1::uuid, 'EventCreated.v1', jsonb_build_object(
			'event_id', $1::uuid,
			'initial_seats', $2::bigint
		))
	`, created.ID, event.TotalSeats)
	if err != nil {
		return models.Event{}, fmt.Errorf("write event created outbox message: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return models.Event{}, fmt.Errorf("commit event creation: %w", err)
	}
	return created, nil
}

func (ps *PostgresStorage) UpdateEvent(ctx context.Context, eventID uuid.UUID, patch *models.EventPatch, expectedVersion int64, actorID uuid.UUID, isAdmin bool) (models.Event, error) {
	updatedEvent, err := scanEvent(ps.db.QueryRowContext(ctx,
		`
		UPDATE events
		SET title = COALESCE($2::text, title),
			description = COALESCE($3::text, description),
			venue = COALESCE($4::text, venue),
			event_date = COALESCE($5::timestamptz, event_date),
			price_minor = COALESCE($6::bigint, price_minor),
			currency = COALESCE($7::text, currency),
			version = version + 1,
			updated_at = now()
		WHERE id = $1
		AND version = $8
		AND ($10::boolean OR organizer_id = $9::uuid)
		AND status IN ('DRAFT', 'PUBLISHED')
		RETURNING `+eventColumns,
		eventID,
		patch.Title,
		patch.Description,
		patch.Venue,
		patch.EventDate,
		patch.PriceMinor,
		patch.Currency,
		expectedVersion,
		actorID,
		isAdmin,
	))

	if err != nil {
		var pqErr *pq.Error
		if errors.As(err, &pqErr) && pqErr.Code == "23505" && pqErr.Constraint == "events_title_key" {
			return models.Event{}, fmt.Errorf("%w: %w", ErrEventTitleTaken, err)
		}

		if errors.Is(err, sql.ErrNoRows) {
			var currentStatus string
			lookupErr := ps.db.QueryRowContext(ctx,
				`
				SELECT status
				FROM events
				WHERE id = $1 AND ($3::boolean OR organizer_id = $2::uuid)
				`,
				eventID,
				actorID,
				isAdmin,
			).Scan(&currentStatus)

			switch {
			case errors.Is(lookupErr, sql.ErrNoRows):
				return models.Event{}, sql.ErrNoRows
			case lookupErr != nil:
				return models.Event{}, fmt.Errorf("check event after update: %w", lookupErr)
			case currentStatus == "CANCELLED":
				return models.Event{}, ErrEventNotEditable
			default:
				return models.Event{}, ErrEventVersionConflict
			}
		}
		return models.Event{}, fmt.Errorf("db err update event: %w", err)
	}

	return updatedEvent, nil
}

func (ps *PostgresStorage) DeleteEvent(ctx context.Context, eventID uuid.UUID, expectedVersion int64, actorID uuid.UUID, isAdmin bool) error {
	result, err := ps.db.ExecContext(
		ctx,
		`
    	DELETE FROM events
    	WHERE id = $1
			AND version = $2
			AND ($4::boolean OR organizer_id = $3::uuid)
			AND status = 'DRAFT'
	  	`,
		eventID,
		expectedVersion,
		actorID,
		isAdmin,
	)

	if err != nil {
		return fmt.Errorf("db err delete event: %w", err)
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("failed to get rows affected: %w", err)
	}

	if rowsAffected == 0 {
		var currentStatus string
		lookupErr := ps.db.QueryRowContext(ctx,
			`
			SELECT status
			FROM events
			WHERE id = $1 AND ($3::boolean OR organizer_id = $2::uuid)
			`,
			eventID,
			actorID,
			isAdmin,
		).Scan(&currentStatus)

		switch {
		case errors.Is(lookupErr, sql.ErrNoRows):
			return sql.ErrNoRows
		case lookupErr != nil:
			return fmt.Errorf("check event after delete: %w", lookupErr)
		case currentStatus == "CANCELLED" || currentStatus == "PUBLISHED":
			return ErrEventNotDeletable
		default:
			return ErrEventVersionConflict
		}
	}

	return nil
}

func (ps *PostgresStorage) ApplyInventorySnapshot(ctx context.Context, messageID uuid.UUID, snapshot models.InventorySnapshot) error {
	tx, err := ps.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin inventory snapshot transaction: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	result, err := tx.ExecContext(ctx,
		`
		INSERT INTO catalog_inbox (consumer_name, message_id)
		VALUES ('catalog-inventory', $1)
		ON CONFLICT (consumer_name, message_id) DO NOTHING
		`,
		messageID,
	)
	if err != nil {
		return fmt.Errorf("record inventory message in inbox: %w", err)
	}

	inserted, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("check inventory inbox insert: %w", err)
	}
	if inserted == 0 {
		return nil
	}

	_, err = tx.ExecContext(ctx,
		`
		UPDATE events
		SET total_seats = $2,
		    available_seats = $3,
		    held_seats = $4,
		    sold_seats = $5,
		    inventory_version = $6
		WHERE id = $1 AND inventory_version < $6
		`,
		snapshot.EventID,
		snapshot.TotalSeats,
		snapshot.AvailableSeats,
		snapshot.HeldSeats,
		snapshot.SoldSeats,
		snapshot.InventoryVersion,
	)
	if err != nil {
		return fmt.Errorf("apply inventory snapshot: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit inventory snapshot: %w", err)
	}
	return nil
}

func (ps *PostgresStorage) PublishEvent(ctx context.Context, eventID uuid.UUID, expectedVersion int64, actorID uuid.UUID, isAdmin bool) (int64, error) {
	var outcome string
	var version int64

	err := ps.db.QueryRowContext(ctx,
		`
        WITH candidate AS MATERIALIZED (
            SELECT id, version, status, event_date, inventory_version
            FROM events
            WHERE id = $1 AND ($4::boolean OR organizer_id = $3)
            FOR UPDATE
        ),
        published AS (
            UPDATE events AS e
            SET status = 'PUBLISHED',
                version = e.version + 1,
                updated_at = clock_timestamp()
            FROM candidate AS c
            WHERE e.id = c.id
              AND c.version = $2
              AND c.status = 'DRAFT'
              AND c.inventory_version > 0
              AND c.event_date > clock_timestamp()
            RETURNING e.version
        )
        SELECT CASE
            WHEN EXISTS (SELECT 1 FROM published) THEN 'published'
            WHEN NOT EXISTS (SELECT 1 FROM candidate) THEN 'not_found'
            WHEN (SELECT version FROM candidate) <> $2 THEN 'conflict'
            ELSE 'not_publishable'
        END,
        COALESCE((SELECT version FROM published), 0)
		`,
		eventID,
		expectedVersion,
		actorID,
		isAdmin,
	).Scan(&outcome, &version)
	if err != nil {
		return 0, fmt.Errorf("publish event: %w", err)
	}

	switch outcome {
	case "published":
		return version, nil
	case "not_found":
		return 0, sql.ErrNoRows
	case "conflict":
		return 0, ErrEventVersionConflict
	default:
		return 0, ErrEventNotPublishable
	}
}

func (ps *PostgresStorage) GetManagedEvent(ctx context.Context, eventID, actorID uuid.UUID, isAdmin bool) (models.Event, error) {
	return scanEvent(ps.db.QueryRowContext(ctx,
		`SELECT `+eventColumns+`
         FROM events
         WHERE id = $1
           AND ($3::boolean OR organizer_id = $2)
		`,
		eventID,
		actorID,
		isAdmin,
	))
}

func (ps *PostgresStorage) CancelEvent(ctx context.Context, eventID uuid.UUID, expectedVersion int64, actorID uuid.UUID, isAdmin bool) (int64, error) {
	var outcome string
	var version int64

	err := ps.db.QueryRowContext(ctx,
		`
        WITH candidate AS MATERIALIZED (
            SELECT id, version, status
            FROM events
            WHERE id = $1 AND ($4::boolean OR organizer_id = $3)
            FOR UPDATE
        ), cancelled AS (
            UPDATE events AS e
            SET status = 'CANCELLED',
                version = e.version + 1,
                updated_at = clock_timestamp()
            FROM candidate AS c
            WHERE e.id = c.id AND c.version = $2 AND c.status = 'PUBLISHED'
            RETURNING e.version
        )
        SELECT CASE
            WHEN EXISTS (SELECT 1 FROM cancelled) THEN 'cancelled'
            WHEN NOT EXISTS (SELECT 1 FROM candidate) THEN 'not_found'
            WHEN (SELECT version FROM candidate) <> $2 THEN 'conflict'
            ELSE 'not_cancellable'
        END, COALESCE((SELECT version FROM cancelled), 0)
		`,
		eventID,
		expectedVersion,
		actorID,
		isAdmin,
	).Scan(&outcome, &version)
	if err != nil {
		return 0, fmt.Errorf("cancel event: %w", err)
	}

	switch outcome {
	case "cancelled":
		return version, nil
	case "not_found":
		return 0, sql.ErrNoRows
	case "conflict":
		return 0, ErrEventVersionConflict
	default:
		return 0, ErrEventNotCancellable
	}
}

func (ps *PostgresStorage) UserRole(ctx context.Context, userID uuid.UUID) (string, error) {
	var role string
	err := ps.db.QueryRowContext(ctx,
		`SELECT role FROM users WHERE id = $1`,
		userID,
	).Scan(&role)

	return role, err
}
