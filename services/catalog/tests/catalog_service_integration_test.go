package tests

import (
	"context"
	"database/sql"
	"eventix/pkg/eventlimits"
	"eventix/pkg/helpers"
	"eventix/proto/catalog/pb"
	"eventix/services/catalog/internal/catalogctx"
	"eventix/services/catalog/internal/models"
	"eventix/services/catalog/internal/repository"
	catalog "eventix/services/catalog/internal/service"
	"log/slog"
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
)

func catalogActor(t *testing.T, db *sql.DB, role string) (context.Context, uuid.UUID) {
	t.Helper()
	id := uuid.New()
	email := id.String() + "@example.test"
	codec := helpers.TestUserEmailCodec(t)
	_, err := db.ExecContext(t.Context(), `
		INSERT INTO users (id, email_ciphertext, email_lookup, name, role, password_hash)
		VALUES ($1, $2, $3, 'Catalog test', $4, $5)
	`, id, codec.Seal(id, email), codec.Lookup(email), role, []byte("unused"))
	require.NoError(t, err)
	return catalogctx.WithUserIDAndRole(context.Background(), id, role), id
}

func publishCatalogFixture(t *testing.T, ctx context.Context, repo *repository.PostgresStorage, manager *catalog.CatalogManager, eventID string, expectedVersion int64) {
	t.Helper()
	require.NoError(t, repo.ApplyInventorySnapshot(ctx, uuid.New(), models.InventorySnapshot{
		EventID: uuid.MustParse(eventID), InventoryVersion: 1,
	}))
	_, err := manager.PublishEvent(ctx, &pb.PublishEventRequest{EventId: eventID, ExpectedVersion: expectedVersion})
	require.NoError(t, err)
}

func TestCatalog_PublishEvent(t *testing.T) {
	db := helpers.StartTestPostgres(t)
	repo := repository.NewPostgresStorage(db)
	manager := catalog.NewCatalogManager(repo, slog.New(slog.DiscardHandler))
	owner, _ := catalogActor(t, db, "organizer")
	other, _ := catalogActor(t, db, "organizer")
	admin, _ := catalogActor(t, db, "admin")
	created, err := manager.CreateEvent(owner, &pb.CreateEventRequest{
		Title: "Publish event", Venue: "Hall",
		EventDate:  time.Now().Add(time.Hour).Format(time.RFC3339),
		TotalSeats: 2, PriceMinor: 100, Currency: "RUB",
	})
	require.NoError(t, err)
	event := created.GetEvent()
	require.False(t, event.GetInventoryReady())
	req := &pb.PublishEventRequest{EventId: event.GetId(), ExpectedVersion: event.GetVersion()}
	get := &pb.GetEventRequest{EventId: event.GetId()}
	assertListed := func(want int) {
		t.Helper()
		for _, query := range []string{"", "Publish event"} {
			response, err := manager.ListEvents(t.Context(), &pb.ListEventsRequest{Page: 1, PageSize: 10, SearchQuery: query})
			require.NoError(t, err)
			assert.Len(t, response.GetEvents(), want, "query %q", query)
			assert.Equal(t, int32(want), response.GetTotalCount(), "query %q", query)
		}
	}
	assertListed(0)
	_, err = manager.GetEvent(t.Context(), get)
	require.Equal(t, codes.NotFound, status.Code(err))
	_, err = manager.GetManagedEvent(other, get)
	require.Equal(t, codes.NotFound, status.Code(err))
	for _, actor := range []context.Context{owner, admin} {
		managed, err := manager.GetManagedEvent(actor, get)
		require.NoError(t, err)
		assert.Equal(t, "DRAFT", managed.GetEvent().GetStatus())
	}

	_, err = manager.PublishEvent(owner, req)
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	_, err = manager.PublishEvent(other, req)
	require.Equal(t, codes.NotFound, status.Code(err))

	snapshot := models.InventorySnapshot{
		EventID: uuid.MustParse(event.GetId()), InventoryVersion: 1,
		TotalSeats: 2, AvailableSeats: 2,
	}
	require.NoError(t, repo.ApplyInventorySnapshot(t.Context(), uuid.New(), snapshot))

	type result struct {
		response *pb.PublishEventResponse
		err      error
	}
	start := make(chan struct{})
	results := make(chan result, 2)
	for _, actor := range []context.Context{owner, admin} {
		go func() {
			<-start
			response, err := manager.PublishEvent(actor, req)
			results <- result{response, err}
		}()
	}
	close(start)
	first, second := <-results, <-results
	if first.err != nil {
		first, second = second, first
	}
	require.NoError(t, first.err)
	require.Equal(t, int64(2), first.response.GetVersion())
	require.Equal(t, codes.Aborted, status.Code(second.err))
	_, err = manager.PublishEvent(owner, &pb.PublishEventRequest{EventId: event.GetId(), ExpectedVersion: 2})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))

	var eventStatus string
	var version int64
	require.NoError(t, db.QueryRowContext(t.Context(),
		"SELECT status, version FROM events WHERE id = $1", event.GetId(),
	).Scan(&eventStatus, &version))
	assert.Equal(t, "PUBLISHED", eventStatus)
	assert.Equal(t, int64(2), version)
	assertListed(1)

	_, err = manager.CancelEvent(other, &pb.CancelEventRequest{EventId: event.GetId(), ExpectedVersion: 2})
	require.Equal(t, codes.NotFound, status.Code(err))
	_, err = manager.CancelEvent(owner, &pb.CancelEventRequest{EventId: event.GetId(), ExpectedVersion: 1})
	require.Equal(t, codes.Aborted, status.Code(err))
	cancelled, err := manager.CancelEvent(owner, &pb.CancelEventRequest{EventId: event.GetId(), ExpectedVersion: 2})
	require.NoError(t, err)
	assert.Equal(t, int64(3), cancelled.GetVersion())
	_, err = manager.CancelEvent(owner, &pb.CancelEventRequest{EventId: event.GetId(), ExpectedVersion: 3})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	managed, err := manager.GetManagedEvent(owner, get)
	require.NoError(t, err)
	assert.Equal(t, "CANCELLED", managed.GetEvent().GetStatus())
	assert.Equal(t, int64(3), managed.GetEvent().GetVersion())
	_, err = manager.GetEvent(t.Context(), get)
	require.Equal(t, codes.NotFound, status.Code(err))
	assertListed(0)
}

func TestCatalog_InventorySnapshot(t *testing.T) {
	db := helpers.StartTestPostgres(t)
	repo := repository.NewPostgresStorage(db)
	manager := catalog.NewCatalogManager(repo, slog.New(slog.DiscardHandler))
	owner, ownerID := catalogActor(t, db, "organizer")
	const totalSeats int64 = eventlimits.MaxSeatsPerEvent
	req := &pb.CreateEventRequest{
		Title: "Capacity", Venue: "Hall",
		EventDate:  time.Now().Add(time.Hour).Format(time.RFC3339),
		TotalSeats: totalSeats + 1, PriceMinor: 100, Currency: "RUB",
	}
	_, err := manager.CreateEvent(owner, req)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	req.TotalSeats = totalSeats
	created, err := manager.CreateEvent(owner, req)
	require.NoError(t, err)
	event := created.GetEvent()
	assert.Zero(t, event.GetTotalSeats())
	assert.False(t, event.GetInventoryReady())

	var messageType string
	var initialSeats int64
	require.NoError(t, db.QueryRowContext(t.Context(), `
		SELECT message_type, (payload->>'initial_seats')::bigint
		FROM catalog_outbox WHERE event_id = $1
	`, event.GetId()).Scan(&messageType, &initialSeats))
	assert.Equal(t, "EventCreated.v1", messageType)
	assert.Equal(t, totalSeats, initialSeats)

	_, err = manager.UpdateEvent(owner, &pb.UpdateEventRequest{
		EventId: event.GetId(), ExpectedVersion: event.GetVersion(), TotalSeats: totalSeats + 1,
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"total_seats"}},
	})
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	messageID := uuid.New()
	snapshot := models.InventorySnapshot{
		EventID: uuid.MustParse(event.GetId()), InventoryVersion: 1<<31 + 1,
		TotalSeats: totalSeats, AvailableSeats: totalSeats - 1, SoldSeats: 1,
	}
	require.NoError(t, repo.ApplyInventorySnapshot(t.Context(), messageID, snapshot))

	stale := snapshot
	stale.InventoryVersion--
	stale.AvailableSeats, stale.SoldSeats = totalSeats, 0
	require.NoError(t, repo.ApplyInventorySnapshot(t.Context(), uuid.New(), stale))
	duplicate := stale
	duplicate.InventoryVersion = snapshot.InventoryVersion + 1
	require.NoError(t, repo.ApplyInventorySnapshot(t.Context(), messageID, duplicate))

	current, err := manager.GetManagedEvent(owner, &pb.GetEventRequest{EventId: event.GetId()})
	require.NoError(t, err)
	assert.True(t, current.GetEvent().GetInventoryReady())
	assert.Equal(t, totalSeats, current.GetEvent().GetTotalSeats())
	assert.Equal(t, totalSeats-1, current.GetEvent().GetAvailableSeats())
	assert.Equal(t, event.GetVersion(), current.GetEvent().GetVersion())
	stored, err := repo.GetManagedEvent(t.Context(), snapshot.EventID, ownerID, false)
	require.NoError(t, err)
	assert.Equal(t, snapshot.InventoryVersion, stored.InventoryVersion)
}

func TestCatalog_ConcurrentUpdatesAndStaleDelete(t *testing.T) {
	db := helpers.StartTestPostgres(t)

	manager := catalog.NewCatalogManager(repository.NewPostgresStorage(db), slog.New(slog.DiscardHandler))
	owner, _ := catalogActor(t, db, "organizer")
	other, _ := catalogActor(t, db, "organizer")
	admin, _ := catalogActor(t, db, "admin")
	created, err := manager.CreateEvent(owner, &pb.CreateEventRequest{
		Title: "Concurrent updates", Venue: "Hall",
		EventDate:  time.Now().Add(24 * time.Hour).Format(time.RFC3339),
		TotalSeats: 100, PriceMinor: 15050, Currency: "RUB",
	})
	require.NoError(t, err)
	event := created.GetEvent()
	require.Equal(t, int64(1), event.GetVersion())

	update := func(title string, version int64) *pb.UpdateEventRequest {
		return &pb.UpdateEventRequest{
			EventId: event.GetId(), ExpectedVersion: version, Title: title,
			UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"title"}},
		}
	}
	remove := func(version int64) *pb.DeleteEventRequest {
		return &pb.DeleteEventRequest{EventId: event.GetId(), ExpectedVersion: version}
	}

	_, err = manager.UpdateEvent(other, update("Other organizer", 1))
	require.Equal(t, codes.NotFound, status.Code(err))
	_, err = manager.DeleteEvent(other, remove(1))
	require.Equal(t, codes.NotFound, status.Code(err))

	type result struct {
		response *pb.UpdateEventResponse
		err      error
	}
	start := make(chan struct{})
	results := make(chan result, 2)
	go func() {
		<-start
		response, err := manager.UpdateEvent(owner, update("Organizer's edit", 1))
		results <- result{response: response, err: err}
	}()
	go func() {
		<-start
		response, err := manager.UpdateEvent(admin, update("Admin's edit", 1))
		results <- result{response: response, err: err}
	}()
	close(start)

	first, second := <-results, <-results
	if first.err != nil {
		first, second = second, first
	}
	require.NoError(t, first.err)
	require.Equal(t, codes.Aborted, status.Code(second.err))
	require.Equal(t, int64(2), first.response.GetEvent().GetVersion())

	deleted, err := manager.DeleteEvent(owner, remove(1))
	require.Equal(t, codes.Aborted, status.Code(err))
	assert.Nil(t, deleted)

	current, err := manager.GetManagedEvent(owner, &pb.GetEventRequest{EventId: event.GetId()})
	require.NoError(t, err)
	assert.Equal(t, first.response.GetEvent().GetTitle(), current.GetEvent().GetTitle())
	assert.Equal(t, int64(2), current.GetEvent().GetVersion())
	assert.Equal(t, int64(15050), current.GetEvent().GetPriceMinor())
	assert.Equal(t, "RUB", current.GetEvent().GetCurrency())

	deleted, err = manager.DeleteEvent(owner, remove(2))
	require.NoError(t, err)
	assert.True(t, deleted.GetSuccess())
}

func TestGRPCServiceCatalog(t *testing.T) {
	db := helpers.StartTestPostgres(t)

	repo := repository.NewPostgresStorage(db)
	logger := slog.New(slog.DiscardHandler)
	catalogManager := catalog.NewCatalogManager(repo, logger)

	ctx, _ := catalogActor(t, db, "admin")

	var eventID1 string
	t.Run("CreateEvent", func(t *testing.T) {
		req := pb.CreateEventRequest{
			Title:       "Cool event",
			Description: "Wonderful event near you",
			Venue:       "Delaware",
			EventDate:   "2027-06-15T21:00:00.000Z",
			TotalSeats:  150,
			PriceMinor:  9999,
			Currency:    "RUB",
		}

		resp, err := catalogManager.CreateEvent(ctx, &req)
		require.NoError(t, err)
		assert.NotEmpty(t, resp.Event.Id)
		eventID1 = resp.Event.Id

		assert.Equal(t, "Cool event", resp.Event.Title)
		assert.Equal(t, "Wonderful event near you", resp.Event.Description)
		assert.Equal(t, "Delaware", resp.Event.Venue)
		assert.Equal(t, "2027-06-15T21:00:00Z", resp.Event.EventDate)
		assert.Equal(t, int64(0), resp.Event.TotalSeats)
		assert.Equal(t, int64(9999), resp.Event.PriceMinor)
	})

	t.Run("GetManagedEvent", func(t *testing.T) {
		req := pb.GetEventRequest{
			EventId: eventID1,
		}

		resp, err := catalogManager.GetManagedEvent(ctx, &req)
		require.NoError(t, err)

		assert.Equal(t, eventID1, resp.Event.Id)
		assert.Equal(t, "Cool event", resp.Event.Title)
		assert.Equal(t, "Wonderful event near you", resp.Event.Description)
		assert.Equal(t, "Delaware", resp.Event.Venue)
		assert.Equal(t, "2027-06-15T21:00:00Z", resp.Event.EventDate)
		assert.Equal(t, int64(0), resp.Event.TotalSeats)
		assert.Equal(t, int64(9999), resp.Event.PriceMinor)
	})

	t.Run("UpdateEvent", func(t *testing.T) {
		req := pb.UpdateEventRequest{
			ExpectedVersion: 1,
			UpdateMask:      &fieldmaskpb.FieldMask{Paths: []string{"title", "description", "venue", "event_date", "price_minor", "currency"}},
			EventId:         eventID1,
			Title:           "SUPER AWESOME Cool event",
			Description:     "Wonderful event near you",
			Venue:           "Delaware",
			EventDate:       "2027-06-15T21:00:00.000Z",
			PriceMinor:      9999,
			Currency:        "RUB",
		}

		resp, err := catalogManager.UpdateEvent(ctx, &req)
		require.NoError(t, err)

		assert.Equal(t, eventID1, resp.Event.Id)
		assert.Equal(t, "SUPER AWESOME Cool event", resp.Event.Title)
		assert.Equal(t, "Wonderful event near you", resp.Event.Description)
		assert.Equal(t, "Delaware", resp.Event.Venue)
		assert.Equal(t, "2027-06-15T21:00:00Z", resp.Event.EventDate)
		assert.Equal(t, int64(0), resp.Event.TotalSeats)
		assert.Equal(t, int64(9999), resp.Event.PriceMinor)
	})

	var eventID2 string
	t.Run("CreateEvent", func(t *testing.T) {
		req := pb.CreateEventRequest{
			Title:       "New event",
			Description: "Test description",
			Venue:       "Los Angeles",
			EventDate:   "2027-11-22T17:00:00.000Z",
			TotalSeats:  0,
			PriceMinor:  12000,
			Currency:    "RUB",
		}

		resp, err := catalogManager.CreateEvent(ctx, &req)
		require.NoError(t, err)
		assert.NotEmpty(t, resp)
		eventID2 = resp.Event.Id
		publishCatalogFixture(t, ctx, repo, catalogManager, eventID2, resp.GetEvent().GetVersion())
	})

	t.Run("ListEvents", func(t *testing.T) {
		req := pb.ListEventsRequest{
			Page:        1,
			PageSize:    20,
			SearchQuery: "event",
		}

		resp, err := catalogManager.ListEvents(ctx, &req)
		require.NoError(t, err)
		assert.NotEmpty(t, resp)
		require.Len(t, resp.Events, 1)

		assert.Equal(t, eventID2, resp.Events[0].Id)
		assert.Equal(t, "New event", resp.Events[0].Title)
		assert.Equal(t, "Test description", resp.Events[0].Description)
		assert.Equal(t, "Los Angeles", resp.Events[0].Venue)
		assert.Equal(t, "2027-11-22T17:00:00Z", resp.Events[0].EventDate)
		assert.Equal(t, int64(0), resp.Events[0].TotalSeats)
		assert.Equal(t, int64(100*(120)), resp.Events[0].PriceMinor)
	})

	t.Run("DeleteEvent", func(t *testing.T) {
		req := pb.DeleteEventRequest{
			ExpectedVersion: 2,
			EventId:         eventID1,
		}

		resp, err := catalogManager.DeleteEvent(ctx, &req)
		require.NoError(t, err)
		assert.Equal(t, true, resp.Success)
	})

	t.Run("GetEventAfterDelete", func(t *testing.T) {
		req := pb.GetEventRequest{
			EventId: eventID1,
		}

		resp, err := catalogManager.GetManagedEvent(ctx, &req)
		require.Error(t, err)
		assert.Empty(t, resp)

		st, ok := status.FromError(err)
		require.True(t, ok)
		assert.Equal(t, codes.NotFound, st.Code())
		assert.Equal(t, "event not found", st.Message())
	})

	t.Run("GetEvent2", func(t *testing.T) {
		req := pb.GetEventRequest{
			EventId: eventID2,
		}

		resp, err := catalogManager.GetEvent(ctx, &req)
		require.NoError(t, err)
		assert.NotEmpty(t, resp)

		assert.Equal(t, eventID2, resp.Event.Id)
		assert.Equal(t, "New event", resp.Event.Title)
		assert.Equal(t, "Test description", resp.Event.Description)
		assert.Equal(t, "Los Angeles", resp.Event.Venue)
		assert.Equal(t, "2027-11-22T17:00:00Z", resp.Event.EventDate)
		assert.Equal(t, int64(0), resp.Event.TotalSeats)
		assert.Equal(t, int64(100*(120)), resp.Event.PriceMinor)
	})
}

func TestCatalog_EventNotFoundAndDuplicateKey(t *testing.T) {
	db := helpers.StartTestPostgres(t)

	repo := repository.NewPostgresStorage(db)
	logger := slog.New(slog.DiscardHandler)
	catalogManager := catalog.NewCatalogManager(repo, logger)

	ctx, _ := catalogActor(t, db, "admin")

	req := pb.CreateEventRequest{
		Title:       "Test Event",
		Description: "",
		Venue:       "Dallas",
		EventDate:   "2027-06-15T21:00:00.000Z",
		TotalSeats:  5000,
		PriceMinor:  2011,
		Currency:    "RUB",
	}

	resp, err := catalogManager.CreateEvent(ctx, &req)
	require.NoError(t, err)
	assert.NotEmpty(t, resp.Event.Id)

	assert.Equal(t, "Test Event", resp.Event.Title)
	assert.Equal(t, "", resp.Event.Description)
	assert.Equal(t, "Dallas", resp.Event.Venue)
	assert.Equal(t, "2027-06-15T21:00:00Z", resp.Event.EventDate)
	assert.Equal(t, int64(0), resp.Event.TotalSeats)
	assert.Equal(t, int64(2011), resp.Event.PriceMinor)

	t.Run("GetNotExistEvent", func(t *testing.T) {
		req := pb.GetEventRequest{
			EventId: uuid.NewString(),
		}

		resp, err := catalogManager.GetEvent(ctx, &req)
		require.Error(t, err)
		assert.Empty(t, resp)

		st, ok := status.FromError(err)
		require.True(t, ok)
		assert.Equal(t, codes.NotFound, st.Code())
		assert.Equal(t, "event not found", st.Message())
	})

	t.Run("CreateDuplicateEvent", func(t *testing.T) {
		req := pb.CreateEventRequest{
			Title:       "Test Event",
			Description: "",
			Venue:       "Dallas",
			EventDate:   "2027-06-15T21:00:00.000Z",
			TotalSeats:  5000,
			PriceMinor:  2011,
			Currency:    "RUB",
		}

		resp, err := catalogManager.CreateEvent(ctx, &req)
		require.Error(t, err)
		assert.Empty(t, resp)

		st, ok := status.FromError(err)
		require.True(t, ok)
		assert.Equal(t, codes.AlreadyExists, st.Code())
		assert.Equal(t, "event title already exists", st.Message())
	})

	t.Run("UpdateNotExistEvent", func(t *testing.T) {
		req := pb.UpdateEventRequest{
			ExpectedVersion: 1,
			UpdateMask:      &fieldmaskpb.FieldMask{Paths: []string{"title", "description", "venue", "event_date", "price_minor", "currency"}},
			EventId:         uuid.NewString(),
			Title:           "Fodjgss",
			Description:     "",
			Venue:           "Dallas",
			EventDate:       "2027-06-15T21:00:00.000Z",
			PriceMinor:      2011,
			Currency:        "RUB",
		}

		resp, err := catalogManager.UpdateEvent(ctx, &req)
		require.Error(t, err)
		assert.Empty(t, resp)

		st, ok := status.FromError(err)
		require.True(t, ok)
		assert.Equal(t, codes.NotFound, st.Code())
		assert.Equal(t, "event not found", st.Message())
	})

	t.Run("DeleteNotExistEvent", func(t *testing.T) {
		req := pb.DeleteEventRequest{
			ExpectedVersion: 2,
			EventId:         uuid.NewString(),
		}

		resp, err := catalogManager.DeleteEvent(ctx, &req)
		require.Error(t, err)
		assert.Empty(t, resp)

		st, ok := status.FromError(err)
		require.True(t, ok)
		assert.Equal(t, codes.NotFound, st.Code())
		assert.Equal(t, "event not found", st.Message())
	})
}

func TestCatalog_PaginationAndSearchQuery(t *testing.T) {
	db := helpers.StartTestPostgres(t)

	repo := repository.NewPostgresStorage(db)
	logger := slog.New(slog.DiscardHandler)
	catalogManager := catalog.NewCatalogManager(repo, logger)

	ctx, _ := catalogActor(t, db, "admin")

	citys := []string{"London", "Berlin", "Gamburg", "Paris", "Butan", "Hon kong", "Tokyo", "Osaka", "London", "Berlin", "Gamburg", "Paris", "Butan", "Hon kong", "Tokyo", "Osaka", "Hon kong", "Tokyo", "London", "Berlin"}

	var req pb.CreateEventRequest
	for i := 0; i < 20; i++ {
		if i%2 == 0 {
			req = pb.CreateEventRequest{
				Title:       "Concert " + strconv.Itoa(i),
				Description: "Description " + strconv.Itoa(i),
				Venue:       citys[i],
				EventDate:   time.Date(2027, 5, 2-2*i, 21, 0, 0, 0, time.UTC).Format(time.RFC3339),
				TotalSeats:  0,
				PriceMinor:  int64(100 * (20 + 50*i)),
				Currency:    "RUB",
			}
		} else {
			req = pb.CreateEventRequest{
				Title:       "Concert " + strconv.Itoa(i) + " event",
				Description: "Description " + strconv.Itoa(i),
				Venue:       citys[i],
				EventDate:   time.Date(2027, 5, 2-2*i, 21, 0, 0, 0, time.UTC).Format(time.RFC3339),
				TotalSeats:  0,
				PriceMinor:  int64(100 * (20 + 50*i)),
				Currency:    "RUB",
			}
		}

		resp, err := catalogManager.CreateEvent(ctx, &req)
		require.NoError(t, err)
		publishCatalogFixture(t, ctx, repo, catalogManager, resp.GetEvent().GetId(), resp.GetEvent().GetVersion())
	}

	t.Run("ListOf4Events", func(t *testing.T) {
		req := pb.ListEventsRequest{
			Page:        1,
			PageSize:    4,
			SearchQuery: "",
		}

		resp, err := catalogManager.ListEvents(ctx, &req)
		require.NoError(t, err)
		assert.NotEmpty(t, resp)
		assert.Equal(t, 4, len(resp.Events))
		assert.Equal(t, int32(20), resp.TotalCount)

		var title string
		for i := 0; i < 4; i++ {
			assert.NotEmpty(t, resp.Events[i].Id)
			if i%2 == 0 {
				title = "Concert " + strconv.Itoa(i)
			} else {
				title = "Concert " + strconv.Itoa(i) + " event"
			}
			assert.Equal(t, title, resp.Events[i].Title)
			assert.Equal(t, "Description "+strconv.Itoa(i), resp.Events[i].Description)
			assert.Equal(t, citys[i], resp.Events[i].Venue)
			assert.Equal(t, time.Date(2027, 5, 2-2*i, 21, 0, 0, 0, time.UTC).Format(time.RFC3339), resp.Events[i].EventDate)
			assert.Equal(t, int64(0), resp.Events[i].TotalSeats)
			assert.Equal(t, int64(100*(20+50*i)), resp.Events[i].PriceMinor)
		}
	})

	t.Run("ListOf2Events", func(t *testing.T) {
		req := pb.ListEventsRequest{
			Page:        1,
			PageSize:    2,
			SearchQuery: "",
		}

		resp, err := catalogManager.ListEvents(ctx, &req)
		require.NoError(t, err)
		assert.NotEmpty(t, resp)
		assert.Equal(t, 2, len(resp.Events))
		assert.Equal(t, int32(20), resp.TotalCount)

		assert.NotEmpty(t, resp.Events[0].Id)
		assert.Equal(t, "Concert 0", resp.Events[0].Title)
		assert.Equal(t, "Description 0", resp.Events[0].Description)
		assert.Equal(t, "London", resp.Events[0].Venue)
		assert.Equal(t, time.Date(2027, 5, 2-2*0, 21, 0, 0, 0, time.UTC).Format(time.RFC3339), resp.Events[0].EventDate)
		assert.Equal(t, int64(0), resp.Events[0].TotalSeats)
		assert.Equal(t, int64(100*(20+50*0)), resp.Events[0].PriceMinor)

		assert.NotEmpty(t, resp.Events[1].Id)
		assert.Equal(t, "Concert 1 event", resp.Events[1].Title)
		assert.Equal(t, "Description 1", resp.Events[1].Description)
		assert.Equal(t, "Berlin", resp.Events[1].Venue)
		assert.Equal(t, time.Date(2027, 5, 2-2*1, 21, 0, 0, 0, time.UTC).Format(time.RFC3339), resp.Events[1].EventDate)
		assert.Equal(t, int64(0), resp.Events[1].TotalSeats)
		assert.Equal(t, int64(100*(20+50*1)), resp.Events[1].PriceMinor)

	})

	t.Run("ListOf5EventsWithSearchQuery_FirstPage", func(t *testing.T) {
		req := pb.ListEventsRequest{
			Page:        1,
			PageSize:    5,
			SearchQuery: "event",
		}

		resp, err := catalogManager.ListEvents(ctx, &req)
		require.NoError(t, err)
		assert.NotEmpty(t, resp)
		assert.Equal(t, 5, len(resp.Events))
		assert.Equal(t, int32(10), resp.TotalCount)

		for i := 0; i < 5; i++ {
			assert.NotEmpty(t, resp.Events[i].Id)
			assert.Equal(t, "Concert "+strconv.Itoa(2*i+1)+" event", resp.Events[i].Title)
			assert.Equal(t, "Description "+strconv.Itoa(2*i+1), resp.Events[i].Description)
			assert.Equal(t, citys[2*i+1], resp.Events[i].Venue)
			assert.Equal(t, time.Date(2027, 5, 2-2*(2*i+1), 21, 0, 0, 0, time.UTC).Format(time.RFC3339), resp.Events[i].EventDate)
			assert.Equal(t, int64(0), resp.Events[i].TotalSeats)
			assert.Equal(t, int64(100*(20+50*(2*i+1))), resp.Events[i].PriceMinor)
		}
	})

	t.Run("ListOf5EventsWithSearchQuery_SecondPage", func(t *testing.T) {
		req := pb.ListEventsRequest{
			Page:        2,
			PageSize:    5,
			SearchQuery: "event",
		}

		resp, err := catalogManager.ListEvents(ctx, &req)
		require.NoError(t, err)
		assert.NotEmpty(t, resp)
		assert.Equal(t, 5, len(resp.Events))
		assert.Equal(t, int32(10), resp.TotalCount)

		for i := 0; i < 5; i++ {
			assert.NotEmpty(t, resp.Events[i].Id)
			assert.Equal(t, "Concert "+strconv.Itoa(10+2*i+1)+" event", resp.Events[i].Title)
			assert.Equal(t, "Description "+strconv.Itoa(10+2*i+1), resp.Events[i].Description)
			assert.Equal(t, citys[10+2*i+1], resp.Events[i].Venue)
			assert.Equal(t, time.Date(2027, 5, 2-2*(10+2*i+1), 21, 0, 0, 0, time.UTC).Format(time.RFC3339), resp.Events[i].EventDate)
			assert.Equal(t, int64(0), resp.Events[i].TotalSeats)
			assert.Equal(t, int64(100*(20+50*(10+2*i+1))), resp.Events[i].PriceMinor)
		}
	})

	t.Run("ListOf5EventsWithSearchQuery_Third", func(t *testing.T) {
		req := pb.ListEventsRequest{
			Page:        3,
			PageSize:    5,
			SearchQuery: "event",
		}

		resp, err := catalogManager.ListEvents(ctx, &req)
		require.NoError(t, err)
		assert.NotEmpty(t, resp)
		assert.Equal(t, 0, len(resp.Events))
		assert.Equal(t, int32(10), resp.TotalCount)
	})

	t.Run("ListOf5EventsWithSearchQuery_2", func(t *testing.T) {
		req := pb.ListEventsRequest{
			Page:        1,
			PageSize:    5,
			SearchQuery: "London",
		}

		resp, err := catalogManager.ListEvents(ctx, &req)
		require.NoError(t, err)
		assert.NotEmpty(t, resp)
		assert.Equal(t, 3, len(resp.Events))
		assert.Equal(t, int32(3), resp.TotalCount)

		assert.NotEmpty(t, resp.Events[0].Id)
		assert.Equal(t, "Concert 0", resp.Events[0].Title)
		assert.Equal(t, "Description 0", resp.Events[0].Description)
		assert.Equal(t, citys[0], resp.Events[0].Venue)
		assert.Equal(t, time.Date(2027, 5, 2-2*0, 21, 0, 0, 0, time.UTC).Format(time.RFC3339), resp.Events[0].EventDate)
		assert.Equal(t, int64(0), resp.Events[0].TotalSeats)
		assert.Equal(t, int64(100*(20+50*0)), resp.Events[0].PriceMinor)

		assert.NotEmpty(t, resp.Events[1].Id)
		assert.Equal(t, "Concert 8", resp.Events[1].Title)
		assert.Equal(t, "Description 8", resp.Events[1].Description)
		assert.Equal(t, citys[8], resp.Events[1].Venue)
		assert.Equal(t, time.Date(2027, 5, 2-2*8, 21, 0, 0, 0, time.UTC).Format(time.RFC3339), resp.Events[1].EventDate)
		assert.Equal(t, int64(0), resp.Events[1].TotalSeats)
		assert.Equal(t, int64(100*(20+50*8)), resp.Events[1].PriceMinor)

		assert.NotEmpty(t, resp.Events[2].Id)
		assert.Equal(t, "Concert 18", resp.Events[2].Title)
		assert.Equal(t, "Description 18", resp.Events[2].Description)
		assert.Equal(t, citys[18], resp.Events[2].Venue)
		assert.Equal(t, time.Date(2027, 5, 2-2*18, 21, 0, 0, 0, time.UTC).Format(time.RFC3339), resp.Events[2].EventDate)
		assert.Equal(t, int64(0), resp.Events[2].TotalSeats)
		assert.Equal(t, int64(100*(20+50*18)), resp.Events[2].PriceMinor)

	})

	req = pb.CreateEventRequest{
		Title:       "Cool event 100%",
		Description: "Wonderful event near you",
		Venue:       "Delaware",
		EventDate:   "2027-06-15T21:00:00.000Z",
		TotalSeats:  0,
		PriceMinor:  9999,
		Currency:    "RUB",
	}

	resp, err := catalogManager.CreateEvent(ctx, &req)
	require.NoError(t, err)
	publishCatalogFixture(t, ctx, repo, catalogManager, resp.GetEvent().GetId(), resp.GetEvent().GetVersion())

	t.Run("ChangeSpecialSymbolsInSearchQuery", func(t *testing.T) {

		req := pb.ListEventsRequest{
			Page:        1,
			PageSize:    20,
			SearchQuery: "100%",
		}

		resp, err := catalogManager.ListEvents(ctx, &req)
		require.NoError(t, err)
		assert.NotEmpty(t, resp)
		assert.Equal(t, 1, len(resp.Events))

		assert.NotEmpty(t, resp.Events[0].Id)
		assert.Equal(t, "Cool event 100%", resp.Events[0].Title)
		assert.Equal(t, "Wonderful event near you", resp.Events[0].Description)
		assert.Equal(t, "Delaware", resp.Events[0].Venue)
		assert.Equal(t, "2027-06-15T21:00:00Z", resp.Events[0].EventDate)
		assert.Equal(t, int64(0), resp.Events[0].TotalSeats)
		assert.Equal(t, int64(9999), resp.Events[0].PriceMinor)
	})

	t.Run("SQLIjectionInSeqrchQuery", func(t *testing.T) {

		req := pb.ListEventsRequest{
			Page:        1,
			PageSize:    20,
			SearchQuery: "SELECT * FROM events;",
		}

		resp, err := catalogManager.ListEvents(ctx, &req)
		require.NoError(t, err)
		assert.NotEmpty(t, resp)
		assert.Empty(t, resp.Events)
	})

	t.Run("SQLInjectionAttemptDoesNotBreakTable", func(t *testing.T) {
		req := pb.ListEventsRequest{
			Page:        1,
			PageSize:    20,
			SearchQuery: "'; DROP TABLE events; --",
		}

		resp, err := catalogManager.ListEvents(ctx, &req)
		require.NoError(t, err)
		require.NotNil(t, resp)

		var count int
		err = db.QueryRow(`SELECT COUNT(*) FROM events;`).Scan(&count)
		require.NoError(t, err)
		assert.Equal(t, 21, count)
	})
}
