package tests

import (
	"eventix/pkg/helpers"
	"eventix/pkg/session"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSessionStore_ConcurrentRotationAndRevocation(t *testing.T) {
	client, err := session.OpenRedis(t.Context(), helpers.StartTestRedis(t))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, client.Close()) })
	store := session.NewStore(client)

	userID, sid, refreshID := uuid.New(), uuid.New(), uuid.New()
	now := time.Now().UTC()
	expiresAt := now.Add(time.Minute)
	require.NoError(t, store.Create(t.Context(), userID, sid, refreshID, now, expiresAt))
	require.NoError(t, store.RequireActive(t.Context(), userID, sid))

	type result struct {
		id  uuid.UUID
		err error
	}
	start := make(chan struct{})
	results := make(chan result, 2)
	for range 2 {
		go func() {
			<-start
			nextID := uuid.New()
			err := store.ChangeRefresh(t.Context(), userID, sid, refreshID, nextID)
			results <- result{nextID, err}
		}()
	}
	close(start)
	winner, loser := <-results, <-results
	if winner.err != nil {
		winner, loser = loser, winner
	}
	require.NoError(t, winner.err)
	require.ErrorIs(t, loser.err, session.ErrInactive)
	require.ErrorIs(t, store.RequireRefresh(t.Context(), userID, sid, refreshID), session.ErrInactive)
	require.NoError(t, store.RequireRefresh(t.Context(), userID, sid, winner.id))

	expiry, err := client.Do(t.Context(), "HPEXPIRETIME", "auth:sessions:"+userID.String(),
		"FIELDS", 1, sid.String()).Slice()
	require.NoError(t, err)
	assert.Equal(t, []any{expiresAt.UnixMilli()}, expiry)

	require.NoError(t, store.Revoke(t.Context(), uuid.New(), sid))
	require.NoError(t, store.RequireActive(t.Context(), userID, sid))
	require.NoError(t, store.Revoke(t.Context(), userID, sid))
	require.NoError(t, store.Revoke(t.Context(), userID, sid))
	assert.ErrorIs(t, store.RequireActive(t.Context(), userID, sid), session.ErrInactive)
	assert.ErrorIs(t, store.RequireRefresh(t.Context(), userID, sid, winner.id), session.ErrInactive)
}
