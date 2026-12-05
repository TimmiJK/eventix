package session

import (
	"context"
	"errors"
	jwtTokens "eventix/pkg/jwt"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

type SessionStore interface {
	Create(context.Context, uuid.UUID, uuid.UUID, uuid.UUID, time.Time, time.Time) error
	RequireActive(context.Context, uuid.UUID, uuid.UUID) error
	RequireRefresh(context.Context, uuid.UUID, uuid.UUID, uuid.UUID) error
	ChangeRefresh(context.Context, uuid.UUID, uuid.UUID, uuid.UUID, uuid.UUID) error
	Revoke(context.Context, uuid.UUID, uuid.UUID) error
	List(context.Context, uuid.UUID) ([]Entry, error)
}

var (
	ErrInactive      = errors.New("session or refresh token is no longer active")
	ErrLimit         = errors.New("active session limit reached")
	ErrInvalidAccess = errors.New("invalid access token")
)

type Store struct {
	client *redis.Client
}

type Entry struct {
	ID              uuid.UUID
	CreatedAtUnixMS int64
}

func NewStore(client *redis.Client) *Store {
	return &Store{client: client}
}

func userKey(userID uuid.UUID) string {
	return "auth:sessions:" + userID.String()
}

var createSession = redis.NewScript(
	`
    if redis.call('HLEN', KEYS[1]) >= tonumber(ARGV[4]) then
        return 0
    end

    return redis.call('HSETEX', KEYS[1], 'FNX', 'PXAT', ARGV[3],
                      'FIELDS', 1, ARGV[1], ARGV[2])
	`,
)

func (s *Store) Create(ctx context.Context, userID, sid, refreshID uuid.UUID, createdAt, expiresAt time.Time) error {
	value := fmt.Sprintf("%s|%d", refreshID, createdAt.UnixMilli())
	created, err := createSession.Run(ctx, s.client, []string{userKey(userID)}, sid.String(), value, expiresAt.UnixMilli(), 20).Int64()
	if err != nil {
		return err
	}

	if created != 1 {
		return ErrLimit
	}

	return nil
}

func (s *Store) RequireActive(ctx context.Context, userID, sid uuid.UUID) error {
	active, err := s.client.HExists(ctx, userKey(userID), sid.String()).Result()
	if err != nil {
		return err
	}

	if !active {
		return ErrInactive
	}

	return nil
}

func (s *Store) RequireRefresh(ctx context.Context, userID, sid, refreshID uuid.UUID) error {
	value, err := s.client.HGet(ctx, userKey(userID), sid.String()).Result()
	if errors.Is(err, redis.Nil) {
		return ErrInactive
	}
	if err != nil {
		return err
	}

	current, _, ok := strings.Cut(value, "|")
	if !ok || current != refreshID.String() {
		return ErrInactive
	}

	return nil
}

var changeRefresh = redis.NewScript(
	`
    local value = redis.call('HGET', KEYS[1], ARGV[1])
    if not value then
        return 0
    end

    local current, createdAt = string.match(value, '^([^|]+)|(.+)$')
    if current ~= ARGV[2] then
        return 0
    end

    if ARGV[3] == '' then
        return redis.call('HDEL', KEYS[1], ARGV[1])
    end

    return redis.call('HSETEX', KEYS[1], 'FXX', 'KEEPTTL',
                      'FIELDS', 1, ARGV[1], ARGV[3] .. '|' .. createdAt)
	`,
)

func (s *Store) ChangeRefresh(ctx context.Context, userID, sid, oldID, newID uuid.UUID) error {
	next := ""
	if newID != uuid.Nil {
		next = newID.String()
	}

	changed, err := changeRefresh.Run(ctx, s.client, []string{userKey(userID)}, sid.String(), oldID.String(), next).Int64()
	if err != nil {
		return err
	}
	if changed != 1 {
		return ErrInactive
	}

	return nil
}

func (s *Store) Revoke(ctx context.Context, userID, sid uuid.UUID) error {
	return s.client.HDel(ctx, userKey(userID), sid.String()).Err()
}

func (s *Store) List(ctx context.Context, userID uuid.UUID) ([]Entry, error) {
	values, err := s.client.HGetAll(ctx, userKey(userID)).Result()
	if err != nil {
		return nil, err
	}

	result := make([]Entry, 0, len(values))
	for rawID, value := range values {
		id, idErr := uuid.Parse(rawID)
		_, rawCreatedAt, ok := strings.Cut(value, "|")
		createdAt, dateErr := strconv.ParseInt(rawCreatedAt, 10, 64)
		if idErr != nil || id == uuid.Nil || !ok || dateErr != nil {
			return nil, errors.New("invalid session record")
		}

		result = append(result, Entry{ID: id, CreatedAtUnixMS: createdAt})
	}

	sort.Slice(result, func(i, j int) bool {
		if result[i].CreatedAtUnixMS == result[j].CreatedAtUnixMS {
			return result[i].ID.String() < result[j].ID.String()
		}
		return result[i].CreatedAtUnixMS > result[j].CreatedAtUnixMS
	})

	return result, nil
}

func (s *Store) Check(ctx context.Context) error {
	owner, sid := uuid.New(), uuid.New()
	currentID, nextID := uuid.New(), uuid.New()
	now := time.Now().UTC()

	if err := s.Create(ctx, owner, sid, currentID, now, now.Add(15*time.Second)); err != nil {
		return fmt.Errorf("create session probe: %w", err)
	}
	if err := s.RequireActive(ctx, owner, sid); err != nil {
		return fmt.Errorf("read active session probe: %w", err)
	}
	if err := s.ChangeRefresh(ctx, owner, sid, currentID, nextID); err != nil {
		return fmt.Errorf("rotate session probe: %w", err)
	}
	if _, err := s.List(ctx, owner); err != nil {
		return fmt.Errorf("list session probe: %w", err)
	}
	if err := s.Revoke(ctx, owner, sid); err != nil {
		return fmt.Errorf("revoke session probe: %w", err)
	}

	return nil
}

type ActiveReader interface {
	RequireActive(context.Context, uuid.UUID, uuid.UUID) error
}

func VerifyAccess(ctx context.Context, store ActiveReader, raw, secret string) (*jwtTokens.AccessClaims, uuid.UUID, error) {
	claims, err := jwtTokens.ValidateAccessToken(raw, secret)
	if err != nil {
		return nil, uuid.Nil, ErrInvalidAccess
	}

	userID, userErr := uuid.Parse(claims.UserID)
	sid, sidErr := uuid.Parse(claims.SessionID)
	if userErr != nil || sidErr != nil || userID == uuid.Nil || sid == uuid.Nil || claims.Subject != userID.String() {
		return nil, uuid.Nil, ErrInvalidAccess
	}

	if err := store.RequireActive(ctx, userID, sid); err != nil {
		return nil, uuid.Nil, err
	}

	return claims, userID, nil
}
