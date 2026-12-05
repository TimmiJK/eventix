package tests

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	pb "eventix/proto/auth/pb"
	"eventix/services/auth/internal/authctx"
	"eventix/services/auth/internal/models"
	"eventix/services/auth/internal/repository"
	auth "eventix/services/auth/internal/service"
	"fmt"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/argon2"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestAuthManager_Login_RepositoryAndPasswordFailures(t *testing.T) {
	for _, tt := range []struct {
		name    string
		user    models.User
		repoErr error
		code    codes.Code
		message string
	}{
		{"unknown user", models.User{}, fmt.Errorf("load user: %w", sql.ErrNoRows), codes.Unauthenticated, "invalid credentials"},
		{"invalid stored hash", models.User{Password: []byte{1, 2}}, nil, codes.Unauthenticated, "invalid credentials"},
		{"database failure", models.User{}, errors.New("database unavailable"), codes.Internal, "failed to log in"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			repo := &MockRepository{MockGetUserByEmail: func(context.Context, string) (models.User, error) {
				return tt.user, tt.repoErr
			}}
			manager := auth.NewAuthManager(repo, slog.New(slog.DiscardHandler), "test-secret", time.Minute, time.Hour, &mockSessions{})

			resp, err := manager.Login(context.Background(), &pb.LoginRequest{
				Email: "test@example.com", Password: "wrongpassword123",
			})
			require.Error(t, err)
			assert.Nil(t, resp)
			assert.Equal(t, tt.code, status.Code(err))
			assert.Equal(t, tt.message, status.Convert(err).Message())
		})
	}
}

type MockRepository struct {
	repository.Repository
	MockCreateUser     func(ctx context.Context, email string, name string, password []byte) (uuid.UUID, error)
	MockGetUserByEmail func(ctx context.Context, email string) (models.User, error)
	MockGetUserByID    func(ctx context.Context, userID uuid.UUID) (models.User, error)
}

func (m *MockRepository) CreateUser(ctx context.Context, email, name string, role string, password []byte) (uuid.UUID, error) {
	return m.MockCreateUser(ctx, email, name, password)
}
func (m *MockRepository) GetUserByEmail(ctx context.Context, email string) (models.User, error) {
	return m.MockGetUserByEmail(ctx, email)
}
func (m *MockRepository) GetUserByID(ctx context.Context, userID uuid.UUID) (models.User, error) {
	return m.MockGetUserByID(ctx, userID)
}

func TestAuthManager_Register(t *testing.T) {
	mockRepo := &MockRepository{
		MockCreateUser: func(ctx context.Context, email, name string, password []byte) (uuid.UUID, error) {
			return uuid.New(), nil
		},
	}

	logger := slog.New(slog.DiscardHandler)
	manager := auth.NewAuthManager(mockRepo, logger, "test-secret", 15*time.Minute, 7*24*time.Hour, &mockSessions{createErr: errors.New("Redis unavailable")})

	t.Run("InvalidEmail", func(t *testing.T) {
		tests := []struct {
			name    string
			email   string
			message string
		}{
			{"EmptyEmail", "", "invalid email format"},
			{"InvalidEmailFormat_1", "sasassadafdsfsg", "invalid email format"},
			{"InvalidEmailFormat_2", "saas.com", "invalid email format"},
			{"InvalidEmailFormat_3", "saas@.com", "invalid email format"},
			{"InvalidEmailFormat_4", "saas@com", "invalid email format"},
			{"InvalidEmailFormat_5", "@.", "invalid email format"},
			{"InvalidEmailFormat_6", "a@b.c", "invalid email format"},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				req := &pb.RegisterRequest{
					Email:    tt.email,
					Password: "wrongpassword123",
					Name:     "TestUser",
				}
				resp, err := manager.Register(context.Background(), req)
				assert.Nil(t, resp)
				require.Error(t, err)
				st, ok := status.FromError(err)
				require.True(t, ok)
				assert.Equal(t, codes.InvalidArgument, st.Code())
				assert.Equal(t, tt.message, st.Message())
			})
		}
	})

	t.Run("InvalidPassword", func(t *testing.T) {
		tests := []struct {
			name     string
			password string
			message  string
		}{
			{"EmptyPassword", "", "password must be at least 10 characters"},
			{"Length_8Symbols", "password", "password must be at least 10 characters"},
			{"Length_1Symbol", "a", "password must be at least 10 characters"},
			{"Length_9Symbols", "123456789", "password must be at least 10 characters"},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				req := &pb.RegisterRequest{
					Email:    "testemail@test.com",
					Password: tt.password,
					Name:     "TestUser",
				}
				resp, err := manager.Register(context.Background(), req)
				assert.Nil(t, resp)
				require.Error(t, err)
				st, ok := status.FromError(err)
				require.True(t, ok)
				assert.Equal(t, codes.InvalidArgument, st.Code())
				assert.Equal(t, tt.message, st.Message())
			})
		}
	})

	t.Run("EmptyName", func(t *testing.T) {
		req := &pb.RegisterRequest{
			Email:    "testemail@test.com",
			Password: "strongpassword1255",
			Name:     "",
		}
		resp, err := manager.Register(context.Background(), req)
		assert.Nil(t, resp)
		require.Error(t, err)
		st, ok := status.FromError(err)
		require.True(t, ok)
		assert.Equal(t, codes.InvalidArgument, st.Code())
		assert.Equal(t, "name is required", st.Message())
	})

	t.Run("SessionStorageUnavailable", func(t *testing.T) {
		req := &pb.RegisterRequest{
			Email:    "testemail@test.com",
			Password: "strongpassword1255",
			Name:     "Test",
		}
		resp, err := manager.Register(context.Background(), req)
		assert.Nil(t, resp)
		require.Error(t, err)
		st, ok := status.FromError(err)
		require.True(t, ok)
		assert.Equal(t, codes.Unavailable, st.Code())
		assert.Equal(t, "session storage unavailable", st.Message())
	})
}

func TestAuthManager_Register_ValidPassword_10Symbols(t *testing.T) {
	mockRepo := &MockRepository{
		MockCreateUser: func(ctx context.Context, email, name string, password []byte) (uuid.UUID, error) {
			return uuid.New(), nil
		},
	}

	logger := slog.New(slog.DiscardHandler)
	manager := auth.NewAuthManager(mockRepo, logger, "test-secret", 15*time.Minute, 7*24*time.Hour, &mockSessions{})

	req := &pb.RegisterRequest{
		Email:    "testemail@test.com",
		Password: "1234567890",
		Name:     "TestUser",
	}
	resp, err := manager.Register(context.Background(), req)
	assert.NotEmpty(t, resp)
	require.NoError(t, err)
}

func TestAuthManager_Register_Success(t *testing.T) {
	expectedID := uuid.New()
	mockRepo := &MockRepository{
		MockCreateUser: func(ctx context.Context, email, name string, password []byte) (uuid.UUID, error) {
			return expectedID, nil
		},
	}

	logger := slog.New(slog.DiscardHandler)
	manager := auth.NewAuthManager(mockRepo, logger, "test-secret", 15*time.Minute, 7*24*time.Hour, &mockSessions{})

	req := &pb.RegisterRequest{
		Email:    "test@example.com",
		Password: "strongpassword123",
		Name:     "Test User",
	}

	resp, err := manager.Register(context.Background(), req)

	require.NoError(t, err)
	require.NotNil(t, resp)
	assert.Equal(t, expectedID.String(), resp.UserId)
	assert.NotEmpty(t, resp.AccessToken)
	assert.NotEmpty(t, resp.RefreshToken)
	assert.Equal(t, int64(900), resp.ExpiresIn)
}

func TestAuthManager_Login(t *testing.T) {
	mockRepo := &MockRepository{
		MockGetUserByEmail: func(ctx context.Context, email string) (models.User, error) {
			return models.User{
				ID:       uuid.New(),
				Email:    "test@example.com",
				Password: []byte("wrong_hash"),
			}, nil
		},
	}

	logger := slog.New(slog.DiscardHandler)
	manager := auth.NewAuthManager(mockRepo, logger, "test-secret", 15*time.Minute, 7*24*time.Hour, &mockSessions{})

	t.Run("EmptyFields", func(t *testing.T) {
		tests := []struct {
			name     string
			email    string
			password string
			message  string
		}{
			{"EmptyEmail", "", "wrongpassword123", "invalid credentials"},
			{"EmptyPassword", "test@example.com", "", "invalid credentials"},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				req := &pb.LoginRequest{
					Email:    tt.email,
					Password: tt.password,
				}
				resp, err := manager.Login(context.Background(), req)
				assert.Nil(t, resp)
				require.Error(t, err)
				st, ok := status.FromError(err)
				require.True(t, ok)
				assert.Equal(t, codes.Unauthenticated, st.Code())
				assert.Equal(t, tt.message, st.Message())
			})
		}
	})

	t.Run("InvalidPassword", func(t *testing.T) {
		req := &pb.LoginRequest{
			Email:    "test@example.com",
			Password: "wrongpassword123",
		}
		resp, err := manager.Login(context.Background(), req)
		assert.Nil(t, resp)
		require.Error(t, err)
		st, ok := status.FromError(err)
		require.True(t, ok)
		assert.Equal(t, codes.Unauthenticated, st.Code())
		assert.Equal(t, "invalid credentials", st.Message())
	})
}

func TestAuthManager_Login_Success(t *testing.T) {
	userID := uuid.New()
	salt := make([]byte, 8)
	rand.Read(salt)
	hashedPass := argon2.IDKey([]byte("strongpassword123"), salt, 1, 64*1024, 4, 32)
	storedPass := append(salt, hashedPass...)

	mockRepo := &MockRepository{
		MockGetUserByEmail: func(ctx context.Context, email string) (models.User, error) {
			return models.User{
				ID:       userID,
				Email:    "test@example.com",
				Password: storedPass,
			}, nil
		},
	}

	logger := slog.New(slog.DiscardHandler)
	manager := auth.NewAuthManager(mockRepo, logger, "test-secret", 15*time.Minute, 7*24*time.Hour, &mockSessions{})

	req := &pb.LoginRequest{
		Email:    "test@example.com",
		Password: "strongpassword123",
	}

	resp, err := manager.Login(context.Background(), req)

	require.NoError(t, err)
	require.NotNil(t, resp)
	assert.Equal(t, userID.String(), resp.UserId)
	assert.NotEmpty(t, resp.AccessToken)
	assert.NotEmpty(t, resp.RefreshToken)
}

func TestAuthManager_GetMe_Success(t *testing.T) {
	userID := uuid.New()
	mockRepo := &MockRepository{
		MockGetUserByID: func(ctx context.Context, id uuid.UUID) (models.User, error) {
			return models.User{
				ID:        id,
				Email:     "example@tt.com",
				Name:      "user",
				Role:      "user",
				CreatedAt: time.Date(2026, 05, 05, 21, 0, 0, 0, time.UTC),
			}, nil
		},
	}

	logger := slog.New(slog.DiscardHandler)
	manager := auth.NewAuthManager(mockRepo, logger, "test-secret", 15*time.Minute, 7*24*time.Hour, &mockSessions{})

	ctx := authctx.WithUserID(context.Background(), userID)
	resp, err := manager.GetMe(ctx, &pb.GetMeRequest{})
	require.NoError(t, err)
	require.NotNil(t, resp)

	assert.Equal(t, userID.String(), resp.UserId)
	assert.Equal(t, "example@tt.com", resp.Email)
	assert.Equal(t, "user", resp.Name)
	assert.Equal(t, "user", resp.Role)
	assert.Equal(t, "2026-05-05T21:00:00Z", resp.CreatedAt)
}

func TestAuthManager_GetMe_Error(t *testing.T) {
	mockRepo := &MockRepository{
		MockGetUserByID: func(ctx context.Context, id uuid.UUID) (models.User, error) {
			return models.User{}, errors.New("can't get user")
		},
	}

	logger := slog.New(slog.DiscardHandler)
	manager := auth.NewAuthManager(mockRepo, logger, "test-secret", 15*time.Minute, 7*24*time.Hour, &mockSessions{})

	t.Run("Unauthenticated", func(t *testing.T) {
		manager := auth.NewAuthManager(&MockRepository{}, logger, "test-secret", 15*time.Minute, 7*24*time.Hour, &mockSessions{})

		resp, err := manager.GetMe(context.Background(), &pb.GetMeRequest{})
		require.Error(t, err)
		require.Nil(t, resp)

		st, ok := status.FromError(err)
		require.True(t, ok)
		assert.Equal(t, codes.Unauthenticated, st.Code())
		assert.Equal(t, "authentication required", st.Message())
	})

	t.Run("DBError_InternalError", func(t *testing.T) {
		ctx := authctx.WithUserID(context.Background(), uuid.New())
		resp, err := manager.GetMe(ctx, &pb.GetMeRequest{})
		require.Error(t, err)
		require.Empty(t, resp)

		st, ok := status.FromError(err)
		require.True(t, ok)
		assert.Equal(t, codes.Internal, st.Code())
		assert.Equal(t, "failed to get user", st.Message())
	})

	t.Run("DBError_UserNotFound", func(t *testing.T) {
		mockRepo := &MockRepository{
			MockGetUserByID: func(ctx context.Context, id uuid.UUID) (models.User, error) {
				return models.User{}, sql.ErrNoRows
			},
		}

		logger := slog.New(slog.DiscardHandler)
		manager := auth.NewAuthManager(mockRepo, logger, "test-secret", 15*time.Minute, 7*24*time.Hour, &mockSessions{})
		ctx := authctx.WithUserID(context.Background(), uuid.New())
		resp, err := manager.GetMe(ctx, &pb.GetMeRequest{})
		require.Error(t, err)
		require.Empty(t, resp)

		st, ok := status.FromError(err)
		require.True(t, ok)
		assert.Equal(t, codes.NotFound, st.Code())
		assert.Equal(t, "user not found", st.Message())
	})
}
