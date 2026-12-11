package tests

import (
	"context"
	"database/sql"
	"eventix/pkg/helpers"
	"eventix/pkg/session"
	"eventix/proto/auth/pb"
	"eventix/services/auth/internal/authctx"
	"eventix/services/auth/internal/repository"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func integrationSessions(t *testing.T) *session.Store {
	t.Helper()
	client, err := session.OpenRedis(t.Context(), helpers.StartTestRedis(t))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, client.Close()) })
	return session.NewStore(client)
}

func TestGRPCServiceAuth(t *testing.T) {
	db := helpers.StartTestPostgres(t)

	repo := repository.NewPostgresStorage(db, helpers.TestUserEmailCodec(t))
	logger := slog.New(slog.DiscardHandler)
	authManager := newTestAuthManager(t, repo, logger, "test-secret", 15*time.Minute, 7*24*time.Hour, integrationSessions(t))

	ctxReq := context.Background()
	email := "test@example.com"
	password := "testintegrationpassword135"

	t.Run("Register", func(t *testing.T) {
		req := &pb.RegisterRequest{
			Email:    email,
			Password: password,
			Name:     "test user",
		}

		resp, err := authManager.Register(ctxReq, req)
		require.NoError(t, err)
		require.NotEmpty(t, resp.GetVerificationId())

		_, err = authManager.Login(ctxReq, &pb.LoginRequest{Email: email, Password: password})
		require.Equal(t, codes.FailedPrecondition, status.Code(err))
		confirmTestEmail(t, db, authManager, resp.GetVerificationId())
	})

	t.Run("InvalidPasswordForLogin", func(t *testing.T) {
		req := &pb.LoginRequest{
			Email:    email,
			Password: "strongpassword145787",
		}

		resp, err := authManager.Login(ctxReq, req)
		assert.Nil(t, resp)
		require.Error(t, err)
		st, ok := status.FromError(err)
		require.True(t, ok)
		assert.Equal(t, codes.Unauthenticated, st.Code())
		assert.Equal(t, "invalid credentials", st.Message())
	})

	var savedRefreshToken string
	t.Run("Login", func(t *testing.T) {
		req := &pb.LoginRequest{
			Email:    email,
			Password: password,
		}

		resp, err := authManager.Login(ctxReq, req)
		require.NoError(t, err)
		assert.NotEmpty(t, resp.UserId)
		assert.NotEmpty(t, resp.AccessToken)
		assert.NotEmpty(t, resp.RefreshToken)
		assert.NotEmpty(t, resp.ExpiresIn)

		savedRefreshToken = resp.RefreshToken
	})

	t.Run("Logout", func(t *testing.T) {
		req := &pb.LogoutRequest{
			RefreshToken: savedRefreshToken,
		}

		resp, err := authManager.Logout(ctxReq, req)
		require.NoError(t, err)
		assert.True(t, resp.Success)
	})

	t.Run("RefreshTokenRevoke", func(t *testing.T) {
		req := &pb.RefreshTokenRequest{
			RefreshToken: savedRefreshToken,
		}

		_, err := authManager.RefreshToken(ctxReq, req)
		require.Error(t, err)
		st, ok := status.FromError(err)
		require.True(t, ok)
		assert.Equal(t, codes.Unauthenticated, st.Code())
		assert.Equal(t, "session is inactive", st.Message())
	})
}

func TestAuthCreateUser_Error(t *testing.T) {
	db := helpers.StartTestPostgres(t)

	repo := repository.NewPostgresStorage(db, helpers.TestUserEmailCodec(t))
	logger := slog.New(slog.DiscardHandler)
	authManager := newTestAuthManager(t, repo, logger, "test-secret", 15*time.Minute, 7*24*time.Hour, integrationSessions(t))

	ctxReq := context.Background()

	t.Run("RegisterEmailAlreadyExists", func(t *testing.T) {
		req1 := &pb.RegisterRequest{
			Email:    "test@example.com",
			Password: "testintegrationpassword135",
			Name:     "test user",
		}

		first, err := authManager.Register(ctxReq, req1)
		require.NoError(t, err)
		second, err := authManager.Register(ctxReq, req1)
		require.NoError(t, err)
		require.NotEmpty(t, first.GetVerificationId())
		require.NotEmpty(t, second.GetVerificationId())
		assert.NotEqual(t, first.GetVerificationId(), second.GetVerificationId())

		codec := helpers.TestUserEmailCodec(t)
		var users, deliveries int
		require.NoError(t, db.QueryRowContext(t.Context(), `
			SELECT (SELECT count(*) FROM users WHERE email_lookup = $1), (SELECT count(*) FROM auth_outbox)
		`, codec.Lookup(req1.GetEmail())).Scan(&users, &deliveries))
		assert.Equal(t, 1, users)
		assert.Equal(t, 1, deliveries)

		var userID uuid.UUID
		var encrypted []byte
		require.NoError(t, db.QueryRowContext(t.Context(), `
			SELECT id, email_ciphertext FROM users WHERE email_lookup = $1
		`, codec.Lookup(req1.GetEmail())).Scan(&userID, &encrypted))
		assert.NotEqual(t, req1.GetEmail(), string(encrypted))
		email, err := codec.Open(userID, encrypted)
		require.NoError(t, err)
		assert.Equal(t, req1.GetEmail(), email)
	})

	t.Run("RegisterDbError", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		req := &pb.RegisterRequest{
			Email:    "testemail@test.com",
			Password: "passwordvalue125677",
			Name:     "test user",
		}

		resp, err := authManager.Register(ctx, req)
		assert.Nil(t, resp)
		require.Error(t, err)

		st, ok := status.FromError(err)
		require.True(t, ok)
		assert.Equal(t, codes.Internal, st.Code())
		assert.Contains(t, st.Message(), "failed to create account")
	})
}

func TestAuthLogin_UnknownEmail(t *testing.T) {
	db := helpers.StartTestPostgres(t)

	repo := repository.NewPostgresStorage(db, helpers.TestUserEmailCodec(t))
	logger := slog.New(slog.DiscardHandler)
	authManager := newTestAuthManager(t, repo, logger, "test-secret", 15*time.Minute, 7*24*time.Hour, integrationSessions(t))

	ctx := context.Background()

	reqReg := &pb.RegisterRequest{
		Email:    "testemail@test.com",
		Password: "passwordvalue125677",
		Name:     "test user",
	}

	respReg, err := authManager.Register(ctx, reqReg)
	require.NoError(t, err)
	require.NotEmpty(t, respReg.GetVerificationId())

	reqLog := &pb.LoginRequest{
		Email:    "newtestemail@test.com",
		Password: "passwordvalue125677",
	}

	respLog, err := authManager.Login(ctx, reqLog)
	assert.Empty(t, respLog)
	require.Error(t, err)

	st, ok := status.FromError(err)
	require.True(t, ok)
	assert.Equal(t, codes.Unauthenticated, st.Code())
	assert.Equal(t, "invalid credentials", st.Message())
}
func TestAuthGetUserByEmail_Success(t *testing.T) {
	db := helpers.StartTestPostgres(t)

	repo := repository.NewPostgresStorage(db, helpers.TestUserEmailCodec(t))
	ctx := context.Background()

	expectedEmail := "success@test.com"
	passHash := []byte("fake_hash_for_test")
	userID, err := repo.CreateUser(ctx, expectedEmail, "Success User", "user", passHash)
	require.NoError(t, err)
	require.NotEqual(t, uuid.Nil, userID)

	usr, err := repo.GetUserByEmail(ctx, expectedEmail)
	require.NoError(t, err)

	assert.Equal(t, userID, usr.ID)
	assert.Equal(t, expectedEmail, usr.Email)
	assert.Equal(t, passHash, usr.Password)
}

func TestAuthGetUserByID_Success(t *testing.T) {
	db := helpers.StartTestPostgres(t)

	repo := repository.NewPostgresStorage(db, helpers.TestUserEmailCodec(t))
	ctx := context.Background()

	userID, err := repo.CreateUser(ctx, "idtest@test.com", "ID Test User", "user", []byte("hash"))
	require.NoError(t, err)

	usr, err := repo.GetUserByID(ctx, userID)
	require.NoError(t, err)
	assert.Equal(t, userID, usr.ID)
	assert.Equal(t, "idtest@test.com", usr.Email)
}

func TestAuthGetUserByID_NotFound(t *testing.T) {
	db := helpers.StartTestPostgres(t)

	repo := repository.NewPostgresStorage(db, helpers.TestUserEmailCodec(t))
	ctx := context.Background()

	fakeUserID := uuid.New()

	result, err := repo.GetUserByID(ctx, fakeUserID)

	require.ErrorIs(t, err, sql.ErrNoRows)

	assert.Equal(t, uuid.Nil, result.ID)
	assert.Empty(t, result.Email)
	assert.Empty(t, result.Password)

}

func TestAuthRefreshToken(t *testing.T) {
	db := helpers.StartTestPostgres(t)

	repo := repository.NewPostgresStorage(db, helpers.TestUserEmailCodec(t))
	logger := slog.New(slog.DiscardHandler)
	authManager := newTestAuthManager(t, repo, logger, "test-secret", 1*time.Second, 7*24*time.Hour, integrationSessions(t))

	ctx := context.Background()

	t.Run("InvalidRefreshToken", func(t *testing.T) {

		reqRefresh := &pb.RefreshTokenRequest{
			RefreshToken: "asdfdfsfdsfsdf",
		}
		respRefresh, err := authManager.RefreshToken(ctx, reqRefresh)
		assert.Empty(t, respRefresh)
		require.Error(t, err)

		st, ok := status.FromError(err)
		require.True(t, ok)
		assert.Equal(t, codes.Unauthenticated, st.Code())
		assert.Contains(t, st.Message(), "invalid refresh token")
	})

	t.Run("CreateNewAccessToken", func(t *testing.T) {
		reqReg := &pb.RegisterRequest{
			Email:    "testemail2@test.com",
			Password: "passwordvalue125677",
			Name:     "test user",
		}

		respReg := registerAndLogin(t, db, authManager, reqReg)
		assert.NotEmpty(t, respReg.UserId)
		assert.NotEmpty(t, respReg.AccessToken)
		assert.NotEmpty(t, respReg.RefreshToken)
		assert.NotEmpty(t, respReg.ExpiresIn)

		time.Sleep(2 * time.Second)
		reqRefresh := &pb.RefreshTokenRequest{
			RefreshToken: respReg.RefreshToken,
		}
		respRefresh, err := authManager.RefreshToken(ctx, reqRefresh)
		require.NoError(t, err)
		assert.NotEmpty(t, respRefresh.AccessToken)
		assert.NotEqual(t, respRefresh.AccessToken, respReg.AccessToken)
	})
}

func TestAuthRefreshToken_FullFlow(t *testing.T) {
	db := helpers.StartTestPostgres(t)

	repo := repository.NewPostgresStorage(db, helpers.TestUserEmailCodec(t))
	logger := slog.New(slog.DiscardHandler)
	authManager := newTestAuthManager(t, repo, logger, "test-secret", 2*time.Second, 7*24*time.Hour, integrationSessions(t))

	ctx := context.Background()

	reqReg := &pb.RegisterRequest{
		Email:    "refresh@test.com",
		Password: "testpassword123",
		Name:     "Test User",
	}
	respReg := registerAndLogin(t, db, authManager, reqReg)

	oldAccessToken := respReg.AccessToken

	time.Sleep(3 * time.Second)

	reqRefresh := &pb.RefreshTokenRequest{
		RefreshToken: respReg.RefreshToken,
	}
	respRefresh, err := authManager.RefreshToken(ctx, reqRefresh)
	require.NoError(t, err)
	assert.NotEmpty(t, respRefresh.AccessToken)
	assert.NotEqual(t, oldAccessToken, respRefresh.AccessToken)
}

func TestAuthValidateToken_FullFlow(t *testing.T) {
	db := helpers.StartTestPostgres(t)

	repo := repository.NewPostgresStorage(db, helpers.TestUserEmailCodec(t))
	logger := slog.New(slog.DiscardHandler)
	authManager := newTestAuthManager(t, repo, logger, "test-secret", 2*time.Second, 7*24*time.Hour, integrationSessions(t))

	ctx := context.Background()

	reqReg := &pb.RegisterRequest{
		Email:    "validate@test.com",
		Password: "testpassword1233112",
		Name:     "Test User",
	}
	respReg := registerAndLogin(t, db, authManager, reqReg)

	reqVal := &pb.ValidateTokenRequest{Token: respReg.AccessToken}
	respVal, err := authManager.ValidateToken(ctx, reqVal)

	require.NoError(t, err)
	assert.True(t, respVal.IsValid)
	assert.Equal(t, respReg.UserId, respVal.UserId)
	assert.Equal(t, "validate@test.com", respVal.Email)
	assert.Equal(t, "user", respVal.Role)

	oldAccessToken := respReg.AccessToken
	validateReq := &pb.ValidateTokenRequest{
		Token: respReg.AccessToken,
	}
	respValidate, err := authManager.ValidateToken(ctx, validateReq)
	require.NoError(t, err)
	assert.True(t, respValidate.IsValid)
	time.Sleep(5 * time.Second)

	validateReq = &pb.ValidateTokenRequest{
		Token: oldAccessToken,
	}
	respValidate, err = authManager.ValidateToken(ctx, validateReq)
	require.Error(t, err)
	assert.Nil(t, respValidate)
	st, ok := status.FromError(err)
	require.True(t, ok)
	assert.Equal(t, codes.Unauthenticated, st.Code())
	assert.Equal(t, "invalid refresh token", st.Message())

	_, err = authManager.Logout(ctx, &pb.LogoutRequest{RefreshToken: respReg.RefreshToken})
	require.NoError(t, err)

	validateReq = &pb.ValidateTokenRequest{
		Token: respReg.RefreshToken,
	}
	respValidate, err = authManager.ValidateToken(ctx, validateReq)
	require.Error(t, err)
	assert.Nil(t, respValidate)
	st, ok = status.FromError(err)
	require.True(t, ok)
	assert.Equal(t, codes.Unauthenticated, st.Code())
	assert.Equal(t, "session is inactive", st.Message())
}

func TestAuthValidateToken_WrongSecret(t *testing.T) {
	db := helpers.StartTestPostgres(t)

	repo := repository.NewPostgresStorage(db, helpers.TestUserEmailCodec(t))
	logger := slog.New(slog.DiscardHandler)
	manager := newTestAuthManager(t, repo, logger, "test-secret", 15*time.Minute, 7*24*time.Hour, integrationSessions(t))
	ctx := context.Background()

	_, err := repo.CreateUser(ctx, "wrongsecret@test.com", "Test", "user", []byte("hash"))
	require.NoError(t, err)

	badToken := helpers.IssueTestTokens(t, uuid.New(), "user", "wrong-secret", time.Minute, time.Hour).Access

	req := &pb.ValidateTokenRequest{Token: badToken}
	resp, err := manager.ValidateToken(ctx, req)

	require.Error(t, err)
	assert.Nil(t, resp)
	st, ok := status.FromError(err)
	require.True(t, ok)
	assert.Equal(t, codes.Unauthenticated, st.Code())
}

func TestAuthValidateToken_RefreshSessionNotInRedis(t *testing.T) {
	db := helpers.StartTestPostgres(t)

	repo := repository.NewPostgresStorage(db, helpers.TestUserEmailCodec(t))
	logger := slog.New(slog.DiscardHandler)
	manager := newTestAuthManager(t, repo, logger, "test-secret", 15*time.Minute, 7*24*time.Hour, integrationSessions(t))
	ctx := context.Background()

	userID, err := repo.CreateUser(ctx, "notindb@test.com", "Test", "user", []byte("hash"))
	require.NoError(t, err)

	refreshToken := helpers.IssueTestTokens(t, userID, "user", "test-secret", time.Minute, time.Hour).Refresh

	req := &pb.ValidateTokenRequest{Token: refreshToken}
	resp, err := manager.ValidateToken(ctx, req)

	require.Error(t, err)
	assert.Nil(t, resp)
	st, ok := status.FromError(err)
	require.True(t, ok)
	assert.Equal(t, codes.Unauthenticated, st.Code())
	assert.Equal(t, "session is inactive", st.Message())
}

func TestAuthGetMe_Success(t *testing.T) {
	db := helpers.StartTestPostgres(t)

	repo := repository.NewPostgresStorage(db, helpers.TestUserEmailCodec(t))
	logger := slog.New(slog.DiscardHandler)
	authManager := newTestAuthManager(t, repo, logger, "test-secret", 15*time.Minute, 7*24*time.Hour, integrationSessions(t))

	ctxReq := context.Background()
	email := "test@example.com"
	password := "testintegrationpassword135"
	name := "username"

	registerReq := &pb.RegisterRequest{
		Email:    email,
		Password: password,
		Name:     name,
	}

	registerResp := registerAndLogin(t, db, authManager, registerReq)
	require.NotNil(t, registerResp)

	userID, err := uuid.Parse(registerResp.UserId)
	require.NoError(t, err)
	ctxReq = authctx.WithUserID(ctxReq, userID)
	getMeResp, err := authManager.GetMe(ctxReq, &pb.GetMeRequest{})
	require.NoError(t, err)
	require.NotNil(t, getMeResp)

	assert.Equal(t, registerResp.UserId, getMeResp.UserId)
	assert.Equal(t, email, getMeResp.Email)
	assert.Equal(t, name, getMeResp.Name)
	assert.Equal(t, "user", getMeResp.Role)

	createdAt, err := time.Parse(time.RFC3339, getMeResp.CreatedAt)
	require.NoError(t, err)
	assert.False(t, createdAt.IsZero())
}

func TestAuthGetMe_Errors(t *testing.T) {
	db := helpers.StartTestPostgres(t)

	repo := repository.NewPostgresStorage(db, helpers.TestUserEmailCodec(t))
	logger := slog.New(slog.DiscardHandler)
	authManager := newTestAuthManager(t, repo, logger, "test-secret", 15*time.Minute, 7*24*time.Hour, integrationSessions(t))

	ctxReq := context.Background()

	ctxReq = authctx.WithUserID(ctxReq, uuid.New())
	resp, err := authManager.GetMe(ctxReq, &pb.GetMeRequest{})
	require.Error(t, err)
	require.Nil(t, resp)

	st, ok := status.FromError(err)
	require.True(t, ok)
	assert.Equal(t, codes.NotFound, st.Code())
	assert.Equal(t, "user not found", st.Message())
}
