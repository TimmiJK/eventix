package tests

import (
	"database/sql"
	"eventix/pkg/emailverification"
	"eventix/pkg/helpers"
	"eventix/pkg/session"
	"eventix/proto/auth/pb"
	"eventix/services/auth/internal/repository"
	auth "eventix/services/auth/internal/service"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newTestAuthManager(
	t *testing.T, repo repository.Repository, logger *slog.Logger, secret string,
	accessTTL, refreshTTL time.Duration, sessions session.SessionStore,
) *auth.AuthManager {
	t.Helper()
	key, err := emailverification.ParseKey(helpers.TestEmailHMACKey)
	require.NoError(t, err)
	return auth.NewAuthManager(repo, logger, secret, accessTTL, refreshTTL, sessions, key, helpers.TestEmailCodec(t))
}

func confirmTestEmail(t *testing.T, db *sql.DB, manager *auth.AuthManager, id string) {
	t.Helper()
	response, err := manager.VerifyEmail(t.Context(), &pb.VerifyEmailRequest{
		VerificationId: id, Code: helpers.ReadTestVerificationCode(t, db, id),
	})
	require.NoError(t, err)
	require.True(t, response.GetVerified())
}

func registerAndLogin(t *testing.T, db *sql.DB, manager *auth.AuthManager, req *pb.RegisterRequest) *pb.LoginResponse {
	t.Helper()
	registered, err := manager.Register(t.Context(), req)
	require.NoError(t, err)
	confirmTestEmail(t, db, manager, registered.GetVerificationId())
	loggedIn, err := manager.Login(t.Context(), &pb.LoginRequest{Email: req.GetEmail(), Password: req.GetPassword()})
	require.NoError(t, err)
	return loggedIn
}

func TestEmailVerification(t *testing.T) {
	db := helpers.StartTestPostgres(t)
	manager := newTestAuthManager(t, repository.NewPostgresStorage(db, helpers.TestUserEmailCodec(t)),
		slog.New(slog.DiscardHandler), "test-secret", time.Minute, time.Hour, &mockSessions{})
	register := func(t *testing.T, email string) string {
		t.Helper()
		resp, err := manager.Register(t.Context(), &pb.RegisterRequest{
			Email: email, Name: "Test User", Password: "strongpassword123",
		})
		require.NoError(t, err)
		require.NotEmpty(t, resp.GetVerificationId())
		return resp.GetVerificationId()
	}
	verify := func(t *testing.T, id, code string) bool {
		t.Helper()
		resp, err := manager.VerifyEmail(t.Context(), &pb.VerifyEmailRequest{VerificationId: id, Code: code})
		require.NoError(t, err)
		return resp.GetVerified()
	}

	t.Run("ConcurrentVerificationConsumesCodeOnce", func(t *testing.T) {
		const email = "concurrent@example.test"
		id := register(t, email)
		code := helpers.ReadTestVerificationCode(t, db, id)
		type result struct {
			verified bool
			err      error
		}
		start := make(chan struct{})
		results := make(chan result, 2)
		for range 2 {
			go func() {
				<-start
				resp, err := manager.VerifyEmail(t.Context(), &pb.VerifyEmailRequest{VerificationId: id, Code: code})
				results <- result{resp.GetVerified(), err}
			}()
		}
		close(start)
		first, second := <-results, <-results
		require.NoError(t, first.err)
		require.NoError(t, second.err)
		assert.NotEqual(t, first.verified, second.verified)
		assert.False(t, verify(t, id, code))

		var verified, cleared bool
		require.NoError(t, db.QueryRowContext(t.Context(), `
			SELECT u.email_verified_at IS NOT NULL, v.code_mac IS NULL
			FROM users u JOIN email_verifications v ON v.user_id = u.id WHERE v.id = $1
		`, id).Scan(&verified, &cleared))
		assert.True(t, verified)
		assert.True(t, cleared)
	})

	t.Run("ExpiresAndLimitsAttempts", func(t *testing.T) {
		expired := register(t, "expired@example.test")
		_, err := db.ExecContext(t.Context(), `UPDATE email_verifications SET expires_at = now() WHERE id = $1`, expired)
		require.NoError(t, err)
		assert.False(t, verify(t, expired, helpers.ReadTestVerificationCode(t, db, expired)))

		id := register(t, "attempts@example.test")
		code := helpers.ReadTestVerificationCode(t, db, id)
		wrong := "000000"
		if wrong == code {
			wrong = "000001"
		}
		for range 5 {
			assert.False(t, verify(t, id, wrong))
		}
		assert.False(t, verify(t, id, code))
		var attempts int
		require.NoError(t, db.QueryRowContext(t.Context(),
			`SELECT attempts FROM email_verifications WHERE id = $1`, id).Scan(&attempts))
		assert.Equal(t, 5, attempts)
	})

	t.Run("ResendHonorsCooldownAndRotatesCode", func(t *testing.T) {
		id := register(t, "resend@example.test")
		old := helpers.ReadTestVerificationCode(t, db, id)
		resend := func() {
			t.Helper()
			resp, err := manager.ResendVerification(t.Context(), &pb.ResendVerificationRequest{VerificationId: id})
			require.NoError(t, err)
			assert.True(t, resp.GetAccepted())
		}
		count := func() int {
			t.Helper()
			var total int
			require.NoError(t, db.QueryRowContext(t.Context(),
				`SELECT count(*) FROM auth_outbox WHERE verification_id = $1`, id).Scan(&total))
			return total
		}
		resend()
		require.Equal(t, 1, count())
		_, err := db.ExecContext(t.Context(), `
			UPDATE email_verifications SET issued_at = now() - interval '61 seconds' WHERE id = $1
		`, id)
		require.NoError(t, err)

		// If a random code matches the current one, the repository leaves it in place.
		for range 5 {
			resend()
			if count() == 2 {
				break
			}
		}
		require.Equal(t, 2, count())
		resend()
		require.Equal(t, 2, count())
		current := helpers.ReadTestVerificationCode(t, db, id)
		require.NotEqual(t, old, current)
		assert.False(t, verify(t, id, old))
		assert.True(t, verify(t, id, current))
	})
}
