package auth

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"regexp"
	"strings"
	"time"

	"eventix/pkg/emailverification"
	jwtTokens "eventix/pkg/jwt"
	"eventix/pkg/session"
	pb "eventix/proto/auth/pb"

	"eventix/services/auth/internal/authctx"
	"eventix/services/auth/internal/models"
	"eventix/services/auth/internal/repository"

	"github.com/google/uuid"
	"golang.org/x/crypto/argon2"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type AuthManager struct {
	repo                   repository.Repository
	logger                 *slog.Logger
	jwtSecret              string
	accessTokenExperation  time.Duration
	refreshTokenExperation time.Duration
	sessions               session.SessionStore
	otpMACKey              []byte
	emailCodec             *emailverification.Codec
	pb.UnimplementedAuthServiceServer
}

type AuthTokens struct {
	AccessToken  string
	RefreshToken string
	ExpiresIn    int64
}

type Argon2Params struct {
	Memory      uint32
	Iterations  uint32
	Parallelism uint8
	SaltLength  uint32
	KeyLength   uint32
}

var defaultArgon2Params = Argon2Params{
	Memory:      64 * 1024,
	Iterations:  1,
	Parallelism: 4,
	SaltLength:  8,
	KeyLength:   32,
}

func NewAuthManager(repo repository.Repository, logger *slog.Logger, secret string, accessTokenExp time.Duration, refreshTokenExp time.Duration, session session.SessionStore, otpMACKey []byte, emailCodec *emailverification.Codec) *AuthManager {
	return &AuthManager{
		repo:                   repo,
		logger:                 logger,
		jwtSecret:              secret,
		accessTokenExperation:  accessTokenExp,
		refreshTokenExperation: refreshTokenExp,
		sessions:               session,
		otpMACKey:              otpMACKey,
		emailCodec:             emailCodec,
	}
}

func (am *AuthManager) createToken(ctx context.Context, userID uuid.UUID, role string) (*AuthTokens, error) {
	now := time.Now().UTC().Truncate(time.Second)
	expiresAt := now.Add(am.refreshTokenExperation).Truncate(time.Second)
	sid, refreshID := uuid.New(), uuid.New()

	tokens, err := am.issuePair(userID, sid, refreshID, role, now, expiresAt)
	if err != nil {
		return nil, err
	}

	if err := am.sessions.Create(ctx, userID, sid, refreshID, now, expiresAt); err != nil {
		if errors.Is(err, session.ErrLimit) {
			return nil, status.Error(codes.ResourceExhausted, "too many active sessions")
		}
		return nil, am.sessionError(ctx, err)

	}

	return tokens, nil
}

func (am *AuthManager) issuePair(userID, sid, refreshID uuid.UUID, role string, now, sessionExpiresAt time.Time) (*AuthTokens, error) {
	accessExpiresAt := now.Add(am.accessTokenExperation).Truncate(time.Second)
	if sessionExpiresAt.Before(accessExpiresAt) {
		accessExpiresAt = sessionExpiresAt
	}
	if !accessExpiresAt.After(now) {
		return nil, status.Error(codes.Unauthenticated, "session has expired")
	}

	access, refresh, err := jwtTokens.CreateSessionTokenPair(
		userID, sid, refreshID, role, am.jwtSecret,
		now, accessExpiresAt, sessionExpiresAt,
	)
	if err != nil {
		am.logger.Error("Failed to sign session tokens", "error", err)
		return nil, status.Error(codes.Internal, "failed to issue tokens")
	}

	return &AuthTokens{
		AccessToken:  access,
		RefreshToken: refresh,
		ExpiresIn:    int64(accessExpiresAt.Sub(now) / time.Second),
	}, nil
}

func (am *AuthManager) sessionError(ctx context.Context, err error) error {
	if errors.Is(err, session.ErrInactive) {
		return status.Error(codes.Unauthenticated, "session is inactive")
	}

	am.logger.ErrorContext(ctx, "Session storage failed", "error", err)
	return status.Error(codes.Unavailable, "session storage unavailable")
}

func hashPass(password string, params Argon2Params) ([]byte, error) {
	salt := make([]byte, params.SaltLength)
	if _, err := rand.Read(salt); err != nil {
		return nil, err
	}

	hashedPass := argon2.IDKey([]byte(password), salt, params.Iterations, params.Memory, params.Parallelism, params.KeyLength)
	result := append(salt, hashedPass...)
	return result, nil
}

func verifyPass(correctPassword []byte, passwordToVerify string, params Argon2Params) bool {
	saltLen := int(params.SaltLength)
	if len(correctPassword) != saltLen+int(params.KeyLength) {
		return false
	}

	salt := correctPassword[:saltLen]
	hashedPass := argon2.IDKey([]byte(passwordToVerify), salt, params.Iterations, params.Memory, params.Parallelism, params.KeyLength)
	storedHash := correctPassword[saltLen:]

	return subtle.ConstantTimeCompare(hashedPass, storedHash) == 1
}

var emailRegex = regexp.MustCompile(`^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$`)

func isValidEmail(email string) bool {
	return emailRegex.MatchString(email)
}

func (am *AuthManager) Register(ctx context.Context, req *pb.RegisterRequest) (*pb.RegisterResponse, error) {
	email := strings.TrimSpace(req.GetEmail())
	name := strings.TrimSpace(req.GetName())
	password := req.GetPassword()

	if len(email) > 254 || !isValidEmail(email) {
		return nil, status.Error(codes.InvalidArgument, "invalid email format")
	}

	if len(password) < 10 {
		return nil, status.Error(codes.InvalidArgument, "password must be at least 10 characters")
	}

	if name == "" {
		return nil, status.Error(codes.InvalidArgument, "name is required")
	}

	hash, err := hashPass(password, defaultArgon2Params)
	if err != nil {
		return nil, status.Error(codes.Internal, "failed to create account")
	}

	v, err := am.issueVerification(uuid.New(), email)
	if err != nil {
		return nil, status.Error(codes.Internal, "failed to prepare registration")
	}

	if err := am.repo.CreatePendingUser(ctx, email, name, hash, v); err != nil {
		am.logger.ErrorContext(ctx, "Create pending registration failed")
		return nil, status.Error(codes.Internal, "failed to create account")
	}
	return &pb.RegisterResponse{VerificationId: v.ID.String()}, nil
}

func (am *AuthManager) Login(ctx context.Context, req *pb.LoginRequest) (*pb.LoginResponse, error) {
	email := strings.TrimSpace(req.GetEmail())
	password := req.GetPassword()

	if email == "" {
		return nil, status.Error(codes.Unauthenticated, "invalid credentials")
	}
	if password == "" {
		return nil, status.Error(codes.Unauthenticated, "invalid credentials")
	}

	usr, err := am.repo.GetUserByEmail(ctx, email)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		_ = argon2.IDKey(
			[]byte(password),
			make([]byte, defaultArgon2Params.SaltLength),
			defaultArgon2Params.Iterations,
			defaultArgon2Params.Memory,
			defaultArgon2Params.Parallelism,
			defaultArgon2Params.KeyLength,
		)
		return nil, status.Error(codes.Unauthenticated, "invalid credentials")

	case err != nil:
		am.logger.ErrorContext(ctx, "Login: failed to load user", "error", err)
		return nil, status.Error(codes.Internal, "failed to log in")
	}

	if !verifyPass(usr.Password, password, defaultArgon2Params) {
		return nil, status.Error(codes.Unauthenticated, "invalid credentials")
	}

	if usr.EmailVerifiedAt == nil {
		return nil, status.Error(codes.FailedPrecondition, "email verification required")
	}

	tokens, err := am.createToken(ctx, usr.ID, usr.Role)
	if err != nil {
		am.logger.ErrorContext(ctx, "Login failed: token creation error", "error", err)
		return nil, err
	}

	return &pb.LoginResponse{
		UserId:       usr.ID.String(),
		AccessToken:  tokens.AccessToken,
		RefreshToken: tokens.RefreshToken,
		ExpiresIn:    tokens.ExpiresIn,
	}, nil
}

type refreshSession struct {
	userID    uuid.UUID
	sid       uuid.UUID
	refreshID uuid.UUID
	expiresAt time.Time
}

func (am *AuthManager) readRefresh(raw string) (refreshSession, error) {
	claims, err := jwtTokens.ValidateRefreshToken(raw, am.jwtSecret)
	if err != nil {
		return refreshSession{}, status.Error(codes.Unauthenticated, "invalid refresh token")
	}

	userID, userErr := uuid.Parse(claims.UserID)
	sid, sidErr := uuid.Parse(claims.SessionID)
	refreshID, refreshErr := uuid.Parse(claims.ID)
	if userErr != nil || sidErr != nil || refreshErr != nil ||
		userID == uuid.Nil || sid == uuid.Nil || refreshID == uuid.Nil ||
		claims.Subject != userID.String() {
		return refreshSession{}, status.Error(codes.Unauthenticated, "invalid refresh token")
	}

	return refreshSession{userID, sid, refreshID, claims.ExpiresAt.Time}, nil
}

func (am *AuthManager) RefreshToken(ctx context.Context, req *pb.RefreshTokenRequest) (*pb.RefreshTokenResponse, error) {
	current, err := am.readRefresh(req.GetRefreshToken())
	if err != nil {
		return nil, err
	}

	if err := am.sessions.RequireRefresh(ctx, current.userID, current.sid, current.refreshID); err != nil {
		return nil, am.sessionError(ctx, err)
	}

	user, err := am.repo.GetUserByID(ctx, current.userID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, status.Error(codes.Unauthenticated, "invalid refresh token")
	}
	if err != nil {
		am.logger.ErrorContext(ctx, "Failed to load session user", "error", err)
		return nil, status.Error(codes.Internal, "failed to get user")
	}

	now := time.Now().UTC().Truncate(time.Second)
	nextID := uuid.New()
	tokens, err := am.issuePair(current.userID, current.sid, nextID, user.Role, now, current.expiresAt)
	if err != nil {
		return nil, err
	}

	if err := am.sessions.ChangeRefresh(ctx, current.userID, current.sid, current.refreshID, nextID); err != nil {
		return nil, am.sessionError(ctx, err)
	}

	return &pb.RefreshTokenResponse{
		AccessToken:  tokens.AccessToken,
		RefreshToken: tokens.RefreshToken,
		ExpiresIn:    tokens.ExpiresIn,
	}, nil

}

func (am *AuthManager) Logout(ctx context.Context, req *pb.LogoutRequest) (*pb.LogoutResponse, error) {
	current, err := am.readRefresh(req.GetRefreshToken())
	if err != nil {
		return nil, err
	}

	if err := am.sessions.ChangeRefresh(ctx, current.userID, current.sid, current.refreshID, uuid.Nil); err != nil {
		return nil, am.sessionError(ctx, err)
	}

	return &pb.LogoutResponse{Success: true}, nil
}

func (am *AuthManager) ValidateToken(ctx context.Context, req *pb.ValidateTokenRequest) (*pb.ValidateTokenResponse, error) {
	raw := req.GetToken()
	claims, userID, err := session.VerifyAccess(ctx, am.sessions, raw, am.jwtSecret)

	switch {
	case err == nil:
		user, err := am.repo.GetUserByID(ctx, userID)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, status.Error(codes.Unauthenticated, "invalid access token")
		}
		if err != nil {
			am.logger.ErrorContext(ctx, "Failed to load session user", "error", err)
			return nil, status.Error(codes.Internal, "failed to get user")
		}
		return &pb.ValidateTokenResponse{
			IsValid: true, UserId: claims.UserID, Email: user.Email, Role: claims.Role,
		}, nil
	case !errors.Is(err, session.ErrInvalidAccess):
		return nil, am.sessionError(ctx, err)
	}

	current, err := am.readRefresh(raw)
	if err != nil {
		return nil, err
	}
	if err := am.sessions.RequireRefresh(ctx, current.userID, current.sid, current.refreshID); err != nil {
		return nil, am.sessionError(ctx, err)
	}

	user, err := am.repo.GetUserByID(ctx, current.userID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, status.Error(codes.Unauthenticated, "invalid refresh token")
	}
	if err != nil {
		am.logger.ErrorContext(ctx, "Failed to load session user", "error", err)
		return nil, status.Error(codes.Internal, "failed to get user")
	}

	return &pb.ValidateTokenResponse{
		IsValid: true, UserId: current.userID.String(), Email: user.Email, Role: user.Role,
	}, nil
}

func (am *AuthManager) GetMe(ctx context.Context, _ *pb.GetMeRequest) (*pb.GetMeResponse, error) {
	userID, ok := authctx.UserID(ctx)
	if !ok {
		return nil, status.Error(codes.Unauthenticated, "authentication required")
	}

	user, err := am.repo.GetUserByID(ctx, userID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, status.Error(codes.NotFound, "user not found")
		}
		am.logger.ErrorContext(ctx, "Failed to get user by ID", "error", err)
		return nil, status.Error(codes.Internal, "failed to get user")
	}

	return &pb.GetMeResponse{
		UserId:    user.ID.String(),
		Email:     user.Email,
		Name:      user.Name,
		Role:      user.Role,
		CreatedAt: user.CreatedAt.Format(time.RFC3339),
	}, nil
}

func (m *AuthManager) ListSessions(ctx context.Context, _ *pb.ListSessionsRequest) (*pb.ListSessionsResponse, error) {
	userID, ok := authctx.UserID(ctx)
	if !ok {
		return nil, status.Error(codes.Unauthenticated, "authentication required")
	}

	entries, err := m.sessions.List(ctx, userID)
	if err != nil {
		return nil, m.sessionError(ctx, err)
	}

	result := make([]*pb.Session, 0, len(entries))
	for _, entry := range entries {
		result = append(result, &pb.Session{
			SessionId:       entry.ID.String(),
			CreatedAtUnixMs: entry.CreatedAtUnixMS,
		})
	}

	return &pb.ListSessionsResponse{Sessions: result}, nil
}

func (m *AuthManager) RevokeSession(ctx context.Context, req *pb.RevokeSessionRequest) (*pb.RevokeSessionResponse, error) {
	userID, ok := authctx.UserID(ctx)
	if !ok {
		return nil, status.Error(codes.Unauthenticated, "authentication required")
	}

	sid, err := uuid.Parse(req.GetSessionId())
	if err != nil || sid == uuid.Nil {
		return nil, status.Error(codes.InvalidArgument, "invalid session id")
	}

	if err := m.sessions.Revoke(ctx, userID, sid); err != nil {
		return nil, m.sessionError(ctx, err)
	}

	return &pb.RevokeSessionResponse{Success: true}, nil
}

func (am *AuthManager) codeMAC(id uuid.UUID, code string) []byte {
	mac := hmac.New(sha256.New, am.otpMACKey)
	_, _ = mac.Write([]byte("eventix:verify-email:v1:"))
	_, _ = mac.Write(id[:])
	_, _ = mac.Write([]byte(code))

	return mac.Sum(nil)
}

func (am *AuthManager) issueVerification(id uuid.UUID, email string) (models.EmailVerification, error) {
	number, err := rand.Int(rand.Reader, big.NewInt(1_000_000))
	if err != nil {
		return models.EmailVerification{}, err
	}

	code := fmt.Sprintf("%06d", number.Int64())

	v := models.EmailVerification{
		ID:        id,
		MessageID: uuid.New(),
		ExpiresAt: time.Now().UTC().Add(10 * time.Minute),
		CodeMAC:   am.codeMAC(id, code),
	}

	v.Payload, err = am.emailCodec.Seal(v.MessageID, emailverification.Delivery{
		Recipient: email,
		Code:      code,
		ExpiresAt: v.ExpiresAt,
	})

	return v, err
}

func (am *AuthManager) VerifyEmail(ctx context.Context, req *pb.VerifyEmailRequest) (*pb.VerifyEmailResponse, error) {
	id, err := uuid.Parse(req.GetVerificationId())
	code := req.GetCode()
	if err != nil || id == uuid.Nil || !emailverification.ValidCode(code) {
		return &pb.VerifyEmailResponse{}, nil
	}

	ok, err := am.repo.VerifyEmailCode(ctx, id, am.codeMAC(id, code))
	if err != nil {
		am.logger.ErrorContext(ctx, "Verify email failed")
		return nil, status.Error(codes.Internal, "failed to verify email")
	}

	return &pb.VerifyEmailResponse{Verified: ok}, nil
}

func (am *AuthManager) ResendVerification(ctx context.Context, req *pb.ResendVerificationRequest) (*pb.ResendVerificationResponse, error) {
	accepted := &pb.ResendVerificationResponse{Accepted: true}
	id, err := uuid.Parse(req.GetVerificationId())
	if err != nil || id == uuid.Nil {
		return accepted, nil
	}

	email, err := am.repo.PendingEmail(ctx, id)
	if errors.Is(err, sql.ErrNoRows) {
		return accepted, nil
	}
	if err != nil {
		return nil, status.Error(codes.Internal, "failed to prepare verification")
	}

	v, err := am.issueVerification(id, email)
	if err != nil {
		return nil, status.Error(codes.Internal, "failed to prepare verification")
	}

	if err := am.repo.RotateEmailVerification(ctx, v); err != nil {
		return nil, status.Error(codes.Internal, "failed to prepare verification")
	}

	return accepted, nil
}
