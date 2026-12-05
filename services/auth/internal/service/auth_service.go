package auth

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"database/sql"
	"errors"
	"log/slog"
	"regexp"
	"time"

	jwtTokens "eventix/pkg/jwt"
	"eventix/pkg/session"
	pb "eventix/proto/auth/pb"

	"eventix/services/auth/internal/authctx"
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

func NewAuthManager(repo repository.Repository, logger *slog.Logger, secret string, accessTokenExp time.Duration, refreshTokenExp time.Duration, session session.SessionStore) *AuthManager {
	return &AuthManager{
		repo:                   repo,
		logger:                 logger,
		jwtSecret:              secret,
		accessTokenExperation:  accessTokenExp,
		refreshTokenExperation: refreshTokenExp,
		sessions:               session,
	}
}

func (am *AuthManager) createToken(ctx context.Context, userID uuid.UUID, email, role string) (*AuthTokens, error) {
	now := time.Now().UTC().Truncate(time.Second)
	expiresAt := now.Add(am.refreshTokenExperation).Truncate(time.Second)
	sid, refreshID := uuid.New(), uuid.New()

	tokens, err := am.issuePair(userID, sid, refreshID, email, role, now, expiresAt)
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

func (am *AuthManager) issuePair(userID, sid, refreshID uuid.UUID, email, role string, now, sessionExpiresAt time.Time) (*AuthTokens, error) {
	accessExpiresAt := now.Add(am.accessTokenExperation).Truncate(time.Second)
	if sessionExpiresAt.Before(accessExpiresAt) {
		accessExpiresAt = sessionExpiresAt
	}
	if !accessExpiresAt.After(now) {
		return nil, status.Error(codes.Unauthenticated, "session has expired")
	}

	access, refresh, err := jwtTokens.CreateSessionTokenPair(
		userID, sid, refreshID, email, role, am.jwtSecret,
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
	am.logger.Info("Registration attempt", "email", req.Email)

	if req.Email == "" || !isValidEmail(req.Email) {
		am.logger.Warn("Registration failed: invalid email format", "email", req.Email)
		return nil, status.Error(codes.InvalidArgument, "invalid email format")
	}

	if req.Password == "" || len(req.Password) < 10 {
		am.logger.Warn("Registration failed: weak password", "email", req.Email)
		return nil, status.Error(codes.InvalidArgument, "password must be at least 10 characters")
	}

	if req.Name == "" {
		am.logger.Warn("Registration failed: empty name", "email", req.Email)
		return nil, status.Error(codes.InvalidArgument, "name is required")
	}

	pass, err := hashPass(req.Password, defaultArgon2Params)
	if err != nil {
		am.logger.Error("Failed to hash password", "email", req.Email, "error", err)
		return nil, status.Errorf(codes.Internal, "failed to create account")
	}

	id, err := am.repo.CreateUser(ctx, req.Email, req.Name, "user", pass)
	if err != nil {
		if errors.Is(err, repository.ErrEmailTaken) {
			am.logger.Warn("Registration failed: email already exists", "email", req.Email)
			return nil, status.Error(codes.InvalidArgument, "unable to create account")
		}
		am.logger.Error("Registration failed: database error", "email", req.Email, "error", err)
		return nil, status.Errorf(codes.Internal, "failed to create user")
	}

	tokens, err := am.createToken(ctx, id, req.Email, "user")
	if err != nil {
		am.logger.Error("Failed to create tokens after registration", "user_id", id.String(), "error", err)
		return nil, err
	}

	am.logger.Info("Registration successful", "user_id", id.String(), "email", req.Email)
	return &pb.RegisterResponse{
		UserId:       id.String(),
		AccessToken:  tokens.AccessToken,
		RefreshToken: tokens.RefreshToken,
		ExpiresIn:    tokens.ExpiresIn,
	}, nil
}

func (am *AuthManager) Login(ctx context.Context, req *pb.LoginRequest) (*pb.LoginResponse, error) {
	am.logger.Info("Login attempt", "email", req.Email)
	if req.Email == "" {
		am.logger.Warn("Login failed: empty email", "email", req.Email)
		return nil, status.Error(codes.Unauthenticated, "invalid credentials")
	}
	if req.Password == "" {
		am.logger.Warn("Login failed: empty password", "email", req.Email)
		return nil, status.Error(codes.Unauthenticated, "invalid credentials")
	}

	usr, err := am.repo.GetUserByEmail(ctx, req.Email)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		_ = argon2.IDKey(
			[]byte(req.Password),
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

	if !verifyPass(usr.Password, req.Password, defaultArgon2Params) {
		am.logger.Warn("Login failed: invalid password", "email", req.Email)
		return nil, status.Error(codes.Unauthenticated, "invalid credentials")
	}

	tokens, err := am.createToken(ctx, usr.ID, usr.Email, usr.Role)
	if err != nil {
		am.logger.Error("Login failed: token creation error", "user_id", usr.ID.String(), "error", err)
		return nil, err
	}

	am.logger.Info("Login successful", "user_id", usr.ID.String(), "email", req.Email)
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
	tokens, err := am.issuePair(current.userID, current.sid, nextID, user.Email, user.Role, now, current.expiresAt)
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
	claims, _, err := session.VerifyAccess(ctx, am.sessions, raw, am.jwtSecret)
	switch {
	case err == nil:
		return &pb.ValidateTokenResponse{
			IsValid: true, UserId: claims.UserID, Email: claims.Email, Role: claims.Role,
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
	am.logger.Info("GetMe request")

	userID, ok := authctx.UserID(ctx)
	if !ok {
		am.logger.Warn("Unauthenticated", "user_id", userID.String())
		return nil, status.Error(codes.Unauthenticated, "authentication required")
	}

	user, err := am.repo.GetUserByID(ctx, userID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			am.logger.Error("User not found by ID", "user_id", userID.String(), "error", err)
			return nil, status.Error(codes.NotFound, "user not found")
		}
		am.logger.Error("Failed to get user by ID", "user_id", userID.String(), "error", err)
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
