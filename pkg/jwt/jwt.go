package jwtTokens

import (
	"fmt"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
)

type AccessClaims struct {
	UserID    string `json:"user_id"`
	Email     string `json:"email"`
	Role      string `json:"role"`
	TokenUse  string `json:"token_use,omitempty"`
	SessionID string `json:"sid,omitempty"`
	jwt.RegisteredClaims
}

type RefreshClaims struct {
	UserID    string `json:"user_id"`
	TokenID   string `json:"token_id"`
	TokenUse  string `json:"token_use,omitempty"`
	SessionID string `json:"sid,omitempty"`
	jwt.RegisteredClaims
}

func parseToken(raw, secret string, claims jwt.Claims) error {
	if secret == "" {
		return fmt.Errorf("JWT secret is required")
	}

	token, err := jwt.ParseWithClaims(
		raw,
		claims,
		func(_ *jwt.Token) (any, error) {
			return []byte(secret), nil
		},
		jwt.WithValidMethods([]string{"HS256"}),
		jwt.WithIssuer("eventix"),
		jwt.WithExpirationRequired(),
	)
	if err != nil {
		return err
	}
	if !token.Valid {
		return jwt.ErrTokenInvalidClaims
	}
	return nil
}

func ValidateAccessToken(accessToken string, secret string) (*AccessClaims, error) {
	claims := &AccessClaims{}
	if err := parseToken(accessToken, secret, claims); err != nil {
		return nil, err
	}

	id, err := uuid.Parse(claims.UserID)
	if err != nil || id == uuid.Nil || claims.TokenUse != "access" || claims.Email == "" || claims.Role == "" {
		return nil, jwt.ErrTokenInvalidClaims
	}

	return claims, nil
}

func ValidateRefreshToken(refreshToken string, secret string) (*RefreshClaims, error) {
	claims := &RefreshClaims{}
	if err := parseToken(refreshToken, secret, claims); err != nil {
		return nil, err
	}

	id, err := uuid.Parse(claims.UserID)
	if err != nil || id == uuid.Nil || claims.TokenUse != "refresh" || !(strings.TrimSpace(claims.ID) != "" || strings.TrimSpace(claims.TokenID) != "") {
		return nil, jwt.ErrTokenInvalidClaims
	}

	return claims, nil
}

func CreateSessionTokenPair(userID, sid, refreshID uuid.UUID, email, role, secret string, issuedAt, accessExpiresAt, refreshExpiresAt time.Time) (accessToken, refreshToken string, err error) {
	access := &AccessClaims{
		UserID:    userID.String(),
		Email:     email,
		Role:      role,
		TokenUse:  "access",
		SessionID: sid.String(),
		RegisteredClaims: jwt.RegisteredClaims{
			Issuer:    "eventix",
			Subject:   userID.String(),
			IssuedAt:  jwt.NewNumericDate(issuedAt),
			ExpiresAt: jwt.NewNumericDate(accessExpiresAt),
		},
	}

	refresh := &RefreshClaims{
		UserID:    userID.String(),
		TokenUse:  "refresh",
		SessionID: sid.String(),
		RegisteredClaims: jwt.RegisteredClaims{
			Issuer:    "eventix",
			Subject:   userID.String(),
			ID:        refreshID.String(),
			IssuedAt:  jwt.NewNumericDate(issuedAt),
			ExpiresAt: jwt.NewNumericDate(refreshExpiresAt),
		},
	}

	accessToken, err = jwt.NewWithClaims(jwt.SigningMethodHS256, access).SignedString([]byte(secret))
	if err != nil {
		return "", "", fmt.Errorf("sign access token: %w", err)
	}

	refreshToken, err = jwt.NewWithClaims(jwt.SigningMethodHS256, refresh).SignedString([]byte(secret))
	if err != nil {
		return "", "", fmt.Errorf("sign refresh token: %w", err)
	}

	return accessToken, refreshToken, nil
}
