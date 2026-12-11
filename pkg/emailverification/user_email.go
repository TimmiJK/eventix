package emailverification

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/sha256"
	"errors"
	"fmt"
	"strings"

	"github.com/google/uuid"
)

type UserEmailCodec struct {
	aead      cipher.AEAD
	lookupKey []byte
}

func NewUserEmailCodec(encryptionKey, lookupKey string) (*UserEmailCodec, error) {
	enc, err := ParseKey(strings.TrimSpace(encryptionKey))
	if err != nil {
		return nil, fmt.Errorf("EMAIL_ENCRYPTION_KEY: %w", err)
	}

	lookup, err := ParseKey(strings.TrimSpace(lookupKey))
	if err != nil {
		return nil, fmt.Errorf("EMAIL_LOOKUP_KEY: %w", err)
	}

	if hmac.Equal(enc, lookup) {
		return nil, errors.New("email encryption and lookup keys must differ")
	}

	block, err := aes.NewCipher(enc)
	if err != nil {
		return nil, err
	}

	aead, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		return nil, err
	}

	return &UserEmailCodec{aead: aead, lookupKey: lookup}, nil
}

func (c *UserEmailCodec) Lookup(email string) []byte {
	mac := hmac.New(sha256.New, c.lookupKey)
	_, _ = mac.Write([]byte("eventix:users.email:lookup:v1\x00"))
	_, _ = mac.Write([]byte(strings.TrimSpace(email)))

	return mac.Sum(nil)
}

func (c *UserEmailCodec) RateLimitDigest(email string) []byte {
	mac := hmac.New(sha256.New, c.lookupKey)
	_, _ = mac.Write([]byte("eventix:auth:rate-limit:v1\x00"))
	_, _ = mac.Write([]byte(strings.ToLower(strings.TrimSpace(email))))

	return mac.Sum(nil)
}

func (c *UserEmailCodec) Seal(userID uuid.UUID, email string) []byte {
	aad := []byte("eventix:users.email:v1:" + userID.String())

	return c.aead.Seal(nil, nil, []byte(strings.TrimSpace(email)), aad)
}

func (c *UserEmailCodec) Open(userID uuid.UUID, encrypted []byte) (string, error) {
	aad := []byte("eventix:users.email:v1:" + userID.String())
	email, err := c.aead.Open(nil, nil, encrypted, aad)
	if err != nil {
		return "", fmt.Errorf("decrypt user email: %w", err)
	}

	return string(email), nil
}
