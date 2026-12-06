package emailverification

import (
	"crypto/aes"
	"crypto/cipher"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/google/uuid"
)

const MessageType = "EmailVerificationRequested.v1"

type Delivery struct {
	Recipient string    `json:"recipient"`
	Code      string    `json:"code"`
	ExpiresAt time.Time `json:"expires_at"`
}

type envelope struct {
	Ciphertext []byte `json:"ciphertext"`
}

type Codec struct {
	aead cipher.AEAD
}

func ParseKey(value string) ([]byte, error) {
	key, err := base64.StdEncoding.DecodeString(value)
	if err != nil || len(key) != 32 {
		return nil, errors.New("expected a base64-encoded 32-byte key")
	}

	return key, nil
}

func NewCodec(encodedKey string) (*Codec, error) {
	key, err := ParseKey(encodedKey)
	if err != nil {
		return nil, err
	}

	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}

	aead, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		return nil, err
	}

	return &Codec{aead: aead}, nil
}

func ValidCode(code string) bool {
	return len(code) == 6 && strings.Trim(code, "0123456789") == ""
}

func (c *Codec) Seal(id uuid.UUID, delivery Delivery) ([]byte, error) {
	plain, err := json.Marshal(delivery)
	if err != nil {
		return nil, err
	}

	aad := []byte(MessageType + "/" + id.String())

	return json.Marshal(envelope{
		Ciphertext: c.aead.Seal(nil, nil, plain, aad),
	})
}

func (c *Codec) Open(id uuid.UUID, payload []byte) (Delivery, error) {
	var msg envelope
	if err := json.Unmarshal(payload, &msg); err != nil {
		return Delivery{}, err
	}

	aad := []byte(MessageType + "/" + id.String())
	plain, err := c.aead.Open(nil, nil, msg.Ciphertext, aad)
	if err != nil {
		return Delivery{}, err
	}

	var delivery Delivery
	if err := json.Unmarshal(plain, &delivery); err != nil {
		return Delivery{}, err
	}
	if delivery.Recipient == "" || !ValidCode(delivery.Code) || delivery.ExpiresAt.IsZero() {
		return Delivery{}, errors.New("invalid email delivery")
	}

	return delivery, nil
}
