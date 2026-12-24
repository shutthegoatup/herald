package webhooks

import (
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	standardwebhooks "github.com/standard-webhooks/standard-webhooks/libraries/go"
)

const (
	secretPrefix = "whsec_"
	// The spec's bounds on a symmetric secret's length, in bytes.
	minSecretBytes = 24
	maxSecretBytes = 64
	newSecretBytes = 32
)

var (
	// ErrInvalidID is a message id that is empty, holds a '.', which the spec forbids
	// because the signed content is delimited by them, or holds anything but visible ASCII,
	// which can't be sent in its header.
	ErrInvalidID = errors.New("webhooks: a message id must be visible ASCII with no '.'")
	// ErrNoSecret is a request to sign with no secret at all.
	ErrNoSecret = errors.New("webhooks: no secret to sign with")
	// ErrInvalidSecret is a secret that isn't whsec_ and the base64 of 24 to 64 bytes.
	ErrInvalidSecret = errors.New("webhooks: a secret must be whsec_ and the base64 of 24 to 64 bytes")
)

// NewSecret returns a new signing secret, serialized as the spec says to show it to the
// consumer: whsec_ and the base64 of 32 random bytes. Each endpoint needs its own.
func NewSecret() string {
	key := make([]byte, newSecretBytes)
	_, _ = rand.Read(key) // crypto/rand.Read never returns an error.
	return secretPrefix + base64.StdEncoding.EncodeToString(key)
}

func parseSecret(secret string) (*standardwebhooks.Webhook, error) {
	encoded, ok := strings.CutPrefix(secret, secretPrefix)
	if !ok {
		return nil, ErrInvalidSecret
	}
	key, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil || len(key) < minSecretBytes || len(key) > maxSecretBytes {
		return nil, ErrInvalidSecret
	}
	return standardwebhooks.NewWebhookRaw(key)
}

// Sign returns the webhook-id, webhook-timestamp and webhook-signature headers for one
// attempt at sending body. The id must be the same on every attempt at a message; the
// time, at, should be the attempt's own, so a retry is signed afresh. Each secret adds a
// signature, so that a consumer still holding the previous secret during a rotation can
// verify it.
func Sign(id string, at time.Time, body []byte, secrets []string) (http.Header, error) {
	if id == "" || strings.ContainsFunc(id, func(r rune) bool { return r <= ' ' || r >= 0x7f || r == '.' }) {
		return nil, ErrInvalidID
	}
	if len(secrets) == 0 {
		return nil, ErrNoSecret
	}
	signatures := make([]string, len(secrets))
	for i, secret := range secrets {
		signer, err := parseSecret(secret)
		if err != nil {
			return nil, fmt.Errorf("secret %d: %w", i, err)
		}
		if signatures[i], err = signer.Sign(id, at, body); err != nil {
			return nil, err
		}
	}
	h := http.Header{}
	h.Set(standardwebhooks.HeaderWebhookID, id)
	h.Set(standardwebhooks.HeaderWebhookTimestamp, strconv.FormatInt(at.Unix(), 10))
	h.Set(standardwebhooks.HeaderWebhookSignature, strings.Join(signatures, " "))
	return h, nil
}
