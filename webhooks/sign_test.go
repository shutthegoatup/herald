package webhooks_test

import (
	"encoding/base64"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	standardwebhooks "github.com/standard-webhooks/standard-webhooks/libraries/go"

	"github.com/shutthegoatup/herald/webhooks"
)

// The library's own known-answer vector.
const (
	vectorSecret    = "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw"
	vectorID        = "msg_p5jXN8AQM9LWM0D4loKWxJek"
	vectorTimestamp = 1614265330
	vectorBody      = `{"test": 2432232314}`
	vectorSignature = "v1,g0hM9SsE+OTPJTGt/tmIKtSyZlE3uFJELVlNIOLJ1OE="
)

func TestSignKnownAnswer(t *testing.T) {
	h, err := webhooks.Sign(vectorID, time.Unix(vectorTimestamp, 0), []byte(vectorBody), []string{vectorSecret})
	if err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]string{
		"webhook-id":        vectorID,
		"webhook-timestamp": "1614265330",
		"webhook-signature": vectorSignature,
	} {
		if got := h.Get(name); got != want {
			t.Errorf("%s = %q, want %q", name, got, want)
		}
	}
}

func TestSignVerifiesWithEachSecret(t *testing.T) {
	current, previous := webhooks.NewSecret(), webhooks.NewSecret()
	body := []byte(`{"type":"thing.created","timestamp":"2026-12-24T12:00:00Z","data":{"id":"1"}}`)
	h, err := webhooks.Sign("msg_1", time.Now(), body, []string{current, previous})
	if err != nil {
		t.Fatal(err)
	}
	if got := len(strings.Fields(h.Get("webhook-signature"))); got != 2 {
		t.Fatalf("%d signatures, want one per secret", got)
	}
	for _, secret := range []string{current, previous} {
		verifier, err := standardwebhooks.NewWebhook(secret)
		if err != nil {
			t.Fatal(err)
		}
		if err := verifier.Verify(body, h); err != nil {
			t.Errorf("a consumer holding one of the secrets can't verify: %v", err)
		}
	}
	other, _ := standardwebhooks.NewWebhook(webhooks.NewSecret())
	if err := other.Verify(body, h); err == nil {
		t.Error("a consumer holding neither secret verified it")
	}
}

func secretOf(n int) string {
	return "whsec_" + base64.StdEncoding.EncodeToString(make([]byte, n))
}

func TestSignRefuses(t *testing.T) {
	ok := []string{webhooks.NewSecret()}
	for name, tc := range map[string]struct {
		id      string
		secrets []string
		want    error
	}{
		"an empty id":                 {"", ok, webhooks.ErrInvalidID},
		"an id with a full stop":      {"msg.1", ok, webhooks.ErrInvalidID},
		"no secret":                   {"msg_1", nil, webhooks.ErrNoSecret},
		"a secret without its prefix": {"msg_1", []string{strings.TrimPrefix(ok[0], "whsec_")}, webhooks.ErrInvalidSecret},
		"a secret that isn't base64":  {"msg_1", []string{"whsec_not base64!"}, webhooks.ErrInvalidSecret},
		"a 23-byte secret":            {"msg_1", []string{secretOf(23)}, webhooks.ErrInvalidSecret},
		"a 65-byte secret":            {"msg_1", []string{secretOf(65)}, webhooks.ErrInvalidSecret},
		"a bad previous secret":       {"msg_1", []string{ok[0], "whsec_"}, webhooks.ErrInvalidSecret},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := webhooks.Sign(tc.id, time.Now(), nil, tc.secrets); !errors.Is(err, tc.want) {
				t.Fatalf("err = %v, want %v", err, tc.want)
			}
		})
	}
}

func TestSignAcceptsTheSpecsSecretLengths(t *testing.T) {
	for _, n := range []int{24, 64} {
		if _, err := webhooks.Sign("msg_1", time.Now(), nil, []string{secretOf(n)}); err != nil {
			t.Errorf("a %d-byte secret: %v", n, err)
		}
	}
}

func TestNewSecret(t *testing.T) {
	a, b := webhooks.NewSecret(), webhooks.NewSecret()
	if a == b {
		t.Fatal("two secrets are the same")
	}
	key, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(a, "whsec_"))
	if !strings.HasPrefix(a, "whsec_") || err != nil || len(key) != 32 {
		t.Fatalf("%q is not whsec_ and the base64 of 32 bytes", a)
	}
}

func TestSignHeadersAreTheSpecsNames(t *testing.T) {
	h, err := webhooks.Sign("msg_1", time.Now(), nil, []string{webhooks.NewSecret()})
	if err != nil {
		t.Fatal(err)
	}
	want := http.Header{}
	for _, name := range []string{standardwebhooks.HeaderWebhookID, standardwebhooks.HeaderWebhookTimestamp, standardwebhooks.HeaderWebhookSignature} {
		want.Set(name, h.Get(name))
	}
	if len(h) != len(want) {
		t.Fatalf("headers %v, want only the spec's three", h)
	}
}
