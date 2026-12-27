package publisher

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/shutthegoatup/herald"
	"github.com/shutthegoatup/herald/internal/storetest"
)

// testSealer seals by reversing, bound to the owner, so a test can tell sealed text from a
// secret and a secret moved to another endpoint won't open.
type testSealer struct{ failSeal, failOpen error }

func (s testSealer) Seal(_ context.Context, owner SecretOwner, secret string) (string, error) {
	if s.failSeal != nil {
		return "", s.failSeal
	}
	return sealedPrefix(owner) + reverse(secret), nil
}

func (s testSealer) Open(_ context.Context, owner SecretOwner, sealed string) (string, error) {
	if s.failOpen != nil {
		return "", s.failOpen
	}
	body, ok := strings.CutPrefix(sealed, sealedPrefix(owner))
	if !ok {
		return "", errSealedElsewhere
	}
	return reverse(body), nil
}

var errSealedElsewhere = errors.New("sealed for another owner")

func sealedPrefix(o SecretOwner) string {
	return "sealed:" + string(o.Tenant) + "/" + o.Endpoint.String() + ":"
}

func reverse(s string) string {
	b := []byte(s)
	for i, j := 0, len(b)-1; i < j; i, j = i+1, j-1 {
		b[i], b[j] = b[j], b[i]
	}
	return string(b)
}

// newClient returns a client on a fresh, migrated schema that the test drops when it ends,
// and the clock its statements read.
func newClient(t testing.TB, cfg Config) (*Client, *storetest.Clock) {
	t.Helper()
	clock := storetest.NewClock()
	if cfg.Now == nil {
		cfg.Now = clock.Now
	}
	return newSchemaClient(t, cfg), clock
}

// newDBClockClient is newClient on the database's own clock, as in production.
func newDBClockClient(t testing.TB, cfg Config) *Client {
	t.Helper()
	cfg.Now = nil
	return newSchemaClient(t, cfg)
}

func newSchemaClient(t testing.TB, cfg Config) *Client {
	t.Helper()
	p := storetest.Pool(t)
	if cfg.Schema == "" {
		cfg.Schema = fmt.Sprintf("herald_test_%x", rand.Uint64())
	}
	if cfg.Sealer == nil {
		cfg.Sealer = testSealer{}
	}
	if cfg.Queue == nil {
		cfg.Queue = &storetest.Queue{}
	}
	c, err := New(p, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := p.Exec(context.Background(), "DROP SCHEMA IF EXISTS "+cfg.Schema+" CASCADE"); err != nil {
			t.Errorf("dropping schema: %v", err)
		}
	})
	if err := c.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	return c
}

func create(t testing.TB, c *Client, tenant herald.Tenant, types ...EventType) (Endpoint, string) {
	t.Helper()
	if len(types) == 0 {
		types = []EventType{AllEvents}
	}
	e, secret, err := c.CreateEndpoint(t.Context(), tenant, EndpointInput{URL: "https://example.com/hook", EventTypes: types})
	if err != nil {
		t.Fatal(err)
	}
	return e, secret
}

func live(t testing.TB, c *Client, e Endpoint) []string {
	t.Helper()
	secrets, err := c.liveSecrets(t.Context(), c.db.Conn(), SecretOwner{Tenant: e.Tenant, Endpoint: e.ID})
	if err != nil {
		t.Fatal(err)
	}
	return secrets
}
