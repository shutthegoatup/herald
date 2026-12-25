package herald

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shutthegoatup/drover"
)

// Tests that need Postgres read HERALD_TEST_DATABASE_URL. Without it they skip, unless CI
// is set, where they fail.
var testPool = sync.OnceValues(func() (*pgxpool.Pool, error) {
	url := os.Getenv("HERALD_TEST_DATABASE_URL")
	if url == "" {
		return nil, nil
	}
	return pgxpool.New(context.Background(), url)
})

func pool(t testing.TB) *pgxpool.Pool {
	t.Helper()
	p, err := testPool()
	if err != nil {
		t.Fatal(err)
	}
	if p == nil {
		if os.Getenv("CI") != "" {
			t.Fatal("HERALD_TEST_DATABASE_URL is not set")
		}
		t.Skip("HERALD_TEST_DATABASE_URL is not set")
	}
	return p
}

// testClock is a clock a test moves by hand.
type testClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *testClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *testClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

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
func newClient(t testing.TB, cfg Config) (*Client, *testClock) {
	t.Helper()
	clock := &testClock{now: time.Date(2030, 1, 1, 12, 0, 0, 0, time.UTC)}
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
	p := pool(t)
	if cfg.Schema == "" {
		cfg.Schema = fmt.Sprintf("herald_test_%x", rand.Uint64())
	}
	if cfg.Sealer == nil {
		cfg.Sealer = testSealer{}
	}
	if cfg.Drover == nil {
		cfg.Drover = newDrover(t, cfg.Schema+"_drover", cfg.Now)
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

// newDrover returns a drover client on a fresh, migrated schema, on the clock given.
func newDrover(t testing.TB, schema string, now func() time.Time) *drover.Client {
	t.Helper()
	p := pool(t)
	d, err := drover.New(p, drover.Config{Schema: schema, Now: now, Logger: quiet})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := p.Exec(context.Background(), "DROP SCHEMA IF EXISTS "+schema+" CASCADE"); err != nil {
			t.Errorf("dropping schema: %v", err)
		}
	})
	if err := d.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	return d
}

var quiet = slog.New(slog.DiscardHandler)

func create(t testing.TB, c *Client, tenant Tenant, types ...EventType) (Endpoint, string) {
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
	secrets, err := c.liveSecrets(t.Context(), c.conn(), SecretOwner{Tenant: e.Tenant, Endpoint: e.ID})
	if err != nil {
		t.Fatal(err)
	}
	return secrets
}
