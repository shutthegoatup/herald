package herald

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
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

// testSealer seals by reversing, so a test can tell sealed text from a secret.
type testSealer struct{ fail error }

func (s testSealer) Seal(_ context.Context, secret string) (string, error) {
	if s.fail != nil {
		return "", s.fail
	}
	return "sealed:" + reverse(secret), nil
}

func (s testSealer) Open(_ context.Context, sealed string) (string, error) {
	body, ok := strings.CutPrefix(sealed, "sealed:")
	if !ok {
		return "", errors.New("not sealed")
	}
	return reverse(body), nil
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
	p := pool(t)
	clock := &testClock{now: time.Date(2030, 1, 1, 12, 0, 0, 0, time.UTC)}
	if cfg.Schema == "" {
		cfg.Schema = fmt.Sprintf("herald_test_%x", rand.Uint64())
	}
	if cfg.Sealer == nil {
		cfg.Sealer = testSealer{}
	}
	if cfg.Now == nil {
		cfg.Now = clock.Now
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
	return c, clock
}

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

func live(t testing.TB, c *Client, id EndpointID) []string {
	t.Helper()
	secrets, err := c.liveSecrets(t.Context(), c.conn(), id)
	if err != nil {
		t.Fatal(err)
	}
	return secrets
}
