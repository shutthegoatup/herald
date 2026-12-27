package herald

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Tests that need Postgres read HERALD_TEST_DATABASE_URL. Without it they skip, unless CI
// is set, where they fail.
var testPool = sync.OnceValues(func() (*pgxpool.Pool, error) {
	url := os.Getenv("HERALD_TEST_DATABASE_URL")
	if url == "" {
		return nil, nil
	}
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, err
	}
	// The default, one connection a CPU, deadlocks on a small runner: a test that holds a
	// lock, blocks another connection on it and polls to see it wait needs three.
	cfg.MaxConns = 20
	return pgxpool.NewWithConfig(context.Background(), cfg)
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
	if cfg.Queue == nil {
		cfg.Queue = &fakeQueue{}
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

// fakeQueue keeps the runs it is given, outside any transaction, and runs none: tests here
// call Attempt themselves. Each queue's own tests run the conformance suite.
type fakeQueue struct {
	mu   sync.Mutex
	runs []Run
	// fail, if set, is every Enqueue's error.
	fail error
}

func (q *fakeQueue) Enqueue(_ context.Context, _ pgx.Tx, runs []Run) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.fail != nil {
		return q.fail
	}
	q.runs = append(q.runs, runs...)
	return nil
}

func (q *fakeQueue) queued() []RunID {
	q.mu.Lock()
	defer q.mu.Unlock()
	ids := make([]RunID, len(q.runs))
	for i, r := range q.runs {
		ids[i] = r.ID
	}
	return ids
}

func (q *fakeQueue) queuedRuns() []Run {
	q.mu.Lock()
	defer q.mu.Unlock()
	return slices.Clone(q.runs)
}

// fakeDB is a DB for tests that only construct a Client.
type fakeDB struct{}

func (fakeDB) Exec(context.Context, string, ...any) (pgconn.CommandTag, error) {
	return pgconn.CommandTag{}, errors.ErrUnsupported
}
func (fakeDB) Query(context.Context, string, ...any) (pgx.Rows, error) {
	return nil, errors.ErrUnsupported
}
func (fakeDB) QueryRow(context.Context, string, ...any) pgx.Row { return nil }
func (fakeDB) Begin(context.Context) (pgx.Tx, error)            { return nil, errors.ErrUnsupported }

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
