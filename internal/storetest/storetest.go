// Package storetest is what herald's tests of anything stored need: a Postgres to store it in,
// a schema of the test's own, a clock moved by hand and a queue that keeps its runs.
package storetest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/shutthegoatup/herald"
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

// Pool returns the test database's pool.
func Pool(t testing.TB) *pgxpool.Pool {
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

// Schema returns a fresh schema name with the prefix, which the test drops when it ends.
func Schema(t testing.TB, prefix string) string {
	t.Helper()
	p := Pool(t)
	schema := fmt.Sprintf("%s_%x", prefix, rand.Uint64())
	t.Cleanup(func() {
		if _, err := p.Exec(context.Background(), "DROP SCHEMA IF EXISTS "+schema+" CASCADE"); err != nil {
			t.Errorf("dropping schema: %v", err)
		}
	})
	return schema
}

// Clock is a clock a test moves by hand.
type Clock struct {
	mu  sync.Mutex
	now time.Time
}

// NewClock returns a clock at a fixed time.
func NewClock() *Clock {
	return &Clock{now: time.Date(2030, 1, 1, 12, 0, 0, 0, time.UTC)}
}

func (c *Clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *Clock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// Queue keeps the runs it is given, outside any transaction, and runs none: a test using it
// calls Attempt itself. Each queue's own tests run the conformance suite.
type Queue struct {
	mu   sync.Mutex
	runs []herald.Run
	// fail, if set, is every Enqueue's error.
	fail error
}

// FailWith makes every Enqueue fail with err, until it is nil.
func (q *Queue) FailWith(err error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.fail = err
}

func (q *Queue) Enqueue(_ context.Context, _ pgx.Tx, runs []herald.Run) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.fail != nil {
		return q.fail
	}
	q.runs = append(q.runs, runs...)
	return nil
}

func (q *Queue) Queued() []herald.RunID {
	q.mu.Lock()
	defer q.mu.Unlock()
	ids := make([]herald.RunID, len(q.runs))
	for i, r := range q.runs {
		ids[i] = r.ID
	}
	return ids
}

func (q *Queue) QueuedRuns() []herald.Run {
	q.mu.Lock()
	defer q.mu.Unlock()
	return slices.Clone(q.runs)
}

// NoDB is a DB for tests that only construct what uses it.
type NoDB struct{}

func (NoDB) Exec(context.Context, string, ...any) (pgconn.CommandTag, error) {
	return pgconn.CommandTag{}, errors.ErrUnsupported
}
func (NoDB) Query(context.Context, string, ...any) (pgx.Rows, error) {
	return nil, errors.ErrUnsupported
}
func (NoDB) QueryRow(context.Context, string, ...any) pgx.Row { return nil }
func (NoDB) Begin(context.Context) (pgx.Tx, error)            { return nil, errors.ErrUnsupported }

// Quiet is a logger that drops everything.
var Quiet = slog.New(slog.DiscardHandler)

// Logger keeps what is logged at warnings and above, and writes it to the test's log if the
// test fails: a queue's workers say there why a run went astray.
func Logger(t testing.TB) *slog.Logger {
	t.Helper()
	var (
		mu  sync.Mutex
		buf bytes.Buffer
	)
	t.Cleanup(func() {
		mu.Lock()
		defer mu.Unlock()
		if t.Failed() && buf.Len() > 0 {
			t.Logf("logged:\n%s", buf.Bytes())
		}
	})
	return slog.New(slog.NewTextHandler(lockedWriter{&mu, &buf}, &slog.HandlerOptions{Level: slog.LevelWarn}))
}

type lockedWriter struct {
	mu  *sync.Mutex
	buf *bytes.Buffer
}

func (w lockedWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.Write(p)
}

// Eventually waits for cond, failing the test after 30 seconds: River's rescuer starts on a
// stagger, under a leader it elects.
func Eventually(t testing.TB, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}
