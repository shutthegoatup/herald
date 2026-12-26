// Package heraldtest checks that a herald.Queue runs herald's attempts as herald expects.
// Each queue's tests call Run with a Harness for it.
package heraldtest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/shutthegoatup/herald"
	"github.com/shutthegoatup/herald/webhooks"
)

// Harness makes queues of one kind for the suite.
type Harness interface {
	// Queue returns a queue on a fresh schema of the pool's database, reading the clock
	// given, which it drops when the test ends.
	Queue(t testing.TB, pool *pgxpool.Pool, now func() time.Time) Queue
}

// Queue is a herald.Queue the suite can drive and look into.
type Queue interface {
	herald.Queue
	// Prepare readies the queue for the client before anything is published, as by
	// declaring its queues.
	Prepare(t testing.TB, c *herald.Client)
	// Work runs workers making the client's attempts, concurrency at a time, until the
	// test ends.
	Work(t testing.TB, c *herald.Client, concurrency int)
	// Run reports the run.
	Run(t testing.TB, r herald.RunID) Status
	// Runs counts the runs the queue holds.
	Runs(t testing.TB) int
	// GiveUp makes the run's next failure the queue's last, so the queue
	// gives up on it.
	GiveUp(t testing.TB, r herald.RunID)
	// Lose leaves the run as a worker that died mid-attempt leaves it: taken, and never
	// to report back, for the queue's own rescue to find.
	Lose(t testing.TB, r herald.RunID)
}

// Status is where a delivery's run is, as the queue holds it.
type Status struct {
	State RunState
	// At is when it runs next, if it is Ready or Waiting.
	At time.Time
	// Started says the queue has started it before, if it is Ready or Waiting.
	Started bool
}

// RunState is a run's state, in terms every queue has.
type RunState int

const (
	// Ready runs as soon as a worker takes it.
	Ready RunState = iota + 1
	// Waiting runs at Run.At, in the future.
	Waiting
	// Running is being worked.
	Running
	// Finished ended as herald said: delivered, or failed for good.
	Finished
	// GivenUp ended because the queue gave up on it.
	GivenUp
)

func (s RunState) String() string {
	return [...]string{"unknown", "ready", "waiting", "running", "finished", "given up"}[min(int(s), 5)]
}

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
func NewClock() *Clock { return &Clock{now: time.Date(2030, 1, 1, 12, 0, 0, 0, time.UTC)} }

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

// Sealer seals by reversing, bound to the owner. FailOpen makes Open fail, after Opening
// is called, if set.
type Sealer struct {
	FailOpen error
	Opening  func()
	// Failing, if set, fails Open with FailOpen only while it is true.
	Failing *atomic.Bool
}

func (s Sealer) Seal(_ context.Context, owner herald.SecretOwner, secret string) (string, error) {
	return owner.Endpoint.String() + ":" + reverse(secret), nil
}

func (s Sealer) Open(_ context.Context, owner herald.SecretOwner, sealed string) (string, error) {
	if s.Opening != nil {
		s.Opening()
	}
	if s.FailOpen != nil && (s.Failing == nil || s.Failing.Load()) {
		return "", s.FailOpen
	}
	body, ok := strings.CutPrefix(sealed, owner.Endpoint.String()+":")
	if !ok {
		return "", errors.New("sealed for another owner")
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

// RunFinishes waits for run to finish, failing the test with the state it was left in.
func RunFinishes(t testing.TB, q Queue, run herald.RunID) {
	t.Helper()
	var last Status
	deadline := time.Now().Add(30 * time.Second)
	for last = q.Run(t, run); last.State != Finished; last = q.Run(t, run) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for the run to finish: %v, at %v", last.State, last.At)
		}
		time.Sleep(2 * time.Millisecond)
	}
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

// receiver is an endpoint that answers each request with the status its answer function
// gives, and keeps what it was sent.
type receiver struct {
	*httptest.Server
	mu       sync.Mutex
	answer   func(n int) (status int, retryAfter string)
	received []received
}

type received struct {
	header http.Header
	body   []byte
}

func newReceiver(t testing.TB, answer func(n int) (int, string)) *receiver {
	t.Helper()
	r := &receiver{answer: answer}
	r.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		body, _ := io.ReadAll(req.Body)
		r.mu.Lock()
		r.received = append(r.received, received{header: req.Header.Clone(), body: body})
		status, retryAfter := r.answer(len(r.received))
		r.mu.Unlock()
		if retryAfter != "" {
			w.Header().Set("Retry-After", retryAfter)
		}
		w.WriteHeader(status)
	}))
	t.Cleanup(r.Close)
	return r
}

func always(status int) func(int) (int, string) {
	return func(int) (int, string) { return status, "" }
}

func (r *receiver) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.received)
}

func (r *receiver) request(i int) received {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.received[i]
}

// localSender reaches httptest servers.
var localSender = webhooks.NewSender(webhooks.Options{AllowPrivate: true, AllowHTTP: true})

// suite is one test's client, its queue and its clock.
type suite struct {
	t     *testing.T
	c     *herald.Client
	q     Queue
	clock *Clock
}

func newSuite(t *testing.T, h Harness, cfg herald.Config) *suite {
	t.Helper()
	clock := NewClock()
	p := Pool(t)
	q := h.Queue(t, p, clock.Now)
	cfg.Schema = Schema(t, "herald_test")
	cfg.Queue = q
	cfg.Now = clock.Now
	if cfg.Sealer == nil {
		cfg.Sealer = Sealer{}
	}
	if cfg.Sender == nil {
		cfg.Sender = localSender
	}
	if cfg.Retry == nil {
		cfg.Retry = &webhooks.Retry{Jitter: 0} // the spec's schedule exactly
	}
	if cfg.Logger == nil {
		cfg.Logger = Quiet
	}
	c, err := herald.New(p, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	senders.Store(c, cfg.Sender)
	t.Cleanup(func() { senders.Delete(c) })
	q.Prepare(t, c)
	return &suite{t: t, c: c, q: q, clock: clock}
}

func (s *suite) work() { s.q.Work(s.t, s.c, 1) }

type deliveryRow struct {
	ID            uuid.UUID
	RunID         uuid.UUID
	Status        string
	Failure       *string
	Attempts      int
	NextAttemptAt time.Time
}

func (s *suite) deliveries(m herald.MessageID) []deliveryRow {
	s.t.Helper()
	rows, err := Pool(s.t).Query(s.t.Context(), `SELECT id, run_id, status::text, failure::text, attempts, next_attempt_at
		FROM `+s.c.Schema()+`.delivery WHERE message_id = $1 ORDER BY endpoint_id`, string(m))
	if err != nil {
		s.t.Fatal(err)
	}
	out, err := pgx.CollectRows(rows, pgx.RowToStructByPos[deliveryRow])
	if err != nil {
		s.t.Fatal(err)
	}
	return out
}

func (s *suite) delivery(m herald.MessageID) deliveryRow {
	s.t.Helper()
	ds := s.deliveries(m)
	if len(ds) != 1 {
		s.t.Fatalf("%d deliveries of %s, want 1", len(ds), m)
	}
	return ds[0]
}

func (s *suite) run(m herald.MessageID) Status {
	s.t.Helper()
	return s.q.Run(s.t, herald.RunID(s.delivery(m).RunID))
}

// waiting waits until the queue holds the message's run for later, so a test moves the
// clock only after the queue has read it.
func (s *suite) waiting(m herald.MessageID) Status {
	s.t.Helper()
	var r Status
	Eventually(s.t, "the run to wait", func() bool { r = s.run(m); return r.State == Waiting })
	return r
}

func (s *suite) publish(eventType herald.EventType, data any) herald.MessageID {
	s.t.Helper()
	id, err := s.c.Publish(s.t.Context(), "t", eventType, func() (any, error) { return data, nil }, herald.PublishOptions{})
	if err != nil {
		s.t.Fatal(err)
	}
	return id
}

func (s *suite) create(url string, types ...herald.EventType) (herald.Endpoint, string) {
	s.t.Helper()
	return createOn(s.t, s.c, "t", url, types...)
}

func createOn(t testing.TB, c *herald.Client, tenant herald.Tenant, url string, types ...herald.EventType) (herald.Endpoint, string) {
	t.Helper()
	e, secret, err := c.CreateEndpoint(t.Context(), tenant, herald.EndpointInput{URL: url, EventTypes: types})
	if err != nil {
		t.Fatal(err)
	}
	return e, secret
}

func (s *suite) endpoint(id herald.EndpointID) herald.Endpoint {
	s.t.Helper()
	e, err := s.c.GetEndpoint(s.t.Context(), "t", id)
	if err != nil {
		s.t.Fatal(err)
	}
	return e
}

func (s *suite) exec(sql string, args ...any) {
	s.t.Helper()
	if _, err := Pool(s.t).Exec(s.t.Context(), sql, args...); err != nil {
		s.t.Fatal(err)
	}
}

// disabledLog keeps what OnEndpointDisabled was told.
type disabledLog struct {
	mu        sync.Mutex
	endpoints []herald.Endpoint
	fail      error
}

func (l *disabledLog) hook(_ context.Context, _ pgx.Tx, e herald.Endpoint) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.fail != nil {
		return l.fail
	}
	l.endpoints = append(l.endpoints, e)
	return nil
}

func (l *disabledLog) told() []herald.Endpoint {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]herald.Endpoint(nil), l.endpoints...)
}

func (l *disabledLog) succeed() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.fail = nil
}
