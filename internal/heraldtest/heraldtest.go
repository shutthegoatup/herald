// Package heraldtest checks that a herald.Queue runs herald's attempts as herald expects.
// Each queue's tests call Run with a Harness for it.
package heraldtest

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/shutthegoatup/herald"
	"github.com/shutthegoatup/herald/internal/storetest"
	"github.com/shutthegoatup/herald/publisher"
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
	Prepare(t testing.TB, c *publisher.Client)
	// Work runs workers making the client's attempts, concurrency at a time, until the
	// test ends.
	Work(t testing.TB, c *publisher.Client, concurrency int)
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

// Sealer seals by reversing, bound to the owner. FailOpen makes Open fail, after Opening
// is called, if set.
type Sealer struct {
	FailOpen error
	Opening  func()
	// Failing, if set, fails Open with FailOpen only while it is true.
	Failing *atomic.Bool
}

func (s Sealer) Seal(_ context.Context, owner publisher.SecretOwner, secret string) (string, error) {
	return owner.Endpoint.String() + ":" + reverse(secret), nil
}

func (s Sealer) Open(_ context.Context, owner publisher.SecretOwner, sealed string) (string, error) {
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
	c     *publisher.Client
	q     Queue
	clock *storetest.Clock
}

func newSuite(t *testing.T, h Harness, cfg publisher.Config) *suite {
	t.Helper()
	clock := storetest.NewClock()
	p := storetest.Pool(t)
	q := h.Queue(t, p, clock.Now)
	cfg.Schema = storetest.Schema(t, "herald_test")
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
		cfg.Logger = storetest.Quiet
	}
	c, err := publisher.New(p, cfg)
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

func (s *suite) deliveries(m publisher.MessageID) []deliveryRow {
	s.t.Helper()
	rows, err := storetest.Pool(s.t).Query(s.t.Context(), `SELECT id, run_id, status::text, failure::text, attempts, next_attempt_at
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

func (s *suite) delivery(m publisher.MessageID) deliveryRow {
	s.t.Helper()
	ds := s.deliveries(m)
	if len(ds) != 1 {
		s.t.Fatalf("%d deliveries of %s, want 1", len(ds), m)
	}
	return ds[0]
}

func (s *suite) run(m publisher.MessageID) Status {
	s.t.Helper()
	return s.q.Run(s.t, herald.RunID(s.delivery(m).RunID))
}

// waiting waits until the queue holds the message's run for later, so a test moves the
// clock only after the queue has read it.
func (s *suite) waiting(m publisher.MessageID) Status {
	s.t.Helper()
	var r Status
	storetest.Eventually(s.t, "the run to wait", func() bool { r = s.run(m); return r.State == Waiting })
	return r
}

func (s *suite) publish(eventType publisher.EventType, data any) publisher.MessageID {
	s.t.Helper()
	id, err := s.c.Publish(s.t.Context(), "t", eventType, func() (any, error) { return data, nil }, publisher.PublishOptions{})
	if err != nil {
		s.t.Fatal(err)
	}
	return id
}

func (s *suite) create(url string, types ...publisher.EventType) (publisher.Endpoint, string) {
	s.t.Helper()
	return createOn(s.t, s.c, "t", url, types...)
}

func createOn(t testing.TB, c *publisher.Client, tenant herald.Tenant, url string, types ...publisher.EventType) (publisher.Endpoint, string) {
	t.Helper()
	e, secret, err := c.CreateEndpoint(t.Context(), tenant, publisher.EndpointInput{URL: url, EventTypes: types})
	if err != nil {
		t.Fatal(err)
	}
	return e, secret
}

func (s *suite) endpoint(id publisher.EndpointID) publisher.Endpoint {
	s.t.Helper()
	e, err := s.c.GetEndpoint(s.t.Context(), "t", id)
	if err != nil {
		s.t.Fatal(err)
	}
	return e
}

func (s *suite) exec(sql string, args ...any) {
	s.t.Helper()
	if _, err := storetest.Pool(s.t).Exec(s.t.Context(), sql, args...); err != nil {
		s.t.Fatal(err)
	}
}

// disabledLog keeps what OnEndpointDisabled was told.
type disabledLog struct {
	mu        sync.Mutex
	endpoints []publisher.Endpoint
	fail      error
}

func (l *disabledLog) hook(_ context.Context, _ pgx.Tx, e publisher.Endpoint) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.fail != nil {
		return l.fail
	}
	l.endpoints = append(l.endpoints, e)
	return nil
}

func (l *disabledLog) told() []publisher.Endpoint {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]publisher.Endpoint(nil), l.endpoints...)
}

func (l *disabledLog) succeed() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.fail = nil
}
