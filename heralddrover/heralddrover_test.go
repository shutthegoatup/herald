package heralddrover

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shutthegoatup/drover"
	"github.com/shutthegoatup/drover/drovermigrate"
	"github.com/shutthegoatup/drover/droverpg"

	"github.com/shutthegoatup/herald"
	"github.com/shutthegoatup/herald/email"
	"github.com/shutthegoatup/herald/internal/heraldtest"
	"github.com/shutthegoatup/herald/internal/storetest"
	"github.com/shutthegoatup/herald/publisher"
	"github.com/shutthegoatup/herald/sms"
	"github.com/shutthegoatup/herald/webhooks"
)

func TestConformance(t *testing.T) { heraldtest.Run(t, harness{}) }

func TestConformanceRemote(t *testing.T) { heraldtest.Run(t, harness{remote: true}) }

// harness runs the suite with the worker on herald's database, or, remote, with a worker
// that reaches herald's halves of each attempt through JSON.
type harness struct{ remote bool }

// newDrover returns a client on a migrated schema of its own, whose workers' supervisor
// passes often enough for a test.
func newDrover(t testing.TB, pool *pgxpool.Pool, cfg droverpg.Config) *droverpg.Client {
	t.Helper()
	cfg.Schema, cfg.Logger = storetest.Schema(t, "herald_drover"), storetest.Logger(t)
	cfg.Supervisor.Interval = 5 * time.Millisecond
	m, err := drovermigrate.New(pool, drovermigrate.Config{Schema: cfg.Schema})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	d, err := droverpg.New(pool, cfg)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

// testQueue is a Queue on its own drover schema.
type testQueue struct {
	*Queue
	pool   *pgxpool.Pool
	now    func() time.Time
	remote bool
}

func (h harness) Queue(t testing.TB, pool *pgxpool.Pool, now func() time.Time) heraldtest.Queue {
	t.Helper()
	d := newDrover(t, pool, droverpg.Config{Now: now})
	return &testQueue{Queue: New(d, Config{Logger: storetest.Logger(t)}), pool: pool, now: now, remote: h.remote}
}

func (q *testQueue) Prepare(t testing.TB, c *publisher.Client) {
	t.Helper()
	if err := q.Declare(t.Context(), c, DeclareOptions{}); err != nil {
		t.Fatal(err)
	}
}

func (q *testQueue) Work(t testing.TB, c *publisher.Client, concurrency int) {
	t.Helper()
	w := drover.NewWorker(q.drover, drover.WorkerConfig{
		PollInterval:    2 * time.Millisecond,
		PollIntervalMax: 5 * time.Millisecond,
		Logger:          storetest.Logger(t),
	})
	var d herald.Deliverer = c
	if q.remote {
		d = heraldtest.Remote(t, c)
	}
	q.Register(w, d, drover.Concurrency(concurrency))
	ctx, cancel := context.WithCancel(context.WithoutCancel(t.Context()))
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
			t.Errorf("worker: %v", err)
		}
	})
}

func (q *testQueue) Run(t testing.TB, r herald.RunID) heraldtest.Status {
	t.Helper()
	var state string
	var at time.Time
	var started bool
	if err := q.pool.QueryRow(t.Context(), `SELECT state::text, run_at, attempt > 0 FROM `+q.drover.Schema()+`.job
		WHERE queue = $1 AND data->>'run' = $2`, q.name, r.String()).Scan(&state, &at, &started); err != nil {
		t.Fatal(err)
	}
	switch state {
	case "available", "scheduled":
		if at.After(q.now()) {
			return heraldtest.Status{State: heraldtest.Waiting, At: at, Started: started}
		}
		return heraldtest.Status{State: heraldtest.Ready, At: at, Started: started}
	case "running":
		return heraldtest.Status{State: heraldtest.Running}
	case "completed", "cancelled":
		return heraldtest.Status{State: heraldtest.Finished}
	case "failed":
		return heraldtest.Status{State: heraldtest.GivenUp}
	}
	t.Fatalf("drover job state %q", state)
	return heraldtest.Status{}
}

func (q *testQueue) Runs(t testing.TB) int {
	t.Helper()
	var n int
	if err := q.pool.QueryRow(t.Context(), "SELECT count(*) FROM "+q.drover.Schema()+".job WHERE queue = $1", q.name).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// GiveUp puts the run one failure from its queue's limit.
func (q *testQueue) GiveUp(t testing.TB, r herald.RunID) {
	t.Helper()
	info, err := q.drover.Queue(t.Context(), q.name)
	if err != nil {
		t.Fatal(err)
	}
	max := info.Config.MaxAttempts
	if _, err := q.pool.Exec(t.Context(), "UPDATE "+q.drover.Schema()+".job SET failures = $1, attempt = $2 WHERE queue = $3 AND data->>'run' = $4",
		max-1, max, q.name, r.String()); err != nil {
		t.Fatal(err)
	}
}

// Lose leaves the run running on a lease that has just run out.
func (q *testQueue) Lose(t testing.TB, r herald.RunID) {
	t.Helper()
	if _, err := q.pool.Exec(t.Context(), "UPDATE "+q.drover.Schema()+`.job
		SET state = 'running', attempt = attempt + 1, attempted_at = $1, lease_expires_at = $1
		WHERE queue = $2 AND data->>'run' = $3`, q.now(), q.name, r.String()); err != nil {
		t.Fatal(err)
	}
}

func newQueue(t *testing.T, cfg publisher.Config) (*testQueue, *publisher.Client) {
	t.Helper()
	clock := storetest.NewClock()
	q := harness{}.Queue(t, storetest.Pool(t), clock.Now).(*testQueue)
	cfg.Schema = storetest.Schema(t, "herald_test")
	cfg.Queue = q
	cfg.Now = clock.Now
	if cfg.Sealer == nil {
		cfg.Sealer = heraldtest.Sealer{}
	}
	cfg.Logger = storetest.Quiet
	c, err := publisher.New(storetest.Pool(t), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	q.Prepare(t, c)
	return q, c
}

func TestDeclareLeavesHeraldTheSchedule(t *testing.T) {
	t.Parallel()
	q, _ := newQueue(t, publisher.Config{Retry: &webhooks.Retry{Schedule: []time.Duration{time.Minute}}})
	info, err := q.drover.Queue(t.Context(), q.name)
	if err != nil {
		t.Fatal(err)
	}
	if info.Config.MaxAttempts != 2+crashAllowance || info.Config.DeadLetter != q.abandoned() {
		t.Errorf("queue = %+v; want herald's 2 attempts and %d lost, dead letters to %s", info.Config, crashAllowance, q.abandoned())
	}
}

// One delivery whose runs herald can't finish, and its job.
func faulting(t *testing.T) (runner, *drover.Job[job]) {
	t.Helper()
	q, c := newQueue(t, publisher.Config{Sealer: heraldtest.Sealer{FailOpen: errors.New("key ring unavailable")}})
	if _, _, err := c.CreateEndpoint(t.Context(), "t", publisher.EndpointInput{URL: "https://example.com/a", EventTypes: []publisher.EventType{publisher.AllEvents}}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Publish(t.Context(), "t", "a", func() (any, error) { return nil, nil }, publisher.PublishOptions{}); err != nil {
		t.Fatal(err)
	}
	var d herald.RunID
	if err := q.pool.QueryRow(t.Context(), "SELECT run_id FROM "+c.Schema()+".delivery").Scan(&d); err != nil {
		t.Fatal(err)
	}
	return runner{client: c, logger: storetest.Logger(t)}, &drover.Job[job]{Data: job{Run: d}, Attempt: 1}
}

// herald's own faults are waited out, counting nothing however long they last: herald
// abandons a delivery they hold up for its FaultLimit itself.
func TestHeraldsFaultsNeverCount(t *testing.T) {
	t.Parallel()
	r, j := faulting(t)
	for _, attempt := range []int{1, 10000} {
		j.Attempt = attempt
		var snoozed *drover.SnoozeError
		if err := r.attempt(t.Context(), j); !errors.As(err, &snoozed) || snoozed.Delay != herald.FaultWait {
			t.Errorf("herald's own error on claim %d: %v, want a %v snooze that counts nothing", attempt, err, herald.FaultWait)
		}
	}
}

func TestShutdownDoesntCount(t *testing.T) {
	t.Parallel()
	q, c := newQueue(t, publisher.Config{Sender: webhooks.NewSender(webhooks.Options{AllowPrivate: true, AllowHTTP: true})})
	var cancel context.CancelCauseFunc
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = r.Body.Read(make([]byte, 1<<16))
		cancel(nil)
		<-r.Context().Done()
	}))
	t.Cleanup(slow.Close)
	if _, _, err := c.CreateEndpoint(t.Context(), "t", publisher.EndpointInput{URL: slow.URL, EventTypes: []publisher.EventType{publisher.AllEvents}}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Publish(t.Context(), "t", "a", func() (any, error) { return nil, nil }, publisher.PublishOptions{}); err != nil {
		t.Fatal(err)
	}
	var d herald.RunID
	if err := q.pool.QueryRow(t.Context(), "SELECT run_id FROM "+c.Schema()+".delivery").Scan(&d); err != nil {
		t.Fatal(err)
	}
	r := runner{client: c, logger: storetest.Logger(t)}
	j := &drover.Job[job]{Data: job{Run: d}, Attempt: 1}
	for _, tt := range []struct {
		cause error
		check func(error) bool
	}{
		{drover.ErrShutdown, func(err error) bool { var s *drover.SnoozeError; return errors.As(err, &s) && s.Delay == 0 }},
	} {
		ctx, c := context.WithCancelCause(t.Context())
		cancel = func(error) { c(tt.cause) }
		if err := r.attempt(ctx, j); !tt.check(err) {
			t.Errorf("cancelled by %v: %v", tt.cause, err)
		}
	}
}

func TestResultRefusesAnUnsetNext(t *testing.T) {
	if err := result(herald.Next{}); err == nil {
		t.Error("an unset Next settled a job")
	}
}

// An application's queue defaults don't reach what herald relies on: a time limit would
// cut a slow endpoint short as herald's fault, never counted against it.
func TestDeclarePinsWhatHeraldReliesOn(t *testing.T) {
	t.Parallel()
	pool := storetest.Pool(t)
	d := newDrover(t, pool, droverpg.Config{
		QueueDefaults: droverpg.QueueConfig{
			TimeLimit: 300 * time.Millisecond, MaxAttempts: 1, Lease: time.Hour, RetryDelay: -1,
			Backoff: droverpg.Exponential, RetryDelayMax: -1, MaxRunning: 1, RateLimit: 1, RatePeriod: time.Hour,
		},
	})
	c, err := publisher.New(pool, publisher.Config{Schema: storetest.Schema(t, "herald_test"), Sealer: heraldtest.Sealer{}, Queue: New(d, Config{}), Logger: storetest.Logger(t)})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	q := New(d, Config{})
	if err := q.Declare(t.Context(), c, DeclareOptions{}); err != nil {
		t.Fatal(err)
	}
	for name, attempts := range map[string]int{q.name: c.MaxAttempts() + crashAllowance, q.abandoned(): crashAllowance} {
		info, err := d.Queue(t.Context(), name)
		if err != nil {
			t.Fatal(err)
		}
		got := info.Config
		if got.TimeLimit > 0 || got.MaxAttempts != attempts || got.Lease != time.Minute || got.RetryDelay != herald.FaultWait ||
			got.Backoff != droverpg.Constant || got.MaxRunning > 0 || got.RateLimit > 0 {
			t.Errorf("%s = %+v; want herald's settings, %d attempts", name, got, attempts)
		}
	}
}

func TestDeclareRefusesAnotherKindOfRun(t *testing.T) {
	t.Parallel()
	queues := []*Queue{
		New(nil, Config{}), NewEmail(nil, Config{}), NewEmailEvents(nil, Config{}),
		NewText(nil, Config{}), NewTextEvents(nil, Config{}),
	}
	// In the order of the queues they are for.
	scheduled := []Scheduled{
		&publisher.Client{}, &email.Mailer{}, &email.EventApplier{}, &sms.Texter{}, &sms.EventApplier{},
	}
	for i, q := range queues {
		for j, d := range scheduled {
			if i == j {
				if d.RunKind() != q.kind {
					t.Errorf("queue %q is for %s runs, not the %s runs of %T", q.name, q.kind, d.RunKind(), d)
				}
				continue
			}
			if err := q.Declare(t.Context(), d, DeclareOptions{}); err == nil {
				t.Errorf("queue %q was declared for %T", q.name, d)
			}
		}
	}
}
