package heraldriver

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivermigrate"
	"github.com/riverqueue/river/rivertype"

	"github.com/shutthegoatup/herald"
	"github.com/shutthegoatup/herald/internal/heraldtest"
	"github.com/shutthegoatup/herald/webhooks"
)

func TestConformance(t *testing.T) { heraldtest.Run(t, harness{}) }

func TestConformanceRemote(t *testing.T) { heraldtest.Run(t, harness{remote: true}) }

// harness runs the suite with herald's client in the workers, or, remote, with workers that
// reach herald's halves of each attempt through JSON.
type harness struct{ remote bool }

// stubTime is River's clock in a test: the suite's.
type stubTime struct{ now func() time.Time }

func (s stubTime) Now() time.Time { return s.now() }

func (s stubTime) NowOrNil() *time.Time {
	t := s.now()
	return &t
}

// testQueue is a Queue on its own River schema, inserting through an insert-only client.
type testQueue struct {
	*Queue
	pool   *pgxpool.Pool
	schema string
	now    func() time.Time
	remote bool
}

func (h harness) Queue(t testing.TB, pool *pgxpool.Pool, now func() time.Time) heraldtest.Queue {
	t.Helper()
	schema := heraldtest.Schema(t, "herald_river")
	if _, err := pool.Exec(t.Context(), "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	m, err := rivermigrate.New(riverpgxv5.New(pool), &rivermigrate.Config{Schema: schema, Logger: heraldtest.Quiet})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.Migrate(t.Context(), rivermigrate.DirectionUp, nil); err != nil {
		t.Fatal(err)
	}
	rc, err := river.NewClient(riverpgxv5.New(pool), &river.Config{
		Schema: schema,
		Logger: heraldtest.Quiet,
		Test:   river.TestConfig{Time: stubTime{now}},
	})
	if err != nil {
		t.Fatal(err)
	}
	q := New(rc, Config{Logger: heraldtest.Quiet, SweepInterval: 50 * time.Millisecond})
	q.now = now
	return &testQueue{Queue: q, pool: pool, schema: schema, now: now, remote: h.remote}
}

func (q *testQueue) Prepare(testing.TB, *herald.Client) {}

func (q *testQueue) Work(t testing.TB, c *herald.Client, concurrency int) {
	t.Helper()
	workers := river.NewWorkers()
	var d herald.Deliverer = c
	if q.remote {
		d = heraldtest.Remote(t, c)
	}
	if err := q.Register(workers, d); err != nil {
		t.Fatal(err)
	}
	rc, err := river.NewClient(riverpgxv5.New(q.pool), &river.Config{
		Schema:               q.schema,
		Logger:               heraldtest.Quiet,
		Queues:               map[string]river.QueueConfig{q.queue: {MaxWorkers: concurrency}},
		Workers:              workers,
		PeriodicJobs:         []*river.PeriodicJob{q.SweepJob()},
		FetchCooldown:        time.Millisecond,
		RescueStuckJobsAfter: Config{}.RescueAfter(),
		FetchPollInterval:    2 * time.Millisecond,
		Test:                 river.TestConfig{Time: stubTime{q.now}},
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.WithoutCancel(t.Context())
	if err := rc.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		stop, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		if err := rc.Stop(stop); err != nil {
			t.Errorf("stopping River: %v", err)
		}
	})
}

func (q *testQueue) Run(t testing.TB, r herald.RunID) heraldtest.Status {
	t.Helper()
	var state string
	var at time.Time
	if err := q.pool.QueryRow(t.Context(), `SELECT state::text, scheduled_at FROM `+q.schema+`.river_job
		WHERE kind = $1 AND args->>'run' = $2`, attemptArgs{}.Kind(), r.String()).Scan(&state, &at); err != nil {
		t.Fatal(err)
	}
	switch state {
	case "available", "scheduled", "retryable", "pending":
		if at.After(q.now()) {
			return heraldtest.Status{State: heraldtest.Waiting, At: at}
		}
		return heraldtest.Status{State: heraldtest.Ready, At: at}
	case "running":
		return heraldtest.Status{State: heraldtest.Running}
	case "completed":
		return heraldtest.Status{State: heraldtest.Finished}
	case "discarded", "cancelled":
		return heraldtest.Status{State: heraldtest.GivenUp}
	}
	t.Fatalf("River job state %q", state)
	return heraldtest.Status{}
}

func (q *testQueue) Runs(t testing.TB) int {
	t.Helper()
	var n int
	if err := q.pool.QueryRow(t.Context(), "SELECT count(*) FROM "+q.schema+".river_job WHERE kind = $1", attemptArgs{}.Kind()).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// Lose leaves the run running, taken longer ago than River rescues after. River's rescuer
// reads the wall clock, not the test's.
func (q *testQueue) Lose(t testing.TB, r herald.RunID) {
	t.Helper()
	if _, err := q.pool.Exec(t.Context(), "UPDATE "+q.schema+`.river_job
		SET state = 'running', attempt = attempt + 1, attempted_at = now() - $1::interval, attempted_by = '{gone}'
		WHERE kind = $2 AND args->>'run' = $3`, Config{}.RescueAfter()+time.Minute, attemptArgs{}.Kind(), r.String()); err != nil {
		t.Fatal(err)
	}
}

// GiveUp leaves the run one attempt short of its limit.
func (q *testQueue) GiveUp(t testing.TB, r herald.RunID) {
	t.Helper()
	if _, err := q.pool.Exec(t.Context(), "UPDATE "+q.schema+".river_job SET attempt = max_attempts - 1 WHERE kind = $1 AND args->>'run' = $2",
		attemptArgs{}.Kind(), r.String()); err != nil {
		t.Fatal(err)
	}
}

func TestResultRefusesAnUnsetNext(t *testing.T) {
	if err := result(herald.Next{}); err == nil {
		t.Error("an unset Next settled a job")
	}
	var snoozed *river.JobSnoozeError
	if err := result(herald.Next{Kind: herald.Retry, After: time.Minute}); !errors.As(err, &snoozed) || snoozed.Duration != time.Minute {
		t.Errorf("a retry: %v, want an uncounted snooze", err)
	}
}

// River's rescuer discards a stuck job without running it: the sweep fails its delivery.
func TestSweepAbandonsWhatRiverDiscarded(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	clock := heraldtest.NewClock()
	pool := heraldtest.Pool(t)
	q := harness{}.Queue(t, pool, clock.Now).(*testQueue)
	c, err := herald.New(pool, herald.Config{Schema: heraldtest.Schema(t, "herald_test"), Sealer: heraldtest.Sealer{}, Queue: q, Now: clock.Now, Logger: heraldtest.Quiet})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		if _, _, err := c.CreateEndpoint(ctx, "t", herald.EndpointInput{URL: "https://example.com/a", EventTypes: []herald.EventType{herald.AllEvents}}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := c.Publish(ctx, "t", "a", func() (any, error) { return nil, nil }); err != nil {
		t.Fatal(err)
	}
	// Two discarded, by the rescuer and by an operator's cancel; one still running.
	if _, err := pool.Exec(ctx, `UPDATE `+q.schema+`.river_job AS j SET state = s.state::`+q.schema+`.river_job_state, finalized_at = now()
		FROM (SELECT id, (ARRAY['discarded', 'cancelled'])[row_number() OVER (ORDER BY id)] AS state FROM `+q.schema+`.river_job ORDER BY id LIMIT 2) AS s
		WHERE j.id = s.id`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "UPDATE "+q.schema+".river_job SET state = 'running', attempted_at = now(), attempt = 1 WHERE state = 'available'"); err != nil {
		t.Fatal(err)
	}
	w := &sweepWorker{queue: q.Queue, client: c}
	for range 2 { // again, as the next sweep would
		if err := w.Work(ctx, nil); err != nil {
			t.Fatal(err)
		}
	}
	rows, err := pool.Query(ctx, "SELECT status::text FROM "+c.Schema()+".delivery ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	statuses, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"failed", "failed", "queued"}; !slices.Equal(statuses, want) {
		t.Errorf("deliveries %v, want %v", statuses, want)
	}
}

func TestTimeoutCountsAndStopDoesnt(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	clock := heraldtest.NewClock()
	pool := heraldtest.Pool(t)
	q := harness{}.Queue(t, pool, clock.Now).(*testQueue)
	c, err := herald.New(pool, herald.Config{
		Schema: heraldtest.Schema(t, "herald_test"), Sealer: heraldtest.Sealer{}, Queue: q, Now: clock.Now, Logger: heraldtest.Quiet,
		Sender: webhooks.NewSender(webhooks.Options{AllowPrivate: true, AllowHTTP: true}),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	var cancel func()
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		cancel()
		<-r.Context().Done()
	}))
	t.Cleanup(slow.Close)
	if _, _, err := c.CreateEndpoint(ctx, "t", herald.EndpointInput{URL: slow.URL, EventTypes: []herald.EventType{herald.AllEvents}}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Publish(ctx, "t", "a", func() (any, error) { return nil, nil }); err != nil {
		t.Fatal(err)
	}
	var d herald.RunID
	if err := pool.QueryRow(ctx, "SELECT run_id FROM "+c.Schema()+".delivery").Scan(&d); err != nil {
		t.Fatal(err)
	}
	w := &attemptWorker{client: c, timeout: time.Minute, logger: heraldtest.Quiet}
	j := &river.Job[attemptArgs]{JobRow: &rivertype.JobRow{Attempt: 1, MaxAttempts: crashAllowance}, Args: attemptArgs{Run: d}}

	stop, stopped := context.WithCancelCause(ctx)
	cancel = func() { stopped(errors.New("River is stopping")) }
	var snoozed *river.JobSnoozeError
	if err := w.Work(stop, j); !errors.As(err, &snoozed) || snoozed.Duration != 0 {
		t.Errorf("stopped: %v, want an uncounted snooze to run again at once", err)
	}
	timedOut, expire := context.WithCancelCause(ctx)
	cancel = func() { expire(context.DeadlineExceeded) }
	if err := w.Work(timedOut, j); err == nil || errors.As(err, &snoozed) {
		t.Errorf("timed out: %v, want the error, counted", err)
	}
}

// A run that times out on its last attempt hands its delivery over at once, without the
// sweep. herald's own fault, even then, is waited out.
func TestLastFailedAttemptAbandons(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	clock := heraldtest.NewClock()
	pool := heraldtest.Pool(t)
	q := harness{}.Queue(t, pool, clock.Now).(*testQueue)
	c, err := herald.New(pool, herald.Config{
		Schema: heraldtest.Schema(t, "herald_test"), Queue: q, Now: clock.Now, Logger: heraldtest.Quiet,
		Sealer: heraldtest.Sealer{FailOpen: errors.New("key ring unavailable")},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if _, _, err := c.CreateEndpoint(ctx, "t", herald.EndpointInput{URL: "https://example.com/a", EventTypes: []herald.EventType{herald.AllEvents}}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Publish(ctx, "t", "a", func() (any, error) { return nil, nil }); err != nil {
		t.Fatal(err)
	}
	var d herald.RunID
	if err := pool.QueryRow(ctx, "SELECT run_id FROM "+c.Schema()+".delivery").Scan(&d); err != nil {
		t.Fatal(err)
	}
	w := &attemptWorker{client: c, timeout: time.Minute, logger: heraldtest.Quiet}
	status := func() (s string) {
		if err := pool.QueryRow(ctx, "SELECT status::text FROM "+c.Schema()+".delivery").Scan(&s); err != nil {
			t.Fatal(err)
		}
		return s
	}
	max := crashAllowance
	last := &river.Job[attemptArgs]{JobRow: &rivertype.JobRow{Attempt: max, MaxAttempts: max}, Args: attemptArgs{Run: d}}
	var snoozed *river.JobSnoozeError
	if err := w.Work(ctx, last); !errors.As(err, &snoozed) || snoozed.Duration != herald.FaultWait || status() != "queued" {
		t.Errorf("herald's fault on the last attempt: %v, %s; want a FaultWait snooze, still queued", err, status())
	}
	timedOut, cancel := context.WithDeadline(ctx, time.Now().Add(-time.Second))
	defer cancel()
	for _, tt := range []struct {
		attempt int
		want    string
	}{{max - 1, "queued"}, {max, "failed"}} {
		j := &river.Job[attemptArgs]{JobRow: &rivertype.JobRow{Attempt: tt.attempt, MaxAttempts: max}, Args: attemptArgs{Run: d}}
		if err := w.Work(timedOut, j); err == nil || errors.As(err, &snoozed) {
			t.Errorf("attempt %d timed out: %v, want the error, counted", tt.attempt, err)
		}
		if got := status(); got != tt.want {
			t.Errorf("after attempt %d of %d: %s, want %s", tt.attempt, max, got, tt.want)
		}
	}
}
