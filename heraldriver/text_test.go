package heraldriver

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivermigrate"

	"github.com/shutthegoatup/herald"
	"github.com/shutthegoatup/herald/internal/heraldtest"
	"github.com/shutthegoatup/herald/internal/storetest"
	"github.com/shutthegoatup/herald/sms"
)

func TestTextConformance(t *testing.T) { heraldtest.RunText(t, textHarness{}) }

type textHarness struct{}

type textQueue struct {
	*Queue
	events *Queue
	pool   *pgxpool.Pool
	schema string
}

func (q textQueue) Events() herald.Queue { return q.events }

func (textHarness) TextQueue(t testing.TB, pool *pgxpool.Pool) heraldtest.TextQueue {
	t.Helper()
	schema := storetest.Schema(t, "herald_river")
	if _, err := pool.Exec(t.Context(), "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	m, err := rivermigrate.New(riverpgxv5.New(pool), &rivermigrate.Config{Schema: schema, Logger: storetest.Logger(t)})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.Migrate(t.Context(), rivermigrate.DirectionUp, nil); err != nil {
		t.Fatal(err)
	}
	rc, err := river.NewClient(riverpgxv5.New(pool), &river.Config{Schema: schema, Logger: storetest.Logger(t)})
	if err != nil {
		t.Fatal(err)
	}
	return textQueue{
		Queue:  NewText(rc, Config{Logger: storetest.Logger(t), SweepInterval: 50 * time.Millisecond}),
		events: NewTextEvents(rc, Config{Logger: storetest.Logger(t), SweepInterval: 50 * time.Millisecond}),
		pool:   pool, schema: schema,
	}
}

func (textQueue) Prepare(testing.TB, *sms.Texter) {}

func (q textQueue) Work(t testing.TB, m *sms.Texter, concurrency int) func() {
	t.Helper()
	workers := river.NewWorkers()
	if err := q.Register(workers, m); err != nil {
		t.Fatal(err)
	}
	if err := q.events.Register(workers, m.EventApplier()); err != nil {
		t.Fatal(err)
	}
	rc, err := river.NewClient(riverpgxv5.New(q.pool), &river.Config{
		Schema:               q.schema,
		Logger:               storetest.Logger(t),
		Queues:               map[string]river.QueueConfig{q.queue: {MaxWorkers: concurrency}, q.events.queue: {MaxWorkers: concurrency}},
		Workers:              workers,
		PeriodicJobs:         []*river.PeriodicJob{q.SweepJob(), q.events.SweepJob()},
		FetchCooldown:        time.Millisecond,
		FetchPollInterval:    2 * time.Millisecond,
		JobTimeout:           q.timeout,
		RescueStuckJobsAfter: q.RescueAfter(),
		// Shorter than a send, so a shutdown cancels it, and the Texter's grace carries it.
		SoftStopTimeout: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.WithoutCancel(t.Context())
	if err := rc.Start(ctx); err != nil {
		t.Fatal(err)
	}
	var once sync.Once
	stop := func() {
		once.Do(func() {
			stop, cancel := context.WithTimeout(ctx, 30*time.Second)
			defer cancel()
			if err := rc.Stop(stop); err != nil {
				t.Errorf("stopping River: %v", err)
			}
		})
	}
	t.Cleanup(stop)
	return stop
}

// One River client can work every kind's queues together.
func TestEveryKindRegistersTogether(t *testing.T) {
	t.Parallel()
	workers := river.NewWorkers()
	for _, q := range []*Queue{New(nil, Config{}), NewEmail(nil, Config{}), NewEmailEvents(nil, Config{}), NewText(nil, Config{}), NewTextEvents(nil, Config{})} {
		if err := q.Register(workers, testDeliverer{kind: q.kind.runKind()}); err != nil {
			t.Errorf("registering %s: %v", q.queue, err)
		}
	}
	if q := NewText(nil, Config{}); q.queue != "herald_text" || q.timeout != defaultEmailTimeout || (Config{}).TextRescueAfter() != (Config{}).EmailRescueAfter() {
		t.Errorf("a text queue is %q with timeout %v", q.queue, q.timeout)
	}
}
