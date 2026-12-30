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
	"github.com/shutthegoatup/herald/email"
	"github.com/shutthegoatup/herald/internal/heraldtest"
	"github.com/shutthegoatup/herald/internal/storetest"
)

func TestMailConformance(t *testing.T) { heraldtest.RunMail(t, mailHarness{}) }

type mailHarness struct{}

type mailQueue struct {
	*Queue
	events *Queue
	pool   *pgxpool.Pool
	schema string
}

func (q mailQueue) Events() herald.Queue { return q.events }

func (mailHarness) MailQueue(t testing.TB, pool *pgxpool.Pool) heraldtest.MailQueue {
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
	return mailQueue{
		Queue:  NewEmail(rc, Config{Logger: storetest.Logger(t), SweepInterval: 50 * time.Millisecond}),
		events: NewEmailEvents(rc, Config{Logger: storetest.Logger(t), SweepInterval: 50 * time.Millisecond}),
		pool:   pool, schema: schema,
	}
}

func (mailQueue) Prepare(testing.TB, *email.Mailer) {}

func (q mailQueue) Work(t testing.TB, m *email.Mailer, concurrency int) func() {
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
		// Shorter than a send, so a shutdown cancels it, and the Mailer's grace carries it.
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

// One River client can work a Client's attempts and a Mailer's sends together.
func TestAClientAndAMailerRegisterTogether(t *testing.T) {
	t.Parallel()
	workers := river.NewWorkers()
	if err := New(nil, Config{}).Register(workers, testDeliverer{kind: herald.RunWebhook}); err != nil {
		t.Fatal(err)
	}
	if err := NewEmail(nil, Config{}).Register(workers, testDeliverer{kind: herald.RunEmail}); err != nil {
		t.Errorf("registering a Mailer's workers beside a Client's: %v", err)
	}
	if err := NewEmailEvents(nil, Config{}).Register(workers, testDeliverer{kind: herald.RunEmailEvent}); err != nil {
		t.Errorf("registering a Mailer's events' workers beside its sends': %v", err)
	}
	if New(nil, Config{}).SweepJob() == nil || NewEmail(nil, Config{}).queue != "herald_email" {
		t.Error("the email queue isn't apart")
	}
}
