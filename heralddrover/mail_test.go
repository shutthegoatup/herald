package heralddrover

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shutthegoatup/drover"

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
}

func (q mailQueue) Events() herald.Queue { return q.events }

func (mailHarness) MailQueue(t testing.TB, pool *pgxpool.Pool) heraldtest.MailQueue {
	t.Helper()
	d, err := drover.New(pool, drover.Config{Schema: storetest.Schema(t, "herald_drover"), Logger: storetest.Logger(t)})
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	return mailQueue{NewEmail(d, Config{Logger: storetest.Logger(t)}), NewEmailEvents(d, Config{Logger: storetest.Logger(t)})}
}

func (q mailQueue) Prepare(t testing.TB, m *email.Mailer) {
	t.Helper()
	if err := q.DeclareEmail(t.Context(), m, 100, time.Second); err != nil {
		t.Fatal(err)
	}
	if err := q.events.DeclareEmailEvents(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func (q mailQueue) Work(t testing.TB, m *email.Mailer, concurrency int) func() {
	t.Helper()
	w := drover.NewWorker(q.drover, drover.WorkerConfig{
		PollInterval:    2 * time.Millisecond,
		PollIntervalMax: 5 * time.Millisecond,
		Supervisor:      drover.SupervisorConfig{Interval: 5 * time.Millisecond},
		Logger:          storetest.Logger(t),
		// Shorter than a send, so a shutdown cancels it, and the Mailer's grace carries it.
		ShutdownTimeout: 50 * time.Millisecond,
	})
	q.Register(w, m, drover.Concurrency(concurrency))
	q.events.Register(w, m.EventApplier(), drover.Concurrency(concurrency))
	ctx, cancel := context.WithCancel(context.WithoutCancel(t.Context()))
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	var once sync.Once
	stop := func() {
		once.Do(func() {
			cancel()
			if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
				t.Errorf("worker: %v", err)
			}
		})
	}
	t.Cleanup(stop)
	return stop
}

func TestAQueueRefusesTheOtherKindsDeclare(t *testing.T) {
	t.Parallel()
	if err := NewEmail(nil, Config{}).Declare(t.Context(), nil); err == nil {
		t.Error("an email queue declared for a Client")
	}
	if err := New(nil, Config{}).DeclareEmail(t.Context(), nil, 0, 0); err == nil {
		t.Error("a Client's queue declared for a Mailer")
	}
	if q := NewEmail(nil, Config{}); q.name != "herald_email" {
		t.Errorf("an email queue is named %q, want herald_email", q.name)
	}
	if err := NewEmail(nil, Config{}).DeclareEmailEvents(t.Context()); err == nil {
		t.Error("a Mailer's send queue declared for its events")
	}
	if q := NewEmailEvents(nil, Config{}); q.name != "herald_email_events" {
		t.Errorf("an events queue is named %q, want herald_email_events", q.name)
	}
}
