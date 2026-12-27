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
	"github.com/shutthegoatup/herald/internal/heraldtest"
	"github.com/shutthegoatup/herald/internal/storetest"
	"github.com/shutthegoatup/herald/sms"
)

func TestTextConformance(t *testing.T) { heraldtest.RunText(t, textHarness{}) }

type textHarness struct{}

type textQueue struct {
	*Queue
	events *Queue
}

func (q textQueue) Events() herald.Queue { return q.events }

func (textHarness) TextQueue(t testing.TB, pool *pgxpool.Pool) heraldtest.TextQueue {
	t.Helper()
	d, err := drover.New(pool, drover.Config{Schema: storetest.Schema(t, "herald_drover"), Logger: storetest.Logger(t)})
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	return textQueue{NewText(d, Config{Logger: storetest.Logger(t)}), NewTextEvents(d, Config{Logger: storetest.Logger(t)})}
}

func (q textQueue) Prepare(t testing.TB, m *sms.Texter) {
	t.Helper()
	if err := q.DeclareText(t.Context(), m, 100, time.Second); err != nil {
		t.Fatal(err)
	}
	if err := q.events.DeclareTextEvents(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func (q textQueue) Work(t testing.TB, m *sms.Texter, concurrency int) func() {
	t.Helper()
	w := drover.NewWorker(q.drover, drover.WorkerConfig{
		PollInterval:    2 * time.Millisecond,
		PollIntervalMax: 5 * time.Millisecond,
		Supervisor:      drover.SupervisorConfig{Interval: 5 * time.Millisecond},
		Logger:          storetest.Logger(t),
		// Shorter than a send, so a shutdown cancels it, and the Texter's grace carries it.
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

func TestATextQueueRefusesTheOtherKindsDeclare(t *testing.T) {
	t.Parallel()
	if err := NewText(nil, Config{}).DeclareEmail(t.Context(), nil, 0, 0); err == nil {
		t.Error("a text queue declared for a Mailer")
	}
	if err := NewEmail(nil, Config{}).DeclareText(t.Context(), nil, 0, 0); err == nil {
		t.Error("an email queue declared for a Texter")
	}
	if err := NewText(nil, Config{}).DeclareTextEvents(t.Context()); err == nil {
		t.Error("a Texter's send queue declared for its events")
	}
	if q, e := NewText(nil, Config{}), NewTextEvents(nil, Config{}); q.name != "herald_text" || e.name != "herald_text_events" {
		t.Errorf("text queues are named %q and %q", q.name, e.name)
	}
}
