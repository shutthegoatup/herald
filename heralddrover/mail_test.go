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
)

func TestMailConformance(t *testing.T) { heraldtest.RunMail(t, mailHarness{}) }

type mailHarness struct{}

type mailQueue struct{ *Queue }

func (mailHarness) MailQueue(t testing.TB, pool *pgxpool.Pool) heraldtest.MailQueue {
	t.Helper()
	d, err := drover.New(pool, drover.Config{Schema: heraldtest.Schema(t, "herald_drover"), Logger: heraldtest.Quiet})
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	return mailQueue{New(d, Config{Queue: "herald_email", Logger: heraldtest.Quiet})}
}

func (q mailQueue) Prepare(t testing.TB, m *herald.Mailer) {
	t.Helper()
	if err := q.DeclareEmail(t.Context(), m, 100, time.Second); err != nil {
		t.Fatal(err)
	}
}

func (q mailQueue) Work(t testing.TB, m *herald.Mailer, concurrency int) func() {
	t.Helper()
	w := drover.NewWorker(q.drover, drover.WorkerConfig{
		PollInterval:    2 * time.Millisecond,
		PollIntervalMax: 5 * time.Millisecond,
		Supervisor:      drover.SupervisorConfig{Interval: 5 * time.Millisecond},
		Logger:          heraldtest.Quiet,
	})
	q.Register(w, m, drover.Concurrency(concurrency))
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
