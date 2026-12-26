package heraldriver_test

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"

	"github.com/shutthegoatup/herald"
	"github.com/shutthegoatup/herald/heraldriver"
)

// An application seals secrets with its own key ring.
type keyRing struct{}

func (keyRing) Seal(context.Context, herald.SecretOwner, string) (string, error) { return "", nil }
func (keyRing) Open(context.Context, herald.SecretOwner, string) (string, error) { return "", nil }

func Example() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	pool, err := pgxpool.New(ctx, "postgres://localhost/app")
	if err != nil {
		log.Fatal(err)
	}
	// The application owns River, migrated with rivermigrate: herald borrows its client
	// and its workers.
	workers := river.NewWorkers()
	cfg := heraldriver.Config{}
	rc, err := river.NewClient(riverpgxv5.New(pool), &river.Config{
		Queues:  map[string]river.QueueConfig{"herald": {MaxWorkers: 10}},
		Workers: workers,
		// Without it, a worker that dies mid-attempt leaves its delivery for an hour.
		RescueStuckJobsAfter: cfg.RescueAfter(),
	})
	if err != nil {
		log.Fatal(err)
	}
	queue := heraldriver.New(rc, cfg)
	c, err := herald.New(pool, herald.Config{Sealer: keyRing{}, Queue: queue})
	if err != nil {
		log.Fatal(err)
	}
	if err := c.Migrate(ctx); err != nil {
		log.Fatal(err)
	}
	if err := queue.Register(workers, c); err != nil {
		log.Fatal(err)
	}
	rc.PeriodicJobs().Add(queue.SweepJob())
	// River stops at once, cancelling running jobs, when Start's context ends: start it on
	// one that doesn't, and Stop it on SIGINT or SIGTERM, letting running attempts finish.
	if err := rc.Start(context.WithoutCancel(ctx)); err != nil {
		log.Fatal(err)
	}
	defer func() {
		<-ctx.Done()
		stopCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := rc.Stop(stopCtx); err != nil {
			log.Fatal(err)
		}
	}()

	// Publish in the transaction that makes the change.
	tx, err := pool.Begin(ctx)
	if err != nil {
		log.Fatal(err)
	}
	defer tx.Rollback(ctx) // a no-op once committed
	if _, err := c.With(tx).Publish(ctx, "acme", "invoice.paid", func() (any, error) {
		return map[string]string{"invoice": "in_1"}, nil
	}); err != nil {
		log.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		log.Fatal(err)
	}
}
