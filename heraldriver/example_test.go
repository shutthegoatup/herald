package heraldriver_test

import (
	"context"
	"log"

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
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, "postgres://localhost/app")
	if err != nil {
		log.Fatal(err)
	}
	// The application owns River, migrated with rivermigrate: herald borrows its client
	// and its workers.
	workers := river.NewWorkers()
	rc, err := river.NewClient(riverpgxv5.New(pool), &river.Config{
		Queues:  map[string]river.QueueConfig{river.QueueDefault: {MaxWorkers: 10}},
		Workers: workers,
	})
	if err != nil {
		log.Fatal(err)
	}
	queue := heraldriver.New(rc, heraldriver.Config{})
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
	if err := rc.Start(ctx); err != nil {
		log.Fatal(err)
	}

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
