package heralddrover_test

import (
	"context"
	"errors"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shutthegoatup/drover"
	"github.com/shutthegoatup/drover/drovermigrate"
	"github.com/shutthegoatup/drover/droverpg"

	"github.com/shutthegoatup/herald/heralddrover"
	"github.com/shutthegoatup/herald/publisher"
)

// An application seals secrets with its own key ring.
type keyRing struct{}

func (keyRing) Seal(context.Context, publisher.SecretOwner, string) (string, error) { return "", nil }
func (keyRing) Open(context.Context, publisher.SecretOwner, string) (string, error) { return "", nil }

func Example() {
	// Workers stop on SIGINT or SIGTERM, letting running attempts finish for drover's
	// ShutdownTimeout; herald records each.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	pool, err := pgxpool.New(ctx, "postgres://localhost/app")
	if err != nil {
		log.Fatal(err)
	}
	// The application owns drover: herald borrows its client and its workers.
	d, err := droverpg.New(pool, droverpg.Config{})
	if err != nil {
		log.Fatal(err)
	}
	dm, err := drovermigrate.New(pool, drovermigrate.Config{})
	if err != nil {
		log.Fatal(err)
	}
	if err := dm.Migrate(ctx); err != nil {
		log.Fatal(err)
	}
	queue := heralddrover.New(d, heralddrover.Config{})
	c, err := publisher.New(pool, publisher.Config{Sealer: keyRing{}, Queue: queue})
	if err != nil {
		log.Fatal(err)
	}
	if err := c.Migrate(ctx); err != nil {
		log.Fatal(err)
	}
	if err := queue.Declare(ctx, c, heralddrover.DeclareOptions{}); err != nil {
		log.Fatal(err)
	}
	worker := drover.NewWorker(d, drover.WorkerConfig{})
	queue.Register(worker, c)
	done := make(chan error, 1)
	go func() { done <- worker.Run(ctx) }()
	defer func() {
		if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
			log.Fatal(err)
		}
	}()

	endpoint, secret, err := c.CreateEndpoint(ctx, "acme", publisher.EndpointInput{
		URL:        "https://example.com/webhooks",
		EventTypes: []publisher.EventType{"invoice.paid"},
	})
	if err != nil {
		log.Fatal(err)
	}
	// Show the secret once: the receiver verifies signatures with it.
	log.Println(endpoint.ID, secret)

	// Publish in the transaction that makes the change, so the webhook goes out if, and
	// only if, the change commits.
	tx, err := pool.Begin(ctx)
	if err != nil {
		log.Fatal(err)
	}
	defer tx.Rollback(ctx) // a no-op once committed
	// ... the application's own writes ...
	if _, err := c.With(tx).Publish(ctx, "acme", "invoice.paid", func() (any, error) {
		return map[string]string{"invoice": "in_1"}, nil
	}, publisher.PublishOptions{}); err != nil {
		log.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		log.Fatal(err)
	}
}
