package herald_test

import (
	"context"
	"log"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shutthegoatup/drover"

	"github.com/shutthegoatup/herald"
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
	// The application owns drover: herald borrows its client and its workers.
	queue, err := drover.New(pool, drover.Config{})
	if err != nil {
		log.Fatal(err)
	}
	if err := queue.Migrate(ctx); err != nil {
		log.Fatal(err)
	}
	c, err := herald.New(pool, herald.Config{Sealer: keyRing{}, Drover: queue})
	if err != nil {
		log.Fatal(err)
	}
	if err := c.Migrate(ctx); err != nil {
		log.Fatal(err)
	}
	worker := drover.NewWorker(queue, drover.WorkerConfig{})
	c.Register(worker)
	go func() { log.Fatal(worker.Run(ctx)) }()

	endpoint, secret, err := c.CreateEndpoint(ctx, "acme", herald.EndpointInput{
		URL:        "https://example.com/webhooks",
		EventTypes: []herald.EventType{"invoice.paid"},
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
	}); err != nil {
		log.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		log.Fatal(err)
	}
}
