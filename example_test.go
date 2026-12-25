package herald_test

import (
	"context"
	"log"

	"github.com/jackc/pgx/v5/pgxpool"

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
	c, err := herald.New(pool, herald.Config{Sealer: keyRing{}})
	if err != nil {
		log.Fatal(err)
	}
	if err := c.Migrate(ctx); err != nil {
		log.Fatal(err)
	}

	// Create the endpoint in the transaction that records who asked for it.
	tx, err := pool.Begin(ctx)
	if err != nil {
		log.Fatal(err)
	}
	defer tx.Rollback(ctx) // a no-op once committed
	endpoint, secret, err := c.With(tx).CreateEndpoint(ctx, "acme", herald.EndpointInput{
		URL:        "https://example.com/webhooks",
		EventTypes: []herald.EventType{"invoice.paid"},
	})
	if err != nil {
		log.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		log.Fatal(err)
	}
	// Show the secret once: the receiver verifies signatures with it.
	log.Println(endpoint.ID, secret)
}
