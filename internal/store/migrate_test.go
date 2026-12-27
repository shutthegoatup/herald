package store_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"
	"uuid"

	"github.com/shutthegoatup/herald"
	"github.com/shutthegoatup/herald/internal/heraldtest"
	"github.com/shutthegoatup/herald/internal/storetest"
	"github.com/shutthegoatup/herald/publisher"
)

// newClient returns a client on a fresh, migrated schema that the test drops when it ends: the
// migrations are tested through a channel that uses the tables they make.
func newClient(t *testing.T) *publisher.Client {
	t.Helper()
	p := storetest.Pool(t)
	c, err := publisher.New(p, publisher.Config{
		Schema: fmt.Sprintf("herald_test_%x", rand.Uint64()), Sealer: heraldtest.Sealer{}, Queue: &storetest.Queue{},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := p.Exec(context.Background(), "DROP SCHEMA IF EXISTS "+c.Schema()+" CASCADE"); err != nil {
			t.Errorf("dropping schema: %v", err)
		}
	})
	if err := c.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	return c
}

func createEndpoint(t *testing.T, c *publisher.Client) {
	t.Helper()
	in := publisher.EndpointInput{URL: "https://example.com/hook", EventTypes: []publisher.EventType{publisher.AllEvents}}
	if _, _, err := c.CreateEndpoint(t.Context(), "t", in); err != nil {
		t.Fatal(err)
	}
}

func TestMigrate(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c := newClient(t)
	if err := c.Migrate(ctx); err != nil {
		t.Fatalf("a second Migrate: %v", err)
	}
	if _, err := storetest.Pool(t).Exec(ctx, "INSERT INTO "+c.Schema()+".migration (version) VALUES (999)"); err != nil {
		t.Fatal(err)
	}
	if err := c.Migrate(ctx); !errors.Is(err, herald.ErrSchemaVersion) {
		t.Fatalf("Migrate on a newer schema: err = %v, want ErrSchemaVersion", err)
	}
}

func TestMigrationsAppliedByHand(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	p := storetest.Pool(t)
	c := newClient(t)
	if _, err := p.Exec(ctx, "DROP SCHEMA "+c.Schema()+" CASCADE"); err != nil {
		t.Fatal(err)
	}
	steps, err := c.Migrations()
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range steps {
		if _, err := p.Exec(ctx, m.SQL); err != nil {
			t.Fatalf("migration %d: %v", m.Version, err)
		}
	}
	if err := c.Migrate(ctx); err != nil {
		t.Fatalf("Migrate after applying by hand: %v", err)
	}
	createEndpoint(t, c)
}

func TestMigrateRace(t *testing.T) {
	t.Parallel()
	p := storetest.Pool(t)
	c := newClient(t)
	if _, err := p.Exec(t.Context(), "DROP SCHEMA "+c.Schema()+" CASCADE"); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			if err := c.Migrate(context.WithoutCancel(t.Context())); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	createEndpoint(t, c)
}

// Each migration applies to a schema with rows in it, not only to an empty one.
func TestMigrationsUpgradeAFilledSchema(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	p := storetest.Pool(t)
	c := newClient(t)
	if _, err := p.Exec(ctx, "DROP SCHEMA "+c.Schema()+" CASCADE"); err != nil {
		t.Fatal(err)
	}
	steps, err := c.Migrations()
	if err != nil {
		t.Fatal(err)
	}
	s := c.Schema()
	// What each version's tables held before the next migration.
	fill := map[int]string{
		1: `INSERT INTO ` + s + `.endpoint (id, tenant, url, description, event_types, state, state_changed_at, created_at, updated_at)
			VALUES ('019b0000-0000-7000-8000-000000000001', 't', 'https://example.com/a', '', '{*}', 'enabled', now(), now(), now())`,
		2: `INSERT INTO ` + s + `.message (id, tenant, event_type, body, created_at) VALUES ('msg_1', 't', 'a', '{}', now());
			INSERT INTO ` + s + `.delivery (id, message_id, endpoint_id, status, failure, attempts, next_attempt_at, created_at, updated_at)
			VALUES ('019b0000-0000-7000-8000-000000000002', 'msg_1', '019b0000-0000-7000-8000-000000000001', 'failed', 'exhausted', 3, now(), now(), now())`,
		8: `INSERT INTO ` + s + `.email_suppression (address, reason, detail, created_at) VALUES ('ada@example.org', 'hard_bounce', 'gone', now())`,
	}
	for _, m := range steps {
		if _, err := p.Exec(ctx, m.SQL); err != nil {
			t.Fatalf("migration %d over filled tables: %v", m.Version, err)
		}
		if sql, ok := fill[m.Version]; ok {
			if _, err := p.Exec(ctx, sql); err != nil {
				t.Fatalf("filling version %d: %v", m.Version, err)
			}
		}
	}
	var run string
	if err := p.QueryRow(ctx, "SELECT run_id::text FROM "+s+".delivery").Scan(&run); err != nil || run != "019b0000-0000-7000-8000-000000000002" {
		t.Errorf("a delivery from before has run %q, %v; want its own id", run, err)
	}
	if err := c.Resend(ctx, "t", publisher.EndpointID(uuid.MustParse("019b0000-0000-7000-8000-000000000001")), "msg_1"); err != nil {
		t.Errorf("Resend of a delivery from before: %v", err)
	}
	var reasons []string
	if err := p.QueryRow(ctx, "SELECT array_agg(reason::text ORDER BY reason) FROM "+s+".email_suppression WHERE address = 'ada@example.org'").Scan(&reasons); err != nil {
		t.Fatal(err)
	}
	if want := []string{"hard_bounce"}; !slices.Equal(reasons, want) {
		t.Errorf("a suppression from before: %q, want %q", reasons, want)
	}
	if _, err := p.Exec(ctx, "INSERT INTO "+s+".email_suppression (address, reason, detail, created_at) VALUES ('ada@example.org', 'complaint', '', now())"); err != nil {
		t.Errorf("a second reason for an address suppressed before: %v", err)
	}
}
