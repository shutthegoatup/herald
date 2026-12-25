package herald

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shutthegoatup/drover"
)

func TestMigrate(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newClient(t, Config{})
	if err := c.Migrate(ctx); err != nil {
		t.Fatalf("a second Migrate: %v", err)
	}
	if _, err := pool(t).Exec(ctx, "INSERT INTO "+c.Schema()+".migration (version) VALUES (999)"); err != nil {
		t.Fatal(err)
	}
	if err := c.Migrate(ctx); !errors.Is(err, ErrSchemaVersion) {
		t.Fatalf("Migrate on a newer schema: err = %v, want ErrSchemaVersion", err)
	}
}

func TestMigrationsAppliedByHand(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	p := pool(t)
	c, _ := newClient(t, Config{})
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
	create(t, c, "t")
}

func TestMigrateRace(t *testing.T) {
	t.Parallel()
	p := pool(t)
	c, _ := newClient(t, Config{})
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
	create(t, c, "t")
}

func TestNewRejectsConfig(t *testing.T) {
	t.Parallel()
	p := &pgxpool.Pool{}
	d, err := drover.New(p, drover.Config{})
	if err != nil {
		t.Fatal(err)
	}
	for _, schema := range []string{`herald"; DROP TABLE x; --`, "Herald", "1herald", "a-b"} {
		if _, err := New(p, Config{Schema: schema, Sealer: testSealer{}, Drover: d}); err == nil {
			t.Errorf("schema %q was accepted", schema)
		}
	}
	if _, err := New(p, Config{Drover: d}); err == nil {
		t.Error("a Config without a Sealer was accepted")
	}
	if _, err := New(p, Config{Sealer: testSealer{}}); err == nil {
		t.Error("a Config without Drover was accepted")
	}
	if _, err := New(p, Config{Sealer: testSealer{}, Drover: d, RotationOverlap: -1}); err == nil {
		t.Error("a negative RotationOverlap was accepted")
	}
	if _, err := New(nil, Config{Sealer: testSealer{}, Drover: d}); err == nil {
		t.Error("a nil DB was accepted")
	}
}
