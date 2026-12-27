package publisher

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/shutthegoatup/herald/internal/storetest"
)

func TestRotateSecret(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, clock := newClient(t, Config{RotationOverlap: time.Hour})
	e, first := create(t, c, "t")

	clock.Advance(time.Minute)
	second, err := c.RotateSecret(ctx, "t", e.ID)
	if err != nil {
		t.Fatal(err)
	}
	if second == first {
		t.Fatal("rotation kept the secret")
	}
	if got := live(t, c, e); !slices.Equal(got, []string{second, first}) {
		t.Errorf("during the overlap: %v, want the new then the old", got)
	}
	// timestamptz keeps microseconds, so that is the step either side of the boundary.
	clock.Advance(time.Hour - time.Microsecond)
	if got := live(t, c, e); len(got) != 2 {
		t.Errorf("just before the overlap ends: %d secrets, want 2", len(got))
	}
	clock.Advance(time.Microsecond)
	if got := live(t, c, e); !slices.Equal(got, []string{second}) {
		t.Errorf("once the overlap ends: %v, want only the new", got)
	}
}

func TestRotateSecretKeepsAtMostThree(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, clock := newClient(t, Config{})
	e, first := create(t, c, "t")
	want := []string{first}
	for range 4 {
		clock.Advance(time.Second)
		s, err := c.RotateSecret(ctx, "t", e.ID)
		if err != nil {
			t.Fatal(err)
		}
		want = append([]string{s}, want...)
	}
	if got := live(t, c, e); !slices.Equal(got, want[:maxLiveSecrets]) {
		t.Errorf("live = %v, want the newest three %v", got, want[:maxLiveSecrets])
	}
	var stored int
	if err := storetest.Pool(t).QueryRow(ctx, "SELECT count(*) FROM "+c.Schema()+".endpoint_secret").Scan(&stored); err != nil || stored != maxLiveSecrets {
		t.Errorf("%d secrets stored, %v; want the rest deleted", stored, err)
	}
}

func TestRotateSecretRace(t *testing.T) {
	t.Parallel()
	c, _ := newClient(t, Config{})
	e, _ := create(t, c, "t")
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			if _, err := c.RotateSecret(context.WithoutCancel(t.Context()), "t", e.ID); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	var current int
	if err := storetest.Pool(t).QueryRow(t.Context(), "SELECT count(*) FROM "+c.Schema()+".endpoint_secret WHERE expires_at IS NULL").Scan(&current); err != nil || current != 1 {
		t.Errorf("%d current secrets, %v; want 1", current, err)
	}
}

func TestRotateSecretKeepsTheCurrentWhenTheClockStepsBack(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, clock := newClient(t, Config{})
	e, _ := create(t, c, "t")
	clock.Advance(10 * time.Minute)
	for range 2 {
		if _, err := c.RotateSecret(ctx, "t", e.ID); err != nil {
			t.Fatal(err)
		}
	}
	clock.Advance(-15 * time.Minute)
	current, err := c.RotateSecret(ctx, "t", e.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got := live(t, c, e); len(got) != maxLiveSecrets || got[0] != current {
		t.Errorf("live = %v, want %d with the one just made first", got, maxLiveSecrets)
	}
}

func TestRotateSecretOnTheDatabaseClock(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c := newDBClockClient(t, Config{})
	e, first := create(t, c, "t")
	if !e.StateChangedAt.Equal(e.CreatedAt) || e.CreatedAt.IsZero() {
		t.Errorf("times = %+v", e)
	}
	second, err := c.RotateSecret(ctx, "t", e.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got := live(t, c, e); !slices.Equal(got, []string{second, first}) {
		t.Errorf("live = %v, want the new then the old", got)
	}
	want := []string{second, first}
	for range 3 {
		s, err := c.RotateSecret(ctx, "t", e.ID)
		if err != nil {
			t.Fatal(err)
		}
		want = append([]string{s}, want...)
	}
	if got := live(t, c, e); !slices.Equal(got, want[:maxLiveSecrets]) {
		t.Errorf("live = %v, want the newest three", got)
	}
	disabled, err := c.DisableEndpoint(ctx, "t", e.ID)
	if err != nil || disabled.State != EndpointDisabled || !disabled.StateChangedAt.After(e.StateChangedAt) {
		t.Errorf("disabled = %+v, %v", disabled, err)
	}
}

func TestSecretsOpenOnlyForTheirEndpoint(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newClient(t, Config{})
	victim, _ := create(t, c, "victim")
	attacker, _ := create(t, c, "attacker")
	if _, err := storetest.Pool(t).Exec(ctx, "DELETE FROM "+c.Schema()+".endpoint_secret WHERE endpoint_id = $1", uuid.UUID(attacker.ID)); err != nil {
		t.Fatal(err)
	}
	if _, err := storetest.Pool(t).Exec(ctx, "UPDATE "+c.Schema()+".endpoint_secret SET endpoint_id = $1 WHERE endpoint_id = $2",
		uuid.UUID(attacker.ID), uuid.UUID(victim.ID)); err != nil {
		t.Fatal(err)
	}
	if _, err := c.liveSecrets(ctx, c.db.Conn(), SecretOwner{Tenant: attacker.Tenant, Endpoint: attacker.ID}); !errors.Is(err, errSealedElsewhere) {
		t.Errorf("a moved secret: err = %v, want it refused", err)
	}
}

func TestOpenFailure(t *testing.T) {
	t.Parallel()
	broken := errors.New("key ring unavailable")
	c, _ := newClient(t, Config{Sealer: testSealer{failOpen: broken}})
	e, _ := create(t, c, "t")
	if _, err := c.liveSecrets(t.Context(), c.db.Conn(), SecretOwner{Tenant: e.Tenant, Endpoint: e.ID}); !errors.Is(err, broken) {
		t.Errorf("err = %v, want the sealer's", err)
	}
}
