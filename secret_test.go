package herald

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"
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
	if got := live(t, c, e.ID); !slices.Equal(got, []string{second, first}) {
		t.Errorf("during the overlap: %v, want the new then the old", got)
	}
	clock.Advance(time.Hour - time.Nanosecond)
	if got := live(t, c, e.ID); len(got) != 2 {
		t.Errorf("just before the overlap ends: %d secrets, want 2", len(got))
	}
	clock.Advance(time.Nanosecond)
	if got := live(t, c, e.ID); !slices.Equal(got, []string{second}) {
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
	if got := live(t, c, e.ID); !slices.Equal(got, want[:maxLiveSecrets]) {
		t.Errorf("live = %v, want the newest three %v", got, want[:maxLiveSecrets])
	}
	var stored int
	if err := pool(t).QueryRow(ctx, "SELECT count(*) FROM "+c.Schema()+".endpoint_secret").Scan(&stored); err != nil || stored != maxLiveSecrets {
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
	if err := pool(t).QueryRow(t.Context(), "SELECT count(*) FROM "+c.Schema()+".endpoint_secret WHERE expires_at IS NULL").Scan(&current); err != nil || current != 1 {
		t.Errorf("%d current secrets, %v; want 1", current, err)
	}
}
