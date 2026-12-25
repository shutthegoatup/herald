package herald

import (
	"context"
	"testing"
	"time"
)

func messageExists(t testing.TB, c *Client, id MessageID) bool {
	t.Helper()
	var ok bool
	if err := pool(t).QueryRow(t.Context(), "SELECT EXISTS (SELECT FROM "+c.Schema()+".message WHERE id = $1)", string(id)).Scan(&ok); err != nil {
		t.Fatal(err)
	}
	return ok
}

func endAll(t testing.TB, c *Client) {
	t.Helper()
	if _, err := pool(t).Exec(t.Context(), "UPDATE "+c.Schema()+".delivery SET status = 'failed', failure = 'exhausted' WHERE status = 'queued'"); err != nil {
		t.Fatal(err)
	}
}

func TestPrune(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, clock := newDeliveryClient(t, Config{Retention: 24 * time.Hour})
	createAt(t, c, "t", "https://example.com/a", AllEvents)
	var old []MessageID
	for range 3 {
		old = append(old, publish(t, c, "t", "a", nil))
	}
	endAll(t, c)
	stillQueued := publish(t, c, "t", "a", nil)
	clock.Advance(25 * time.Hour)
	young := publish(t, c, "t", "a", nil)
	endAll(t, c)
	if _, err := pool(t).Exec(ctx, "UPDATE "+c.Schema()+".delivery SET status = 'queued', failure = NULL WHERE message_id = $1", string(stillQueued)); err != nil {
		t.Fatal(err)
	}
	for _, want := range []Pruned{{Messages: 2, More: true}, {Messages: 1}, {}} {
		if got, err := c.Prune(ctx, 2); err != nil || got != want {
			t.Fatalf("Prune = %+v, %v; want %+v", got, err, want)
		}
	}
	for _, id := range old {
		if messageExists(t, c, id) {
			t.Errorf("%s kept", id)
		}
	}
	if !messageExists(t, c, stillQueued) || !messageExists(t, c, young) {
		t.Error("pruned one still queued, or one within retention")
	}
	var deliveries, attempts int
	if err := pool(t).QueryRow(ctx, "SELECT (SELECT count(*) FROM "+c.Schema()+".delivery), (SELECT count(*) FROM "+c.Schema()+".attempt)").Scan(&deliveries, &attempts); err != nil || deliveries != 2 {
		t.Errorf("%d deliveries left, %v; want the two kept messages'", deliveries, err)
	}

	never, _ := newDeliveryClient(t, Config{Retention: -1})
	createAt(t, never, "t", "https://example.com/a", AllEvents)
	kept := publish(t, never, "t", "a", nil)
	endAll(t, never)
	if got, err := never.Prune(ctx, 0); err != nil || got != (Pruned{}) || !messageExists(t, never, kept) {
		t.Errorf("a negative retention pruned: %+v, %v", got, err)
	}
}

// A message being sent again as Prune runs is kept, and its new run with it.
func TestPruneKeepsWhatIsBeingResent(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, clock := newDeliveryClient(t, Config{Retention: time.Hour})
	e, _ := createAt(t, c, "t", "https://example.com/a", AllEvents)
	id := publish(t, c, "t", "a", nil)
	endAll(t, c)
	clock.Advance(2 * time.Hour)
	tx, err := pool(t).Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	if err := c.With(tx).Resend(ctx, "t", e.ID, id); err != nil {
		t.Fatal(err)
	}
	if got, err := c.Prune(ctx, 0); err != nil || got.Messages != 0 {
		t.Fatalf("Prune during a resend = %+v, %v; want nothing pruned", got, err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if d := deliveryOf(t, c, id); d.Status != "queued" {
		t.Errorf("the resent delivery: %+v", d)
	}
}

// A resend that comes while Prune holds the message finds it gone.
func TestResendWaitsForAPrune(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, clock := newDeliveryClient(t, Config{Retention: time.Hour})
	e, _ := createAt(t, c, "t", "https://example.com/a", AllEvents)
	id := publish(t, c, "t", "a", nil)
	endAll(t, c)
	clock.Advance(2 * time.Hour)
	tx, err := pool(t).Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	if got, err := c.With(tx).Prune(ctx, 0); err != nil || got.Messages != 1 {
		t.Fatalf("Prune = %+v, %v", got, err)
	}
	resent := make(chan error, 1)
	go func() { resent <- c.Resend(context.WithoutCancel(ctx), "t", e.ID, id) }()
	awaitLockWait(t, c)
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-resent; err == nil || messageExists(t, c, id) {
		t.Errorf("Resend after a prune: %v", err)
	}
}

// A replay inserting a delivery of an old message as Prune runs keeps the message.
func TestPruneKeepsWhatIsBeingReplayed(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, clock := newDeliveryClient(t, Config{Retention: time.Hour})
	createAt(t, c, "t", "https://example.com/a", AllEvents)
	id := publish(t, c, "t", "a", nil)
	endAll(t, c)
	late, _ := createAt(t, c, "t", "https://example.com/b", AllEvents)
	clock.Advance(2 * time.Hour)
	tx, err := pool(t).Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	if got, err := c.With(tx).ReplayMissing(ctx, "t", late.ID, time.Time{}, "", 0); err != nil || got.Queued != 1 {
		t.Fatalf("ReplayMissing = %+v, %v", got, err)
	}
	if got, err := c.Prune(ctx, 0); err != nil || got.Messages != 0 {
		t.Fatalf("Prune during a replay = %+v, %v; want nothing pruned", got, err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if !messageExists(t, c, id) || len(deliveriesOf(t, c, id)) != 2 {
		t.Error("the replayed message, or its new delivery, went")
	}
}
