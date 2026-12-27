package publisher

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/shutthegoatup/herald"
	"github.com/shutthegoatup/herald/internal/dbsqlc"
	"github.com/shutthegoatup/herald/internal/storetest"
	"github.com/shutthegoatup/herald/webhooks"
)

func messageExists(t testing.TB, c *Client, id MessageID) bool {
	t.Helper()
	var ok bool
	if err := storetest.Pool(t).QueryRow(t.Context(), "SELECT EXISTS (SELECT FROM "+c.Schema()+".message WHERE id = $1)", string(id)).Scan(&ok); err != nil {
		t.Fatal(err)
	}
	return ok
}

func endAll(t testing.TB, c *Client) {
	t.Helper()
	if _, err := storetest.Pool(t).Exec(t.Context(), "UPDATE "+c.Schema()+".delivery SET status = 'failed', failure = 'exhausted' WHERE status = 'queued'"); err != nil {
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
	if _, err := c.Record(ctx, prepared(t, c, deliveryOf(t, c, old[0]).RunID).Ticket, webhooks.Result{Outcome: webhooks.Delivered, Status: 200}); err != nil {
		t.Fatal(err)
	}
	endAll(t, c)
	stillQueued := publish(t, c, "t", "a", nil)
	clock.Advance(25 * time.Hour)
	young := publish(t, c, "t", "a", nil)
	endAll(t, c)
	if _, err := storetest.Pool(t).Exec(ctx, "UPDATE "+c.Schema()+".delivery SET status = 'queued', failure = NULL WHERE message_id = $1", string(stillQueued)); err != nil {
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
	if err := storetest.Pool(t).QueryRow(ctx, "SELECT (SELECT count(*) FROM "+c.Schema()+".delivery), (SELECT count(*) FROM "+c.Schema()+".attempt)").Scan(&deliveries, &attempts); err != nil || deliveries != 2 || attempts != 0 {
		t.Errorf("%d deliveries and %d attempts left, %v; want the two kept messages' deliveries", deliveries, attempts, err)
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
	tx, err := storetest.Pool(t).Begin(ctx)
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
	tx, err := storetest.Pool(t).Begin(ctx)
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
	if err := <-resent; !errors.Is(err, herald.ErrNotFound) || messageExists(t, c, id) {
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
	tx, err := storetest.Pool(t).Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	if got, err := c.With(tx).ReplayMissing(ctx, "t", late.ID, RecoverQuery{}); err != nil || got.Queued != 1 {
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

// A delivery requeued after Prune read its candidates, and committed before it locked them,
// keeps its message: Prune holds the delivery, so only its status says to keep it.
func TestPruneKeepsWhatWasQueuedSinceItLooked(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, clock := newDeliveryClient(t, Config{Retention: time.Hour})
	e, _ := createAt(t, c, "t", "https://example.com/a", AllEvents)
	id := publish(t, c, "t", "a", nil)
	endAll(t, c)
	clock.Advance(2 * time.Hour)
	tx, err := storetest.Pool(t).Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	q := c.db.On(tx)
	ids, err := c.queries.PruneCandidates(ctx, q, dbsqlc.PruneCandidatesParams{Retention: time.Hour, Max: 10, Now: c.db.Clock()})
	if err != nil || len(ids) != 1 {
		t.Fatalf("candidates = %v, %v", ids, err)
	}
	if err := c.Resend(ctx, "t", e.ID, id); err != nil {
		t.Fatal(err)
	}
	held, err := c.queries.LockMessages(ctx, q, ids)
	if err != nil {
		t.Fatal(err)
	}
	locked, err := c.queries.LockDeliveriesOfMessages(ctx, q, held)
	if err != nil || len(locked) != 1 {
		t.Fatalf("locked = %v, %v", locked, err)
	}
	if n, err := c.queries.DeleteMessages(ctx, q, dbsqlc.DeleteMessagesParams{Ids: held, Locked: locked}); err != nil || n != 0 {
		t.Errorf("deleted %d, %v; want the requeued message kept", n, err)
	}
}

// A Prune running beside another skips what that one holds, rather than waiting for it,
// and says there is no more rather than have its caller spin.
func TestPruneBesideAnother(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, clock := newDeliveryClient(t, Config{Retention: time.Hour})
	createAt(t, c, "t", "https://example.com/a", AllEvents)
	for range 2 {
		publish(t, c, "t", "a", nil)
	}
	endAll(t, c)
	clock.Advance(2 * time.Hour)
	tx, err := storetest.Pool(t).Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	if got, err := c.With(tx).Prune(ctx, 2); err != nil || got != (Pruned{Messages: 2, More: true}) {
		t.Fatalf("the first Prune = %+v, %v", got, err)
	}
	if got, err := c.Prune(ctx, 2); err != nil || got != (Pruned{}) {
		t.Errorf("the second Prune = %+v, %v; want nothing, and no more", got, err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
}

// Prune locks a message before its deliveries, and only the deliveries of messages it
// holds, so a Prune beside it holding a message can take that message's deliveries too.
func TestPruneLeavesTheDeliveriesOfMessagesItSkips(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, clock := newDeliveryClient(t, Config{Retention: time.Hour})
	createAt(t, c, "t", "https://example.com/a", AllEvents)
	theirs := publish(t, c, "t", "a", nil)
	publish(t, c, "t", "a", nil)
	endAll(t, c)
	clock.Advance(2 * time.Hour)
	other, err := storetest.Pool(t).Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Rollback(context.WithoutCancel(ctx))
	if held, err := c.queries.LockMessages(ctx, c.db.On(other), []string{string(theirs)}); err != nil || len(held) != 1 {
		t.Fatalf("the other's message: %v, %v", held, err)
	}
	tx, err := storetest.Pool(t).Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	if got, err := c.With(tx).Prune(ctx, 0); err != nil || got.Messages != 1 {
		t.Fatalf("Prune = %+v, %v; want all but the other's", got, err)
	}
	if locked, err := c.queries.LockDeliveriesOfMessages(ctx, c.db.On(other), []string{string(theirs)}); err != nil || len(locked) != 1 {
		t.Errorf("the other's deliveries: %v, %v; want them free of Prune", locked, err)
	}
}
