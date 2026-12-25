package herald

import (
	"context"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/shutthegoatup/herald/webhooks"
)

// attempt runs the run's attempt, as a queue would, failing the test on herald's own error.
func attemptRun(t testing.TB, c *Client, run uuid.UUID) Next {
	t.Helper()
	next, err := c.Attempt(t.Context(), RunID(run))
	if err != nil {
		t.Fatal(err)
	}
	return next
}

// status answers with whatever the test sets.
func status(t testing.TB) (*receiver, *atomic.Int32) {
	var s atomic.Int32
	s.Store(http.StatusInternalServerError)
	return newReceiver(t, func(int) (int, string) { return int(s.Load()), "" }), &s
}

func TestResendStartsANewRun(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newDeliveryClient(t, Config{Retry: &webhooks.Retry{Schedule: []time.Duration{time.Minute}}, DisableAfter: -1})
	r, answer := status(t)
	createAt(t, c, "t", r.URL, AllEvents)
	id := publish(t, c, "t", "a", nil)
	first := deliveryOf(t, c, id)
	if next := attemptRun(t, c, first.RunID); next.Kind != Retry {
		t.Fatalf("first attempt: %+v", next)
	}
	if err := c.Resend(ctx, "t", DeliveryID(first.ID)); !errors.Is(err, ErrDeliveryQueued) {
		t.Errorf("Resend of a queued delivery: %v, want ErrDeliveryQueued", err)
	}
	c.now = func() time.Time { return first.NextAttemptAt.Add(time.Minute) }
	if next := attemptRun(t, c, first.RunID); next.Kind != Done || next.Err == nil {
		t.Fatalf("second attempt: %+v, want failed for good", next)
	}

	answer.Store(http.StatusServiceUnavailable)
	if err := c.Resend(ctx, "t", DeliveryID(first.ID)); err != nil {
		t.Fatal(err)
	}
	again := deliveryOf(t, c, id)
	if again.Status != "queued" || again.Failure != nil || again.RunID == first.RunID || again.Attempts != 2 {
		t.Fatalf("after Resend: %+v", again)
	}
	queued := c.queue.(*fakeQueue).queued()
	if got := queued[len(queued)-1]; got != RunID(again.RunID) {
		t.Errorf("queued %v, want the new run %v", got, again.RunID)
	}
	// The old run, left over, acts on nothing.
	if next := attemptRun(t, c, first.RunID); next.Kind != Done || next.Err != nil {
		t.Errorf("the old run: %+v, want done", next)
	}
	if err := c.Abandon(ctx, RunID(first.RunID)); err != nil {
		t.Fatal(err)
	}
	if d := deliveryOf(t, c, id); d.Status != "queued" || r.count() != 2 {
		t.Fatalf("the old run touched the delivery: %+v, %d requests", d, r.count())
	}
	// The new run starts the schedule afresh, its attempts numbered on.
	next := attemptRun(t, c, again.RunID)
	if next.Kind != Retry || next.After != time.Minute {
		t.Errorf("the new run's attempt: %+v, want a retry in a minute", next)
	}
	var n int
	if err := pool(t).QueryRow(ctx, "SELECT max(n) FROM "+c.Schema()+".attempt").Scan(&n); err != nil || n != 3 {
		t.Errorf("attempt numbers reach %d, %v; want 3", n, err)
	}

	answer.Store(http.StatusOK)
	c.now = func() time.Time { return first.NextAttemptAt.Add(time.Hour) }
	if next := attemptRun(t, c, again.RunID); next.Kind != Done || next.Err != nil {
		t.Fatalf("delivered: %+v", next)
	}
	// A delivered one can be sent again too.
	if err := c.Resend(ctx, "t", DeliveryID(first.ID)); err != nil {
		t.Errorf("Resend of a delivered one: %v", err)
	}
}

func TestResendRefuses(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newDeliveryClient(t, Config{})
	e, _ := createAt(t, c, "t", "https://example.com/a", AllEvents)
	d := deliveryOf(t, c, publish(t, c, "t", "a", nil))
	if _, err := pool(t).Exec(ctx, "UPDATE "+c.Schema()+".delivery SET status = 'failed', failure = 'exhausted'"); err != nil {
		t.Fatal(err)
	}
	if err := c.Resend(ctx, "someone else", DeliveryID(d.ID)); !errors.Is(err, ErrNotFound) {
		t.Errorf("another tenant's: %v", err)
	}
	if err := c.Resend(ctx, "t", DeliveryID(uuid.NewV7())); !errors.Is(err, ErrNotFound) {
		t.Errorf("an unknown one: %v", err)
	}
	if _, err := c.DisableEndpoint(ctx, "t", e.ID); err != nil {
		t.Fatal(err)
	}
	if err := c.Resend(ctx, "t", DeliveryID(d.ID)); !errors.Is(err, ErrEndpointNotEnabled) {
		t.Errorf("to a disabled endpoint: %v", err)
	}
}

func TestSendTestIgnoresStateAndCountsNothing(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newDeliveryClient(t, Config{})
	r, answer := status(t)
	e, _ := createAt(t, c, "t", r.URL, "other")
	disabled, err := c.DisableEndpoint(ctx, "t", e.ID)
	if err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		status  int32
		failure string
	}{{http.StatusInternalServerError, "exhausted"}, {http.StatusGone, "gone"}, {http.StatusOK, ""}} {
		answer.Store(tt.status)
		id, err := c.SendTest(ctx, "t", e.ID, "invoice.paid", map[string]bool{"test": true})
		if err != nil {
			t.Fatal(err)
		}
		attemptRun(t, c, deliveryOf(t, c, id).RunID)
		d := deliveryOf(t, c, id)
		if failure := ""; d.Failure != nil {
			failure = *d.Failure
			if failure != tt.failure || d.Attempts != 1 {
				t.Errorf("answered %d: %+v", tt.status, d)
			}
		} else if tt.failure != "" || d.Status != "delivered" {
			t.Errorf("answered %d: %+v", tt.status, d)
		}
	}
	got, _ := c.GetEndpoint(ctx, "t", e.ID)
	if got.State != EndpointDisabled || !got.FailingSince.IsZero() || !got.StateChangedAt.Equal(disabled.StateChangedAt) {
		t.Errorf("a test changed the endpoint: %+v", got)
	}
	if _, err := c.EnableEndpoint(ctx, "t", e.ID); err != nil {
		t.Fatal(err)
	}
	if got, err := c.RecoverFailed(ctx, "t", e.ID, time.Time{}, 0); err != nil || got.Queued != 0 {
		t.Errorf("RecoverFailed queued tests: %+v, %v", got, err)
	}
	if got, err := c.ReplayMissing(ctx, "t", e.ID, time.Time{}, 0); err != nil || got.Queued != 0 {
		t.Errorf("ReplayMissing queued tests: %+v, %v", got, err)
	}
	if _, err := c.SendTest(ctx, "someone else", e.ID, "a", nil); !errors.Is(err, ErrNotFound) {
		t.Errorf("another tenant's endpoint: %v", err)
	}
}

func TestRecoverFailedInBatches(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, clock := newDeliveryClient(t, Config{})
	e, _ := createAt(t, c, "t", "https://example.com/a", AllEvents)
	old := publish(t, c, "t", "a", nil)
	clock.Advance(time.Hour)
	since := clock.Now()
	var recent []MessageID
	for range 3 {
		recent = append(recent, publish(t, c, "t", "a", nil))
	}
	delivered := publish(t, c, "t", "a", nil)
	if _, err := pool(t).Exec(ctx, "UPDATE "+c.Schema()+".delivery SET status = 'failed', failure = 'exhausted' WHERE message_id <> $1", string(delivered)); err != nil {
		t.Fatal(err)
	}
	if _, err := pool(t).Exec(ctx, "UPDATE "+c.Schema()+".delivery SET status = 'delivered', delivered_at = now() WHERE message_id = $1", string(delivered)); err != nil {
		t.Fatal(err)
	}
	for _, want := range []Recovered{{Queued: 2, More: true}, {Queued: 1}, {}} {
		if got, err := c.RecoverFailed(ctx, "t", e.ID, since, 2); err != nil || got != want {
			t.Fatalf("RecoverFailed = %+v, %v; want %+v", got, err, want)
		}
	}
	for _, id := range recent {
		if d := deliveryOf(t, c, id); d.Status != "queued" {
			t.Errorf("%s: %+v, want queued again", id, d)
		}
	}
	if d := deliveryOf(t, c, old); d.Status != "failed" {
		t.Errorf("one from before since: %+v", d)
	}
	if _, err := c.RecoverFailed(ctx, "someone else", e.ID, since, 0); !errors.Is(err, ErrNotFound) {
		t.Errorf("another tenant's endpoint: %v", err)
	}
	if _, err := c.RecoverFailed(ctx, "t", e.ID, since, maxListLimit+1); !errors.Is(err, ErrInvalidLimit) {
		t.Errorf("too big a batch: %v", err)
	}
	if _, err := c.DisableEndpoint(ctx, "t", e.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := c.RecoverFailed(ctx, "t", e.ID, time.Time{}, 0); !errors.Is(err, ErrEndpointNotEnabled) {
		t.Errorf("a disabled endpoint: %v", err)
	}
}

func TestReplayMissingSendsWhatWasNeverSent(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newDeliveryClient(t, Config{})
	e, _ := createAt(t, c, "t", "https://example.com/a", "a")
	sent := publish(t, c, "t", "a", nil)
	if _, err := c.DisableEndpoint(ctx, "t", e.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := c.ReplayMissing(ctx, "t", e.ID, time.Time{}, 0); !errors.Is(err, ErrEndpointNotEnabled) {
		t.Errorf("a disabled endpoint: %v", err)
	}
	missed := []MessageID{publish(t, c, "t", "a", nil), publish(t, c, "t", "a", nil)}
	createAt(t, c, "t", "https://example.com/b", "b")
	other := publish(t, c, "t", "b", nil)
	if _, err := c.EnableEndpoint(ctx, "t", e.ID); err != nil {
		t.Fatal(err)
	}
	before := len(c.queue.(*fakeQueue).queued())
	for _, want := range []Recovered{{Queued: 1, More: true}, {Queued: 1}, {}} {
		if got, err := c.ReplayMissing(ctx, "t", e.ID, time.Time{}, 1); err != nil || got != want {
			t.Fatalf("ReplayMissing = %+v, %v; want %+v", got, err, want)
		}
	}
	for _, id := range missed {
		if d := deliveryOf(t, c, id); d.Status != "queued" {
			t.Errorf("%s: %+v", id, d)
		}
	}
	if n := len(c.queue.(*fakeQueue).queued()) - before; n != 2 {
		t.Errorf("%d runs queued, want 2", n)
	}
	if len(deliveriesOf(t, c, sent)) != 1 || len(deliveriesOf(t, c, other)) != 1 {
		t.Error("replayed what was sent, or what the endpoint doesn't subscribe to")
	}
}

// A recovery holds the deliveries it queues, so deleting their endpoint waits for it.
func TestDeleteEndpointWaitsForARecovery(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newDeliveryClient(t, Config{})
	e, _ := createAt(t, c, "t", "https://example.com/a", AllEvents)
	publish(t, c, "t", "a", nil)
	if _, err := pool(t).Exec(ctx, "UPDATE "+c.Schema()+".delivery SET status = 'failed', failure = 'exhausted'"); err != nil {
		t.Fatal(err)
	}
	tx, err := pool(t).Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	if got, err := c.With(tx).RecoverFailed(ctx, "t", e.ID, time.Time{}, 0); err != nil || got.Queued != 1 {
		t.Fatalf("RecoverFailed = %+v, %v", got, err)
	}
	deleted := make(chan error, 1)
	go func() { deleted <- c.DeleteEndpoint(context.WithoutCancel(ctx), "t", e.ID) }()
	awaitLockWait(t, c)
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-deleted; err != nil {
		t.Errorf("DeleteEndpoint: %v", err)
	}
}
