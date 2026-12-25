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
	e, _ := createAt(t, c, "t", r.URL, AllEvents)
	id := publish(t, c, "t", "a", nil)
	first := deliveryOf(t, c, id)
	if next := attemptRun(t, c, first.RunID); next.Kind != Retry {
		t.Fatalf("first attempt: %+v", next)
	}
	if err := c.Resend(ctx, "t", e.ID, id); !errors.Is(err, ErrDeliveryQueued) {
		t.Errorf("Resend of a queued delivery: %v, want ErrDeliveryQueued", err)
	}
	c.now = func() time.Time { return first.NextAttemptAt.Add(time.Minute) }
	if next := attemptRun(t, c, first.RunID); next.Kind != Done || next.Err == nil {
		t.Fatalf("second attempt: %+v, want failed for good", next)
	}

	answer.Store(http.StatusServiceUnavailable)
	if err := c.Resend(ctx, "t", e.ID, id); err != nil {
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
	if err := c.Resend(ctx, "t", e.ID, id); err != nil {
		t.Errorf("Resend of a delivered one: %v", err)
	}
}

func TestResendRefuses(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newDeliveryClient(t, Config{})
	e, _ := createAt(t, c, "t", "https://example.com/a", AllEvents)
	id := publish(t, c, "t", "a", nil)
	if _, err := pool(t).Exec(ctx, "UPDATE "+c.Schema()+".delivery SET status = 'failed', failure = 'exhausted'"); err != nil {
		t.Fatal(err)
	}
	if err := c.Resend(ctx, "someone else", e.ID, id); !errors.Is(err, ErrNotFound) {
		t.Errorf("another tenant's: %v", err)
	}
	if err := c.Resend(ctx, "t", EndpointID(uuid.NewV7()), id); !errors.Is(err, ErrNotFound) {
		t.Errorf("another endpoint: %v", err)
	}
	if err := c.Resend(ctx, "t", e.ID, "msg_unknown"); !errors.Is(err, ErrNotFound) {
		t.Errorf("an unknown message: %v", err)
	}
	if _, err := c.DisableEndpoint(ctx, "t", e.ID); err != nil {
		t.Fatal(err)
	}
	if err := c.Resend(ctx, "t", e.ID, id); !errors.Is(err, ErrEndpointNotEnabled) {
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
	if got, err := c.RecoverFailed(ctx, "t", e.ID, time.Time{}, "", 0); err != nil || got.Queued != 0 {
		t.Errorf("RecoverFailed queued tests: %+v, %v", got, err)
	}
	if got, err := c.ReplayMissing(ctx, "t", e.ID, time.Time{}, "", 0); err != nil || got.Queued != 0 {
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
	first, err := c.RecoverFailed(ctx, "t", e.ID, since, "", 2)
	if err != nil || first != (Recovered{Queued: 2, Next: recent[1]}) {
		t.Fatalf("the first batch = %+v, %v", first, err)
	}
	// The first batch failing again before the next must not bring it back.
	if _, err := pool(t).Exec(ctx, "UPDATE "+c.Schema()+".delivery SET status = 'failed', failure = 'exhausted' WHERE status = 'queued'"); err != nil {
		t.Fatal(err)
	}
	if got, err := c.RecoverFailed(ctx, "t", e.ID, since, first.Next, 2); err != nil || got != (Recovered{Queued: 1}) {
		t.Fatalf("the second batch = %+v, %v; want only the last", got, err)
	}
	if d := deliveryOf(t, c, recent[2]); d.Status != "queued" {
		t.Errorf("the last: %+v, want queued", d)
	}
	for _, id := range recent[:2] {
		if _, err := pool(t).Exec(ctx, "UPDATE "+c.Schema()+".delivery SET status = 'queued', failure = NULL WHERE message_id = $1", string(id)); err != nil {
			t.Fatal(err)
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
	if _, err := c.RecoverFailed(ctx, "someone else", e.ID, since, "", 0); !errors.Is(err, ErrNotFound) {
		t.Errorf("another tenant's endpoint: %v", err)
	}
	if _, err := c.RecoverFailed(ctx, "t", e.ID, since, "", maxListLimit+1); !errors.Is(err, ErrInvalidLimit) {
		t.Errorf("too big a batch: %v", err)
	}
	if _, err := c.DisableEndpoint(ctx, "t", e.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := c.RecoverFailed(ctx, "t", e.ID, time.Time{}, "", 0); !errors.Is(err, ErrEndpointNotEnabled) {
		t.Errorf("a disabled endpoint: %v", err)
	}
}

func TestReplayMissingSendsWhatWasNeverSent(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, clock := newDeliveryClient(t, Config{})
	e, _ := createAt(t, c, "t", "https://example.com/a", "a")
	sent := publish(t, c, "t", "a", nil)
	if _, err := c.DisableEndpoint(ctx, "t", e.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := c.ReplayMissing(ctx, "t", e.ID, time.Time{}, "", 0); !errors.Is(err, ErrEndpointNotEnabled) {
		t.Errorf("a disabled endpoint: %v", err)
	}
	early := publish(t, c, "t", "a", nil)
	clock.Advance(time.Hour)
	since := clock.Now()
	missed := []MessageID{publish(t, c, "t", "a", nil), publish(t, c, "t", "a", nil)}
	createAt(t, c, "t", "https://example.com/b", "b")
	other := publish(t, c, "t", "b", nil)
	if _, err := c.EnableEndpoint(ctx, "t", e.ID); err != nil {
		t.Fatal(err)
	}
	before := len(c.queue.(*fakeQueue).queued())
	var after MessageID
	for _, want := range []Recovered{{Queued: 1, Next: missed[0]}, {Queued: 1}} {
		got, err := c.ReplayMissing(ctx, "t", e.ID, since, after, 1)
		if err != nil || got != want {
			t.Fatalf("ReplayMissing = %+v, %v; want %+v", got, err, want)
		}
		after = got.Next
	}
	for _, id := range missed {
		if d := deliveryOf(t, c, id); d.Status != "queued" {
			t.Errorf("%s: %+v", id, d)
		}
	}
	if n := len(c.queue.(*fakeQueue).queued()) - before; n != 2 {
		t.Errorf("%d runs queued, want 2", n)
	}
	if len(deliveriesOf(t, c, early)) != 0 {
		t.Error("replayed a message from before since")
	}
	if len(deliveriesOf(t, c, sent)) != 1 || len(deliveriesOf(t, c, other)) != 1 {
		t.Error("replayed what was sent, or what the endpoint doesn't subscribe to")
	}
	if got, err := c.ReplayMissing(ctx, "t", e.ID, time.Time{}, "", 0); err != nil || got != (Recovered{Queued: 1}) {
		t.Errorf("replaying from the start = %+v, %v; want only the early one", got, err)
	}
}

// A test message sent to one endpoint is never replayed to another.
func TestReplayMissingLeavesTestMessages(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newDeliveryClient(t, Config{})
	a, _ := createAt(t, c, "t", "https://example.com/a", AllEvents)
	b, _ := createAt(t, c, "t", "https://example.com/b", AllEvents)
	if _, err := c.SendTest(ctx, "t", a.ID, "a", nil); err != nil {
		t.Fatal(err)
	}
	if got, err := c.ReplayMissing(ctx, "t", b.ID, time.Time{}, "", 0); err != nil || got.Queued != 0 {
		t.Errorf("ReplayMissing = %+v, %v; want nothing", got, err)
	}
}

// A run abandoned while it was still posting, its delivery then sent again, can't record
// its attempt over the new run's.
func TestAnOldRunCantRecord(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newDeliveryClient(t, Config{})
	e, _ := createAt(t, c, "t", "https://example.com/a", AllEvents)
	id := publish(t, c, "t", "a", nil)
	old := deliveryOf(t, c, id)
	ticket := prepared(t, c, old.RunID).Ticket
	if err := c.Abandon(ctx, RunID(old.RunID)); err != nil {
		t.Fatal(err)
	}
	if err := c.Resend(ctx, "t", e.ID, id); err != nil {
		t.Fatal(err)
	}
	if next, err := c.Record(ctx, ticket, webhooks.Result{Outcome: webhooks.Delivered, Status: 200}); err != nil || next.Kind != Wait {
		t.Errorf("the old run's record = %+v, %v; want nothing recorded, and a look again", next, err)
	}
	if d := deliveryOf(t, c, id); d.Status != "queued" || d.Attempts != 0 {
		t.Errorf("delivery = %+v, want the new run's, untouched", d)
	}
}

// A test message's 410 leaves an enabled endpoint enabled, and a resent test still sends
// to a disabled one.
func TestTestMessagesNeverDisable(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newDeliveryClient(t, Config{})
	r := newReceiver(t, always(http.StatusGone))
	e, _ := createAt(t, c, "t", r.URL, AllEvents)
	id, err := c.SendTest(ctx, "t", e.ID, "a", nil)
	if err != nil {
		t.Fatal(err)
	}
	attemptRun(t, c, deliveryOf(t, c, id).RunID)
	if got, _ := c.GetEndpoint(ctx, "t", e.ID); got.State != EndpointEnabled || !got.FailingSince.IsZero() {
		t.Errorf("a test's 410 changed the endpoint: %+v", got)
	}
	if _, err := c.DisableEndpoint(ctx, "t", e.ID); err != nil {
		t.Fatal(err)
	}
	if err := c.Resend(ctx, "t", e.ID, id); err != nil {
		t.Fatalf("Resend of a test to a disabled endpoint: %v", err)
	}
	attemptRun(t, c, deliveryOf(t, c, id).RunID)
	if d := deliveryOf(t, c, id); d.Attempts != 2 || *d.Failure != "gone" || r.count() != 2 {
		t.Errorf("the resent test: %+v after %d requests", d, r.count())
	}
}

// Deleting an endpoint waits for a recovery of its deliveries to commit.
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
	if got, err := c.With(tx).RecoverFailed(ctx, "t", e.ID, time.Time{}, "", 0); err != nil || got.Queued != 1 {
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

// A Publish that read an endpoint as disabled holds off enabling it until it commits, so the
// message it didn't deliver is there for ReplayMissing to find.
func TestEnablingWaitsForAPublishThatSawItDisabled(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newDeliveryClient(t, Config{})
	e, _ := createAt(t, c, "t", "https://example.com/a", AllEvents)
	if _, err := c.DisableEndpoint(ctx, "t", e.ID); err != nil {
		t.Fatal(err)
	}
	tx, err := pool(t).Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	id, err := c.With(tx).Publish(ctx, "t", "a", func() (any, error) { return nil, nil })
	if err != nil {
		t.Fatal(err)
	}
	enabled := make(chan error, 1)
	go func() {
		_, err := c.EnableEndpoint(context.WithoutCancel(ctx), "t", e.ID)
		enabled <- err
	}()
	awaitLockWait(t, c)
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-enabled; err != nil {
		t.Fatal(err)
	}
	if got, err := c.ReplayMissing(ctx, "t", e.ID, time.Time{}, "", 0); err != nil || got.Queued != 1 || len(deliveriesOf(t, c, id)) != 1 {
		t.Errorf("ReplayMissing = %+v, %v; want the message published as it was enabled", got, err)
	}
}

// An update that adds a subscription waits the same way.
func TestUpdatingWaitsForAPublish(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newDeliveryClient(t, Config{})
	createAt(t, c, "t", "https://example.com/subscribed", "a") // so the message is kept
	e, _ := createAt(t, c, "t", "https://example.com/a", "other")
	tx, err := pool(t).Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	if _, err := c.With(tx).Publish(ctx, "t", "a", func() (any, error) { return nil, nil }); err != nil {
		t.Fatal(err)
	}
	updated := make(chan error, 1)
	go func() {
		_, err := c.UpdateEndpoint(context.WithoutCancel(ctx), "t", e.ID, EndpointInput{URL: e.URL, EventTypes: []EventType{"a"}})
		updated <- err
	}()
	awaitLockWait(t, c)
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-updated; err != nil {
		t.Fatal(err)
	}
	if got, err := c.ReplayMissing(ctx, "t", e.ID, time.Time{}, "", 0); err != nil || got.Queued != 1 {
		t.Errorf("ReplayMissing = %+v, %v", got, err)
	}
}

// A new endpoint waits too: the Publish couldn't see it, so ReplayMissing must.
func TestCreatingWaitsForAPublish(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newDeliveryClient(t, Config{})
	createAt(t, c, "t", "https://example.com/subscribed", "a") // so the message is kept
	tx, err := pool(t).Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	if _, err := c.With(tx).Publish(ctx, "t", "a", func() (any, error) { return nil, nil }); err != nil {
		t.Fatal(err)
	}
	created := make(chan Endpoint, 1)
	go func() {
		e, _, err := c.CreateEndpoint(context.WithoutCancel(ctx), "t", EndpointInput{URL: "https://example.com/a", EventTypes: []EventType{AllEvents}})
		if err != nil {
			t.Error(err)
		}
		created <- e
	}()
	awaitLockWait(t, c)
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	e := <-created
	if got, err := c.ReplayMissing(ctx, "t", e.ID, time.Time{}, "", 0); err != nil || got.Queued != 1 {
		t.Errorf("ReplayMissing = %+v, %v", got, err)
	}
}
