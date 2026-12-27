package publisher

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
	"uuid"

	"github.com/shutthegoatup/herald"
	"github.com/shutthegoatup/herald/internal/storetest"
	"github.com/shutthegoatup/herald/webhooks"
)

func TestListDeliveries(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	keeping := webhooks.NewSender(webhooks.Options{AllowPrivate: true, AllowHTTP: true, KeepBody: 4})
	c, _ := newDeliveryClient(t, Config{Sender: keeping, Retry: &webhooks.Retry{Schedule: []time.Duration{time.Minute}}})
	r, answer := status(t)
	e, _ := createAt(t, c, "t", r.URL, AllEvents)
	var ids []MessageID
	for range 3 {
		ids = append(ids, publish(t, c, "t", "a", map[string]int{"n": len(ids)}))
	}
	answer.Store(http.StatusOK)
	attemptRun(t, c, deliveryOf(t, c, ids[0]).RunID)
	answer.Store(http.StatusServiceUnavailable)
	attemptRun(t, c, deliveryOf(t, c, ids[1]).RunID)

	all, err := c.ListDeliveries(ctx, "t", e.ID, DeliveryQuery{})
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 3 || all[0].Message != ids[2] || all[2].Message != ids[0] {
		t.Fatalf("listed %+v, want the three newest first", all)
	}
	if d := all[2]; d.Status != DeliveryDelivered || d.DeliveredAt.IsZero() || !d.NextAttemptAt.IsZero() ||
		d.Last == nil || d.Last.N != 1 || d.Last.Status != 200 || d.Last.Outcome != webhooks.Delivered || len(d.Body) == 0 || d.EventType != "a" {
		t.Errorf("the delivered one: %+v", d)
	}
	if d := all[1]; d.Status != DeliveryQueued || d.NextAttemptAt.IsZero() || d.Last == nil || d.Last.Status != 503 || d.Last.Error == "" {
		t.Errorf("the retrying one: %+v, last %+v", d, d.Last)
	}
	if d := all[0]; d.Last != nil || d.Attempts != 0 {
		t.Errorf("the one not yet attempted: %+v", d)
	}

	page, err := c.ListDeliveries(ctx, "t", e.ID, DeliveryQuery{Before: ids[2], Limit: 1})
	if err != nil || len(page) != 1 || page[0].Message != ids[1] {
		t.Errorf("the page before the newest: %+v, %v", page, err)
	}
	queued, err := c.ListDeliveries(ctx, "t", e.ID, DeliveryQuery{Status: DeliveryQueued})
	if err != nil || len(queued) != 2 {
		t.Errorf("queued: %+v, %v", queued, err)
	}
	if _, err := c.ListDeliveries(ctx, "t", e.ID, DeliveryQuery{Status: "lost"}); !errors.Is(err, ErrInvalidStatus) {
		t.Errorf("an unknown status: %v", err)
	}
	if _, err := c.ListDeliveries(ctx, "someone else", e.ID, DeliveryQuery{}); !errors.Is(err, herald.ErrNotFound) {
		t.Errorf("another tenant's: %v", err)
	}
	if _, err := c.ListDeliveries(ctx, "t", EndpointID(uuid.NewV7()), DeliveryQuery{}); !errors.Is(err, herald.ErrNotFound) {
		t.Errorf("no such endpoint: %v", err)
	}
	if got, err := c.ListDeliveries(ctx, "t", e.ID, DeliveryQuery{Before: ids[0]}); err != nil || len(got) != 0 {
		t.Errorf("past the end: %+v, %v", got, err)
	}
	if _, err := c.ListDeliveries(ctx, "t", e.ID, DeliveryQuery{Limit: 500 + 1}); !errors.Is(err, herald.ErrInvalidLimit) {
		t.Errorf("too big a page: %v", err)
	}
	// Another endpoint of the tenant's has deliveries of its own.
	other, _ := createAt(t, c, "t", r.URL, "b")
	theirs := publish(t, c, "t", "b", nil)
	if got, err := c.ListDeliveries(ctx, "t", other.ID, DeliveryQuery{}); err != nil || len(got) != 1 || got[0].Message != theirs {
		t.Errorf("the other endpoint's: %+v, %v", got, err)
	}
	if _, err := storetest.Pool(t).Exec(ctx, "UPDATE "+c.Schema()+".delivery SET status = 'failed', failure = 'gone' WHERE message_id = $1", string(ids[2])); err != nil {
		t.Fatal(err)
	}
	failed, err := c.ListDeliveries(ctx, "t", e.ID, DeliveryQuery{Status: DeliveryFailed})
	if err != nil || len(failed) != 1 || failed[0].Message != ids[2] || failed[0].Failure != DeliveryFailureGone {
		t.Errorf("failed: %+v, %v", failed, err)
	}

	got, err := c.GetDelivery(ctx, "t", e.ID, ids[1])
	if err != nil || got.Message != ids[1] || got.Last == nil {
		t.Errorf("GetDelivery = %+v, %v", got, err)
	}
	if _, err := c.GetDelivery(ctx, "someone else", e.ID, ids[1]); !errors.Is(err, herald.ErrNotFound) {
		t.Errorf("another tenant's: %v", err)
	}
}

func TestListAttempts(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	keeping := webhooks.NewSender(webhooks.Options{AllowPrivate: true, AllowHTTP: true, KeepBody: 4})
	c, clock := newDeliveryClient(t, Config{Sender: keeping, Retry: &webhooks.Retry{Schedule: []time.Duration{time.Minute, time.Minute}}, DisableAfter: -1})
	busy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = io.WriteString(w, "busy, try later")
	}))
	t.Cleanup(busy.Close)
	e, _ := createAt(t, c, "t", busy.URL, AllEvents)
	id := publish(t, c, "t", "a", nil)
	for range 3 {
		attemptRun(t, c, deliveryOf(t, c, id).RunID)
		clock.Advance(time.Hour)
	}
	all, err := c.ListAttempts(ctx, "t", e.ID, id, AttemptQuery{})
	if err != nil || len(all) != 3 || all[0].N != 3 || all[2].N != 1 {
		t.Fatalf("ListAttempts = %+v, %v; want three, newest first", all, err)
	}
	if a := all[0]; a.Status != 500 || a.Outcome != webhooks.Failed || string(a.Body) != "busy" || a.Error == "" || a.StartedAt.IsZero() {
		t.Errorf("the latest: %+v", a)
	}
	page, err := c.ListAttempts(ctx, "t", e.ID, id, AttemptQuery{Before: 3, Limit: 1})
	if err != nil || len(page) != 1 || page[0].N != 2 {
		t.Errorf("the page before 3: %+v, %v", page, err)
	}
	if _, err := c.ListAttempts(ctx, "someone else", e.ID, id, AttemptQuery{}); !errors.Is(err, herald.ErrNotFound) {
		t.Errorf("another tenant's: %v", err)
	}
	if _, err := c.ListAttempts(ctx, "t", EndpointID(uuid.NewV7()), id, AttemptQuery{}); !errors.Is(err, herald.ErrNotFound) {
		t.Errorf("another endpoint: %v", err)
	}
	if _, err := c.ListAttempts(ctx, "t", e.ID, id, AttemptQuery{Before: -1}); err == nil {
		t.Error("before -1: no error")
	}
}

// A Result from another process can carry any body; Record keeps no more than a Sender would.
func TestRecordCapsTheBody(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newDeliveryClient(t, Config{})
	e, _ := createAt(t, c, "t", "https://example.com/a", AllEvents)
	id := publish(t, c, "t", "a", nil)
	ticket := prepared(t, c, deliveryOf(t, c, id).RunID).Ticket
	res := webhooks.Result{Outcome: webhooks.Delivered, Status: 200, Body: bytes.Repeat([]byte("x"), 3*webhooks.MaxKeepBody)}
	var crossed webhooks.Result
	roundTrip(t, res, &crossed)
	if _, err := c.Record(ctx, ticket, crossed); err != nil {
		t.Fatal(err)
	}
	got, err := c.ListAttempts(ctx, "t", e.ID, id, AttemptQuery{})
	if err != nil || len(got) != 1 {
		t.Fatalf("ListAttempts = %+v, %v", got, err)
	}
	if len(got[0].Body) != webhooks.MaxKeepBody {
		t.Errorf("kept %d bytes, want MaxKeepBody", len(got[0].Body))
	}
}
