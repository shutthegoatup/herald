package herald

import (
	"encoding/json/v2"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/shutthegoatup/herald/webhooks"
)

func TestAnExpiredRequestIsNeverPosted(t *testing.T) {
	t.Parallel()
	c, _ := newDeliveryClient(t, Config{})
	r := newReceiver(t, always(http.StatusOK))
	createAt(t, c, "t", r.URL, AllEvents)
	id := publish(t, c, "t", "a", nil)
	req := prepared(t, c, deliveryOf(t, c, id).RunID)
	if !req.Expires.After(time.Now()) || req.Expires.After(time.Now().Add(RequestLifetime)) {
		t.Errorf("expires %v, want within RequestLifetime", req.Expires)
	}
	req.Expires = time.Now().Add(-time.Second)
	res := req.Post(t.Context(), localSender)
	if res.Outcome != webhooks.Cancelled || !errors.Is(res.Err, ErrExpired) || r.count() != 0 {
		t.Fatalf("an expired request: %+v after %d requests", res, r.count())
	}
	if _, err := c.Record(t.Context(), req.Ticket, res); err == nil {
		t.Error("Record of an attempt not made: no error")
	}
	if d := deliveryOf(t, c, id); d.Status != "queued" || d.Attempts != 0 {
		t.Errorf("delivery = %+v, want nothing recorded", d)
	}
}

func TestRecordRefusesWhatPrepareDidntMake(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newDeliveryClient(t, Config{})
	createAt(t, c, "t", "https://example.com/a", AllEvents)
	id := publish(t, c, "t", "a", nil)
	ticket := prepared(t, c, deliveryOf(t, c, id).RunID).Ticket
	if _, err := c.Record(ctx, Ticket{}, webhooks.Result{Outcome: webhooks.Delivered}); !errors.Is(err, ErrInvalidTicket) {
		t.Errorf("an empty ticket: %v", err)
	}
	if _, err := c.Record(ctx, ticket, webhooks.Result{}); err == nil {
		t.Error("a result with no outcome: no error")
	}
	if d := deliveryOf(t, c, id); d.Attempts != 0 {
		t.Errorf("delivery = %+v, want nothing recorded", d)
	}
}

// A worker's Sender may allow what the client's doesn't; Prepare refuses it all the same.
func TestPrepareRefusesWhatTheClientsSenderWould(t *testing.T) {
	t.Parallel()
	strict, _ := newDeliveryClient(t, Config{Sender: webhooks.NewSender(webhooks.Options{})})
	r := newReceiver(t, always(http.StatusOK))
	loose, err := New(pool(t), Config{Schema: strict.Schema(), Sealer: testSealer{}, Queue: strict.queue, Sender: localSender})
	if err != nil {
		t.Fatal(err)
	}
	createAt(t, loose, "t", r.URL, AllEvents)
	id := publish(t, strict, "t", "a", nil)
	next, err := Via(strict, localSender).Attempt(t.Context(), RunID(deliveryOf(t, strict, id).RunID))
	if err != nil || next.Kind != Done || next.Err == nil {
		t.Fatalf("Attempt = %+v, %v; want failed for good", next, err)
	}
	if d := deliveryOf(t, strict, id); *d.Failure != "refused" || r.count() != 0 {
		t.Errorf("delivery = %+v after %d requests", d, r.count())
	}
}

func TestTicketText(t *testing.T) {
	t.Parallel()
	c, _ := newDeliveryClient(t, Config{})
	createAt(t, c, "t", "https://example.com/a", AllEvents)
	ticket := prepared(t, c, deliveryOf(t, c, publish(t, c, "t", "a", nil)).RunID).Ticket
	text, err := ticket.MarshalText()
	if err != nil {
		t.Fatal(err)
	}
	var back Ticket
	if err := back.UnmarshalText(text); err != nil || back.run != ticket.run || back.seen != ticket.seen ||
		back.endpointSeen != ticket.endpointSeen || !back.started.Equal(ticket.started) {
		t.Errorf("%s came back as %+v, %v; want %+v", text, back, err, ticket)
	}
	for _, bad := range []string{"", "x", string(text) + ".1", "not-a-uuid.0.0.0", string(text[:len(text)-1]) + "x"} {
		if err := new(Ticket).UnmarshalText([]byte(bad)); !errors.Is(err, ErrInvalidTicket) {
			t.Errorf("%q: %v, want ErrInvalidTicket", bad, err)
		}
	}
	if _, err := (Ticket{}).MarshalText(); !errors.Is(err, ErrInvalidTicket) {
		t.Errorf("an empty ticket's text: %v", err)
	}
}

func TestJSONForms(t *testing.T) {
	t.Parallel()
	res := webhooks.Result{Outcome: webhooks.Throttled, Status: 429, RetryAfter: 90 * time.Second, Duration: 1500 * time.Microsecond, Err: &webhooks.StatusError{Status: 429}}
	var gotRes webhooks.Result
	roundTrip(t, res, &gotRes)
	if gotRes.Outcome != res.Outcome || gotRes.Status != 429 || gotRes.RetryAfter != res.RetryAfter || gotRes.Duration != res.Duration || gotRes.Err.Error() != res.Err.Error() {
		t.Errorf("result came back as %+v", gotRes)
	}
	next := Next{Kind: Retry, After: 5 * time.Second, Err: errors.New("answered 503")}
	var gotNext Next
	roundTrip(t, next, &gotNext)
	if gotNext.Kind != Retry || gotNext.After != next.After || gotNext.Err.Error() != "answered 503" {
		t.Errorf("next came back as %+v", gotNext)
	}
	for _, bad := range []string{`{"kind":"later"}`, `{"kind":0}`} {
		if err := json.Unmarshal([]byte(bad), new(Next)); err == nil {
			t.Errorf("%s: no error", bad)
		}
	}
	if err := json.Unmarshal([]byte(`{"outcome":"lost"}`), new(webhooks.Result)); err == nil {
		t.Error("an unknown outcome: no error")
	}
	if _, err := json.Marshal(Prepared{}); err == nil {
		t.Error("a Prepared of no kind marshalled")
	}
}

func roundTrip(t *testing.T, v, out any) {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(b, out); err != nil {
		t.Fatalf("%s: %v", b, err)
	}
}
