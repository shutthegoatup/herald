package publisher

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/shutthegoatup/herald"
	"github.com/shutthegoatup/herald/internal/storetest"
	"github.com/shutthegoatup/herald/webhooks"
)

func TestAnExpiredRequestIsNeverPosted(t *testing.T) {
	t.Parallel()
	c, _ := newDeliveryClient(t, Config{})
	r := newReceiver(t, always(http.StatusOK))
	createAt(t, c, "t", r.URL, AllEvents)
	id := publish(t, c, "t", "a", nil)
	req := prepared(t, c, deliveryOf(t, c, id).RunID)
	if !req.Expires().After(time.Now()) || req.Expires().After(time.Now().Add(RequestLifetime)) {
		t.Errorf("expires %v, want within RequestLifetime", req.Expires())
	}
	req.expires = time.Now().Add(-time.Second)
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
	loose, err := New(storetest.Pool(t), Config{Schema: strict.Schema(), Sealer: testSealer{}, Queue: strict.queue, Sender: localSender})
	if err != nil {
		t.Fatal(err)
	}
	createAt(t, loose, "t", r.URL, AllEvents)
	id := publish(t, strict, "t", "a", nil)
	next, err := Via(strict, localSender).Attempt(t.Context(), herald.RunID(deliveryOf(t, strict, id).RunID))
	if err != nil || next.Kind != herald.NextDone || next.Err == nil {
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
		back.endpointSeen != ticket.endpointSeen || !back.started.Equal(ticket.started) || !bytes.Equal(back.mac, ticket.mac) {
		t.Errorf("%s came back as %+v, %v; want %+v", text, back, err, ticket)
	}
	parts := strings.Split(string(text), ".")
	plus := strings.Join([]string{parts[0], "+" + parts[1], parts[2], parts[3], parts[4]}, ".")
	short := strings.Join(append(parts[:4:4], parts[4][:10]), ".")
	for _, bad := range []string{"", "x", string(text) + ".1", "not-a-uuid.0.0.0.AA", plus, short} {
		if err := new(Ticket).UnmarshalText([]byte(bad)); !errors.Is(err, ErrInvalidTicket) {
			t.Errorf("%q: %v, want ErrInvalidTicket", bad, err)
		}
	}
	if _, err := (Ticket{}).MarshalText(); !errors.Is(err, ErrInvalidTicket) {
		t.Errorf("an empty ticket's text: %v", err)
	}
}

// Record trusts only a ticket as Prepare made it, so a worker can't claim another attempt,
// or an endpoint as it was before its URL changed.
func TestRecordRefusesAForgedTicket(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newDeliveryClient(t, Config{})
	createAt(t, c, "t", "https://example.com/a", AllEvents)
	id := publish(t, c, "t", "a", nil)
	text, err := prepared(t, c, deliveryOf(t, c, id).RunID).Ticket.MarshalText()
	if err != nil {
		t.Fatal(err)
	}
	parts := strings.Split(string(text), ".")
	parts[2] = "7" // another endpoint revision
	var forged Ticket
	if err := forged.UnmarshalText([]byte(strings.Join(parts, "."))); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Record(ctx, forged, webhooks.Result{Outcome: webhooks.Gone, Status: 410}); !errors.Is(err, ErrInvalidTicket) {
		t.Errorf("a forged ticket: %v, want ErrInvalidTicket", err)
	}
	if d := deliveryOf(t, c, id); d.Attempts != 0 {
		t.Errorf("delivery = %+v, want nothing recorded", d)
	}
	other, _ := newDeliveryClient(t, Config{})
	createAt(t, other, "t", "https://example.com/a", AllEvents)
	theirs := prepared(t, other, deliveryOf(t, other, publish(t, other, "t", "a", nil)).RunID).Ticket
	if _, err := c.Record(ctx, theirs, webhooks.Result{Outcome: webhooks.Delivered, Status: 200}); !errors.Is(err, ErrInvalidTicket) {
		t.Errorf("another schema's ticket: %v, want ErrInvalidTicket", err)
	}
}

// The run's context ending just after the endpoint answered doesn't lose the answer, when
// Record is a call to another process.
func TestViaRecordOutlivesTheHandler(t *testing.T) {
	t.Parallel()
	c, _ := newDeliveryClient(t, Config{})
	r := newReceiver(t, always(http.StatusOK))
	createAt(t, c, "t", r.URL, AllEvents)
	id := publish(t, c, "t", "a", nil)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	remote := cancelling{Client: c, cancel: cancel}
	if next, err := Via(remote, localSender).Attempt(ctx, herald.RunID(deliveryOf(t, c, id).RunID)); err != nil || next.Kind != herald.NextDone {
		t.Fatalf("Attempt = %+v, %v; want the answer recorded", next, err)
	}
	if d := deliveryOf(t, c, id); d.Status != "delivered" {
		t.Errorf("delivery = %+v", d)
	}
}

// cancelling ends the run's context as Record is called, and fails a Record on an ended
// context, as a call to another process would.
type cancelling struct {
	*Client
	cancel context.CancelFunc
}

func (r cancelling) Record(ctx context.Context, t Ticket, res webhooks.Result) (herald.Next, error) {
	r.cancel()
	if err := ctx.Err(); err != nil {
		return herald.Next{}, err
	}
	return r.Client.Record(ctx, t, res)
}

func TestRequestCarriesTheTimeItHasLeft(t *testing.T) {
	t.Parallel()
	c, _ := newDeliveryClient(t, Config{})
	createAt(t, c, "t", "https://example.com/a", AllEvents)
	req := prepared(t, c, deliveryOf(t, c, publish(t, c, "t", "a", nil)).RunID)
	// The worker's clock is an hour fast; the request still has its minute there.
	req.expires = time.Now().Add(30 * time.Second)
	var back Prepared
	roundTrip(t, Prepared{Kind: PreparedPost, Request: req}, &back)
	left := time.Until(back.Request.Expires())
	if back.Kind != PreparedPost || left <= 25*time.Second || left > 30*time.Second {
		t.Errorf("came back with %v left: %+v", left, back)
	}
	if back.Request.URL != req.URL || !bytes.Equal(back.Request.Body, req.Body) ||
		back.Request.Header.Get("Webhook-Signature") != req.Header.Get("Webhook-Signature") || back.Request.Ticket.fields() != req.Ticket.fields() {
		t.Errorf("came back as %+v, want %+v", back.Request, req)
	}
	for _, bad := range []string{`{"kind":"post"}`, `{"kind":"settled"}`, `{}`} {
		if err := json.Unmarshal([]byte(bad), new(Prepared)); err == nil {
			t.Errorf("%s: no error", bad)
		}
	}
}

func TestStillWanted(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	var answer atomic.Value
	var asked atomic.Int32
	c, _ := newDeliveryClient(t, Config{Hooks: Hooks{StillWanted: func(_ context.Context, m WantedMessage) (bool, error) {
		asked.Add(1)
		if m.Tenant != "t" || m.EventType != "a" || len(m.Body) == 0 {
			t.Errorf("asked about %+v", m)
		}
		a := answer.Load().([2]any)
		err, _ := a[1].(error)
		return a[0].(bool), err
	}}})
	r := newReceiver(t, always(http.StatusOK))
	e, _ := createAt(t, c, "t", r.URL, AllEvents)

	answer.Store([2]any{false, error(nil)})
	id := publish(t, c, "t", "a", nil)
	if next := attemptRun(t, c, deliveryOf(t, c, id).RunID); next.Kind != herald.NextDone || next.Err == nil {
		t.Errorf("unwanted: %+v", next)
	}
	if d := deliveryOf(t, c, id); *d.Failure != "unwanted" || r.count() != 0 {
		t.Errorf("unwanted: %+v after %d requests", d, r.count())
	}

	answer.Store([2]any{false, errors.New("lookup failed")})
	id = publish(t, c, "t", "a", nil)
	if _, err := c.Attempt(ctx, herald.RunID(deliveryOf(t, c, id).RunID)); err == nil {
		t.Error("a failing StillWanted: no error")
	}
	if d := deliveryOf(t, c, id); d.Status != "queued" || r.count() != 0 {
		t.Errorf("a failing StillWanted: %+v", d)
	}

	before := asked.Load()
	test, err := c.SendTest(ctx, "t", e.ID, "a", nil)
	if err != nil {
		t.Fatal(err)
	}
	attemptRun(t, c, deliveryOf(t, c, test).RunID)
	if asked.Load() != before || deliveryOf(t, c, test).Status != "delivered" {
		t.Error("a test message was asked about, or not sent")
	}
	if got, _ := c.GetEndpoint(ctx, "t", e.ID); !got.FailingSince.IsZero() {
		t.Errorf("an unwanted message counted against the endpoint: %+v", got)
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
	next := herald.Next{Kind: herald.NextRetry, After: 5 * time.Second, Err: errors.New("answered 503")}
	var gotNext herald.Next
	roundTrip(t, next, &gotNext)
	if gotNext.Kind != herald.NextRetry || gotNext.After != next.After || gotNext.Err.Error() != "answered 503" {
		t.Errorf("next came back as %+v", gotNext)
	}
	for _, bad := range []string{`{"kind":"later"}`, `{"kind":0}`, `{}`} {
		if err := json.Unmarshal([]byte(bad), new(herald.Next)); err == nil {
			t.Errorf("%s: no error", bad)
		}
	}
	for _, bad := range []string{`{"outcome":"lost"}`, `{}`} {
		if err := json.Unmarshal([]byte(bad), new(webhooks.Result)); err == nil {
			t.Errorf("%s: no error", bad)
		}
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

// A key read in a transaction that rolls back, with the migration that wrote it, isn't
// kept, so the client's tickets still pass on another.
func TestATicketKeyRolledBackIsntKept(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newDeliveryClient(t, Config{})
	createAt(t, c, "t", "https://example.com/a", AllEvents)
	run := deliveryOf(t, c, publish(t, c, "t", "a", nil)).RunID
	tx, err := storetest.Pool(t).Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "UPDATE "+c.Schema()+".ticket_key SET key = decode(repeat('ab', 32), 'hex')"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.With(tx).Prepare(ctx, herald.RunID(run)); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	// Another client on the schema, as on another host, reads the committed key.
	replica, err := New(storetest.Pool(t), Config{Schema: c.Schema(), Sealer: testSealer{}, Queue: c.queue})
	if err != nil {
		t.Fatal(err)
	}
	ticket := prepared(t, c, run).Ticket
	if _, err := replica.Record(ctx, ticket, webhooks.Result{Outcome: webhooks.Delivered, Status: 200}); err != nil {
		t.Errorf("a ticket after the rollback, on another client: %v", err)
	}
}

// A request is signed at the database's time, as its envelope is, not a host's.
func TestPrepareSignsAtTheDatabasesTime(t *testing.T) {
	t.Parallel()
	c, clock := newDeliveryClient(t, Config{})
	createAt(t, c, "t", "https://example.com/a", AllEvents)
	id := publish(t, c, "t", "a", nil)
	clock.Advance(time.Hour) // the test clock is years from the host's
	req := prepared(t, c, deliveryOf(t, c, id).RunID)
	if got, want := req.Header.Get("webhook-timestamp"), strconv.FormatInt(clock.Now().Unix(), 10); got != want {
		t.Errorf("webhook-timestamp %s, want %s", got, want)
	}
}

// Time spent preparing, as in a slow StillWanted, moves the signature on with it.
func TestPrepareSignsAfterStillWanted(t *testing.T) {
	t.Parallel()
	c, clock := newDeliveryClient(t, Config{Hooks: Hooks{StillWanted: func(context.Context, WantedMessage) (bool, error) {
		time.Sleep(1100 * time.Millisecond)
		return true, nil
	}}})
	createAt(t, c, "t", "https://example.com/a", AllEvents)
	id := publish(t, c, "t", "a", nil)
	req := prepared(t, c, deliveryOf(t, c, id).RunID)
	if got, want := req.Header.Get("webhook-timestamp"), strconv.FormatInt(clock.Now().Unix()+1, 10); got != want {
		t.Errorf("webhook-timestamp %s, want %s: a second on from when the delivery was read", got, want)
	}
}
