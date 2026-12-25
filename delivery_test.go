package herald

import (
	"context"
	"encoding/json/v2"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/shutthegoatup/drover"
	standardwebhooks "github.com/standard-webhooks/standard-webhooks/libraries/go"

	"github.com/shutthegoatup/herald/internal/dbsqlc"
	"github.com/shutthegoatup/herald/webhooks"
)

// receiver is an endpoint that answers each request with the status its answer function
// gives, and keeps what it was sent.
type receiver struct {
	*httptest.Server
	mu       sync.Mutex
	answer   func(n int) (status int, retryAfter string)
	received []received
}

type received struct {
	header http.Header
	body   []byte
}

func newReceiver(t testing.TB, answer func(n int) (int, string)) *receiver {
	t.Helper()
	r := &receiver{answer: answer}
	r.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		body, _ := io.ReadAll(req.Body)
		r.mu.Lock()
		r.received = append(r.received, received{header: req.Header.Clone(), body: body})
		status, retryAfter := r.answer(len(r.received))
		r.mu.Unlock()
		if retryAfter != "" {
			w.Header().Set("Retry-After", retryAfter)
		}
		w.WriteHeader(status)
	}))
	t.Cleanup(r.Close)
	return r
}

func always(status int) func(int) (int, string) {
	return func(int) (int, string) { return status, "" }
}

func (r *receiver) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.received)
}

func (r *receiver) request(i int) received {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.received[i]
}

// localSender reaches httptest servers.
var localSender = webhooks.NewSender(webhooks.Options{AllowPrivate: true, AllowHTTP: true})

// noJitter is the spec's schedule exactly, so a test can say when the next attempt is due.
var noJitter = &webhooks.Retry{Jitter: 0}

func newDeliveryClient(t testing.TB, cfg Config) (*Client, *testClock) {
	t.Helper()
	if cfg.Sender == nil {
		cfg.Sender = localSender
	}
	if cfg.Retry == nil {
		cfg.Retry = noJitter
	}
	if cfg.Logger == nil {
		cfg.Logger = quiet
	}
	return newClient(t, cfg)
}

// work runs a drover worker for c until the test ends.
func work(t testing.TB, c *Client) {
	t.Helper()
	w := drover.NewWorker(c.drover, drover.WorkerConfig{
		PollInterval:    2 * time.Millisecond,
		PollIntervalMax: 5 * time.Millisecond,
		Supervisor:      drover.SupervisorConfig{Interval: 5 * time.Millisecond},
		Logger:          quiet,
	})
	c.Register(w)
	ctx, cancel := context.WithCancel(context.WithoutCancel(t.Context()))
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
			t.Errorf("worker: %v", err)
		}
	})
}

func eventually(t testing.TB, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

type deliveryRow struct {
	ID            uuid.UUID
	Status        string
	Failure       *string
	Attempts      int
	NextAttemptAt time.Time
}

func deliveriesOf(t testing.TB, c *Client, m MessageID) []deliveryRow {
	t.Helper()
	rows, err := pool(t).Query(t.Context(), `SELECT id, status::text, failure::text, attempts, next_attempt_at
		FROM `+c.Schema()+`.delivery WHERE message_id = $1 ORDER BY endpoint_id`, string(m))
	if err != nil {
		t.Fatal(err)
	}
	out, err := pgx.CollectRows(rows, pgx.RowToStructByPos[deliveryRow])
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func deliveryOf(t testing.TB, c *Client, m MessageID) deliveryRow {
	t.Helper()
	ds := deliveriesOf(t, c, m)
	if len(ds) != 1 {
		t.Fatalf("%d deliveries of %s, want 1", len(ds), m)
	}
	return ds[0]
}

// jobOf returns the state and run time of the delivery's drover job.
func jobOf(t testing.TB, c *Client, delivery uuid.UUID) (state string, runAt time.Time) {
	t.Helper()
	err := pool(t).QueryRow(t.Context(), `SELECT state::text, run_at FROM `+c.drover.Schema()+`.job
		WHERE queue = $1 AND data->>'delivery' = $2`, c.queue, delivery.String()).Scan(&state, &runAt)
	if err != nil {
		t.Fatal(err)
	}
	return state, runAt
}

// rescheduled waits until drover has settled the message's job to run later, so a test
// moves the clock only after drover has read it.
func rescheduled(t testing.TB, c *Client, m MessageID) {
	t.Helper()
	d := deliveryOf(t, c, m)
	eventually(t, "the job to be rescheduled", func() bool { s, _ := jobOf(t, c, d.ID); return s == "scheduled" })
}

func publish(t testing.TB, c *Client, tenant Tenant, eventType EventType, data any) MessageID {
	t.Helper()
	id, err := c.Publish(t.Context(), tenant, eventType, func() (any, error) { return data, nil })
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func createAt(t testing.TB, c *Client, tenant Tenant, url string, types ...EventType) (Endpoint, string) {
	t.Helper()
	e, secret, err := c.CreateEndpoint(t.Context(), tenant, EndpointInput{URL: url, EventTypes: types})
	if err != nil {
		t.Fatal(err)
	}
	return e, secret
}

func TestPublishReachesSubscribersOnly(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newDeliveryClient(t, Config{})
	all, _ := createAt(t, c, "t", "https://example.com/all", AllEvents)
	named, _ := createAt(t, c, "t", "https://example.com/named", "invoice.paid", "other")
	createAt(t, c, "t", "https://example.com/elsewhere", "other")
	disabled, _ := createAt(t, c, "t", "https://example.com/disabled", "invoice.paid")
	if _, err := c.DisableEndpoint(ctx, "t", disabled.ID); err != nil {
		t.Fatal(err)
	}
	createAt(t, c, "someone else", "https://example.com/theirs", AllEvents)

	id := publish(t, c, "t", "invoice.paid", map[string]int{"amount": 5})
	var endpoints []EndpointID
	if err := pgx.BeginFunc(ctx, pool(t), func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, "SELECT endpoint_id FROM "+c.Schema()+".delivery WHERE message_id = $1 ORDER BY endpoint_id", string(id))
		if err != nil {
			return err
		}
		ids, err := pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
		for _, e := range ids {
			endpoints = append(endpoints, EndpointID(e))
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if want := []EndpointID{all.ID, named.ID}; len(endpoints) != 2 || endpoints[0] != want[0] || endpoints[1] != want[1] {
		t.Errorf("delivered to %v, want %v", endpoints, want)
	}
	for _, d := range deliveriesOf(t, c, id) {
		if state, _ := jobOf(t, c, d.ID); state != "available" {
			t.Errorf("job of %v is %s, want available", d.ID, state)
		}
	}

	var body []byte
	if err := pool(t).QueryRow(ctx, "SELECT body FROM "+c.Schema()+".message WHERE id = $1", string(id)).Scan(&body); err != nil {
		t.Fatal(err)
	}
	var env struct {
		Type      string         `json:"type"`
		Timestamp time.Time      `json:"timestamp"`
		Data      map[string]int `json:"data"`
	}
	if err := json.Unmarshal(body, &env); err != nil {
		t.Fatal(err)
	}
	if env.Type != "invoice.paid" || env.Data["amount"] != 5 || env.Timestamp.IsZero() {
		t.Errorf("envelope = %s", body)
	}
}

func TestPublishWithoutSubscribersStoresNothing(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newDeliveryClient(t, Config{})
	createAt(t, c, "t", "https://example.com/a", "other")
	built := false
	id, err := c.Publish(ctx, "t", "invoice.paid", func() (any, error) { built = true; return nil, nil })
	if err != nil || id != "" || built {
		t.Errorf("Publish = %q, %v; built %v; want nothing", id, err, built)
	}
}

func TestPublishKeepsMessagesForDisabledSubscribers(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newDeliveryClient(t, Config{})
	e, _ := createAt(t, c, "t", "https://example.com/a", AllEvents)
	if _, err := c.DisableEndpoint(ctx, "t", e.ID); err != nil {
		t.Fatal(err)
	}
	id := publish(t, c, "t", "invoice.paid", nil)
	if id == "" || len(deliveriesOf(t, c, id)) != 0 {
		t.Errorf("message %q with %d deliveries; want it kept with none", id, len(deliveriesOf(t, c, id)))
	}
}

func TestPublishRejectsInput(t *testing.T) {
	t.Parallel()
	c, _ := newDeliveryClient(t, Config{})
	createAt(t, c, "t", "https://example.com/a", AllEvents)
	build := func() (any, error) { return nil, nil }
	for _, tt := range []struct {
		tenant    Tenant
		eventType EventType
		want      error
	}{
		{"", "a", ErrInvalidTenant},
		{"t", AllEvents, ErrInvalidEventType},
		{"t", "a b", ErrInvalidEventType},
	} {
		if _, err := c.Publish(t.Context(), tt.tenant, tt.eventType, build); !errors.Is(err, tt.want) {
			t.Errorf("Publish(%q, %q): err = %v, want %v", tt.tenant, tt.eventType, err, tt.want)
		}
	}
	broken := errors.New("can't build")
	if _, err := c.Publish(t.Context(), "t", "a", func() (any, error) { return nil, broken }); !errors.Is(err, broken) {
		t.Errorf("a failing build: err = %v", err)
	}
	if _, err := c.Publish(t.Context(), "t", "a", func() (any, error) { return make(chan int), nil }); err == nil {
		t.Error("a payload that isn't JSON was published")
	}
}

func TestPublishCommitsWithTheCaller(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newDeliveryClient(t, Config{})
	createAt(t, c, "t", "https://example.com/a", AllEvents)
	tx, err := pool(t).Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	id := publish(t, c.With(tx), "t", "a", nil)
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	var messages, jobs int
	if err := pool(t).QueryRow(ctx, "SELECT (SELECT count(*) FROM "+c.Schema()+".message), (SELECT count(*) FROM "+c.drover.Schema()+".job)").Scan(&messages, &jobs); err != nil {
		t.Fatal(err)
	}
	if id == "" || messages != 0 || jobs != 0 {
		t.Errorf("after rollback: %d messages, %d jobs; want none", messages, jobs)
	}
}

func TestDeliverSignsAndSends(t *testing.T) {
	t.Parallel()
	c, _ := newDeliveryClient(t, Config{})
	r := newReceiver(t, always(http.StatusNoContent))
	e, secret := createAt(t, c, "t", r.URL, AllEvents)
	work(t, c)
	id := publish(t, c, "t", "invoice.paid", map[string]string{"id": "in_1"})
	eventually(t, "the delivery", func() bool { return deliveryOf(t, c, id).Status == "delivered" })

	got := r.request(0)
	if got.header.Get("webhook-id") != string(id) {
		t.Errorf("webhook-id = %q, want %q", got.header.Get("webhook-id"), id)
	}
	verifier, err := standardwebhooks.NewWebhook(secret)
	if err != nil {
		t.Fatal(err)
	}
	if err := verifier.Verify(got.body, got.header); err != nil {
		t.Errorf("the signature doesn't verify: %v", err)
	}
	var stored []byte
	if err := pool(t).QueryRow(t.Context(), "SELECT body FROM "+c.Schema()+".message").Scan(&stored); err != nil {
		t.Fatal(err)
	}
	if string(got.body) != string(stored) {
		t.Errorf("sent %s, stored %s", got.body, stored)
	}
	var outcome string
	var status int
	if err := pool(t).QueryRow(t.Context(), "SELECT outcome::text, http_status FROM "+c.Schema()+".attempt").Scan(&outcome, &status); err != nil {
		t.Fatal(err)
	}
	if outcome != "delivered" || status != http.StatusNoContent {
		t.Errorf("attempt = %s %d", outcome, status)
	}
	if d := deliveryOf(t, c, id); d.Attempts != 1 {
		t.Errorf("attempts = %d", d.Attempts)
	}
	eventually(t, "the job to complete", func() bool { s, _ := jobOf(t, c, deliveryOf(t, c, id).ID); return s == "completed" })
	if got, _ := c.GetEndpoint(t.Context(), "t", e.ID); !got.FailingSince.IsZero() {
		t.Errorf("failing since %v after a success", got.FailingSince)
	}
}

func TestRetriesFollowTheSchedule(t *testing.T) {
	t.Parallel()
	schedule := []time.Duration{time.Minute, 5 * time.Minute, time.Hour}
	c, clock := newDeliveryClient(t, Config{Retry: &webhooks.Retry{Schedule: schedule}, DisableAfter: -1})
	r := newReceiver(t, always(http.StatusInternalServerError))
	createAt(t, c, "t", r.URL, AllEvents)
	work(t, c)
	id := publish(t, c, "t", "a", nil)
	for i, wait := range schedule {
		eventually(t, "attempt "+strconv.Itoa(i+1), func() bool { return deliveryOf(t, c, id).Attempts == i+1 })
		d := deliveryOf(t, c, id)
		if d.Status != "queued" || !d.NextAttemptAt.Equal(clock.Now().Add(wait)) {
			t.Fatalf("after attempt %d: %+v, want queued until %v", i+1, d, clock.Now().Add(wait))
		}
		eventually(t, "the job to wait", func() bool { s, _ := jobOf(t, c, d.ID); return s == "scheduled" })
		if _, runAt := jobOf(t, c, d.ID); !runAt.Equal(clock.Now().Add(wait)) {
			t.Fatalf("job runs at %v, want %v", runAt, clock.Now().Add(wait))
		}
		clock.Advance(wait - time.Second)
		time.Sleep(30 * time.Millisecond)
		if r.count() != i+1 {
			t.Fatalf("attempt %d came early", i+2)
		}
		clock.Advance(time.Second)
	}
	eventually(t, "the delivery to fail", func() bool { return deliveryOf(t, c, id).Status == "failed" })
	d := deliveryOf(t, c, id)
	if *d.Failure != "exhausted" || d.Attempts != len(schedule)+1 || r.count() != len(schedule)+1 {
		t.Errorf("%+v after %d requests", d, r.count())
	}
	eventually(t, "the job to be cancelled", func() bool { s, _ := jobOf(t, c, d.ID); return s == "cancelled" })
}

func TestRetryAfterSlowsRetries(t *testing.T) {
	t.Parallel()
	c, clock := newDeliveryClient(t, Config{})
	r := newReceiver(t, func(n int) (int, string) {
		if n == 1 {
			return http.StatusTooManyRequests, "120"
		}
		return http.StatusOK, ""
	})
	createAt(t, c, "t", r.URL, AllEvents)
	work(t, c)
	id := publish(t, c, "t", "a", nil)
	eventually(t, "the first attempt", func() bool { return deliveryOf(t, c, id).Attempts == 1 })
	rescheduled(t, c, id)
	if d := deliveryOf(t, c, id); !d.NextAttemptAt.Equal(clock.Now().Add(120 * time.Second)) {
		t.Errorf("next attempt at %v, want Retry-After's 2 minutes", d.NextAttemptAt)
	}
	var outcome string
	if err := pool(t).QueryRow(t.Context(), "SELECT outcome::text FROM "+c.Schema()+".attempt").Scan(&outcome); err != nil || outcome != "throttled" {
		t.Errorf("outcome = %q, %v", outcome, err)
	}
	clock.Advance(2 * time.Minute)
	eventually(t, "the retry", func() bool { return deliveryOf(t, c, id).Status == "delivered" })
}

// disabledLog keeps what OnDisabled was told.
type disabledLog struct {
	mu        sync.Mutex
	endpoints []Endpoint
	fail      error
}

func (l *disabledLog) hook(_ context.Context, _ pgx.Tx, e Endpoint) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.fail != nil {
		return l.fail
	}
	l.endpoints = append(l.endpoints, e)
	return nil
}

func (l *disabledLog) told() []Endpoint {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]Endpoint(nil), l.endpoints...)
}

func TestFailingEndpointIsDisabledAfterDisableAfter(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	var log disabledLog
	c, clock := newDeliveryClient(t, Config{DisableAfter: 2 * time.Hour, Hooks: Hooks{OnDisabled: log.hook}})
	r := newReceiver(t, always(http.StatusServiceUnavailable))
	e, _ := createAt(t, c, "t", r.URL, AllEvents)
	work(t, c)
	id := publish(t, c, "t", "a", nil)
	eventually(t, "the first attempt", func() bool { return deliveryOf(t, c, id).Attempts == 1 })
	rescheduled(t, c, id)
	started := clock.Now()
	if got, _ := c.GetEndpoint(ctx, "t", e.ID); !got.FailingSince.Equal(started) {
		t.Fatalf("failing since %v, want %v", got.FailingSince, started)
	}
	// The spec's waits: 5s, 5m, 30m, 2h. The fourth attempt is 35m05s in: not yet.
	for i, wait := range []time.Duration{5 * time.Second, 5 * time.Minute, 30 * time.Minute} {
		clock.Advance(wait)
		eventually(t, "attempt "+strconv.Itoa(i+2), func() bool { return deliveryOf(t, c, id).Attempts == i+2 })
		rescheduled(t, c, id)
	}
	if got, _ := c.GetEndpoint(ctx, "t", e.ID); got.State != EndpointEnabled || len(log.told()) != 0 {
		t.Fatalf("disabled early: %+v", got)
	}
	clock.Advance(2 * time.Hour)
	eventually(t, "the delivery to fail", func() bool { return deliveryOf(t, c, id).Status == "failed" })
	if d := deliveryOf(t, c, id); *d.Failure != "endpoint_disabled" || d.Attempts != 5 {
		t.Errorf("delivery = %+v", d)
	}
	got, _ := c.GetEndpoint(ctx, "t", e.ID)
	if got.State != EndpointFailed || !got.StateChangedAt.Equal(clock.Now()) {
		t.Errorf("endpoint = %+v, want failed now", got)
	}
	if told := log.told(); len(told) != 1 || told[0].ID != e.ID || told[0].State != EndpointFailed {
		t.Errorf("OnDisabled was told %+v", told)
	}

	// Nothing more is sent to it, and enabling it starts its clock afresh.
	next := publish(t, c, "t", "a", nil)
	if len(deliveriesOf(t, c, next)) != 0 {
		t.Error("a disabled endpoint was queued a delivery")
	}
	enabled, err := c.EnableEndpoint(ctx, "t", e.ID)
	if err != nil || enabled.State != EndpointEnabled || !enabled.FailingSince.IsZero() {
		t.Fatalf("enabled = %+v, %v", enabled, err)
	}
	time.Sleep(30 * time.Millisecond)
	if r.count() != 5 {
		t.Errorf("%d requests: enabling sent something", r.count())
	}
	third := publish(t, c, "t", "a", nil)
	eventually(t, "an attempt after enabling", func() bool { return deliveryOf(t, c, third).Attempts == 1 })
	if got, _ := c.GetEndpoint(ctx, "t", e.ID); got.State != EndpointEnabled || !got.FailingSince.Equal(clock.Now()) {
		t.Errorf("after enabling and failing once: %+v", got)
	}
}

func TestSuccessStopsTheFailureClock(t *testing.T) {
	t.Parallel()
	c, clock := newDeliveryClient(t, Config{DisableAfter: time.Hour})
	var failing atomic.Bool
	failing.Store(true)
	r := newReceiver(t, func(int) (int, string) {
		if failing.Load() {
			return http.StatusInternalServerError, ""
		}
		return http.StatusOK, ""
	})
	e, _ := createAt(t, c, "t", r.URL, AllEvents)
	work(t, c)
	first := publish(t, c, "t", "a", nil)
	eventually(t, "a failure", func() bool { return deliveryOf(t, c, first).Attempts == 1 })
	rescheduled(t, c, first)
	failing.Store(false)
	clock.Advance(5 * time.Second)
	eventually(t, "a success", func() bool { return deliveryOf(t, c, first).Status == "delivered" })
	if got, _ := c.GetEndpoint(t.Context(), "t", e.ID); !got.FailingSince.IsZero() {
		t.Errorf("failing since %v after a success", got.FailingSince)
	}
	failing.Store(true)
	clock.Advance(2 * time.Hour)
	second := publish(t, c, "t", "a", nil)
	eventually(t, "a failure", func() bool { return deliveryOf(t, c, second).Attempts == 1 })
	if got, _ := c.GetEndpoint(t.Context(), "t", e.ID); got.State != EndpointEnabled {
		t.Errorf("disabled by a clock the success should have stopped: %+v", got)
	}
}

func TestGoneDisablesTheEndpoint(t *testing.T) {
	t.Parallel()
	var log disabledLog
	c, _ := newDeliveryClient(t, Config{Hooks: Hooks{OnDisabled: log.hook}})
	r := newReceiver(t, always(http.StatusGone))
	e, _ := createAt(t, c, "t", r.URL, AllEvents)
	work(t, c)
	id := publish(t, c, "t", "a", nil)
	eventually(t, "the delivery to fail", func() bool { return deliveryOf(t, c, id).Status == "failed" })
	if d := deliveryOf(t, c, id); *d.Failure != "gone" || d.Attempts != 1 {
		t.Errorf("delivery = %+v", d)
	}
	if got, _ := c.GetEndpoint(t.Context(), "t", e.ID); got.State != EndpointGone {
		t.Errorf("endpoint state %s, want gone", got.State)
	}
	if told := log.told(); len(told) != 1 || told[0].State != EndpointGone {
		t.Errorf("OnDisabled was told %+v", told)
	}
}

func TestRefusedFailsAtOnce(t *testing.T) {
	t.Parallel()
	public, _ := newDeliveryClient(t, Config{Sender: webhooks.NewSender(webhooks.Options{})})
	r := newReceiver(t, always(http.StatusOK))
	// Stored by a client that allows the address, sent by one that doesn't.
	local, err := New(pool(t), Config{Schema: public.Schema(), Sealer: testSealer{}, Drover: public.drover, Sender: localSender})
	if err != nil {
		t.Fatal(err)
	}
	e, _ := createAt(t, local, "t", r.URL, AllEvents)
	work(t, public)
	id := publish(t, public, "t", "a", nil)
	eventually(t, "the delivery to fail", func() bool { return deliveryOf(t, public, id).Status == "failed" })
	if d := deliveryOf(t, public, id); *d.Failure != "refused" || d.Attempts != 1 || r.count() != 0 {
		t.Errorf("delivery = %+v after %d requests", d, r.count())
	}
	if got, _ := public.GetEndpoint(t.Context(), "t", e.ID); got.State != EndpointEnabled || !got.FailingSince.IsZero() {
		t.Errorf("a refusal counted against the endpoint: %+v", got)
	}
}

func TestDisabledEndpointsQueuedDeliveriesFail(t *testing.T) {
	t.Parallel()
	c, _ := newDeliveryClient(t, Config{})
	r := newReceiver(t, always(http.StatusOK))
	e, _ := createAt(t, c, "t", r.URL, AllEvents)
	id := publish(t, c, "t", "a", nil)
	if _, err := c.DisableEndpoint(t.Context(), "t", e.ID); err != nil {
		t.Fatal(err)
	}
	work(t, c)
	eventually(t, "the delivery to fail", func() bool { return deliveryOf(t, c, id).Status == "failed" })
	if d := deliveryOf(t, c, id); *d.Failure != "endpoint_disabled" || d.Attempts != 0 || r.count() != 0 {
		t.Errorf("delivery = %+v after %d requests", d, r.count())
	}
}

func TestDeletedEndpointsDeliveriesGo(t *testing.T) {
	t.Parallel()
	c, _ := newDeliveryClient(t, Config{})
	r := newReceiver(t, always(http.StatusOK))
	e, _ := createAt(t, c, "t", r.URL, AllEvents)
	id := publish(t, c, "t", "a", nil)
	d := deliveryOf(t, c, id)
	if err := c.DeleteEndpoint(t.Context(), "t", e.ID); err != nil {
		t.Fatal(err)
	}
	work(t, c)
	eventually(t, "the job to finish", func() bool { s, _ := jobOf(t, c, d.ID); return s == "completed" })
	if r.count() != 0 {
		t.Error("a deleted endpoint was sent to")
	}
}

func TestConcurrentFailuresDisableOnce(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	var log disabledLog
	c, _ := newDeliveryClient(t, Config{DisableAfter: time.Hour, Hooks: Hooks{OnDisabled: log.hook}})
	r := newReceiver(t, always(http.StatusInternalServerError))
	e, _ := createAt(t, c, "t", r.URL, AllEvents)
	var ids []MessageID
	for range 8 {
		ids = append(ids, publish(t, c, "t", "a", nil))
	}
	if _, err := pool(t).Exec(ctx, "UPDATE "+c.Schema()+".endpoint SET failing_since = $1", time.Date(2029, 1, 1, 0, 0, 0, 0, time.UTC)); err != nil {
		t.Fatal(err)
	}
	w := drover.NewWorker(c.drover, drover.WorkerConfig{PollInterval: 2 * time.Millisecond, Logger: quiet,
		Supervisor: drover.SupervisorConfig{Interval: 5 * time.Millisecond}})
	c.Register(w, drover.Concurrency(8))
	runCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	done := make(chan error, 1)
	go func() { done <- w.Run(runCtx) }()
	defer func() { cancel(); <-done }()
	for _, id := range ids {
		eventually(t, "every delivery to fail", func() bool { return deliveryOf(t, c, id).Status == "failed" })
	}
	if told := log.told(); len(told) != 1 || told[0].ID != e.ID {
		t.Errorf("OnDisabled was told %d times, want once", len(told))
	}
}

func TestOnDisabledFailureRetriesTheRecord(t *testing.T) {
	t.Parallel()
	log := disabledLog{fail: errors.New("notice queue unavailable")}
	c, clock := newDeliveryClient(t, Config{Hooks: Hooks{OnDisabled: log.hook}})
	r := newReceiver(t, always(http.StatusGone))
	e, _ := createAt(t, c, "t", r.URL, AllEvents)
	work(t, c)
	id := publish(t, c, "t", "a", nil)
	eventually(t, "an attempt", func() bool { return r.count() >= 1 })
	rescheduled(t, c, id)
	if d := deliveryOf(t, c, id); d.Status != "queued" || d.Attempts != 0 {
		t.Errorf("delivery = %+v, want nothing recorded", d)
	}
	if got, _ := c.GetEndpoint(t.Context(), "t", e.ID); got.State != EndpointEnabled {
		t.Errorf("disabled although OnDisabled failed: %+v", got)
	}
	log.mu.Lock()
	log.fail = nil
	log.mu.Unlock()
	clock.Advance(retryLater)
	eventually(t, "the delivery to fail", func() bool { return deliveryOf(t, c, id).Status == "failed" })
	if got, _ := c.GetEndpoint(t.Context(), "t", e.ID); got.State != EndpointGone || len(log.told()) != 1 {
		t.Errorf("endpoint = %+v, told %d", got, len(log.told()))
	}
}

// A run that recorded its attempt but lost its lease before settling is run again: it
// must neither post early nor record twice, nor end the job.
func TestRerunAfterALostLease(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, clock := newDeliveryClient(t, Config{})
	r := newReceiver(t, always(http.StatusInternalServerError))
	createAt(t, c, "t", r.URL, AllEvents)
	id := publish(t, c, "t", "a", nil)
	d := deliveryOf(t, c, id)

	v, err := c.deliver(ctx, d.ID)
	if err != nil || v.kind != retry || v.wait != 5*time.Second {
		t.Fatalf("first run = %+v, %v; want a retry in 5s", v, err)
	}
	clock.Advance(time.Second)
	v, err = c.deliver(ctx, d.ID)
	if err != nil || v.kind != snooze || v.wait != 4*time.Second {
		t.Errorf("an early re-run = %+v, %v; want a snooze until the retry is due", v, err)
	}
	if after := deliveryOf(t, c, id); after.Attempts != 1 || r.count() != 1 {
		t.Errorf("an early re-run: %+v, %d requests", after, r.count())
	}

	// Two runs that both read the delivery before either records: one attempt is kept,
	// and the run that lost looks again rather than ending the job.
	clock.Advance(4 * time.Second)
	row, err := c.queries.DeliveryToAttempt(ctx, c.conn(), dbsqlc.DeliveryToAttemptParams{ID: d.ID, Now: c.clock()})
	if err != nil {
		t.Fatal(err)
	}
	res := webhooks.Result{Outcome: webhooks.Failed, Status: 500, Err: &webhooks.StatusError{Status: 500}}
	a := attempt{delivery: d.ID, endpoint: row.EndpointID, endpointSeen: row.EndpointRevision, n: row.Attempts + 1, started: row.Now, res: res}
	won, err := c.recordAttempt(ctx, a, row.Attempts)
	if err != nil || won.kind != retry {
		t.Fatalf("the first record = %+v, %v", won, err)
	}
	lost, err := c.recordAttempt(ctx, a, row.Attempts)
	if err != nil || lost.kind != snooze || lost.wait != 0 {
		t.Errorf("the second record = %+v, %v; want a snooze to look again", lost, err)
	}
	var attempts int
	if err := pool(t).QueryRow(ctx, "SELECT count(*) FROM "+c.Schema()+".attempt").Scan(&attempts); err != nil || attempts != 2 {
		t.Errorf("%d attempts recorded, %v; want 2", attempts, err)
	}
}

func TestCancelledAttemptRecordsNothing(t *testing.T) {
	t.Parallel()
	c, _ := newDeliveryClient(t, Config{})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	// The worker's context ends while the endpoint is answering.
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// The server notices the client hang up only once the body is read.
		_, _ = io.Copy(io.Discard, r.Body)
		cancel()
		<-r.Context().Done()
	}))
	t.Cleanup(slow.Close)
	createAt(t, c, "t", slow.URL, AllEvents)
	id := publish(t, c, "t", "a", nil)
	d := deliveryOf(t, c, id)
	if _, err := c.deliver(ctx, d.ID); !errors.Is(err, context.Canceled) {
		t.Fatalf("deliver: err = %v, want the cancellation", err)
	}
	if got := deliveryOf(t, c, id); got.Attempts != 0 || got.Status != "queued" {
		t.Errorf("delivery = %+v, want nothing recorded", got)
	}
}

func TestRecordOutlivesTheHandler(t *testing.T) {
	t.Parallel()
	c, _ := newDeliveryClient(t, Config{})
	createAt(t, c, "t", "https://example.com/a", AllEvents)
	id := publish(t, c, "t", "a", nil)
	d := deliveryOf(t, c, id)
	row, err := c.queries.DeliveryToAttempt(t.Context(), c.conn(), dbsqlc.DeliveryToAttemptParams{ID: d.ID, Now: c.clock()})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel() // shutdown, just after the endpoint answered
	a := attempt{delivery: d.ID, endpoint: row.EndpointID, endpointSeen: row.EndpointRevision, n: 1, started: row.Now,
		res: webhooks.Result{Outcome: webhooks.Delivered, Status: 200}}
	if v, err := c.recordAttempt(ctx, a, 0); err != nil || v.kind != done {
		t.Fatalf("recordAttempt = %+v, %v", v, err)
	}
	if got := deliveryOf(t, c, id); got.Status != "delivered" {
		t.Errorf("delivery = %+v, want the answer recorded", got)
	}
}

func TestHandleSettles(t *testing.T) {
	t.Parallel()
	broken := errors.New("key ring unavailable")
	c, _ := newDeliveryClient(t, Config{Sealer: testSealer{failOpen: broken}})
	createAt(t, c, "t", "https://example.com/a", AllEvents)
	d := deliveryOf(t, c, publish(t, c, "t", "a", nil))
	j := &drover.Job[job]{Data: job{Delivery: d.ID}, Attempt: 1}

	var snoozed *drover.SnoozeError
	if err := c.handle(t.Context(), j); !errors.As(err, &snoozed) || snoozed.Delay != retryLater {
		t.Errorf("herald's own error at first: %v, want a %v snooze that counts nothing", err, retryLater)
	}
	j.Attempt = maxUncounted + 2
	if err := c.handle(t.Context(), j); !errors.Is(err, broken) {
		t.Errorf("after %d uncounted snoozes: %v, want the error, counted", maxUncounted, err)
	}
	ctx, cancel := context.WithCancelCause(t.Context())
	cancel(drover.ErrTimeLimit)
	if err := c.handle(ctx, j); !errors.Is(err, drover.ErrTimeLimit) {
		t.Errorf("past the time limit: %v, want it counted", err)
	}
}

func TestAbandonedJobsFailTheirDelivery(t *testing.T) {
	t.Parallel()
	c, _ := newDeliveryClient(t, Config{})
	q, err := c.drover.Queue(t.Context(), c.queue)
	if err != nil || q.Config.DeadLetter != c.abandonedQueue() {
		t.Fatalf("queue = %+v, %v; want its dead letters in %s", q, err, c.abandonedQueue())
	}
	createAt(t, c, "t", "https://example.com/a", AllEvents)
	id := publish(t, c, "t", "a", nil)
	d := deliveryOf(t, c, id)
	if _, err := c.drover.Send(t.Context(), c.abandonedQueue(), job{Delivery: d.ID}); err != nil {
		t.Fatal(err)
	}
	if _, err := pool(t).Exec(t.Context(), "DELETE FROM "+c.drover.Schema()+".job WHERE queue = $1", c.queue); err != nil {
		t.Fatal(err)
	}
	work(t, c)
	eventually(t, "the delivery to fail", func() bool { return deliveryOf(t, c, id).Status == "failed" })
	if got := deliveryOf(t, c, id); *got.Failure != "abandoned" {
		t.Errorf("delivery = %+v", got)
	}
}

func TestFailureClockRestartsAfterAQuietSpell(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, clock := newDeliveryClient(t, Config{DisableAfter: 5 * 24 * time.Hour})
	r := newReceiver(t, always(http.StatusInternalServerError))
	e, _ := createAt(t, c, "t", r.URL, AllEvents)
	// It failed for three days, a week ago.
	if _, err := pool(t).Exec(ctx, "UPDATE "+c.Schema()+".endpoint SET failing_since = $1, last_failed_at = $2",
		clock.Now().Add(-10*24*time.Hour), clock.Now().Add(-7*24*time.Hour)); err != nil {
		t.Fatal(err)
	}
	work(t, c)
	id := publish(t, c, "t", "a", nil)
	eventually(t, "an attempt", func() bool { return deliveryOf(t, c, id).Attempts == 1 })
	got, _ := c.GetEndpoint(ctx, "t", e.ID)
	if got.State != EndpointEnabled || !got.FailingSince.Equal(clock.Now()) {
		t.Errorf("endpoint = %+v, want its clock restarted, not disabled", got)
	}
	if d := deliveryOf(t, c, id); d.Status != "queued" {
		t.Errorf("delivery = %+v, want it retried", d)
	}
}

func TestOutcomesForAnOldURLDontCount(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	var log disabledLog
	c, clock := newDeliveryClient(t, Config{Hooks: Hooks{OnDisabled: log.hook}})
	fresh := newReceiver(t, always(http.StatusOK))
	var e Endpoint
	var moved atomic.Bool
	old := newReceiver(t, func(int) (int, string) {
		// The application moves the endpoint while the old URL is answering.
		if _, err := c.UpdateEndpoint(context.WithoutCancel(ctx), "t", e.ID, EndpointInput{URL: fresh.URL, EventTypes: []EventType{AllEvents}}); err != nil {
			t.Error(err)
		}
		moved.Store(true)
		return http.StatusGone, ""
	})
	e, _ = createAt(t, c, "t", old.URL, AllEvents)
	work(t, c)
	id := publish(t, c, "t", "a", nil)
	eventually(t, "the first attempt", func() bool { return deliveryOf(t, c, id).Attempts == 1 })
	rescheduled(t, c, id)
	got, _ := c.GetEndpoint(ctx, "t", e.ID)
	if !moved.Load() || got.State != EndpointEnabled || len(log.told()) != 0 {
		t.Fatalf("an old URL's 410 disabled the endpoint at its new one: %+v", got)
	}
	clock.Advance(5 * time.Second)
	eventually(t, "delivery to the new URL", func() bool { return deliveryOf(t, c, id).Status == "delivered" })
	if fresh.count() != 1 {
		t.Errorf("the new URL got %d requests", fresh.count())
	}
}

func TestDeleteEndpointWaitsForARecord(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newDeliveryClient(t, Config{})
	e, _ := createAt(t, c, "t", "https://example.com/a", AllEvents)
	d := deliveryOf(t, c, publish(t, c, "t", "a", nil))
	row, err := c.queries.DeliveryToAttempt(ctx, c.conn(), dbsqlc.DeliveryToAttemptParams{ID: d.ID, Now: c.clock()})
	if err != nil {
		t.Fatal(err)
	}
	// A record holds the delivery while the endpoint is deleted, then touches the endpoint.
	tx, err := pool(t).Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	if _, err := c.queries.LockQueuedDelivery(ctx, c.on(tx), dbsqlc.LockQueuedDeliveryParams{ID: d.ID, Now: c.clock()}); err != nil {
		t.Fatal(err)
	}
	deleted := make(chan error, 1)
	go func() { deleted <- c.DeleteEndpoint(context.WithoutCancel(ctx), "t", e.ID) }()
	awaitLockWait(t, c)
	if _, err := c.queries.EndpointFailing(ctx, c.on(tx), dbsqlc.EndpointFailingParams{
		ID: row.EndpointID, Seen: row.EndpointRevision, Now: row.Now, Quiet: time.Hour,
	}); err != nil {
		t.Fatalf("the record: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-deleted; err != nil {
		t.Errorf("DeleteEndpoint: %v", err)
	}
}

func TestPublishHoldsOffADelete(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newDeliveryClient(t, Config{})
	e, _ := createAt(t, c, "t", "https://example.com/a", AllEvents)
	tx, err := pool(t).Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	deleted := make(chan error, 1)
	id, err := c.With(tx).Publish(ctx, "t", "a", func() (any, error) {
		go func() { deleted <- c.DeleteEndpoint(context.WithoutCancel(ctx), "t", e.ID) }()
		awaitLockWait(t, c)
		return nil, nil
	})
	if err != nil {
		t.Fatalf("Publish while the endpoint was being deleted: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-deleted; err != nil {
		t.Errorf("DeleteEndpoint: %v", err)
	}
	if got := deliveriesOf(t, c, id); len(got) != 0 {
		t.Errorf("%d deliveries outlived their endpoint", len(got))
	}
}

// awaitLockWait returns once a session is waiting on a lock in a statement on c's schema.
func awaitLockWait(t testing.TB, c *Client) {
	t.Helper()
	eventually(t, "a lock wait", func() bool {
		var waiting bool
		if err := pool(t).QueryRow(context.Background(), `SELECT EXISTS (
			SELECT FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND strpos(query, $1) > 0
		)`, c.Schema()).Scan(&waiting); err != nil {
			t.Error(err)
			return true
		}
		return waiting
	})
}

func TestDeclareQueueLeavesHeraldTheSchedule(t *testing.T) {
	t.Parallel()
	c, _ := newDeliveryClient(t, Config{Retry: &webhooks.Retry{Schedule: []time.Duration{time.Minute}}})
	q, err := c.drover.Queue(t.Context(), c.queue)
	if err != nil {
		t.Fatal(err)
	}
	if q.Config.MaxAttempts != 2+crashAllowance {
		t.Errorf("drover allows %d attempts, want herald's 2 and %d lost", q.Config.MaxAttempts, crashAllowance)
	}
}

func TestNewURLStartsFailuresAfresh(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, clock := newDeliveryClient(t, Config{})
	e, _ := createAt(t, c, "t", "https://example.com/a", AllEvents)
	if _, err := pool(t).Exec(ctx, "UPDATE "+c.Schema()+".endpoint SET failing_since = $1, last_failed_at = $1", clock.Now()); err != nil {
		t.Fatal(err)
	}
	same, err := c.UpdateEndpoint(ctx, "t", e.ID, EndpointInput{URL: e.URL, Description: "renamed", EventTypes: e.EventTypes})
	if err != nil || !same.FailingSince.Equal(clock.Now()) {
		t.Errorf("a change that kept the URL: %+v, %v; want its failures kept", same, err)
	}
	moved, err := c.UpdateEndpoint(ctx, "t", e.ID, EndpointInput{URL: "https://example.org/b", EventTypes: e.EventTypes})
	if err != nil || !moved.FailingSince.IsZero() {
		t.Errorf("a new URL: %+v, %v; want its failures forgotten", moved, err)
	}
}

func TestSlowRetriesDontRestartTheFailureClock(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, clock := newDeliveryClient(t, Config{Retry: &webhooks.Retry{Schedule: []time.Duration{time.Hour, time.Hour}}, DisableAfter: 90 * time.Minute})
	r := newReceiver(t, always(http.StatusInternalServerError))
	e, _ := createAt(t, c, "t", r.URL, AllEvents)
	work(t, c)
	id := publish(t, c, "t", "a", nil)
	eventually(t, "the first attempt", func() bool { return deliveryOf(t, c, id).Attempts == 1 })
	rescheduled(t, c, id)
	started := clock.Now()
	// The retry runs well after it was due, past the longest wait.
	clock.Advance(time.Hour + 45*time.Minute)
	eventually(t, "the delivery to fail", func() bool { return deliveryOf(t, c, id).Status == "failed" })
	got, _ := c.GetEndpoint(ctx, "t", e.ID)
	if got.State != EndpointFailed || !got.FailingSince.Equal(started) {
		t.Errorf("endpoint = %+v; want disabled with its clock from %v, not restarted", got, started)
	}
}

// drover gives up on a job whose failures reach its queue's limit: the dead-letter copy
// fails the delivery as abandoned.
func TestDroverGivingUpAbandonsTheDelivery(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	broken := errors.New("key ring unavailable")
	c, _ := newDeliveryClient(t, Config{Sealer: testSealer{failOpen: broken}})
	createAt(t, c, "t", "https://example.com/a", AllEvents)
	id := publish(t, c, "t", "a", nil)
	d := deliveryOf(t, c, id)
	q, err := c.drover.Queue(ctx, c.queue)
	if err != nil {
		t.Fatal(err)
	}
	// One failure from the limit, its uncounted waits spent.
	if _, err := pool(t).Exec(ctx, "UPDATE "+c.drover.Schema()+".job SET failures = $1, attempt = $2 WHERE queue = $3",
		q.Config.MaxAttempts-1, q.Config.MaxAttempts+maxUncounted, c.queue); err != nil {
		t.Fatal(err)
	}
	work(t, c)
	eventually(t, "the delivery to be abandoned", func() bool { return deliveryOf(t, c, id).Status == "failed" })
	if got := deliveryOf(t, c, id); *got.Failure != "abandoned" {
		t.Errorf("delivery = %+v", got)
	}
	if state, _ := jobOf(t, c, d.ID); state != "failed" {
		t.Errorf("job %s, want failed", state)
	}
}
