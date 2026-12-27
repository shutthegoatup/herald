package publisher

import (
	"context"
	"encoding/json/v2"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"github.com/shutthegoatup/herald"
	"github.com/shutthegoatup/herald/internal/dbsqlc"
	"github.com/shutthegoatup/herald/internal/storetest"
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

// localSender reaches httptest servers.
var localSender = webhooks.NewSender(webhooks.Options{AllowPrivate: true, AllowHTTP: true})

// noJitter is the spec's schedule exactly, so a test can say when the next attempt is due.
var noJitter = &webhooks.Retry{Jitter: 0}

func newDeliveryClient(t testing.TB, cfg Config) (*Client, *storetest.Clock) {
	t.Helper()
	if cfg.Sender == nil {
		cfg.Sender = localSender
	}
	if cfg.Retry == nil {
		cfg.Retry = noJitter
	}
	if cfg.Logger == nil {
		cfg.Logger = storetest.Quiet
	}
	return newClient(t, cfg)
}

func Eventually(t testing.TB, what string, cond func() bool) {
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
	RunID         uuid.UUID
	Status        string
	Failure       *string
	Attempts      int
	NextAttemptAt time.Time
}

func deliveriesOf(t testing.TB, c *Client, m MessageID) []deliveryRow {
	t.Helper()
	rows, err := storetest.Pool(t).Query(t.Context(), `SELECT id, run_id, status::text, failure::text, attempts, next_attempt_at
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

func publish(t testing.TB, c *Client, tenant herald.Tenant, eventType EventType, data any) MessageID {
	t.Helper()
	id, err := c.Publish(t.Context(), tenant, eventType, func() (any, error) { return data, nil }, PublishOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func createAt(t testing.TB, c *Client, tenant herald.Tenant, url string, types ...EventType) (Endpoint, string) {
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
	if err := pgx.BeginFunc(ctx, storetest.Pool(t), func(tx pgx.Tx) error {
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
	q := c.queue.(*storetest.Queue)
	if got := q.Queued(); len(got) != 2 || !slices.ContainsFunc(deliveriesOf(t, c, id), func(d deliveryRow) bool { return herald.RunID(d.RunID) == got[0] }) {
		t.Errorf("queued %v for the deliveries %v", got, deliveriesOf(t, c, id))
	}

	var body []byte
	if err := storetest.Pool(t).QueryRow(ctx, "SELECT body FROM "+c.Schema()+".message WHERE id = $1", string(id)).Scan(&body); err != nil {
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
	id, err := c.Publish(ctx, "t", "invoice.paid", func() (any, error) { built = true; return nil, nil }, PublishOptions{})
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
		tenant    herald.Tenant
		eventType EventType
		want      error
	}{
		{"", "a", herald.ErrInvalidTenant},
		{"t", AllEvents, ErrInvalidEventType},
		{"t", "a b", ErrInvalidEventType},
	} {
		if _, err := c.Publish(t.Context(), tt.tenant, tt.eventType, build, PublishOptions{}); !errors.Is(err, tt.want) {
			t.Errorf("Publish(%q, %q): err = %v, want %v", tt.tenant, tt.eventType, err, tt.want)
		}
	}
	broken := errors.New("can't build")
	if _, err := c.Publish(t.Context(), "t", "a", func() (any, error) { return nil, broken }, PublishOptions{}); !errors.Is(err, broken) {
		t.Errorf("a failing build: err = %v", err)
	}
	if _, err := c.Publish(t.Context(), "t", "a", func() (any, error) { return make(chan int), nil }, PublishOptions{}); err == nil {
		t.Error("a payload that isn't JSON was published")
	}
}

// A run that recorded its attempt but lost its lease before settling is run again: it
// must neither post early nor record twice, nor end the run.
func TestRerunAfterALostLease(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, clock := newDeliveryClient(t, Config{})
	r := newReceiver(t, always(http.StatusInternalServerError))
	createAt(t, c, "t", r.URL, AllEvents)
	id := publish(t, c, "t", "a", nil)
	d := deliveryOf(t, c, id)

	v, err := c.Attempt(ctx, herald.RunID(d.RunID))
	if err != nil || v.Kind != herald.NextRetry || v.After != 5*time.Second {
		t.Fatalf("first run = %+v, %v; want a retry in 5s", v, err)
	}
	clock.Advance(time.Second)
	v, err = c.Attempt(ctx, herald.RunID(d.RunID))
	if err != nil || v.Kind != herald.NextWait || v.After != 4*time.Second {
		t.Errorf("an early re-run = %+v, %v; want a snooze until the retry is due", v, err)
	}
	if after := deliveryOf(t, c, id); after.Attempts != 1 || r.count() != 1 {
		t.Errorf("an early re-run: %+v, %d requests", after, r.count())
	}

	// Two runs that both read the delivery before either records: one attempt is kept,
	// and the run that lost looks again rather than ending the job.
	clock.Advance(4 * time.Second)
	ticket := prepared(t, c, d.RunID).Ticket
	res := webhooks.Result{Outcome: webhooks.Failed, Status: 500, Err: &webhooks.StatusError{Status: 500}}
	won, err := c.Record(ctx, ticket, res)
	if err != nil || won.Kind != herald.NextRetry {
		t.Fatalf("the first record = %+v, %v", won, err)
	}
	lost, err := c.Record(ctx, ticket, res)
	if err != nil || lost.Kind != herald.NextWait || lost.After != 0 {
		t.Errorf("the second record = %+v, %v; want a snooze to look again", lost, err)
	}
	var attempts int
	if err := storetest.Pool(t).QueryRow(ctx, "SELECT count(*) FROM "+c.Schema()+".attempt").Scan(&attempts); err != nil || attempts != 2 {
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
	if _, err := c.Attempt(ctx, herald.RunID(d.RunID)); !errors.Is(err, context.Canceled) {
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
	ticket := prepared(t, c, d.RunID).Ticket
	ctx, cancel := context.WithCancel(t.Context())
	cancel() // shutdown, just after the endpoint answered
	if v, err := c.Record(ctx, ticket, webhooks.Result{Outcome: webhooks.Delivered, Status: 200}); err != nil || v.Kind != herald.NextDone || v.Err != nil {
		t.Fatalf("Record = %+v, %v", v, err)
	}
	if got := deliveryOf(t, c, id); got.Status != "delivered" {
		t.Errorf("delivery = %+v, want the answer recorded", got)
	}
}

func TestDeleteEndpointWaitsForARecord(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newDeliveryClient(t, Config{})
	e, _ := createAt(t, c, "t", "https://example.com/a", AllEvents)
	d := deliveryOf(t, c, publish(t, c, "t", "a", nil))
	seen := prepared(t, c, d.RunID).Ticket.endpointSeen
	// A record holds the delivery while the endpoint is deleted, then touches the endpoint.
	tx, err := storetest.Pool(t).Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	row, err := c.queries.LockQueuedDelivery(ctx, c.db.On(tx), dbsqlc.LockQueuedDeliveryParams{RunID: d.RunID, Now: c.db.Clock()})
	if err != nil {
		t.Fatal(err)
	}
	deleted := make(chan error, 1)
	go func() { deleted <- c.DeleteEndpoint(context.WithoutCancel(ctx), "t", e.ID) }()
	awaitLockWait(t, c)
	if _, err := c.queries.EndpointFailing(ctx, c.db.On(tx), dbsqlc.EndpointFailingParams{
		ID: row.EndpointID, Seen: seen, Now: row.Now, Quiet: time.Hour,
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
	tx, err := storetest.Pool(t).Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	deleted := make(chan error, 1)
	id, err := c.With(tx).Publish(ctx, "t", "a", func() (any, error) {
		go func() { deleted <- c.DeleteEndpoint(context.WithoutCancel(ctx), "t", e.ID) }()
		awaitLockWait(t, c)
		return nil, nil
	}, PublishOptions{})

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
	storetest.Eventually(t, "a lock wait", func() bool { return lockWaiting(t, c) })
}

// lockWaiting says a statement on the client's schema is waiting for a lock.
func lockWaiting(t testing.TB, c *Client) bool {
	t.Helper()
	var waiting bool
	if err := storetest.Pool(t).QueryRow(context.Background(), `SELECT EXISTS (
		SELECT FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND strpos(query, $1) > 0
	)`, c.Schema()).Scan(&waiting); err != nil {
		t.Error(err)
		return true
	}
	return waiting
}

func TestNewURLStartsFailuresAfresh(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, clock := newDeliveryClient(t, Config{})
	e, _ := createAt(t, c, "t", "https://example.com/a", AllEvents)
	if _, err := storetest.Pool(t).Exec(ctx, "UPDATE "+c.Schema()+".endpoint SET failing_since = $1, last_failed_at = $1", clock.Now()); err != nil {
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

func TestAbandonFailsOnlyQueuedDeliveries(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newDeliveryClient(t, Config{})
	createAt(t, c, "t", "https://example.com/a", AllEvents)
	queued := deliveryOf(t, c, publish(t, c, "t", "a", nil))
	delivered := deliveryOf(t, c, publish(t, c, "t", "a", nil))
	if _, err := storetest.Pool(t).Exec(ctx, "UPDATE "+c.Schema()+".delivery SET status = 'delivered', delivered_at = now() WHERE id = $1", delivered.ID); err != nil {
		t.Fatal(err)
	}
	if err := c.Abandon(ctx, herald.RunID(queued.RunID), herald.RunID(delivered.RunID), herald.RunID(uuid.NewV7())); err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		id        uuid.UUID
		status    string
		abandoned bool
	}{{queued.ID, "failed", true}, {delivered.ID, "delivered", false}} {
		var status string
		var failure *string
		if err := storetest.Pool(t).QueryRow(ctx, "SELECT status::text, failure::text FROM "+c.Schema()+".delivery WHERE id = $1", tt.id).Scan(&status, &failure); err != nil {
			t.Fatal(err)
		}
		if status != tt.status || (failure != nil && *failure == "abandoned") != tt.abandoned {
			t.Errorf("delivery %v: %s %v", tt.id, status, failure)
		}
	}
	if err := c.Abandon(ctx); err != nil {
		t.Errorf("Abandon of nothing: %v", err)
	}
}

func TestMaxAttemptsIsTheScheduleAndOne(t *testing.T) {
	t.Parallel()
	q := &storetest.Queue{}
	for _, tt := range []struct {
		retry *webhooks.Retry
		want  int
	}{{nil, len(webhooks.SpecSchedule()) + 1}, {&webhooks.Retry{Schedule: []time.Duration{time.Second}}, 2}, {&webhooks.Retry{Schedule: []time.Duration{}}, 1}} {
		c, err := New(storetest.NoDB{}, Config{Sealer: testSealer{}, Queue: q, Retry: tt.retry})
		if err != nil {
			t.Fatal(err)
		}
		if got := c.MaxAttempts(); got != tt.want {
			t.Errorf("MaxAttempts with %+v = %d, want %d", tt.retry, got, tt.want)
		}
	}
}

// prepared prepares the run's attempt, failing the test unless there is one to post.
func prepared(t testing.TB, c *Client, run uuid.UUID) Request {
	t.Helper()
	p, err := c.Prepare(t.Context(), herald.RunID(run))
	if err != nil {
		t.Fatal(err)
	}
	if p.Kind != PreparedPost {
		t.Fatalf("Prepare = %+v, want an attempt to post", p)
	}
	return p.Request
}

func TestDetachKeepsTheDeadlineNotTheCancellation(t *testing.T) {
	t.Parallel()
	parent, cancel := context.WithTimeout(context.Background(), time.Second)
	ctx, stop := detach(parent, time.Hour)
	defer stop()
	cancel()
	if ctx.Err() != nil {
		t.Errorf("cancelled with its parent: %v", ctx.Err())
	}
	if got, _ := ctx.Deadline(); got.After(time.Now().Add(time.Second)) {
		t.Errorf("deadline %v: want the parent's, within a second", got)
	}
	ctx, stop = detach(context.Background(), time.Minute)
	defer stop()
	if got, ok := ctx.Deadline(); !ok || got.After(time.Now().Add(time.Minute)) {
		t.Errorf("deadline %v, %v: want at most a minute", got, ok)
	}
}

// An OnDeliveryFailed that fails rolls the abandoning back, for the queue to try again.
func TestOnFailedFailureKeepsTheDeliveryQueued(t *testing.T) {
	t.Parallel()
	c, _ := newDeliveryClient(t, Config{Hooks: Hooks{OnDeliveryFailed: func(context.Context, pgx.Tx, FailedDelivery) error {
		return errors.New("notices unavailable")
	}}})
	createAt(t, c, "t", "https://example.com/a", AllEvents)
	id := publish(t, c, "t", "a", nil)
	if err := c.Abandon(t.Context(), herald.RunID(deliveryOf(t, c, id).RunID)); err == nil {
		t.Error("Abandon with a failing OnDeliveryFailed: no error")
	}
	if d := deliveryOf(t, c, id); d.Status != "queued" {
		t.Errorf("delivery %+v, want still queued", d)
	}
}

// runUntilSettled runs the delivery's run as a queue would, moving the clock on by each
// wait, until the delivery is no longer queued, and says how long that took. It records
// each attempt once, not as Via does, which tries again in real time.
func runUntilSettled(t testing.TB, c *Client, clock *storetest.Clock, id MessageID) time.Duration {
	t.Helper()
	start := clock.Now()
	for range 1000 {
		d := deliveryOf(t, c, id)
		if d.Status != "queued" {
			return clock.Now().Sub(start)
		}
		v, err := attemptOnce(t.Context(), c, herald.RunID(d.RunID))
		switch {
		case err != nil:
			clock.Advance(herald.FaultWait)
		case v.Kind == herald.NextWait || v.Kind == herald.NextRetry:
			clock.Advance(max(v.After, time.Second))
		}
	}
	t.Fatalf("delivery %+v still queued after 1000 runs", deliveryOf(t, c, id))
	return 0
}

type failedLog struct {
	mu    sync.Mutex
	seen  []FailedDelivery
	err   error
	tried int
}

func (l *failedLog) calls() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.tried
}

func (l *failedLog) hook(_ context.Context, _ pgx.Tx, a FailedDelivery) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.tried++
	if l.err != nil {
		return l.err
	}
	l.seen = append(l.seen, a)
	return nil
}

func (l *failedLog) list() []FailedDelivery {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.seen)
}

func attemptOnce(ctx context.Context, c *Client, run herald.RunID) (herald.Next, error) {
	p, err := c.Prepare(ctx, run)
	if err != nil || p.Kind != PreparedPost {
		return p.Next, err
	}
	return c.Record(ctx, p.Request.Ticket, p.Request.Post(ctx, localSender))
}

// An attempt sent and never recorded, as when recording it keeps failing, is sent again
// further and further apart, and abandoned once that has gone on for FaultLimit.
func TestAnUnrecordedSendIsSentLessOftenThenAbandoned(t *testing.T) {
	t.Parallel()
	var told failedLog
	c, clock := newDeliveryClient(t, Config{Hooks: Hooks{
		OnEndpointDisabled: func(context.Context, pgx.Tx, Endpoint) error { return errors.New("notices unavailable") },
		OnDeliveryFailed:   told.hook,
	}})
	r := newReceiver(t, always(http.StatusGone))
	createAt(t, c, "t", r.URL, AllEvents)
	id := publish(t, c, "t", "a", nil)

	took := runUntilSettled(t, c, clock, id)
	if d := deliveryOf(t, c, id); d.Status != "failed" || *d.Failure != "abandoned" || d.Attempts != 0 {
		t.Errorf("delivery %+v, want abandoned, no attempt recorded", d)
	}
	if took < defaultFaultLimit || took > defaultFaultLimit+maxUnrecordedWait+herald.FaultWait {
		t.Errorf("abandoned after %v, want just past %v", took, defaultFaultLimit)
	}
	if n := r.count(); n < 20 || n > 40 {
		t.Errorf("%d requests in %v, want them further apart the longer it went on", n, took)
	}
	if got := told.list(); len(got) != 1 || !errors.Is(got[0].Err, errUnrecorded) {
		t.Errorf("OnDeliveryFailed told %+v, want it once, as never recorded", got)
	}
}

// The fault clock starts at the first fault, not when the delivery was due: one blip
// after a backlog abandons nothing.
func TestOneFaultAfterABacklogAbandonsNothing(t *testing.T) {
	t.Parallel()
	var failing atomic.Bool
	c, clock := newDeliveryClient(t, Config{Hooks: Hooks{StillWanted: func(context.Context, WantedMessage) (bool, error) {
		if failing.Swap(false) {
			return false, errors.New("store unavailable")
		}
		return true, nil
	}}})
	r := newReceiver(t, always(http.StatusOK))
	createAt(t, c, "t", r.URL, AllEvents)
	id := publish(t, c, "t", "a", nil)
	clock.Advance(2 * defaultFaultLimit)
	failing.Store(true)
	if _, err := c.Attempt(t.Context(), herald.RunID(deliveryOf(t, c, id).RunID)); err == nil {
		t.Fatal("the faulted run: no error")
	}
	if d := deliveryOf(t, c, id); d.Status != "queued" {
		t.Fatalf("after one fault, two days late: %+v, want still queued", d)
	}
	runUntilSettled(t, c, clock, id)
	if d := deliveryOf(t, c, id); d.Status != "delivered" || r.count() != 1 {
		t.Errorf("delivery %+v, %d requests, want it delivered once", d, r.count())
	}
}

// A recorded attempt or a resend stops the fault clock, so faults before it never count
// towards FaultLimit after it.
func TestAResendStartsTheFaultClockAfresh(t *testing.T) {
	t.Parallel()
	var failing atomic.Bool
	failing.Store(true)
	c, clock := newDeliveryClient(t, Config{Hooks: Hooks{StillWanted: func(context.Context, WantedMessage) (bool, error) {
		if failing.Load() {
			return false, errors.New("store unavailable")
		}
		return true, nil
	}}})
	e, _ := createAt(t, c, "t", "https://example.com/a", AllEvents)
	id := publish(t, c, "t", "a", nil)
	run := herald.RunID(deliveryOf(t, c, id).RunID)
	if _, err := c.Attempt(t.Context(), run); err == nil {
		t.Fatal("a faulted run: no error")
	}
	clock.Advance(defaultFaultLimit + time.Minute)
	if _, err := c.Attempt(t.Context(), run); err != nil {
		t.Fatal(err)
	}
	if d := deliveryOf(t, c, id); d.Status != "failed" || *d.Failure != "abandoned" {
		t.Fatalf("delivery %+v, want abandoned", d)
	}
	if err := c.Resend(t.Context(), "t", e.ID, id); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Attempt(t.Context(), herald.RunID(deliveryOf(t, c, id).RunID)); err == nil {
		t.Fatal("the resent run's fault: no error")
	}
	if d := deliveryOf(t, c, id); d.Status != "queued" {
		t.Errorf("a resent delivery after one fault: %+v, want still queued", d)
	}
}

// An OnDeliveryFailed that fails on the way to abandoning a delivery for faults rolls it
// back, for the queue to try again.
func TestOnFailedFailureOnAFaultKeepsTheDeliveryQueued(t *testing.T) {
	t.Parallel()
	told := failedLog{err: errors.New("notices unavailable")}
	c, clock := newDeliveryClient(t, Config{Hooks: Hooks{
		StillWanted:      func(context.Context, WantedMessage) (bool, error) { return false, errors.New("store unavailable") },
		OnDeliveryFailed: told.hook,
	}})
	createAt(t, c, "t", "https://example.com/a", AllEvents)
	id := publish(t, c, "t", "a", nil)
	run := herald.RunID(deliveryOf(t, c, id).RunID)
	for range 2 {
		if _, err := c.Attempt(t.Context(), run); err == nil {
			t.Fatal("a faulted run: no error")
		}
		clock.Advance(defaultFaultLimit + time.Minute)
	}
	if d := deliveryOf(t, c, id); d.Status != "queued" || len(told.list()) != 0 || told.calls() != 1 {
		t.Errorf("delivery %+v, OnDeliveryFailed called %d times; want still queued, the hook tried once", d, told.calls())
	}
}

// Faults that keep coming, each run, are held to FaultLimit from the first.
func TestFaultsThatKeepComingAreAbandoned(t *testing.T) {
	t.Parallel()
	c, clock := newDeliveryClient(t, Config{FaultLimit: time.Hour, Hooks: Hooks{
		StillWanted: func(context.Context, WantedMessage) (bool, error) { return false, errors.New("store unavailable") },
	}})
	createAt(t, c, "t", "https://example.com/a", AllEvents)
	id := publish(t, c, "t", "a", nil)
	took := runUntilSettled(t, c, clock, id)
	if d := deliveryOf(t, c, id); *d.Failure != "abandoned" || took > time.Hour+herald.FaultWait {
		t.Errorf("delivery %+v after %v, want abandoned just past an hour", d, took)
	}
}

// One run's OnDeliveryFailed failing holds up none of the others Abandon is given.
func TestAbandonAbandonsEachRunAlone(t *testing.T) {
	t.Parallel()
	var poisoned MessageID
	c, _ := newDeliveryClient(t, Config{Hooks: Hooks{OnDeliveryFailed: func(_ context.Context, _ pgx.Tx, a FailedDelivery) error {
		if a.Message == poisoned {
			return errors.New("no such tenant")
		}
		return nil
	}}})
	createAt(t, c, "t", "https://example.com/a", AllEvents)
	poisoned = publish(t, c, "t", "a", nil)
	fine := publish(t, c, "t", "a", nil)
	if err := c.Abandon(t.Context(), herald.RunID(deliveryOf(t, c, poisoned).RunID), herald.RunID(deliveryOf(t, c, fine).RunID)); err == nil {
		t.Error("Abandon: no error for the run whose hook failed")
	}
	if p, f := deliveryOf(t, c, poisoned), deliveryOf(t, c, fine); p.Status != "queued" || f.Status != "failed" {
		t.Errorf("deliveries %s and %s, want the poisoned queued and the other abandoned", p.Status, f.Status)
	}
}

// A fault that is the run's own deadline, as a hung StillWanted, still starts the fault
// clock and still abandons: what it writes outlives the run.
func TestAFaultAtTheDeadlineStillCounts(t *testing.T) {
	t.Parallel()
	c, clock := newDeliveryClient(t, Config{Hooks: Hooks{StillWanted: func(ctx context.Context, _ WantedMessage) (bool, error) {
		<-ctx.Done()
		return false, ctx.Err()
	}}})
	createAt(t, c, "t", "https://example.com/a", AllEvents)
	id := publish(t, c, "t", "a", nil)
	run := herald.RunID(deliveryOf(t, c, id).RunID)
	attempt := func() error {
		ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond) // past reading the delivery, to the hook
		defer cancel()
		_, err := c.Attempt(ctx, run)
		return err
	}
	if err := attempt(); err == nil {
		t.Fatal("a run past its deadline: no error")
	}
	clock.Advance(defaultFaultLimit + time.Minute)
	if err := attempt(); err != nil {
		t.Fatalf("the run past FaultLimit: %v, want the delivery abandoned", err)
	}
	if d := deliveryOf(t, c, id); d.Status != "failed" || *d.Failure != "abandoned" {
		t.Errorf("delivery %+v, want abandoned", d)
	}
}

// A send dropped once after a long outage, as an expired Request, is sent again after
// FaultWait, not after a wait as long as the outage.
func TestOneUnrecordedSendAfterAnOutageIsSentSoon(t *testing.T) {
	t.Parallel()
	var failing atomic.Bool
	failing.Store(true)
	c, clock := newDeliveryClient(t, Config{Hooks: Hooks{StillWanted: func(context.Context, WantedMessage) (bool, error) {
		if failing.Load() {
			return false, errors.New("store unavailable")
		}
		return true, nil
	}}})
	r := newReceiver(t, always(http.StatusOK))
	createAt(t, c, "t", r.URL, AllEvents)
	id := publish(t, c, "t", "a", nil)
	run := herald.RunID(deliveryOf(t, c, id).RunID)
	if _, err := c.Prepare(t.Context(), run); err == nil {
		t.Fatal("a faulted run: no error")
	}
	clock.Advance(23 * time.Hour)
	failing.Store(false)
	if p, err := c.Prepare(t.Context(), run); err != nil || p.Kind != PreparedPost {
		t.Fatalf("after the outage: %+v, %v; want a request, then dropped", p, err)
	}
	p, err := c.Prepare(t.Context(), run)
	if err != nil || p.Kind != PreparedSettled || p.Next.Kind != herald.NextWait || p.Next.After != herald.FaultWait {
		t.Errorf("after one dropped request: %+v, %v; want to send again after %v", p, err, herald.FaultWait)
	}
	took := runUntilSettled(t, c, clock, id)
	if d := deliveryOf(t, c, id); d.Status != "delivered" || took > time.Minute {
		t.Errorf("delivery %+v after %v more, want it delivered within a minute", d, took)
	}
}

// A recorded attempt stops the fault clock: faults before it don't count after it.
func TestARecordedAttemptStopsTheFaultClock(t *testing.T) {
	t.Parallel()
	var failing atomic.Bool
	failing.Store(true)
	c, clock := newDeliveryClient(t, Config{Hooks: Hooks{StillWanted: func(context.Context, WantedMessage) (bool, error) {
		if failing.Load() {
			return false, errors.New("store unavailable")
		}
		return true, nil
	}}})
	r := newReceiver(t, always(http.StatusInternalServerError))
	createAt(t, c, "t", r.URL, AllEvents)
	id := publish(t, c, "t", "a", nil)
	run := herald.RunID(deliveryOf(t, c, id).RunID)
	if _, err := attemptOnce(t.Context(), c, run); err == nil {
		t.Fatal("a faulted run: no error")
	}
	failing.Store(false)
	if v, err := attemptOnce(t.Context(), c, run); err != nil || v.Kind != herald.NextRetry {
		t.Fatalf("the recorded attempt: %+v, %v; want a retry", v, err)
	}
	failing.Store(true)
	clock.Advance(defaultFaultLimit + time.Minute)
	if _, err := attemptOnce(t.Context(), c, run); err == nil {
		t.Fatal("a faulted run: no error")
	}
	if d := deliveryOf(t, c, id); d.Status != "queued" {
		t.Errorf("one fault after a recorded attempt a day ago: %+v, want still queued", d)
	}
}

func faultingSince(t testing.TB, c *Client, id MessageID) *time.Time {
	t.Helper()
	var since *time.Time
	if err := storetest.Pool(t).QueryRow(t.Context(), "SELECT faulting_since FROM "+c.Schema()+".delivery WHERE message_id = $1", string(id)).Scan(&since); err != nil {
		t.Fatal(err)
	}
	return since
}

// A run stopped mid-fault, as a worker shutting down, is no fault: it starts no clock and
// abandons nothing, even past FaultLimit.
func TestAStoppedRunIsNoFault(t *testing.T) {
	t.Parallel()
	var hang atomic.Bool
	c, clock := newDeliveryClient(t, Config{Hooks: Hooks{StillWanted: func(ctx context.Context, _ WantedMessage) (bool, error) {
		if hang.Load() {
			<-ctx.Done()
			return false, ctx.Err()
		}
		return false, errors.New("store unavailable")
	}}})
	createAt(t, c, "t", "https://example.com/a", AllEvents)
	id := publish(t, c, "t", "a", nil)
	run := herald.RunID(deliveryOf(t, c, id).RunID)
	stopped := func() {
		ctx, stop := context.WithCancel(t.Context())
		time.AfterFunc(10*time.Millisecond, stop)
		if _, err := c.Attempt(ctx, run); err == nil {
			t.Fatal("a stopped run: no error")
		}
	}
	hang.Store(true)
	stopped()
	if since := faultingSince(t, c, id); since != nil {
		t.Errorf("a stopped run started the fault clock at %v", since)
	}
	hang.Store(false)
	if _, err := c.Attempt(t.Context(), run); err == nil {
		t.Fatal("a faulted run: no error")
	}
	clock.Advance(defaultFaultLimit + time.Minute)
	hang.Store(true)
	stopped()
	if d := deliveryOf(t, c, id); d.Status != "queued" {
		t.Errorf("a run stopped past FaultLimit: %+v, want still queued", d)
	}
}

// Failing to record a delivery as unwanted, as at the run's deadline, is a fault, held to
// FaultLimit like any other.
func TestFailingToRecordUnwantedIsAFault(t *testing.T) {
	t.Parallel()
	c, clock := newDeliveryClient(t, Config{Hooks: Hooks{StillWanted: func(ctx context.Context, _ WantedMessage) (bool, error) {
		<-ctx.Done()
		return false, nil
	}}})
	createAt(t, c, "t", "https://example.com/a", AllEvents)
	id := publish(t, c, "t", "a", nil)
	run := herald.RunID(deliveryOf(t, c, id).RunID)
	attempt := func() error {
		ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond) // past reading the delivery, to the hook
		defer cancel()
		_, err := c.Attempt(ctx, run)
		return err
	}
	if err := attempt(); err == nil {
		t.Fatal("recording unwanted past the deadline: no error")
	}
	clock.Advance(defaultFaultLimit + time.Minute)
	if err := attempt(); err != nil {
		t.Fatalf("the run past FaultLimit: %v, want the delivery abandoned", err)
	}
	if d := deliveryOf(t, c, id); d.Status != "failed" || *d.Failure != "abandoned" {
		t.Errorf("delivery %+v, want abandoned", d)
	}
}

// A run superseded while it prepares, its delivery abandoned and resent, sends nothing and
// leaves no mark on the resent run.
func TestASupersededRunMarksNothing(t *testing.T) {
	t.Parallel()
	var c *Client
	var once sync.Once
	var e Endpoint
	var id MessageID
	c, _ = newDeliveryClient(t, Config{Hooks: Hooks{StillWanted: func(ctx context.Context, _ WantedMessage) (bool, error) {
		var err error
		once.Do(func() {
			if err = c.Abandon(ctx, herald.RunID(deliveryOf(t, c, id).RunID)); err == nil {
				err = c.Resend(ctx, "t", e.ID, id)
			}
		})
		return true, err
	}}})
	e, _ = createAt(t, c, "t", "https://example.com/a", AllEvents)
	id = publish(t, c, "t", "a", nil)
	old := herald.RunID(deliveryOf(t, c, id).RunID)
	if p, err := c.Prepare(t.Context(), old); err != nil || p.Kind != PreparedSettled {
		t.Fatalf("the superseded run: %+v, %v; want nothing to send", p, err)
	}
	if p, err := c.Prepare(t.Context(), herald.RunID(deliveryOf(t, c, id).RunID)); err != nil || p.Kind != PreparedPost {
		t.Errorf("the resent run: %+v, %v; want a request", p, err)
	}
}

// A recorded attempt starts the count of unrecorded sends afresh: one dropped after it is
// sent again after FaultWait.
func TestARecordedAttemptResetsUnrecordedSends(t *testing.T) {
	t.Parallel()
	c, clock := newDeliveryClient(t, Config{})
	r := newReceiver(t, always(http.StatusInternalServerError))
	createAt(t, c, "t", r.URL, AllEvents)
	id := publish(t, c, "t", "a", nil)
	run := herald.RunID(deliveryOf(t, c, id).RunID)
	drop := func() {
		t.Helper()
		for {
			p, err := c.Prepare(t.Context(), run)
			if err != nil {
				t.Fatal(err)
			}
			if p.Kind == PreparedPost {
				return
			}
			clock.Advance(max(p.Next.After, time.Second))
		}
	}
	for range 3 {
		drop()
	}
	clock.Advance(maxUnrecordedWait)
	if v, err := attemptOnce(t.Context(), c, run); err != nil || v.Kind != herald.NextRetry {
		t.Fatalf("the recorded attempt: %+v, %v; want a retry", v, err)
	}
	clock.Advance(time.Hour)
	drop()
	if p, err := c.Prepare(t.Context(), run); err != nil || p.Next.Kind != herald.NextWait || p.Next.After != herald.FaultWait {
		t.Errorf("after one dropped send since a recorded attempt: %+v, %v; want to wait %v", p, err, herald.FaultWait)
	}
}

func TestQuietForAllowsForFaultLimit(t *testing.T) {
	t.Parallel()
	r := webhooks.Retry{Schedule: []time.Duration{time.Hour}}
	if got, want := quietFor(r, 24*time.Hour), 2*time.Hour+time.Hour+2*maxHold+24*time.Hour; got != want {
		t.Errorf("quietFor = %v, want %v", got, want)
	}
	if got, want := quietFor(r, -1), 3*time.Hour+2*maxHold; got != want {
		t.Errorf("quietFor never abandoning = %v, want %v", got, want)
	}
}

type endpointLog struct {
	mu   sync.Mutex
	seen []Endpoint
	err  error
}

func (l *endpointLog) hook(_ context.Context, _ pgx.Tx, e Endpoint) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.err != nil {
		return l.err
	}
	l.seen = append(l.seen, e)
	return nil
}

func (l *endpointLog) len() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.seen)
}

// The application is told when an endpoint begins failing, once a spell, of each
// delivery that fails for good and why, and when the endpoint recovers.
func TestTheApplicationIsToldOfFailures(t *testing.T) {
	t.Parallel()
	var failing, recovered endpointLog
	var failed failedLog
	c, clock := newDeliveryClient(t, Config{
		Retry: &webhooks.Retry{Schedule: []time.Duration{}},
		Hooks: Hooks{OnEndpointFailing: failing.hook, OnEndpointRecovered: recovered.hook, OnDeliveryFailed: failed.hook},
	})
	r := newReceiver(t, func(n int) (int, string) {
		if n <= 3 {
			return http.StatusInternalServerError, ""
		}
		return http.StatusOK, ""
	})
	e, _ := createAt(t, c, "t", r.URL, AllEvents)
	send := func() MessageID {
		t.Helper()
		id := publish(t, c, "t", "a", nil)
		if _, err := attemptOnce(t.Context(), c, herald.RunID(deliveryOf(t, c, id).RunID)); err != nil {
			t.Fatal(err)
		}
		return id
	}
	first := send()
	send()
	if failing.len() != 1 || failing.seen[0].ID != e.ID || failing.seen[0].FailingSince.IsZero() {
		t.Errorf("after two failures, OnEndpointFailing told %+v, want the endpoint once, failing", failing.seen)
	}
	if got := failed.list(); len(got) != 2 || got[0].Message != first || got[0].Failure != DeliveryFailureExhausted || got[0].Err == nil {
		t.Errorf("OnDeliveryFailed told %+v, want both deliveries, exhausted, with why", got)
	}
	clock.Advance(quietFor(c.retry, c.faultLimit) + time.Minute)
	send()
	if failing.len() != 2 {
		t.Errorf("a failure after going quiet: OnEndpointFailing told %d times, want a second spell", failing.len())
	}
	if recovered.len() != 0 {
		t.Fatalf("OnEndpointRecovered told %+v before any success", recovered.seen)
	}
	send()
	send()
	if recovered.len() != 1 || recovered.seen[0].ID != e.ID || !recovered.seen[0].FailingSince.IsZero() {
		t.Errorf("OnEndpointRecovered told %+v, want the endpoint once, no longer failing", recovered.seen)
	}
}

// OnDeliveryFailed is told why a delivery failed, a test message's among them: here
// unwanted, gone, abandoned and to a disabled endpoint. Exhausted is in
// TestTheApplicationIsToldOfFailures.
func TestOnFailedSaysWhy(t *testing.T) {
	t.Parallel()
	var failed failedLog
	var unwanted atomic.Value
	c, _ := newDeliveryClient(t, Config{Hooks: Hooks{
		OnDeliveryFailed: failed.hook,
		StillWanted:      func(_ context.Context, m WantedMessage) (bool, error) { return m.ID != unwanted.Load(), nil },
	}})
	r := newReceiver(t, always(http.StatusGone))
	e, _ := createAt(t, c, "t", r.URL, AllEvents)
	run := func(id MessageID) {
		t.Helper()
		if _, err := attemptOnce(t.Context(), c, herald.RunID(deliveryOf(t, c, id).RunID)); err != nil {
			t.Fatal(err)
		}
	}
	u := publish(t, c, "t", "a", nil)
	unwanted.Store(u)
	run(u)
	gone, err := c.SendTest(t.Context(), "t", e.ID, "a", nil)
	if err != nil {
		t.Fatal(err)
	}
	run(gone)
	abandoned, err := c.SendTest(t.Context(), "t", e.ID, "a", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Abandon(t.Context(), herald.RunID(deliveryOf(t, c, abandoned).RunID)); err != nil {
		t.Fatal(err)
	}
	disabled := publish(t, c, "t", "a", nil)
	if _, err := c.DisableEndpoint(t.Context(), "t", e.ID); err != nil {
		t.Fatal(err)
	}
	run(disabled)
	type why struct {
		message MessageID
		failure DeliveryFailure
		test    bool
	}
	var got []why
	for _, f := range failed.list() {
		got = append(got, why{f.Message, f.Failure, f.Test})
	}
	want := []why{{u, DeliveryFailureUnwanted, false}, {gone, DeliveryFailureGone, true}, {abandoned, DeliveryFailureAbandoned, true}, {disabled, DeliveryFailureEndpointDisabled, false}}
	if !slices.Equal(got, want) {
		t.Errorf("OnDeliveryFailed told %+v, want %+v", got, want)
	}
}

// OnEndpointFailing or OnEndpointRecovered failing rolls the attempt's record back, for it
// to be made again.
func TestEndpointHookFailuresRollTheRecordBack(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name   string
		status int
		hooks  func(*endpointLog) Hooks
	}{
		{"OnEndpointFailing", http.StatusInternalServerError, func(l *endpointLog) Hooks { return Hooks{OnEndpointFailing: l.hook} }},
		{"OnEndpointRecovered", http.StatusOK, func(l *endpointLog) Hooks { return Hooks{OnEndpointRecovered: l.hook} }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			l := &endpointLog{err: errors.New("notices unavailable")}
			c, _ := newDeliveryClient(t, Config{Hooks: tt.hooks(l)})
			r := newReceiver(t, always(tt.status))
			e, _ := createAt(t, c, "t", r.URL, AllEvents)
			if tt.status == http.StatusOK { // failing, to recover
				if _, err := storetest.Pool(t).Exec(t.Context(), "UPDATE "+c.Schema()+".endpoint SET failing_since = now(), last_failed_at = now() WHERE id = $1", e.ID); err != nil {
					t.Fatal(err)
				}
			}
			id := publish(t, c, "t", "a", nil)
			if _, err := attemptOnce(t.Context(), c, herald.RunID(deliveryOf(t, c, id).RunID)); err == nil {
				t.Error("no error from the attempt whose hook failed")
			}
			if d := deliveryOf(t, c, id); d.Status != "queued" || d.Attempts != 0 {
				t.Errorf("delivery %+v, want nothing recorded", d)
			}
		})
	}
}
