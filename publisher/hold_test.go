package publisher

import (
	"net/http"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/shutthegoatup/herald"
	"github.com/shutthegoatup/herald/internal/storetest"
	"github.com/shutthegoatup/herald/webhooks"
)

func endpointOf(t testing.TB, c *Client, id EndpointID) Endpoint {
	t.Helper()
	e, err := c.GetEndpoint(t.Context(), "t", id)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

// prepareAll prepares a POST of each delivery before any is answered, as concurrent
// workers would.
func prepareAll(t testing.TB, c *Client, ids ...MessageID) []Request {
	t.Helper()
	var out []Request
	for _, id := range ids {
		out = append(out, prepared(t, c, deliveryOf(t, c, id).RunID))
	}
	return out
}

func postAndRecord(t testing.TB, c *Client, r Request) herald.Next {
	t.Helper()
	v, err := c.Record(t.Context(), r.Ticket, r.Post(t.Context(), localSender))
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func TestA429HoldsTheEndpointWithoutFailingIt(t *testing.T) {
	t.Parallel()
	var failing endpointLog
	c, clock := newDeliveryClient(t, Config{Hooks: Hooks{OnEndpointFailing: failing.hook}})
	r := newReceiver(t, func(n int) (int, string) {
		if n == 1 {
			return http.StatusTooManyRequests, "120"
		}
		return http.StatusOK, ""
	})
	e, _ := createAt(t, c, "t", r.URL, AllEvents)
	first, second := publish(t, c, "t", "a", nil), publish(t, c, "t", "a", nil)
	start := clock.Now()
	if v, err := attemptOnce(t.Context(), c, herald.RunID(deliveryOf(t, c, first).RunID)); err != nil || v.Kind != herald.NextRetry || v.After != 2*time.Minute {
		t.Fatalf("the 429: %+v, %v; want a retry after Retry-After's 2 minutes", v, err)
	}
	got := endpointOf(t, c, e.ID)
	if !got.HeldUntil.Equal(start.Add(2*time.Minute)) || !got.FailingSince.IsZero() || failing.len() != 0 {
		t.Errorf("after a 429: %+v, OnEndpointFailing told %d times; want held 2 minutes, not failing", got, failing.len())
	}
	clock.Advance(time.Minute)
	v, err := attemptOnce(t.Context(), c, herald.RunID(deliveryOf(t, c, second).RunID))
	if err != nil || v.Kind != herald.NextWait || v.After < time.Minute || v.After >= 2*time.Minute {
		t.Errorf("another delivery while held: %+v, %v; want to wait the minute left, and up to as long again", v, err)
	}
	if d := deliveryOf(t, c, second); r.count() != 1 || d.Attempts != 0 {
		t.Errorf("%d requests, %+v; want the held delivery unsent and uncounted", r.count(), d)
	}
	clock.Advance(v.After)
	if v, err := attemptOnce(t.Context(), c, herald.RunID(deliveryOf(t, c, second).RunID)); err != nil || v.Kind != herald.NextDone {
		t.Errorf("after the hold: %+v, %v; want delivered", v, err)
	}
}

func TestThrottlingHoldsTheEndpointAndStillCounts(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name       string
		status     int
		retryAfter string
		hold       time.Duration
	}{
		{"502 without Retry-After", http.StatusBadGateway, "", throttleHold},
		{"504 without Retry-After", http.StatusGatewayTimeout, "", throttleHold},
		{"503 with Retry-After", http.StatusServiceUnavailable, "300", 5 * time.Minute},
		{"502 asking for a day", http.StatusBadGateway, strconv.Itoa(24 * 60 * 60), maxHold},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			c, clock := newDeliveryClient(t, Config{})
			r := newReceiver(t, func(int) (int, string) { return tt.status, tt.retryAfter })
			e, _ := createAt(t, c, "t", r.URL, AllEvents)
			id := publish(t, c, "t", "a", nil)
			if _, err := attemptOnce(t.Context(), c, herald.RunID(deliveryOf(t, c, id).RunID)); err != nil {
				t.Fatal(err)
			}
			got := endpointOf(t, c, e.ID)
			if !got.HeldUntil.Equal(clock.Now().Add(tt.hold)) || got.FailingSince.IsZero() {
				t.Errorf("%+v; want held for %v, and failing", got, tt.hold)
			}
		})
	}
}

func TestAFailureWithoutRetryAfterHoldsNothing(t *testing.T) {
	t.Parallel()
	c, _ := newDeliveryClient(t, Config{})
	r := newReceiver(t, always(http.StatusInternalServerError))
	e, _ := createAt(t, c, "t", r.URL, AllEvents)
	id := publish(t, c, "t", "a", nil)
	if _, err := attemptOnce(t.Context(), c, herald.RunID(deliveryOf(t, c, id).RunID)); err != nil {
		t.Fatal(err)
	}
	if got := endpointOf(t, c, e.ID); !got.HeldUntil.IsZero() {
		t.Errorf("held until %v after a 500", got.HeldUntil)
	}
}

// Answers to attempts in flight together: a shorter hold and a success after the longest
// leave it as it is.
func TestLaterAnswersNeitherShortenNorEndAHold(t *testing.T) {
	t.Parallel()
	c, clock := newDeliveryClient(t, Config{})
	r := newReceiver(t, func(n int) (int, string) {
		switch n {
		case 1:
			return http.StatusTooManyRequests, "600"
		case 2:
			return http.StatusTooManyRequests, "60"
		}
		return http.StatusOK, ""
	})
	e, _ := createAt(t, c, "t", r.URL, AllEvents)
	requests := prepareAll(t, c, publish(t, c, "t", "a", nil), publish(t, c, "t", "a", nil), publish(t, c, "t", "a", nil))
	for _, req := range requests {
		postAndRecord(t, c, req)
	}
	if got := endpointOf(t, c, e.ID); !got.HeldUntil.Equal(clock.Now().Add(10 * time.Minute)) {
		t.Errorf("held until %v, want the first answer's 10 minutes", got.HeldUntil)
	}
}

func TestTestMessagesNeitherHoldNorWait(t *testing.T) {
	t.Parallel()
	c, clock := newDeliveryClient(t, Config{})
	r := newReceiver(t, func(int) (int, string) { return http.StatusTooManyRequests, "120" })
	e, _ := createAt(t, c, "t", r.URL, AllEvents)
	test := func() {
		t.Helper()
		id, err := c.SendTest(t.Context(), "t", e.ID, "a", nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := attemptOnce(t.Context(), c, herald.RunID(deliveryOf(t, c, id).RunID)); err != nil {
			t.Fatal(err)
		}
	}
	test()
	if got := endpointOf(t, c, e.ID); !got.HeldUntil.IsZero() {
		t.Errorf("a test message's 429 held the endpoint until %v", got.HeldUntil)
	}
	if _, err := attemptOnce(t.Context(), c, herald.RunID(deliveryOf(t, c, publish(t, c, "t", "a", nil)).RunID)); err != nil {
		t.Fatal(err)
	}
	if got := endpointOf(t, c, e.ID); !got.HeldUntil.After(clock.Now()) {
		t.Fatalf("held until %v, want the endpoint held", got.HeldUntil)
	}
	test()
	if r.count() != 3 {
		t.Errorf("%d requests, want the test message sent while the endpoint was held", r.count())
	}
}

func TestANewURLEndsAHold(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, clock := newDeliveryClient(t, Config{})
	e, _ := createAt(t, c, "t", "https://example.com/a", AllEvents)
	if _, err := storetest.Pool(t).Exec(ctx, "UPDATE "+c.Schema()+".endpoint SET held_until = $1, holds = 3", clock.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	same, err := c.UpdateEndpoint(ctx, "t", e.ID, EndpointInput{URL: e.URL, Description: "renamed", EventTypes: e.EventTypes})
	if err != nil || !same.HeldUntil.Equal(clock.Now().Add(time.Hour)) {
		t.Errorf("a change that kept the URL: %+v, %v; want it held still", same, err)
	}
	moved, err := c.UpdateEndpoint(ctx, "t", e.ID, EndpointInput{URL: "https://example.org/b", EventTypes: e.EventTypes})
	if err != nil || !moved.HeldUntil.IsZero() {
		t.Errorf("a new URL: %+v, %v; want it no longer held", moved, err)
	}
	var holds int
	if err := storetest.Pool(t).QueryRow(ctx, "SELECT holds FROM "+c.Schema()+".endpoint").Scan(&holds); err != nil || holds != 0 {
		t.Errorf("%d holds at a new URL, %v; want them forgotten", holds, err)
	}
}

func TestAnOldURLsAnswerHoldsNothing(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newDeliveryClient(t, Config{})
	r := newReceiver(t, func(int) (int, string) { return http.StatusTooManyRequests, "120" })
	e, _ := createAt(t, c, "t", r.URL, AllEvents)
	req := prepareAll(t, c, publish(t, c, "t", "a", nil))[0]
	if _, err := c.UpdateEndpoint(ctx, "t", e.ID, EndpointInput{URL: r.URL + "/new", EventTypes: e.EventTypes}); err != nil {
		t.Fatal(err)
	}
	postAndRecord(t, c, req)
	if got := endpointOf(t, c, e.ID); !got.HeldUntil.IsZero() {
		t.Errorf("the old URL's 429 held the new one until %v", got.HeldUntil)
	}
}

// An endpoint that answers 429 for ever is never disabled; its deliveries exhaust their
// schedule as any other's.
func TestA429ForEverExhaustsButNeverDisables(t *testing.T) {
	t.Parallel()
	var failed failedLog
	c, clock := newDeliveryClient(t, Config{
		DisableAfter: time.Hour,
		Retry:        &webhooks.Retry{Schedule: []time.Duration{time.Hour, time.Hour, time.Hour}},
		Hooks:        Hooks{OnDeliveryFailed: failed.hook},
	})
	r := newReceiver(t, always(http.StatusTooManyRequests))
	e, _ := createAt(t, c, "t", r.URL, AllEvents)
	runUntilSettled(t, c, clock, publish(t, c, "t", "a", nil))
	if got := endpointOf(t, c, e.ID); got.State != EndpointEnabled || !got.FailingSince.IsZero() {
		t.Errorf("%+v after 3 hours of 429s; want enabled and not failing", got)
	}
	if got := failed.list(); len(got) != 1 || got[0].Failure != DeliveryFailureExhausted || r.count() != 4 {
		t.Errorf("OnDeliveryFailed told %+v after %d requests; want exhausted after 4", got, r.count())
	}
}

// A backlog sent to an endpoint that takes so many a minute, and throttles the rest until
// the next, is delivered, its retries spent sparingly, as a queue would run it.
func TestABacklogIsDeliveredToAThrottledEndpoint(t *testing.T) {
	t.Parallel()
	c, clock := newDeliveryClient(t, Config{DisableAfter: time.Minute})
	const perMinute, backlog = 10, 60
	var window time.Time
	taken, throttled := 0, 0
	r := newReceiver(t, func(int) (int, string) {
		now := clock.Now()
		if w := now.Truncate(time.Minute); !w.Equal(window) {
			window, taken = w, 0
		}
		if taken == perMinute {
			throttled++
			return http.StatusTooManyRequests, strconv.Itoa(int(window.Add(time.Minute).Sub(now).Seconds()) + 1)
		}
		taken++
		return http.StatusOK, ""
	})
	e, _ := createAt(t, c, "t", r.URL, AllEvents)
	type run struct {
		id herald.RunID
		at time.Time
	}
	var runs []run
	for range backlog {
		runs = append(runs, run{herald.RunID(deliveryOf(t, c, publish(t, c, "t", "a", nil)).RunID), clock.Now()})
	}
	// Workers take what is due within the second, together: each prepares before any posts.
	const workers = 20
	for len(runs) > 0 {
		slices.SortStableFunc(runs, func(a, b run) int { return a.at.Compare(b.at) })
		if wait := runs[0].at.Sub(clock.Now()); wait > 0 {
			clock.Advance(wait)
		}
		n := 0
		for n < min(workers, len(runs)) && runs[n].at.Before(clock.Now().Add(time.Second)) {
			n++
		}
		taken := make([]Prepared, n)
		for i := range taken {
			p, err := c.Prepare(t.Context(), runs[i].id)
			if err != nil {
				t.Fatal(err)
			}
			taken[i] = p
		}
		var left []run
		for i, p := range taken {
			v := p.Next
			if p.Kind == PreparedPost {
				v = postAndRecord(t, c, p.Request)
			}
			if v.Kind != herald.NextDone {
				left = append(left, run{runs[i].id, clock.Now().Add(v.After)})
			}
		}
		runs = append(left, runs[n:]...)
	}
	var delivered int
	if err := storetest.Pool(t).QueryRow(t.Context(), "SELECT count(*) FROM "+c.Schema()+".delivery WHERE status = 'delivered'").Scan(&delivered); err != nil {
		t.Fatal(err)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	// The first burst's 10 over the limit, and a few as each minute's hold ends: 40 if all
	// the held come back at once.
	const mostThrottled = 30
	t.Logf("%d delivered with %d throttled answers", delivered, throttled)
	if delivered != backlog || throttled > mostThrottled {
		t.Errorf("%d of %d delivered, after %d throttled answers; want all, after at most %d", delivered, backlog, throttled, mostThrottled)
	}
	if got := endpointOf(t, c, e.ID); got.State != EndpointEnabled {
		t.Errorf("%+v; want enabled", got)
	}
}

// Throttled answers without Retry-After hold the endpoint twice as long each time, until
// it accepts a delivery.
func TestHoldsGrowUntilTheEndpointAccepts(t *testing.T) {
	t.Parallel()
	c, clock := newDeliveryClient(t, Config{})
	r := newReceiver(t, func(n int) (int, string) {
		if n == 4 {
			return http.StatusOK, ""
		}
		return http.StatusBadGateway, ""
	})
	e, _ := createAt(t, c, "t", r.URL, AllEvents)
	for i, want := range []time.Duration{throttleHold, 2 * throttleHold, 4 * throttleHold} {
		if _, err := attemptOnce(t.Context(), c, herald.RunID(deliveryOf(t, c, publish(t, c, "t", "a", nil)).RunID)); err != nil {
			t.Fatal(err)
		}
		if got := endpointOf(t, c, e.ID); !got.HeldUntil.Equal(clock.Now().Add(want)) {
			t.Errorf("hold %d: until %v, want %v from now", i+1, got.HeldUntil, want)
		}
		clock.Advance(want)
	}
	if v, err := attemptOnce(t.Context(), c, herald.RunID(deliveryOf(t, c, publish(t, c, "t", "a", nil)).RunID)); err != nil || v.Kind != herald.NextDone {
		t.Fatalf("%+v, %v; want delivered", v, err)
	}
	if _, err := attemptOnce(t.Context(), c, herald.RunID(deliveryOf(t, c, publish(t, c, "t", "a", nil)).RunID)); err != nil {
		t.Fatal(err)
	}
	if got := endpointOf(t, c, e.ID); !got.HeldUntil.Equal(clock.Now().Add(throttleHold)) {
		t.Errorf("after a delivery: held until %v, want %v from now", got.HeldUntil, throttleHold)
	}
}

func TestADisabledEndpointsDeliveriesFailWithoutWaitingOutItsHold(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, clock := newDeliveryClient(t, Config{})
	e, _ := createAt(t, c, "t", "https://example.com/a", AllEvents)
	id := publish(t, c, "t", "a", nil)
	if _, err := storetest.Pool(t).Exec(ctx, "UPDATE "+c.Schema()+".endpoint SET held_until = $1, holds = 3", clock.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	if _, err := c.DisableEndpoint(ctx, "t", e.ID); err != nil {
		t.Fatal(err)
	}
	if v, err := attemptOnce(ctx, c, herald.RunID(deliveryOf(t, c, id).RunID)); err != nil || v.Kind != herald.NextDone {
		t.Errorf("%+v, %v; want failed at once", v, err)
	}
	enabled, err := c.EnableEndpoint(ctx, "t", e.ID)
	if err != nil || !enabled.HeldUntil.IsZero() {
		t.Errorf("enabled again: %+v, %v; want no longer held", enabled, err)
	}
	var holds int
	if err := storetest.Pool(t).QueryRow(ctx, "SELECT holds FROM "+c.Schema()+".endpoint").Scan(&holds); err != nil || holds != 0 {
		t.Errorf("%d holds after enabling, %v; want them forgotten", holds, err)
	}
}

// A receiver asking herald to wait is no fault of herald's: an attempt sent and never
// recorded, then held up by its endpoint's hold for longer than FaultLimit, is sent again
// once the hold ends.
func TestAHoldDoesntCountTowardsFaultLimit(t *testing.T) {
	t.Parallel()
	// A FaultLimit shorter than the hold's release, spread over as long again as the hold.
	c, clock := newDeliveryClient(t, Config{FaultLimit: time.Minute})
	r := newReceiver(t, always(http.StatusOK))
	createAt(t, c, "t", r.URL, AllEvents)
	id := publish(t, c, "t", "a", nil)
	prepared(t, c, deliveryOf(t, c, id).RunID) // sent, as far as herald knows, and never recorded
	if _, err := storetest.Pool(t).Exec(t.Context(), "UPDATE "+c.Schema()+".endpoint SET held_until = $1, holds = 1", clock.Now().Add(defaultFaultLimit)); err != nil {
		t.Fatal(err)
	}
	took := runUntilSettled(t, c, clock, id)
	if d := deliveryOf(t, c, id); d.Status != "delivered" || r.count() != 1 {
		t.Errorf("delivery %+v after %v, %d requests; want it sent again once the hold ended, and delivered", d, took, r.count())
	}
}

// A new URL is a new receiver: the deliveries that failed at the old one start their
// schedule again there, now, in a new run.
func TestANewURLStartsTheScheduleAgain(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, clock := newDeliveryClient(t, Config{})
	old := newReceiver(t, always(http.StatusInternalServerError))
	var broken atomic.Bool
	fixed := newReceiver(t, func(int) (int, string) {
		if broken.Load() {
			return http.StatusInternalServerError, ""
		}
		return http.StatusOK, ""
	})
	e, _ := createAt(t, c, "t", old.URL, AllEvents)
	retrying, fresh := publish(t, c, "t", "a", nil), publish(t, c, "t", "a", nil)
	var first time.Duration
	for i := range 3 {
		v, err := attemptOnce(ctx, c, herald.RunID(deliveryOf(t, c, retrying).RunID))
		if err != nil || v.Kind != herald.NextRetry {
			t.Fatalf("at the old URL: %+v, %v; want a retry", v, err)
		}
		if i == 0 {
			first = v.After
		}
		clock.Advance(v.After)
	}
	before, untried := deliveryOf(t, c, retrying), deliveryOf(t, c, fresh)
	if _, err := c.UpdateEndpoint(ctx, "t", e.ID, EndpointInput{URL: e.URL, Description: "renamed", EventTypes: e.EventTypes}); err != nil {
		t.Fatal(err)
	}
	if d := deliveryOf(t, c, retrying); d.RunID != before.RunID {
		t.Errorf("the same URL started a new run: %+v", d)
	}
	if _, err := c.UpdateEndpoint(ctx, "t", e.ID, EndpointInput{URL: fixed.URL, EventTypes: e.EventTypes}); err != nil {
		t.Fatal(err)
	}
	moved := deliveryOf(t, c, retrying)
	if moved.RunID == before.RunID || moved.NextAttemptAt.Before(clock.Now()) || !moved.NextAttemptAt.Before(clock.Now().Add(restartSpread)) || moved.Attempts != 3 {
		t.Fatalf("after a new URL: %+v, want a new run due within %v, its attempts kept", moved, restartSpread)
	}
	clock.Advance(restartSpread)
	if d := deliveryOf(t, c, fresh); d.RunID != untried.RunID {
		t.Errorf("a delivery yet to fail at the old URL started a new run: %+v", d)
	}
	if v, err := attemptOnce(ctx, c, herald.RunID(before.RunID)); err != nil || v.Kind != herald.NextDone {
		t.Errorf("the old run: %+v, %v; want it done", v, err)
	}
	// Failing at the new URL, its schedule is from the start: the first retry's wait.
	broken.Store(true)
	if v, err := attemptOnce(ctx, c, herald.RunID(moved.RunID)); err != nil || v.Kind != herald.NextRetry || v.After != first {
		t.Errorf("failing at the new URL: %+v, %v; want the schedule's first wait, %v", v, err, first)
	}
}

// What the old run sent and never recorded is no concern of the new URL's: its new run
// sends now, with no fault clock running.
func TestANewURLForgetsTheOldRunsUnrecordedSend(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, clock := newDeliveryClient(t, Config{FaultLimit: time.Minute})
	old := newReceiver(t, always(http.StatusInternalServerError))
	fixed := newReceiver(t, always(http.StatusOK))
	e, _ := createAt(t, c, "t", old.URL, AllEvents)
	id := publish(t, c, "t", "a", nil)
	v, err := attemptOnce(ctx, c, herald.RunID(deliveryOf(t, c, id).RunID))
	if err != nil || v.Kind != herald.NextRetry {
		t.Fatalf("at the old URL: %+v, %v", v, err)
	}
	clock.Advance(v.After)
	prepared(t, c, deliveryOf(t, c, id).RunID) // sent to the old URL, and never recorded
	clock.Advance(time.Hour)                   // past FaultLimit
	if _, err := c.UpdateEndpoint(ctx, "t", e.ID, EndpointInput{URL: fixed.URL, EventTypes: e.EventTypes}); err != nil {
		t.Fatal(err)
	}
	clock.Advance(restartSpread)
	if v, err := attemptOnce(ctx, c, herald.RunID(deliveryOf(t, c, id).RunID)); err != nil || v.Kind != herald.NextDone || fixed.count() != 1 {
		t.Errorf("the new run: %+v, %v, %d requests; want it delivered at once", v, err, fixed.count())
	}
}

// A backlog is started again in batches, each spread over its own minute, so the new
// receiver isn't sent it all at once.
func TestANewURLSpreadsTheBacklog(t *testing.T) { //nolint:paralleltest // sets restartBatch
	batch := restartBatch
	restartBatch = 2
	t.Cleanup(func() { restartBatch = batch })
	ctx := t.Context()
	c, clock := newDeliveryClient(t, Config{})
	old := newReceiver(t, always(http.StatusInternalServerError))
	e, _ := createAt(t, c, "t", old.URL, AllEvents)
	var ids []MessageID
	for range 5 {
		id := publish(t, c, "t", "a", nil)
		if v, err := attemptOnce(ctx, c, herald.RunID(deliveryOf(t, c, id).RunID)); err != nil || v.Kind != herald.NextRetry {
			t.Fatalf("at the old URL: %+v, %v", v, err)
		}
		ids = append(ids, id)
	}
	before := map[MessageID]uuid.UUID{}
	for _, id := range ids {
		before[id] = deliveryOf(t, c, id).RunID
	}
	if _, err := c.UpdateEndpoint(ctx, "t", e.ID, EndpointInput{URL: old.URL + "/new", EventTypes: e.EventTypes}); err != nil {
		t.Fatal(err)
	}
	queuedAt := map[herald.RunID]time.Time{}
	for _, r := range c.queue.(*storetest.Queue).QueuedRuns() {
		queuedAt[r.ID] = r.At
	}
	var due []time.Duration
	for _, id := range ids {
		d := deliveryOf(t, c, id)
		if d.RunID == before[id] {
			t.Errorf("delivery %s kept its run", id)
		}
		if at := queuedAt[herald.RunID(d.RunID)]; !at.Equal(d.NextAttemptAt) {
			t.Errorf("delivery %s queued at %v, want when it is due, %v", id, at, d.NextAttemptAt)
		}
		due = append(due, d.NextAttemptAt.Sub(clock.Now()))
	}
	slices.Sort(due)
	// Three batches: two, two and one, a minute after another.
	if due[0] < 0 || due[4] < 2*restartSpread || due[4] >= 3*restartSpread {
		t.Errorf("due after %v, want spread over three minutes", due)
	}
}

// A delivery that has failed at the new URL since it moved keeps its schedule there, if a
// batch reaches it late.
func TestARestartLeavesWhatFailedAtTheNewURL(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, clock := newDeliveryClient(t, Config{})
	r := newReceiver(t, always(http.StatusInternalServerError))
	e, _ := createAt(t, c, "t", r.URL, AllEvents)
	id := publish(t, c, "t", "a", nil)
	moved := clock.Now()
	clock.Advance(time.Second)
	if v, err := attemptOnce(ctx, c, herald.RunID(deliveryOf(t, c, id).RunID)); err != nil || v.Kind != herald.NextRetry {
		t.Fatalf("at the new URL: %+v, %v", v, err)
	}
	before := deliveryOf(t, c, id)
	if err := c.restartSchedules(ctx, e.ID, moved); err != nil {
		t.Fatal(err)
	}
	if d := deliveryOf(t, c, id); d.RunID != before.RunID {
		t.Errorf("a delivery that failed after the move started again: %+v", d)
	}
}
