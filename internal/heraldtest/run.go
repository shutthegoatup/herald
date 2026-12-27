package heraldtest

import (
	"context"
	"errors"
	"github.com/jackc/pgx/v5"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	standardwebhooks "github.com/standard-webhooks/standard-webhooks/libraries/go"

	"github.com/shutthegoatup/herald"
	"github.com/shutthegoatup/herald/internal/storetest"
	"github.com/shutthegoatup/herald/publisher"
	"github.com/shutthegoatup/herald/webhooks"
)

// Run runs the suite against the harness's queues.
func Run(t *testing.T, h Harness) {
	for _, tt := range []struct {
		name string
		test func(*testing.T, Harness)
	}{
		{"PublishQueuesARunPerDelivery", publishQueuesARunPerDelivery},
		{"PublishCommitsWithTheCaller", publishCommitsWithTheCaller},
		{"DeliverSignsAndSends", deliverSignsAndSends},
		{"RetriesFollowTheSchedule", retriesFollowTheSchedule},
		{"RetryAfterSlowsRetries", retryAfterSlowsRetries},
		{"AThrottledEndpointHoldsItsBacklog", aThrottledEndpointHoldsItsBacklog},
		{"FailingEndpointIsDisabledAfterDisableAfter", failingEndpointIsDisabledAfterDisableAfter},
		{"SuccessStopsTheFailureClock", successStopsTheFailureClock},
		{"GoneDisablesTheEndpoint", goneDisablesTheEndpoint},
		{"RefusedFailsAtOnce", refusedFailsAtOnce},
		{"DisabledEndpointsQueuedDeliveriesFail", disabledEndpointsQueuedDeliveriesFail},
		{"DeletedEndpointsDeliveriesGo", deletedEndpointsDeliveriesGo},
		{"ConcurrentFailuresDisableOnce", concurrentFailuresDisableOnce},
		{"HeraldsFaultsWaitUncounted", heraldsFaultsWaitUncounted},
		{"ASlowFaultWaitsFaultWaitFromItsEnd", aSlowFaultWaitsFaultWaitFromItsEnd},
		{"OnDisabledFailureRetriesTheRecord", onDisabledFailureRetriesTheRecord},
		{"GivingUpAbandonsTheDelivery", givingUpAbandonsTheDelivery},
		{"FaultsShorterThanFaultLimitDeliverLate", faultsShorterThanFaultLimitDeliverLate},
		{"FaultsPastFaultLimitAbandon", faultsPastFaultLimitAbandon},
		{"AFaultAfterABacklogAbandonsNothing", aFaultAfterABacklogAbandonsNothing},
		{"FaultsRunAfterRunCountNothing", faultsRunAfterRunCountNothing},
		{"TheApplicationIsToldOfAFailingSpell", theApplicationIsToldOfAFailingSpell},
		{"FailureClockRestartsAfterAQuietSpell", failureClockRestartsAfterAQuietSpell},
		{"SlowRetriesDontRestartTheFailureClock", slowRetriesDontRestartTheFailureClock},
		{"OutcomesForAnOldURLDontCount", outcomesForAnOldURLDontCount},
		{"ARestartedRunWaitsUntilItIsDue", aRestartedRunWaitsUntilItIsDue},
		{"ResendRunsAgain", resendRunsAgain},
		{"SendTestRunsOnce", sendTestRunsOnce},
		{"RecoverFailedRunsTheFailedAgain", recoverFailedRunsTheFailedAgain},
		{"ReplayMissingDeliversWhatWasMissed", replayMissingDeliversWhatWasMissed},
		{"UnwantedMessagesAreNotSent", unwantedMessagesAreNotSent},
		{"AWorkerLostMidAttemptIsRunAgain", aWorkerLostMidAttemptIsRunAgain},
		{"ARecordLostWithTheDatabaseIsMadeAgain", aRecordLostWithTheDatabaseIsMadeAgain},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			tt.test(t, h)
		})
	}
}

func publishQueuesARunPerDelivery(t *testing.T, h Harness) {
	s := newSuite(t, h, publisher.Config{})
	s.create("https://example.com/a", publisher.AllEvents)
	s.create("https://example.com/b", "invoice.paid")
	s.create("https://example.com/c", "other")
	id := s.publish("invoice.paid", nil)
	ds := s.deliveries(id)
	if len(ds) != 2 || s.q.Runs(t) != 2 {
		t.Fatalf("%d deliveries, %d runs; want 2 of each", len(ds), s.q.Runs(t))
	}
	for _, d := range ds {
		if r := s.q.Run(t, herald.RunID(d.RunID)); r.State != Ready {
			t.Errorf("run of %v is %v, want ready", d.ID, r.State)
		}
	}
}

func publishCommitsWithTheCaller(t *testing.T, h Harness) {
	ctx := t.Context()
	s := newSuite(t, h, publisher.Config{})
	s.create("https://example.com/a", publisher.AllEvents)
	tx, err := storetest.Pool(t).Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.c.With(tx).Publish(ctx, "t", "a", func() (any, error) { return nil, nil }, publisher.PublishOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if n := s.q.Runs(t); n != 0 {
		t.Errorf("after rollback: %d runs, want none", n)
	}
}

func deliverSignsAndSends(t *testing.T, h Harness) {
	s := newSuite(t, h, publisher.Config{})
	r := newReceiver(t, always(http.StatusNoContent))
	e, secret := s.create(r.URL, publisher.AllEvents)
	s.work()
	id := s.publish("invoice.paid", map[string]string{"id": "in_1"})
	storetest.Eventually(t, "the delivery", func() bool { return s.delivery(id).Status == "delivered" })

	got := r.request(0)
	if got.header.Get("webhook-id") != string(id) {
		t.Errorf("webhook-id = %q, want %q", got.header.Get("webhook-id"), id)
	}
	verifier, err := standardwebhooks.NewWebhook(secret)
	if err != nil {
		t.Fatal(err)
	}
	// Signed at the database's time, which here is the suite's clock, years off the host's.
	if err := verifier.VerifyIgnoringTimestamp(got.body, got.header); err != nil {
		t.Errorf("the signature doesn't verify: %v", err)
	}
	if ts, want := got.header.Get("webhook-timestamp"), strconv.FormatInt(s.clock.Now().Unix(), 10); ts != want {
		t.Errorf("webhook-timestamp = %s, want the database's time, %s", ts, want)
	}
	var outcome string
	var status int
	if err := storetest.Pool(t).QueryRow(t.Context(), "SELECT outcome::text, http_status FROM "+s.c.Schema()+".attempt").Scan(&outcome, &status); err != nil {
		t.Fatal(err)
	}
	if outcome != "delivered" || status != http.StatusNoContent || s.delivery(id).Attempts != 1 {
		t.Errorf("attempt = %s %d", outcome, status)
	}
	RunFinishes(t, s.q, herald.RunID(s.delivery(id).RunID))
	if got := s.endpoint(e.ID); !got.FailingSince.IsZero() {
		t.Errorf("failing since %v after a success", got.FailingSince)
	}
}

func retriesFollowTheSchedule(t *testing.T, h Harness) {
	schedule := []time.Duration{time.Minute, 5 * time.Minute, time.Hour}
	s := newSuite(t, h, publisher.Config{Retry: &webhooks.Retry{Schedule: schedule}, DisableAfter: -1})
	r := newReceiver(t, always(http.StatusInternalServerError))
	s.create(r.URL, publisher.AllEvents)
	s.work()
	id := s.publish("a", nil)
	for i, wait := range schedule {
		storetest.Eventually(t, "attempt "+strconv.Itoa(i+1), func() bool { return s.delivery(id).Attempts == i+1 })
		d := s.delivery(id)
		if d.Status != "queued" || !d.NextAttemptAt.Equal(s.clock.Now().Add(wait)) {
			t.Fatalf("after attempt %d: %+v, want queued until %v", i+1, d, s.clock.Now().Add(wait))
		}
		if run := s.waiting(id); !run.At.Equal(s.clock.Now().Add(wait)) {
			t.Fatalf("runs at %v, want %v", run.At, s.clock.Now().Add(wait))
		}
		s.clock.Advance(wait - time.Second)
		time.Sleep(30 * time.Millisecond)
		if r.count() != i+1 {
			t.Fatalf("attempt %d came early", i+2)
		}
		s.clock.Advance(time.Second)
	}
	storetest.Eventually(t, "the delivery to fail", func() bool { return s.delivery(id).Status == "failed" })
	d := s.delivery(id)
	if *d.Failure != "exhausted" || d.Attempts != len(schedule)+1 || r.count() != len(schedule)+1 {
		t.Errorf("%+v after %d requests", d, r.count())
	}
	RunFinishes(t, s.q, herald.RunID(s.delivery(id).RunID))
}

func retryAfterSlowsRetries(t *testing.T, h Harness) {
	s := newSuite(t, h, publisher.Config{})
	r := newReceiver(t, func(n int) (int, string) {
		if n == 1 {
			return http.StatusTooManyRequests, "120"
		}
		return http.StatusOK, ""
	})
	s.create(r.URL, publisher.AllEvents)
	s.work()
	id := s.publish("a", nil)
	storetest.Eventually(t, "the first attempt", func() bool { return s.delivery(id).Attempts == 1 })
	if run := s.waiting(id); !run.At.Equal(s.clock.Now().Add(2 * time.Minute)) {
		t.Errorf("runs at %v, want Retry-After's 2 minutes", run.At)
	}
	s.clock.Advance(2 * time.Minute)
	storetest.Eventually(t, "the retry", func() bool { return s.delivery(id).Status == "delivered" })
}

func aThrottledEndpointHoldsItsBacklog(t *testing.T, h Harness) {
	s := newSuite(t, h, publisher.Config{})
	r := newReceiver(t, func(n int) (int, string) {
		if n == 1 {
			return http.StatusTooManyRequests, "60"
		}
		return http.StatusOK, ""
	})
	e, _ := s.create(r.URL, publisher.AllEvents)
	ids := []publisher.MessageID{s.publish("a", nil), s.publish("a", nil), s.publish("a", nil)}
	s.work()
	held := s.clock.Now().Add(time.Minute)
	for _, id := range ids {
		if run := s.waiting(id); run.At.Before(held) || run.At.After(held.Add(time.Minute)) {
			t.Errorf("runs at %v, want from the hold's end to a minute after", run.At)
		}
	}
	if got := s.endpoint(e.ID); r.count() != 1 || !got.HeldUntil.Equal(held) || !got.FailingSince.IsZero() {
		t.Fatalf("%d requests, endpoint %+v; want one, the endpoint held and not failing", r.count(), got)
	}
	s.clock.Advance(2 * time.Minute)
	for _, id := range ids {
		storetest.Eventually(t, "the delivery", func() bool { return s.delivery(id).Status == "delivered" })
	}
	if r.count() != 4 {
		t.Errorf("%d requests, want each delivery once after the hold", r.count())
	}
}

func failingEndpointIsDisabledAfterDisableAfter(t *testing.T, h Harness) {
	ctx := t.Context()
	var log disabledLog
	s := newSuite(t, h, publisher.Config{DisableAfter: 2 * time.Hour, Hooks: publisher.Hooks{OnEndpointDisabled: log.hook}})
	r := newReceiver(t, always(http.StatusServiceUnavailable))
	e, _ := s.create(r.URL, publisher.AllEvents)
	s.work()
	id := s.publish("a", nil)
	storetest.Eventually(t, "the first attempt", func() bool { return s.delivery(id).Attempts == 1 })
	s.waiting(id)
	started := s.clock.Now()
	if got := s.endpoint(e.ID); !got.FailingSince.Equal(started) {
		t.Fatalf("failing since %v, want %v", got.FailingSince, started)
	}
	// The spec's waits: 5s, 5m, 30m, 2h. The fourth attempt is 35m05s in: not yet.
	for i, wait := range []time.Duration{5 * time.Second, 5 * time.Minute, 30 * time.Minute} {
		s.clock.Advance(wait)
		storetest.Eventually(t, "attempt "+strconv.Itoa(i+2), func() bool { return s.delivery(id).Attempts == i+2 })
		s.waiting(id)
	}
	if got := s.endpoint(e.ID); got.State != publisher.EndpointEnabled || len(log.told()) != 0 {
		t.Fatalf("disabled early: %+v", got)
	}
	s.clock.Advance(2 * time.Hour)
	storetest.Eventually(t, "the delivery to fail", func() bool { return s.delivery(id).Status == "failed" })
	if d := s.delivery(id); *d.Failure != "endpoint_disabled" || d.Attempts != 5 {
		t.Errorf("delivery = %+v", d)
	}
	got := s.endpoint(e.ID)
	if got.State != publisher.EndpointFailed || !got.StateChangedAt.Equal(s.clock.Now()) {
		t.Errorf("endpoint = %+v, want failed now", got)
	}
	if told := log.told(); len(told) != 1 || told[0].ID != e.ID || told[0].State != publisher.EndpointFailed {
		t.Errorf("OnEndpointDisabled was told %+v", told)
	}

	// Nothing more is sent to it, and enabling it starts its clock afresh.
	if next := s.publish("a", nil); len(s.deliveries(next)) != 0 {
		t.Error("a disabled endpoint was queued a delivery")
	}
	enabled, err := s.c.EnableEndpoint(ctx, "t", e.ID)
	if err != nil || enabled.State != publisher.EndpointEnabled || !enabled.FailingSince.IsZero() {
		t.Fatalf("enabled = %+v, %v", enabled, err)
	}
	time.Sleep(30 * time.Millisecond)
	if r.count() != 5 {
		t.Errorf("%d requests: enabling sent something", r.count())
	}
	third := s.publish("a", nil)
	storetest.Eventually(t, "an attempt after enabling", func() bool { return s.delivery(third).Attempts == 1 })
	if got := s.endpoint(e.ID); got.State != publisher.EndpointEnabled || !got.FailingSince.Equal(s.clock.Now()) {
		t.Errorf("after enabling and failing once: %+v", got)
	}
}

func successStopsTheFailureClock(t *testing.T, h Harness) {
	s := newSuite(t, h, publisher.Config{DisableAfter: time.Hour})
	var failing atomic.Bool
	failing.Store(true)
	r := newReceiver(t, func(int) (int, string) {
		if failing.Load() {
			return http.StatusInternalServerError, ""
		}
		return http.StatusOK, ""
	})
	e, _ := s.create(r.URL, publisher.AllEvents)
	s.work()
	first := s.publish("a", nil)
	storetest.Eventually(t, "a failure", func() bool { return s.delivery(first).Attempts == 1 })
	s.waiting(first)
	failing.Store(false)
	s.clock.Advance(5 * time.Second)
	storetest.Eventually(t, "a success", func() bool { return s.delivery(first).Status == "delivered" })
	if got := s.endpoint(e.ID); !got.FailingSince.IsZero() {
		t.Errorf("failing since %v after a success", got.FailingSince)
	}
	failing.Store(true)
	s.clock.Advance(2 * time.Hour)
	second := s.publish("a", nil)
	storetest.Eventually(t, "a failure", func() bool { return s.delivery(second).Attempts == 1 })
	if got := s.endpoint(e.ID); got.State != publisher.EndpointEnabled {
		t.Errorf("disabled by a clock the success should have stopped: %+v", got)
	}
}

func goneDisablesTheEndpoint(t *testing.T, h Harness) {
	var log disabledLog
	s := newSuite(t, h, publisher.Config{Hooks: publisher.Hooks{OnEndpointDisabled: log.hook}})
	r := newReceiver(t, always(http.StatusGone))
	e, _ := s.create(r.URL, publisher.AllEvents)
	s.work()
	id := s.publish("a", nil)
	storetest.Eventually(t, "the delivery to fail", func() bool { return s.delivery(id).Status == "failed" })
	if d := s.delivery(id); *d.Failure != "gone" || d.Attempts != 1 {
		t.Errorf("delivery = %+v", d)
	}
	if got := s.endpoint(e.ID); got.State != publisher.EndpointGone {
		t.Errorf("endpoint state %s, want gone", got.State)
	}
	if told := log.told(); len(told) != 1 || told[0].State != publisher.EndpointGone {
		t.Errorf("OnEndpointDisabled was told %+v", told)
	}
	RunFinishes(t, s.q, herald.RunID(s.delivery(id).RunID))
}

func refusedFailsAtOnce(t *testing.T, h Harness) {
	s := newSuite(t, h, publisher.Config{Sender: webhooks.NewSender(webhooks.Options{})})
	r := newReceiver(t, always(http.StatusOK))
	// Stored by a client that allows the address, sent by one that doesn't.
	local, err := publisher.New(storetest.Pool(t), publisher.Config{Schema: s.c.Schema(), Sealer: Sealer{}, Queue: s.q, Sender: localSender})
	if err != nil {
		t.Fatal(err)
	}
	e, _ := createOn(t, local, "t", r.URL, publisher.AllEvents)
	s.work()
	id := s.publish("a", nil)
	storetest.Eventually(t, "the delivery to fail", func() bool { return s.delivery(id).Status == "failed" })
	if d := s.delivery(id); *d.Failure != "refused" || d.Attempts != 1 || r.count() != 0 {
		t.Errorf("delivery = %+v after %d requests", d, r.count())
	}
	if got := s.endpoint(e.ID); got.State != publisher.EndpointEnabled || !got.FailingSince.IsZero() {
		t.Errorf("a refusal counted against the endpoint: %+v", got)
	}
}

func disabledEndpointsQueuedDeliveriesFail(t *testing.T, h Harness) {
	s := newSuite(t, h, publisher.Config{})
	r := newReceiver(t, always(http.StatusOK))
	e, _ := s.create(r.URL, publisher.AllEvents)
	id := s.publish("a", nil)
	if _, err := s.c.DisableEndpoint(t.Context(), "t", e.ID); err != nil {
		t.Fatal(err)
	}
	s.work()
	storetest.Eventually(t, "the delivery to fail", func() bool { return s.delivery(id).Status == "failed" })
	if d := s.delivery(id); *d.Failure != "endpoint_disabled" || d.Attempts != 0 || r.count() != 0 {
		t.Errorf("delivery = %+v after %d requests", d, r.count())
	}
}

func deletedEndpointsDeliveriesGo(t *testing.T, h Harness) {
	s := newSuite(t, h, publisher.Config{})
	r := newReceiver(t, always(http.StatusOK))
	e, _ := s.create(r.URL, publisher.AllEvents)
	id := s.publish("a", nil)
	d := herald.RunID(s.delivery(id).RunID)
	if err := s.c.DeleteEndpoint(t.Context(), "t", e.ID); err != nil {
		t.Fatal(err)
	}
	s.work()
	RunFinishes(t, s.q, d)
	if r.count() != 0 {
		t.Error("a deleted endpoint was sent to")
	}
}

func concurrentFailuresDisableOnce(t *testing.T, h Harness) {
	var log disabledLog
	s := newSuite(t, h, publisher.Config{DisableAfter: time.Hour, Hooks: publisher.Hooks{OnEndpointDisabled: log.hook}})
	r := newReceiver(t, always(http.StatusInternalServerError))
	e, _ := s.create(r.URL, publisher.AllEvents)
	var ids []publisher.MessageID
	for range 8 {
		ids = append(ids, s.publish("a", nil))
	}
	s.exec("UPDATE "+s.c.Schema()+".endpoint SET failing_since = $1", s.clock.Now().Add(-2*time.Hour))
	s.q.Work(t, s.c, 8)
	for _, id := range ids {
		storetest.Eventually(t, "every delivery to fail", func() bool { return s.delivery(id).Status == "failed" })
	}
	if told := log.told(); len(told) != 1 || told[0].ID != e.ID {
		t.Errorf("OnEndpointDisabled was told %d times, want once", len(told))
	}
}

func heraldsFaultsWaitUncounted(t *testing.T, h Harness) {
	s := newSuite(t, h, publisher.Config{Sealer: Sealer{FailOpen: errors.New("key ring unavailable")}})
	r := newReceiver(t, always(http.StatusOK))
	s.create(r.URL, publisher.AllEvents)
	s.work()
	id := s.publish("a", nil)
	if run := s.waiting(id); !run.At.Equal(s.clock.Now().Add(herald.FaultWait)) {
		t.Errorf("runs at %v, want in %v", run.At, herald.FaultWait)
	}
	if d := s.delivery(id); d.Attempts != 0 || d.Status != "queued" || r.count() != 0 {
		t.Errorf("delivery = %+v after %d requests", d, r.count())
	}
}

func aSlowFaultWaitsFaultWaitFromItsEnd(t *testing.T, h Harness) {
	var clock *storetest.Clock
	s := newSuite(t, h, publisher.Config{Sealer: Sealer{
		FailOpen: errors.New("key ring unavailable"),
		// It took 20s to fail: within a queue's lease, which a clock jumping past would end.
		Opening: func() { clock.Advance(20 * time.Second) },
	}})
	clock = s.clock
	s.create("https://example.com/a", publisher.AllEvents)
	s.work()
	id := s.publish("a", nil)
	run := s.waiting(id)
	if want := s.clock.Now().Add(herald.FaultWait); run.At.Before(want) || run.At.After(want.Add(time.Second)) {
		t.Errorf("runs at %v, want about %v: FaultWait from when the fault came back", run.At, want)
	}
}

func onDisabledFailureRetriesTheRecord(t *testing.T, h Harness) {
	log := disabledLog{fail: errors.New("notice queue unavailable")}
	s := newSuite(t, h, publisher.Config{Hooks: publisher.Hooks{OnEndpointDisabled: log.hook}})
	r := newReceiver(t, always(http.StatusGone))
	e, _ := s.create(r.URL, publisher.AllEvents)
	s.work()
	id := s.publish("a", nil)
	storetest.Eventually(t, "an attempt", func() bool { return r.count() >= 1 })
	s.waiting(id)
	if d := s.delivery(id); d.Status != "queued" || d.Attempts != 0 {
		t.Errorf("delivery = %+v, want nothing recorded", d)
	}
	if got := s.endpoint(e.ID); got.State != publisher.EndpointEnabled {
		t.Errorf("disabled although OnEndpointDisabled failed: %+v", got)
	}
	log.succeed()
	s.clock.Advance(herald.FaultWait)
	storetest.Eventually(t, "the delivery to fail", func() bool { return s.delivery(id).Status == "failed" })
	if got := s.endpoint(e.ID); got.State != publisher.EndpointGone || len(log.told()) != 1 {
		t.Errorf("endpoint = %+v, told %d", got, len(log.told()))
	}
}

// A worker that dies on the run's last allowed attempt has the queue give up on it, and
// the delivery is abandoned, the application told.
func givingUpAbandonsTheDelivery(t *testing.T, h Harness) {
	var told failedLog
	s := newSuite(t, h, publisher.Config{Hooks: publisher.Hooks{OnDeliveryFailed: told.hook}})
	e, _ := s.create("https://example.com/a", publisher.AllEvents)
	id := s.publish("a", nil)
	run := herald.RunID(s.delivery(id).RunID)
	s.q.GiveUp(t, run)
	s.q.Lose(t, run)
	s.work()
	// The clock moves on as it waits, for a queue's periodic sweep to come due.
	storetest.Eventually(t, "the delivery to be abandoned", func() bool {
		s.clock.Advance(time.Minute)
		return s.delivery(id).Status == "failed"
	})
	if got := s.delivery(id); *got.Failure != "abandoned" {
		t.Errorf("delivery = %+v", got)
	}
	if got := told.list(); len(got) != 1 || got[0].Message != id || got[0].Endpoint != e.ID || got[0].Tenant != "t" || got[0].Failure != publisher.DeliveryFailureAbandoned || got[0].Test || got[0].Err == nil {
		t.Errorf("OnDeliveryFailed told %+v, want the delivery once, with why", got)
	}
	storetest.Eventually(t, "the queue to give up the run", func() bool { return s.run(id).State == GivenUp })
}

// An outage of herald's own shorter than FaultLimit is waited out, counting nothing, and
// the delivery is made late.
func faultsShorterThanFaultLimitDeliverLate(t *testing.T, h Harness) {
	var told failedLog
	var failing atomic.Bool
	failing.Store(true)
	s := newSuite(t, h, publisher.Config{
		Sealer: Sealer{FailOpen: errors.New("key ring unavailable"), Failing: &failing},
		Hooks:  publisher.Hooks{OnDeliveryFailed: told.hook},
	})
	r := newReceiver(t, always(http.StatusOK))
	e, _ := s.create(r.URL, publisher.AllEvents)
	s.work()
	id := s.publish("a", nil)
	s.waiting(id)
	s.clock.Advance(23 * time.Hour)
	s.waiting(id) // run again, and faulted again
	if d := s.delivery(id); d.Status != "queued" || d.Attempts != 0 {
		t.Fatalf("after 23 hours of faults: %+v; want it waiting, nothing counted", d)
	}
	failing.Store(false)
	s.delivered(id)
	if len(told.list()) != 0 || !s.endpoint(e.ID).FailingSince.IsZero() || r.count() != 1 {
		t.Errorf("told %+v, endpoint %+v, %d requests: want it delivered once, uncounted", told.list(), s.endpoint(e.ID), r.count())
	}
}

// A fault that lasts run after run counts nothing, even on a run one failure from its
// queue's limit: the delivery is made once it clears.
func faultsRunAfterRunCountNothing(t *testing.T, h Harness) {
	var failing atomic.Bool
	var opens atomic.Int32
	failing.Store(true)
	s := newSuite(t, h, publisher.Config{Sealer: Sealer{
		FailOpen: errors.New("key ring unavailable"), Failing: &failing, Opening: func() { opens.Add(1) },
	}})
	r := newReceiver(t, always(http.StatusOK))
	e, _ := s.create(r.URL, publisher.AllEvents)
	id := s.publish("a", nil)
	s.q.GiveUp(t, herald.RunID(s.delivery(id).RunID))
	s.work()
	storetest.Eventually(t, "3 faulted runs", func() bool {
		if run := s.run(id); run.State == Waiting {
			s.clock.Advance(run.At.Sub(s.clock.Now()))
		}
		return opens.Load() >= 3
	})
	if d, run := s.delivery(id), s.run(id); d.Status != "queued" || run.State == GivenUp {
		t.Fatalf("after 3 faulted runs: %+v, run %+v; want it waiting, nothing counted", d, run)
	}
	failing.Store(false)
	s.delivered(id)
	if !s.endpoint(e.ID).FailingSince.IsZero() {
		t.Errorf("endpoint %+v: herald's faults counted against it", s.endpoint(e.ID))
	}
}

// The fault clock starts at the first fault: one after a day's backlog abandons nothing.
func aFaultAfterABacklogAbandonsNothing(t *testing.T, h Harness) {
	var failing atomic.Bool
	s := newSuite(t, h, publisher.Config{Sealer: Sealer{FailOpen: errors.New("key ring unavailable"), Failing: &failing}})
	r := newReceiver(t, always(http.StatusOK))
	s.create(r.URL, publisher.AllEvents)
	id := s.publish("a", nil)
	s.clock.Advance(25 * time.Hour)
	failing.Store(true)
	s.work()
	s.waiting(id)
	if d := s.delivery(id); d.Status != "queued" {
		t.Fatalf("after one fault, a day late: %+v, want still queued", d)
	}
	failing.Store(false)
	s.delivered(id)
}

// A fault of herald's own that lasts past FaultLimit abandons the delivery, telling the
// application, and counts nothing against the endpoint.
func faultsPastFaultLimitAbandon(t *testing.T, h Harness) {
	var told failedLog
	s := newSuite(t, h, publisher.Config{
		Sealer: Sealer{FailOpen: errors.New("key ring unavailable")},
		Hooks:  publisher.Hooks{OnDeliveryFailed: told.hook},
	})
	e, _ := s.create("https://example.com/a", publisher.AllEvents)
	s.work()
	id := s.publish("a", nil)
	s.waiting(id)
	s.clock.Advance(25 * time.Hour)
	storetest.Eventually(t, "the delivery to be abandoned", func() bool { return s.delivery(id).Status == "failed" })
	if d := s.delivery(id); *d.Failure != "abandoned" || d.Attempts != 0 {
		t.Errorf("after 25 hours of faults: %+v, want abandoned, unattempted", d)
	}
	if got := told.list(); len(got) != 1 || got[0].Message != id || got[0].Endpoint != e.ID {
		t.Errorf("OnDeliveryFailed told %+v, want the delivery once", got)
	}
	if !s.endpoint(e.ID).FailingSince.IsZero() {
		t.Errorf("endpoint %+v: herald's faults counted against it", s.endpoint(e.ID))
	}
	// The run that abandoned it can meet an error after, as a timeout on a loaded machine,
	// and wait FaultWait on the suite's clock, which stands still unless moved: move it to
	// when the run is due, and the run finds the delivery settled.
	var last Status
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("its run was last %+v; the suite's clock is at %v", last, s.clock.Now())
		}
	})
	storetest.Eventually(t, "its run to finish", func() bool {
		last = s.run(id)
		if now := s.clock.Now(); last.State == Waiting && last.At.After(now) {
			s.clock.Advance(last.At.Sub(now))
		}
		return last.State == Finished
	})
}

// The application is told when the endpoint begins failing, and when it recovers, once
// each for a spell of retries, and of nothing failing for good.
func theApplicationIsToldOfAFailingSpell(t *testing.T, h Harness) {
	var failing, recovered disabledLog
	var failed failedLog
	s := newSuite(t, h, publisher.Config{Hooks: publisher.Hooks{OnEndpointFailing: failing.hook, OnEndpointRecovered: recovered.hook, OnDeliveryFailed: failed.hook}})
	r := newReceiver(t, func(n int) (int, string) {
		if n <= 2 {
			return http.StatusInternalServerError, ""
		}
		return http.StatusOK, ""
	})
	e, _ := s.create(r.URL, publisher.AllEvents)
	s.work()
	id := s.publish("a", nil)
	s.delivered(id)
	if got := failing.told(); len(got) != 1 || got[0].ID != e.ID || got[0].FailingSince.IsZero() {
		t.Errorf("OnEndpointFailing told %+v, want the endpoint once, failing", got)
	}
	if got := recovered.told(); len(got) != 1 || got[0].ID != e.ID {
		t.Errorf("OnEndpointRecovered told %+v, want the endpoint once", got)
	}
	if got := failed.list(); len(got) != 0 {
		t.Errorf("OnDeliveryFailed told %+v of a delivery made", got)
	}
}

type failedLog struct {
	mu   sync.Mutex
	seen []publisher.FailedDelivery
}

func (l *failedLog) hook(_ context.Context, _ pgx.Tx, a publisher.FailedDelivery) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.seen = append(l.seen, a)
	return nil
}

func (l *failedLog) list() []publisher.FailedDelivery {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]publisher.FailedDelivery(nil), l.seen...)
}

func failureClockRestartsAfterAQuietSpell(t *testing.T, h Harness) {
	s := newSuite(t, h, publisher.Config{DisableAfter: 5 * 24 * time.Hour})
	r := newReceiver(t, always(http.StatusInternalServerError))
	e, _ := s.create(r.URL, publisher.AllEvents)
	// It failed for three days, a week ago.
	s.exec("UPDATE "+s.c.Schema()+".endpoint SET failing_since = $1, last_failed_at = $2",
		s.clock.Now().Add(-10*24*time.Hour), s.clock.Now().Add(-7*24*time.Hour))
	s.work()
	id := s.publish("a", nil)
	storetest.Eventually(t, "an attempt", func() bool { return s.delivery(id).Attempts == 1 })
	if got := s.endpoint(e.ID); got.State != publisher.EndpointEnabled || !got.FailingSince.Equal(s.clock.Now()) {
		t.Errorf("endpoint = %+v, want its clock restarted, not disabled", got)
	}
	if d := s.delivery(id); d.Status != "queued" {
		t.Errorf("delivery = %+v, want it retried", d)
	}
}

func slowRetriesDontRestartTheFailureClock(t *testing.T, h Harness) {
	s := newSuite(t, h, publisher.Config{Retry: &webhooks.Retry{Schedule: []time.Duration{time.Hour, time.Hour}}, DisableAfter: 90 * time.Minute})
	r := newReceiver(t, always(http.StatusInternalServerError))
	e, _ := s.create(r.URL, publisher.AllEvents)
	s.work()
	id := s.publish("a", nil)
	storetest.Eventually(t, "the first attempt", func() bool { return s.delivery(id).Attempts == 1 })
	s.waiting(id)
	started := s.clock.Now()
	// The retry runs well after it was due, past the longest wait.
	s.clock.Advance(time.Hour + 45*time.Minute)
	storetest.Eventually(t, "the delivery to fail", func() bool { return s.delivery(id).Status == "failed" })
	if got := s.endpoint(e.ID); got.State != publisher.EndpointFailed || !got.FailingSince.Equal(started) {
		t.Errorf("endpoint = %+v; want disabled with its clock from %v, not restarted", got, started)
	}
}

func outcomesForAnOldURLDontCount(t *testing.T, h Harness) {
	ctx := t.Context()
	var log disabledLog
	s := newSuite(t, h, publisher.Config{Hooks: publisher.Hooks{OnEndpointDisabled: log.hook}})
	fresh := newReceiver(t, always(http.StatusOK))
	var e publisher.Endpoint
	var moved atomic.Bool
	old := newReceiver(t, func(int) (int, string) {
		// The application moves the endpoint while the old URL is answering.
		if _, err := s.c.UpdateEndpoint(context.WithoutCancel(ctx), "t", e.ID, publisher.EndpointInput{URL: fresh.URL, EventTypes: []publisher.EventType{publisher.AllEvents}}); err != nil {
			t.Error(err)
		}
		moved.Store(true)
		return http.StatusGone, ""
	})
	e, _ = s.create(old.URL, publisher.AllEvents)
	s.work()
	id := s.publish("a", nil)
	storetest.Eventually(t, "the first attempt", func() bool { return s.delivery(id).Attempts == 1 })
	s.waiting(id)
	if got := s.endpoint(e.ID); !moved.Load() || got.State != publisher.EndpointEnabled || len(log.told()) != 0 {
		t.Fatalf("an old URL's 410 disabled the endpoint at its new one: %+v", got)
	}
	s.clock.Advance(5 * time.Second)
	storetest.Eventually(t, "delivery to the new URL", func() bool { return s.delivery(id).Status == "delivered" })
	if fresh.count() != 1 {
		t.Errorf("the new URL got %d requests", fresh.count())
	}
}

// A new URL starts a retrying delivery's schedule again, in a run spread over the next
// minute: the queue holds the run until then, rather than starting it to wait.
func aRestartedRunWaitsUntilItIsDue(t *testing.T, h Harness) {
	s := newSuite(t, h, publisher.Config{})
	old := newReceiver(t, always(http.StatusInternalServerError))
	fresh := newReceiver(t, always(http.StatusOK))
	e, _ := s.create(old.URL, publisher.AllEvents)
	s.work()
	id := s.publish("a", nil)
	storetest.Eventually(t, "the first attempt", func() bool { return s.delivery(id).Attempts == 1 })
	s.waiting(id)
	if _, err := s.c.UpdateEndpoint(t.Context(), "t", e.ID, publisher.EndpointInput{URL: fresh.URL, EventTypes: e.EventTypes}); err != nil {
		t.Fatal(err)
	}
	d := s.delivery(id)
	if !d.NextAttemptAt.After(s.clock.Now()) {
		t.Skipf("restarted due now, %v: nothing to wait for", d.NextAttemptAt)
	}
	if run := s.waiting(id); !run.At.Equal(d.NextAttemptAt) || run.Started {
		t.Fatalf("the restarted run waits until %v, started %t; want held until it is due, %v", run.At, run.Started, d.NextAttemptAt)
	}
	s.clock.Advance(d.NextAttemptAt.Sub(s.clock.Now()))
	storetest.Eventually(t, "delivery to the new URL", func() bool { return s.delivery(id).Status == "delivered" })
	if fresh.count() != 1 {
		t.Errorf("the new URL got %d requests", fresh.count())
	}
}

func resendRunsAgain(t *testing.T, h Harness) {
	s := newSuite(t, h, publisher.Config{Retry: &webhooks.Retry{Schedule: []time.Duration{}}})
	var failing atomic.Bool
	failing.Store(true)
	r := newReceiver(t, func(int) (int, string) {
		if failing.Load() {
			return http.StatusInternalServerError, ""
		}
		return http.StatusOK, ""
	})
	e, _ := s.create(r.URL, publisher.AllEvents)
	s.work()
	id := s.publish("a", nil)
	storetest.Eventually(t, "the delivery to fail", func() bool { return s.delivery(id).Status == "failed" })
	first := s.delivery(id)
	storetest.Eventually(t, "its run to finish", func() bool { return s.run(id).State == Finished })
	failing.Store(false)
	if err := s.c.Resend(t.Context(), "t", e.ID, id); err != nil {
		t.Fatal(err)
	}
	storetest.Eventually(t, "the delivery again", func() bool { return s.delivery(id).Status == "delivered" })
	if d := s.delivery(id); d.Attempts != 2 || d.RunID == first.RunID || r.count() != 2 {
		t.Errorf("after Resend: %+v, %d requests", d, r.count())
	}
	if run := s.q.Run(t, herald.RunID(first.RunID)); run.State != Finished {
		t.Errorf("the first run: %v", run.State)
	}
}

func sendTestRunsOnce(t *testing.T, h Harness) {
	s := newSuite(t, h, publisher.Config{})
	r := newReceiver(t, always(http.StatusInternalServerError))
	e, _ := s.create(r.URL, "other")
	s.work()
	id, err := s.c.SendTest(t.Context(), "t", e.ID, "invoice.paid", nil)
	if err != nil {
		t.Fatal(err)
	}
	storetest.Eventually(t, "the test to fail", func() bool { return s.delivery(id).Status == "failed" })
	storetest.Eventually(t, "its run to finish", func() bool { return s.run(id).State == Finished })
	if r.count() != 1 || !s.endpoint(e.ID).FailingSince.IsZero() {
		t.Errorf("%d requests, endpoint %+v: want one, uncounted", r.count(), s.endpoint(e.ID))
	}
}

func recoverFailedRunsTheFailedAgain(t *testing.T, h Harness) {
	s := newSuite(t, h, publisher.Config{Retry: &webhooks.Retry{Schedule: []time.Duration{}}})
	var failing atomic.Bool
	failing.Store(true)
	r := newReceiver(t, func(int) (int, string) {
		if failing.Load() {
			return http.StatusInternalServerError, ""
		}
		return http.StatusOK, ""
	})
	e, _ := s.create(r.URL, publisher.AllEvents)
	s.work()
	ids := []publisher.MessageID{s.publish("a", nil), s.publish("a", nil)}
	for _, id := range ids {
		storetest.Eventually(t, "the delivery to fail", func() bool { return s.delivery(id).Status == "failed" })
		storetest.Eventually(t, "its run to finish", func() bool { return s.run(id).State == Finished })
	}
	failing.Store(false)
	got, err := s.c.RecoverFailed(t.Context(), "t", e.ID, publisher.RecoverQuery{})
	if err != nil || got.Queued != 2 {
		t.Fatalf("RecoverFailed = %+v, %v", got, err)
	}
	for _, id := range ids {
		storetest.Eventually(t, "the recovered delivery", func() bool { return s.delivery(id).Status == "delivered" })
	}
	if r.count() != 4 {
		t.Errorf("%d requests, want two each", r.count())
	}
}

func replayMissingDeliversWhatWasMissed(t *testing.T, h Harness) {
	s := newSuite(t, h, publisher.Config{})
	first := newReceiver(t, always(http.StatusOK))
	s.create(first.URL, publisher.AllEvents)
	s.work()
	id := s.publish("a", nil)
	storetest.Eventually(t, "the first endpoint's delivery", func() bool { return s.delivery(id).Status == "delivered" })
	late := newReceiver(t, always(http.StatusOK))
	e, _ := s.create(late.URL, publisher.AllEvents)
	got, err := s.c.ReplayMissing(t.Context(), "t", e.ID, publisher.RecoverQuery{})
	if err != nil || got.Queued != 1 {
		t.Fatalf("ReplayMissing = %+v, %v", got, err)
	}
	storetest.Eventually(t, "the replayed delivery", func() bool { return late.count() == 1 })
	storetest.Eventually(t, "both delivered", func() bool {
		ds := s.deliveries(id)
		return len(ds) == 2 && ds[0].Status == "delivered" && ds[1].Status == "delivered"
	})
	if first.count() != 1 {
		t.Errorf("the first endpoint got %d requests, want one", first.count())
	}
}

func unwantedMessagesAreNotSent(t *testing.T, h Harness) {
	var asked atomic.Int32
	s := newSuite(t, h, publisher.Config{Hooks: publisher.Hooks{StillWanted: func(context.Context, publisher.WantedMessage) (bool, error) {
		asked.Add(1)
		return false, nil
	}}})
	r := newReceiver(t, always(http.StatusOK))
	s.create(r.URL, publisher.AllEvents)
	s.work()
	id := s.publish("a", nil)
	storetest.Eventually(t, "the delivery to fail", func() bool { return s.delivery(id).Status == "failed" })
	if d := s.delivery(id); d.Failure == nil || *d.Failure != "unwanted" || r.count() != 0 || asked.Load() == 0 {
		t.Errorf("%+v, %d requests, asked %d times: want it failed unwanted, unsent", d, r.count(), asked.Load())
	}
}

// delivered waits for the message's delivery, moving the clock on to each wait.
func (s *suite) delivered(id publisher.MessageID) {
	s.t.Helper()
	storetest.Eventually(s.t, "the delivery", func() bool {
		if s.delivery(id).Status == "delivered" {
			return true
		}
		if run := s.run(id); run.State == Waiting {
			s.clock.Advance(run.At.Sub(s.clock.Now()))
		}
		return false
	})
}

// sameMessage says the receiver's requests all carry one webhook-id, as retries of one
// message must, so the endpoint can tell them apart from new messages.
func sameMessage(t *testing.T, r *receiver, n int) {
	t.Helper()
	if r.count() != n {
		t.Fatalf("%d requests, want %d", r.count(), n)
	}
	first := r.request(0).header.Get("webhook-id")
	for i := range n {
		if got := r.request(i).header.Get("webhook-id"); got == "" || got != first {
			t.Errorf("request %d's webhook-id is %q, the first's %q", i, got, first)
		}
	}
}

// A worker that posts and dies before recording leaves its run to the queue's rescue: the
// message is posted again, and the lost attempt counts against no one.
func aWorkerLostMidAttemptIsRunAgain(t *testing.T, h Harness) {
	s := newSuite(t, h, publisher.Config{})
	r := newReceiver(t, always(http.StatusOK))
	e, _ := s.create(r.URL, publisher.AllEvents)
	id := s.publish("a", nil)
	run := herald.RunID(s.delivery(id).RunID)
	// The worker's half, until it died.
	p, err := s.c.Prepare(t.Context(), run)
	if err != nil || p.Kind != publisher.PreparedPost {
		t.Fatalf("Prepare = %+v, %v", p, err)
	}
	if res := p.Request.Post(t.Context(), localSender); res.Outcome != webhooks.Delivered {
		t.Fatalf("the lost worker's post: %+v", res)
	}
	s.q.Lose(t, run)
	s.work()
	s.delivered(id)
	sameMessage(t, r, 2)
	if d := s.delivery(id); d.Attempts != 1 || !s.endpoint(e.ID).FailingSince.IsZero() {
		t.Errorf("%+v, endpoint %+v: want the one attempt recorded, nothing failing", d, s.endpoint(e.ID))
	}
	RunFinishes(t, s.q, herald.RunID(s.delivery(id).RunID))
}

// The database going away after the endpoint answers loses the record: the attempt is
// made again once it is back, as herald's fault, not the endpoint's.
func aRecordLostWithTheDatabaseIsMadeAgain(t *testing.T, h Harness) {
	s := newSuite(t, h, publisher.Config{})
	schema := s.c.Schema()
	// Every try at recording the first attempt fails, as with the database unreachable.
	s.exec(`CREATE SEQUENCE ` + schema + `.lost_records`)
	s.exec(`CREATE FUNCTION ` + schema + `.lose_records() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			IF nextval('` + schema + `.lost_records') <= 3 THEN
				RAISE EXCEPTION 'the database went away';
			END IF;
			RETURN NEW;
		END $$`)
	s.exec(`CREATE TRIGGER lose_records BEFORE INSERT ON ` + schema + `.attempt FOR EACH ROW EXECUTE FUNCTION ` + schema + `.lose_records()`)
	r := newReceiver(t, always(http.StatusOK))
	e, _ := s.create(r.URL, publisher.AllEvents)
	s.work()
	id := s.publish("a", nil)
	s.delivered(id)
	sameMessage(t, r, 2)
	if d := s.delivery(id); d.Attempts != 1 || !s.endpoint(e.ID).FailingSince.IsZero() {
		t.Errorf("%+v, endpoint %+v: want the one attempt recorded, nothing failing", d, s.endpoint(e.ID))
	}
}
