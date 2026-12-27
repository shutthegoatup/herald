package email

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/shutthegoatup/herald"
	"github.com/shutthegoatup/herald/internal/engine"
	"github.com/shutthegoatup/herald/internal/storetest"
)

// fakeLookup answers each email's lookup with what the test set for it, counting them.
type fakeLookup struct {
	mu      sync.Mutex
	answers map[ID]LookedUp
	err     error
	// errs, if set, are the errors of the next lookups, before err.
	errs  []error
	asked map[ID]int
	// during, if set, runs while an email is looked up, as an event that comes meanwhile.
	during func()
}

func (l *fakeLookup) LookupEmail(_ context.Context, e SentMessage) (LookedUp, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.asked == nil {
		l.asked = map[ID]int{}
	}
	l.asked[e.ID]++
	if l.during != nil {
		l.mu.Unlock()
		l.during()
		l.mu.Lock()
	}
	if len(l.errs) > 0 {
		err := l.errs[0]
		l.errs = l.errs[1:]
		if err != nil {
			return LookedUp{}, err
		}
	} else if l.err != nil {
		return LookedUp{}, l.err
	}
	return l.answers[e.ID], nil
}

func (l *fakeLookup) set(id ID, got LookedUp) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.answers == nil {
		l.answers = map[ID]LookedUp{}
	}
	l.answers[id] = got
}

func (l *fakeLookup) times(id ID) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.asked[id]
}

func (mt mailerTest) sweep(t testing.TB) Swept {
	t.Helper()
	s, err := mt.Sweep(t.Context(), 100)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// applyQueued applies the events queued since the first of runs.
func (mt mailerTest) applyQueued(t testing.TB, from int) {
	t.Helper()
	for _, run := range mt.events.Queued()[from:] {
		if _, err := mt.EventApplier().Attempt(t.Context(), run); err != nil {
			t.Fatal(err)
		}
	}
}

func (mt mailerTest) unknown(t testing.TB, to string) ID {
	t.Helper()
	mt.sender.then(Result{Outcome: Unknown, Step: StepMessage, Err: errors.New("connection lost")})
	id, run := mt.send(t, to, SendOptions{})
	mt.attempt(t, t.Context(), run)
	if e := mt.get(t, id); e.State != StateUnknown {
		t.Fatalf("email = %+v, want unknown", e)
	}
	return id
}

func TestAnEmailIsLookedUpOnItsSchedule(t *testing.T) {
	t.Parallel()
	lookup := &fakeLookup{}
	mt := newMailer(t, MailerConfig{Lookup: lookup})
	id := mt.accepted(t, "ada@example.org")
	var at []int
	for _, wait := range []time.Duration{59 * time.Minute, time.Minute, 6 * time.Hour, 24 * time.Hour, 72 * time.Hour, 1000 * time.Hour} {
		mt.clock.Advance(wait)
		mt.sweep(t)
		at = append(at, lookup.times(id))
	}
	if want := []int{0, 1, 2, 3, 4, 4}; !slices.Equal(at, want) {
		t.Errorf("looked up %v times after each wait, want %v", at, want)
	}
}

func TestALookupSettlesAnEmailByWhatTheProviderHas(t *testing.T) {
	t.Parallel()
	lookup := &fakeLookup{}
	mt := newMailer(t, MailerConfig{Lookup: lookup})
	id := mt.accepted(t, "ada@example.org")
	lookup.set(id, LookedUp{Found: true, Events: []Event{{
		Provider: "test", Key: "delivered:1", Kind: EventDelivered, Recipient: "ada@example.org", Payload: []byte(`{}`),
	}}})
	from := len(mt.events.Queued())
	mt.clock.Advance(time.Hour)
	if s := mt.sweep(t); s != (Swept{LookedUp: 1, Events: 1}) {
		t.Errorf("swept %+v, want one looked up, one event", s)
	}
	mt.applyQueued(t, from)
	if e := mt.get(t, id); e.State != StateDelivered {
		t.Errorf("email %+v, want delivered", e)
	}
	mt.clock.Advance(1000 * time.Hour)
	if s := mt.sweep(t); s.LookedUp != 0 {
		t.Errorf("an email with an outcome looked up again: %+v", s)
	}
}

func TestAnEventTheCallbackBroughtIsStoredOnce(t *testing.T) {
	t.Parallel()
	lookup := &fakeLookup{}
	mt := newMailer(t, MailerConfig{Lookup: lookup})
	id := mt.accepted(t, "ada@example.org")
	ev := Event{Provider: "test", Key: "bounce:7", Kind: EventSoftBounce, Message: id, Recipient: "ada@example.org", Detail: "452 4.2.2 full", Payload: []byte(`{}`)}
	if _, err := mt.RecordEvent(t.Context(), ev); err != nil {
		t.Fatal(err)
	}
	lookup.set(id, LookedUp{Found: true, Events: []Event{ev}})
	mt.clock.Advance(time.Hour)
	if s := mt.sweep(t); s != (Swept{LookedUp: 1}) {
		t.Errorf("swept %+v, want the event the callback brought not stored again", s)
	}
}

func TestAnUnknownEmailTheProviderHasIsAccepted(t *testing.T) {
	t.Parallel()
	lookup := &fakeLookup{}
	mt := newMailer(t, MailerConfig{Lookup: lookup})
	id := mt.unknown(t, "ada@example.org")
	lookup.set(id, LookedUp{Found: true})
	mt.clock.Advance(time.Hour)
	if s := mt.sweep(t); s != (Swept{LookedUp: 1, Accepted: 1}) {
		t.Errorf("swept %+v, want one accepted", s)
	}
	if e := mt.get(t, id); e.State != StateAccepted || e.AcceptedAt.IsZero() || e.Sending {
		t.Errorf("email %+v, want accepted", e)
	}
	mt.clock.Advance(6 * time.Hour)
	if s := mt.sweep(t); s.LookedUp != 1 {
		t.Errorf("an accepted email with no outcome: swept %+v, want it looked up again", s)
	}
}

func TestAnUnknownEmailTheProviderNeverHadStaysUnknownAndUnsent(t *testing.T) {
	t.Parallel()
	lookup := &fakeLookup{}
	mt := newMailer(t, MailerConfig{Lookup: lookup})
	id := mt.unknown(t, "ada@example.org")
	for range 20 {
		mt.clock.Advance(24 * time.Hour)
		mt.sweep(t)
	}
	if n := lookup.times(id); n != 4 {
		t.Errorf("looked up %d times, want 4", n)
	}
	if e := mt.get(t, id); e.State != StateUnknown || len(mt.sender.sends()) != 1 {
		t.Errorf("email %+v after %d sends, want unknown, sent once", e, len(mt.sender.sends()))
	}
}

func TestAFailedLookupIsTriedAgainSoonUncounted(t *testing.T) {
	t.Parallel()
	lookup := &fakeLookup{err: errors.New("provider down")}
	mt := newMailer(t, MailerConfig{Lookup: lookup})
	id := mt.accepted(t, "ada@example.org")
	mt.clock.Advance(time.Hour)
	if s := mt.sweep(t); s != (Swept{LookedUp: 1, Failed: 1}) {
		t.Errorf("swept %+v, want one failed", s)
	}
	lookup.mu.Lock()
	lookup.err = nil
	lookup.mu.Unlock()
	mt.clock.Advance(engine.LookupRetry)
	if s := mt.sweep(t); s != (Swept{LookedUp: 1}) {
		t.Errorf("after the retry wait: swept %+v, want it looked up", s)
	}
	// The failed lookup didn't count: the next is the schedule's second, six hours on.
	mt.clock.Advance(6*time.Hour - time.Second)
	if mt.sweep(t); lookup.times(id) != 2 {
		t.Errorf("looked up %d times before the second wait was up, want 2", lookup.times(id))
	}
	mt.clock.Advance(time.Second)
	if mt.sweep(t); lookup.times(id) != 3 {
		t.Errorf("looked up %d times, want 3", lookup.times(id))
	}
}

func TestFailedLookupsInARowWaitLonger(t *testing.T) {
	t.Parallel()
	lookup := &fakeLookup{err: errors.New("provider down")}
	mt := newMailer(t, MailerConfig{Lookup: lookup})
	id := mt.accepted(t, "ada@example.org")
	mt.clock.Advance(time.Hour)
	mt.sweep(t)
	mt.clock.Advance(engine.LookupRetry)
	mt.sweep(t)
	if n := lookup.times(id); n != 2 {
		t.Fatalf("looked up %d times, want 2: the first retry waits lookupRetry", n)
	}
	mt.clock.Advance(engine.LookupRetry)
	if mt.sweep(t); lookup.times(id) != 2 {
		t.Errorf("looked up %d times one retry wait after the second failure, want 2: it waits twice as long", lookup.times(id))
	}
	mt.clock.Advance(engine.LookupRetry)
	if mt.sweep(t); lookup.times(id) != 3 {
		t.Errorf("looked up %d times, want 3", lookup.times(id))
	}
}

func TestASweepGoesOnPastAnEmailItCantSettle(t *testing.T) {
	t.Parallel()
	lookup := &fakeLookup{}
	mt := newMailer(t, MailerConfig{Lookup: lookup})
	// The email that can't be settled is due first.
	bad := mt.accepted(t, "ada@example.org")
	mt.clock.Advance(time.Second)
	good := mt.accepted(t, "grace@example.org")
	lookup.answers = map[ID]LookedUp{
		bad:  {Found: true, Events: []Event{{Provider: "test", Key: "bad"}}},
		good: {Found: true, Events: []Event{event(good, "grace@example.org", EventDelivered, "")}},
	}
	mt.clock.Advance(time.Hour)
	s, err := mt.Sweep(t.Context(), 100)
	if !errors.Is(err, ErrInvalidEvent) {
		t.Errorf("Sweep error %v, want ErrInvalidEvent", err)
	}
	if s != (Swept{LookedUp: 2, Events: 1, Failed: 1}) {
		t.Errorf("swept %+v, want both looked up, the good one's event stored", s)
	}
}

func TestASweepTakesEachEmailOnce(t *testing.T) {
	t.Parallel()
	lookup := &fakeLookup{}
	mt := newMailer(t, MailerConfig{Lookup: lookup})
	a, b := mt.accepted(t, "ada@example.org"), mt.accepted(t, "grace@example.org")
	mt.clock.Advance(time.Hour)
	for range 2 {
		if s, err := mt.Sweep(t.Context(), 1); err != nil || s.LookedUp != 1 {
			t.Fatalf("Sweep(1) = %+v, %v; want one looked up", s, err)
		}
	}
	if lookup.times(a) != 1 || lookup.times(b) != 1 {
		t.Errorf("looked up %d and %d times, want each once", lookup.times(a), lookup.times(b))
	}
	if s := mt.sweep(t); s.LookedUp != 0 {
		t.Errorf("a third sweep: %+v, want nothing due", s)
	}
}

func TestSweepNeedsALookup(t *testing.T) {
	t.Parallel()
	mt := newMailer(t, MailerConfig{})
	mt.accepted(t, "ada@example.org")
	if _, err := mt.Sweep(t.Context(), 10); !errors.Is(err, ErrNoLookup) {
		t.Errorf("Sweep with no lookup = %v, want ErrNoLookup", err)
	}
	for _, after := range [][]time.Duration{{0}, {}} {
		if _, err := NewMailer(storetest.Pool(t), MailerConfig{Queue: &storetest.Queue{}, Sender: &scriptedSender{}, LookupAfter: after}); err == nil {
			t.Errorf("LookupAfter %v: nil error", after)
		}
	}
}

func TestAnOutcomeThatComesDuringALookupStands(t *testing.T) {
	t.Parallel()
	lookup := &fakeLookup{}
	mt := newMailer(t, MailerConfig{Lookup: lookup})
	id := mt.unknown(t, "ada@example.org")
	lookup.set(id, LookedUp{Found: true})
	lookup.during = func() { mt.apply(t, event(id, "ada@example.org", EventHardBounce, "5.1.1")) }
	mt.clock.Advance(time.Hour)
	if s := mt.sweep(t); s != (Swept{LookedUp: 1}) {
		t.Errorf("swept %+v, want none accepted", s)
	}
	if e := mt.get(t, id); e.State != StateBounced {
		t.Errorf("email %+v, want the bounce that came meanwhile", e)
	}
	lookup.during = nil
	mt.clock.Advance(1000 * time.Hour)
	if s := mt.sweep(t); s.LookedUp != 0 {
		t.Errorf("a bounced email looked up again: %+v", s)
	}
}

func TestAnEmailBeingLookedUpIsLeftToItsSweep(t *testing.T) {
	t.Parallel()
	lookup := &fakeLookup{}
	mt := newMailer(t, MailerConfig{Lookup: lookup})
	id := mt.accepted(t, "ada@example.org")
	var during Swept
	lookup.during = func() {
		lookup.during = nil
		during = mt.sweep(t)
	}
	mt.clock.Advance(time.Hour)
	mt.sweep(t)
	if during.LookedUp != 0 || lookup.times(id) != 1 {
		t.Errorf("a sweep during the lookup took %+v; looked up %d times, want once", during, lookup.times(id))
	}
}

// sweeper is another Mailer of mt's deployment, which sweeps through lookup.
func (mt mailerTest) sweeper(t testing.TB, lookup Lookup) *Mailer {
	t.Helper()
	m, err := NewMailer(storetest.Pool(t), MailerConfig{
		Schema: mt.Schema(), Queue: &storetest.Queue{}, EventQueue: mt.events, Sender: &scriptedSender{}, Now: mt.clock.Now, Logger: storetest.Quiet, Lookup: lookup,
	})
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func TestAnEmailIsLookedUpThoughTheMailerThatSentItHasNoLookup(t *testing.T) {
	t.Parallel()
	mt := newMailer(t, MailerConfig{})
	id := mt.accepted(t, "ada@example.org")
	lookup := &fakeLookup{}
	mt.clock.Advance(time.Hour)
	if s, err := mt.sweeper(t, lookup).Sweep(t.Context(), 10); err != nil || s.LookedUp != 1 || lookup.times(id) != 1 {
		t.Errorf("Sweep = %+v, %v; want the email the sender settled looked up", s, err)
	}
}

func TestAnAbandonedEmailThatMayHaveBeenSentIsLookedUp(t *testing.T) {
	t.Parallel()
	lookup := &fakeLookup{}
	mt := newMailer(t, MailerConfig{Lookup: lookup})
	marked, run := mt.send(t, "grace@example.org", SendOptions{})
	if _, err := storetest.Pool(t).Exec(t.Context(), "UPDATE "+mt.Schema()+".email SET sending_at = $1 WHERE id = $2", mt.clock.Now(), marked); err != nil {
		t.Fatal(err)
	}
	unsent, run2 := mt.send(t, "ada@example.org", SendOptions{})
	if err := mt.Abandon(t.Context(), run, run2); err != nil {
		t.Fatal(err)
	}
	lookup.set(marked, LookedUp{Found: true})
	mt.clock.Advance(59 * time.Minute)
	if s := mt.sweep(t); s.LookedUp != 0 {
		t.Errorf("before the hour: swept %+v", s)
	}
	mt.clock.Advance(time.Minute)
	if s := mt.sweep(t); s != (Swept{LookedUp: 1, Accepted: 1}) || lookup.times(unsent) != 0 {
		t.Errorf("swept %+v, want only the marked one, accepted", s)
	}
}

func TestALookupCtxEndedIsAFailure(t *testing.T) {
	t.Parallel()
	lookup := &fakeLookup{}
	mt := newMailer(t, MailerConfig{Lookup: lookup})
	id := mt.accepted(t, "ada@example.org")
	ctx, cancel := context.WithCancel(t.Context())
	lookup.during = func() {
		lookup.during = nil
		cancel()
	}
	lookup.errs = []error{context.Canceled}
	mt.clock.Advance(time.Hour)
	if s, err := mt.Sweep(ctx, 10); err != nil || s != (Swept{LookedUp: 1, Failed: 1}) {
		t.Errorf("a cancelled sweep: %+v, %v; want its lookup failed", s, err)
	}
	if s := mt.sweep(t); s.LookedUp != 0 {
		t.Errorf("right after: %+v, want it left until its retry", s)
	}
	mt.clock.Advance(engine.LookupRetry)
	if s := mt.sweep(t); s != (Swept{LookedUp: 1}) {
		t.Errorf("at its retry: %+v, want it looked up", s)
	}
	// The failure didn't count against the schedule: the next is six hours on.
	mt.clock.Advance(6 * time.Hour)
	if mt.sweep(t); lookup.times(id) != 3 {
		t.Errorf("looked up %d times, want 3", lookup.times(id))
	}
}

func TestAnAnswerThatCantBeStoredIsNotAFailure(t *testing.T) {
	t.Parallel()
	lookup := &fakeLookup{}
	mt := newMailer(t, MailerConfig{Lookup: lookup})
	id := mt.accepted(t, "ada@example.org")
	lookup.set(id, LookedUp{Found: true, Events: []Event{{Provider: "test", Key: "k", Kind: EventDelivered, Recipient: "ada@example.org", Payload: []byte(`{}`)}}})
	rename := func(from, to string) {
		if _, err := storetest.Pool(t).Exec(t.Context(), "ALTER TABLE "+mt.Schema()+"."+from+" RENAME TO "+to); err != nil {
			t.Fatal(err)
		}
	}
	lookup.during = func() { rename("email_event", "gone") }
	mt.clock.Advance(time.Hour)
	if s, err := mt.Sweep(t.Context(), 10); err == nil || s.Failed != 0 {
		t.Fatalf("Sweep = %+v, %v; want the store's error, no failure", s, err)
	}
	lookup.during = nil
	rename("gone", "email_event")
	var failures int
	if err := storetest.Pool(t).QueryRow(t.Context(), "SELECT lookup_failures FROM "+mt.Schema()+".email WHERE id = $1", uuid.UUID(id)).Scan(&failures); err != nil || failures != 0 {
		t.Errorf("lookup_failures = %d, %v; want the store's error not counted", failures, err)
	}
	mt.clock.Advance(engine.LookupRetry)
	if s := mt.sweep(t); s != (Swept{LookedUp: 1, Events: 1}) {
		t.Errorf("once the store is back: swept %+v, want the event stored", s)
	}
}

func TestALookupGivingInvalidEventsEnds(t *testing.T) {
	t.Parallel()
	lookup := &fakeLookup{}
	mt := newMailer(t, MailerConfig{Lookup: lookup})
	id := mt.accepted(t, "ada@example.org")
	lookup.set(id, LookedUp{Found: true, Events: []Event{{Kind: EventDelivered, Recipient: "ada@example.org"}}})
	for range 7 * 24 * 6 {
		mt.clock.Advance(10 * time.Minute)
		if _, err := mt.Sweep(t.Context(), 10); err != nil && !errors.Is(err, ErrInvalidEvent) {
			t.Fatal(err)
		}
	}
	if n, want := lookup.times(id), engine.MaxLookupFailures*len(DefaultLookupAfter()); n != want {
		t.Errorf("looked up %d times over a week, want %d", n, want)
	}
}

func TestASweepWhoseClaimWasTakenLeavesTheOthersSchedule(t *testing.T) {
	t.Parallel()
	lookup := &fakeLookup{}
	mt := newMailer(t, MailerConfig{Lookup: lookup})
	id := mt.accepted(t, "ada@example.org")
	lookup.during = func() {
		lookup.during = nil
		mt.clock.Advance(engine.LookupLease)
		mt.sweep(t)
	}
	mt.clock.Advance(time.Hour)
	mt.sweep(t)
	if n := lookup.times(id); n != 2 {
		t.Fatalf("looked up %d times, want the lease taken over", n)
	}
	// One lookup was counted, by the sweep that held the claim: the next is six hours on.
	mt.clock.Advance(6 * time.Hour)
	if mt.sweep(t); lookup.times(id) != 3 {
		t.Errorf("looked up %d times, want 3", lookup.times(id))
	}
}

func TestALookupThatAlwaysFailsEnds(t *testing.T) {
	t.Parallel()
	lookup := &fakeLookup{err: errors.New("401 Unauthorized")}
	mt := newMailer(t, MailerConfig{Lookup: lookup})
	id := mt.accepted(t, "ada@example.org")
	for range 7 * 24 * 6 {
		mt.clock.Advance(10 * time.Minute)
		mt.sweep(t)
	}
	if n, want := lookup.times(id), engine.MaxLookupFailures*len(DefaultLookupAfter()); n != want {
		t.Errorf("looked up %d times over a week, want %d", n, want)
	}
}

func TestASweepWhoseClaimWasTakenLeavesTheOthersRetry(t *testing.T) {
	t.Parallel()
	// The lookup of the sweep that took the claim over answers first, and fails; the one
	// whose lease ran out then succeeds.
	lookup := &fakeLookup{errs: []error{errors.New("provider down"), nil}}
	mt := newMailer(t, MailerConfig{Lookup: lookup})
	id := mt.accepted(t, "ada@example.org")
	lookup.during = func() {
		lookup.during = nil
		mt.clock.Advance(engine.LookupLease)
		mt.sweep(t)
	}
	mt.clock.Advance(time.Hour)
	mt.sweep(t)
	mt.clock.Advance(engine.LookupRetry)
	if mt.sweep(t); lookup.times(id) != 3 {
		t.Errorf("looked up %d times, want the failed one retried", lookup.times(id))
	}
}

func TestAnUnknownEmailAcceptedLateStartsItsLookupsAgain(t *testing.T) {
	t.Parallel()
	lookup := &fakeLookup{}
	mt := newMailer(t, MailerConfig{Lookup: lookup})
	sending, release := make(chan struct{}), make(chan struct{})
	mt.sender.answers = []func(context.Context) Result{func(context.Context) Result {
		close(sending)
		<-release
		return Result{Outcome: Accepted, Code: 250}
	}}
	id, run := mt.send(t, "ada@example.org", SendOptions{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = mt.Attempt(t.Context(), run)
	}()
	<-sending
	mt.clock.Advance(mt.sendLimit + mt.grace + engine.SendSlack)
	mt.attempt(t, t.Context(), run)
	mt.clock.Advance(time.Hour)
	if s := mt.sweep(t); s.LookedUp != 1 {
		t.Fatalf("the unknown email: swept %+v, want it looked up", s)
	}
	close(release)
	<-done
	if e := mt.get(t, id); e.State != StateAccepted {
		t.Fatalf("email = %+v, want accepted", e)
	}
	mt.clock.Advance(time.Hour)
	mt.sweep(t)
	mt.clock.Advance(6 * time.Hour)
	if mt.sweep(t); lookup.times(id) != 3 {
		t.Errorf("looked up %d times, want the schedule started again on acceptance", lookup.times(id))
	}
}

func TestSweepsLimitIsBounded(t *testing.T) {
	t.Parallel()
	mt := newMailer(t, MailerConfig{Lookup: &fakeLookup{}})
	for _, limit := range []int{-1, 501} {
		if _, err := mt.Sweep(t.Context(), limit); !errors.Is(err, herald.ErrInvalidLimit) {
			t.Errorf("Sweep(%d) = %v, want ErrInvalidLimit", limit, err)
		}
	}
	for range 3 {
		mt.accepted(t, "ada@example.org")
	}
	mt.clock.Advance(time.Hour)
	if s, err := mt.Sweep(t.Context(), 0); err != nil || s.LookedUp != 3 {
		t.Errorf("Sweep(0) = %+v, %v; want all three, as 0 is 50", s, err)
	}
}
