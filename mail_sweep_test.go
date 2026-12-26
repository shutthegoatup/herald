package herald

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/shutthegoatup/herald/email"
)

// fakeLookup answers each email's lookup with what the test set for it, counting them.
type fakeLookup struct {
	mu      sync.Mutex
	answers map[EmailID]LookedUp
	err     error
	asked   map[EmailID]int
	// during, if set, runs while an email is looked up, as an event that comes meanwhile.
	during func()
}

func (l *fakeLookup) LookupEmail(_ context.Context, e SentEmail) (LookedUp, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.asked == nil {
		l.asked = map[EmailID]int{}
	}
	l.asked[e.ID]++
	if l.during != nil {
		l.mu.Unlock()
		l.during()
		l.mu.Lock()
	}
	if l.err != nil {
		return LookedUp{}, l.err
	}
	return l.answers[e.ID], nil
}

func (l *fakeLookup) set(id EmailID, got LookedUp) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.answers == nil {
		l.answers = map[EmailID]LookedUp{}
	}
	l.answers[id] = got
}

func (l *fakeLookup) times(id EmailID) int {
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
	for _, run := range mt.events.queued()[from:] {
		if _, err := mt.Events().Attempt(t.Context(), run); err != nil {
			t.Fatal(err)
		}
	}
}

func (mt mailerTest) unknown(t testing.TB, to string) EmailID {
	t.Helper()
	mt.sender.then(email.Result{Outcome: email.Unknown, Step: email.StepMessage, Err: errors.New("connection lost")})
	id, run := mt.send(t, to, SendOptions{})
	mt.attempt(t, t.Context(), run)
	if e := mt.get(t, id); e.State != EmailUnknown {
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
	lookup.set(id, LookedUp{Found: true, Events: []EmailEvent{{
		Provider: "test", Key: "delivered:1", Kind: EventDelivered, Recipient: "ada@example.org", Payload: []byte(`{}`),
	}}})
	from := len(mt.events.queued())
	mt.clock.Advance(time.Hour)
	if s := mt.sweep(t); s != (Swept{LookedUp: 1, Events: 1}) {
		t.Errorf("swept %+v, want one looked up, one event", s)
	}
	mt.applyQueued(t, from)
	if e := mt.get(t, id); e.State != EmailDelivered {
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
	ev := EmailEvent{Provider: "test", Key: "bounce:7", Kind: EventSoftBounce, Email: id, Recipient: "ada@example.org", Detail: "452 4.2.2 full", Payload: []byte(`{}`)}
	if _, err := mt.RecordEvent(t.Context(), ev); err != nil {
		t.Fatal(err)
	}
	lookup.set(id, LookedUp{Found: true, Events: []EmailEvent{ev}})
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
	if e := mt.get(t, id); e.State != EmailAccepted || e.AcceptedAt.IsZero() || e.Sending {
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
	if e := mt.get(t, id); e.State != EmailUnknown || len(mt.sender.sends()) != 1 {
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
	mt.clock.Advance(lookupRetry)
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
	if _, err := NewMailer(pool(t), MailerConfig{Queue: &fakeQueue{}, Sender: &scriptedSender{}, LookupAfter: []time.Duration{0}}); err == nil {
		t.Error("a zero LookupAfter wait: nil error")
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
	if e := mt.get(t, id); e.State != EmailBounced {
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
