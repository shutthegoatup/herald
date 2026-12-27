package sms

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/shutthegoatup/herald"
	"github.com/shutthegoatup/herald/internal/engine"
	"github.com/shutthegoatup/herald/internal/storetest"
)

// scriptedLookup answers each text's lookup with its answer, or found with no events, and
// keeps what it was asked.
type scriptedLookup struct {
	mu      sync.Mutex
	answers map[ID]func(SentMessage) (LookedUp, error)
	asked   []SentMessage
}

func (l *scriptedLookup) LookupText(_ context.Context, t SentMessage) (LookedUp, error) {
	l.mu.Lock()
	l.asked = append(l.asked, t)
	answer := l.answers[t.ID]
	l.mu.Unlock()
	if answer == nil {
		return LookedUp{Found: true, ProviderID: t.ProviderID}, nil
	}
	return answer(t)
}

func (l *scriptedLookup) answer(id ID, f func(SentMessage) (LookedUp, error)) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.answers == nil {
		l.answers = map[ID]func(SentMessage) (LookedUp, error){}
	}
	l.answers[id] = f
}

func (l *scriptedLookup) times() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.asked)
}

func newSweptTexter(t *testing.T) (texterTest, *scriptedLookup) {
	t.Helper()
	l := &scriptedLookup{}
	return newTexter(t, TexterConfig{Lookup: l, LookupAfter: []time.Duration{time.Hour, 6 * time.Hour}}), l
}

func (tt texterTest) sweep(t testing.TB) Swept {
	t.Helper()
	s, err := tt.Sweep(t.Context(), 0)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// applyEvents applies every event run queued since from.
func (tt texterTest) applyEvents(t testing.TB, from int) {
	t.Helper()
	for _, run := range tt.events.Queued()[from:] {
		if _, err := tt.EventApplier().Attempt(t.Context(), run); err != nil {
			t.Fatal(err)
		}
	}
}

func TestASweepSettlesATextByWhatTheProviderHas(t *testing.T) {
	t.Parallel()
	tt, l := newSweptTexter(t)
	id := tt.sent(t)
	l.answer(id, func(s SentMessage) (LookedUp, error) {
		return LookedUp{Found: true, ProviderID: s.ProviderID, Events: []Event{{
			Provider: "twilio", Key: s.ProviderID + ":delivered:0", Kind: EventDelivered, ProviderID: s.ProviderID,
			Number: s.Recipient, ProviderStatus: "delivered",
		}}}, nil
	})
	if s := tt.sweep(t); s.LookedUp != 0 {
		t.Fatalf("a sweep before the lookup is due: %+v", s)
	}
	tt.clock.Advance(time.Hour)
	if s := tt.sweep(t); s.LookedUp != 1 || s.Events != 1 {
		t.Fatalf("Sweep = %+v, want one looked up, one event", s)
	}
	if got := l.asked[0]; got.ID != id || got.ProviderID != "SM1" || got.Recipient != ada || got.Body != "Your code is 123456" || got.SentAt.IsZero() {
		t.Errorf("asked about %+v", got)
	}
	tt.applyEvents(t, 0)
	if x := tt.get(t, id); x.State != StateDelivered {
		t.Errorf("text = %s, want delivered", x.State)
	}
	tt.clock.Advance(24 * time.Hour)
	if s := tt.sweep(t); s.LookedUp != 0 {
		t.Errorf("a delivered text was looked up again: %+v", s)
	}
}

func TestASentTextIsLookedUpTillTheScheduleEnds(t *testing.T) {
	t.Parallel()
	tt, l := newSweptTexter(t)
	id := tt.sent(t)
	tt.event(t, Event{Kind: EventSent, Message: id})
	tt.clock.Advance(time.Hour)
	tt.sweep(t)
	tt.clock.Advance(6 * time.Hour)
	tt.sweep(t)
	tt.clock.Advance(24 * time.Hour)
	tt.sweep(t)
	if n := l.times(); n != 2 || tt.get(t, id).State != StateSent {
		t.Errorf("asked %d times, state %s; want twice, the schedule's, still sent", n, tt.get(t, id).State)
	}
}

func TestAnUnknownTextTheProviderHasIsAcceptedUnderItsID(t *testing.T) {
	t.Parallel()
	tt, l := newSweptTexter(t)
	tt.sender.then(Result{Outcome: Unknown, Err: errors.New("lost")})
	id := tt.sent(t)
	l.answer(id, func(s SentMessage) (LookedUp, error) {
		if s.ProviderID != "" {
			t.Errorf("an unknown text was asked about under %q", s.ProviderID)
		}
		return LookedUp{Found: true, ProviderID: "SM9"}, nil
	})
	tt.clock.Advance(time.Hour)
	if s := tt.sweep(t); s.Accepted != 1 {
		t.Fatalf("Sweep = %+v, want one accepted", s)
	}
	if x := tt.get(t, id); x.State != StateAccepted || x.ProviderID != "SM9" || x.Sending {
		t.Errorf("text = %+v, want accepted as SM9", x)
	}
}

func TestAnUnknownTextFoundUnderAnotherTextsIDIsAcceptedWithoutIt(t *testing.T) {
	t.Parallel()
	tt, l := newSweptTexter(t)
	other, run := tt.send(t, "+447700900456", time.Time{})
	tt.attempt(t, t.Context(), run)
	tt.sender.then(Result{Outcome: Unknown, Err: errors.New("lost")})
	id := tt.sent(t)
	taken := tt.get(t, other).ProviderID
	l.answer(id, func(SentMessage) (LookedUp, error) { return LookedUp{Found: true, ProviderID: taken}, nil })
	tt.clock.Advance(time.Hour)
	tt.sweep(t)
	if x := tt.get(t, id); x.State != StateAccepted || x.ProviderID != "" {
		t.Errorf("text = %+v, want accepted with no id", x)
	}
}

func TestAnUnknownTextTheProviderNeverHadStaysUnknownAndUnsent(t *testing.T) {
	t.Parallel()
	tt, l := newSweptTexter(t)
	tt.sender.then(Result{Outcome: Unknown, Err: errors.New("lost")})
	id := tt.sent(t)
	l.answer(id, func(SentMessage) (LookedUp, error) { return LookedUp{}, nil })
	for _, wait := range []time.Duration{time.Hour, 6 * time.Hour, 24 * time.Hour} {
		tt.clock.Advance(wait)
		tt.sweep(t)
	}
	if x := tt.get(t, id); x.State != StateUnknown || len(tt.sender.sends()) != 1 || l.times() != 2 {
		t.Errorf("text = %s after %d sends, asked %d times; want unknown, sent once, asked twice", x.State, len(tt.sender.sends()), l.times())
	}
}

func TestABusyProviderEndsTheSweepUncounted(t *testing.T) {
	t.Parallel()
	tt, l := newSweptTexter(t)
	first, second := tt.sent(t), tt.sent(t)
	busy := func(SentMessage) (LookedUp, error) {
		return LookedUp{}, fmt.Errorf("twilio: 429: %w", herald.ErrProviderBusy)
	}
	l.answer(first, busy)
	l.answer(second, busy)
	tt.clock.Advance(time.Hour)
	s, err := tt.Sweep(t.Context(), 0)
	if !errors.Is(err, herald.ErrProviderBusy) || s.LookedUp != 1 || s.Failed != 1 || l.times() != 1 {
		t.Fatalf("Sweep = %+v, %v, asked %d; want it ended at the first, busy", s, err, l.times())
	}
	var lookups, failures int
	if err := storetest.Pool(t).QueryRow(t.Context(), "SELECT lookups, lookup_failures FROM "+tt.Schema()+".sms WHERE id = $1", first.String()).Scan(&lookups, &failures); err != nil {
		t.Fatal(err)
	}
	if lookups != 0 || failures != 0 {
		t.Errorf("a busy lookup counted: lookups %d, failures %d", lookups, failures)
	}
	if due := tt.lookupDue(t, first); !due.Equal(tt.clock.Now().Add(engine.LookupRetry)) {
		t.Errorf("due again at %v, want shortly, %v", due, tt.clock.Now().Add(engine.LookupRetry))
	}
	if due := tt.lookupDue(t, second); !due.Equal(tt.clock.Now()) {
		t.Errorf("the text after the busy one is due at %v, want untouched, %v", due, tt.clock.Now())
	}
}

func TestAFailedTextLookupIsTriedAgainSooner(t *testing.T) {
	t.Parallel()
	tt, l := newSweptTexter(t)
	id := tt.sent(t)
	l.answer(id, func(SentMessage) (LookedUp, error) { return LookedUp{}, errors.New("timeout") })
	tt.clock.Advance(time.Hour)
	if s := tt.sweep(t); s.Failed != 1 {
		t.Fatalf("Sweep = %+v, want one failed", s)
	}
	if due := tt.lookupDue(t, id); !due.Equal(tt.clock.Now().Add(engine.LookupRetry)) {
		t.Errorf("due again at %v, want after %v", due, engine.LookupRetry)
	}
}

func TestASweepNeedsALookup(t *testing.T) {
	t.Parallel()
	tt := newTexter(t, TexterConfig{})
	if _, err := tt.Sweep(t.Context(), 0); !errors.Is(err, ErrNoLookup) {
		t.Errorf("Sweep with no Lookup: %v, want ErrNoLookup", err)
	}
	tt, _ = newSweptTexter(t)
	if _, err := tt.Sweep(t.Context(), -1); !errors.Is(err, herald.ErrInvalidLimit) {
		t.Errorf("Sweep(-1): %v, want ErrInvalidLimit", err)
	}
}

func TestPruneDeletesOldTextsButKeepsQueuedOnesAndSuppressions(t *testing.T) {
	t.Parallel()
	tt := newTexter(t, TexterConfig{Retention: 24 * time.Hour})
	old := tt.sent(t)
	tt.event(t, Event{Kind: EventUndeliverable, Message: old})
	queued, _ := tt.send(t, "+447700900456", time.Time{})
	if _, err := tt.RecordEvent(t.Context(), Event{Provider: "twilio", Key: "pending", Kind: EventOptedOut, Number: "+447700900789"}); err != nil {
		t.Fatal(err)
	}
	tt.clock.Advance(25 * time.Hour)
	recent := tt.sent(t)
	pruned, err := tt.Prune(t.Context(), 0)
	if err != nil || pruned.Messages != 1 || pruned.Events != 1 || pruned.More {
		t.Fatalf("Prune = %+v, %v; want the old text and its event", pruned, err)
	}
	if _, err := tt.Get(t.Context(), "acme", old); !errors.Is(err, herald.ErrNotFound) {
		t.Errorf("the old text: %v, want pruned", err)
	}
	for _, id := range []ID{queued, recent} {
		if _, err := tt.Get(t.Context(), "acme", id); err != nil {
			t.Errorf("text %v was pruned: %v", id, err)
		}
	}
	if rs := tt.reasons(t); len(rs) != 1 {
		t.Errorf("suppressions after pruning: %q, want kept", rs)
	}
	var pending int
	if err := storetest.Pool(t).QueryRow(t.Context(), "SELECT count(*) FROM "+tt.Schema()+".sms_event WHERE applied_at IS NULL").Scan(&pending); err != nil || pending != 1 {
		t.Errorf("events not yet applied after pruning: %d, %v; want the one kept", pending, err)
	}
	forever := newTexter(t, TexterConfig{Retention: -1})
	forever.sent(t)
	forever.clock.Advance(1000 * 24 * time.Hour)
	if pruned, err := forever.Prune(t.Context(), 0); err != nil || pruned.Messages != 0 {
		t.Errorf("Prune with Retention -1 = %+v, %v; want nothing", pruned, err)
	}
}

func TestAnUnknownTextHeraldCantTellFromAnotherIsntGuessed(t *testing.T) {
	t.Parallel()
	tt, l := newSweptTexter(t)
	twin := tt.sent(t)
	tt.sender.then(Result{Outcome: Unknown, Err: errors.New("lost")})
	id := tt.sent(t)
	tt.clock.Advance(time.Hour)
	tt.sweep(t)
	for _, asked := range l.asked {
		if asked.ID == id {
			t.Errorf("an unknown text with a twin to the number was asked about")
		}
	}
	if x := tt.get(t, id); x.State != StateUnknown || x.ProviderID != "" {
		t.Errorf("text = %+v, want unknown still, no id", x)
	}
	if x := tt.get(t, twin); x.State != StateAccepted {
		t.Errorf("the twin = %s, want accepted", x.State)
	}
}

func TestAnUnknownTextLikeOneSentLongAgoIsLookedUp(t *testing.T) {
	t.Parallel()
	tt, l := newSweptTexter(t)
	tt.sent(t)
	tt.clock.Advance(48 * time.Hour)
	tt.sender.then(Result{Outcome: Unknown, Err: errors.New("lost")})
	id := tt.sent(t)
	l.answer(id, func(SentMessage) (LookedUp, error) { return LookedUp{Found: true, ProviderID: "SM9"}, nil })
	tt.clock.Advance(time.Hour)
	tt.sweep(t)
	if x := tt.get(t, id); x.State != StateAccepted || x.ProviderID != "SM9" {
		t.Errorf("text = %+v, want accepted as SM9", x)
	}
}

func TestALateAnswerUnderAnIDAnotherTextHoldsIsRecordedWithoutIt(t *testing.T) {
	t.Parallel()
	tt, _ := newSweptTexter(t)
	holder := tt.sent(t)
	taken := tt.get(t, holder).ProviderID
	sending, release := make(chan struct{}), make(chan struct{})
	tt.sender.mu.Lock()
	tt.sender.answers = []func(context.Context) Result{func(context.Context) Result {
		close(sending)
		<-release
		return Result{Outcome: Accepted, ID: taken, Status: 201}
	}}
	tt.sender.mu.Unlock()
	id, run := tt.send(t, "+447700900456", time.Time{})
	done := make(chan error, 1)
	go func() {
		_, err := tt.Attempt(t.Context(), run)
		done <- err
	}()
	<-sending
	close(release)
	if err := <-done; err != nil {
		t.Fatalf("a late answer under a held id: %v", err)
	}
	if x := tt.get(t, id); x.State != StateAccepted || x.ProviderID != "" {
		t.Errorf("text = %+v, want accepted without the id", x)
	}
}

func TestAFinalWordDuringALookupStands(t *testing.T) {
	t.Parallel()
	tt, l := newSweptTexter(t)
	id := tt.sent(t)
	l.answer(id, func(s SentMessage) (LookedUp, error) {
		tt.event(t, Event{Kind: EventDelivered, Message: s.ID})
		return LookedUp{Found: true, ProviderID: s.ProviderID}, nil
	})
	tt.clock.Advance(time.Hour)
	tt.sweep(t)
	if x, due := tt.get(t, id), tt.lookupDue(t, id); x.State != StateDelivered || !due.IsZero() {
		t.Errorf("text = %s, due %v; want delivered, not looked up again", x.State, due)
	}
}

func TestSweepsTogetherTakeEachTextOnce(t *testing.T) {
	t.Parallel()
	tt, l := newSweptTexter(t)
	for i := range 10 {
		id, run := tt.send(t, fmt.Sprintf("+4477009001%02d", i), time.Time{})
		tt.attempt(t, t.Context(), run)
		_ = id
	}
	tt.clock.Advance(time.Hour)
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			if _, err := tt.Sweep(t.Context(), 0); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	seen := map[ID]int{}
	for _, a := range l.asked {
		seen[a.ID]++
	}
	if len(seen) != 10 || len(l.asked) != 10 {
		t.Errorf("asked %d times about %d texts, want each of 10 once", len(l.asked), len(seen))
	}
}
