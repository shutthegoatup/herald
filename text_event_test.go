package herald

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/shutthegoatup/herald/sms"
)

// event records ev and applies it, returning what was stored.
func (tt texterTest) event(t testing.TB, ev TextEvent) Next {
	t.Helper()
	if ev.Provider == "" {
		ev.Provider = "twilio"
	}
	if ev.Key == "" {
		ev.Key = string(ev.Kind) + ev.Number + ev.ProviderID + ev.Message.String() + tt.clock.Now().String()
	}
	if ev.Number == "" {
		ev.Number = ada
	}
	before := len(tt.events.queued())
	stored, err := tt.RecordEvent(t.Context(), ev)
	if err != nil || !stored {
		t.Fatalf("RecordEvent: %v, %v", stored, err)
	}
	runs := tt.events.queued()
	if len(runs) != before+1 {
		t.Fatalf("RecordEvent queued %d runs, want 1", len(runs)-before)
	}
	next, err := tt.EventApplier().Attempt(t.Context(), runs[len(runs)-1])
	if err != nil {
		t.Fatal(err)
	}
	return next
}

func (tt texterTest) sent(t testing.TB) TextID {
	t.Helper()
	id, run := tt.send(t, ada, time.Time{})
	tt.attempt(t, t.Context(), run)
	return id
}

func (tt texterTest) reasons(t testing.TB) []TextSuppressionReason {
	t.Helper()
	ss, err := tt.Suppressions(t.Context(), ada)
	if err != nil {
		t.Fatal(err)
	}
	var rs []TextSuppressionReason
	for _, s := range ss {
		rs = append(rs, s.Reason)
	}
	return rs
}

func TestATextMovesOnByItsStatusesAndNeverBack(t *testing.T) {
	t.Parallel()
	tt := newTexter(t, TexterConfig{})
	id := tt.sent(t)
	for _, step := range []struct {
		kind sms.EventKind
		want TextState
	}{
		{sms.EventSent, TextSent},
		{sms.EventDelivered, TextDelivered},
		{sms.EventSent, TextDelivered},
		{sms.EventFailed, TextDelivered},
	} {
		tt.clock.Advance(time.Second)
		tt.event(t, TextEvent{Kind: step.kind, Message: id})
		if x := tt.get(t, id); x.State != step.want {
			t.Fatalf("after %s: %s, want %s", step.kind, x.State, step.want)
		}
	}
	if due := tt.lookupDue(t, id); !due.IsZero() {
		t.Errorf("a delivered text is still to be looked up at %v", due)
	}
}

func TestAnUndeliveredTextSaysWhy(t *testing.T) {
	t.Parallel()
	tt := newTexter(t, TexterConfig{})
	id := tt.sent(t)
	tt.event(t, TextEvent{Kind: sms.EventUnreachable, Message: id, ProviderStatus: "undelivered", Code: 30003})
	if x := tt.get(t, id); x.State != TextUndelivered || x.Undelivered != sms.EventUnreachable {
		t.Errorf("text = %+v, want undelivered as unreachable", x)
	}
	if rs := tt.reasons(t); len(rs) != 0 {
		t.Errorf("an unreachable handset suppressed %q", rs)
	}
}

func TestAStatusSettlesAnUnknownTextUnderTheProvidersID(t *testing.T) {
	t.Parallel()
	tt := newTexter(t, TexterConfig{})
	tt.sender.then(sms.Result{Outcome: sms.Unknown, Err: errors.New("connection lost")})
	id := tt.sent(t)
	tt.event(t, TextEvent{Kind: sms.EventOther, ProviderStatus: "queued", Message: id, ProviderID: "SM42"})
	if x := tt.get(t, id); x.State != TextAccepted || x.ProviderID != "SM42" || x.AcceptedAt.IsZero() {
		t.Errorf("text = %+v, want accepted as SM42", x)
	}
	tt.event(t, TextEvent{Kind: sms.EventDelivered, ProviderID: "SM42"})
	if x := tt.get(t, id); x.State != TextDelivered {
		t.Errorf("a status naming only the provider's id: %s, want delivered", x.State)
	}
	evs, err := tt.Events(t.Context(), "acme", id)
	if err != nil || len(evs) != 2 || evs[1].Result != TextResultApplied || evs[1].ProviderID != "SM42" {
		t.Errorf("Events = %+v, %v; want both, the second found by the provider's id", evs, err)
	}
}

func TestAStatusAheadOfTheSendsRecordWaits(t *testing.T) {
	t.Parallel()
	tt := newTexter(t, TexterConfig{})
	id, run := tt.send(t, ada, time.Time{})
	if _, err := tt.db.Exec(t.Context(), "UPDATE "+tt.schema+".sms SET sending_at = now() WHERE id = $1", id.String()); err != nil {
		t.Fatal(err)
	}
	if next := tt.event(t, TextEvent{Kind: sms.EventDelivered, Message: id}); next.Kind != NextWait || next.After != eventSendWait {
		t.Fatalf("next = %+v, want a wait for the send's record", next)
	}
	if _, err := tt.db.Exec(t.Context(), "UPDATE "+tt.schema+".sms SET sending_at = NULL WHERE id = $1", id.String()); err != nil {
		t.Fatal(err)
	}
	tt.attempt(t, t.Context(), run)
	if next, err := tt.EventApplier().Attempt(t.Context(), tt.events.queued()[0]); err != nil || next.Kind != NextDone {
		t.Fatalf("after the record: %+v, %v", next, err)
	}
	if x := tt.get(t, id); x.State != TextDelivered {
		t.Errorf("text = %s, want delivered once the send was recorded", x.State)
	}
}

func TestAStatusOfAnotherNumberOrOfNoTextDoesNothing(t *testing.T) {
	t.Parallel()
	tt := newTexter(t, TexterConfig{})
	id := tt.sent(t)
	tt.event(t, TextEvent{Kind: sms.EventUndeliverable, Message: id, Number: "+447700900999"})
	tt.event(t, TextEvent{Kind: sms.EventUndeliverable, ProviderID: "SM-nobody"})
	if x := tt.get(t, id); x.State != TextAccepted {
		t.Errorf("text = %s, want accepted still", x.State)
	}
	if rs := tt.reasons(t); len(rs) != 0 {
		t.Errorf("suppressed %q", rs)
	}
	evs, _ := tt.Events(t.Context(), "acme", id)
	if len(evs) != 1 || evs[0].Result != TextResultMismatched {
		t.Errorf("Events = %+v, want the one mismatched", evs)
	}
}

func TestAStatusOfAnUnsentTextDoesNothing(t *testing.T) {
	t.Parallel()
	tt := newTexter(t, TexterConfig{})
	tt.sender.then(sms.Result{Outcome: sms.Refused, Status: 400, Err: errors.New("no")})
	id := tt.sent(t)
	tt.event(t, TextEvent{Kind: sms.EventUndeliverable, Message: id})
	if evs, _ := tt.Events(t.Context(), "acme", id); len(evs) != 1 || evs[0].Result != TextResultUnsent {
		t.Errorf("Events = %+v, want unsent", evs)
	}
	if rs := tt.reasons(t); len(rs) != 0 {
		t.Errorf("suppressed %q", rs)
	}
}

func TestAnUndeliverableNumberIsSuppressed(t *testing.T) {
	t.Parallel()
	tt := newTexter(t, TexterConfig{})
	id := tt.sent(t)
	tt.event(t, TextEvent{Kind: sms.EventUndeliverable, Message: id, Code: 21614})
	if rs := tt.reasons(t); !slices.Equal(rs, []TextSuppressionReason{TextSuppressedUndeliverable}) {
		t.Errorf("suppressed %q, want undeliverable", rs)
	}
	if a := tt.log.applied; len(a) != 1 || a[0].Suppressed != TextSuppressedUndeliverable || a[0].Message != id || a[0].Code != 21614 {
		t.Errorf("applied %+v", a)
	}
}

func TestThreeSuspectTextsInAWeekSuppressTheNumberTillADelivery(t *testing.T) {
	t.Parallel()
	tt := newTexter(t, TexterConfig{})
	earlier := tt.sent(t)
	suspect := func() {
		id := tt.sent(t)
		tt.clock.Advance(time.Hour)
		tt.event(t, TextEvent{Kind: sms.EventSuspectNumber, Message: id, Code: 30005})
		tt.event(t, TextEvent{Kind: sms.EventSuspectNumber, Message: id, Code: 30006, Key: "again" + id.String()})
	}
	suspect()
	suspect()
	if rs := tt.reasons(t); len(rs) != 0 {
		t.Fatalf("two suspect texts suppressed %q", rs)
	}
	suspect()
	if rs := tt.reasons(t); !slices.Equal(rs, []TextSuppressionReason{TextSuppressedSuspectNumber}) {
		t.Fatalf("three suspect texts: suppressed %q, want suspect_number", rs)
	}
	tt.clock.Advance(time.Hour)
	tt.event(t, TextEvent{Kind: sms.EventDelivered, Message: earlier})
	if rs := tt.reasons(t); len(rs) != 0 {
		t.Fatalf("a delivery left the number suppressed as suspect: %q", rs)
	}
	suspect()
	suspect()
	if rs := tt.reasons(t); len(rs) != 0 {
		t.Errorf("suspect texts after a delivery counted those before it: %q", rs)
	}
}

func TestSuspectTextsOutsideTheWeekDontCount(t *testing.T) {
	t.Parallel()
	tt := newTexter(t, TexterConfig{})
	for range 3 {
		id := tt.sent(t)
		tt.event(t, TextEvent{Kind: sms.EventSuspectNumber, Message: id})
		tt.clock.Advance(4 * 24 * time.Hour)
	}
	if rs := tt.reasons(t); len(rs) != 0 {
		t.Errorf("suspect texts a fortnight apart suppressed %q", rs)
	}
}

func TestAnOptOutStopsTextsTillTheOptIn(t *testing.T) {
	t.Parallel()
	tt := newTexter(t, TexterConfig{})
	tt.event(t, TextEvent{Kind: sms.EventOptedOut, ProviderID: "SM-inbound-1", Detail: "STOP"})
	if rs := tt.reasons(t); !slices.Equal(rs, []TextSuppressionReason{TextSuppressedOptedOut}) {
		t.Fatalf("suppressed %q, want opted_out", rs)
	}
	if err := tt.Suppress(t.Context(), ada, ""); err != nil {
		t.Fatal(err)
	}
	if err := tt.Unsuppress(t.Context(), ada); !errors.Is(err, ErrOptedOut) {
		t.Errorf("Unsuppress of an opt-out: %v, want ErrOptedOut", err)
	}
	if rs := tt.reasons(t); len(rs) != 2 {
		t.Errorf("Unsuppress of an opt-out cleared some: %q left", rs)
	}
	if _, err := tt.db.Exec(t.Context(), "DELETE FROM "+tt.schema+".sms_suppression WHERE reason = 'manual'"); err != nil {
		t.Fatal(err)
	}
	id, run := tt.send(t, ada, time.Time{})
	tt.attempt(t, t.Context(), run)
	if x := tt.get(t, id); x.Failure != TextFailureSuppressed {
		t.Errorf("a text to an opted-out number: %+v, want suppressed", x)
	}
	tt.clock.Advance(time.Minute)
	tt.event(t, TextEvent{Kind: sms.EventOptedIn, Detail: "START"})
	if rs := tt.reasons(t); len(rs) != 0 {
		t.Errorf("after the opt-in: suppressed %q", rs)
	}
	tt.clock.Advance(time.Minute)
	tt.event(t, TextEvent{Kind: sms.EventOptedIn, Detail: "START", Key: "again"})
	if a := tt.log.applied; len(a) != 3 || a[0].Suppressed != TextSuppressedOptedOut || a[1].Unsuppressed != TextSuppressedOptedOut ||
		a[1].Message != (TextID{}) || a[2].Unsuppressed != "" {
		t.Errorf("applied %+v; want the opt-out suppressing, the opt-in clearing, a second clearing nothing", a)
	}
}

func TestAnOptAppliedLateDoesntUndoANewerOne(t *testing.T) {
	t.Parallel()
	for _, order := range []struct {
		name  string
		first sms.EventKind
		then  sms.EventKind
		want  []TextSuppressionReason
	}{
		{"stop then start", sms.EventOptedOut, sms.EventOptedIn, nil},
		{"start then stop", sms.EventOptedIn, sms.EventOptedOut, []TextSuppressionReason{TextSuppressedOptedOut}},
	} {
		tt := newTexter(t, TexterConfig{})
		record := func(k sms.EventKind) RunID {
			if _, err := tt.RecordEvent(t.Context(), TextEvent{Provider: "twilio", Key: string(k), Kind: k, Number: ada}); err != nil {
				t.Fatal(err)
			}
			runs := tt.events.queued()
			return runs[len(runs)-1]
		}
		first := record(order.first)
		tt.clock.Advance(time.Minute)
		then := record(order.then)
		for _, run := range []RunID{then, first} {
			if _, err := tt.EventApplier().Attempt(t.Context(), run); err != nil {
				t.Fatal(err)
			}
		}
		if rs := tt.reasons(t); !slices.Equal(rs, order.want) {
			t.Errorf("%s, applied in reverse: suppressed %q, want %q", order.name, rs, order.want)
		}
	}
}

func TestAnOptOutOnAStatusFailsItsTextAndSuppressesTheNumber(t *testing.T) {
	t.Parallel()
	tt := newTexter(t, TexterConfig{})
	id := tt.sent(t)
	tt.event(t, TextEvent{Kind: sms.EventOptedOut, Message: id, ProviderStatus: "undelivered", Code: 21610})
	if x := tt.get(t, id); x.State != TextUndelivered || x.Undelivered != sms.EventOptedOut {
		t.Errorf("text = %+v, want undelivered as opted out", x)
	}
	if rs := tt.reasons(t); !slices.Equal(rs, []TextSuppressionReason{TextSuppressedOptedOut}) {
		t.Errorf("suppressed %q, want opted_out", rs)
	}
}

func TestAnEventIsStoredOnceAndAppliedOnce(t *testing.T) {
	t.Parallel()
	tt := newTexter(t, TexterConfig{})
	id := tt.sent(t)
	ev := TextEvent{Provider: "twilio", Key: "SM1:delivered:0", Kind: sms.EventDelivered, Message: id, Number: ada}
	tt.event(t, ev)
	if stored, err := tt.RecordEvent(t.Context(), ev); err != nil || stored {
		t.Errorf("recording it again: %v, %v; want not stored", stored, err)
	}
	run := tt.events.queued()[0]
	if next, err := tt.EventApplier().Attempt(t.Context(), run); err != nil || next.Kind != NextDone || len(tt.log.applied) != 1 {
		t.Errorf("applying it again: %+v, %v, told %d times", next, err, len(tt.log.applied))
	}
}

func TestAnAbandonedTextEventChangesNothing(t *testing.T) {
	t.Parallel()
	tt := newTexter(t, TexterConfig{})
	id := tt.sent(t)
	if _, err := tt.RecordEvent(t.Context(), TextEvent{Provider: "twilio", Key: "k", Kind: sms.EventUndeliverable, Message: id, Number: ada}); err != nil {
		t.Fatal(err)
	}
	run := tt.events.queued()[0]
	if err := tt.EventApplier().Abandon(t.Context(), run); err != nil {
		t.Fatal(err)
	}
	if next, err := tt.EventApplier().Attempt(t.Context(), run); err != nil || next.Kind != NextDone {
		t.Errorf("applying an abandoned event: %+v, %v; want done, nothing to apply", next, err)
	}
	if evs, _ := tt.Events(t.Context(), "acme", id); len(evs) != 1 || evs[0].Result != TextResultAbandoned {
		t.Errorf("Events = %+v, want abandoned", evs)
	}
	if rs := tt.reasons(t); len(rs) != 0 || tt.get(t, id).State != TextAccepted {
		t.Errorf("an abandoned event acted: suppressed %q", rs)
	}
}

func TestATextEventMustSayWhatItIs(t *testing.T) {
	t.Parallel()
	tt := newTexter(t, TexterConfig{})
	for _, ev := range []TextEvent{
		{Key: "k", Kind: sms.EventSent, Number: ada},
		{Provider: "twilio", Kind: sms.EventSent, Number: ada},
		{Provider: "twilio", Key: "k", Kind: sms.EventSent},
		{Provider: "twilio", Key: "k", Kind: "bounced", Number: ada},
		{Provider: "twilio", Key: "k", Kind: sms.EventOptedOut, Number: "447700900123"},
	} {
		if _, err := tt.RecordEvent(t.Context(), ev); !errors.Is(err, ErrInvalidEvent) {
			t.Errorf("RecordEvent(%+v): %v, want ErrInvalidEvent", ev, err)
		}
	}
	noQueue := newTexter(t, TexterConfig{})
	noQueue.Texter.events = nil
	if _, err := noQueue.RecordEvent(t.Context(), TextEvent{Provider: "twilio", Key: "k", Kind: sms.EventSent, Number: ada}); !errors.Is(err, ErrNoEventQueue) {
		t.Errorf("RecordEvent with no EventQueue: %v", err)
	}
}

func TestSuppressionsByHand(t *testing.T) {
	t.Parallel()
	tt := newTexter(t, TexterConfig{})
	if err := tt.Suppress(t.Context(), "07700900123", ""); !errors.Is(err, ErrInvalidNumber) {
		t.Errorf("Suppress of a number not in E.164: %v", err)
	}
	if err := tt.Unsuppress(t.Context(), ada); !errors.Is(err, ErrNotFound) {
		t.Errorf("Unsuppress of a number not suppressed: %v, want ErrNotFound", err)
	}
	if err := tt.Suppress(t.Context(), ada, "asked by phone"); err != nil {
		t.Fatal(err)
	}
	ss, err := tt.Suppressions(t.Context(), ada)
	if err != nil || len(ss) != 1 || ss[0].Reason != TextSuppressedManual || ss[0].Detail != "asked by phone" {
		t.Errorf("Suppressions = %+v, %v", ss, err)
	}
	if err := tt.Unsuppress(t.Context(), ada); err != nil {
		t.Errorf("Unsuppress: %v", err)
	}
	if rs := tt.reasons(t); len(rs) != 0 {
		t.Errorf("after Unsuppress: %q", rs)
	}
}

func TestAStatusThatTellsNothingNewIsIgnored(t *testing.T) {
	t.Parallel()
	tt := newTexter(t, TexterConfig{})
	id := tt.sent(t)
	tt.event(t, TextEvent{Kind: sms.EventOther, ProviderStatus: "sending", Message: id})
	if evs, _ := tt.Events(t.Context(), "acme", id); len(evs) != 1 || evs[0].Result != TextResultIgnored || len(tt.log.applied) != 0 {
		t.Errorf("Events = %+v, told %d; want ignored, untold", evs, len(tt.log.applied))
	}
}

func TestAnEventNamingAnotherTextsProviderIDDoesNothing(t *testing.T) {
	t.Parallel()
	tt := newTexter(t, TexterConfig{})
	tt.sender.then(sms.Result{Outcome: sms.Unknown, Err: errors.New("lost")})
	unknown := tt.sent(t)
	accepted := tt.sent(t)
	held := tt.get(t, accepted).ProviderID
	for _, ev := range []TextEvent{
		{Kind: sms.EventDelivered, Message: unknown, ProviderID: held},
		{Kind: sms.EventDelivered, Message: accepted, ProviderID: "SM-other"},
	} {
		if next := tt.event(t, ev); next.Kind != NextDone {
			t.Fatalf("next = %+v, want done", next)
		}
	}
	if x := tt.get(t, unknown); x.State != TextUnknown || x.ProviderID != "" {
		t.Errorf("unknown text = %+v, want unknown still, no id", x)
	}
	if x := tt.get(t, accepted); x.State != TextAccepted || x.ProviderID != held {
		t.Errorf("accepted text = %+v, want accepted still as %s", x, held)
	}
	for _, id := range []TextID{unknown, accepted} {
		if evs, _ := tt.Events(t.Context(), "acme", id); len(evs) != 1 || evs[0].Result != TextResultMismatched {
			t.Errorf("Events = %+v, want mismatched", evs)
		}
	}
}

func TestAnEventWhoseHookFailsAppliesAgain(t *testing.T) {
	t.Parallel()
	tt := newTexter(t, TexterConfig{})
	id := tt.sent(t)
	tt.hooks.OnEventApplied = func(context.Context, pgx.Tx, AppliedTextEvent) error { return errors.New("hook down") }
	if _, err := tt.RecordEvent(t.Context(), TextEvent{Provider: "twilio", Key: "k", Kind: sms.EventUndeliverable, Message: id, Number: ada}); err != nil {
		t.Fatal(err)
	}
	run := tt.events.queued()[0]
	if _, err := tt.EventApplier().Attempt(t.Context(), run); err == nil {
		t.Fatal("Attempt with a failing hook: nil error")
	}
	if x := tt.get(t, id); x.State != TextAccepted || len(tt.reasons(t)) != 0 {
		t.Fatalf("a failed hook left %+v, suppressed %q; want nothing done", x, tt.reasons(t))
	}
	tt.hooks.OnEventApplied = nil
	if _, err := tt.EventApplier().Attempt(t.Context(), run); err != nil {
		t.Fatal(err)
	}
	if x := tt.get(t, id); x.State != TextUndelivered || len(tt.reasons(t)) != 1 {
		t.Errorf("applied again: %+v, suppressed %q", x, tt.reasons(t))
	}
}

func TestSuspectTextsAppliedTogetherCountEachOther(t *testing.T) {
	t.Parallel()
	tt := newTexter(t, TexterConfig{})
	var runs []RunID
	for i := range suspectNumbers {
		id := tt.sent(t)
		if _, err := tt.RecordEvent(t.Context(), TextEvent{Provider: "twilio", Key: fmt.Sprint(i), Kind: sms.EventSuspectNumber, Message: id, Number: ada}); err != nil {
			t.Fatal(err)
		}
		runs = tt.events.queued()
	}
	var wg sync.WaitGroup
	for _, run := range runs {
		wg.Go(func() {
			if _, err := tt.EventApplier().Attempt(t.Context(), run); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if rs := tt.reasons(t); !slices.Equal(rs, []TextSuppressionReason{TextSuppressedSuspectNumber}) {
		t.Errorf("suppressed %q, want suspect_number", rs)
	}
}

func TestATextEventThatCantBeQueuedIsntStored(t *testing.T) {
	t.Parallel()
	tt := newTexter(t, TexterConfig{})
	id := tt.sent(t)
	tt.events.fail = errors.New("queue down")
	ev := TextEvent{Provider: "twilio", Key: "k", Kind: sms.EventDelivered, Message: id, Number: ada}
	if _, err := tt.RecordEvent(t.Context(), ev); err == nil {
		t.Fatal("RecordEvent with the queue down: nil error")
	}
	tt.events.fail = nil
	if stored, err := tt.RecordEvent(t.Context(), ev); err != nil || !stored {
		t.Errorf("recording it once the queue is back: %v, %v; want stored", stored, err)
	}
}

func TestATextsEventsAreListedInTheOrderTheyCame(t *testing.T) {
	t.Parallel()
	tt := newTexter(t, TexterConfig{})
	id := tt.sent(t)
	kinds := []sms.EventKind{sms.EventDelivered, sms.EventSent, sms.EventOther}
	for _, k := range kinds {
		tt.clock.Advance(time.Second)
		tt.event(t, TextEvent{Kind: k, Message: id, ProviderStatus: string(k)})
	}
	evs, err := tt.Events(t.Context(), "acme", id)
	if err != nil || len(evs) != 3 {
		t.Fatalf("Events = %+v, %v", evs, err)
	}
	for i, k := range kinds {
		if evs[i].Kind != k || evs[i].ProviderStatus != string(k) || evs[i].AppliedAt.IsZero() {
			t.Errorf("event %d = %+v, want %s", i, evs[i], k)
		}
	}
	if _, err := tt.Events(t.Context(), "globex", id); !errors.Is(err, ErrNotFound) {
		t.Errorf("another tenant's Events: %v, want ErrNotFound", err)
	}
}
