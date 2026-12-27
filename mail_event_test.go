package herald

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"github.com/shutthegoatup/herald/email"
)

var eventKeys atomic.Int64

// accepted sends an email to the address and has the relay accept it.
func (mt mailerTest) accepted(t testing.TB, to string) EmailID {
	t.Helper()
	mt.sender.then(email.Result{Outcome: email.Accepted, Code: 250})
	id, run := mt.send(t, to, SendOptions{})
	mt.attempt(t, t.Context(), run)
	if e := mt.get(t, id); e.State != EmailAccepted {
		t.Fatalf("email = %+v, want accepted", e)
	}
	return id
}

func event(id EmailID, to string, kind EmailEventKind, status string) EmailEvent {
	ev := EmailEvent{Provider: "test", Key: fmt.Sprint(eventKeys.Add(1)), Kind: kind, Email: id, Recipient: to, Detail: status, Payload: []byte(`{}`)}
	ev.Status, _ = email.ParseStatus(status)
	return ev
}

// apply records the event and applies it, returning what applying it said. Each is
// received a second after the last, as the events of a real clock are.
func (mt mailerTest) apply(t testing.TB, ev EmailEvent) Next {
	t.Helper()
	mt.clock.Advance(time.Second)
	before := len(mt.events.queued())
	stored, err := mt.RecordEvent(t.Context(), ev)
	if err != nil {
		t.Fatal(err)
	}
	runs := mt.events.queued()
	if !stored {
		if len(runs) != before {
			t.Fatal("an event stored before was queued again")
		}
		return Next{Kind: NextDone}
	}
	next, err := mt.EventApplier().Attempt(t.Context(), runs[len(runs)-1])
	if err != nil {
		t.Fatal(err)
	}
	return next
}

// suppressed returns the reasons the address is suppressed for, oldest first.
func (mt mailerTest) suppressed(t testing.TB, addr string) []SuppressionReason {
	t.Helper()
	ss, err := mt.Suppressions(t.Context(), addr)
	if err != nil {
		t.Fatal(err)
	}
	var reasons []SuppressionReason
	for _, s := range ss {
		reasons = append(reasons, s.Reason)
	}
	return reasons
}

func (mt mailerTest) eventResult(t testing.TB) string {
	t.Helper()
	var result *string
	if err := mt.db.QueryRow(t.Context(), "SELECT result::text FROM "+mt.schema+".email_event ORDER BY received_at DESC, id DESC LIMIT 1").Scan(&result); err != nil {
		t.Fatal(err)
	}
	if result == nil {
		return ""
	}
	return *result
}

func TestEventsSettleAnEmailTowardsTheWorstOutcome(t *testing.T) {
	t.Parallel()
	type step struct {
		kind   EmailEventKind
		status string
		state  EmailState
		bounce EmailBounce
	}
	for name, steps := range map[string][]step{
		"delivered": {{EventDelivered, "", EmailDelivered, ""}},
		"a hard bounce after a delivery wins": {
			{EventDelivered, "", EmailDelivered, ""}, {EventHardBounce, "5.1.1", EmailBounced, BounceHard},
		},
		"a delivery after a hard bounce doesn't": {
			{EventHardBounce, "5.1.1", EmailBounced, BounceHard}, {EventDelivered, "", EmailBounced, BounceHard},
		},
		"a delivery after a soft bounce wins": {
			{EventSoftBounce, "4.4.1", EmailBounced, BounceSoft}, {EventDelivered, "", EmailDelivered, ""},
		},
		"a soft bounce after a delivery doesn't": {
			{EventDelivered, "", EmailDelivered, ""}, {EventSoftBounce, "4.4.1", EmailDelivered, ""},
		},
		"a complaint after a bounce wins": {
			{EventHardBounce, "5.1.1", EmailBounced, BounceHard}, {EventComplaint, "", EmailComplained, ""},
		},
		"a bounce after a complaint doesn't": {
			{EventComplaint, "", EmailComplained, ""}, {EventHardBounce, "5.1.1", EmailComplained, ""},
		},
		"an unsubscribe leaves it": {{EventUnsubscribed, "", EmailAccepted, ""}},
	} {
		mt := newMailer(t, MailerConfig{})
		id := mt.accepted(t, "ada@example.org")
		for i, s := range steps {
			if next := mt.apply(t, event(id, "ada@example.org", s.kind, s.status)); next.Kind != NextDone {
				t.Fatalf("%s, step %d: %+v, want done", name, i, next)
			}
			if e := mt.get(t, id); e.State != s.state || e.Bounce != s.bounce {
				t.Errorf("%s, step %d (%s): email %s/%q, want %s/%q", name, i, s.kind, e.State, e.Bounce, s.state, s.bounce)
			}
		}
		if got := len(mt.log.events); got != len(steps) {
			t.Errorf("%s: OnEventApplied told %d times, want %d", name, got, len(steps))
		}
	}
}

func TestEventsSuppressByWhatTheyMeanForTheAddress(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		kind   EmailEventKind
		status string
		want   SuppressionReason
		bounce EmailBounce
	}{
		"a hard bounce":                {EventHardBounce, "5.1.1", SuppressedHardBounce, BounceHard},
		"a hard bounce with no status": {EventHardBounce, "", SuppressedHardBounce, BounceHard},
		"a complaint":                  {EventComplaint, "", SuppressedComplaint, ""},
		"a provider's rejection":       {EventRejected, "", SuppressedRejected, ""},
		"a provider's policy refusal":  {EventRejected, "5.7.1", "", ""},
		"a policy block":               {EventHardBounce, "5.7.1", "", BounceHard},
		"a full mailbox, called hard":  {EventHardBounce, "5.2.2", "", BounceSoft},
		"one soft bounce":              {EventSoftBounce, "4.4.1", "", BounceSoft},
		"a delivery":                   {EventDelivered, "", "", ""},
	} {
		mt := newMailer(t, MailerConfig{})
		id := mt.accepted(t, "ada@example.org")
		mt.apply(t, event(id, "ada@example.org", tc.kind, tc.status))
		var want []SuppressionReason
		if tc.want != "" {
			want = append(want, tc.want)
		}
		if got := mt.suppressed(t, "ada@example.org"); !slices.Equal(got, want) {
			t.Errorf("%s: suppressed %q, want %q", name, got, want)
		}
		if e := mt.get(t, id); e.Bounce != tc.bounce {
			t.Errorf("%s: bounce %q, want %q", name, e.Bounce, tc.bounce)
		}
		if got := mt.log.events[0].Suppressed; got != tc.want {
			t.Errorf("%s: OnEventApplied told suppressed %q, want %q", name, got, tc.want)
		}
	}
}

func TestSoftBouncesSuppressAfterThreeEmailsWithNoDeliverySince(t *testing.T) {
	t.Parallel()
	mt := newMailer(t, MailerConfig{})
	const to = "ada@example.org"
	first := mt.accepted(t, to)
	for range 3 {
		mt.apply(t, event(first, to, EventSoftBounce, "4.2.2"))
	}
	if got := mt.suppressed(t, to); len(got) != 0 {
		t.Fatalf("three bounces of one email suppressed it: %q", got)
	}
	second := mt.accepted(t, to)
	mt.apply(t, event(second, to, EventSoftBounce, "4.4.1"))
	mt.apply(t, event(mt.accepted(t, to), to, EventDelivered, ""))
	mt.apply(t, event(mt.accepted(t, to), to, EventSoftBounce, "4.4.1"))
	if got := mt.suppressed(t, to); len(got) != 0 {
		t.Fatalf("bounces before a delivery counted: %q", got)
	}
	mt.apply(t, event(mt.accepted(t, to), to, EventSoftBounce, "4.4.1"))
	mt.apply(t, event(mt.accepted(t, to), to, EventSoftBounce, "5.2.2"))
	if got := mt.suppressed(t, to); !slices.Equal(got, []SuppressionReason{SuppressedSoftBounces}) {
		t.Fatalf("three emails soft-bounced: suppressed %q, want %q", got, SuppressedSoftBounces)
	}
	mt.apply(t, event(second, to, EventDelivered, ""))
	if got := mt.suppressed(t, to); len(got) != 0 {
		t.Errorf("a delivery left a soft-bounce suppression: %q", got)
	}
}

func TestSoftBouncesOutsideTheWindowDontCount(t *testing.T) {
	t.Parallel()
	mt := newMailer(t, MailerConfig{})
	const to = "ada@example.org"
	for range 2 {
		mt.apply(t, event(mt.accepted(t, to), to, EventSoftBounce, "4.4.1"))
	}
	mt.clock.Advance(softBounceWindow + time.Minute)
	mt.apply(t, event(mt.accepted(t, to), to, EventSoftBounce, "4.4.1"))
	if got := mt.suppressed(t, to); len(got) != 0 {
		t.Errorf("bounces a week old counted: %q", got)
	}
}

func TestAComplaintIsClearedOnlyOnPurpose(t *testing.T) {
	t.Parallel()
	mt := newMailer(t, MailerConfig{})
	const to = "ada@example.org"
	bounced, complained := mt.accepted(t, to), mt.accepted(t, to)
	mt.apply(t, event(bounced, to, EventHardBounce, "5.1.1"))
	mt.apply(t, event(complained, to, EventComplaint, ""))
	if err := mt.Suppress(t.Context(), to, "by hand"); err != nil {
		t.Fatal(err)
	}
	all := []SuppressionReason{SuppressedHardBounce, SuppressedComplaint, SuppressedManual}
	if got := mt.suppressed(t, to); !slices.Equal(got, all) {
		t.Fatalf("suppressed %q, want %q", got, all)
	}
	if err := mt.Unsuppress(t.Context(), to); !errors.Is(err, ErrComplaint) {
		t.Errorf("Unsuppress of a complaint = %v, want ErrComplaint", err)
	}
	if got := mt.suppressed(t, to); !slices.Equal(got, all) {
		t.Errorf("Unsuppress refused, yet left %q", got)
	}
	if err := mt.ClearComplaint(t.Context(), to); err != nil {
		t.Fatal(err)
	}
	rest := []SuppressionReason{SuppressedHardBounce, SuppressedManual}
	if got := mt.suppressed(t, to); !slices.Equal(got, rest) {
		t.Errorf("ClearComplaint left %q, want %q", got, rest)
	}
	if err := mt.ClearComplaint(t.Context(), to); !errors.Is(err, ErrNotFound) {
		t.Errorf("ClearComplaint of no complaint = %v, want ErrNotFound", err)
	}
	if err := mt.Unsuppress(t.Context(), to); err != nil {
		t.Fatal(err)
	}
	if got := mt.suppressed(t, to); len(got) != 0 {
		t.Errorf("Unsuppress left %q", got)
	}
	if err := mt.Unsuppress(t.Context(), to); !errors.Is(err, ErrNotFound) {
		t.Errorf("Unsuppress of nothing = %v, want ErrNotFound", err)
	}
}

// Each suppression keeps the email and detail that made it, and an event that suppresses
// for a reason the address is already suppressed for tells OnEventApplied it suppressed
// nothing.
func TestEachReasonKeepsItsFirstSuppression(t *testing.T) {
	t.Parallel()
	mt := newMailer(t, MailerConfig{})
	const to = "ada@example.org"
	first, second, complained := mt.accepted(t, to), mt.accepted(t, to), mt.accepted(t, to)
	mt.apply(t, event(first, to, EventHardBounce, "5.1.1"))
	mt.apply(t, event(second, to, EventHardBounce, "5.1.1"))
	mt.apply(t, event(complained, to, EventComplaint, ""))
	ss, err := mt.Suppressions(t.Context(), to)
	if err != nil {
		t.Fatal(err)
	}
	if len(ss) != 2 || ss[0].Reason != SuppressedHardBounce || ss[0].Email != first ||
		ss[1].Reason != SuppressedComplaint || ss[1].Email != complained {
		t.Errorf("suppressions = %+v, want the first hard bounce, then the complaint", ss)
	}
	var told []SuppressionReason
	for _, ev := range mt.log.events {
		told = append(told, ev.Suppressed)
	}
	if want := []SuppressionReason{SuppressedHardBounce, "", SuppressedComplaint}; !slices.Equal(told, want) {
		t.Errorf("OnEventApplied told suppressed %q, want %q", told, want)
	}
}

func TestAnEventSentAgainIsStoredOnce(t *testing.T) {
	t.Parallel()
	mt := newMailer(t, MailerConfig{})
	ev := event(mt.accepted(t, "ada@example.org"), "ada@example.org", EventDelivered, "")
	for i, want := range []bool{true, false} {
		stored, err := mt.RecordEvent(t.Context(), ev)
		if err != nil || stored != want {
			t.Errorf("record %d: %v, %v; want %v", i, stored, err, want)
		}
	}
	if got := len(mt.events.queued()); got != 1 {
		t.Errorf("queued %d runs, want 1", got)
	}
}

func TestAnEventWhoseRunCantBeQueuedIsntStored(t *testing.T) {
	t.Parallel()
	mt := newMailer(t, MailerConfig{})
	ev := event(mt.accepted(t, "ada@example.org"), "ada@example.org", EventDelivered, "")
	mt.events.mu.Lock()
	mt.events.fail = errors.New("queue down")
	mt.events.mu.Unlock()
	if stored, err := mt.RecordEvent(t.Context(), ev); err == nil || stored {
		t.Fatalf("record with the queue down: %v, %v; want an error and not stored", stored, err)
	}
	mt.events.mu.Lock()
	mt.events.fail = nil
	mt.events.mu.Unlock()
	if stored, err := mt.RecordEvent(t.Context(), ev); err != nil || !stored {
		t.Errorf("record once the queue is back: %v, %v; want stored, as the first was rolled back", stored, err)
	}
}

func TestAnEventSettlesAnUnknownEmail(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		kind EmailEventKind
		// want is the email after the event, and late after the send's late answer, which
		// replaces only a guess.
		want, late EmailState
	}{
		"delivered":     {EventDelivered, EmailDelivered, EmailDelivered},
		"a soft bounce": {EventSoftBounce, EmailBounced, EmailBounced},
		"unsubscribed":  {EventUnsubscribed, EmailUnknown, EmailAccepted},
	} {
		mt := newMailer(t, MailerConfig{})
		release := make(chan struct{})
		mt.sender.answers = []func(context.Context) email.Result{func(context.Context) email.Result {
			<-release
			return email.Result{Outcome: email.Accepted, Code: 250}
		}}
		id, run := mt.send(t, "ada@example.org", SendOptions{})
		done := make(chan struct{})
		go func() {
			defer close(done)
			_, _ = mt.Attempt(context.WithoutCancel(t.Context()), run)
		}()
		for !mt.get(t, id).Sending {
			time.Sleep(time.Millisecond)
		}
		mt.clock.Advance(mt.sendLimit + mt.grace + sendSlack)
		mt.attempt(t, t.Context(), run)
		if e := mt.get(t, id); e.State != EmailUnknown {
			t.Fatalf("%s: email %+v, want unknown", name, e)
		}
		mt.apply(t, event(id, "ada@example.org", tc.kind, "4.4.1"))
		if e := mt.get(t, id); e.State != tc.want || (tc.want != EmailUnknown && e.AcceptedAt.IsZero()) {
			t.Errorf("%s: email %+v, want %s and accepted", name, e, tc.want)
		}
		// The send's late answer finds the email settled, and leaves it.
		close(release)
		<-done
		if e := mt.get(t, id); e.State != tc.late {
			t.Errorf("%s: after the late answer, email %s, want %s", name, e.State, tc.late)
		}
	}
}

func TestAnEventOfASendBeingRecordedWaitsForTheRecord(t *testing.T) {
	t.Parallel()
	mt := newMailer(t, MailerConfig{})
	release := make(chan struct{})
	mt.sender.answers = []func(context.Context) email.Result{func(context.Context) email.Result {
		<-release
		return email.Result{Outcome: email.Accepted, Code: 250}
	}}
	id, run := mt.send(t, "ada@example.org", SendOptions{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = mt.Attempt(context.WithoutCancel(t.Context()), run)
	}()
	for !mt.get(t, id).Sending {
		time.Sleep(time.Millisecond)
	}
	if _, err := mt.RecordEvent(t.Context(), event(id, "ada@example.org", EventHardBounce, "5.1.1")); err != nil {
		t.Fatal(err)
	}
	runs := mt.events.queued()
	if next, err := mt.EventApplier().Attempt(t.Context(), runs[0]); err != nil || next.Kind != NextWait || next.After != eventSendWait {
		t.Fatalf("an event mid-send: %+v, %v; want a wait", next, err)
	}
	close(release)
	<-done
	if next, err := mt.EventApplier().Attempt(t.Context(), runs[0]); err != nil || next.Kind != NextDone {
		t.Fatalf("after the record: %+v, %v; want done", next, err)
	}
	if e := mt.get(t, id); e.State != EmailBounced || !slices.Equal(mt.suppressed(t, "ada@example.org"), []SuppressionReason{SuppressedHardBounce}) {
		t.Errorf("email %+v, want bounced and suppressed", e)
	}
}

func TestEventsHeraldCantMatchSuppressNothing(t *testing.T) {
	t.Parallel()
	mt := newMailer(t, MailerConfig{})
	sent := mt.accepted(t, "ada@example.org")
	mt.sender.then(email.Result{Outcome: email.Refused, Code: 554, Err: errors.New("no")})
	failed, run := mt.send(t, "grace@example.org", SendOptions{})
	mt.attempt(t, t.Context(), run)
	queued, _ := mt.send(t, "linus@example.org", SendOptions{})
	for name, tc := range map[string]struct {
		ev   EmailEvent
		want string
	}{
		"no email named":            {event(EmailID{}, "ada@example.org", EventHardBounce, "5.1.1"), "unmatched"},
		"another environment's":     {event(EmailID(uuid.NewV7()), "ada@example.org", EventHardBounce, "5.1.1"), "unmatched"},
		"another address":           {event(sent, "eve@example.org", EventComplaint, ""), "mismatched"},
		"an email that failed":      {event(failed, "grace@example.org", EventHardBounce, "5.1.1"), "unsent"},
		"an email not yet sent":     {event(queued, "linus@example.org", EventHardBounce, "5.1.1"), "unsent"},
		"an event herald can't use": {event(sent, "ada@example.org", EventOther, ""), "ignored"},
	} {
		mt.apply(t, tc.ev)
		if got := mt.eventResult(t); got != tc.want {
			t.Errorf("%s: result %q, want %q", name, got, tc.want)
		}
		if got := mt.suppressed(t, tc.ev.Recipient); len(got) != 0 {
			t.Errorf("%s: suppressed %q", name, got)
		}
	}
	if e := mt.get(t, sent); e.State != EmailAccepted {
		t.Errorf("email %+v moved by others' events", e)
	}
	if len(mt.log.events) != 0 {
		t.Errorf("OnEventApplied told %+v", mt.log.events)
	}
}

func TestAHookErrorLeavesTheEventToApplyAgain(t *testing.T) {
	t.Parallel()
	fail := &failingFirst{n: 1}
	log := &mailerLog{}
	hooks := log.hooks()
	onEvent := hooks.OnEventApplied
	hooks.OnEventApplied = func(ctx context.Context, tx pgx.Tx, e AppliedEvent) error {
		if err := fail.fail(); err != nil {
			return err
		}
		return onEvent(ctx, tx, e)
	}
	mt := newMailer(t, MailerConfig{Hooks: hooks})
	id := mt.accepted(t, "ada@example.org")
	if _, err := mt.RecordEvent(t.Context(), event(id, "ada@example.org", EventComplaint, "")); err != nil {
		t.Fatal(err)
	}
	run := mt.events.queued()[0]
	if _, err := mt.EventApplier().Attempt(t.Context(), run); !errors.Is(err, errHook) {
		t.Fatalf("Attempt = %v, want the hook's error", err)
	}
	if e := mt.get(t, id); e.State != EmailAccepted || len(mt.suppressed(t, "ada@example.org")) != 0 {
		t.Fatalf("a failed hook's apply was kept: %+v", e)
	}
	if next, err := mt.EventApplier().Attempt(t.Context(), run); err != nil || next.Kind != NextDone {
		t.Fatalf("again: %+v, %v", next, err)
	}
	if e := mt.get(t, id); e.State != EmailComplained || len(log.events) != 1 {
		t.Errorf("email %+v, told %d; want complained, told once", e, len(log.events))
	}
	if next, _ := mt.EventApplier().Attempt(t.Context(), run); next.Kind != NextDone || len(log.events) != 1 {
		t.Errorf("an applied event applied again")
	}
}

func TestAbandoningAnEventLeavesItStoredUnapplied(t *testing.T) {
	t.Parallel()
	mt := newMailer(t, MailerConfig{})
	id := mt.accepted(t, "ada@example.org")
	if _, err := mt.RecordEvent(t.Context(), event(id, "ada@example.org", EventHardBounce, "5.1.1")); err != nil {
		t.Fatal(err)
	}
	run := mt.events.queued()[0]
	if err := mt.EventApplier().Abandon(t.Context(), run); err != nil {
		t.Fatal(err)
	}
	if got := mt.eventResult(t); got != "abandoned" {
		t.Errorf("result %q, want abandoned", got)
	}
	mt.EventApplier().Attempt(t.Context(), run)
	if e := mt.get(t, id); e.State != EmailAccepted {
		t.Errorf("an abandoned event was applied: %+v", e)
	}
}

func TestRecordingEventsNeedsTheirQueue(t *testing.T) {
	t.Parallel()
	m, err := NewMailer(fakeDB{}, MailerConfig{Queue: &fakeQueue{}, Sender: &scriptedSender{}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.RecordEvent(t.Context(), event(EmailID{}, "a@example.org", EventDelivered, "")); !errors.Is(err, ErrNoEventQueue) {
		t.Errorf("RecordEvent = %v, want ErrNoEventQueue", err)
	}
	mt := newMailer(t, MailerConfig{})
	for name, ev := range map[string]EmailEvent{
		"no provider": {Key: "k", Kind: EventDelivered},
		"no key":      {Provider: "p", Kind: EventDelivered},
		"no kind":     {Provider: "p", Key: "k", Kind: "opened"},
	} {
		if _, err := mt.RecordEvent(t.Context(), ev); !errors.Is(err, ErrInvalidEvent) {
			t.Errorf("%s: %v, want ErrInvalidEvent", name, err)
		}
	}
}

func TestPruneKeepsEventsNotYetApplied(t *testing.T) {
	t.Parallel()
	mt := newMailer(t, MailerConfig{Retention: time.Hour})
	id := mt.accepted(t, "ada@example.org")
	mt.apply(t, event(id, "ada@example.org", EventDelivered, ""))
	if _, err := mt.RecordEvent(t.Context(), event(id, "ada@example.org", EventHardBounce, "5.1.1")); err != nil {
		t.Fatal(err)
	}
	mt.clock.Advance(2 * time.Hour)
	p, err := mt.Prune(t.Context(), 0)
	if err != nil {
		t.Fatal(err)
	}
	if p.Events != 1 || p.Emails != 1 {
		t.Errorf("pruned %+v, want the email and its applied event", p)
	}
	var left int
	if err := mt.db.QueryRow(t.Context(), "SELECT count(*) FROM "+mt.schema+".email_event WHERE applied_at IS NULL").Scan(&left); err != nil || left != 1 {
		t.Errorf("unapplied events left: %d, %v; want 1", left, err)
	}
}

func TestPolicySoftBouncesDontCount(t *testing.T) {
	t.Parallel()
	mt := newMailer(t, MailerConfig{})
	const to = "ada@example.org"
	mt.apply(t, event(mt.accepted(t, to), to, EventSoftBounce, "4.7.1"))
	mt.apply(t, event(mt.accepted(t, to), to, EventSoftBounce, "4.7.0"))
	mt.apply(t, event(mt.accepted(t, to), to, EventSoftBounce, "4.4.1"))
	if got := mt.suppressed(t, to); len(got) != 0 {
		t.Errorf("policy blocks counted as soft bounces: %q", got)
	}
}

func TestADeliveryClearsOnlyASoftBounceSuppression(t *testing.T) {
	t.Parallel()
	mt := newMailer(t, MailerConfig{})
	const to = "ada@example.org"
	delivered, bounced := mt.accepted(t, to), mt.accepted(t, to)
	mt.apply(t, event(bounced, to, EventHardBounce, "5.1.1"))
	mt.apply(t, event(delivered, to, EventDelivered, ""))
	if got := mt.suppressed(t, to); !slices.Equal(got, []SuppressionReason{SuppressedHardBounce}) {
		t.Errorf("a delivery cleared a hard bounce's suppression: %q", got)
	}
}

// Soft bounces of an address's emails applied at once count each other.
func TestSoftBouncesAppliedTogetherCountEachOther(t *testing.T) {
	t.Parallel()
	const to = "ada@example.org"
	// Each apply waits in its hook, up to a while, for the others to reach theirs: without
	// the address's lock, all three hold their transactions open together.
	var arrived sync.WaitGroup
	arrived.Add(3)
	log := &mailerLog{}
	hooks := log.hooks()
	onEvent := hooks.OnEventApplied
	hooks.OnEventApplied = func(ctx context.Context, tx pgx.Tx, e AppliedEvent) error {
		arrived.Done()
		together := make(chan struct{})
		go func() { arrived.Wait(); close(together) }()
		select {
		case <-together:
		case <-time.After(300 * time.Millisecond):
		}
		return onEvent(ctx, tx, e)
	}
	mt := newMailer(t, MailerConfig{Hooks: hooks})
	var runs []RunID
	for range 3 {
		if _, err := mt.RecordEvent(t.Context(), event(mt.accepted(t, to), to, EventSoftBounce, "4.4.1")); err != nil {
			t.Fatal(err)
		}
		runs = append(runs, mt.events.queued()[len(mt.events.queued())-1])
	}
	var wg sync.WaitGroup
	for _, run := range runs {
		wg.Go(func() {
			if _, err := mt.EventApplier().Attempt(t.Context(), run); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if got := mt.suppressed(t, to); !slices.Equal(got, []SuppressionReason{SuppressedSoftBounces}) {
		t.Errorf("three soft bounces applied together: suppressed %q, want %q", got, SuppressedSoftBounces)
	}
}

// A complaint is the person's word: it applies to an email the provider rejected after
// accepting it, and the application is told.
func TestAComplaintAppliesAfterTheProvidersRejection(t *testing.T) {
	t.Parallel()
	mt := newMailer(t, MailerConfig{})
	const to = "ada@example.org"
	id := mt.accepted(t, to)
	accepted := mt.get(t, id).AcceptedAt
	mt.apply(t, event(id, to, EventRejected, ""))
	if e := mt.get(t, id); e.State != EmailFailed {
		t.Fatalf("email %+v, want failed", e)
	}
	told := len(mt.log.events)
	mt.apply(t, event(id, to, EventComplaint, ""))
	if e := mt.get(t, id); e.State != EmailComplained || !e.AcceptedAt.Equal(accepted) {
		t.Errorf("email %+v, want complained, accepted when it was", e)
	}
	if got, want := mt.suppressed(t, to), []SuppressionReason{SuppressedRejected, SuppressedComplaint}; !slices.Equal(got, want) {
		t.Errorf("suppressed %q, want %q", got, want)
	}
	if len(mt.log.events) != told+1 || mt.log.events[told].Kind != EventComplaint || mt.log.events[told].Suppressed != SuppressedComplaint {
		t.Errorf("OnEventApplied told %+v, want the complaint", mt.log.events[told:])
	}
}

// An email's events are all kept, in the order they came, though its state is only the
// worst of them.
func TestAnEmailsEventsAreListedInOrder(t *testing.T) {
	t.Parallel()
	mt := newMailer(t, MailerConfig{})
	const to = "ada@example.org"
	id := mt.accepted(t, to)
	other := mt.accepted(t, "grace@example.org")
	mt.apply(t, event(other, "grace@example.org", EventDelivered, ""))
	mt.apply(t, event(id, to, EventRejected, "5.1.1"))
	mt.apply(t, event(id, to, EventHardBounce, "5.2.2"))
	mt.apply(t, event(id, to, EventComplaint, ""))
	mt.apply(t, event(id, "eve@example.org", EventDelivered, ""))
	if _, err := mt.RecordEvent(t.Context(), event(id, to, EventUnsubscribed, "")); err != nil {
		t.Fatal(err)
	}
	got, err := mt.EmailEvents(t.Context(), "acme", id)
	if err != nil {
		t.Fatal(err)
	}
	want := []struct {
		kind   EmailEventKind
		result EmailEventResult
	}{
		{EventRejected, ResultApplied},
		{EventHardBounce, ResultUnsent},
		{EventComplaint, ResultApplied},
		{EventDelivered, ResultMismatched},
		{EventUnsubscribed, ResultPending},
	}
	if len(got) != len(want) {
		t.Fatalf("%d events, want %d: %+v", len(got), len(want), got)
	}
	for i, w := range want {
		if got[i].Kind != w.kind || got[i].Result != w.result || got[i].Provider != "test" || string(got[i].Payload) != "{}" {
			t.Errorf("event %d: %s/%q, want %s/%q", i, got[i].Kind, got[i].Result, w.kind, w.result)
		}
	}
	if got[0].Status != (email.Status{Class: 5, Subject: 1, Detail: 1}) || got[0].AppliedAt.IsZero() || !got[4].AppliedAt.IsZero() {
		t.Errorf("event details: %+v", got)
	}
	if e := mt.get(t, id); e.State != EmailComplained {
		t.Errorf("email %s, want complained", e.State)
	}
	if _, err := mt.EmailEvents(t.Context(), "other", id); !errors.Is(err, ErrNotFound) {
		t.Errorf("another tenant's email's events: %v, want ErrNotFound", err)
	}
	if evs, err := mt.EmailEvents(t.Context(), "acme", mt.accepted(t, "linus@example.org")); err != nil || len(evs) != 0 {
		t.Errorf("an email with no events: %+v, %v", evs, err)
	}
}

// A complaint of an email the relay never accepted, so the person never had, is
// misattributed: it suppresses nothing and leaves the email as it failed.
func TestAComplaintOfAnEmailNeverAcceptedDoesNothing(t *testing.T) {
	t.Parallel()
	mt := newMailer(t, MailerConfig{})
	const to = "ada@example.org"
	mt.sender.then(email.Result{Outcome: email.Refused, Code: 554, Err: errors.New("no")})
	id, run := mt.send(t, to, SendOptions{})
	mt.attempt(t, t.Context(), run)
	mt.apply(t, event(id, to, EventComplaint, ""))
	if e := mt.get(t, id); e.State != EmailFailed || e.Failure != EmailFailureRefused || !e.AcceptedAt.IsZero() {
		t.Errorf("email %+v, want failed as refused, never accepted", e)
	}
	if got := mt.suppressed(t, to); len(got) != 0 {
		t.Errorf("suppressed %q", got)
	}
	if got := mt.eventResult(t); got != string(ResultUnsent) || len(mt.log.events) != 0 {
		t.Errorf("result %q, told %d; want unsent, untold", got, len(mt.log.events))
	}
}

// An address the provider stopped sending to is suppressed whatever herald makes of the
// event: as the provider did, unless the event suppresses it for a reason of its own.
func TestTheProvidersSuppressionWins(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		kind   EmailEventKind
		status string
		want   SuppressionReason
		state  EmailState
	}{
		"a full mailbox, called hard": {EventHardBounce, "5.2.2", SuppressedProvider, EmailBounced},
		"a policy block":              {EventHardBounce, "5.7.1", SuppressedProvider, EmailBounced},
		"one soft bounce":             {EventSoftBounce, "4.4.1", SuppressedProvider, EmailBounced},
		"an event herald ignores":     {EventOther, "", SuppressedProvider, EmailAccepted},
		"a hard bounce":               {EventHardBounce, "5.1.1", SuppressedHardBounce, EmailBounced},
		"a complaint":                 {EventComplaint, "", SuppressedComplaint, EmailComplained},
	} {
		mt := newMailer(t, MailerConfig{})
		id := mt.accepted(t, "ada@example.org")
		ev := event(id, "ada@example.org", tc.kind, tc.status)
		ev.ProviderSuppressed = true
		mt.apply(t, ev)
		if got := mt.suppressed(t, "ada@example.org"); !slices.Equal(got, []SuppressionReason{tc.want}) {
			t.Errorf("%s: suppressed %q, want %q", name, got, tc.want)
		}
		if e := mt.get(t, id); e.State != tc.state {
			t.Errorf("%s: email %s, want %s", name, e.State, tc.state)
		}
		evs, err := mt.EmailEvents(t.Context(), "acme", id)
		if err != nil || len(evs) != 1 || !evs[0].ProviderSuppressed || evs[0].Result != ResultApplied {
			t.Errorf("%s: events %+v, %v; want the one, applied, provider suppressed", name, evs, err)
		}
	}
}

// A soft bounce the provider stopped sending for, that is also the address's third, keeps
// the provider's suppression when a late delivery clears the soft bounces'.
func TestTheProvidersSuppressionOutlastsADelivery(t *testing.T) {
	t.Parallel()
	mt := newMailer(t, MailerConfig{})
	const to = "ada@example.org"
	late := mt.accepted(t, to)
	for range softBounces - 1 {
		mt.apply(t, event(mt.accepted(t, to), to, EventSoftBounce, "4.4.1"))
	}
	ev := event(mt.accepted(t, to), to, EventSoftBounce, "4.4.1")
	ev.ProviderSuppressed = true
	mt.apply(t, ev)
	if got, want := mt.suppressed(t, to), []SuppressionReason{SuppressedSoftBounces, SuppressedProvider}; !slices.Equal(got, want) {
		t.Fatalf("suppressed %q, want %q", got, want)
	}
	if got := mt.log.events[len(mt.log.events)-1].Suppressed; got != SuppressedSoftBounces {
		t.Errorf("OnEventApplied told %q, want the event's own reason", got)
	}
	mt.apply(t, event(late, to, EventDelivered, ""))
	if got, want := mt.suppressed(t, to), []SuppressionReason{SuppressedProvider}; !slices.Equal(got, want) {
		t.Errorf("after a delivery: suppressed %q, want %q", got, want)
	}
}

// A reactivation clears only the suppression herald holds on the provider's word: of the
// address, whatever email it names, and herald's own suppressions stay.
func TestAReactivationClearsOnlyTheProvidersSuppression(t *testing.T) {
	t.Parallel()
	mt := newMailer(t, MailerConfig{})
	const deactivated, bounced = "ada@example.org", "grace@example.org"
	ev := event(mt.accepted(t, deactivated), deactivated, EventSoftBounce, "4.4.1")
	ev.ProviderSuppressed = true
	mt.apply(t, ev)
	ev = event(mt.accepted(t, bounced), bounced, EventHardBounce, "5.1.1")
	ev.ProviderSuppressed = true
	mt.apply(t, ev)
	for _, to := range []string{deactivated, bounced} {
		mt.apply(t, event(EmailID{}, strings.ToUpper(to), EventReactivated, ""))
	}
	if got := mt.suppressed(t, deactivated); len(got) != 0 {
		t.Errorf("a deactivation reactivated: suppressed %q", got)
	}
	if got, want := mt.suppressed(t, bounced), []SuppressionReason{SuppressedHardBounce}; !slices.Equal(got, want) {
		t.Errorf("a hard bounce reactivated: suppressed %q, want %q", got, want)
	}
	told := mt.log.events[len(mt.log.events)-2:]
	if told[0].Kind != EventReactivated || told[0].Unsuppressed != SuppressedProvider || told[0].Recipient != deactivated ||
		told[0].Email != (EmailID{}) || told[1].Unsuppressed != "" {
		t.Errorf("OnEventApplied told %+v; want the first reactivation to clear the provider's suppression, the second nothing", told)
	}
}

// providerSuppressions is a provider's suppression list that records what it clears.
type providerSuppressions struct {
	mu      sync.Mutex
	cleared []string
	err     error
}

func (p *providerSuppressions) Unsuppress(_ context.Context, addr string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.err != nil {
		return p.err
	}
	p.cleared = append(p.cleared, addr)
	return nil
}

func TestUnsuppressClearsTheProvidersFirst(t *testing.T) {
	t.Parallel()
	down := errors.New("provider down")
	provider := &providerSuppressions{err: down}
	mt := newMailer(t, MailerConfig{ProviderSuppressions: provider})
	const to = "ada@example.org"
	if err := mt.Suppress(t.Context(), to, "asked"); err != nil {
		t.Fatal(err)
	}
	if err := mt.Unsuppress(t.Context(), "Ada@Example.org"); !errors.Is(err, down) {
		t.Errorf("Unsuppress with the provider down = %v, want its error", err)
	}
	if got := mt.suppressed(t, to); !slices.Equal(got, []SuppressionReason{SuppressedManual}) {
		t.Errorf("a failed provider clear left %q, want herald's kept", got)
	}
	provider.err = nil
	if err := mt.Unsuppress(t.Context(), "Ada@Example.org"); err != nil {
		t.Fatal(err)
	}
	if got := mt.suppressed(t, to); len(got) != 0 {
		t.Errorf("Unsuppress left %q", got)
	}
	if err := mt.Unsuppress(t.Context(), "grace@example.org"); !errors.Is(err, ErrNotFound) {
		t.Errorf("Unsuppress of one herald doesn't hold = %v, want ErrNotFound", err)
	}
	if want := []string{to, "grace@example.org"}; !slices.Equal(provider.cleared, want) {
		t.Errorf("the provider cleared %q, want %q", provider.cleared, want)
	}
	mt.apply(t, event(mt.accepted(t, "linus@example.org"), "linus@example.org", EventComplaint, ""))
	if err := mt.Unsuppress(t.Context(), "linus@example.org"); !errors.Is(err, ErrComplaint) || len(provider.cleared) != 2 {
		t.Errorf("Unsuppress of a complaint = %v, provider cleared %q; want ErrComplaint, the provider untouched", err, provider.cleared)
	}
	if err := mt.ClearComplaint(t.Context(), "linus@example.org"); err != nil || len(provider.cleared) != 2 {
		t.Errorf("ClearComplaint = %v, provider cleared %q; want herald's alone", err, provider.cleared)
	}
}

// A provider's rejection, as of an address its account deactivated, is its word alone,
// which its reactivation takes back.
func TestAProvidersRejectionIsClearedByItsReactivation(t *testing.T) {
	t.Parallel()
	mt := newMailer(t, MailerConfig{})
	const to = "ada@example.org"
	ev := event(mt.accepted(t, to), to, EventRejected, "")
	ev.ProviderSuppressed = true
	mt.apply(t, ev)
	if got := mt.suppressed(t, to); !slices.Equal(got, []SuppressionReason{SuppressedProvider}) {
		t.Fatalf("suppressed %q, want the provider's", got)
	}
	mt.apply(t, event(EmailID{}, to, EventReactivated, ""))
	if got := mt.suppressed(t, to); len(got) != 0 {
		t.Errorf("after the reactivation: suppressed %q", got)
	}
}

// The provider's webhooks come out of order: its own clock says which word is its latest.
func TestTheProvidersLatestWordStands(t *testing.T) {
	t.Parallel()
	at := func(ev EmailEvent, h int) EmailEvent {
		ev.OccurredAt = time.Date(2030, 1, 1, h, 0, 0, 0, time.UTC)
		return ev
	}
	deactivation := func(mt mailerTest, to string, h int) EmailEvent {
		ev := at(event(mt.accepted(t, to), to, EventSoftBounce, "4.4.1"), h)
		ev.ProviderSuppressed = true
		return ev
	}
	mt := newMailer(t, MailerConfig{})
	// Reactivated at 2, of a deactivation at 1 that comes after it.
	mt.apply(t, at(event(EmailID{}, "ada@example.org", EventReactivated, ""), 2))
	mt.apply(t, deactivation(mt, "ada@example.org", 1))
	if got := mt.suppressed(t, "ada@example.org"); len(got) != 0 {
		t.Errorf("a deactivation older than the reactivation: suppressed %q", got)
	}
	// Deactivated at 2, and a reactivation of 1 comes after it.
	mt.apply(t, deactivation(mt, "grace@example.org", 2))
	mt.apply(t, at(event(EmailID{}, "grace@example.org", EventReactivated, ""), 1))
	if got := mt.suppressed(t, "grace@example.org"); !slices.Equal(got, []SuppressionReason{SuppressedProvider}) {
		t.Errorf("a reactivation older than the deactivation: suppressed %q, want the provider's", got)
	}
	// In order, each stands.
	mt.apply(t, at(event(EmailID{}, "grace@example.org", EventReactivated, ""), 3))
	mt.apply(t, deactivation(mt, "linus@example.org", 1))
	if got := mt.suppressed(t, "grace@example.org"); len(got) != 0 {
		t.Errorf("a later reactivation: suppressed %q", got)
	}
	if got := mt.suppressed(t, "linus@example.org"); !slices.Equal(got, []SuppressionReason{SuppressedProvider}) {
		t.Errorf("another address's deactivation: suppressed %q", got)
	}
}

func TestAStoredEventsIDReadsAsText(t *testing.T) {
	t.Parallel()
	id := EmailEventID(uuid.NewV7())
	b, err := json.Marshal(StoredEmailEvent{ID: id})
	if err != nil || !strings.Contains(string(b), `"ID":"`+id.String()+`"`) {
		t.Fatalf("encoded %s, %v; want the ID as text", b, err)
	}
	if got, err := ParseEmailEventID(id.String()); err != nil || got != id {
		t.Errorf("ParseEmailEventID = %v, %v", got, err)
	}
	if _, err := ParseEmailEventID("nope"); !errors.Is(err, ErrInvalidID) {
		t.Errorf("ParseEmailEventID(nope) = %v, want ErrInvalidID", err)
	}
}
