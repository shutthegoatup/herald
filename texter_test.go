package herald

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"
	"time"
	"uuid"

	"encoding/json/v2"

	"github.com/jackc/pgx/v5"

	"github.com/shutthegoatup/herald/sms"
)

// scriptedTexts answers each send with the next of its answers, or Accepted with a SID
// when they run out, and keeps what it was sent.
type scriptedTexts struct {
	mu      sync.Mutex
	answers []func(ctx context.Context) sms.Result
	sent    []sms.Message
}

func (s *scriptedTexts) Send(ctx context.Context, m sms.Message) sms.Result {
	s.mu.Lock()
	s.sent = append(s.sent, m)
	var answer func(context.Context) sms.Result
	if len(s.answers) > 0 {
		answer, s.answers = s.answers[0], s.answers[1:]
	}
	n := len(s.sent)
	s.mu.Unlock()
	if answer == nil {
		return sms.Result{Outcome: sms.Accepted, ID: fmt.Sprintf("SM%d", n), Status: 201}
	}
	return answer(ctx)
}

func (s *scriptedTexts) then(answers ...sms.Result) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range answers {
		s.answers = append(s.answers, func(context.Context) sms.Result { return r })
	}
}

func (s *scriptedTexts) sends() []sms.Message {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]sms.Message(nil), s.sent...)
}

type texterLog struct {
	applied         []AppliedTextEvent
	mu              sync.Mutex
	failed, unknown []SettledText
	held, recovered []ProviderHold
}

func (l *texterLog) hooks() TexterHooks {
	add := func(to *[]SettledText) func(context.Context, pgx.Tx, SettledText) error {
		return func(_ context.Context, _ pgx.Tx, x SettledText) error {
			l.mu.Lock()
			defer l.mu.Unlock()
			*to = append(*to, x)
			return nil
		}
	}
	addProvider := func(to *[]ProviderHold) func(context.Context, pgx.Tx, ProviderHold) error {
		return func(_ context.Context, _ pgx.Tx, p ProviderHold) error {
			l.mu.Lock()
			defer l.mu.Unlock()
			*to = append(*to, p)
			return nil
		}
	}
	return TexterHooks{
		OnTextFailed: add(&l.failed), OnTextUnknown: add(&l.unknown),
		OnProviderHeld: addProvider(&l.held), OnProviderRecovered: addProvider(&l.recovered),
		OnEventApplied: func(_ context.Context, _ pgx.Tx, a AppliedTextEvent) error {
			l.mu.Lock()
			defer l.mu.Unlock()
			l.applied = append(l.applied, a)
			return nil
		},
	}
}

func (l *texterLog) counts() (failed, unknown, held, recovered int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.failed), len(l.unknown), len(l.held), len(l.recovered)
}

type texterTest struct {
	*Texter
	queue  *fakeQueue
	events *fakeQueue
	sender *scriptedTexts
	clock  *testClock
	log    *texterLog
}

func newTexter(t testing.TB, cfg TexterConfig) texterTest {
	t.Helper()
	p := pool(t)
	tt := texterTest{queue: &fakeQueue{}, events: &fakeQueue{}, sender: &scriptedTexts{}, clock: &testClock{now: time.Date(2030, 1, 1, 12, 0, 0, 0, time.UTC)}, log: &texterLog{}}
	if cfg.Schema == "" {
		cfg.Schema = fmt.Sprintf("herald_test_%x", rand.Uint64())
	}
	cfg.Queue, cfg.EventQueue, cfg.Now, cfg.Logger, cfg.Sender, cfg.Hooks = tt.queue, tt.events, tt.clock.Now, quiet, tt.sender, tt.log.hooks()
	x, err := NewTexter(p, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := p.Exec(context.Background(), "DROP SCHEMA IF EXISTS "+cfg.Schema+" CASCADE"); err != nil {
			t.Errorf("dropping schema: %v", err)
		}
	})
	if err := x.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	tt.Texter = x
	return tt
}

func (tt texterTest) send(t testing.TB, to string, notAfter time.Time) (TextID, RunID) {
	t.Helper()
	before := len(tt.queue.queued())
	id, err := tt.Send(t.Context(), "acme", sms.Message{To: to, Body: "Your code is 123456", NotAfter: notAfter}, TextOptions{})
	if err != nil {
		t.Fatal(err)
	}
	runs := tt.queue.queued()
	if len(runs) != before+1 {
		t.Fatalf("Send queued %d runs, want 1", len(runs)-before)
	}
	return id, runs[len(runs)-1]
}

func (tt texterTest) attempt(t testing.TB, ctx context.Context, run RunID) Next {
	t.Helper()
	next, err := tt.Attempt(ctx, run)
	if err != nil {
		t.Fatal(err)
	}
	return next
}

func (tt texterTest) get(t testing.TB, id TextID) Text {
	t.Helper()
	x, err := tt.GetText(t.Context(), "acme", id)
	if err != nil {
		t.Fatal(err)
	}
	return x
}

func (tt texterTest) suppressed(t testing.TB, number string) []string {
	t.Helper()
	rows, err := tt.db.Query(t.Context(), "SELECT reason::text FROM "+tt.schema+".sms_suppression WHERE number = $1 ORDER BY reason", number)
	if err != nil {
		t.Fatal(err)
	}
	reasons, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatal(err)
	}
	return reasons
}

const ada = "+447700900123"

func TestAnAcceptedTextIsSentOnceWithItsID(t *testing.T) {
	t.Parallel()
	tt := newTexter(t, TexterConfig{})
	id, run := tt.send(t, ada, time.Time{})
	if next := tt.attempt(t, t.Context(), run); next.Kind != NextDone || next.Err != nil {
		t.Fatalf("next = %+v, want done", next)
	}
	sent := tt.sender.sends()
	if len(sent) != 1 || sent[0].ID != id.String() || sent[0].To != ada || sent[0].Body != "Your code is 123456" {
		t.Fatalf("sent %+v, want the text once with its ID", sent)
	}
	x := tt.get(t, id)
	if x.State != TextAccepted || x.Attempts != 1 || x.ProviderID != "SM1" || x.Status != 201 || x.Sending || x.AcceptedAt.IsZero() {
		t.Errorf("text = %+v, want accepted with the provider's id", x)
	}
	if next := tt.attempt(t, t.Context(), run); next.Kind != NextDone || len(tt.sender.sends()) != 1 {
		t.Errorf("a rerun sent again: %+v", next)
	}
}

func TestATextThatCantBeSentIsRefusedAtSend(t *testing.T) {
	t.Parallel()
	tt := newTexter(t, TexterConfig{})
	if _, err := tt.Send(t.Context(), "acme", sms.Message{To: "07700900123", Body: "hi"}, TextOptions{}); !errors.Is(err, sms.ErrMessage) {
		t.Errorf("Send to a number that isn't E.164: %v, want sms.ErrMessage", err)
	}
	if _, err := tt.Send(t.Context(), "", sms.Message{To: ada, Body: "hi"}, TextOptions{}); !errors.Is(err, ErrInvalidTenant) {
		t.Errorf("Send for no tenant: %v, want ErrInvalidTenant", err)
	}
}

func TestADeferredTextFollowsTheRetriesThenIsExhausted(t *testing.T) {
	t.Parallel()
	retry := []time.Duration{time.Minute, time.Hour}
	tt := newTexter(t, TexterConfig{Retry: retry})
	deferred := sms.Result{Outcome: sms.Deferred, Status: 400, Code: 14107, Err: errors.New("pair limit")}
	tt.sender.then(deferred, deferred, deferred)
	id, run := tt.send(t, ada, time.Time{})
	for _, wait := range retry {
		if next := tt.attempt(t, t.Context(), run); next.Kind != NextRetry || next.After != wait {
			t.Fatalf("next = %+v, want a retry after %v", next, wait)
		}
		tt.clock.Advance(wait)
	}
	if next := tt.attempt(t, t.Context(), run); next.Kind != NextDone || next.Err == nil {
		t.Errorf("next = %+v, want done with why", next)
	}
	if x := tt.get(t, id); x.State != TextFailed || x.Failure != TextFailureExhausted || x.Attempts != 3 || x.Code != 14107 {
		t.Errorf("text = %+v, want exhausted after 3", x)
	}
}

func TestAnOptedOutNumberIsSuppressed(t *testing.T) {
	t.Parallel()
	tt := newTexter(t, TexterConfig{})
	tt.sender.then(sms.Result{Outcome: sms.Rejected, Cause: sms.CauseOptedOut, Status: 400, Code: 21610, Err: errors.New("unsubscribed")})
	id, run := tt.send(t, ada, time.Time{})
	tt.attempt(t, t.Context(), run)
	if x := tt.get(t, id); x.State != TextFailed || x.Failure != TextFailureRejected || x.Attempts != 1 {
		t.Errorf("text = %+v, want rejected", x)
	}
	if got := tt.suppressed(t, ada); !slices.Equal(got, []string{"opted_out"}) {
		t.Errorf("suppressed %q, want opted_out", got)
	}
	again, run := tt.send(t, ada, time.Time{})
	tt.attempt(t, t.Context(), run)
	if x := tt.get(t, again); x.State != TextFailed || x.Failure != TextFailureSuppressed || x.Attempts != 0 || len(tt.sender.sends()) != 1 {
		t.Errorf("text to the opted-out number = %+v after %d sends, want suppressed unsent", x, len(tt.sender.sends()))
	}
}

func TestARefusalSaysNothingOfTheNumber(t *testing.T) {
	t.Parallel()
	tt := newTexter(t, TexterConfig{})
	for _, res := range []sms.Result{
		{Outcome: sms.Refused, Status: 400, Code: 21408, Err: errors.New("no permission for the region")},
		{Outcome: sms.Rejected, Status: 400, Err: errors.New("for no cause given")},
	} {
		tt.sender.then(res)
		id, run := tt.send(t, ada, time.Time{})
		tt.attempt(t, t.Context(), run)
		if x := tt.get(t, id); x.State != TextFailed {
			t.Errorf("text = %+v, want failed", x)
		}
	}
	if got := tt.suppressed(t, ada); len(got) != 0 {
		t.Errorf("suppressed %q, want nothing", got)
	}
}

func TestATextThatCantBeSentCountsNoAttempt(t *testing.T) {
	t.Parallel()
	tt := newTexter(t, TexterConfig{})
	tt.sender.then(sms.Result{Outcome: sms.Invalid, Err: sms.ErrMessage})
	id, run := tt.send(t, ada, time.Time{})
	tt.attempt(t, t.Context(), run)
	if x := tt.get(t, id); x.State != TextFailed || x.Failure != TextFailureInvalid || x.Attempts != 0 {
		t.Errorf("text = %+v, want invalid, no attempt counted", x)
	}
}

func TestTheProvidersFaultHoldsEveryTextUncounted(t *testing.T) {
	t.Parallel()
	tt := newTexter(t, TexterConfig{})
	tt.sender.then(sms.Result{Outcome: sms.Refused, Provider: true, Status: 401, Code: 20003, Err: errors.New("bad credentials")})
	first, run := tt.send(t, ada, time.Time{})
	next := tt.attempt(t, t.Context(), run)
	if next.Kind != NextWait || next.After < relayHold {
		t.Fatalf("next = %+v, want a wait past the hold", next)
	}
	if x := tt.get(t, first); x.State != TextQueued || x.Attempts != 0 || x.Sending {
		t.Errorf("held text = %+v, want queued, uncounted", x)
	}
	if p, err := tt.Provider(t.Context()); err != nil || p.HeldUntil.IsZero() || p.Holds != 1 || p.Err != "bad credentials" {
		t.Errorf("Provider while held = %+v, %v", p, err)
	}
	_, second := tt.send(t, "+447700900456", time.Time{})
	if next := tt.attempt(t, t.Context(), second); next.Kind != NextWait || len(tt.sender.sends()) != 1 {
		t.Errorf("a text while held: %+v after %d sends, want a wait, unsent", next, len(tt.sender.sends()))
	}
	tt.clock.Advance(2 * maxHold)
	tt.attempt(t, t.Context(), run)
	if x := tt.get(t, first); x.State != TextAccepted || x.Attempts != 1 {
		t.Errorf("after the hold: %+v, want accepted on its first counted attempt", x)
	}
	if p, err := tt.Provider(t.Context()); err != nil || !p.HeldUntil.IsZero() || p.Holds != 0 {
		t.Errorf("Provider after recovering = %+v, %v; want no hold", p, err)
	}
	if _, _, held, recovered := tt.log.counts(); held != 1 || recovered != 1 {
		t.Errorf("held told %d, recovered %d; want once each", held, recovered)
	}
}

func TestAnUnknownTextIsNeverSentAgain(t *testing.T) {
	t.Parallel()
	tt := newTexter(t, TexterConfig{})
	tt.sender.then(sms.Result{Outcome: sms.Unknown, Err: errors.New("connection lost")})
	id, run := tt.send(t, ada, time.Time{})
	tt.attempt(t, t.Context(), run)
	tt.clock.Advance(24 * time.Hour)
	tt.attempt(t, t.Context(), run)
	if _, unknown, _, _ := tt.log.counts(); tt.get(t, id).State != TextUnknown || len(tt.sender.sends()) != 1 || unknown != 1 {
		t.Errorf("text %+v after %d sends, %d told; want unknown, sent once, told once", tt.get(t, id), len(tt.sender.sends()), unknown)
	}
}

func TestALostAnswerMakesTheTextUnknown(t *testing.T) {
	t.Parallel()
	tt := newTexter(t, TexterConfig{})
	sending, release := make(chan struct{}), make(chan struct{})
	tt.sender.answers = []func(context.Context) sms.Result{func(context.Context) sms.Result {
		close(sending)
		<-release
		return sms.Result{Outcome: sms.Deferred, Status: 503, Err: errors.New("late")}
	}}
	id, run := tt.send(t, ada, time.Time{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = tt.Attempt(t.Context(), run)
	}()
	<-sending
	tt.clock.Advance(tt.sendLimit + tt.grace + sendSlack)
	tt.attempt(t, t.Context(), run)
	if x := tt.get(t, id); x.State != TextUnknown || x.Error != errTextLost.Error() {
		t.Errorf("text = %+v, want unknown, lost", x)
	}
	close(release)
	<-done
	if x := tt.get(t, id); x.State != TextUnknown || len(tt.sender.sends()) != 1 {
		t.Errorf("after a late deferral: %+v, want still unknown, sent once", x)
	}
}

func TestATextExpiresUnsent(t *testing.T) {
	t.Parallel()
	tt := newTexter(t, TexterConfig{})
	id, run := tt.send(t, ada, tt.clock.Now().Add(time.Minute))
	tt.clock.Advance(time.Minute)
	tt.attempt(t, t.Context(), run)
	if x := tt.get(t, id); x.State != TextFailed || x.Failure != TextFailureExpired || len(tt.sender.sends()) != 0 {
		t.Errorf("text = %+v, want expired unsent", x)
	}
}

func TestAKeptTextAnswerIsRecordedByTheNextRun(t *testing.T) {
	t.Parallel()
	tt := newTexter(t, TexterConfig{})
	tt.hooks.OnTextFailed = func(context.Context, pgx.Tx, SettledText) error { return errors.New("hook down") }
	tt.sender.then(sms.Result{Outcome: sms.Rejected, Cause: sms.CauseNumber, Status: 400, Code: 21614, Err: errors.New("not a mobile")})
	id, run := tt.send(t, ada, time.Time{})
	ctx, cancel := context.WithCancel(t.Context())
	tt.sender.mu.Lock()
	answer := tt.sender.answers[0]
	tt.sender.answers[0] = func(c context.Context) sms.Result { r := answer(c); cancel(); return r }
	tt.sender.mu.Unlock()
	if _, err := tt.Attempt(ctx, run); err == nil {
		t.Fatal("Attempt with a failing hook: nil error")
	}
	if x := tt.get(t, id); x.State != TextQueued || !x.Sending {
		t.Fatalf("text = %+v, want its send marked, the answer kept", x)
	}
	tt.hooks.OnTextFailed = nil
	tt.attempt(t, t.Context(), run)
	if x := tt.get(t, id); x.State != TextFailed || x.Failure != TextFailureRejected || x.Code != 21614 || len(tt.sender.sends()) != 1 {
		t.Errorf("text = %+v after %d sends, want the kept rejection, sent once", x, len(tt.sender.sends()))
	}
	if got := tt.suppressed(t, ada); !slices.Equal(got, []string{"undeliverable"}) {
		t.Errorf("suppressed %q, want undeliverable", got)
	}
}

func TestAbandoningATextSettlesByWhetherItWasSent(t *testing.T) {
	t.Parallel()
	tt := newTexter(t, TexterConfig{})
	unsent, run := tt.send(t, ada, time.Time{})
	if err := tt.Abandon(t.Context(), run, run); err != nil {
		t.Fatal(err)
	}
	if x := tt.get(t, unsent); x.State != TextFailed || x.Failure != TextFailureAbandoned {
		t.Errorf("text = %+v, want abandoned", x)
	}
	if failed, _, _, _ := tt.log.counts(); failed != 1 {
		t.Errorf("failed told %d times, want once", failed)
	}
}

func TestTheProviderIsToldWhenATextStopsBeingWorthDelivering(t *testing.T) {
	t.Parallel()
	tt := newTexter(t, TexterConfig{})
	notAfter := tt.clock.Now().Add(10 * time.Minute)
	_, run := tt.send(t, ada, notAfter)
	tt.attempt(t, t.Context(), run)
	if sent := tt.sender.sends(); len(sent) != 1 || !sent[0].NotAfter.Equal(notAfter) {
		t.Errorf("sent %+v, want NotAfter %v, so the provider drops it rather than deliver it late", sent, notAfter)
	}
}

func TestAbandoningATextWhoseSendWasMarkedMakesItUnknown(t *testing.T) {
	t.Parallel()
	tt := newTexter(t, TexterConfig{})
	sending, release := make(chan struct{}), make(chan struct{})
	tt.sender.answers = []func(context.Context) sms.Result{func(context.Context) sms.Result {
		close(sending)
		<-release
		return sms.Result{Outcome: sms.Accepted, ID: "SM9", Status: 201}
	}}
	id, run := tt.send(t, ada, time.Time{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = tt.Attempt(t.Context(), run)
	}()
	<-sending
	if err := tt.Abandon(t.Context(), run); err != nil {
		t.Fatal(err)
	}
	if x := tt.get(t, id); x.State != TextUnknown || tt.lookupDue(t, id).IsZero() {
		t.Errorf("text = %+v, want unknown and to be looked up", x)
	}
	if _, unknown, _, _ := tt.log.counts(); unknown != 1 {
		t.Errorf("unknown told %d times, want once", unknown)
	}
	close(release)
	<-done
	if x := tt.get(t, id); x.State != TextAccepted || x.ProviderID != "SM9" {
		t.Errorf("after the late answer: %+v, want accepted with the provider's id", x)
	}
}

func TestALateRejectionReplacesAnInferredUnknownText(t *testing.T) {
	t.Parallel()
	tt := newTexter(t, TexterConfig{})
	sending, release := make(chan struct{}), make(chan struct{})
	tt.sender.answers = []func(context.Context) sms.Result{func(context.Context) sms.Result {
		close(sending)
		<-release
		return sms.Result{Outcome: sms.Rejected, Cause: sms.CauseOptedOut, Status: 400, Code: 21610, Err: errors.New("unsubscribed")}
	}}
	id, run := tt.send(t, ada, time.Time{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = tt.Attempt(t.Context(), run)
	}()
	<-sending
	tt.clock.Advance(tt.sendLimit + tt.grace + sendSlack)
	tt.attempt(t, t.Context(), run)
	close(release)
	<-done
	if x := tt.get(t, id); x.State != TextFailed || x.Failure != TextFailureRejected {
		t.Errorf("text = %+v, want rejected", x)
	}
	if got := tt.suppressed(t, ada); !slices.Equal(got, []string{"opted_out"}) {
		t.Errorf("suppressed %q, want opted_out", got)
	}
}

func TestAnAccountFaultHoldsWhateverTheAnswerAndSuppressesNothing(t *testing.T) {
	t.Parallel()
	for name, res := range map[string]sms.Result{
		"too many requests": {Outcome: sms.Deferred, Provider: true, Status: 429, Code: 20429, Err: errors.New("concurrency")},
		"a rejection":       {Outcome: sms.Rejected, Provider: true, Cause: sms.CauseNumber, Status: 400, Err: errors.New("odd")},
	} {
		tt := newTexter(t, TexterConfig{})
		tt.sender.then(res)
		id, run := tt.send(t, ada, time.Time{})
		if next := tt.attempt(t, t.Context(), run); next.Kind != NextWait {
			t.Errorf("%s: next = %+v, want a wait", name, next)
		}
		if x := tt.get(t, id); x.State != TextQueued || x.Attempts != 0 || len(tt.suppressed(t, ada)) != 0 {
			t.Errorf("%s: text = %+v, suppressed %q; want held, uncounted, nothing suppressed", name, x, tt.suppressed(t, ada))
		}
	}
}

func TestATextSentInARolledBackTransactionIsNot(t *testing.T) {
	t.Parallel()
	tt := newTexter(t, TexterConfig{})
	tx, err := tt.db.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	id, err := tt.With(tx).Send(t.Context(), "acme", sms.Message{To: ada, Body: "hi"}, TextOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := tt.GetText(t.Context(), "acme", id); !errors.Is(err, ErrNotFound) {
		t.Errorf("GetText after the rollback: %v, want ErrNotFound", err)
	}
}

func TestATextIsOnlyItsTenants(t *testing.T) {
	t.Parallel()
	tt := newTexter(t, TexterConfig{})
	id, _ := tt.send(t, ada, time.Time{})
	if _, err := tt.GetText(t.Context(), "globex", id); !errors.Is(err, ErrNotFound) {
		t.Errorf("another tenant's GetText: %v, want ErrNotFound", err)
	}
}

func TestAnAcceptedTextIsLookedUpOnTheSchedule(t *testing.T) {
	t.Parallel()
	tt := newTexter(t, TexterConfig{LookupAfter: []time.Duration{time.Hour}})
	id, run := tt.send(t, ada, time.Time{})
	tt.attempt(t, t.Context(), run)
	if due := tt.lookupDue(t, id); !due.Equal(tt.clock.Now().Add(time.Hour)) {
		t.Errorf("lookup due %v, want an hour after it was accepted", due)
	}
}

// TestAKeptTextAnswerReadsAsStored pins the kept answer's form: texts keep it across
// versions, so a later one must still read it.
func TestAKeptTextAnswerReadsAsStored(t *testing.T) {
	t.Parallel()
	stored := `{"outcome":"rejected","provider":true,"cause":"number","id":"SM1","status":400,"code":21614,"error":"not a mobile"}`
	got, err := textAnswerFrom([]byte(stored))
	if err != nil {
		t.Fatal(err)
	}
	want := sms.Result{Outcome: sms.Rejected, Provider: true, Cause: sms.CauseNumber, ID: "SM1", Status: 400, Code: 21614}
	if got.Err == nil || got.Err.Error() != "not a mobile" {
		t.Errorf("Err = %v", got.Err)
	}
	got.Err = nil
	if got != want {
		t.Errorf("read %+v, want %+v", got, want)
	}
	again, err := json.Marshal(textAnswerOf(sms.Result{Outcome: sms.Rejected, Provider: true, Cause: sms.CauseNumber, ID: "SM1", Status: 400, Code: 21614, Err: errors.New("not a mobile")}))
	if err != nil || string(again) != stored {
		t.Errorf("kept %s, %v; want %s", again, err, stored)
	}
}

func (tt texterTest) lookupDue(t testing.TB, id TextID) time.Time {
	t.Helper()
	var at *time.Time
	if err := tt.db.QueryRow(t.Context(), "SELECT lookup_at FROM "+tt.schema+".sms WHERE id = $1", uuid.UUID(id)).Scan(&at); err != nil {
		t.Fatal(err)
	}
	if at == nil {
		return time.Time{}
	}
	return *at
}

func TestAnUnknownAnswerIsNeverHeldWhoeverItBlames(t *testing.T) {
	t.Parallel()
	tt := newTexter(t, TexterConfig{})
	tt.sender.then(sms.Result{Outcome: sms.Unknown, Provider: true, Status: 502, Err: errors.New("bad gateway")})
	id, run := tt.send(t, ada, time.Time{})
	tt.attempt(t, t.Context(), run)
	tt.clock.Advance(2 * maxHold)
	tt.attempt(t, t.Context(), run)
	if x := tt.get(t, id); x.State != TextUnknown || len(tt.sender.sends()) != 1 {
		t.Errorf("text = %+v after %d sends, want unknown, sent once", x, len(tt.sender.sends()))
	}
}
