package email

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/shutthegoatup/herald"
	"github.com/shutthegoatup/herald/internal/engine"
	"github.com/shutthegoatup/herald/internal/store"
	"github.com/shutthegoatup/herald/internal/storetest"
)

// scriptedSender answers each send with the next of its answers, or Accepted when they run
// out, and keeps what it was sent.
type scriptedSender struct {
	mu      sync.Mutex
	answers []func(ctx context.Context) Result
	sent    []Message
}

func (s *scriptedSender) Send(ctx context.Context, m Message) Result {
	s.mu.Lock()
	s.sent = append(s.sent, m)
	var answer func(context.Context) Result
	if len(s.answers) > 0 {
		answer, s.answers = s.answers[0], s.answers[1:]
	}
	s.mu.Unlock()
	if answer == nil {
		return Result{Outcome: Accepted, Code: 250, Response: "2.0.0 OK"}
	}
	return answer(ctx)
}

func (s *scriptedSender) then(answers ...Result) *scriptedSender {
	for _, r := range answers {
		s.answers = append(s.answers, func(context.Context) Result { return r })
	}
	return s
}

func (s *scriptedSender) sends() []Message {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]Message(nil), s.sent...)
}

type mailerLog struct {
	mu              sync.Mutex
	failed, unknown []SettledMessage
	held            []Hold
	recovered       []Hold
	events          []AppliedEvent
}

func (l *mailerLog) hooks() MailerHooks {
	return MailerHooks{
		OnFailed: func(_ context.Context, _ pgx.Tx, e SettledMessage) error {
			l.mu.Lock()
			defer l.mu.Unlock()
			l.failed = append(l.failed, e)
			return nil
		},
		OnUnknown: func(_ context.Context, _ pgx.Tx, e SettledMessage) error {
			l.mu.Lock()
			defer l.mu.Unlock()
			l.unknown = append(l.unknown, e)
			return nil
		},
		OnProviderHeld: func(_ context.Context, _ pgx.Tx, r Hold) error {
			l.mu.Lock()
			defer l.mu.Unlock()
			l.held = append(l.held, r)
			return nil
		},
		OnProviderRecovered: func(_ context.Context, _ pgx.Tx, r Hold) error {
			l.mu.Lock()
			defer l.mu.Unlock()
			l.recovered = append(l.recovered, r)
			return nil
		},
		OnEventApplied: func(_ context.Context, _ pgx.Tx, e AppliedEvent) error {
			l.mu.Lock()
			defer l.mu.Unlock()
			l.events = append(l.events, e)
			return nil
		},
	}
}

type mailerTest struct {
	*Mailer
	queue  *storetest.Queue
	events *storetest.Queue
	sender *scriptedSender
	clock  *storetest.Clock
	log    *mailerLog
}

func newMailer(t testing.TB, cfg MailerConfig) mailerTest {
	t.Helper()
	p := storetest.Pool(t)
	mt := mailerTest{queue: &storetest.Queue{}, events: &storetest.Queue{}, sender: &scriptedSender{}, clock: storetest.NewClock(), log: &mailerLog{}}
	if cfg.Schema == "" {
		cfg.Schema = fmt.Sprintf("herald_test_%x", rand.Uint64())
	}
	cfg.Queue, cfg.EventQueue, cfg.Now, cfg.Logger = mt.queue, mt.events, mt.clock.Now, storetest.Quiet
	if cfg.Sender == nil {
		cfg.Sender = mt.sender
	}
	if cfg.Hooks.OnFailed == nil {
		cfg.Hooks = mt.log.hooks()
	}
	m, err := NewMailer(p, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := p.Exec(context.Background(), "DROP SCHEMA IF EXISTS "+cfg.Schema+" CASCADE"); err != nil {
			t.Errorf("dropping schema: %v", err)
		}
	})
	if err := m.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	mt.Mailer = m
	return mt
}

func letter(to string) Message {
	return Message{From: "Alerts <alerts@example.com>", To: to, Subject: "Disk full", Text: "The disk is full."}
}

func (mt mailerTest) send(t testing.TB, to string, opts SendOptions) (ID, herald.RunID) {
	t.Helper()
	before := len(mt.queue.Queued())
	id, err := mt.Send(t.Context(), "acme", letter(to), opts)
	if err != nil {
		t.Fatal(err)
	}
	runs := mt.queue.Queued()
	if len(runs) != before+1 {
		t.Fatalf("Send queued %d runs, want 1", len(runs)-before)
	}
	return id, runs[len(runs)-1]
}

func (mt mailerTest) attempt(t testing.TB, ctx context.Context, run herald.RunID) herald.Next {
	t.Helper()
	next, err := mt.Attempt(ctx, run)
	if err != nil {
		t.Fatal(err)
	}
	return next
}

func (mt mailerTest) get(t testing.TB, id ID) StoredMessage {
	t.Helper()
	e, err := mt.Get(t.Context(), "acme", id)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func TestAnAcceptedEmailIsSentOnceWithItsID(t *testing.T) {
	t.Parallel()
	mt := newMailer(t, MailerConfig{})
	id, run := mt.send(t, "Ada <Ada@Example.org>", SendOptions{})
	if next := mt.attempt(t, t.Context(), run); next.Kind != herald.NextDone || next.Err != nil {
		t.Fatalf("next = %+v, want done", next)
	}
	sent := mt.sender.sends()
	if len(sent) != 1 || sent[0].ID != id.String() || sent[0].To != "Ada <Ada@Example.org>" {
		t.Fatalf("sent %+v, want the email once with its ID", sent)
	}
	e := mt.get(t, id)
	if e.State != StateAccepted || e.Recipient != "ada@example.org" || e.Attempts != 1 || e.Sending || e.AcceptedAt.IsZero() || e.Response != "2.0.0 OK" {
		t.Errorf("email = %+v, want accepted to ada@example.org", e)
	}
	if next := mt.attempt(t, t.Context(), run); next.Kind != herald.NextDone || len(mt.sender.sends()) != 1 {
		t.Errorf("running again: %+v, %d sends; want done, nothing sent again", next, len(mt.sender.sends()))
	}
}

func TestSendCommitsWithTheCaller(t *testing.T) {
	t.Parallel()
	mt := newMailer(t, MailerConfig{})
	tx, err := storetest.Pool(t).Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	id, err := mt.With(tx).Send(t.Context(), "acme", letter("ada@example.org"), SendOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := mt.Get(t.Context(), "acme", id); !errors.Is(err, herald.ErrNotFound) {
		t.Errorf("after a rollback: %v, want ErrNotFound", err)
	}
}

func TestAnEmailThatCantBeSentIsRefusedAtSend(t *testing.T) {
	t.Parallel()
	mt := newMailer(t, MailerConfig{})
	if _, err := mt.Send(t.Context(), "acme", letter("not an address"), SendOptions{}); !errors.Is(err, ErrMessage) {
		t.Errorf("Send = %v, want email.ErrMessage", err)
	}
	if _, err := mt.Send(t.Context(), "", letter("ada@example.org"), SendOptions{}); !errors.Is(err, herald.ErrInvalidTenant) {
		t.Errorf("Send = %v, want ErrInvalidTenant", err)
	}
	if n := len(mt.queue.Queued()); n != 0 {
		t.Errorf("%d runs queued, want none", n)
	}
}

// A run that finds a send marked with no outcome, as after a worker died mid-send, never
// sends it again: the relay may have taken it.
func TestASendMarkedAndNeverRecordedBecomesUnknownAndIsNotSentAgain(t *testing.T) {
	t.Parallel()
	mt := newMailer(t, MailerConfig{})
	id, run := mt.send(t, "ada@example.org", SendOptions{})
	if _, err := storetest.Pool(t).Exec(t.Context(), "UPDATE "+mt.Schema()+".email SET sending_at = $1", mt.clock.Now()); err != nil {
		t.Fatal(err)
	}
	next := mt.attempt(t, t.Context(), run)
	if next.Kind != herald.NextWait || next.After <= 0 {
		t.Fatalf("while the send may still be under way: %+v, want a wait", next)
	}
	mt.clock.Advance(next.After)
	if next := mt.attempt(t, t.Context(), run); next.Kind != herald.NextDone {
		t.Fatalf("after: %+v, want done", next)
	}
	if len(mt.sender.sends()) != 0 {
		t.Errorf("sent %d times, want never", len(mt.sender.sends()))
	}
	if e := mt.get(t, id); e.State != StateUnknown || !e.Sending {
		t.Errorf("email = %+v, want unknown, its mark kept", e)
	}
	if len(mt.log.unknown) != 1 || mt.log.unknown[0].ID != id {
		t.Errorf("OnUnknown told of %+v, want the email once", mt.log.unknown)
	}
}

// A send that answers after a run took it for lost is recorded: the answer is better than
// the guess.
func TestALateAnswerReplacesAnInferredUnknown(t *testing.T) {
	t.Parallel()
	mt := newMailer(t, MailerConfig{})
	sending, release := make(chan struct{}), make(chan struct{})
	mt.sender.answers = []func(context.Context) Result{func(context.Context) Result {
		close(sending)
		<-release
		return Result{Outcome: Accepted, Code: 250}
	}}
	id, run := mt.send(t, "ada@example.org", SendOptions{})
	done := make(chan herald.Next)
	go func() {
		next, _ := mt.Attempt(t.Context(), run)
		done <- next
	}()
	<-sending
	mt.clock.Advance(mt.sendLimit + mt.grace + engine.SendSlack)
	mt.attempt(t, t.Context(), run)
	if e := mt.get(t, id); e.State != StateUnknown {
		t.Fatalf("email = %+v, want unknown while its send is out", e)
	}
	close(release)
	if next := <-done; next.Kind != herald.NextDone {
		t.Errorf("next = %+v, want done", next)
	}
	if e := mt.get(t, id); e.State != StateAccepted || e.Sending {
		t.Errorf("email = %+v, want accepted", e)
	}
}

func TestADeferredEmailFollowsTheRetriesThenIsExhausted(t *testing.T) {
	t.Parallel()
	retry := []time.Duration{time.Minute, time.Hour}
	mt := newMailer(t, MailerConfig{Retry: retry})
	deferred := Result{Outcome: Deferred, Step: StepEnvelope, Code: 451, Err: errors.New("try later")}
	mt.sender.then(deferred, deferred, deferred)
	id, run := mt.send(t, "ada@example.org", SendOptions{})
	for i, wait := range retry {
		next := mt.attempt(t, t.Context(), run)
		if next.Kind != herald.NextRetry || next.After != wait {
			t.Fatalf("send %d: %+v, want a retry after %v", i+1, next, wait)
		}
		if early := mt.attempt(t, t.Context(), run); early.Kind != herald.NextWait || len(mt.sender.sends()) != i+1 {
			t.Fatalf("before it is due: %+v, want a wait and no send", early)
		}
		mt.clock.Advance(wait)
	}
	if next := mt.attempt(t, t.Context(), run); next.Kind != herald.NextDone || next.Err == nil {
		t.Fatalf("last: %+v, want done with why", next)
	}
	if e := mt.get(t, id); e.State != StateFailed || e.Failure != FailureExhausted || e.Attempts != 3 || e.Code != 451 || e.Step != StepEnvelope {
		t.Errorf("email = %+v, want failed as exhausted after 3", e)
	}
	if len(mt.log.failed) != 1 || mt.log.failed[0].Failure != FailureExhausted {
		t.Errorf("OnFailed told of %+v, want it exhausted", mt.log.failed)
	}
}

// A relay that can't be logged in to is the same for every email: it is held, every email
// waits uncounted, and the application hears once.
func TestARelayFaultHoldsEveryEmailUncountedAndIsToldOnce(t *testing.T) {
	t.Parallel()
	mt := newMailer(t, MailerConfig{})
	login := Result{Outcome: Refused, Step: StepLogin, Code: 535, Err: errors.New("authentication failed")}
	mt.sender.then(login, login)
	first, run1 := mt.send(t, "ada@example.org", SendOptions{})
	_, run2 := mt.send(t, "grace@example.org", SendOptions{})
	next := mt.attempt(t, t.Context(), run1)
	if next.Kind != herald.NextWait || next.After < engine.HoldBase || next.After > 2*engine.HoldBase {
		t.Fatalf("next = %+v, want a wait of the hold, spread", next)
	}
	if held := mt.attempt(t, t.Context(), run2); held.Kind != herald.NextWait || len(mt.sender.sends()) != 1 {
		t.Fatalf("another email while held: %+v after %d sends; want a wait, unsent", held, len(mt.sender.sends()))
	}
	r, err := mt.ProviderHold(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if r.HeldUntil.IsZero() || r.Holds != 1 || r.Err == "" {
		t.Errorf("relay = %+v, want held once with why", r)
	}
	mt.clock.Advance(engine.HoldBase)
	if next := mt.attempt(t, t.Context(), run1); next.Kind != herald.NextWait || next.After < 2*engine.HoldBase {
		t.Errorf("held again: %+v, want a longer hold", next)
	}
	if len(mt.log.held) != 1 {
		t.Errorf("OnProviderHeld told %d times, want once a spell", len(mt.log.held))
	}
	mt.clock.Advance(2 * engine.HoldBase)
	if next := mt.attempt(t, t.Context(), run1); next.Kind != herald.NextDone {
		t.Fatalf("once the relay accepts: %+v, want done", next)
	}
	if e := mt.get(t, first); e.State != StateAccepted || e.Attempts != 1 {
		t.Errorf("email = %+v, want accepted, the held sends uncounted", e)
	}
	if r, _ := mt.ProviderHold(t.Context()); r.Holds != 0 || len(mt.log.recovered) != 1 {
		t.Errorf("relay = %+v, recovered %v; want its holds reset, told once", r, mt.log.recovered)
	}
	if spell := mt.log.recovered[0]; spell.Holds != 2 || spell.HeldSince.IsZero() || spell.Err == "" {
		t.Errorf("OnProviderRecovered told %+v, want the spell that ended: two holds, since when, and why", spell)
	}
}

func TestARejectedAddressIsSuppressedOnlyWhenTheAddressIsAtFault(t *testing.T) {
	t.Parallel()
	mt := newMailer(t, MailerConfig{})
	mt.sender.then(
		Result{Outcome: Rejected, Step: StepEnvelope, Code: 550, Status: Status{Class: 5, Subject: 7, Detail: 1}, Err: errors.New("relaying denied")},
		Result{Outcome: Rejected, Step: StepEnvelope, Code: 550, Status: Status{Class: 5, Subject: 1, Detail: 1}, Err: errors.New("no such user")},
	)
	policy, run := mt.send(t, "ada@example.org", SendOptions{})
	mt.attempt(t, t.Context(), run)
	if got := mt.suppressed(t, "ada@example.org"); len(got) != 0 {
		t.Errorf("after a policy refusal: suppressed %q, want not", got)
	}
	if e := mt.get(t, policy); e.State != StateFailed || e.Failure != FailureRejected {
		t.Errorf("email = %+v, want rejected", e)
	}
	gone, run := mt.send(t, "ada@example.org", SendOptions{})
	mt.attempt(t, t.Context(), run)
	ss, err := mt.Suppressions(t.Context(), "ADA@example.org")
	if err != nil || len(ss) != 1 || ss[0].Reason != SuppressedRejected || ss[0].Message != gone {
		t.Fatalf("suppressions = %+v, %v; want rejected by the email", ss, err)
	}
	suppressed, run := mt.send(t, "Ada@Example.org", SendOptions{})
	mt.attempt(t, t.Context(), run)
	if e := mt.get(t, suppressed); e.State != StateFailed || e.Failure != FailureSuppressed || len(mt.sender.sends()) != 2 {
		t.Errorf("email = %+v after %d sends, want suppressed, unsent", e, len(mt.sender.sends()))
	}
	if err := mt.Unsuppress(t.Context(), "ada@example.org"); err != nil {
		t.Fatal(err)
	}
	again, run := mt.send(t, "ada@example.org", SendOptions{})
	mt.attempt(t, t.Context(), run)
	if e := mt.get(t, again); e.State != StateAccepted {
		t.Errorf("after Unsuppress: %+v, want accepted", e)
	}
}

func TestPermanentAnswersFailAtOnce(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		res      Result
		want     Failure
		attempts int
	}{
		{Result{Outcome: Refused, Step: StepMessage, Code: 554, Err: errors.New("content")}, FailureRefused, 1},
		// The relay never answered for a message that couldn't be sent: it counts nothing.
		{Result{Outcome: Invalid, Err: ErrMessage}, FailureInvalid, 0},
	} {
		mt := newMailer(t, MailerConfig{})
		mt.sender.then(tt.res)
		id, run := mt.send(t, "ada@example.org", SendOptions{})
		if next := mt.attempt(t, t.Context(), run); next.Kind != herald.NextDone || next.Err == nil {
			t.Errorf("%v: next = %+v, want done with why", tt.want, next)
		}
		if e := mt.get(t, id); e.State != StateFailed || e.Failure != tt.want || e.Attempts != tt.attempts {
			t.Errorf("email = %+v, want failed as %v after %d attempts", e, tt.want, tt.attempts)
		}
	}
}

func TestAnUnknownAnswerIsNeverSentAgain(t *testing.T) {
	t.Parallel()
	mt := newMailer(t, MailerConfig{})
	mt.sender.then(Result{Outcome: Unknown, Step: StepMessage, Err: errors.New("connection lost")})
	id, run := mt.send(t, "ada@example.org", SendOptions{})
	mt.attempt(t, t.Context(), run)
	mt.clock.Advance(24 * time.Hour)
	mt.attempt(t, t.Context(), run)
	if e := mt.get(t, id); e.State != StateUnknown || len(mt.sender.sends()) != 1 || len(mt.log.unknown) != 1 {
		t.Errorf("email = %+v after %d sends, %d told; want unknown, sent once, told once", e, len(mt.sender.sends()), len(mt.log.unknown))
	}
}

func TestAnEmailHeldPastItsNotAfterExpiresUnsent(t *testing.T) {
	t.Parallel()
	mt := newMailer(t, MailerConfig{})
	mt.sender.then(Result{Outcome: Deferred, Step: StepConnect, Err: errors.New("unreachable")})
	id, run := mt.send(t, "ada@example.org", SendOptions{NotAfter: mt.clock.Now().Add(10 * time.Second)})
	mt.attempt(t, t.Context(), run)
	mt.clock.Advance(time.Hour)
	mt.attempt(t, t.Context(), run)
	if e := mt.get(t, id); e.State != StateFailed || e.Failure != FailureExpired || len(mt.sender.sends()) != 1 {
		t.Errorf("email = %+v after %d sends, want expired", e, len(mt.sender.sends()))
	}
}

// A run whose context has ended, as when its worker is shutting down, sends nothing and
// waits to run again.
func TestAShutdownBeforeTheSendSendsNothing(t *testing.T) {
	t.Parallel()
	mt := newMailer(t, MailerConfig{})
	id, run := mt.send(t, "ada@example.org", SendOptions{})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	next, err := mt.Attempt(ctx, run)
	if err == nil && (next.Kind != herald.NextWait || next.After != 0) {
		t.Errorf("next = %+v, want a wait", next)
	}
	if len(mt.sender.sends()) != 0 {
		t.Errorf("sent %d times, want none", len(mt.sender.sends()))
	}
	if e := mt.get(t, id); e.State != StateQueued || e.Sending {
		t.Errorf("email = %+v, want queued, no mark", e)
	}
	if r, _ := mt.ProviderHold(t.Context()); r.Holds != 0 {
		t.Errorf("relay = %+v, want a shutdown to hold nothing", r)
	}
	if next := mt.attempt(t, t.Context(), run); next.Kind != herald.NextDone || mt.get(t, id).State != StateAccepted {
		t.Errorf("run again: %+v, want accepted", next)
	}
}

// sendTaking is an answer that takes d, unless its context ends first.
func sendTaking(d time.Duration, started chan<- struct{}) func(context.Context) Result {
	return func(ctx context.Context) Result {
		close(started)
		select {
		case <-time.After(d):
			return Result{Outcome: Accepted, Code: 250}
		case <-ctx.Done():
			return Result{Outcome: Unknown, Step: StepMessage, Err: ctx.Err()}
		}
	}
}

// A shutdown during a send gives it ShutdownGrace to finish, and its answer is recorded
// though the run's context has ended.
func TestAShutdownDuringASendLetsItFinish(t *testing.T) {
	t.Parallel()
	mt := newMailer(t, MailerConfig{ShutdownGrace: 2 * time.Second})
	started := make(chan struct{})
	mt.sender.answers = []func(context.Context) Result{sendTaking(200*time.Millisecond, started)}
	id, run := mt.send(t, "ada@example.org", SendOptions{})
	ctx, cancel := context.WithCancel(t.Context())
	go func() {
		<-started
		cancel()
	}()
	if next, err := mt.Attempt(ctx, run); err != nil || next.Kind != herald.NextDone {
		t.Fatalf("Attempt = %+v, %v; want done", next, err)
	}
	if e := mt.get(t, id); e.State != StateAccepted {
		t.Errorf("email = %+v, want accepted", e)
	}
}

func TestAShutdownGraceRunsOutAndTheSendIsUnknown(t *testing.T) {
	t.Parallel()
	for name, grace := range map[string]time.Duration{"a short grace": 100 * time.Millisecond, "no grace": -1} {
		mt := newMailer(t, MailerConfig{ShutdownGrace: grace})
		started := make(chan struct{})
		mt.sender.answers = []func(context.Context) Result{sendTaking(time.Minute, started)}
		id, run := mt.send(t, "ada@example.org", SendOptions{})
		ctx, cancel := context.WithCancel(t.Context())
		go func() {
			<-started
			cancel()
		}()
		start := time.Now()
		if _, err := mt.Attempt(ctx, run); err != nil {
			t.Fatal(err)
		}
		if took := time.Since(start); took > 10*time.Second {
			t.Errorf("%s: the send took %v after the shutdown", name, took)
		}
		if e := mt.get(t, id); e.State != StateUnknown {
			t.Errorf("%s: email = %+v, want unknown", name, e)
		}
	}
}

func TestAbandoningSettlesByWhetherItWasSent(t *testing.T) {
	t.Parallel()
	mt := newMailer(t, MailerConfig{})
	unsent, run1 := mt.send(t, "ada@example.org", SendOptions{})
	marked, run2 := mt.send(t, "grace@example.org", SendOptions{})
	if _, err := storetest.Pool(t).Exec(t.Context(), "UPDATE "+mt.Schema()+".email SET sending_at = $1 WHERE id = $2", mt.clock.Now(), marked); err != nil {
		t.Fatal(err)
	}
	if err := mt.Abandon(t.Context(), run1, run2, run1); err != nil {
		t.Fatal(err)
	}
	if e := mt.get(t, unsent); e.State != StateFailed || e.Failure != FailureAbandoned {
		t.Errorf("unsent = %+v, want abandoned", e)
	}
	if e := mt.get(t, marked); e.State != StateUnknown {
		t.Errorf("marked = %+v, want unknown", e)
	}
	if len(mt.log.failed) != 1 || len(mt.log.unknown) != 1 {
		t.Errorf("told of %d failed and %d unknown, want one each", len(mt.log.failed), len(mt.log.unknown))
	}
}

func TestPruneKeepsQueuedEmails(t *testing.T) {
	t.Parallel()
	mt := newMailer(t, MailerConfig{Retention: time.Hour})
	sent, run := mt.send(t, "ada@example.org", SendOptions{})
	mt.attempt(t, t.Context(), run)
	queued, _ := mt.send(t, "grace@example.org", SendOptions{})
	mt.clock.Advance(2 * time.Hour)
	p, err := mt.Prune(t.Context(), 0)
	if err != nil || p.Messages != 1 {
		t.Fatalf("Prune = %+v, %v; want one", p, err)
	}
	if _, err := mt.Get(t.Context(), "acme", sent); !errors.Is(err, herald.ErrNotFound) {
		t.Errorf("sent: %v, want pruned", err)
	}
	if mt.get(t, queued).State != StateQueued {
		t.Error("the queued email was pruned")
	}
}

func TestSuppressingByHand(t *testing.T) {
	t.Parallel()
	mt := newMailer(t, MailerConfig{})
	if err := mt.Suppress(t.Context(), "Ada <ADA@example.org>", "asked"); err != nil {
		t.Fatal(err)
	}
	if err := mt.Suppress(t.Context(), "ada@example.org", "asked again"); err != nil {
		t.Fatal(err)
	}
	ss, err := mt.Suppressions(t.Context(), "ada@example.org")
	if err != nil || len(ss) != 1 || ss[0].Reason != SuppressedManual || ss[0].Detail != "asked" {
		t.Errorf("suppressions = %+v, %v; want manual, as first asked", ss, err)
	}
	if err := mt.Suppress(t.Context(), "nobody", ""); !errors.Is(err, ErrInvalidAddress) {
		t.Errorf("Suppress(nobody) = %v, want ErrInvalidAddress", err)
	}
	if err := mt.Unsuppress(t.Context(), "grace@example.org"); !errors.Is(err, herald.ErrNotFound) {
		t.Errorf("Unsuppress of one not suppressed = %v, want ErrNotFound", err)
	}
}

// cancelOnMark is a DB whose transactions call cancel once the send's mark is written: a
// shutdown that comes between the mark and the send.
type cancelOnMark struct {
	herald.DB
	cancel context.CancelFunc
}

func (d cancelOnMark) Begin(ctx context.Context) (pgx.Tx, error) {
	tx, err := d.DB.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return markTx{Tx: tx, cancel: d.cancel}, nil
}

type markTx struct {
	pgx.Tx
	cancel context.CancelFunc
}

func (t markTx) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	tag, err := t.Tx.Exec(ctx, sql, args...)
	if strings.Contains(sql, "SET sending_at = ") {
		t.cancel()
	}
	return tag, err
}

func TestAShutdownAfterTheMarkSendsNothing(t *testing.T) {
	t.Parallel()
	mt := newMailer(t, MailerConfig{})
	id, run := mt.send(t, "ada@example.org", SendOptions{})
	ctx, cancel := context.WithCancel(t.Context())
	next, err := mt.With(cancelOnMark{DB: storetest.Pool(t), cancel: cancel}).Attempt(ctx, run)
	if err != nil || next.Kind != herald.NextWait {
		t.Fatalf("Attempt = %+v, %v; want a wait", next, err)
	}
	if len(mt.sender.sends()) != 0 {
		t.Errorf("sent %d times after the shutdown, want none", len(mt.sender.sends()))
	}
	if e := mt.get(t, id); e.State != StateQueued || e.Sending {
		t.Errorf("email = %+v, want queued, its mark cleared", e)
	}
}

// failingFirst fails its first n calls.
type failingFirst struct {
	mu sync.Mutex
	n  int
}

var errHook = errors.New("the hook failed")

func (f *failingFirst) fail() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.n == 0 {
		return nil
	}
	f.n--
	return errHook
}

// A hook's error after a send costs neither the send nor its answer: the record is tried
// again, and when it keeps failing the answer is kept for the next run to record.
func TestAHookErrorAfterASendIsRecordedByTheNextRun(t *testing.T) {
	t.Parallel()
	for name, res := range map[string]Result{
		"a relay fault": {Outcome: Deferred, Step: StepConnect, Err: errors.New("unreachable")},
		"a rejection":   {Outcome: Rejected, Step: StepEnvelope, Code: 550, Status: Status{Class: 5, Subject: 1, Detail: 1}, Err: errors.New("no such user")},
	} {
		log, once := &mailerLog{}, &failingFirst{n: store.RecordTries}
		hooks := log.hooks()
		onFailed, onHeld := hooks.OnFailed, hooks.OnProviderHeld
		hooks.OnFailed = func(ctx context.Context, tx pgx.Tx, e SettledMessage) error {
			if err := once.fail(); err != nil {
				return err
			}
			return onFailed(ctx, tx, e)
		}
		hooks.OnProviderHeld = func(ctx context.Context, tx pgx.Tx, r Hold) error {
			if err := once.fail(); err != nil {
				return err
			}
			return onHeld(ctx, tx, r)
		}
		mt := newMailer(t, MailerConfig{Hooks: hooks})
		mt.sender.then(res)
		id, run := mt.send(t, "ada@example.org", SendOptions{})
		if _, err := mt.Attempt(t.Context(), run); !errors.Is(err, errHook) {
			t.Fatalf("%s: Attempt = %v, want the hook's error", name, err)
		}
		mt.attempt(t, t.Context(), run)
		e := mt.get(t, id)
		if e.State == StateUnknown || len(mt.sender.sends()) != 1 || len(log.unknown) != 0 {
			t.Errorf("%s: email = %+v after %d sends; want it recorded, sent once", name, e, len(mt.sender.sends()))
		}
		switch res.Outcome {
		case Rejected:
			if e.Failure != FailureRejected || len(log.failed) != 1 {
				t.Errorf("%s: email = %+v, told %d; want rejected, told once", name, e, len(log.failed))
			}
			if got := mt.suppressed(t, "ada@example.org"); !slices.Equal(got, []SuppressionReason{SuppressedRejected}) {
				t.Errorf("%s: suppressed %q, want rejected", name, got)
			}
		default:
			if e.State != StateQueued || e.Sending || len(log.held) != 1 {
				t.Errorf("%s: email = %+v, held told %d; want queued for after the hold, told once", name, e, len(log.held))
			}
		}
	}
}

// Sends that fail together hold the relay once, not once each.
func TestFaultsTogetherHoldTheRelayOnce(t *testing.T) {
	t.Parallel()
	mt := newMailer(t, MailerConfig{})
	login := Result{Outcome: Refused, Step: StepLogin, Code: 535, Err: errors.New("authentication failed")}
	var runs []herald.RunID
	for i := range 8 {
		mt.sender.then(login)
		_, run := mt.send(t, fmt.Sprintf("user%d@example.org", i), SendOptions{})
		runs = append(runs, run)
	}
	var wg sync.WaitGroup
	for _, run := range runs {
		wg.Go(func() { _, _ = mt.Attempt(t.Context(), run) })
	}
	wg.Wait()
	r, err := mt.ProviderHold(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if r.Holds != 1 || r.HeldUntil.Sub(mt.clock.Now()) != engine.HoldBase || len(mt.log.held) != 1 {
		t.Errorf("relay = %+v, told %d; want one hold of %v, told once", r, len(mt.log.held), engine.HoldBase)
	}
}

// An email accepted while the relay is held, as one sent just before the hold, ends it.
func TestAnAcceptanceDuringAHoldEndsIt(t *testing.T) {
	t.Parallel()
	mt := newMailer(t, MailerConfig{})
	sending, release := make(chan struct{}), make(chan struct{})
	mt.sender.answers = []func(context.Context) Result{
		func(context.Context) Result {
			close(sending)
			<-release
			return Result{Outcome: Accepted, Code: 250}
		},
		func(context.Context) Result {
			return Result{Outcome: Deferred, Step: StepConnect, Err: errors.New("unreachable")}
		},
	}
	_, first := mt.send(t, "ada@example.org", SendOptions{})
	_, second := mt.send(t, "grace@example.org", SendOptions{})
	third, run := mt.send(t, "linus@example.org", SendOptions{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = mt.Attempt(t.Context(), first)
	}()
	<-sending
	mt.attempt(t, t.Context(), second)
	close(release)
	<-done
	if r, _ := mt.ProviderHold(t.Context()); !r.HeldUntil.IsZero() || r.Holds != 0 || len(mt.log.recovered) != 1 {
		t.Errorf("relay = %+v, recovered %v; want no hold, told once", r, mt.log.recovered)
	}
	if next := mt.attempt(t, t.Context(), run); next.Kind != herald.NextDone || mt.get(t, third).State != StateAccepted {
		t.Errorf("an email after: %+v, want sent at once", next)
	}
}

// A refusal that comes after a run took the send for lost settles the email, and suppresses
// a gone address.
func TestALateRejectionReplacesAnInferredUnknown(t *testing.T) {
	t.Parallel()
	mt := newMailer(t, MailerConfig{})
	sending, release := make(chan struct{}), make(chan struct{})
	mt.sender.answers = []func(context.Context) Result{func(context.Context) Result {
		close(sending)
		<-release
		return Result{Outcome: Rejected, Step: StepEnvelope, Code: 550, Status: Status{Class: 5, Subject: 1, Detail: 1}, Err: errors.New("no such user")}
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
	close(release)
	<-done
	if e := mt.get(t, id); e.State != StateFailed || e.Failure != FailureRejected {
		t.Errorf("email = %+v, want rejected", e)
	}
	if got := mt.suppressed(t, "ada@example.org"); !slices.Equal(got, []SuppressionReason{SuppressedRejected}) {
		t.Errorf("suppressed %q, want rejected", got)
	}
}

func TestALateAnswerThatWouldSendAgainLeavesAnInferredUnknown(t *testing.T) {
	t.Parallel()
	for name, res := range map[string]Result{
		"deferred":        {Outcome: Deferred, Step: StepEnvelope, Code: 451, Err: errors.New("try later")},
		"the relay's own": {Outcome: Deferred, Step: StepConnect, Err: errors.New("unreachable")},
		"a login refused": {Outcome: Refused, Step: StepLogin, Code: 535, Err: errors.New("bad credentials")},
	} {
		mt := newMailer(t, MailerConfig{})
		sending, release := make(chan struct{}), make(chan struct{})
		mt.sender.answers = []func(context.Context) Result{func(context.Context) Result {
			close(sending)
			<-release
			return res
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
		close(release)
		<-done
		mt.clock.Advance(24 * time.Hour)
		mt.attempt(t, t.Context(), run)
		if e := mt.get(t, id); e.State != StateUnknown || len(mt.sender.sends()) != 1 || len(mt.log.held) != 0 {
			t.Errorf("%s: email = %+v after %d sends, relay held %d times; want unknown, sent once, nothing held", name, e, len(mt.sender.sends()), len(mt.log.held))
		}
	}
}

func TestAWaitEndsByTheEmailsNotAfter(t *testing.T) {
	t.Parallel()
	mt := newMailer(t, MailerConfig{})
	mt.sender.then(Result{Outcome: Deferred, Step: StepConnect, Err: errors.New("unreachable")})
	_, first := mt.send(t, "ada@example.org", SendOptions{})
	mt.attempt(t, t.Context(), first)
	_, run := mt.send(t, "grace@example.org", SendOptions{NotAfter: mt.clock.Now().Add(5 * time.Second)})
	if next := mt.attempt(t, t.Context(), run); next.Kind != herald.NextWait || next.After > 5*time.Second {
		t.Errorf("next = %+v, want a wait to the email's NotAfter", next)
	}
}

func TestAKeptAnswerFromAnEarlierVersionReads(t *testing.T) {
	t.Parallel()
	r, err := answerFrom([]byte(`{"outcome":5,"status":"4.4.2","step":5,"error":"connection lost"}`))
	if err != nil || r.Outcome != Unknown || r.Step != StepMessage || r.Status != (Status{Class: 4, Subject: 4, Detail: 2}) || r.Err == nil {
		t.Errorf("read %+v, %v", r, err)
	}
	b, err := json.Marshal(answerOf(r))
	if err != nil || !strings.Contains(string(b), `"outcome":5`) {
		t.Errorf("kept %s, %v; want the outcome by number, as before", b, err)
	}
}
