package heraldtest

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/shutthegoatup/herald"
	"github.com/shutthegoatup/herald/sms"
)

// TextHarness makes the queue under test for a Texter.
type TextHarness interface {
	TextQueue(t testing.TB, pool *pgxpool.Pool) TextQueue
}

// TextQueue is a herald.Queue for a Texter's sends, with its queue for the Texter's events
// and what the suite needs to drive both.
type TextQueue interface {
	herald.Queue
	// Events is the queue for the Texter's events.
	Events() herald.Queue
	// Prepare readies both queues for x's runs, as declaring them.
	Prepare(t testing.TB, x *herald.Texter)
	// Work starts workers for x's sends and events, and returns stop, which shuts them
	// down as a signal would and returns once they have.
	Work(t testing.TB, x *herald.Texter, concurrency int) (stop func())
}

// RunText runs the Texter's conformance suite on the harness's queue, on the database's
// own clock, as in production.
func RunText(t *testing.T, h TextHarness) {
	for name, test := range map[string]func(*testing.T, TextHarness){
		"TextsAreSentOnceEach":             textsAreSentOnceEach,
		"AShutdownMidSendRecordsTheText":   aShutdownMidSendRecordsTheText,
		"EventsSettleTextsAndStopNumbers":  eventsSettleTextsAndStopNumbers,
		"AHeldProviderHoldsTextsUncounted": aHeldProviderHoldsTextsUncounted,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			test(t, h)
		})
	}
}

// countingTexts accepts every text after delay, as SM<n>, counting the sends of each; its
// first refusals answers are the provider's fault, held.
type countingTexts struct {
	delay    time.Duration
	refusals int
	started  chan struct{}
	once     sync.Once
	mu       sync.Mutex
	sends    map[string]int
	calls    int
}

func (s *countingTexts) Send(ctx context.Context, m sms.Message) sms.Result {
	s.mu.Lock()
	s.calls++
	if s.calls <= s.refusals {
		s.mu.Unlock()
		return sms.Result{Outcome: sms.Deferred, Provider: true, Status: 429, Code: 20429}
	}
	if s.sends == nil {
		s.sends = map[string]int{}
	}
	s.sends[m.ID]++
	sid := fmt.Sprintf("SM%d", s.calls)
	s.mu.Unlock()
	if s.started != nil {
		s.once.Do(func() { close(s.started) })
	}
	select {
	case <-time.After(s.delay):
		return sms.Result{Outcome: sms.Accepted, ID: sid, Status: 201}
	case <-ctx.Done():
		return sms.Result{Outcome: sms.Unknown, Err: ctx.Err()}
	}
}

func (s *countingTexts) count(id herald.TextID) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sends[id.String()]
}

type textSuite struct {
	t      *testing.T
	x      *herald.Texter
	queue  TextQueue
	sender *countingTexts
}

func newTextSuite(t *testing.T, h TextHarness, sender *countingTexts) *textSuite {
	t.Helper()
	p := Pool(t)
	q := h.TextQueue(t, p)
	x, err := herald.NewTexter(p, herald.TexterConfig{
		Schema: Schema(t, "herald_text"), Queue: q, EventQueue: q.Events(), Sender: sender, Logger: Quiet,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := x.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	q.Prepare(t, x)
	return &textSuite{t: t, x: x, queue: q, sender: sender}
}

func (s *textSuite) send(to string) herald.TextID {
	s.t.Helper()
	id, err := s.x.Send(s.t.Context(), "acme", sms.Message{To: to, Body: "Your code is 123456"}, herald.TextOptions{})
	if err != nil {
		s.t.Fatal(err)
	}
	return id
}

func (s *textSuite) waitFor(id herald.TextID, want herald.TextState) herald.Text {
	s.t.Helper()
	var x herald.Text
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		var err error
		if x, err = s.x.GetText(s.t.Context(), "acme", id); err != nil {
			s.t.Fatal(err)
		}
		if x.State == want {
			return x
		}
	}
	s.t.Fatalf("text %v is %+v, want %v", id, x, want)
	return x
}

func (s *textSuite) record(ev herald.TextEvent) {
	s.t.Helper()
	ev.Provider = "test"
	if stored, err := s.x.RecordEvent(s.t.Context(), ev); err != nil || !stored {
		s.t.Fatalf("RecordEvent(%+v): %v, %v", ev, stored, err)
	}
}

func textsAreSentOnceEach(t *testing.T, h TextHarness) {
	s := newTextSuite(t, h, &countingTexts{delay: time.Millisecond})
	s.queue.Work(t, s.x, 4)
	ids := make([]herald.TextID, 20)
	for i := range ids {
		ids[i] = s.send(fmt.Sprintf("+4477009%05d", i))
	}
	for _, id := range ids {
		if x := s.waitFor(id, herald.TextAccepted); x.ProviderID == "" {
			t.Errorf("text %v was accepted under no id", id)
		}
		if n := s.sender.count(id); n != 1 {
			t.Errorf("text %v was sent %d times, want once", id, n)
		}
	}
}

// A worker told to stop while it sends lets the send finish and records it: the text is
// accepted, sent once, not left unknown.
func aShutdownMidSendRecordsTheText(t *testing.T, h TextHarness) {
	started := make(chan struct{})
	s := newTextSuite(t, h, &countingTexts{delay: 500 * time.Millisecond, started: started})
	stop := s.queue.Work(t, s.x, 1)
	id := s.send("+447700900123")
	<-started
	stop()
	x := s.waitFor(id, herald.TextAccepted)
	if n := s.sender.count(id); n != 1 || x.Sending {
		t.Errorf("text = %+v, sent %d times; want accepted once", x, n)
	}
}

// Events recorded as a provider's handler records them are applied on the events queue: a
// delivery settles its text, an event naming the text by the provider's id alone finds it,
// and an opt-out fails the next text to the number unsent.
func eventsSettleTextsAndStopNumbers(t *testing.T, h TextHarness) {
	s := newTextSuite(t, h, &countingTexts{delay: time.Millisecond})
	s.queue.Work(t, s.x, 2)
	delivered, byID := s.send("+447700900123"), s.send("+447700900456")
	s.waitFor(delivered, herald.TextAccepted)
	sid := s.waitFor(byID, herald.TextAccepted).ProviderID
	s.record(herald.TextEvent{Key: "d", Kind: sms.EventDelivered, Text: delivered, Number: "+447700900123"})
	s.record(herald.TextEvent{Key: "u", Kind: sms.EventUndeliverable, ProviderID: sid, Number: "+447700900456"})
	s.record(herald.TextEvent{Key: "stop", Kind: sms.EventOptedOut, Number: "+447700900789"})
	s.waitFor(delivered, herald.TextDelivered)
	s.waitFor(byID, herald.TextUndelivered)
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		ss, err := s.x.Suppressions(t.Context(), "+447700900789")
		if err != nil {
			t.Fatal(err)
		}
		if len(ss) == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the opted-out number isn't suppressed: %+v", ss)
		}
	}
	stopped := s.send("+447700900789")
	if x := s.waitFor(stopped, herald.TextFailed); x.Failure != herald.TextFailureSuppressed || s.sender.count(stopped) != 0 {
		t.Errorf("a text to an opted-out number: %+v, sent %d times; want suppressed unsent", x, s.sender.count(stopped))
	}
}

// A provider that refuses for the account's sake holds the text, queued and uncounted,
// rather than the queue retrying or failing it.
func aHeldProviderHoldsTextsUncounted(t *testing.T, h TextHarness) {
	s := newTextSuite(t, h, &countingTexts{delay: time.Millisecond, refusals: 1})
	s.queue.Work(t, s.x, 2)
	id := s.send("+447700900123")
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		p, err := s.x.Provider(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if !p.HeldUntil.IsZero() {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the provider was never held")
		}
	}
	if x, err := s.x.GetText(t.Context(), "acme", id); err != nil || x.State != herald.TextQueued || x.Attempts != 0 {
		t.Errorf("a held text = %+v, %v; want queued, uncounted", x, err)
	}
}
