package heraldtest

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/shutthegoatup/herald"
	"github.com/shutthegoatup/herald/email"
)

// MailHarness makes the queue under test for a Mailer.
type MailHarness interface {
	MailQueue(t testing.TB, pool *pgxpool.Pool) MailQueue
}

// MailQueue is a herald.Queue for a Mailer's runs, with what the suite needs to drive it.
type MailQueue interface {
	herald.Queue
	// Prepare readies the queue for m's runs, as declaring it.
	Prepare(t testing.TB, m *herald.Mailer)
	// Work starts workers for m's runs, and returns stop, which shuts them down as a
	// signal would and returns once they have.
	Work(t testing.TB, m *herald.Mailer, concurrency int) (stop func())
}

// RunMail runs the Mailer's conformance suite on the harness's queue, on the database's
// own clock, as in production.
func RunMail(t *testing.T, h MailHarness) {
	for name, test := range map[string]func(*testing.T, MailHarness){
		"EmailsAreSentOnceEach":         emailsAreSentOnceEach,
		"AShutdownMidSendRecordsItOnce": aShutdownMidSendRecordsItOnce,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			test(t, h)
		})
	}
}

// countingSender accepts every email after delay, counting the sends of each.
type countingSender struct {
	delay   time.Duration
	started chan struct{}
	once    sync.Once
	mu      sync.Mutex
	sends   map[string]int
}

func (s *countingSender) Send(ctx context.Context, m email.Message) email.Result {
	s.mu.Lock()
	if s.sends == nil {
		s.sends = map[string]int{}
	}
	s.sends[m.ID]++
	s.mu.Unlock()
	if s.started != nil {
		s.once.Do(func() { close(s.started) })
	}
	select {
	case <-time.After(s.delay):
		return email.Result{Outcome: email.Accepted, Code: 250}
	case <-ctx.Done():
		return email.Result{Outcome: email.Unknown, Step: email.StepMessage, Err: ctx.Err()}
	}
}

func (s *countingSender) count(id herald.EmailID) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sends[id.String()]
}

type mailSuite struct {
	t      *testing.T
	m      *herald.Mailer
	queue  MailQueue
	sender *countingSender
}

func newMailSuite(t *testing.T, h MailHarness, sender *countingSender) *mailSuite {
	t.Helper()
	p := Pool(t)
	q := h.MailQueue(t, p)
	m, err := herald.NewMailer(p, herald.MailerConfig{Schema: Schema(t, "herald_mail"), Queue: q, Sender: sender, Logger: Quiet})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	q.Prepare(t, m)
	return &mailSuite{t: t, m: m, queue: q, sender: sender}
}

func (s *mailSuite) send(to string) herald.EmailID {
	s.t.Helper()
	id, err := s.m.Send(s.t.Context(), "acme", email.Message{
		From: "alerts@example.com", To: to, Subject: "Disk full", Text: "The disk is full.",
	}, herald.SendOptions{})
	if err != nil {
		s.t.Fatal(err)
	}
	return id
}

func (s *mailSuite) waitFor(id herald.EmailID, want herald.EmailState) herald.Email {
	s.t.Helper()
	var e herald.Email
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		var err error
		if e, err = s.m.GetEmail(s.t.Context(), "acme", id); err != nil {
			s.t.Fatal(err)
		}
		if e.State == want {
			return e
		}
	}
	s.t.Fatalf("email %v is %+v, want %v", id, e, want)
	return e
}

func emailsAreSentOnceEach(t *testing.T, h MailHarness) {
	s := newMailSuite(t, h, &countingSender{delay: time.Millisecond})
	s.queue.Work(t, s.m, 4)
	ids := make([]herald.EmailID, 20)
	for i := range ids {
		ids[i] = s.send(fmt.Sprintf("user%d@example.org", i))
	}
	for _, id := range ids {
		s.waitFor(id, herald.EmailAccepted)
		if n := s.sender.count(id); n != 1 {
			t.Errorf("email %v was sent %d times, want once", id, n)
		}
	}
}

// A worker told to stop while it sends lets the send finish and records it: the email is
// accepted, sent once, not left unknown.
func aShutdownMidSendRecordsItOnce(t *testing.T, h MailHarness) {
	started := make(chan struct{})
	s := newMailSuite(t, h, &countingSender{delay: 500 * time.Millisecond, started: started})
	stop := s.queue.Work(t, s.m, 1)
	id := s.send("ada@example.org")
	<-started
	stop()
	e := s.waitFor(id, herald.EmailAccepted)
	if n := s.sender.count(id); n != 1 || e.Sending {
		t.Errorf("email = %+v, sent %d times; want accepted once", e, n)
	}
}
