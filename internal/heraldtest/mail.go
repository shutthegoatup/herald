package heraldtest

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/shutthegoatup/herald"
	"github.com/shutthegoatup/herald/email"
	"github.com/shutthegoatup/herald/postmark"
	"github.com/shutthegoatup/herald/smtp2go"
)

// MailHarness makes the queue under test for a Mailer.
type MailHarness interface {
	MailQueue(t testing.TB, pool *pgxpool.Pool) MailQueue
}

// MailQueue is a herald.Queue for a Mailer's sends, with its queue for the Mailer's events
// and what the suite needs to drive both.
type MailQueue interface {
	herald.Queue
	// Events is the queue for the Mailer's events.
	Events() herald.Queue
	// Prepare readies both queues for m's runs, as declaring them.
	Prepare(t testing.TB, m *herald.Mailer)
	// Work starts workers for m's sends and events, and returns stop, which shuts them
	// down as a signal would and returns once they have.
	Work(t testing.TB, m *herald.Mailer, concurrency int) (stop func())
}

// RunMail runs the Mailer's conformance suite on the harness's queue, on the database's
// own clock, as in production.
func RunMail(t *testing.T, h MailHarness) {
	for name, test := range map[string]func(*testing.T, MailHarness){
		"EmailsAreSentOnceEach":         emailsAreSentOnceEach,
		"AShutdownMidSendRecordsItOnce": aShutdownMidSendRecordsItOnce,
		"ProviderEventsSettleEmails":    providerEventsSettleEmails,
		"PostmarkEventsSettleEmails":    postmarkEventsSettleEmails,
		"LostCallbacksAreSweptUp":       lostCallbacksAreSweptUp,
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
	headers map[string]map[string]string
}

func (s *countingSender) Send(ctx context.Context, m email.Message) email.Result {
	s.mu.Lock()
	if s.sends == nil {
		s.sends, s.headers = map[string]int{}, map[string]map[string]string{}
	}
	s.sends[m.ID]++
	s.headers[m.ID] = m.Header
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

// header is the header the email was last sent with.
func (s *countingSender) header(id herald.EmailID, name string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.headers[id.String()][name]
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
	return newMailSuiteVia(t, h, sender, sender)
}

// newMailSuiteVia sends through via, which sends on through sender.
func newMailSuiteVia(t *testing.T, h MailHarness, sender *countingSender, via herald.EmailSender) *mailSuite {
	t.Helper()
	return newMailSuiteWith(t, h, sender, herald.MailerConfig{Sender: via})
}

// newMailSuiteWith makes the suite's Mailer from cfg, sending through sender unless cfg
// names another.
func newMailSuiteWith(t *testing.T, h MailHarness, sender *countingSender, cfg herald.MailerConfig) *mailSuite {
	t.Helper()
	p := Pool(t)
	q := h.MailQueue(t, p)
	cfg.Schema, cfg.Queue, cfg.EventQueue, cfg.Logger = Schema(t, "herald_mail"), q, q.Events(), Quiet
	if cfg.Sender == nil {
		cfg.Sender = sender
	}
	m, err := herald.NewMailer(p, cfg)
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

// smtp2go's webhooks, posted to its handler, are stored once each and applied on the events
// queue: a delivery settles its email, a hard bounce and a complaint suppress theirs.
func providerEventsSettleEmails(t *testing.T, h MailHarness) {
	s := newMailSuite(t, h, &countingSender{delay: time.Millisecond})
	s.queue.Work(t, s.m, 2)
	handler, err := smtp2go.Handler(s.m, smtp2go.Config{Secret: "s3cret", Logger: Quiet})
	if err != nil {
		t.Fatal(err)
	}
	post := func(body string) {
		t.Helper()
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer s3cret")
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		if w.Code != http.StatusOK {
			t.Fatalf("webhook answered %d: %s", w.Code, w.Body)
		}
	}
	webhook := func(event string, id herald.EmailID, to string) string {
		return fmt.Sprintf(`{"event":%s,"rcpt":%q,"message-id":"<%s@example.com>","message":"550 5.1.1 unknown user"}`, event, to, id)
	}
	delivered, bounced, complained := s.send("ada@example.org"), s.send("grace@example.org"), s.send("linus@example.org")
	for _, id := range []herald.EmailID{delivered, bounced, complained} {
		s.waitFor(id, herald.EmailAccepted)
	}
	post(webhook(`"delivered"`, delivered, "ada@example.org"))
	post(webhook(`"bounce","bounce":"hard"`, bounced, "grace@example.org"))
	post(webhook(`"spam"`, complained, "linus@example.org"))
	post(webhook(`"spam"`, complained, "linus@example.org"))
	s.waitFor(delivered, herald.EmailDelivered)
	s.waitFor(bounced, herald.EmailBounced)
	s.waitFor(complained, herald.EmailComplained)
	for addr, want := range map[string]herald.SuppressionReason{
		"grace@example.org": herald.SuppressedHardBounce, "linus@example.org": herald.SuppressedComplaint,
	} {
		if got, err := s.m.Suppressions(t.Context(), addr); err != nil || len(got) != 1 || got[0].Reason != want {
			t.Errorf("%s: %+v, %v; want suppressed for %s", addr, got, err, want)
		}
	}
	if got, err := s.m.Suppressions(t.Context(), "ada@example.org"); err != nil || len(got) != 0 {
		t.Errorf("a delivered address: %+v, %v; want not suppressed", got, err)
	}
}

// Postmark's webhooks name an email only by the metadata postmark.Sender gave it on its way
// to the relay: a delivery settles its email, a hard bounce and a complaint suppress theirs,
// a soft bounce Postmark deactivated the address for suppresses it as Postmark did, and
// Postmark's reactivation clears that.
func postmarkEventsSettleEmails(t *testing.T, h MailHarness) {
	sender := &countingSender{delay: time.Millisecond}
	s := newMailSuiteVia(t, h, sender, postmark.Sender(sender))
	s.queue.Work(t, s.m, 2)
	handler, err := postmark.Handler(s.m, postmark.Config{Secret: "s3cret", Logger: Quiet})
	if err != nil {
		t.Fatal(err)
	}
	post := func(body string) {
		t.Helper()
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", strings.NewReader(body))
		req.SetBasicAuth("herald", "s3cret")
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		if w.Code != http.StatusOK {
			t.Fatalf("webhook answered %d: %s", w.Code, w.Body)
		}
	}
	tag := func(id herald.EmailID) string { return sender.header(id, "X-PM-Metadata-"+postmark.MetadataKey) }
	bounce := func(n int, typ string, id herald.EmailID, to string, inactive bool) string {
		return fmt.Sprintf(`{"RecordType":"Bounce","ID":%d,"Type":%q,"Email":%q,"Inactive":%t,"Details":"550 5.1.1 unknown","Metadata":{%q:%q}}`,
			n, typ, to, inactive, postmark.MetadataKey, tag(id))
	}
	delivered, bounced, deactivated, complained := s.send("ada@example.org"), s.send("grace@example.org"), s.send("alan@example.org"), s.send("linus@example.org")
	for _, id := range []herald.EmailID{delivered, bounced, deactivated, complained} {
		s.waitFor(id, herald.EmailAccepted)
		if tag(id) != id.String() {
			t.Fatalf("email %s reached the relay tagged %q", id, tag(id))
		}
	}
	post(fmt.Sprintf(`{"RecordType":"Delivery","Recipient":"ada@example.org","DeliveredAt":"2030-01-01T12:00:00.1234567Z","Metadata":{%q:%q}}`,
		postmark.MetadataKey, tag(delivered)))
	post(bounce(1, "HardBounce", bounced, "grace@example.org", true))
	post(bounce(2, "SoftBounce", deactivated, "alan@example.org", true))
	refused := s.send("edsger@example.org")
	s.waitFor(refused, herald.EmailAccepted)
	post(bounce(4, "SMTPApiError", refused, "edsger@example.org", true))
	complaint := fmt.Sprintf(`{"RecordType":"SpamComplaint","ID":3,"Type":"SpamComplaint","Email":"linus@example.org","Inactive":true,"Metadata":{%q:%q}}`,
		postmark.MetadataKey, tag(complained))
	post(complaint)
	post(complaint)
	s.waitFor(delivered, herald.EmailDelivered)
	s.waitFor(bounced, herald.EmailBounced)
	s.waitFor(deactivated, herald.EmailBounced)
	s.waitFor(complained, herald.EmailComplained)
	if e := s.waitFor(refused, herald.EmailFailed); e.Failure != herald.EmailFailureRejected {
		t.Errorf("an email Postmark refused after taking it: %+v, want rejected", e)
	}
	for addr, want := range map[string]herald.SuppressionReason{
		"grace@example.org": herald.SuppressedHardBounce, "alan@example.org": herald.SuppressedProvider,
		"linus@example.org": herald.SuppressedComplaint, "edsger@example.org": herald.SuppressedProvider,
	} {
		if got, err := s.m.Suppressions(t.Context(), addr); err != nil || len(got) != 1 || got[0].Reason != want {
			t.Errorf("%s: %+v, %v; want suppressed for %s", addr, got, err, want)
		}
	}
	if got, err := s.m.Suppressions(t.Context(), "ada@example.org"); err != nil || len(got) != 0 {
		t.Errorf("a delivered address: %+v, %v; want not suppressed", got, err)
	}
	if evs, err := s.m.EmailEvents(t.Context(), "acme", complained); err != nil || len(evs) != 1 {
		t.Errorf("the complaint sent twice: %+v, %v; want stored once", evs, err)
	}
	// Postmark's reactivation clears what herald held on its word alone, and only that.
	for _, to := range []string{"alan@example.org", "grace@example.org"} {
		post(fmt.Sprintf(`{"RecordType":"SubscriptionChange","Recipient":%q,"Origin":"Admin","SuppressSending":false,"SuppressionReason":null,"ChangedAt":"2030-01-02T00:00:00Z","MessageID":null,"Metadata":{}}`, to))
	}
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		got, err := s.m.Suppressions(t.Context(), "alan@example.org")
		if err != nil {
			t.Fatal(err)
		}
		if len(got) == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("a reactivated address is still suppressed: %+v", got)
		}
	}
	if got, err := s.m.Suppressions(t.Context(), "grace@example.org"); err != nil || len(got) != 1 || got[0].Reason != herald.SuppressedHardBounce {
		t.Errorf("a hard bounce reactivated at Postmark: %+v, %v; want herald's kept", got, err)
	}
}

// deliveredLookup is a provider that delivered every email it is asked about.
type deliveredLookup struct{}

func (deliveredLookup) LookupEmail(_ context.Context, e herald.SentEmail) (herald.LookedUp, error) {
	return herald.LookedUp{Found: true, Events: []herald.EmailEvent{{
		Provider: "test", Key: "delivered:" + e.ID.String(), Kind: herald.EventDelivered, Email: e.ID,
		Recipient: e.Recipient, Payload: []byte(`{}`),
	}}}, nil
}

// An email whose callbacks never came is settled by Sweep's lookup, applied on the events
// queue as a callback's events are, and asked about no more.
func lostCallbacksAreSweptUp(t *testing.T, h MailHarness) {
	sender := &countingSender{delay: time.Millisecond}
	s := newMailSuiteWith(t, h, sender, herald.MailerConfig{Lookup: deliveredLookup{}, LookupAfter: []time.Duration{time.Millisecond}})
	s.queue.Work(t, s.m, 2)
	ids := []herald.EmailID{s.send("ada@example.org"), s.send("grace@example.org")}
	for _, id := range ids {
		s.waitFor(id, herald.EmailAccepted)
	}
	time.Sleep(5 * time.Millisecond)
	swept, err := s.m.Sweep(t.Context(), 10)
	if err != nil || swept.LookedUp != 2 || swept.Events != 2 {
		t.Fatalf("Sweep = %+v, %v; want both looked up", swept, err)
	}
	for _, id := range ids {
		s.waitFor(id, herald.EmailDelivered)
	}
	time.Sleep(5 * time.Millisecond)
	if swept, err := s.m.Sweep(t.Context(), 10); err != nil || swept.LookedUp != 0 {
		t.Errorf("a second Sweep = %+v, %v; want nothing due", swept, err)
	}
}
