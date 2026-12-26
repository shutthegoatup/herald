package email

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/mail"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/emersion/go-sasl"
	"github.com/emersion/go-smtp"
)

// relay is an SMTP server whose answers a test scripts.
type relay struct {
	addr string
	mu   sync.Mutex
	got  []*mail.Message
	auth []string
	// Each answers one step; nil accepts.
	mail, rcpt func() error
	// data runs after the message was read whole, with the connection, before the reply.
	data func(c *smtp.Conn) error
	// release ends whatever a step is waiting on, when the test ends.
	release chan struct{}
}

func newRelay(t *testing.T, script func(*relay)) *relay {
	t.Helper()
	r := &relay{release: make(chan struct{})}
	script(r)
	s := smtp.NewServer(smtp.BackendFunc(func(c *smtp.Conn) (smtp.Session, error) {
		return &session{r: r, c: c}, nil
	}))
	s.Domain = "relay.test"
	s.AllowInsecureAuth = true
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	r.addr = l.Addr().String()
	go func() { _ = s.Serve(l) }()
	t.Cleanup(func() {
		close(r.release)
		_ = s.Close()
	})
	return r
}

func (r *relay) sender(t *testing.T, opts Options) *Sender {
	t.Helper()
	host, port, _ := net.SplitHostPort(r.addr)
	opts.Host = host
	opts.Port, _ = strconv.Atoi(port)
	opts.Security = Plaintext
	s, err := NewSender(opts)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func (r *relay) received() []*mail.Message {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.got
}

func (r *relay) logins() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.auth
}

type session struct {
	r *relay
	c *smtp.Conn
}

func (s *session) AuthMechanisms() []string { return []string{sasl.Plain} }

func (s *session) Auth(string) (sasl.Server, error) {
	return sasl.NewPlainServer(func(_, username, password string) error {
		s.r.mu.Lock()
		s.r.auth = append(s.r.auth, username)
		s.r.mu.Unlock()
		if password != "secret" {
			return &smtp.SMTPError{Code: 535, EnhancedCode: smtp.EnhancedCode{5, 7, 8}, Message: "authentication failed"}
		}
		return nil
	}), nil
}

func (s *session) Mail(string, *smtp.MailOptions) error { return call(s.r.mail) }
func (s *session) Rcpt(string, *smtp.RcptOptions) error { return call(s.r.rcpt) }

func (s *session) Data(r io.Reader) error {
	body, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	if s.r.data != nil {
		if err := s.r.data(s.c); err != nil {
			return err
		}
	}
	m, err := mail.ReadMessage(bytes.NewReader(body))
	if err != nil {
		return err
	}
	s.r.mu.Lock()
	s.r.got = append(s.r.got, m)
	s.r.mu.Unlock()
	return nil
}

func (s *session) Reset()        {}
func (s *session) Logout() error { return nil }

func call(f func() error) error {
	if f == nil {
		return nil
	}
	return f()
}

func reply(code int, status [3]int, text string) error {
	return &smtp.SMTPError{Code: code, EnhancedCode: smtp.EnhancedCode(status), Message: text}
}

func message() Message {
	return Message{
		ID: "0190a6c4-2f0e-7c3a-9d1e-5b8f2a6c4e10", From: "Alerts <alerts@example.com>", To: "ada@example.org",
		Subject: "Disk full", Text: "The disk is full.", HTML: "<p>The disk is full.</p>",
	}
}

func TestAnAcceptedMessageIsSentAsWritten(t *testing.T) {
	t.Parallel()
	r := newRelay(t, func(*relay) {})
	m := message()
	m.Header = map[string]string{"X-Herald-ID": m.ID}
	m.Unsubscribe = "https://example.com/unsubscribe/opaque"
	res := r.sender(t, Options{}).Send(t.Context(), m)
	if res.Outcome != Accepted || res.Code != 250 || res.Err != nil || res.Response == "" {
		t.Fatalf("%+v; want accepted, with the relay's answer", res)
	}
	got := r.received()
	if len(got) != 1 {
		t.Fatalf("the relay received %d messages, want 1", len(got))
	}
	h := got[0].Header
	for name, want := range map[string]string{
		"Message-Id":            "<" + m.ID + "@example.com>",
		"To":                    "<ada@example.org>",
		"Subject":               "Disk full",
		"X-Herald-Id":           m.ID,
		"List-Unsubscribe":      "<https://example.com/unsubscribe/opaque>",
		"List-Unsubscribe-Post": "List-Unsubscribe=One-Click",
	} {
		if h.Get(name) != want {
			t.Errorf("%s: %q, want %q", name, h.Get(name), want)
		}
	}
}

func TestTheRelaysAnswerSaysWhatCameOfTheMessage(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name   string
		script func(*relay)
		want   Outcome
		step   Step
		code   int
		status Status
	}{
		{"a 4xx to MAIL FROM is deferred", func(r *relay) {
			r.mail = func() error { return reply(451, [3]int{4, 3, 0}, "try again later") }
		}, Deferred, StepEnvelope, 451, Status{4, 3, 0}},
		{"a 5xx to MAIL FROM is refused", func(r *relay) {
			r.mail = func() error { return reply(550, [3]int{5, 7, 1}, "sender not verified") }
		}, Refused, StepEnvelope, 550, Status{5, 7, 1}},
		{"a 5xx to RCPT TO rejects the recipient", func(r *relay) {
			r.rcpt = func() error { return reply(550, [3]int{5, 1, 1}, "no such user") }
		}, Rejected, StepEnvelope, 550, Status{5, 1, 1}},
		{"a 4xx to RCPT TO is deferred", func(r *relay) {
			r.rcpt = func() error { return reply(452, [3]int{4, 2, 2}, "mailbox full") }
		}, Deferred, StepEnvelope, 452, Status{4, 2, 2}},
		{"a 5xx after the message is refused", func(r *relay) {
			r.data = func(*smtp.Conn) error { return reply(554, [3]int{5, 7, 1}, "message refused") }
		}, Refused, StepMessage, 554, Status{5, 7, 1}},
		{"a 4xx after the message is deferred", func(r *relay) {
			r.data = func(*smtp.Conn) error { return reply(451, [3]int{4, 3, 0}, "queue full") }
		}, Deferred, StepMessage, 451, Status{4, 3, 0}},
		{"a connection lost after the message is unknown", func(r *relay) {
			r.data = func(c *smtp.Conn) error { _ = c.Conn().Close(); return nil }
		}, Unknown, StepMessage, 0, Status{}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			r := newRelay(t, tt.script)
			res := r.sender(t, Options{}).Send(t.Context(), message())
			if res.Outcome != tt.want || res.Step != tt.step || res.Code != tt.code || res.Status != tt.status || res.Err == nil {
				t.Errorf("%+v; want %v at %v, code %d, status %v, with why", res, tt.want, tt.step, tt.code, tt.status)
			}
		})
	}
}

// rawRelay answers each command as a relay would, and hands the message to onData after
// the 354, with the connection, to do as the test needs.
func rawRelay(t *testing.T, onData func(c net.Conn, r *bufio.Reader)) *relay {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	go func() {
		c, err := l.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		r := bufio.NewReader(c)
		_, _ = io.WriteString(c, "220 relay.test ESMTP\r\n")
		for {
			line, err := r.ReadString('\n')
			if err != nil {
				return
			}
			switch cmd := strings.ToUpper(strings.Fields(line + " x")[0]); cmd {
			case "EHLO", "HELO":
				_, _ = io.WriteString(c, "250 relay.test\r\n")
			case "DATA":
				_, _ = io.WriteString(c, "354 go ahead\r\n")
				onData(c, r)
				return
			default:
				_, _ = io.WriteString(c, "250 OK\r\n")
			}
		}
	}()
	return &relay{addr: l.Addr().String()}
}

// A relay discards a message it didn't receive whole (RFC 5321 §4.1.1.4). A message too big
// to be buffered can't have reached its end when the connection is lost while it is written.
func TestAConnectionLostWhileALargeMessageIsWrittenIsDeferred(t *testing.T) {
	t.Parallel()
	r := rawRelay(t, func(c net.Conn, r *bufio.Reader) {
		_, _ = r.Peek(1)
		_ = c.(*net.TCPConn).SetLinger(0)
	})
	m := message()
	m.Text = strings.Repeat("The disk is full.\n", 1<<18)
	if res := r.sender(t, Options{}).Send(t.Context(), m); res.Outcome != Deferred || res.Err == nil {
		t.Errorf("%+v; want deferred", res)
	}
}

func TestAConnectionLostWhileASmallMessageIsWrittenIsUnknown(t *testing.T) {
	t.Parallel()
	r := rawRelay(t, func(c net.Conn, r *bufio.Reader) { _, _ = r.Peek(1) })
	if res := r.sender(t, Options{}).Send(t.Context(), message()); res.Outcome != Unknown {
		t.Errorf("%+v; want unknown: its end may have reached the relay", res)
	}
}

// After the 250, nothing the relay does undoes the acceptance, such as dropping the RSET.
func TestAMessageAcceptedIsAcceptedWhateverFollows(t *testing.T) {
	t.Parallel()
	r := rawRelay(t, func(c net.Conn, r *bufio.Reader) {
		for {
			line, err := r.ReadString('\n')
			if err != nil {
				return
			}
			if line == ".\r\n" {
				_, _ = io.WriteString(c, "250 2.0.0 OK id=1\r\n")
				return
			}
		}
	})
	res := r.sender(t, Options{}).Send(t.Context(), message())
	if res.Outcome != Accepted || res.Step != StepNone || res.Response != "2.0.0 OK id=1" {
		t.Errorf("%+v; want accepted, with the relay's answer", res)
	}
}

func TestACancelAfterTheMessageIsUnknown(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	r := newRelay(t, func(r *relay) {
		r.data = func(*smtp.Conn) error {
			cancel()
			<-r.release
			return nil
		}
	})
	if res := r.sender(t, Options{}).Send(ctx, message()); res.Outcome != Unknown {
		t.Errorf("%+v; want unknown: the relay may have taken it", res)
	}
}

func TestAnExpiredContextSendsNothingAndIsDeferred(t *testing.T) {
	t.Parallel()
	r := newRelay(t, func(*relay) {})
	ctx, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer cancel()
	if res := r.sender(t, Options{}).Send(ctx, message()); res.Outcome != Deferred || errors.Is(res.Err, ErrMessage) {
		t.Errorf("%+v; want deferred", res)
	}
	if len(r.received()) != 0 {
		t.Errorf("the relay received %d messages, want none", len(r.received()))
	}
}

// go-mail finds a status anywhere in a reply; only one that begins its text is the relay's.
func TestAStatusIsReadOnlyFromTheStartOfTheReply(t *testing.T) {
	t.Parallel()
	r := newRelay(t, func(r *relay) {
		r.rcpt = func() error {
			return &smtp.SMTPError{Code: 550, EnhancedCode: smtp.NoEnhancedCode, Message: "blocked by [10.4.1.2]"}
		}
	})
	if res := r.sender(t, Options{}).Send(t.Context(), message()); res.Outcome != Rejected || res.Status != (Status{}) {
		t.Errorf("%+v; want rejected with no status", res)
	}
}

func TestNoReplyAfterTheMessageIsUnknown(t *testing.T) {
	t.Parallel()
	r := newRelay(t, func(r *relay) {
		r.data = func(*smtp.Conn) error {
			<-r.release
			return nil
		}
	})
	res := r.sender(t, Options{Timeout: 300 * time.Millisecond}).Send(t.Context(), message())
	if res.Outcome != Unknown {
		t.Errorf("%+v; want unknown: the relay may have taken it", res)
	}
}

func TestACancelledSendBeforeTheMessageIsCancelled(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	r := newRelay(t, func(r *relay) {
		r.rcpt = func() error {
			cancel()
			<-r.release
			return nil
		}
	})
	if res := r.sender(t, Options{}).Send(ctx, message()); res.Outcome != Cancelled || res.Duration > 5*time.Second {
		t.Errorf("%+v; want cancelled at once", res)
	}
}

func TestATimeoutBeforeTheMessageIsDeferred(t *testing.T) {
	t.Parallel()
	r := newRelay(t, func(r *relay) {
		r.rcpt = func() error {
			<-r.release
			return nil
		}
	})
	if res := r.sender(t, Options{Timeout: 300 * time.Millisecond}).Send(t.Context(), message()); res.Outcome != Deferred {
		t.Errorf("%+v; want deferred: nothing was sent", res)
	}
}

func TestARelayThatCantBeReachedIsDeferred(t *testing.T) {
	t.Parallel()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	_ = l.Close()
	host, port, _ := net.SplitHostPort(addr)
	p, _ := strconv.Atoi(port)
	s, err := NewSender(Options{Host: host, Port: p, Security: Plaintext})
	if err != nil {
		t.Fatal(err)
	}
	if res := s.Send(t.Context(), message()); res.Outcome != Deferred || res.Step != StepConnect || res.Err == nil {
		t.Errorf("%+v; want deferred at connect", res)
	}
}

func TestLoggingIn(t *testing.T) {
	t.Parallel()
	r := newRelay(t, func(*relay) {})
	if res := r.sender(t, Options{Username: "herald", Password: "secret"}).Send(t.Context(), message()); res.Outcome != Accepted {
		t.Errorf("with the right password: %+v; want accepted", res)
	}
	res := r.sender(t, Options{Username: "herald", Password: "wrong"}).Send(t.Context(), message())
	if res.Outcome != Refused || res.Step != StepLogin || res.Code != 535 || res.Status != (Status{5, 7, 8}) {
		t.Errorf("with the wrong password: %+v; want refused at login with 535 5.7.8", res)
	}
	if len(r.received()) != 1 {
		t.Errorf("the relay received %d messages, want 1", len(r.received()))
	}
}

func TestAMessageThatCantBeSentIsInvalid(t *testing.T) {
	t.Parallel()
	r := newRelay(t, func(*relay) {})
	s := r.sender(t, Options{})
	for name, change := range map[string]func(*Message){
		"no ID":                   func(m *Message) { m.ID = "" },
		"an ID that isn't atoms":  func(m *Message) { m.ID = "a b" },
		"a bad recipient":         func(m *Message) { m.To = "not an address" },
		"two recipients":          func(m *Message) { m.To = "a@example.org, b@example.org" },
		"a bad sender":            func(m *Message) { m.From = "nobody" },
		"no body":                 func(m *Message) { m.Text, m.HTML = "", "" },
		"a line break in subject": func(m *Message) { m.Subject = "a\r\nBcc: x@example.org" },
		"a header value break":    func(m *Message) { m.Header = map[string]string{"X-A": "1\r\nBcc: x@example.org"} },
		"a header that adds a To": func(m *Message) { m.Header = map[string]string{"Bcc": "x@example.org"} },
		"a bad header name":       func(m *Message) { m.Header = map[string]string{"X A": "1"} },
		"an http unsubscribe":     func(m *Message) { m.Unsubscribe = "http://example.com/u" },
	} {
		m := message()
		change(&m)
		if res := s.Send(t.Context(), m); res.Outcome != Invalid || !errors.Is(res.Err, ErrMessage) {
			t.Errorf("%s: %+v; want invalid", name, res)
		}
	}
	if len(r.received()) != 0 {
		t.Errorf("the relay received %d messages, want none", len(r.received()))
	}
}

func TestARelayThatRefusesAtItsGreetingIsRefusedAtConnect(t *testing.T) {
	t.Parallel()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	go func() {
		c, err := l.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		_, _ = io.WriteString(c, "554 5.7.1 no service for you\r\n")
		_, _ = io.Copy(io.Discard, c)
	}()
	r := &relay{addr: l.Addr().String()}
	res := r.sender(t, Options{}).Send(t.Context(), message())
	if res.Outcome != Refused || res.Step != StepConnect || res.Code != 554 || !res.Step.Relay() {
		t.Errorf("%+v; want refused at connect, a relay fault", res)
	}
}

func TestStepsBeforeTheEnvelopeAreTheRelays(t *testing.T) {
	t.Parallel()
	for step, relay := range map[Step]bool{
		StepNone: false, StepConnect: true, StepTLS: true, StepLogin: true, StepEnvelope: false, StepMessage: false,
	} {
		if step.Relay() != relay {
			t.Errorf("%v.Relay() = %v, want %v", step, step.Relay(), relay)
		}
	}
}

func TestAPasswordIsNeverSentInTheClearToAnotherHost(t *testing.T) {
	t.Parallel()
	l, err := net.Listen("tcp", "127.0.0.2:0")
	if err != nil {
		t.Skipf("no second loopback address here: %v", err)
	}
	r := &relay{release: make(chan struct{}), addr: l.Addr().String()}
	s := smtp.NewServer(smtp.BackendFunc(func(c *smtp.Conn) (smtp.Session, error) {
		return &session{r: r, c: c}, nil
	}))
	s.AllowInsecureAuth = true
	go func() { _ = s.Serve(l) }()
	t.Cleanup(func() {
		close(r.release)
		_ = s.Close()
	})
	res := r.sender(t, Options{Username: "herald", Password: "secret"}).Send(t.Context(), message())
	if res.Outcome != Refused || res.Step != StepLogin {
		t.Errorf("%+v; want refused at login", res)
	}
	if len(r.logins()) != 0 {
		t.Errorf("the relay was sent %d logins in the clear, want none", len(r.logins()))
	}
}

func TestACancelBeforeTheEnvelopeBlamesNoRelay(t *testing.T) {
	t.Parallel()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	go func() {
		c, err := l.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		_, _ = io.Copy(io.Discard, c) // never greets
	}()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	time.AfterFunc(100*time.Millisecond, cancel)
	r := &relay{addr: l.Addr().String()}
	res := r.sender(t, Options{}).Send(ctx, message())
	if res.Outcome != Cancelled || res.Step != StepNone {
		t.Errorf("%+v; want cancelled, at no step", res)
	}
}

func TestRefusalsOfTheSessionAtTheEnvelopeAreTheRelays(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name  string
		reply error
		want  Outcome
		step  Step
	}{
		{"a 421 closing the session", reply(421, [3]int{4, 3, 2}, "closing"), Deferred, StepConnect},
		{"a 530 asking for a login", reply(530, [3]int{5, 7, 0}, "authentication required"), Refused, StepLogin},
	} {
		r := newRelay(t, func(r *relay) { r.mail = func() error { return tt.reply } })
		res := r.sender(t, Options{}).Send(t.Context(), message())
		if res.Outcome != tt.want || res.Step != tt.step || !res.Step.Relay() {
			t.Errorf("%s: %+v; want %v at %v", tt.name, res, tt.want, tt.step)
		}
	}
}

// go-mail checks the connection and resets it after the 250, before Send returns; only the
// goodbye is Sender's to bound.
func TestARelaySlowToSayGoodbyeDoesntHoldTheSend(t *testing.T) {
	t.Parallel()
	r := rawRelay(t, func(c net.Conn, r *bufio.Reader) {
		for {
			line, err := r.ReadString('\n')
			if err != nil {
				return
			}
			switch {
			case line == ".\r\n":
				_, _ = io.WriteString(c, "250 2.0.0 OK id=1\r\n")
			case strings.HasPrefix(line, "QUIT"):
				_, _ = io.Copy(io.Discard, r)
				return
			case strings.HasPrefix(line, "NOOP"), strings.HasPrefix(line, "RSET"):
				_, _ = io.WriteString(c, "250 OK\r\n")
			}
		}
	})
	res := r.sender(t, Options{Timeout: 30 * time.Second}).Send(t.Context(), message())
	if res.Outcome != Accepted || res.Duration > 15*time.Second {
		t.Errorf("%+v; want accepted within the goodbye's bound", res)
	}
}

func TestASenderSendsConcurrently(t *testing.T) {
	t.Parallel()
	r := newRelay(t, func(*relay) {})
	s := r.sender(t, Options{})
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			if res := s.Send(t.Context(), message()); res.Outcome != Accepted {
				t.Errorf("%+v; want accepted", res)
			}
		})
	}
	wg.Wait()
	if len(r.received()) != 8 {
		t.Errorf("the relay received %d messages, want 8", len(r.received()))
	}
}
