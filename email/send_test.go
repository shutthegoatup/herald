package email

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/mail"
	"strconv"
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
		code   int
		status Status
	}{
		{"a 4xx to MAIL FROM is deferred", func(r *relay) {
			r.mail = func() error { return reply(451, [3]int{4, 3, 0}, "try again later") }
		}, Deferred, 451, Status{4, 3, 0}},
		{"a 5xx to MAIL FROM is refused", func(r *relay) {
			r.mail = func() error { return reply(550, [3]int{5, 7, 1}, "sender not verified") }
		}, Refused, 550, Status{5, 7, 1}},
		{"a 5xx to RCPT TO rejects the recipient", func(r *relay) {
			r.rcpt = func() error { return reply(550, [3]int{5, 1, 1}, "no such user") }
		}, Rejected, 550, Status{5, 1, 1}},
		{"a 4xx to RCPT TO is deferred", func(r *relay) {
			r.rcpt = func() error { return reply(452, [3]int{4, 2, 2}, "mailbox full") }
		}, Deferred, 452, Status{4, 2, 2}},
		{"a 5xx after the message is refused", func(r *relay) {
			r.data = func(*smtp.Conn) error { return reply(554, [3]int{5, 7, 1}, "message refused") }
		}, Refused, 554, Status{5, 7, 1}},
		{"a 4xx after the message is deferred", func(r *relay) {
			r.data = func(*smtp.Conn) error { return reply(451, [3]int{4, 3, 0}, "queue full") }
		}, Deferred, 451, Status{4, 3, 0}},
		{"a connection lost after the message is unknown", func(r *relay) {
			r.data = func(c *smtp.Conn) error { _ = c.Conn().Close(); return nil }
		}, Unknown, 0, Status{}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			r := newRelay(t, tt.script)
			res := r.sender(t, Options{}).Send(t.Context(), message())
			if res.Outcome != tt.want || res.Code != tt.code || res.Status != tt.status || res.Err == nil {
				t.Errorf("%+v; want %v, code %d, status %v, with why", res, tt.want, tt.code, tt.status)
			}
		})
	}
}

// A relay discards a message it didn't receive whole (RFC 5321 §4.1.1.4), so nothing was
// accepted.
func TestAConnectionLostMidMessageIsDeferred(t *testing.T) {
	t.Parallel()
	r := lostMidMessage(t)
	if res := r.sender(t, Options{}).Send(t.Context(), message()); res.Outcome != Deferred || res.Err == nil {
		t.Errorf("%+v; want deferred", res)
	}
}

// lostMidMessage is a relay that drops the connection while the message is still coming.
func lostMidMessage(t *testing.T) *relay {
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
		w := func(s string) { _, _ = c.Write([]byte(s + "\r\n")) }
		buf := make([]byte, 4096)
		w("220 relay.test ESMTP")
		for _, answer := range []string{"250 relay.test", "250 OK", "250 OK", "354 go ahead"} {
			if _, err := c.Read(buf); err != nil {
				return
			}
			w(answer)
		}
		_, _ = c.Read(buf) // the start of the message, then drop it
	}()
	return &relay{addr: l.Addr().String()}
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
	if res := s.Send(t.Context(), message()); res.Outcome != Deferred || res.Err == nil {
		t.Errorf("%+v; want deferred", res)
	}
}

func TestLoggingIn(t *testing.T) {
	t.Parallel()
	r := newRelay(t, func(*relay) {})
	if res := r.sender(t, Options{Username: "herald", Password: "secret"}).Send(t.Context(), message()); res.Outcome != Accepted {
		t.Errorf("with the right password: %+v; want accepted", res)
	}
	res := r.sender(t, Options{Username: "herald", Password: "wrong"}).Send(t.Context(), message())
	if res.Outcome != Refused || res.Code != 535 || res.Status != (Status{5, 7, 8}) {
		t.Errorf("with the wrong password: %+v; want refused with 535 5.7.8", res)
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
