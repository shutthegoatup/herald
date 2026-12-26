package email

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/textproto"
	"strconv"
	"strings"
	"time"

	gomail "github.com/wneessen/go-mail"
)

// Outcome is what a relay's answer means for a message.
type Outcome int

const (
	// Accepted is a 250 after the message: the relay has taken responsibility for it
	// (RFC 5321 §6.1). Whether it reaches the mailbox comes later, from the relay.
	Accepted Outcome = iota + 1
	// Deferred is a refusal for now, a 4xx, or a send that ended before the message was
	// written whole: nothing was accepted, so send it again later.
	Deferred
	// Refused is a permanent refusal of the message, a 5xx, such as for the sender's
	// credentials, address or the message's content: sending it again won't help, and it
	// says nothing about the recipient.
	Refused
	// Rejected is a permanent refusal at RCPT TO, a 5xx, as when the relay has suppressed
	// the address. It is often the sender's problem too, such as relaying denied: read
	// Status.Cause before stopping sending to the address.
	Rejected
	// Unknown is a connection lost or timed out after the message may have been written
	// whole and before the relay answered: it may have been accepted, and sending it again
	// risks a duplicate. A message small enough to be buffered is Unknown when the
	// connection is lost while it is being written, as the end may have reached the relay.
	Unknown
	// Cancelled is a send the caller's context ended before the message was sent: nothing
	// was accepted, and nothing is said about the recipient or the relay.
	Cancelled
	// Invalid is a message that can't be sent as it is: its Err is ErrMessage.
	Invalid
)

func (o Outcome) String() string {
	switch o {
	case Accepted:
		return "accepted"
	case Deferred:
		return "deferred"
	case Refused:
		return "refused"
	case Rejected:
		return "rejected"
	case Unknown:
		return "unknown"
	case Cancelled:
		return "cancelled"
	case Invalid:
		return "invalid"
	}
	return "Outcome(" + strconv.Itoa(int(o)) + ")"
}

// Result is what came of one send.
type Result struct {
	Outcome Outcome
	// Code is the relay's reply code, 0 when there was none.
	Code int
	// Status is the reply's enhanced status code, if it had one.
	Status Status
	// Response is the text of the relay's answer to an accepted message, after the code,
	// which often carries its own id for it, such as "2.0.0 OK id=…".
	Response string
	// Duration is how long the send took.
	Duration time.Duration
	// Err says why the message wasn't accepted; nil when it was.
	Err error
}

// Security is how a Sender protects its connection to the relay.
type Security int

const (
	// StartTLS connects in the clear and requires STARTTLS before anything is sent, as on
	// port 587 (RFC 3207).
	StartTLS Security = iota
	// ImplicitTLS connects over TLS from the start, as on port 465 (RFC 8314 §3.3).
	ImplicitTLS
	// Plaintext sends everything in the clear, for a relay on a trusted network or a test.
	Plaintext
)

// Options configure a Sender.
type Options struct {
	Host string
	// Port is 0 for 587, or 465 with ImplicitTLS.
	Port     int
	Security Security
	// Username and Password log in with SASL PLAIN (RFC 4616), over TLS; none when
	// Username is empty.
	Username, Password string
	// HELO is the name the sender gives itself. "" is the host's name.
	HELO string
	// Timeout bounds a whole send, unless the context's deadline is sooner. 0 is a minute.
	Timeout time.Duration
	// TLSConfig overrides the TLS configuration, such as for a test's certificate.
	TLSConfig *tls.Config
}

// Sender sends messages to a relay, a connection each.
type Sender struct {
	opts Options
}

// NewSender returns a Sender for the relay.
func NewSender(opts Options) (*Sender, error) {
	if opts.Host == "" {
		return nil, errors.New("email: Options.Host is required")
	}
	if opts.Port == 0 {
		opts.Port = 587
		if opts.Security == ImplicitTLS {
			opts.Port = 465
		}
	}
	if opts.Timeout <= 0 {
		opts.Timeout = time.Minute
	}
	s := &Sender{opts: opts}
	if _, err := s.client(context.Background()); err != nil {
		return nil, err
	}
	return s, nil
}

// Send sends the message to the relay and says what its answer means.
func (s *Sender) Send(ctx context.Context, m Message) Result {
	start := time.Now()
	r := s.send(ctx, m)
	r.Duration = time.Since(start)
	return r
}

func (s *Sender) send(ctx context.Context, m Message) Result {
	msg, err := m.build()
	if err != nil {
		return Result{Outcome: Invalid, Err: err}
	}
	ctx, cancel := context.WithTimeout(ctx, s.opts.Timeout)
	defer cancel()
	client, err := s.client(ctx)
	if err != nil {
		return notSent(ctx, err)
	}
	conn, err := client.DialToSMTPClientWithContext(ctx)
	if err != nil {
		return notSent(ctx, err)
	}
	defer func() { _ = client.CloseWithSMTPClient(conn) }() // after a 250, a failed QUIT changes nothing
	err = client.SendWithSMTPClient(conn, msg)
	if msg.IsDelivered() {
		return Result{Outcome: Accepted, Code: 250, Response: msg.ServerResponse()}
	}
	var se *gomail.SendError
	if !errors.As(err, &se) {
		return notSent(ctx, err)
	}
	return answered(ctx, se)
}

// answered reads a send that failed after the connection was made.
func answered(ctx context.Context, se *gomail.SendError) Result {
	r := Result{Code: se.ErrorCode(), Err: se, Status: replyStatus(se)}
	switch {
	case r.Code >= 500:
		r.Outcome = Refused
		if se.Reason == gomail.ErrSMTPRcptTo {
			r.Outcome = Rejected
		}
	case r.Code >= 400:
		r.Outcome = Deferred
	case se.Reason == gomail.ErrSMTPDataClose:
		// The message was sent and no reply came: the relay may have taken it.
		r.Outcome = Unknown
	case ctx.Err() != nil && !errors.Is(ctx.Err(), context.DeadlineExceeded):
		r.Outcome = Cancelled
	default:
		// Lost before the end of the message: a relay discards what it didn't receive whole.
		r.Outcome = Deferred
	}
	return r
}

// notSent reads a failure before the message was sent, as in connecting, TLS or logging in.
func notSent(ctx context.Context, err error) Result {
	r := Result{Outcome: Deferred, Err: err}
	var reply *textproto.Error
	if errors.As(err, &reply) {
		r.Code = reply.Code
		r.Status, _ = ParseStatus(reply.Msg)
		if reply.Code >= 500 {
			r.Outcome = Refused
		}
		return r
	}
	if ctx.Err() != nil && !errors.Is(ctx.Err(), context.DeadlineExceeded) {
		r.Outcome = Cancelled
	}
	return r
}

// replyStatus is the enhanced status code at the start of the reply's text. go-mail finds one
// anywhere in the reply, such as in an address, and keeps the reply only in its error's text,
// where it writes the code and then the reply quoted; so the status is kept only when it
// follows the code there.
func replyStatus(se *gomail.SendError) Status {
	st, ok := ParseStatus(se.EnhancedStatusCode())
	if !ok {
		return Status{}
	}
	code := strconv.Itoa(se.ErrorCode())
	if !strings.Contains(se.Error(), code+` "`+st.String()+" ") && !strings.Contains(se.Error(), code+" "+st.String()+" ") {
		return Status{}
	}
	return st
}

// client configures go-mail for one send. ctx bounds the send through dial, so go-mail's
// own timeout only guards a step that ctx outlives.
func (s *Sender) client(ctx context.Context) (*gomail.Client, error) {
	opts := []gomail.Option{
		gomail.WithPort(s.opts.Port),
		gomail.WithTimeout(s.opts.Timeout),
		gomail.WithDialContextFunc(func(dialCtx context.Context, network, address string) (net.Conn, error) {
			return s.dial(dialCtx, ctx, network, address)
		}),
	}
	switch s.opts.Security {
	case StartTLS:
		opts = append(opts, gomail.WithTLSPolicy(gomail.TLSMandatory))
	case ImplicitTLS:
		opts = append(opts, gomail.WithSSL())
	case Plaintext:
		opts = append(opts, gomail.WithTLSPolicy(gomail.NoTLS))
	}
	if s.opts.TLSConfig != nil {
		opts = append(opts, gomail.WithTLSConfig(s.opts.TLSConfig))
	}
	if s.opts.HELO != "" {
		opts = append(opts, gomail.WithHELO(s.opts.HELO))
	}
	if s.opts.Username != "" {
		// PLAIN, which every relay offers over TLS. go-mail's discovery would refuse it over
		// a connection this package dialled, not knowing it is encrypted; PLAIN itself still
		// refuses to send the password in the clear but to the local host.
		opts = append(opts, gomail.WithSMTPAuth(gomail.SMTPAuthPlain),
			gomail.WithUsername(s.opts.Username), gomail.WithPassword(s.opts.Password))
	}
	c, err := gomail.NewClient(s.opts.Host, opts...)
	if err != nil {
		return nil, fmt.Errorf("email: configuring the relay: %w", err)
	}
	return c, nil
}

// dial connects to the relay within dialCtx, and closes the connection when the send's ctx
// ends, so a cancelled or timed-out send stops at once whatever step it is on. go-mail ends
// dialCtx as soon as it has dialled, so it can't be the one that closes the connection.
func (s *Sender) dial(dialCtx, ctx context.Context, network, address string) (net.Conn, error) {
	var conn net.Conn
	var err error
	d := &net.Dialer{}
	if s.opts.Security == ImplicitTLS {
		conn, err = (&tls.Dialer{NetDialer: d, Config: s.tlsConfig()}).DialContext(dialCtx, network, address)
	} else {
		conn, err = d.DialContext(dialCtx, network, address)
	}
	if err != nil {
		return nil, err
	}
	context.AfterFunc(ctx, func() { _ = conn.Close() })
	return conn, nil
}

func (s *Sender) tlsConfig() *tls.Config {
	if s.opts.TLSConfig != nil {
		return s.opts.TLSConfig
	}
	return &tls.Config{ServerName: s.opts.Host, MinVersion: tls.VersionTLS12}
}
