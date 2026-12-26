package email

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/textproto"
	"os"
	"strconv"
	"strings"
	"time"

	gomail "github.com/wneessen/go-mail"
	"github.com/wneessen/go-mail/smtp"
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
	// Step is where a send that wasn't accepted stopped, and says whose the fault is: a
	// failure to connect, secure the connection or log in is the relay's or the sender's
	// configuration, the same for every message, while one at the envelope or the message
	// is this message's. StepNone for an accepted, cancelled or invalid message. A 421 is
	// the relay's at any step, and a 530 to MAIL FROM, asking for a login, is StepLogin.
	// Other refusals of the envelope may still be the relay's configuration, such as
	// relaying denied: Status.Cause says.
	Step Step
	// Duration is how long the send took.
	Duration time.Duration
	// Err says why the message wasn't accepted; nil when it was.
	Err error
}

// Step is a step of a send.
type Step int

const (
	StepNone Step = iota
	// StepConnect is connecting, the relay's greeting and EHLO, or checking the connection
	// before the message.
	StepConnect
	// StepTLS is securing the connection: STARTTLS or the TLS handshake.
	StepTLS
	// StepLogin is logging in.
	StepLogin
	// StepEnvelope is MAIL FROM and RCPT TO.
	StepEnvelope
	// StepMessage is DATA, the message and its end.
	StepMessage
)

func (s Step) String() string {
	switch s {
	case StepNone:
		return "none"
	case StepConnect:
		return "connect"
	case StepTLS:
		return "tls"
	case StepLogin:
		return "login"
	case StepEnvelope:
		return "envelope"
	case StepMessage:
		return "message"
	}
	return "Step(" + strconv.Itoa(int(s)) + ")"
}

// Relay says the step is before any message is named: a failure there is the same for
// every message until the relay or the sender's configuration changes.
func (s Step) Relay() bool { return s == StepConnect || s == StepTLS || s == StepLogin }

// quitWait bounds saying goodbye to a relay that has accepted the message.
const quitWait = 5 * time.Second

// ErrNoStartTLS is a relay that doesn't offer STARTTLS to a Sender that requires it.
var ErrNoStartTLS = errors.New("email: the relay doesn't offer STARTTLS")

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
	// Username and Password log in with SASL PLAIN (RFC 4616), never in the clear but to
	// the local host; none when Username is empty.
	Username, Password string
	// HELO is the name the sender gives itself. "" is the host's name.
	HELO string
	// Timeout bounds a whole send, unless the context's deadline is sooner. 0 is a minute.
	Timeout time.Duration
	// TLSConfig overrides the TLS configuration, such as for a test's certificate.
	TLSConfig *tls.Config
}

// Sender sends messages to a relay, a connection each. It is safe for concurrent use.
type Sender struct {
	opts Options
	helo string
	// mail writes messages on a connection Sender made: go-mail's own dialling can't say
	// which step of it failed.
	mail *gomail.Client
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
	helo := opts.HELO
	if helo == "" {
		var err error
		if helo, err = os.Hostname(); err != nil {
			return nil, fmt.Errorf("email: naming this host for HELO: %w", err)
		}
	}
	mail, err := gomail.NewClient(opts.Host, gomail.WithTimeout(opts.Timeout))
	if err != nil {
		return nil, fmt.Errorf("email: configuring the relay: %w", err)
	}
	return &Sender{opts: opts, helo: helo, mail: mail}, nil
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
	conn, step, err := s.connect(ctx)
	if err != nil {
		r := notSent(ctx, err)
		if r.Outcome != Cancelled {
			r.Step = step
		}
		return r
	}
	defer func() { _ = conn.Quit() }() // after a 250, a failed QUIT changes nothing
	err = s.mail.SendWithSMTPClient(conn, msg)
	if msg.IsDelivered() {
		_ = conn.UpdateDeadline(quitWait) // a relay slow to say goodbye doesn't hold the send
		return Result{Outcome: Accepted, Code: 250, Response: msg.ServerResponse()}
	}
	var se *gomail.SendError
	if !errors.As(err, &se) {
		r := notSent(ctx, err)
		r.Step = StepConnect
		return r
	}
	return answered(ctx, se)
}

// connect makes the connection a message is sent on, and says which step failed if one did.
// The connection is closed when ctx ends, so a cancelled or timed-out send stops at once
// whatever step it is on.
func (s *Sender) connect(ctx context.Context) (*smtp.Client, Step, error) {
	addr := net.JoinHostPort(s.opts.Host, strconv.Itoa(s.opts.Port))
	nc, err := (&net.Dialer{}).DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, StepConnect, err
	}
	context.AfterFunc(ctx, func() { _ = nc.Close() })
	if s.opts.Security == ImplicitTLS {
		tc := tls.Client(nc, s.tlsConfig())
		if err := tc.HandshakeContext(ctx); err != nil {
			return nil, StepTLS, err
		}
		nc = tc
	}
	c, err := smtp.NewClient(nc, s.opts.Host)
	if err != nil {
		return nil, StepConnect, err
	}
	if err := c.Hello(s.helo); err != nil {
		return nil, StepConnect, err
	}
	if s.opts.Security == StartTLS {
		if ok, _ := c.Extension("STARTTLS"); !ok {
			return nil, StepTLS, ErrNoStartTLS
		}
		if err := c.StartTLS(s.tlsConfig()); err != nil {
			return nil, StepTLS, err
		}
	}
	if s.opts.Username != "" {
		// PLAIN refuses to send the password over a connection that isn't encrypted but to
		// the local host.
		if err := c.Auth(smtp.PlainAuth("", s.opts.Username, s.opts.Password, s.opts.Host, false)); err != nil {
			return nil, StepLogin, err
		}
	}
	return c, StepNone, nil
}

// answered reads a send that failed after the connection was made.
func answered(ctx context.Context, se *gomail.SendError) Result {
	r := Result{Code: se.ErrorCode(), Err: se, Status: replyStatus(se), Step: StepMessage}
	switch {
	case r.Code == 421: // the relay is closing the session (RFC 5321 §3.8), whatever the step
		r.Step = StepConnect
	case se.Reason == gomail.ErrSMTPMailFrom && r.Code == 530: // login required (RFC 4954 §6)
		r.Step = StepLogin
	case se.Reason == gomail.ErrSMTPMailFrom, se.Reason == gomail.ErrSMTPRcptTo:
		r.Step = StepEnvelope
	case se.Reason == gomail.ErrConnCheck:
		r.Step = StepConnect
	}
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
	if r.Outcome == Cancelled {
		r.Step = StepNone
	}
	return r
}

// notSent reads a failure before the message was sent, as in connecting, TLS or logging in.
func notSent(ctx context.Context, err error) Result {
	r := Result{Outcome: Deferred, Err: err}
	if errors.Is(err, ErrNoStartTLS) || errors.Is(err, smtp.ErrUnencrypted) {
		r.Outcome = Refused
	}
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

func (s *Sender) tlsConfig() *tls.Config {
	if s.opts.TLSConfig == nil {
		return &tls.Config{ServerName: s.opts.Host, MinVersion: tls.VersionTLS12}
	}
	if s.opts.TLSConfig.ServerName != "" {
		return s.opts.TLSConfig
	}
	c := s.opts.TLSConfig.Clone()
	c.ServerName = s.opts.Host
	return c
}
