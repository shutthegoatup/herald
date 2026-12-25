package webhooks

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"code.dny.dev/ssrf"
)

// Outcome is what an attempt's answer means for its message, by the spec's status table.
type Outcome int

const (
	// Delivered is a 2xx answer.
	Delivered Outcome = iota + 1
	// Failed is any other answer, or none: try again on the schedule. A 3xx is a failure,
	// since the spec asks for the endpoint's URL to be updated rather than redirects followed.
	Failed
	// Throttled is 429, 502 or 504: the endpoint is overloaded. Try again on the schedule,
	// and send it less at once.
	Throttled
	// Gone is 410: the endpoint wants no more webhooks. Disable it.
	Gone
	// Refused is an attempt never made, because the URL, the address it resolves to, the
	// secrets or the headers aren't allowed. Trying again won't help.
	Refused
	// Cancelled is an attempt the caller's context ended before an answer came. It says
	// nothing about the endpoint, so don't count it against it.
	Cancelled
)

func (o Outcome) String() string {
	switch o {
	case Delivered:
		return "delivered"
	case Failed:
		return "failed"
	case Throttled:
		return "throttled"
	case Gone:
		return "gone"
	case Refused:
		return "refused"
	case Cancelled:
		return "cancelled"
	}
	return "Outcome(" + strconv.Itoa(int(o)) + ")"
}

var (
	// ErrURL is a URL that isn't absolute, has no host name, carries a user or password,
	// or isn't https when only https is allowed.
	ErrURL = errors.New("webhooks: the URL must be absolute, use https and carry no credentials")
	// ErrPrivateAddress is a host that is, or resolves to, an address that isn't public.
	ErrPrivateAddress = errors.New("webhooks: the host is not a public address")
	// ErrTimeout is an endpoint that didn't answer within the sender's timeouts.
	ErrTimeout = errors.New("webhooks: the endpoint didn't answer in time")
	// ErrHeader is a header that can't be sent: a name that isn't a token, or a value
	// holding a control character.
	ErrHeader = errors.New("webhooks: a header name or value can't be sent")
)

// StatusError is an answer outside 2xx.
type StatusError struct{ Status int }

func (e *StatusError) Error() string {
	return fmt.Sprintf("webhooks: the endpoint answered %d %s", e.Status, http.StatusText(e.Status))
}

// Endpoint is where a message is sent, and the secrets it is signed with, the current one
// first.
type Endpoint struct {
	URL     string
	Secrets []string
}

// Message is one webhook. Its ID is the same on every attempt to send it, and consumers use
// it to drop duplicates. Body is sent and signed byte for byte.
type Message struct {
	ID   string
	Body []byte
}

// Result is what came of one attempt.
type Result struct {
	Outcome Outcome
	// Status is the answer's HTTP status, 0 when there was none.
	Status int
	// RetryAfter is how long the endpoint asked to be left, from its Retry-After header.
	RetryAfter time.Duration
	// Duration is how long the attempt took.
	Duration time.Duration
	// Err says why the message wasn't delivered; nil when it was.
	Err error
	// Body is the start of the answer's body, as much as Options.KeepBody keeps.
	Body []byte
}

// Options configure a Sender. The zero value is the spec's advice.
type Options struct {
	// AllowPrivate lets the sender reach loopback and private addresses, for development.
	AllowPrivate bool
	// AllowHTTP lets the sender use http as well as https.
	AllowHTTP bool
	// Timeout bounds a whole attempt. 0 is 15 seconds, the low end of the spec's advice.
	Timeout time.Duration
	// DialTimeout bounds connecting and the TLS handshake. 0 is 10 seconds.
	DialTimeout time.Duration
	// UserAgent is sent as the User-Agent header. "" sends none.
	UserAgent string
	// KeepBody is how many bytes of an answer's body Result.Body keeps, at most
	// MaxKeepBody. 0 keeps none.
	KeepBody int
}

const (
	defaultTimeout     = 15 * time.Second
	defaultDialTimeout = 10 * time.Second
	// A sender reaches many hosts, so idle connections are bounded and let go.
	maxIdleConns    = 100
	idleConnTimeout = 90 * time.Second
	// maxDrain is how much of an answer's body is read, so its connection can be reused.
	maxDrain = MaxKeepBody
)

// MaxKeepBody is the most of an answer's body a Result keeps.
const MaxKeepBody = 64 << 10

// Sender posts webhooks. It is safe for concurrent use.
type Sender struct {
	opts   Options
	client *http.Client
}

// NewSender returns a Sender that reaches only public addresses, checked as each
// connection is made, so a name that resolves elsewhere the second time gets no further.
// It follows no redirect and uses no proxy.
func NewSender(o Options) *Sender {
	if o.Timeout == 0 {
		o.Timeout = defaultTimeout
	}
	if o.DialTimeout == 0 {
		o.DialTimeout = defaultDialTimeout
	}
	transport := &http.Transport{
		Proxy:               nil,
		DialContext:         dialer(o),
		TLSHandshakeTimeout: o.DialTimeout,
		DisableCompression:  true,
		MaxIdleConns:        maxIdleConns,
		IdleConnTimeout:     idleConnTimeout,
	}
	return &Sender{opts: o, client: &http.Client{
		Transport:     transport,
		Timeout:       o.Timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
}

// CloseIdleConnections closes the connections the sender keeps for reuse.
func (s *Sender) CloseIdleConnections() { s.client.CloseIdleConnections() }

var guard = ssrf.New(ssrf.WithAnyPort())

func dialer(o Options) func(ctx context.Context, network, address string) (net.Conn, error) {
	if o.AllowPrivate {
		return (&net.Dialer{Timeout: o.DialTimeout}).DialContext
	}
	return guardedDialer(o.DialTimeout, nil, guard.Safe)
}

// guardedDialer dials only the addresses safe allows. A name whose every address it
// refuses is ErrPrivateAddress, which fails a delivery for good; one with an address it
// allowed but couldn't reach is the reachable address's failure, and is retried.
func guardedDialer(timeout time.Duration, resolver *net.Resolver, safe func(network, address string, conn syscall.RawConn) error) func(ctx context.Context, network, address string) (net.Conn, error) {
	return func(ctx context.Context, network, address string) (net.Conn, error) {
		// The dialer tries each address a name resolves to and reports only the last
		// failure, so what the guard decides is noted as it happens.
		var refused, allowed atomic.Bool
		d := net.Dialer{Timeout: timeout, Resolver: resolver, Control: func(network, address string, conn syscall.RawConn) error {
			err := safe(network, address, conn)
			if err != nil {
				refused.Store(true)
			} else {
				allowed.Store(true)
			}
			return err
		}}
		conn, err := d.DialContext(ctx, network, address)
		if err != nil && refused.Load() && !allowed.Load() {
			return nil, fmt.Errorf("%w: %s", ErrPrivateAddress, address)
		}
		return conn, err
	}
}

// Send signs the message for the endpoint at this moment and posts it.
func (s *Sender) Send(ctx context.Context, e Endpoint, m Message) Result {
	h, err := Sign(m.ID, time.Now(), m.Body, e.Secrets)
	if err != nil {
		return Result{Outcome: Refused, Err: err}
	}
	return s.Post(ctx, e.URL, h, m.Body)
}

// Post posts a body already signed, with its headers, for a caller that signs in one
// process and sends from another.
func (s *Sender) Post(ctx context.Context, rawURL string, h http.Header, body []byte) Result {
	target, err := s.ParseURL(rawURL)
	if err != nil {
		return Result{Outcome: Refused, Err: err}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target.String(), bytes.NewReader(body))
	if err != nil {
		return Result{Outcome: Refused, Err: ErrURL}
	}
	if !validHeader(h) {
		return Result{Outcome: Refused, Err: ErrHeader}
	}
	req.Header = h.Clone()
	if req.Header == nil {
		req.Header = http.Header{}
	}
	if req.Header.Get("Content-Type") == "" {
		req.Header.Set("Content-Type", "application/json")
	}
	if s.opts.UserAgent != "" {
		req.Header.Set("User-Agent", s.opts.UserAgent)
	} else if _, set := req.Header["User-Agent"]; !set {
		// An empty User-Agent stops net/http sending its own, which some firewalls refuse.
		req.Header["User-Agent"] = []string{""}
	}

	started := time.Now()
	res, err := s.client.Do(req)
	if err != nil {
		elapsed := time.Since(started)
		if ctx.Err() != nil {
			return Result{Outcome: Cancelled, Duration: elapsed, Err: fmt.Errorf("webhooks: %w", ctx.Err())}
		}
		return Result{Outcome: failedOrRefused(err), Duration: elapsed, Err: transportError(err)}
	}
	// The status is the answer; a body cut short changes nothing about it.
	var kept bytes.Buffer
	_, _ = io.CopyN(&kept, res.Body, int64(min(s.opts.KeepBody, maxDrain)))
	_, _ = io.CopyN(io.Discard, res.Body, int64(maxDrain-kept.Len()))
	res.Body.Close()
	result := Result{Status: res.StatusCode, Duration: time.Since(started), Outcome: outcomeOf(res.StatusCode)}
	if kept.Len() > 0 {
		result.Body = kept.Bytes()
	}
	if result.Outcome == Delivered {
		return result
	}
	result.Err = &StatusError{res.StatusCode}
	result.RetryAfter = retryAfter(res.Header.Get("Retry-After"), time.Now())
	return result
}

// ParseURL parses rawURL and reports ErrURL unless the sender would post to it: absolute,
// with a host name, no user or password, and https unless Options.AllowHTTP. It doesn't
// resolve the host; whether its address is public is checked when each connection is made.
func (s *Sender) ParseURL(rawURL string) (*url.URL, error) {
	target, err := url.Parse(rawURL)
	if err != nil || target.Hostname() == "" || target.User != nil || !s.allowedScheme(target.Scheme) {
		return nil, ErrURL
	}
	return target, nil
}

func (s *Sender) allowedScheme(scheme string) bool {
	return scheme == "https" || (s.opts.AllowHTTP && scheme == "http")
}

func outcomeOf(status int) Outcome {
	switch {
	case status >= 200 && status < 300:
		return Delivered
	case status == http.StatusGone:
		return Gone
	case status == http.StatusTooManyRequests, status == http.StatusBadGateway, status == http.StatusGatewayTimeout:
		return Throttled
	}
	return Failed
}

func failedOrRefused(err error) Outcome {
	if errors.Is(err, ErrPrivateAddress) {
		return Refused
	}
	return Failed
}

// transportError is a failure to get an answer, without net/http's restatement of the URL,
// and marked ErrTimeout when it was a timeout of any kind.
func transportError(err error) error {
	if urlErr, ok := errors.AsType[*url.Error](err); ok {
		err = urlErr.Err
	}
	if timeout, ok := errors.AsType[net.Error](err); ok && timeout.Timeout() {
		return fmt.Errorf("%w: %w", ErrTimeout, err)
	}
	return err
}

// validHeader is whether every name is an RFC 9110 token and no value holds a control
// character other than a tab, which net/http would otherwise refuse after the attempt began.
func validHeader(h http.Header) bool {
	for name, values := range h {
		if name == "" || strings.ContainsFunc(name, func(r rune) bool { return !isTokenChar(r) }) {
			return false
		}
		for _, v := range values {
			if strings.ContainsFunc(v, func(r rune) bool { return (r < 0x20 && r != '\t') || r == 0x7f }) {
				return false
			}
		}
	}
	return true
}

func isTokenChar(r rune) bool {
	return r < 0x7f && (r >= '0' && r <= '9' || r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' ||
		strings.ContainsRune("!#$%&'*+-.^_`|~", r))
}

// retryAfter reads a Retry-After header, delay-seconds or an HTTP-date (RFC 9110 §10.2.3),
// as a wait from now. It is 0 when absent, unreadable or already past.
func retryAfter(value string, now time.Time) time.Duration {
	if value == "" {
		return 0
	}
	if isDigits(value) {
		seconds, err := strconv.ParseInt(value, 10, 64)
		if err != nil {
			return maxRetryAfter
		}
		if seconds <= 0 {
			return 0
		}
		return time.Duration(min(seconds, int64(maxRetryAfter/time.Second))) * time.Second
	}
	at, err := http.ParseTime(value)
	if err != nil {
		return 0
	}
	return max(min(at.Sub(now), maxRetryAfter), 0)
}

// isDigits is RFC 9110's delay-seconds, 1*DIGIT: no sign, no space.
func isDigits(s string) bool {
	return s != "" && !strings.ContainsFunc(s, func(r rune) bool { return r < '0' || r > '9' })
}

// maxRetryAfter keeps an absurd Retry-After from overflowing; Retry.Next caps it further.
const maxRetryAfter = 365 * 24 * time.Hour
