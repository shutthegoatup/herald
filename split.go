package herald

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/shutthegoatup/herald/webhooks"
)

// An attempt has three halves: Prepare reads the delivery and signs it, the POST goes to
// the endpoint, and Record records what came back. Prepare and Record need the database and,
// for signing, the endpoint's secrets; the POST needs neither. A worker that has no database
// makes attempts through [Via], with a [Remote] that reaches Prepare, Record and Abandon in
// a process that has one. Every type that crosses between them has a JSON form.

// RequestLifetime is how long a prepared Request may wait to be posted. Its signature
// carries the time it was signed, which receivers check against theirs: the spec suggests
// they refuse one five minutes old.
const RequestLifetime = time.Minute

// PreparedKind says what Prepare found.
type PreparedKind int

const (
	// PreparedPost is an attempt to make: post Prepared.Request, then Record its result.
	PreparedPost PreparedKind = iota + 1
	// PreparedSettled is a run with nothing to post. Prepared.Next says what it does next.
	PreparedSettled
)

func (k PreparedKind) String() string {
	switch k {
	case PreparedPost:
		return "post"
	case PreparedSettled:
		return "settled"
	}
	return fmt.Sprintf("PreparedKind(%d)", int(k))
}

func (k PreparedKind) MarshalText() ([]byte, error) {
	if k != PreparedPost && k != PreparedSettled {
		return nil, fmt.Errorf("herald: no text for %v", k)
	}
	return []byte(k.String()), nil
}

func (k *PreparedKind) UnmarshalText(text []byte) error {
	switch string(text) {
	case "post":
		*k = PreparedPost
	case "settled":
		*k = PreparedSettled
	default:
		return fmt.Errorf("herald: unknown prepared kind %q", text)
	}
	return nil
}

// Prepared is what Prepare found for a run.
type Prepared struct {
	Kind PreparedKind `json:"kind"`
	// Request is the attempt to post, for Post.
	Request Request `json:"request,omitzero"`
	// Next is what the run does next, for Settled.
	Next Next `json:"next,omitzero"`
}

// UnmarshalJSON reads a Prepared, refusing one whose kind lacks what it needs.
func (p *Prepared) UnmarshalJSON(b []byte) error {
	type plain Prepared
	var w plain
	if err := json.Unmarshal(b, &w); err != nil {
		return err
	}
	switch {
	case w.Kind == PreparedPost && w.Request.Ticket.run == (RunID{}):
		return errors.New("herald: a prepared post with no request")
	case w.Kind == PreparedSettled && w.Next.Kind == 0:
		return errors.New("herald: a settled run with no next")
	case w.Kind == 0:
		return errors.New("herald: a prepared run of no kind")
	}
	*p = Prepared(w)
	return nil
}

// Request is a signed attempt at a delivery, ready to post.
type Request struct {
	URL    string
	Header http.Header
	Body   []byte
	// Ticket goes back to Record with the result.
	Ticket Ticket
	// expires is when the signature grows too old to post, on this host's clock: see
	// RequestLifetime. JSON carries the time left, so two hosts' clocks never meet.
	expires time.Time
}

// Expires is when the request grows too old to post.
func (r Request) Expires() time.Time { return r.expires }

// requestJSON is Request's JSON form. The time left is in nanoseconds.
type requestJSON struct {
	URL      string      `json:"url"`
	Header   http.Header `json:"header"`
	Body     []byte      `json:"body"`
	Ticket   Ticket      `json:"ticket"`
	Lifetime int64       `json:"lifetime_ns"`
}

func (r Request) MarshalJSON() ([]byte, error) {
	return json.Marshal(requestJSON{
		URL: r.URL, Header: r.Header, Body: r.Body, Ticket: r.Ticket,
		Lifetime: max(time.Until(r.expires), 0).Nanoseconds(),
	})
}

// UnmarshalJSON reads a Request, which expires the time it had left from now.
func (r *Request) UnmarshalJSON(b []byte) error {
	var w requestJSON
	if err := json.Unmarshal(b, &w); err != nil {
		return err
	}
	if w.Ticket.run == (RunID{}) {
		return ErrInvalidTicket
	}
	*r = Request{URL: w.URL, Header: w.Header, Body: w.Body, Ticket: w.Ticket, expires: time.Now().Add(time.Duration(w.Lifetime))}
	return nil
}

// ErrExpired is the error of a Request posted after it expired. It is never posted.
var ErrExpired = errors.New("herald: the request expired before it was posted")

// Post posts the request with s, unless it has expired, when its Result is Cancelled.
func (r Request) Post(ctx context.Context, s *webhooks.Sender) webhooks.Result {
	if !time.Now().Before(r.expires) {
		return webhooks.Result{Outcome: webhooks.Cancelled, Err: ErrExpired}
	}
	return s.Post(ctx, r.URL, r.Header, r.Body)
}

// ErrInvalidTicket is the error of a Ticket that Prepare didn't make.
var ErrInvalidTicket = errors.New("herald: the ticket is not one Prepare made")

// Ticket says which attempt a result is of: the run, the attempts it saw, and the endpoint
// and time as it saw them, authenticated with a key in herald's schema so that Record
// trusts only tickets Prepare made. Its text form is opaque.
type Ticket struct {
	run          RunID
	seen         int32
	endpointSeen int64
	started      time.Time
	mac          []byte
}

// fields is the ticket's text without its MAC, which the MAC is of.
func (t Ticket) fields() string {
	return fmt.Sprintf("%s.%d.%d.%d", t.run, t.seen, t.endpointSeen, t.started.UnixMicro())
}

func (t Ticket) MarshalText() ([]byte, error) {
	if t.run == (RunID{}) || len(t.mac) == 0 {
		return nil, ErrInvalidTicket
	}
	return []byte(t.fields() + "." + base64.RawURLEncoding.EncodeToString(t.mac)), nil
}

func (t *Ticket) UnmarshalText(text []byte) error {
	parts := strings.Split(string(text), ".")
	if len(parts) != 5 {
		return ErrInvalidTicket
	}
	run, err := ParseRunID(parts[0])
	if err != nil {
		return ErrInvalidTicket
	}
	seen, err1 := strconv.ParseInt(parts[1], 10, 32)
	endpointSeen, err2 := strconv.ParseInt(parts[2], 10, 64)
	started, err3 := strconv.ParseInt(parts[3], 10, 64)
	mac, err4 := base64.RawURLEncoding.DecodeString(parts[4])
	if errors.Join(err1, err2, err3, err4) != nil || len(mac) != sha256.Size {
		return ErrInvalidTicket
	}
	got := Ticket{run: run, seen: int32(seen), endpointSeen: endpointSeen, started: time.UnixMicro(started).UTC(), mac: mac}
	if got.fields() != strings.Join(parts[:4], ".") {
		return ErrInvalidTicket // not as MarshalText writes it
	}
	*t = got
	return nil
}

// Remote reaches a Client's halves of an attempt, and Abandon, from a worker in another
// process. A *Client is one, in its own process. A Remote should give the Client the
// worker's deadline, not end the call as cancelled when it passes: herald counts a fault
// at the run's deadline towards Config.FaultLimit, and a cancelled run as stopped.
type Remote interface {
	Prepare(ctx context.Context, run RunID) (Prepared, error)
	Record(ctx context.Context, t Ticket, res webhooks.Result) (Next, error)
	Abandon(ctx context.Context, runs ...RunID) error
}

// Deliverer makes and abandons runs' attempts, for a queue's workers: a *Client, what Via
// returns, a *Mailer, or its *EventApplier.
type Deliverer interface {
	Attempt(ctx context.Context, run RunID) (Next, error)
	Abandon(ctx context.Context, runs ...RunID) error
}

// Via makes attempts with r's Prepare and Record either side of a POST that s makes here,
// as Client.Attempt does in one process. Prepare refuses a URL the Client's Sender
// wouldn't post to, but only s sees the address it resolves to: give s the Options the
// Client's Sender has.
func Via(r Remote, s *webhooks.Sender) Deliverer { return via{r, s} }

type via struct {
	Remote
	sender *webhooks.Sender
}

func (v via) Attempt(ctx context.Context, run RunID) (Next, error) {
	p, err := v.Prepare(ctx, run)
	if err != nil {
		return Next{}, err
	}
	switch p.Kind {
	case PreparedSettled:
		return p.Next, nil
	case PreparedPost:
	default:
		return Next{}, fmt.Errorf("herald: Prepare returned %v", p.Kind)
	}
	res := p.Request.Post(ctx, v.sender)
	if res.Outcome == webhooks.Cancelled {
		return Next{}, res.Err // not made: the run is made again
	}
	return recordRetrying(ctx, func(ctx context.Context) (Next, error) {
		return v.Record(ctx, p.Request.Ticket, res)
	})
}

// recordRetrying records an attempt that was made, trying a few times and outliving the
// run's context, since an attempt not recorded is made again. Recording again is harmless:
// a ticket records once. A refused ticket isn't tried again.
func recordRetrying(ctx context.Context, record func(context.Context) (Next, error)) (Next, error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), recordTimeout)
	defer cancel()
	for try := 1; ; try++ {
		v, err := record(ctx)
		if err == nil || errors.Is(err, ErrInvalidTicket) || try == recordTries {
			return v, err
		}
		select {
		case <-ctx.Done():
			return Next{}, err
		case <-time.After(time.Duration(try) * time.Second):
		}
	}
}

func (k NextKind) MarshalText() ([]byte, error) {
	if k != NextDone && k != NextRetry && k != NextWait {
		return nil, fmt.Errorf("herald: no text for %v", k)
	}
	return []byte(k.String()), nil
}

func (k *NextKind) UnmarshalText(text []byte) error {
	switch string(text) {
	case "done":
		*k = NextDone
	case "retry":
		*k = NextRetry
	case "wait":
		*k = NextWait
	default:
		return fmt.Errorf("herald: unknown next kind %q", text)
	}
	return nil
}

// nextJSON is Next's JSON form: After in nanoseconds, and an error as its text.
type nextJSON struct {
	Kind  NextKind `json:"kind"`
	After int64    `json:"after_ns,omitzero"`
	Error string   `json:"error,omitzero"`
}

func (n Next) MarshalJSON() ([]byte, error) {
	w := nextJSON{Kind: n.Kind, After: n.After.Nanoseconds()}
	if n.Err != nil {
		w.Error = n.Err.Error()
	}
	return json.Marshal(w)
}

func (n *Next) UnmarshalJSON(b []byte) error {
	var w nextJSON
	if err := json.Unmarshal(b, &w); err != nil {
		return err
	}
	if w.Kind == 0 {
		return errors.New("herald: a next of no kind")
	}
	*n = Next{Kind: w.Kind, After: time.Duration(w.After)}
	if w.Error != "" {
		n.Err = errors.New(w.Error)
	}
	return nil
}
