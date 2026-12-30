package herald

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
)

// A Queue runs herald's attempts: a publisher.Client's deliveries, an email.Mailer's or an
// sms.Texter's sends, or either's events.
// [github.com/shutthegoatup/herald/heralddrover] runs them on drover and
// [github.com/shutthegoatup/herald/heraldriver] on River.
//
// A queue gives each run it was handed to its Deliverer's Attempt, and again whenever the
// result says. An error is herald's own: the queue runs it again after FaultWait, counting
// nothing, for as long as it lasts. A run the queue gives up on, as on a worker that keeps
// dying mid-attempt, goes to the Deliverer's Abandon: otherwise what it runs would stay
// queued for ever.
type Queue interface {
	// Enqueue queues the runs, in tx: herald's transaction on its database, so the
	// deliveries and their runs commit together.
	Enqueue(ctx context.Context, tx pgx.Tx, runs []Run) error
}

// Run is a run for a queue to start.
type Run struct {
	ID RunID
	// At is when the run is due, by herald's clock, which the queue must share; zero is
	// now. A queue that starts it sooner costs an attempt that waits, counting nothing.
	At time.Time
}

// RunID identifies one run in its queue: of a delivery, an email, a text or an event of either.
// One sent again gets a new run, and a run left over from before acts on nothing. Its text
// form is a UUID.
type RunID uuid.UUID

// ParseRunID parses the text form of a RunID.
func ParseRunID(s string) (RunID, error) {
	id, err := uuid.Parse(s)
	if err != nil {
		return RunID{}, fmt.Errorf("%w: %w", ErrInvalidID, err)
	}
	return RunID(id), nil
}

func (id RunID) String() string { return uuid.UUID(id).String() }

func (id RunID) MarshalText() ([]byte, error) { return uuid.UUID(id).MarshalText() }

func (id *RunID) UnmarshalText(b []byte) error {
	if err := (*uuid.UUID)(id).UnmarshalText(b); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidID, err)
	}
	return nil
}

// RunKind says what a run attempts. A queue holds runs of one kind.
type RunKind string

const (
	RunWebhook    RunKind = "webhook"
	RunEmail      RunKind = "email"
	RunEmailEvent RunKind = "email event"
	RunText       RunKind = "text"
	RunTextEvent  RunKind = "text event"
)

// Deliverer makes and abandons runs' attempts, for a queue's workers: a *publisher.Client,
// what publisher.Via returns, an *email.Mailer, an *sms.Texter, or the EventApplier of either.
type Deliverer interface {
	// RunKind is the kind of run this deliverer attempts.
	RunKind() RunKind
	Attempt(ctx context.Context, run RunID) (Next, error)
	Abandon(ctx context.Context, runs ...RunID) error
}

// Next is what a queue does with a run once its Deliverer's Attempt returns.
type Next struct {
	Kind NextKind
	// After is how long a NextRetry or NextWait waits before the run runs again.
	After time.Duration
	// Err is why: the failed attempt's error, for a NextRetry, or why it failed for good,
	// for a NextDone. Nil for a NextDone that was delivered or needs nothing more.
	Err error
}

// NextKind says what kind of Next it is. The zero NextKind is none, so a queue can refuse
// one left unset.
type NextKind int

const (
	// NextDone ends the run: the delivery needs nothing more from it.
	NextDone NextKind = iota + 1
	// NextRetry runs the delivery again after a failed attempt. A queue that counts
	// failures may count it: herald's schedule bounds retries, at most MaxAttempts in all.
	NextRetry
	// NextWait runs the delivery again without counting anything: no attempt was recorded,
	// as when a run comes before the delivery is due, or before an attempt never recorded
	// is to be sent again.
	NextWait
)

func (k NextKind) String() string {
	switch k {
	case NextDone:
		return "done"
	case NextRetry:
		return "retry"
	case NextWait:
		return "wait"
	default:
		return fmt.Sprintf("NextKind(%d)", int(k))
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

// FaultWait is how long a queue waits to run a run again after an error from its
// Deliverer's Attempt: herald's own, such as its database or Sealer being unavailable, not
// the receiver's. It counts nothing, so an outage costs none of the retries; herald
// abandons a delivery its faults hold up for publisher.Config.FaultLimit.
const FaultWait = 30 * time.Second
