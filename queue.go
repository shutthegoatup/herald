package herald

import (
	"context"
	"fmt"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
)

// A Queue runs herald's attempts. [github.com/shutthegoatup/herald/heralddrover] runs them
// on drover and [github.com/shutthegoatup/herald/heraldriver] on River.
//
// A queue gives each delivery it was handed to [Client.Attempt], and again whenever the
// result says. A delivery whose run the queue gives up on, as on a worker that keeps
// dying mid-attempt, goes to [Client.Abandon]: otherwise it would stay queued for ever.
type Queue interface {
	// Enqueue queues a run for each delivery, in tx: herald's transaction on its database,
	// so the deliveries and their runs commit together.
	Enqueue(ctx context.Context, tx pgx.Tx, deliveries []DeliveryID) error
}

// DeliveryID identifies a delivery: one message to one endpoint. Its text form is a UUID.
type DeliveryID uuid.UUID

// ParseDeliveryID parses the text form of a DeliveryID.
func ParseDeliveryID(s string) (DeliveryID, error) {
	id, err := uuid.Parse(s)
	if err != nil {
		return DeliveryID{}, fmt.Errorf("%w: %w", ErrInvalidID, err)
	}
	return DeliveryID(id), nil
}

func (id DeliveryID) String() string { return uuid.UUID(id).String() }

func (id DeliveryID) MarshalText() ([]byte, error) { return uuid.UUID(id).MarshalText() }

func (id *DeliveryID) UnmarshalText(b []byte) error {
	if err := (*uuid.UUID)(id).UnmarshalText(b); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidID, err)
	}
	return nil
}

// Next is what a queue does with a run once [Client.Attempt] returns.
type Next struct {
	Kind NextKind
	// After is how long a Retry or Wait waits before the delivery runs again.
	After time.Duration
	// Err is why: the failed attempt's error, for a Retry, or why the delivery failed for
	// good, for a Done. Nil for a Done that was delivered or needs nothing more.
	Err error
}

// NextKind says what kind of Next it is. The zero NextKind is none, so a queue can refuse
// one left unset.
type NextKind int

const (
	// Done ends the run: the delivery needs nothing more from it.
	Done NextKind = iota + 1
	// Retry runs the delivery again after a failed attempt. A queue that counts failures
	// may count it: herald's schedule bounds retries, at most MaxAttempts in all.
	Retry
	// Wait runs the delivery again without counting anything: no attempt was made, as
	// when a run comes before the delivery is due.
	Wait
)

func (k NextKind) String() string {
	switch k {
	case Done:
		return "done"
	case Retry:
		return "retry"
	case Wait:
		return "wait"
	default:
		return fmt.Sprintf("NextKind(%d)", int(k))
	}
}

// How a queue handles an error from [Client.Attempt]: herald's own, such as its database
// or Sealer being unavailable, not the endpoint's.
const (
	// FaultWait is how long the run waits before it runs again, so an outage costs the
	// delivery none of its retries.
	FaultWait = 30 * time.Second
	// MaxFaults bounds those waits, about an hour of them. After that the queue counts
	// herald's errors as failures, so a fault that never clears ends in Abandon rather
	// than a delivery queued for ever.
	MaxFaults = 120
)
