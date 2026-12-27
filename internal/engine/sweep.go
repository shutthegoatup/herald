package engine

import (
	"context"
	"errors"
	"time"

	"uuid"
)

const (
	// LookupLease is how long a sweep holds the message it is asking about: past three
	// requests of a provider client's usual timeout.
	LookupLease = 5 * time.Minute
	// LookupRetry is when a lookup that failed is first tried again, uncounted; each
	// failure in a row doubles it.
	LookupRetry = 5 * time.Minute
	// MaxLookupFailures is how many lookups in a row may fail before the last counts, as
	// a provider that won't answer of a message is as one that has nothing.
	MaxLookupFailures = 5
)

// Claim is a message claimed to be looked up. The claim is its Lookups and LeasedUntil:
// whatever ends it checks both are unchanged.
type Claim[C any] struct {
	ID          uuid.UUID
	Lookups     int32
	Failures    int32
	LeasedUntil time.Time
	Now         time.Time
	// Unknown says the message's send was taken for lost.
	Unknown bool
	Of      C
}

// End is how a lookup ends: whether it counts, the failures in a row, and when the message
// is next looked up, nil for never.
type End struct {
	Counted  bool
	Failures int32
	LookupAt *time.Time
}

// Lookups is one channel's lookups of its provider, for the messages whose callbacks may
// have been lost.
type Lookups[C, E any] interface {
	// Claim claims the message whose lookup is longest due; ok is false when none is.
	Claim(ctx context.Context) (c Claim[C], ok bool, err error)
	// Look asks the provider whether it has the message, under what id, and its events
	// of it.
	Look(ctx context.Context, c Claim[C]) (found Found, events []E, err error)
	// LookFailed is told of a lookup that failed while ctx hadn't ended.
	LookFailed(ctx context.Context, c Claim[C], err error)
	// Store records an event the provider holds. invalid is one that can't be stored as it
	// is, which the lookup fails on; err is herald's failure to store it.
	Store(ctx context.Context, c Claim[C], e E) (stored bool, invalid, err error)
	// AcceptUnknown accepts the unknown message the provider has, and says whether it did.
	AcceptUnknown(ctx context.Context, c Claim[C], found Found) (bool, error)
	End(ctx context.Context, c Claim[C], end End) error
}

// Found is whether the provider has a message, and its id for it, if it gave one.
type Found struct {
	Yes        bool
	ProviderID string
}

// ErrProviderBusy is a lookup the provider refused for its rate: the sweep stops, giving
// the message back uncounted, rather than ask of the rest.
var ErrProviderBusy = errors.New("herald: the provider is limiting the lookups' rate")

// Swept is what a sweep did.
type Swept struct {
	LookedUp, Accepted, Events, Failed int
}

// LookupAt is when a message looked up lookups times is next, on the schedule after, or
// nil once it is done.
func LookupAt(after []time.Duration, now time.Time, lookups int) *time.Time {
	if lookups >= len(after) {
		return nil
	}
	t := now.Add(after[lookups])
	return &t
}

// Sweep looks up to limit messages up, each claimed alone, until none is due or ctx ends.
// It returns the errors storing what was found, having gone on with the rest.
func Sweep[C, E any](ctx context.Context, l Lookups[C, E], after []time.Duration, limit int) (Swept, error) {
	var (
		swept Swept
		errs  []error
	)
	for range limit {
		if ctx.Err() != nil {
			break
		}
		c, ok, err := l.Claim(ctx)
		if err != nil {
			errs = append(errs, err)
			break
		}
		if !ok {
			break
		}
		swept.LookedUp++
		if err := sweepOne(ctx, l, after, c, &swept); err != nil {
			errs = append(errs, err)
			if errors.Is(err, ErrProviderBusy) {
				break
			}
		}
	}
	return swept, errors.Join(errs...)
}

func sweepOne[C, E any](ctx context.Context, l Lookups[C, E], after []time.Duration, c Claim[C], swept *Swept) error {
	// failed ends a lookup the provider failed, or ctx ended: it is tried again sooner,
	// uncounted, unless it has failed too often in a row.
	failed := func() error {
		swept.Failed++
		var end End
		if c.Failures+1 >= MaxLookupFailures {
			end.Counted, end.LookupAt = true, LookupAt(after, c.Now, int(c.Lookups)+1)
		} else {
			t := c.Now.Add(LookupRetry << c.Failures)
			end.Failures, end.LookupAt = c.Failures+1, &t
		}
		return l.End(context.WithoutCancel(ctx), c, end)
	}
	// giveBack ends a lookup whose answer couldn't be stored: it is tried again shortly,
	// as it was.
	giveBack := func(cause error) error {
		t := c.Now.Add(LookupRetry)
		return errors.Join(cause, l.End(context.WithoutCancel(ctx), c, End{Failures: c.Failures, LookupAt: &t}))
	}
	found, events, err := l.Look(ctx, c)
	if errors.Is(err, ErrProviderBusy) && ctx.Err() == nil {
		swept.Failed++
		return giveBack(err)
	}
	if err != nil {
		if ctx.Err() == nil {
			l.LookFailed(ctx, c, err)
		}
		return failed()
	}
	for _, e := range events {
		stored, invalid, err := l.Store(ctx, c, e)
		if invalid != nil {
			return errors.Join(invalid, failed())
		}
		if err != nil {
			return giveBack(err)
		}
		if stored {
			swept.Events++
		}
	}
	if found.Yes && c.Unknown {
		accepted, err := l.AcceptUnknown(ctx, c, found)
		if err != nil {
			return giveBack(err)
		}
		if accepted {
			swept.Accepted++
		}
	}
	if err := l.End(ctx, c, End{Counted: true, LookupAt: LookupAt(after, c.Now, int(c.Lookups)+1)}); err != nil {
		return giveBack(err)
	}
	return nil
}
