package engine

import (
	"context"
	"errors"
	"time"

	"uuid"

	"github.com/jackc/pgx/v5"

	"github.com/shutthegoatup/herald"
)

// Events is one channel's provider events, applied on a queue of their own, each once.
type Events[E, A any] interface {
	// LockEvent locks run's event, if it isn't applied yet.
	LockEvent(ctx context.Context, tx pgx.Tx, run uuid.UUID) (e E, ok bool, err error)
	// Apply applies the event to what it is of, or says how long it waits to be.
	Apply(ctx context.Context, tx pgx.Tx, e E) (applied A, wait time.Duration, err error)
	// MarkApplied records that the event was applied.
	MarkApplied(ctx context.Context, tx pgx.Tx, e E, applied A) error
}

// InTx runs f in a transaction.
type InTx func(ctx context.Context, f func(pgx.Tx) error) error

// EventSendWait is how long an event of a message whose send is still being recorded waits
// to be applied: the record follows the provider's answer at once, unless it failed.
const EventSendWait = 30 * time.Second

// Record stores an event with insert, which says whether it was new, and if it was queues
// its run with enqueue, together; it says whether it was new.
func Record(ctx context.Context, inTx InTx, insert func(context.Context, pgx.Tx) (bool, error), enqueue func(context.Context, pgx.Tx) error) (bool, error) {
	var stored bool
	err := inTx(ctx, func(tx pgx.Tx) error {
		var err error
		if stored, err = insert(ctx, tx); err != nil || !stored {
			return err
		}
		return enqueue(ctx, tx)
	})
	if err != nil {
		return false, err
	}
	return stored, nil
}

// ApplyEvent applies run's event, if it hasn't been.
func ApplyEvent[E, A any](ctx context.Context, inTx InTx, ev Events[E, A], run uuid.UUID) (herald.Next, error) {
	next := herald.Next{Kind: herald.NextDone}
	err := inTx(ctx, func(tx pgx.Tx) error {
		e, ok, err := ev.LockEvent(ctx, tx, run)
		if err != nil || !ok {
			return err
		}
		applied, wait, err := ev.Apply(ctx, tx, e)
		if err != nil {
			return err
		}
		if wait > 0 {
			next = herald.Next{Kind: herald.NextWait, After: wait}
			return nil
		}
		return ev.MarkApplied(ctx, tx, e, applied)
	})
	if err != nil {
		return herald.Next{}, err
	}
	return next, nil
}

// AbandonEvents gives up on the runs' events that are still queued, each alone.
func AbandonEvents(ctx context.Context, runs []uuid.UUID, queued func(context.Context, []uuid.UUID) ([]uuid.UUID, error), abandon func(context.Context, uuid.UUID) error) error {
	if len(runs) == 0 {
		return nil
	}
	left, err := queued(ctx, runs)
	if err != nil {
		return err
	}
	var errs []error
	for _, r := range left {
		errs = append(errs, abandon(ctx, r))
	}
	return errors.Join(errs...)
}
