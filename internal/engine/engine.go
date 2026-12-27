// Package engine is what every channel's sends to people share: one send of a message at a
// time, at most once, marked before the provider is asked; an answer kept until it is
// recorded; a provider that can't take any message held, counting nothing; and the late
// answer to a send taken for lost. A channel keeps its own rows, queries, hooks and
// results, behind Channel.
package engine

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"

	"uuid"

	"github.com/jackc/pgx/v5"

	"github.com/shutthegoatup/herald"
)

const (
	// DefaultSendLimit and DefaultShutdownGrace are a channel's, unless it is configured.
	DefaultSendLimit     = 2 * time.Minute
	DefaultShutdownGrace = 5 * time.Second
	// SendSlack is how much longer than its SendLimit and ShutdownGrace a send may seem to
	// take, for the time to record it and clocks that differ, before it is taken to be lost.
	SendSlack = 30 * time.Second
	// HoldBase is a provider's first hold, doubling for each since it last accepted a message,
	// to at most MaxHold.
	HoldBase = 30 * time.Second
	MaxHold  = time.Hour
)

// Verdict is what a provider's answer means for the run.
type Verdict int

const (
	// Accepted: the provider took the message.
	Accepted Verdict = iota + 1
	// Cancelled: the send ended with the worker's context before anything was taken.
	Cancelled
	// Invalid: the message can't be sent as it is.
	Invalid
	// Hold: the provider can't take any message for now, whatever this one is.
	Hold
	// Retry: this message wasn't taken, for now.
	Retry
	// Failed: the message was refused for good; the channel says why.
	Failed
	// Unknown: the provider may have taken it.
	Unknown
)

// settles says whether the verdict settles a send already taken for lost: one that would
// send it again can't.
func (v Verdict) settles() bool { return v == Accepted || v == Failed || v == Invalid }

// Why is why a message fails without a provider's refusal, or for one, as Refused.
type Why int

const (
	Expired Why = iota + 1
	Suppressed
	BadMessage
	Exhausted
	// Refused is a Failed verdict: the channel reads the answer for its own reason.
	Refused
)

// Pending is a message locked to be sent, with what the engine decides by.
type Pending[M, O any] struct {
	ID       uuid.UUID
	Attempts int32
	// SendingAt marks a send begun, and Answer its answer, kept when it couldn't be recorded.
	SendingAt     *time.Time
	Answer        []byte
	NotAfter      *time.Time
	Suppressed    bool
	NextAttemptAt time.Time
	HeldUntil     *time.Time
	Now           time.Time
	Message       M
	Of            O
}

// Sent is a message whose send is being recorded.
type Sent[O any] struct {
	ID       uuid.UUID
	Attempts int32
	// Unknown says it was taken for lost meanwhile.
	Unknown bool
	Now     time.Time
	Of      O
}

// Channel is one channel's rows, provider and hooks. Each method that takes a tx runs in
// it, hooks included.
type Channel[M, O, R any] interface {
	// LockToSend locks run's message; ok is false when there is none.
	LockToSend(ctx context.Context, tx pgx.Tx, run uuid.UUID) (p Pending[M, O], ok bool, err error)
	MarkSending(ctx context.Context, tx pgx.Tx, id uuid.UUID, now time.Time) error
	// Send asks the provider, with a context ended at the send's limit.
	Send(ctx context.Context, m M) R
	// Cancelled is the result of a send not begun, as ctx had ended.
	Cancelled(ctx context.Context) R
	Verdict(r R) Verdict
	// Lost is the result of a send whose answer never came.
	Lost() R
	// Err is why the result's message wasn't taken.
	Err(r R) error
	LockSent(ctx context.Context, tx pgx.Tx, id uuid.UUID, sendingAt time.Time) (s Sent[O], ok bool, err error)
	// KeepAnswer keeps the answer with the mark, for the next run to record, and logs a
	// failure to: the send will then be taken for lost.
	KeepAnswer(ctx context.Context, id uuid.UUID, sendingAt time.Time, r R)
	ReadAnswer(answer []byte) (R, error)
	Accept(ctx context.Context, tx pgx.Tx, s Sent[O], attempts int32, r R) error
	Requeue(ctx context.Context, tx pgx.Tx, s Sent[O], attempts int32, at time.Time, r R) error
	// Clear ends the send, counting nothing, to be made again at.
	Clear(ctx context.Context, tx pgx.Tx, id uuid.UUID, now, at time.Time, r R) error
	// HoldProvider holds the provider, clears the send to be made again once the hold is
	// over, and says when that is.
	HoldProvider(ctx context.Context, tx pgx.Tx, id uuid.UUID, now time.Time, r R) (until time.Time, err error)
	// Fail fails the message, with the result it failed on, if any. runErr is why, for the
	// queue; err is a failure to record it.
	Fail(ctx context.Context, tx pgx.Tx, of O, id uuid.UUID, attempts int32, now time.Time, why Why, r *R) (runErr, err error)
	SettleUnknown(ctx context.Context, tx pgx.Tx, of O, id uuid.UUID, attempts int32, now time.Time, r R) error
}

// Config is how a channel's sends are made.
type Config struct {
	InTx      InTx
	SendLimit time.Duration
	// Grace is how long a send under way may finish after the worker's context ends;
	// negative is none.
	Grace time.Duration
	// LostAfter is how long a marked send without an answer waits before it is lost.
	LostAfter time.Duration
	// Retry is the wait before each retry of a message the provider didn't take.
	Retry []time.Duration
	// Record bounds recording a send whose worker's context has ended.
	Record      func(ctx context.Context) (context.Context, context.CancelFunc)
	RecordTries int
}

// Engine makes one channel's sends.
type Engine[M, O, R any] struct {
	ch  Channel[M, O, R]
	cfg Config
}

func New[M, O, R any](ch Channel[M, O, R], cfg Config) *Engine[M, O, R] {
	return &Engine[M, O, R]{ch: ch, cfg: cfg}
}

// Attempt makes run's send, if its message is due, its recipient isn't suppressed and the
// provider isn't held, and records what came of it. The mark commits before the provider
// is asked.
func (e *Engine[M, O, R]) Attempt(ctx context.Context, run uuid.UUID) (herald.Next, error) {
	if ctx.Err() != nil {
		return herald.Next{Kind: herald.NextWait}, nil
	}
	var (
		next = herald.Next{Kind: herald.NextDone}
		send *Pending[M, O]
	)
	// The mark commits whether or not ctx ends meanwhile: a mark cancelled half-way could be
	// left committed with no send behind it, and taken for a send that was lost.
	markCtx, cancelMark := e.cfg.Record(ctx)
	defer cancelMark()
	err := e.cfg.InTx(markCtx, func(tx pgx.Tx) error {
		p, ok, err := e.ch.LockToSend(markCtx, tx, run)
		if err != nil || !ok {
			return err
		}
		next, send, err = e.prepare(markCtx, tx, p)
		return err
	})
	if err != nil || send == nil {
		return next, err
	}
	res := e.sendOnce(ctx, send.Message)
	ctx, cancel := e.cfg.Record(ctx)
	defer cancel()
	return e.settle(ctx, *send, res)
}

// prepare decides, holding the message, whether it is sent now: if it is, it marks the send.
func (e *Engine[M, O, R]) prepare(ctx context.Context, tx pgx.Tx, p Pending[M, O]) (herald.Next, *Pending[M, O], error) {
	now := p.Now
	switch {
	case p.SendingAt != nil && p.Answer != nil:
		res, err := e.ch.ReadAnswer(p.Answer)
		if err != nil {
			return herald.Next{}, nil, err
		}
		next, err := e.record(ctx, tx, Sent[O]{ID: p.ID, Attempts: p.Attempts, Now: now, Of: p.Of}, res)
		return next, nil, err
	case p.SendingAt != nil:
		if since := now.Sub(*p.SendingAt); since < e.cfg.LostAfter {
			return herald.Next{Kind: herald.NextWait, After: e.cfg.LostAfter - since}, nil, nil
		}
		return herald.Next{Kind: herald.NextDone}, nil, e.ch.SettleUnknown(ctx, tx, p.Of, p.ID, p.Attempts, now, e.ch.Lost())
	case p.NotAfter != nil && !now.Before(*p.NotAfter):
		next, err := e.fail(ctx, tx, p.Of, p.ID, p.Attempts, now, Expired, nil)
		return next, nil, err
	case p.Suppressed:
		next, err := e.fail(ctx, tx, p.Of, p.ID, p.Attempts, now, Suppressed, nil)
		return next, nil, err
	case now.Before(p.NextAttemptAt):
		return herald.Next{Kind: herald.NextWait, After: until(p.NextAttemptAt.Sub(now), now, p.NotAfter)}, nil, nil
	case p.HeldUntil != nil && now.Before(*p.HeldUntil):
		held := p.HeldUntil.Sub(now)
		// Spread over as long again, so a backlog doesn't come back at once.
		return herald.Next{Kind: herald.NextWait, After: until(held+rand.N(held), now, p.NotAfter)}, nil, nil
	}
	if err := e.ch.MarkSending(ctx, tx, p.ID, now); err != nil {
		return herald.Next{}, nil, err
	}
	p.SendingAt = &now
	return herald.Next{}, &p, nil
}

// until is wait, or less if the message expires sooner, so it fails as expired on time.
func until(wait time.Duration, now time.Time, notAfter *time.Time) time.Duration {
	if notAfter == nil {
		return wait
	}
	return min(wait, notAfter.Sub(now))
}

// sendOnce sends the message. Its context ends Grace after ctx does, or at SendLimit.
func (e *Engine[M, O, R]) sendOnce(ctx context.Context, m M) R {
	if ctx.Err() != nil {
		return e.ch.Cancelled(ctx)
	}
	sendCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), e.cfg.SendLimit)
	defer cancel()
	stop := context.AfterFunc(ctx, func() {
		if e.cfg.Grace < 0 {
			cancel()
			return
		}
		select {
		case <-time.After(e.cfg.Grace):
			cancel()
		case <-sendCtx.Done():
		}
	})
	defer stop()
	return e.ch.Send(sendCtx, m)
}

// settle records what came of the send marked at send.SendingAt. A record that fails, as on
// a hook's error, is tried again; one that keeps failing leaves the answer with the mark,
// for the next run to record, and is herald's fault.
func (e *Engine[M, O, R]) settle(ctx context.Context, send Pending[M, O], res R) (herald.Next, error) {
	for try := 1; ; try++ {
		next, err := e.settleOnce(ctx, send, res)
		if err == nil {
			return next, nil
		}
		if try == e.cfg.RecordTries || ctx.Err() != nil {
			e.ch.KeepAnswer(ctx, send.ID, *send.SendingAt, res)
			return herald.Next{}, err
		}
		select {
		case <-ctx.Done():
		case <-time.After(time.Duration(try) * time.Second):
		}
	}
}

func (e *Engine[M, O, R]) settleOnce(ctx context.Context, send Pending[M, O], res R) (herald.Next, error) {
	next := herald.Next{Kind: herald.NextDone}
	err := e.cfg.InTx(ctx, func(tx pgx.Tx) error {
		s, ok, err := e.ch.LockSent(ctx, tx, send.ID, *send.SendingAt)
		if err != nil || !ok {
			return err // none: settled by another run, as abandoned
		}
		next, err = e.record(ctx, tx, s, res)
		return err
	})
	if err != nil {
		return herald.Next{}, err
	}
	return next, nil
}

func (e *Engine[M, O, R]) record(ctx context.Context, tx pgx.Tx, s Sent[O], res R) (herald.Next, error) {
	now := s.Now
	v := e.ch.Verdict(res)
	// A late answer that settles the message replaces the guess; one that would send it
	// again can't, as it was given up on.
	if s.Unknown && !v.settles() {
		return herald.Next{Kind: herald.NextDone}, nil
	}
	answered := s.Attempts + 1
	switch v {
	case Accepted:
		if err := e.ch.Accept(ctx, tx, s, answered, res); err != nil {
			return herald.Next{}, err
		}
		return herald.Next{Kind: herald.NextDone}, nil
	case Cancelled:
		return herald.Next{Kind: herald.NextWait}, e.ch.Clear(ctx, tx, s.ID, now, now, res)
	case Invalid:
		return e.fail(ctx, tx, s.Of, s.ID, s.Attempts, now, BadMessage, &res)
	case Hold:
		until, err := e.ch.HoldProvider(ctx, tx, s.ID, now, res)
		if err != nil {
			return herald.Next{}, err
		}
		held := until.Sub(now)
		return herald.Next{Kind: herald.NextWait, After: held + rand.N(held)}, nil
	case Retry:
		if int(answered) > len(e.cfg.Retry) {
			return e.fail(ctx, tx, s.Of, s.ID, answered, now, Exhausted, &res)
		}
		wait := e.cfg.Retry[answered-1]
		if err := e.ch.Requeue(ctx, tx, s, answered, now.Add(wait), res); err != nil {
			return herald.Next{}, err
		}
		return herald.Next{Kind: herald.NextRetry, After: wait, Err: e.ch.Err(res)}, nil
	case Failed:
		return e.fail(ctx, tx, s.Of, s.ID, answered, now, Refused, &res)
	case Unknown:
		if err := e.ch.SettleUnknown(ctx, tx, s.Of, s.ID, answered, now, res); err != nil {
			return herald.Next{}, err
		}
		return herald.Next{Kind: herald.NextDone}, nil
	}
	return herald.Next{}, errors.New("herald: a send's answer has no verdict")
}

func (e *Engine[M, O, R]) fail(ctx context.Context, tx pgx.Tx, of O, id uuid.UUID, attempts int32, now time.Time, why Why, r *R) (herald.Next, error) {
	runErr, err := e.ch.Fail(ctx, tx, of, id, attempts, now, why, r)
	if err != nil {
		return herald.Next{}, err
	}
	return herald.Next{Kind: herald.NextDone, Err: runErr}, nil
}
