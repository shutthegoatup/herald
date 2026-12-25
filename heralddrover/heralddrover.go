// Package heralddrover runs herald's attempts on drover workers.
//
// herald keeps the retry schedule; drover only catches runs that never reported back, as
// when a worker dies mid-attempt. A run drover gives up on goes to its queue's dead-letter
// queue, whose handler fails the delivery as abandoned.
package heralddrover

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/shutthegoatup/drover"

	"github.com/shutthegoatup/herald"
)

// Config configures a Queue.
type Config struct {
	// Queue is herald's drover queue. Default "herald_webhooks". Its dead letters go to
	// the queue of the same name with "_abandoned" after it.
	Queue string

	// Logger receives the errors herald recovers from by trying again later. Default
	// slog.Default().
	Logger *slog.Logger
}

// lease is how long a worker holds a run without a heartbeat: how long a dead worker's
// delivery waits to be run again.
const lease = time.Minute

// crashAllowance is how many runs drover may count as failed that herald didn't, such as
// a worker that died mid-attempt, before it gives up on one.
const crashAllowance = 10

// Queue runs herald's attempts as drover jobs. It is a herald.Queue.
type Queue struct {
	drover *drover.Client
	name   string
	logger *slog.Logger
}

// New returns a Queue on the drover client, which must be on herald's database.
func New(d *drover.Client, cfg Config) *Queue {
	if cfg.Queue == "" {
		cfg.Queue = "herald_webhooks"
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &Queue{drover: d, name: cfg.Queue, logger: cfg.Logger}
}

// job is a run's payload.
type job struct {
	Run herald.RunID `json:"run"`
}

func (q *Queue) abandoned() string { return q.name + "_abandoned" }

// Enqueue sends a job for each run, in tx.
func (q *Queue) Enqueue(ctx context.Context, tx pgx.Tx, runs []herald.RunID) error {
	jobs := make([]drover.Message, len(runs))
	for i, r := range runs {
		jobs[i] = drover.Message{Queue: q.name, Data: job{Run: r}}
	}
	_, err := q.drover.With(tx).SendMany(ctx, jobs...)
	return err
}

// Declare creates the queue and its dead-letter queue, or updates them, for the client's
// schedule. Run it after migrating drover, and again when the schedule changes.
func (q *Queue) Declare(ctx context.Context, c *herald.Client) error {
	// What herald relies on is set here, not left to the application's queue defaults: a
	// time limit would cut an endpoint short as herald's fault, never the endpoint's; a long
	// lease or retry delay would leave a dead worker's delivery for as long; a limit on what
	// runs would hold every tenant's deliveries behind one slow endpoint. The abandon queue
	// still takes the application's DeadLetter, which drover can't unset.
	pinned := func(cfg drover.QueueConfig) drover.QueueConfig {
		cfg.RetryDelay = herald.FaultWait
		cfg.Backoff = drover.Constant
		cfg.RetryDelayMax = herald.FaultWait
		cfg.Lease = lease
		cfg.TimeLimit = -1
		cfg.MaxRunning = -1
		cfg.RateLimit = -1
		return cfg
	}
	if err := q.drover.DeclareQueue(ctx, q.abandoned(), pinned(drover.QueueConfig{MaxAttempts: crashAllowance})); err != nil {
		return err
	}
	return q.drover.DeclareQueue(ctx, q.name, pinned(drover.QueueConfig{
		MaxAttempts: c.MaxAttempts() + crashAllowance,
		DeadLetter:  q.abandoned(),
	}))
}

// Register has the worker run d's attempts and fail what drover gives up on. d is a
// *herald.Client, whose attempts need the worker on herald's database, or herald.Via one in
// another process, for a worker that has no database, such as one on drover's HTTP
// transport.
func (q *Queue) Register(w *drover.Worker, d herald.Deliverer, opts ...drover.WorkOption) {
	r := runner{client: d, logger: q.logger}
	drover.Work(w, q.name, r.attempt, opts...)
	drover.Work(w, q.abandoned(), r.abandon)
}

type runner struct {
	client herald.Deliverer
	logger *slog.Logger
}

func (r runner) attempt(ctx context.Context, j *drover.Job[job]) error {
	next, err := r.client.Attempt(ctx, j.Data.Run)
	if err == nil {
		return result(next)
	}
	if errors.Is(context.Cause(ctx), drover.ErrShutdown) {
		return drover.Snooze(0)
	}
	// drover counts claims less failures: every time a run was given back uncounted.
	if j.Attempt-j.Failures > herald.MaxFaults {
		r.logger.ErrorContext(ctx, "herald: an attempt failed in herald, counting against drover", "run", j.Data.Run, "error", err)
		return err
	}
	r.logger.ErrorContext(ctx, "herald: an attempt will be made again", "run", j.Data.Run, "error", err)
	return drover.Snooze(herald.FaultWait)
}

// abandon fails a delivery whose run drover gave up on. Failing that, it waits, uncounted:
// this is the delivery's last job, and if it ran out the delivery would stay queued.
func (r runner) abandon(ctx context.Context, j *drover.Job[job]) error {
	if err := r.client.Abandon(ctx, j.Data.Run); err != nil {
		r.logger.ErrorContext(ctx, "herald: failing an abandoned delivery will be tried again", "run", j.Data.Run, "error", err)
		return drover.Snooze(herald.FaultWait)
	}
	return nil
}

func result(next herald.Next) error {
	switch next.Kind {
	case herald.Done:
		if next.Err != nil {
			return drover.Discard(next.Err)
		}
		return nil
	case herald.Retry:
		return drover.RetryAfter(next.After, next.Err)
	case herald.Wait:
		return drover.Snooze(next.After)
	default:
		return fmt.Errorf("heralddrover: herald returned %v", next.Kind)
	}
}
