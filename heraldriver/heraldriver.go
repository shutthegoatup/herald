// Package heraldriver runs herald's attempts on River workers.
//
// herald keeps the retry schedule: a retry is a snooze, so River's attempts count only
// herald's own faults and runs that never reported back, as when a worker dies
// mid-attempt. River has no dead-letter queue: a run that fails its last attempt hands its
// delivery to herald's Abandon itself, and since River's rescuer discards a stuck job
// without telling anyone, a periodic sweep hands every attempt River discarded, or that
// was cancelled, to Abandon too.
package heraldriver

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"

	"github.com/shutthegoatup/herald"
)

// Config configures a Queue.
type Config struct {
	// Queue is the River queue herald's jobs go to. Default river.QueueDefault. The
	// working client must work it.
	Queue string

	// Timeout bounds one attempt, sending and recording it. It must be finite, or River's
	// rescuer would never find an attempt lost with its worker. Default 2 minutes, which
	// must outlast the sender's timeout and the record's 15 seconds.
	Timeout time.Duration

	// SweepInterval is how often the sweep hands River's discarded attempts to Abandon.
	// Default 1 minute.
	SweepInterval time.Duration

	// Logger receives the errors herald recovers from by trying again later. Default
	// slog.Default().
	Logger *slog.Logger
}

// crashAllowance is how many runs River may count as failed that herald didn't, such as
// a worker that died mid-attempt, beyond herald's own faults.
const crashAllowance = 10

// Queue runs herald's attempts as River jobs. It is a herald.Queue.
type Queue struct {
	river   *river.Client[pgx.Tx]
	queue   string
	timeout time.Duration
	sweep   time.Duration
	logger  *slog.Logger
}

// New returns a Queue on the River client, which must be on herald's database and have a
// pool, for the sweep. It may be insert-only.
func New(client *river.Client[pgx.Tx], cfg Config) *Queue {
	if cfg.Queue == "" {
		cfg.Queue = river.QueueDefault
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 2 * time.Minute
	}
	if cfg.SweepInterval <= 0 {
		cfg.SweepInterval = time.Minute
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &Queue{river: client, queue: cfg.Queue, timeout: cfg.Timeout, sweep: cfg.SweepInterval, logger: cfg.Logger}
}

// attemptArgs is a run's payload.
type attemptArgs struct {
	Delivery herald.DeliveryID `json:"delivery"`
}

func (attemptArgs) Kind() string { return "herald.attempt" }

// sweepArgs starts a sweep.
type sweepArgs struct{}

func (sweepArgs) Kind() string { return "herald.sweep" }

// Enqueue inserts a job for each delivery, in tx.
func (q *Queue) Enqueue(ctx context.Context, tx pgx.Tx, deliveries []herald.DeliveryID) error {
	jobs := make([]river.InsertManyParams, len(deliveries))
	for i, d := range deliveries {
		jobs[i] = river.InsertManyParams{
			Args:       attemptArgs{Delivery: d},
			InsertOpts: &river.InsertOpts{Queue: q.queue, MaxAttempts: herald.MaxFaults + crashAllowance},
		}
	}
	_, err := q.river.InsertManyFastTx(ctx, tx, jobs)
	return err
}

// Register adds the workers that run the client's attempts and its sweep. Add SweepJob to
// the working client's periodic jobs too.
func (q *Queue) Register(workers *river.Workers, c *herald.Client) error {
	if err := river.AddWorkerSafely(workers, &attemptWorker{client: c, timeout: q.timeout, logger: q.logger}); err != nil {
		return err
	}
	return river.AddWorkerSafely(workers, &sweepWorker{queue: q, client: c})
}

// SweepJob is the periodic job that hands River's discarded and cancelled attempts to
// herald's Abandon.
func (q *Queue) SweepJob() *river.PeriodicJob {
	return river.NewPeriodicJob(river.PeriodicInterval(q.sweep), func() (river.JobArgs, *river.InsertOpts) {
		return sweepArgs{}, &river.InsertOpts{Queue: q.queue}
	}, &river.PeriodicJobOpts{ID: "herald.sweep", RunOnStart: true})
}

type attemptWorker struct {
	river.WorkerDefaults[attemptArgs]
	client  *herald.Client
	timeout time.Duration
	logger  *slog.Logger
}

func (w *attemptWorker) Timeout(*river.Job[attemptArgs]) time.Duration { return w.timeout }

// NextRetry follows an error, herald's own or a lost run's: FaultWait after the run began.
func (w *attemptWorker) NextRetry(j *river.Job[attemptArgs]) time.Time {
	if j.AttemptedAt == nil {
		return time.Time{}
	}
	return j.AttemptedAt.Add(herald.FaultWait)
}

func (w *attemptWorker) Work(ctx context.Context, j *river.Job[attemptArgs]) error {
	next, err := w.client.Attempt(ctx, j.Args.Delivery)
	if err == nil {
		return result(next)
	}
	// River stops its workers with a cause it doesn't export. A deadline is the job's
	// timeout, and counts.
	if ctx.Err() != nil && !errors.Is(context.Cause(ctx), context.DeadlineExceeded) {
		return river.JobSnooze(0)
	}
	if j.Attempt < j.MaxAttempts {
		w.logger.ErrorContext(ctx, "herald: an attempt failed in herald, and will be made again", "delivery", j.Args.Delivery, "error", err)
		return err
	}
	// River discards the job on this error. If Abandon fails too, the sweep finds it.
	w.logger.ErrorContext(ctx, "herald: an attempt failed in herald for the last time", "delivery", j.Args.Delivery, "error", err)
	if err := w.client.Abandon(ctx, j.Args.Delivery); err != nil {
		w.logger.ErrorContext(ctx, "herald: failing an abandoned delivery is left to the sweep", "delivery", j.Args.Delivery, "error", err)
	}
	return err
}

func result(next herald.Next) error {
	switch next.Kind {
	case herald.Done:
		return nil
	case herald.Retry, herald.Wait:
		return river.JobSnooze(next.After)
	default:
		return fmt.Errorf("heraldriver: herald returned %v", next.Kind)
	}
}

type sweepWorker struct {
	river.WorkerDefaults[sweepArgs]
	queue  *Queue
	client *herald.Client
}

// sweepPage is how many discarded attempts one Abandon is given.
const sweepPage = 500

// Work hands every herald attempt River gave up on, as long as River keeps it, to Abandon,
// which leaves alone what is no longer queued.
func (w *sweepWorker) Work(ctx context.Context, _ *river.Job[sweepArgs]) error {
	params := river.NewJobListParams().
		Kinds(attemptArgs{}.Kind()).
		States(rivertype.JobStateDiscarded, rivertype.JobStateCancelled).
		First(sweepPage)
	for {
		page, err := w.queue.river.JobList(ctx, params)
		if err != nil {
			return err
		}
		ids := make([]herald.DeliveryID, 0, len(page.Jobs))
		for _, j := range page.Jobs {
			var args attemptArgs
			if err := json.Unmarshal(j.EncodedArgs, &args); err != nil {
				return fmt.Errorf("heraldriver: job %d: %w", j.ID, err)
			}
			ids = append(ids, args.Delivery)
		}
		if err := w.client.Abandon(ctx, ids...); err != nil {
			return err
		}
		if len(page.Jobs) < sweepPage {
			return nil
		}
		params = params.After(page.LastCursor)
	}
}
