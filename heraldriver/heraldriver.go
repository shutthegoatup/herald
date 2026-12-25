// Package heraldriver runs herald's attempts on River workers.
//
// herald keeps the retry schedule: a retry is a snooze, and so is herald's own fault, so
// River's attempts count only runs that timed out or never reported back, as when a
// worker dies mid-attempt. River has no dead-letter queue: a run that fails its last attempt hands its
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
	// Queue is the River queue herald's jobs go to. Default "herald". Every River client
	// that works it must Register herald's workers.
	Queue string

	// Timeout bounds one attempt, sending and recording it. Default 2 minutes, which must
	// outlast the sender's timeout and the record's 15 seconds.
	Timeout time.Duration

	// SweepInterval is how often the sweep hands River's discarded attempts to Abandon.
	// Default 1 minute.
	SweepInterval time.Duration

	// Logger receives the errors herald recovers from by trying again later. Default
	// slog.Default().
	Logger *slog.Logger
}

const defaultTimeout = 2 * time.Minute

// RescueAfter is the least RescueStuckJobsAfter for every River client started on
// herald's database, since the rescuer runs on whichever is leader. A worker that dies
// mid-attempt leaves its delivery waiting this long, where River's default is an hour;
// any shorter, and River would rescue attempts still being made. River refuses one
// shorter than the client's JobTimeout: set the larger of the two.
func (c Config) RescueAfter() time.Duration {
	if c.Timeout <= 0 {
		c.Timeout = defaultTimeout
	}
	// An attempt can outlast Timeout by its record's 15 seconds and an abandon's.
	return c.Timeout + time.Minute
}

// crashAllowance is how many runs River may count as failed, such as a worker that died
// mid-attempt or an attempt past Timeout, before it gives up on one.
const crashAllowance = 10

// Queue runs herald's attempts as River jobs. It is a herald.Queue.
type Queue struct {
	river   *river.Client[pgx.Tx]
	queue   string
	timeout time.Duration
	sweep   time.Duration
	logger  *slog.Logger
	// now is the clock River's executor reads, which a test stubs.
	now func() time.Time
}

// New returns a Queue on the River client, which must be on herald's database and have a
// pool, for the sweep. It may be insert-only.
func New(client *river.Client[pgx.Tx], cfg Config) *Queue {
	if cfg.Queue == "" {
		cfg.Queue = "herald"
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = defaultTimeout
	}
	if cfg.SweepInterval <= 0 {
		cfg.SweepInterval = time.Minute
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &Queue{river: client, queue: cfg.Queue, timeout: cfg.Timeout, sweep: cfg.SweepInterval, logger: cfg.Logger, now: time.Now}
}

// attemptArgs is a run's payload.
type attemptArgs struct {
	Run herald.RunID `json:"run"`
}

func (attemptArgs) Kind() string { return "herald.attempt" }

// sweepArgs starts a sweep.
type sweepArgs struct{}

func (sweepArgs) Kind() string { return "herald.sweep" }

// Enqueue inserts a job for each run, in tx.
func (q *Queue) Enqueue(ctx context.Context, tx pgx.Tx, runs []herald.RunID) error {
	jobs := make([]river.InsertManyParams, len(runs))
	for i, r := range runs {
		jobs[i] = river.InsertManyParams{
			Args:       attemptArgs{Run: r},
			InsertOpts: &river.InsertOpts{Queue: q.queue, MaxAttempts: crashAllowance},
		}
	}
	_, err := q.river.InsertManyFastTx(ctx, tx, jobs)
	return err
}

// Register adds the workers that run d's attempts and the sweep. d is a *herald.Client, or
// herald.Via one in another process. Every River
// client that is started on herald's database must have them, and SweepJob among its
// periodic jobs: River's rescuer and periodic jobs run on whichever client is elected
// leader, and its rescuer discards a stuck job whose kind the leader can't work.
func (q *Queue) Register(workers *river.Workers, d herald.Deliverer) error {
	if err := river.AddWorkerSafely(workers, &attemptWorker{client: d, timeout: q.timeout, logger: q.logger, now: q.now}); err != nil {
		return err
	}
	return river.AddWorkerSafely(workers, &sweepWorker{queue: q, client: d})
}

// SweepJob is the periodic job that hands River's discarded and cancelled attempts to
// herald's Abandon. Each sweep reads every such job River still keeps, which is few
// unless an outage exhausted many runs.
func (q *Queue) SweepJob() *river.PeriodicJob {
	return river.NewPeriodicJob(river.PeriodicInterval(q.sweep), func() (river.JobArgs, *river.InsertOpts) {
		return sweepArgs{}, &river.InsertOpts{
			Queue:       q.queue,
			MaxAttempts: 1,
			// One sweep waiting or running at a time, however long the workers are away.
			UniqueOpts: river.UniqueOpts{ByState: []rivertype.JobState{
				rivertype.JobStateAvailable, rivertype.JobStatePending, rivertype.JobStateRetryable,
				rivertype.JobStateRunning, rivertype.JobStateScheduled,
			}},
		}
	}, &river.PeriodicJobOpts{ID: "herald.sweep", RunOnStart: true})
}

type attemptWorker struct {
	river.WorkerDefaults[attemptArgs]
	client  herald.Deliverer
	timeout time.Duration
	logger  *slog.Logger
	now     func() time.Time
}

func (w *attemptWorker) Timeout(*river.Job[attemptArgs]) time.Duration { return w.timeout }

// NextRetry follows an error, herald's own or a lost run's: FaultWait from now. It must not
// be in the past, or River applies its own backoff, which grows without bound. The run's
// start, which the database stamped, covers a host clock behind the database's.
func (w *attemptWorker) NextRetry(j *river.Job[attemptArgs]) time.Time {
	now := w.now()
	if j.AttemptedAt != nil && j.AttemptedAt.After(now) {
		now = *j.AttemptedAt
	}
	return now.Add(herald.FaultWait)
}

func (w *attemptWorker) Work(ctx context.Context, j *river.Job[attemptArgs]) error {
	next, err := w.client.Attempt(ctx, j.Args.Run)
	if err == nil {
		return result(next)
	}
	// River stops its workers with a cause it doesn't export. A deadline is the job's
	// timeout, and counts.
	if ctx.Err() != nil && !errors.Is(context.Cause(ctx), context.DeadlineExceeded) {
		return river.JobSnooze(0)
	}
	if ctx.Err() == nil {
		// herald's own fault: waited out, uncounted, for as long as it lasts.
		w.logger.ErrorContext(ctx, "herald: an attempt will be made again", "run", j.Args.Run, "error", err)
		return river.JobSnooze(herald.FaultWait)
	}
	if j.Attempt < j.MaxAttempts {
		w.logger.ErrorContext(ctx, "herald: an attempt failed in herald, and will be made again", "run", j.Args.Run, "error", err)
		return err
	}
	// River discards the job on this error. If Abandon fails too, the sweep finds it.
	w.logger.ErrorContext(ctx, "herald: an attempt failed in herald for the last time", "run", j.Args.Run, "error", err)
	abandonCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), abandonTimeout)
	defer cancel()
	if err := w.client.Abandon(abandonCtx, j.Args.Run); err != nil {
		w.logger.ErrorContext(ctx, "herald: failing an abandoned delivery is left to the sweep", "run", j.Args.Run, "error", err)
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

// abandonTimeout bounds abandoning a delivery after its last attempt, which may have ended
// at the job's deadline.
const abandonTimeout = 15 * time.Second

type sweepWorker struct {
	river.WorkerDefaults[sweepArgs]
	queue  *Queue
	client herald.Deliverer
}

// sweepPage is how many discarded attempts one Abandon is given.
const sweepPage = 500

// Work hands every herald attempt River gave up on, as long as River keeps it, to Abandon,
// which leaves alone what is no longer queued.
func (w *sweepWorker) Timeout(*river.Job[sweepArgs]) time.Duration { return 10 * time.Minute }

func (w *sweepWorker) Work(ctx context.Context, _ *river.Job[sweepArgs]) error {
	params := river.NewJobListParams().
		Kinds(attemptArgs{}.Kind()).
		Queues(w.queue.queue).
		States(rivertype.JobStateDiscarded, rivertype.JobStateCancelled).
		First(sweepPage)
	for {
		page, err := w.queue.river.JobList(ctx, params)
		if err != nil {
			return err
		}
		runs := make([]herald.RunID, 0, len(page.Jobs))
		for _, j := range page.Jobs {
			var args attemptArgs
			if err := json.Unmarshal(j.EncodedArgs, &args); err != nil {
				w.queue.logger.ErrorContext(ctx, "herald: skipping a job the sweep can't read", "job", j.ID, "error", err)
				continue
			}
			runs = append(runs, args.Run)
		}
		if err := w.client.Abandon(ctx, runs...); err != nil {
			return err
		}
		if len(page.Jobs) < sweepPage {
			return nil
		}
		params = params.After(page.LastCursor)
	}
}
