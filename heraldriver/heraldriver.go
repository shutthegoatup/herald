// Package heraldriver runs herald's attempts on River workers.
//
// herald keeps the retry schedule: a retry is a snooze, and so is herald's own fault, a
// timeout among them, so River's attempts count only runs that never reported back, as
// when a worker dies mid-attempt. River has no dead-letter queue, and its rescuer discards
// a job stuck that often without telling anyone, so a periodic sweep hands every attempt
// River discarded, or that was cancelled, to herald's Abandon.
//
// River times a snooze by the worker's clock, where herald times its waits by the
// database's: a worker whose clock is behind runs a wait late by as much, and one whose
// clock is ahead runs it early, when herald waits out the rest. Keep the workers' clocks
// set, as NTP does.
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

// RescueAfter is the least RescueStuckJobsAfter for a River client started on herald's
// database while it has New's queue of this Config, since the rescuer runs on whichever
// client is leader. A worker that dies mid-attempt leaves its delivery waiting this long,
// where River's default is an hour; any shorter, and River would rescue attempts still
// being made. River refuses one shorter than the client's JobTimeout: set the larger of the
// two, and with a Mailer's or a Texter's queue too, the larger of this and EmailRescueAfter or
// TextRescueAfter.
func (c Config) RescueAfter() time.Duration { return rescueAfter(c.Timeout, defaultTimeout) }

// EmailRescueAfter is RescueAfter for NewEmail's queue of this Config, whose Timeout
// defaults longer.
func (c Config) EmailRescueAfter() time.Duration {
	return rescueAfter(c.Timeout, defaultEmailTimeout)
}

// TextRescueAfter is RescueAfter for NewText's queue of this Config, whose Timeout
// defaults as NewEmail's.
func (c Config) TextRescueAfter() time.Duration {
	return rescueAfter(c.Timeout, defaultEmailTimeout)
}

func rescueAfter(timeout, fallback time.Duration) time.Duration {
	if timeout <= 0 {
		timeout = fallback
	}
	// An attempt can outlast its timeout by the 15 seconds its record or a fault's writes
	// take.
	return timeout + time.Minute
}

// crashAllowance is how many runs River may count as failed, as when a worker dies
// mid-attempt, before it gives up on one. Nothing else counts.
const crashAllowance = 10

// Queue runs herald's attempts as River jobs. It is a herald.Queue.
type Queue struct {
	river   *river.Client[pgx.Tx]
	queue   string
	timeout time.Duration
	sweep   time.Duration
	logger  *slog.Logger
	// now is the clock River's executor reads, which a test stubs.
	now  func() time.Time
	kind kind
}

// kind is what a Queue runs, as River jobs of its own kinds: each has its own runs, which
// the others find nothing of.
type kind int

const (
	attempts    kind = iota // a Client's attempts
	emails                  // a Mailer's sends
	emailEvents             // a Mailer's events
	texts                   // a Texter's sends
	textEvents              // a Texter's events
)

func (k kind) runKind() herald.RunKind {
	switch k {
	case emails:
		return herald.RunEmail
	case emailEvents:
		return herald.RunEmailEvent
	case texts:
		return herald.RunText
	case textEvents:
		return herald.RunTextEvent
	default:
		return herald.RunWebhook
	}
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

// RescueAfter is the least RescueStuckJobsAfter for a River client that works the queue:
// see Config.RescueAfter. For a client that works a Client's queue and a Mailer's or a
// Texter's, set the largest.
func (q *Queue) RescueAfter() time.Duration { return rescueAfter(q.timeout, defaultTimeout) }

// defaultEmailTimeout outlasts a Mailer's default SendLimit and ShutdownGrace, and its
// record.
const defaultEmailTimeout = 3 * time.Minute

// NewEmail returns a Queue for an email.Mailer's sends, as New does for a Client's
// attempts: its jobs are of their own kinds, herald.email.attempt and herald.email.sweep,
// so both can be registered on one River client. Its queue defaults to "herald_email", and
// its Timeout to 3 minutes, which must outlast the Mailer's SendLimit and ShutdownGrace and
// the record's 15 seconds.
func NewEmail(client *river.Client[pgx.Tx], cfg Config) *Queue {
	if cfg.Queue == "" {
		cfg.Queue = "herald_email"
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = defaultEmailTimeout
	}
	q := New(client, cfg)
	q.kind = emails
	return q
}

// NewEmailEvents returns a Queue for an email.Mailer's events, its MailerConfig.EventQueue,
// whose workers are registered with Mailer.EventApplier. Its jobs are herald.email.event and
// herald.email.event.sweep, and its queue defaults to "herald_email_events".
func NewEmailEvents(client *river.Client[pgx.Tx], cfg Config) *Queue {
	if cfg.Queue == "" {
		cfg.Queue = "herald_email_events"
	}
	q := New(client, cfg)
	q.kind = emailEvents
	return q
}

// NewText returns a Queue for an sms.Texter's sends, as NewEmail does for a Mailer's:
// its jobs are herald.text.attempt and herald.text.sweep, its queue defaults to
// "herald_text", and its Timeout to 3 minutes, which must outlast the Texter's SendLimit and
// ShutdownGrace and the record of a send.
func NewText(client *river.Client[pgx.Tx], cfg Config) *Queue {
	if cfg.Queue == "" {
		cfg.Queue = "herald_text"
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = defaultEmailTimeout
	}
	q := New(client, cfg)
	q.kind = texts
	return q
}

// NewTextEvents returns a Queue for an sms.Texter's events, its TexterConfig.EventQueue,
// whose workers are registered with Texter.EventApplier. Its jobs are herald.text.event and
// herald.text.event.sweep, and its queue defaults to "herald_text_events".
func NewTextEvents(client *river.Client[pgx.Tx], cfg Config) *Queue {
	if cfg.Queue == "" {
		cfg.Queue = "herald_text_events"
	}
	q := New(client, cfg)
	q.kind = textEvents
	return q
}

// runArgs is a job that carries a run.
type runArgs interface {
	river.JobArgs
	run() herald.RunID
}

// attemptArgs is a run's payload.
type attemptArgs struct {
	Run herald.RunID `json:"run"`
}

func (attemptArgs) Kind() string { return "herald.attempt" }

func (a attemptArgs) run() herald.RunID { return a.Run }

// emailArgs is a Mailer's run's payload.
type emailArgs struct {
	Run herald.RunID `json:"run"`
}

func (emailArgs) Kind() string { return "herald.email.attempt" }

func (a emailArgs) run() herald.RunID { return a.Run }

// sweepArgs starts a sweep.
type sweepArgs struct{}

func (sweepArgs) Kind() string { return "herald.sweep" }

type emailSweepArgs struct{}

func (emailSweepArgs) Kind() string { return "herald.email.sweep" }

// emailEventArgs is a Mailer's event's run's payload.
type emailEventArgs struct {
	Run herald.RunID `json:"run"`
}

func (emailEventArgs) Kind() string { return "herald.email.event" }

func (a emailEventArgs) run() herald.RunID { return a.Run }

type emailEventSweepArgs struct{}

func (emailEventSweepArgs) Kind() string { return "herald.email.event.sweep" }

// textArgs is a Texter's run's payload.
type textArgs struct {
	Run herald.RunID `json:"run"`
}

func (textArgs) Kind() string { return "herald.text.attempt" }

func (a textArgs) run() herald.RunID { return a.Run }

type textSweepArgs struct{}

func (textSweepArgs) Kind() string { return "herald.text.sweep" }

// textEventArgs is a Texter's event's run's payload.
type textEventArgs struct {
	Run herald.RunID `json:"run"`
}

func (textEventArgs) Kind() string { return "herald.text.event" }

func (a textEventArgs) run() herald.RunID { return a.Run }

type textEventSweepArgs struct{}

func (textEventSweepArgs) Kind() string { return "herald.text.event.sweep" }

func (q *Queue) args(r herald.RunID) river.JobArgs {
	switch q.kind {
	case emails:
		return emailArgs{Run: r}
	case emailEvents:
		return emailEventArgs{Run: r}
	case texts:
		return textArgs{Run: r}
	case textEvents:
		return textEventArgs{Run: r}
	default:
		return attemptArgs{Run: r}
	}
}

func (q *Queue) sweepArgs() river.JobArgs {
	switch q.kind {
	case emails:
		return emailSweepArgs{}
	case emailEvents:
		return emailEventSweepArgs{}
	case texts:
		return textSweepArgs{}
	case textEvents:
		return textEventSweepArgs{}
	default:
		return sweepArgs{}
	}
}

// Enqueue inserts a job for each run, in tx.
func (q *Queue) Enqueue(ctx context.Context, tx pgx.Tx, runs []herald.Run) error {
	jobs := make([]river.InsertManyParams, len(runs))
	for i, r := range runs {
		jobs[i] = river.InsertManyParams{
			Args:       q.args(r.ID),
			InsertOpts: &river.InsertOpts{Queue: q.queue, MaxAttempts: crashAllowance, ScheduledAt: r.At},
		}
	}
	_, err := q.river.InsertManyFastTx(ctx, tx, jobs)
	return err
}

// Register adds the workers that run d's attempts and the sweep. It returns an error when
// d's run kind does not match the queue. d must be the deliverer the queue was made for: a
// *publisher.Client, or publisher.Via one in another process; an *email.Mailer or an
// *sms.Texter; or the EventApplier of either. Every River client that is started on
// herald's database must have them, and SweepJob among its periodic jobs: River's rescuer and periodic jobs run on whichever
// client is elected leader, and its rescuer discards a stuck job whose kind the leader
// can't work.
func (q *Queue) Register(workers *river.Workers, d herald.Deliverer) error {
	if got, want := d.RunKind(), q.kind.runKind(); got != want {
		return fmt.Errorf("heraldriver: queue %q is for %s runs, not %s runs", q.queue, want, got)
	}
	switch q.kind {
	case emails:
		return register[emailArgs, emailSweepArgs](q, workers, d)
	case emailEvents:
		return register[emailEventArgs, emailEventSweepArgs](q, workers, d)
	case texts:
		return register[textArgs, textSweepArgs](q, workers, d)
	case textEvents:
		return register[textEventArgs, textEventSweepArgs](q, workers, d)
	default:
		return register[attemptArgs, sweepArgs](q, workers, d)
	}
}

func register[A runArgs, S river.JobArgs](q *Queue, workers *river.Workers, d herald.Deliverer) error {
	if err := river.AddWorkerSafely(workers, &attemptWorker[A]{client: d, timeout: q.timeout, logger: q.logger, now: q.now}); err != nil {
		return err
	}
	return river.AddWorkerSafely(workers, &sweepWorker[A, S]{queue: q, client: d})
}

// SweepJob is the periodic job that hands River's discarded and cancelled attempts to
// herald's Abandon. Each sweep reads every such job River still keeps, which is few
// unless many workers died, and abandons only those whose deliveries are still queued.
func (q *Queue) SweepJob() *river.PeriodicJob {
	return river.NewPeriodicJob(river.PeriodicInterval(q.sweep), func() (river.JobArgs, *river.InsertOpts) {
		return q.sweepArgs(), &river.InsertOpts{
			Queue:       q.queue,
			MaxAttempts: 1,
			// One sweep waiting or running at a time, however long the workers are away.
			UniqueOpts: river.UniqueOpts{ByState: []rivertype.JobState{
				rivertype.JobStateAvailable, rivertype.JobStatePending, rivertype.JobStateRetryable,
				rivertype.JobStateRunning, rivertype.JobStateScheduled,
			}},
		}
	}, &river.PeriodicJobOpts{ID: q.sweepArgs().Kind(), RunOnStart: true})
}

type attemptWorker[A runArgs] struct {
	river.WorkerDefaults[A]
	client  herald.Deliverer
	timeout time.Duration
	logger  *slog.Logger
	now     func() time.Time
}

func (w *attemptWorker[A]) Timeout(*river.Job[A]) time.Duration { return w.timeout }

// NextRetry follows a lost or rescued run, or a panic: FaultWait from now. It must not
// be in the past, or River applies its own backoff, which grows without bound. The run's
// start, which the database stamped, covers a host clock behind the database's.
func (w *attemptWorker[A]) NextRetry(j *river.Job[A]) time.Time {
	now := w.now()
	if j.AttemptedAt != nil && j.AttemptedAt.After(now) {
		now = *j.AttemptedAt
	}
	return now.Add(herald.FaultWait)
}

func (w *attemptWorker[A]) Work(ctx context.Context, j *river.Job[A]) error {
	next, err := w.client.Attempt(ctx, j.Args.run())
	if err == nil {
		return result(next)
	}
	// River stops its workers with a cause it doesn't export. A deadline is the job's
	// timeout, a fault like any other.
	if ctx.Err() != nil && !errors.Is(context.Cause(ctx), context.DeadlineExceeded) {
		return river.JobSnooze(0)
	}
	// herald's own fault, a timeout among them: waited out, uncounted, for as long as it
	// lasts. herald abandons a delivery its faults hold up for its FaultLimit.
	w.logger.ErrorContext(ctx, "herald: an attempt will be made again", "run", j.Args.run(), "error", err)
	return river.JobSnooze(herald.FaultWait)
}

func result(next herald.Next) error {
	switch next.Kind {
	case herald.NextDone:
		return nil
	case herald.NextRetry, herald.NextWait:
		return river.JobSnooze(next.After)
	default:
		return fmt.Errorf("heraldriver: herald returned %v", next.Kind)
	}
}

type sweepWorker[A runArgs, S river.JobArgs] struct {
	river.WorkerDefaults[S]
	queue  *Queue
	client herald.Deliverer
}

// sweepPage is how many discarded attempts one Abandon is given.
const sweepPage = 500

// Work hands every herald attempt River gave up on, as long as River keeps it, to Abandon,
// which leaves alone what is no longer queued.
func (w *sweepWorker[A, S]) Timeout(*river.Job[S]) time.Duration { return 10 * time.Minute }

func (w *sweepWorker[A, S]) Work(ctx context.Context, _ *river.Job[S]) error {
	var attempt A
	params := river.NewJobListParams().
		Kinds(attempt.Kind()).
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
			var args A
			if err := json.Unmarshal(j.EncodedArgs, &args); err != nil {
				w.queue.logger.ErrorContext(ctx, "herald: skipping a job the sweep can't read", "job", j.ID, "error", err)
				continue
			}
			runs = append(runs, args.run())
		}
		if err := w.client.Abandon(ctx, runs...); err != nil {
			w.queue.logger.ErrorContext(ctx, "herald: the sweep couldn't abandon some deliveries, and will try again", "error", err)
		}
		if len(page.Jobs) < sweepPage {
			return nil
		}
		params = params.After(page.LastCursor)
	}
}
