// Package heralddrover runs herald's attempts on drover workers.
//
// herald keeps the retry schedule; drover only catches runs that never reported back, as
// when a worker dies mid-attempt. A run drover gives up on goes to its queue's dead-letter
// queue, whose handler abandons it: a delivery, an email, a text or either's event fails as
// abandoned, or an email or a text that may have been sent becomes unknown.
package heralddrover

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/shutthegoatup/drover"
	"github.com/shutthegoatup/drover/droverpg"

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
	drover *droverpg.Client
	name   string
	kind   herald.RunKind
	logger *slog.Logger
}

// New returns a Queue on the drover client, which must be on herald's database.
func New(d *droverpg.Client, cfg Config) *Queue {
	if cfg.Queue == "" {
		cfg.Queue = "herald_webhooks"
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &Queue{drover: d, name: cfg.Queue, kind: herald.RunWebhook, logger: cfg.Logger}
}

// job is a run's payload.
type job struct {
	Run herald.RunID `json:"run"`
}

func (q *Queue) abandoned() string { return q.name + "_abandoned" }

// Enqueue sends a job for each run, in tx.
func (q *Queue) Enqueue(ctx context.Context, tx pgx.Tx, runs []herald.Run) error {
	jobs := make([]drover.Message, len(runs))
	for i, r := range runs {
		jobs[i] = drover.Message{Queue: q.name, Data: job{Run: r.ID}}
		if !r.At.IsZero() {
			jobs[i].Options = []drover.SendOption{drover.At(r.At)}
		}
	}
	_, err := q.drover.With(tx).SendMany(ctx, jobs...)
	return err
}

// NewEmail returns a Queue for an email.Mailer's sends, as New does for a Client's
// attempts. Its queue defaults to "herald_email": a Client's and a Mailer's runs can't
// share one, since each finds nothing of the other's.
func NewEmail(d *droverpg.Client, cfg Config) *Queue {
	if cfg.Queue == "" {
		cfg.Queue = "herald_email"
	}
	return newKind(d, cfg, herald.RunEmail)
}

// NewEmailEvents returns a Queue for an email.Mailer's events, its MailerConfig.EventQueue,
// whose workers are registered with Mailer.EventApplier. Its queue defaults to
// "herald_email_events".
func NewEmailEvents(d *droverpg.Client, cfg Config) *Queue {
	if cfg.Queue == "" {
		cfg.Queue = "herald_email_events"
	}
	return newKind(d, cfg, herald.RunEmailEvent)
}

// NewText returns a Queue for an sms.Texter's sends, as NewEmail does for a Mailer's.
// Its queue defaults to "herald_text".
func NewText(d *droverpg.Client, cfg Config) *Queue {
	if cfg.Queue == "" {
		cfg.Queue = "herald_text"
	}
	return newKind(d, cfg, herald.RunText)
}

// NewTextEvents returns a Queue for an sms.Texter's events, its TexterConfig.EventQueue,
// whose workers are registered with Texter.EventApplier. Its queue defaults to
// "herald_text_events".
func NewTextEvents(d *droverpg.Client, cfg Config) *Queue {
	if cfg.Queue == "" {
		cfg.Queue = "herald_text_events"
	}
	return newKind(d, cfg, herald.RunTextEvent)
}

func newKind(d *droverpg.Client, cfg Config, kind herald.RunKind) *Queue {
	q := New(d, cfg)
	q.kind = kind
	return q
}

// Scheduled is what a Queue is declared for: a *publisher.Client, an *email.Mailer, an
// *sms.Texter, or the EventApplier of either.
type Scheduled interface {
	RunKind() herald.RunKind
	MaxAttempts() int
}

// DeclareOptions are a Declare's choices.
type DeclareOptions struct {
	// RateLimit and RatePeriod bound the runs that start across every worker, as a relay's
	// or a provider's own limit asks, such as 10 a second. RateLimit 0 is no limit. A held
	// provider's waits count as starts.
	RateLimit  int
	RatePeriod time.Duration
}

// Declare creates the queue and its dead-letter queue, or updates them, for the schedule of
// d, whose runs the queue is for. It refuses a d of another kind than the queue was made
// for, whose schedule could give up on the queue's runs early. Run it after migrating
// drover, and again when the schedule changes.
func (q *Queue) Declare(ctx context.Context, d Scheduled, opts DeclareOptions) error {
	if d.RunKind() != q.kind {
		return fmt.Errorf("heralddrover: queue %q is for %s runs, not %s runs", q.name, q.kind, d.RunKind())
	}
	if opts.RateLimit <= 0 {
		opts.RateLimit, opts.RatePeriod = -1, 0
	}
	// What herald relies on is set here, not left to the application's queue defaults: a
	// time limit would cut an endpoint short as herald's fault, never the endpoint's; a long
	// lease or retry delay would leave a dead worker's delivery for as long; a limit on what
	// runs would hold every tenant's deliveries behind one slow endpoint. The abandon queue
	// still takes the application's DeadLetter, which drover can't unset.
	pinned := func(cfg droverpg.QueueConfig) droverpg.QueueConfig {
		cfg.RetryDelay = herald.FaultWait
		cfg.Backoff = droverpg.Constant
		cfg.RetryDelayMax = herald.FaultWait
		cfg.Lease = lease
		cfg.TimeLimit = -1
		cfg.MaxRunning = -1
		cfg.RateLimit = -1
		return cfg
	}
	if err := q.drover.DeclareQueue(ctx, q.abandoned(), pinned(droverpg.QueueConfig{MaxAttempts: crashAllowance})); err != nil {
		return err
	}
	cfg := pinned(droverpg.QueueConfig{MaxAttempts: d.MaxAttempts() + crashAllowance, DeadLetter: q.abandoned()})
	cfg.RateLimit, cfg.RatePeriod = opts.RateLimit, opts.RatePeriod
	return q.drover.DeclareQueue(ctx, q.name, cfg)
}

// Register has the worker run d's attempts and abandon what drover gives up on. It panics
// if d is for another run kind than q. d must be what the queue was declared for: a
// *publisher.Client, whose attempts need the worker on herald's
// database, or publisher.Via one in another process, for a worker that has no database, such
// as one on drover's HTTP transport; an *email.Mailer or an *sms.Texter; or the
// EventApplier of either.
func (q *Queue) Register(w *drover.Worker, d herald.Deliverer, opts ...drover.WorkOption) {
	if got := d.RunKind(); got != q.kind {
		panic(fmt.Sprintf("heralddrover: queue %q is for %s runs, not %s runs", q.name, q.kind, got))
	}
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
	case herald.NextDone:
		if next.Err != nil {
			return drover.Discard(next.Err)
		}
		return nil
	case herald.NextRetry:
		return drover.RetryAfter(next.After, next.Err)
	case herald.NextWait:
		return drover.Snooze(next.After)
	default:
		return fmt.Errorf("heralddrover: herald returned %v", next.Kind)
	}
}
