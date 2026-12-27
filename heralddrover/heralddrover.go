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

	"github.com/shutthegoatup/herald"
	"github.com/shutthegoatup/herald/email"
	"github.com/shutthegoatup/herald/publisher"
	"github.com/shutthegoatup/herald/sms"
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
	kind   kind
}

// kind is what a Queue runs: each kind has its own runs, which the others find nothing of.
type kind int

const (
	attempts    kind = iota // a Client's attempts
	emails                  // a Mailer's sends
	emailEvents             // a Mailer's events
	texts                   // a Texter's sends
	textEvents              // a Texter's events
)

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

// Declare creates the queue and its dead-letter queue, or updates them, for the client's
// schedule. Run it after migrating drover, and again when the schedule changes.
func (q *Queue) Declare(ctx context.Context, c *publisher.Client) error {
	if q.kind != attempts {
		return errors.New("heralddrover: Declare is for a Queue from New")
	}
	return q.declare(ctx, c.MaxAttempts(), -1, 0)
}

// NewEmail returns a Queue for an email.Mailer's sends, as New does for a Client's
// attempts. Its queue defaults to "herald_email": a Client's and a Mailer's runs can't
// share one, since each finds nothing of the other's.
func NewEmail(d *drover.Client, cfg Config) *Queue {
	if cfg.Queue == "" {
		cfg.Queue = "herald_email"
	}
	q := New(d, cfg)
	q.kind = emails
	return q
}

// NewEmailEvents returns a Queue for an email.Mailer's events, its MailerConfig.EventQueue,
// whose workers are registered with Mailer.EventApplier. Its queue defaults to
// "herald_email_events".
func NewEmailEvents(d *drover.Client, cfg Config) *Queue {
	if cfg.Queue == "" {
		cfg.Queue = "herald_email_events"
	}
	q := New(d, cfg)
	q.kind = emailEvents
	return q
}

// DeclareEmailEvents creates or updates the queue and its dead-letter queue for a Mailer's
// events, on a Queue from NewEmailEvents.
func (q *Queue) DeclareEmailEvents(ctx context.Context) error {
	if q.kind != emailEvents {
		return errors.New("heralddrover: DeclareEmailEvents is for a Queue from NewEmailEvents")
	}
	// An event is applied once; only herald's faults and crashes run it again.
	return q.declare(ctx, 1, -1, 0)
}

// DeclareEmail creates or updates the queue and its dead-letter queue for a Mailer's
// sends, as Declare does for a Client's attempts, on a Queue from NewEmail. rateLimit and ratePeriod
// bound the sends that start across every worker, as the relay's own limit asks, such as
// 10 a second; rateLimit 0 is no limit. A held relay's waits count as starts.
func (q *Queue) DeclareEmail(ctx context.Context, m *email.Mailer, rateLimit int, ratePeriod time.Duration) error {
	if q.kind != emails {
		return errors.New("heralddrover: DeclareEmail is for a Queue from NewEmail")
	}
	if rateLimit <= 0 {
		rateLimit, ratePeriod = -1, 0
	}
	return q.declare(ctx, m.MaxAttempts(), rateLimit, ratePeriod)
}

// NewText returns a Queue for an sms.Texter's sends, as NewEmail does for a Mailer's.
// Its queue defaults to "herald_text".
func NewText(d *drover.Client, cfg Config) *Queue {
	if cfg.Queue == "" {
		cfg.Queue = "herald_text"
	}
	q := New(d, cfg)
	q.kind = texts
	return q
}

// NewTextEvents returns a Queue for an sms.Texter's events, its TexterConfig.EventQueue,
// whose workers are registered with Texter.EventApplier. Its queue defaults to
// "herald_text_events".
func NewTextEvents(d *drover.Client, cfg Config) *Queue {
	if cfg.Queue == "" {
		cfg.Queue = "herald_text_events"
	}
	q := New(d, cfg)
	q.kind = textEvents
	return q
}

// DeclareText creates or updates the queue and its dead-letter queue for a Texter's sends,
// as DeclareEmail does for a Mailer's, on a Queue from NewText. rateLimit and ratePeriod
// bound the sends that start across every worker, as the provider's own limit asks;
// rateLimit 0 is no limit. A held provider's waits count as starts.
func (q *Queue) DeclareText(ctx context.Context, t *sms.Texter, rateLimit int, ratePeriod time.Duration) error {
	if q.kind != texts {
		return errors.New("heralddrover: DeclareText is for a Queue from NewText")
	}
	if rateLimit <= 0 {
		rateLimit, ratePeriod = -1, 0
	}
	return q.declare(ctx, t.MaxAttempts(), rateLimit, ratePeriod)
}

// DeclareTextEvents creates or updates the queue and its dead-letter queue for a Texter's
// events, on a Queue from NewTextEvents.
func (q *Queue) DeclareTextEvents(ctx context.Context) error {
	if q.kind != textEvents {
		return errors.New("heralddrover: DeclareTextEvents is for a Queue from NewTextEvents")
	}
	return q.declare(ctx, 1, -1, 0)
}

func (q *Queue) declare(ctx context.Context, maxAttempts, rateLimit int, ratePeriod time.Duration) error {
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
	cfg := pinned(drover.QueueConfig{MaxAttempts: maxAttempts + crashAllowance, DeadLetter: q.abandoned()})
	cfg.RateLimit, cfg.RatePeriod = rateLimit, ratePeriod
	return q.drover.DeclareQueue(ctx, q.name, cfg)
}

// Register has the worker run d's attempts and abandon what drover gives up on. d is what
// the queue was declared for: a *publisher.Client, whose attempts need the worker on herald's
// database, or publisher.Via one in another process, for a worker that has no database, such
// as one on drover's HTTP transport; an *email.Mailer or an *sms.Texter; or the
// EventApplier of either.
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
