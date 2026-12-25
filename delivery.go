package herald

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/shutthegoatup/drover"

	"github.com/shutthegoatup/herald/internal/dbsqlc"
	"github.com/shutthegoatup/herald/webhooks"
)

// MessageID identifies a message. It is the webhook-id every endpoint receives the message
// with, on every attempt, so consumers can drop duplicates.
type MessageID string

// envelope is the payload the spec recommends.
type envelope struct {
	Type      string    `json:"type"`
	Timestamp time.Time `json:"timestamp"`
	Data      any       `json:"data"`
}

// job is a drover job's payload: one attempt at a delivery, herald's row for one message
// to one endpoint.
type job struct {
	Delivery uuid.UUID `json:"delivery"`
}

// Publish stores a message of the event type for the tenant and queues a delivery of it to
// each of the tenant's enabled endpoints that subscribe to the type, all in one
// transaction: the caller's, through With. data builds the payload, and is called only if
// one of the tenant's endpoints subscribes, enabled or not. If none does, nothing is
// stored and the id is empty: an endpoint that subscribes later can't be sent it. The
// message is kept for subscribers that are disabled, so it can be sent to them later.
func (c *Client) Publish(ctx context.Context, tenant Tenant, eventType EventType, data func() (any, error)) (MessageID, error) {
	if !tenant.valid() {
		return "", ErrInvalidTenant
	}
	if eventType == AllEvents || !eventType.valid() {
		return "", ErrInvalidEventType
	}
	var id MessageID
	err := c.inTx(ctx, func(tx pgx.Tx) error {
		subscribed, err := c.queries.SubscribedEndpoints(ctx, c.on(tx), dbsqlc.SubscribedEndpointsParams{
			Tenant: string(tenant), EventType: string(eventType), Now: c.clock(),
		})
		if err != nil || len(subscribed) == 0 {
			return err
		}
		payload, err := data()
		if err != nil {
			return err
		}
		at := subscribed[0].Now
		body, err := json.Marshal(envelope{Type: string(eventType), Timestamp: at, Data: payload})
		if err != nil {
			return fmt.Errorf("herald: encoding the message: %w", err)
		}
		id = MessageID("msg_" + uuid.NewV7().String())
		if err := c.queries.InsertMessage(ctx, c.on(tx), dbsqlc.InsertMessageParams{
			ID: string(id), Tenant: string(tenant), EventType: string(eventType), Body: body, CreatedAt: at,
		}); err != nil {
			return err
		}
		var deliveries, endpoints []uuid.UUID
		var jobs []drover.Message
		for _, e := range subscribed {
			if EndpointState(e.State) != EndpointEnabled {
				continue
			}
			d := uuid.NewV7()
			deliveries = append(deliveries, d)
			endpoints = append(endpoints, e.ID)
			jobs = append(jobs, drover.Message{Queue: c.queue, Data: job{Delivery: d}})
		}
		if len(jobs) == 0 {
			return nil
		}
		if err := c.queries.InsertDeliveries(ctx, c.on(tx), dbsqlc.InsertDeliveriesParams{
			Ids: deliveries, MessageID: string(id), EndpointIds: endpoints, CreatedAt: at,
		}); err != nil {
			return err
		}
		_, err = c.drover.With(tx).SendMany(ctx, jobs...)
		return err
	})
	if err != nil {
		return "", err
	}
	return id, nil
}

// crashAllowance is how many attempts drover may count as failed that herald didn't, such
// as a worker that died mid-attempt, before it gives up on the job. A delivery whose job
// drover gives up on is failed as abandoned, through the dead-letter queue.
const crashAllowance = 10

// abandonedQueue is the dead-letter queue of herald's queue.
func (c *Client) abandonedQueue() string { return c.queue + "_abandoned" }

// DeclareQueue creates herald's drover queues, or updates them. Migrate calls it; a host
// that applies Migrations itself calls it after.
func (c *Client) DeclareQueue(ctx context.Context) error {
	if err := c.drover.DeclareQueue(ctx, c.abandonedQueue(), drover.QueueConfig{}); err != nil {
		return err
	}
	// herald keeps the schedule; drover's own retries only catch attempts that never
	// reported back.
	return c.drover.DeclareQueue(ctx, c.queue, drover.QueueConfig{
		MaxAttempts: len(c.schedule()) + 1 + crashAllowance,
		DeadLetter:  c.abandonedQueue(),
	})
}

func (c *Client) schedule() []time.Duration {
	if c.retry.Schedule == nil {
		return webhooks.SpecSchedule()
	}
	return c.retry.Schedule
}

// Register has the worker make herald's attempts. The worker's transport must be a
// *drover.Client: attempts read and write herald's tables.
func (c *Client) Register(w *drover.Worker, opts ...drover.WorkOption) {
	drover.Work(w, c.queue, c.handle, opts...)
	drover.Work(w, c.abandonedQueue(), c.abandon)
}

const (
	// retryLater is how long an attempt that herald itself couldn't finish waits, so a
	// database or sealer outage costs the delivery none of its retries.
	retryLater = 30 * time.Second
	// maxUncounted bounds the times a job is given back uncounted, about an hour of
	// herald's waits; after that herald's errors count against drover's crash allowance,
	// so a fault that never clears can't keep a delivery queued for ever. It is a count
	// over the job's life (drover's claims less its failures), so it includes shutdowns
	// and early re-runs as well.
	maxUncounted = 120
	// recordTimeout bounds recording an attempt that was made. It doesn't end with the
	// handler's context: a record lost to shutdown would post the message again.
	recordTimeout = 15 * time.Second
	recordTries   = 3
)

func (c *Client) handle(ctx context.Context, j *drover.Job[job]) error {
	v, err := c.deliver(ctx, j.Data.Delivery)
	if err == nil {
		return v.result()
	}
	switch cause := context.Cause(ctx); {
	case errors.Is(cause, drover.ErrTimeLimit):
		return cause
	case errors.Is(cause, drover.ErrShutdown):
		return drover.Snooze(0)
	}
	if j.Attempt-j.Failures > maxUncounted {
		c.logger.ErrorContext(ctx, "herald: an attempt failed in herald, counting against drover", "delivery", j.Data.Delivery, "error", err)
		return err
	}
	c.logger.ErrorContext(ctx, "herald: an attempt will be made again", "delivery", j.Data.Delivery, "error", err)
	return drover.Snooze(retryLater)
}

// abandon fails a delivery whose job drover gave up on. Failing that, it waits, uncounted:
// this is the delivery's last job, and if it ran out the delivery would stay queued.
func (c *Client) abandon(ctx context.Context, j *drover.Job[job]) error {
	err := c.queries.AbandonDelivery(ctx, c.conn(), dbsqlc.AbandonDeliveryParams{ID: j.Data.Delivery, Now: c.clock()})
	if err != nil {
		c.logger.ErrorContext(ctx, "herald: failing an abandoned delivery will be tried again", "delivery", j.Data.Delivery, "error", err)
		return drover.Snooze(retryLater)
	}
	return nil
}

// verdict is how an attempt's job settles.
type verdict struct {
	kind  verdictKind
	wait  time.Duration
	cause error
}

type verdictKind int

// The zero verdict is none of these, so one left unset fails loudly instead of
// completing a job.
const (
	// done completes the job: the delivery needs nothing more from it.
	done verdictKind = iota + 1
	// retry fails the attempt and runs the job again after wait.
	retry
	// discard ends a delivery that failed for good.
	discard
	// snooze runs the job again after wait without counting an attempt.
	snooze
)

// result is the verdict as a drover handler's return value.
func (v verdict) result() error {
	switch v.kind {
	case done:
		return nil
	case retry:
		return drover.RetryAfter(v.wait, v.cause)
	case discard:
		return drover.Discard(v.cause)
	case snooze:
		return drover.Snooze(v.wait)
	default:
		return errUnsetVerdict
	}
}

var errUnsetVerdict = errors.New("herald: an attempt ended without a verdict")

// deliver makes one attempt at the delivery and says how its job settles, or returns an
// error if herald couldn't tell.
func (c *Client) deliver(ctx context.Context, id uuid.UUID) (verdict, error) {
	d, err := c.queries.DeliveryToAttempt(ctx, c.conn(), dbsqlc.DeliveryToAttemptParams{ID: id, Now: c.clock()})
	if errors.Is(err, pgx.ErrNoRows) {
		return verdict{kind: done}, nil // deleted with its endpoint or message
	}
	if err != nil {
		return verdict{}, err
	}
	if d.Status != dbsqlc.DeliveryStatusQueued {
		return verdict{kind: done}, nil // a re-run of a job already settled in herald
	}
	if wait := d.NextAttemptAt.Sub(d.Now); wait > 0 {
		return verdict{kind: snooze, wait: wait}, nil // drover re-ran it early, after a lost lease
	}
	if EndpointState(d.EndpointState) != EndpointEnabled {
		return c.record(ctx, id, d.Attempts, func(tx pgx.Tx, state EndpointState, now time.Time) (verdict, error) {
			if state == EndpointEnabled {
				return verdict{kind: snooze}, nil // enabled again since it was read: look again
			}
			return c.failDelivery(ctx, tx, id, d.Attempts, dbsqlc.DeliveryFailureEndpointDisabled, now, errEndpointDisabled)
		})
	}
	secrets, err := c.liveSecrets(ctx, c.conn(), SecretOwner{Tenant: Tenant(d.Tenant), Endpoint: EndpointID(d.EndpointID)})
	if err != nil {
		return verdict{}, err
	}
	res := c.sender.Send(ctx, webhooks.Endpoint{URL: d.Url, Secrets: secrets}, webhooks.Message{ID: d.MessageID, Body: d.Body})
	if res.Outcome == webhooks.Cancelled {
		return verdict{}, res.Err
	}
	a := attempt{
		delivery: id, endpoint: d.EndpointID, endpointSeen: d.EndpointRevision,
		n: d.Attempts + 1, started: d.Now, res: res,
	}
	return c.recordAttempt(ctx, a, d.Attempts)
}

var errEndpointDisabled = errors.New("herald: the endpoint was disabled")

// recordAttempt records an attempt that was made, trying a few times and outliving the
// handler's context, since an attempt not recorded is made again.
func (c *Client) recordAttempt(ctx context.Context, a attempt, seen int32) (verdict, error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), recordTimeout)
	defer cancel()
	for try := 1; ; try++ {
		v, err := c.record(ctx, a.delivery, seen, func(tx pgx.Tx, state EndpointState, now time.Time) (verdict, error) {
			return c.settle(ctx, tx, a, state, now)
		})
		if err == nil || try == recordTries {
			return v, err
		}
		select {
		case <-ctx.Done():
			return verdict{}, err
		case <-time.After(time.Duration(try) * time.Second):
		}
	}
}

// record runs fn in a transaction holding the delivery, if it is still queued with seen
// attempts, with its endpoint's state now. If it isn't, another run got there first, and
// the job runs again to see what that left: completing it here could strand a delivery
// the other run left queued.
func (c *Client) record(ctx context.Context, id uuid.UUID, seen int32, fn func(tx pgx.Tx, state EndpointState, now time.Time) (verdict, error)) (verdict, error) {
	v := verdict{kind: snooze}
	err := c.inTx(ctx, func(tx pgx.Tx) error {
		locked, err := c.queries.LockQueuedDelivery(ctx, c.on(tx), dbsqlc.LockQueuedDeliveryParams{ID: id, Attempts: seen, Now: c.clock()})
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		state, err := c.queries.LockEndpointState(ctx, c.on(tx), locked.EndpointID)
		if err != nil {
			return err
		}
		v, err = fn(tx, EndpointState(state), locked.Now)
		return err
	})
	if err != nil {
		return verdict{}, err
	}
	return v, nil
}

// attempt is one POST of a delivery, made and waiting to be recorded.
type attempt struct {
	delivery, endpoint uuid.UUID
	// endpointSeen is the endpoint's revision when the attempt read it.
	endpointSeen int64
	n            int32
	started      time.Time
	res          webhooks.Result
}

// settle records the attempt and its outcome, and says how the job settles. state is the
// endpoint's now, which a concurrent attempt or the application may have changed.
func (c *Client) settle(ctx context.Context, tx pgx.Tx, a attempt, state EndpointState, now time.Time) (verdict, error) {
	q := c.on(tx)
	if err := c.queries.InsertAttempt(ctx, q, dbsqlc.InsertAttemptParams{
		DeliveryID: a.delivery,
		N:          a.n,
		StartedAt:  a.started,
		Duration:   a.res.Duration,
		Outcome:    attemptOutcome(a.res.Outcome),
		HttpStatus: int32(a.res.Status), //nolint:gosec // an HTTP status
		Error:      errorText(a.res.Err),
	}); err != nil {
		return verdict{}, err
	}
	switch a.res.Outcome {
	case webhooks.Delivered:
		if err := c.queries.DeliveryDelivered(ctx, q, dbsqlc.DeliveryDeliveredParams{ID: a.delivery, Attempts: a.n, Now: &now}); err != nil {
			return verdict{}, err
		}
		return verdict{kind: done}, c.queries.EndpointSucceeded(ctx, q, dbsqlc.EndpointSucceededParams{ID: a.endpoint, Seen: a.endpointSeen})
	case webhooks.Refused:
		return c.failDelivery(ctx, tx, a.delivery, a.n, dbsqlc.DeliveryFailureRefused, now, a.res.Err)
	}
	if state != EndpointEnabled {
		return c.failDelivery(ctx, tx, a.delivery, a.n, dbsqlc.DeliveryFailureEndpointDisabled, now, a.res.Err)
	}
	switch a.res.Outcome {
	case webhooks.Gone:
		disabled, err := c.disable(ctx, tx, a, EndpointGone, now)
		if err != nil {
			return verdict{}, err
		}
		if disabled {
			return c.failDelivery(ctx, tx, a.delivery, a.n, dbsqlc.DeliveryFailureGone, now, a.res.Err)
		}
		// The endpoint changed or was disabled meanwhile: retry, and the next attempt sees
		// which.
		return c.retryLater(ctx, tx, a, now)
	}
	overdue, err := c.queries.EndpointFailing(ctx, q, dbsqlc.EndpointFailingParams{
		ID: a.endpoint, Seen: a.endpointSeen, Now: now, Quiet: c.quiet, DisableAfter: c.disableAfter,
	})
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return verdict{}, err
	}
	if overdue {
		// EndpointFailing found the endpoint unchanged and now holds it, so if this doesn't
		// disable it, a concurrent attempt has: the delivery fails either way.
		if _, err := c.disable(ctx, tx, a, EndpointFailed, now); err != nil {
			return verdict{}, err
		}
		return c.failDelivery(ctx, tx, a.delivery, a.n, dbsqlc.DeliveryFailureEndpointDisabled, now, a.res.Err)
	}
	return c.retryLater(ctx, tx, a, now)
}

// retryLater schedules the delivery's next attempt, or fails it once the schedule is spent.
func (c *Client) retryLater(ctx context.Context, tx pgx.Tx, a attempt, now time.Time) (verdict, error) {
	wait, ok := c.retry.Next(int(a.n), a.res.RetryAfter)
	if !ok {
		return c.failDelivery(ctx, tx, a.delivery, a.n, dbsqlc.DeliveryFailureExhausted, now, a.res.Err)
	}
	if err := c.queries.DeliveryRetrying(ctx, c.on(tx), dbsqlc.DeliveryRetryingParams{
		ID: a.delivery, Attempts: a.n, NextAttemptAt: now.Add(wait), Now: now,
	}); err != nil {
		return verdict{}, err
	}
	return verdict{kind: retry, wait: wait, cause: a.res.Err}, nil
}

func (c *Client) failDelivery(ctx context.Context, tx pgx.Tx, id uuid.UUID, attempts int32, f dbsqlc.DeliveryFailure, now time.Time, cause error) (verdict, error) {
	if err := c.queries.DeliveryFailed(ctx, c.on(tx), dbsqlc.DeliveryFailedParams{ID: id, Failure: &f, Attempts: attempts, Now: now}); err != nil {
		return verdict{}, err
	}
	return verdict{kind: discard, cause: fmt.Errorf("herald: delivery failed (%s): %w", f, cause)}, nil
}

// disable disables the attempt's endpoint for state, and tells OnDisabled, if the endpoint
// is still enabled and unchanged since the attempt read it.
func (c *Client) disable(ctx context.Context, tx pgx.Tx, a attempt, state EndpointState, now time.Time) (bool, error) {
	row, err := c.queries.DisableEndpointFor(ctx, c.on(tx), dbsqlc.DisableEndpointForParams{
		ID: a.endpoint, Seen: a.endpointSeen, State: dbsqlc.EndpointState(state), Now: now,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if c.hooks.OnDisabled != nil {
		if err := c.hooks.OnDisabled(ctx, tx, endpointFrom(row)); err != nil {
			return false, err
		}
	}
	return true, nil
}

func attemptOutcome(o webhooks.Outcome) dbsqlc.AttemptOutcome {
	switch o {
	case webhooks.Delivered:
		return dbsqlc.AttemptOutcomeDelivered
	case webhooks.Throttled:
		return dbsqlc.AttemptOutcomeThrottled
	case webhooks.Gone:
		return dbsqlc.AttemptOutcomeGone
	case webhooks.Refused:
		return dbsqlc.AttemptOutcomeRefused
	default:
		return dbsqlc.AttemptOutcomeFailed
	}
}

func errorText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}
