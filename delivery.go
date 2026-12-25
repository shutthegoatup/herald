package herald

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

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
		var endpoints []uuid.UUID
		for _, e := range subscribed {
			if EndpointState(e.State) == EndpointEnabled {
				endpoints = append(endpoints, e.ID)
			}
		}
		return c.queueDeliveries(ctx, tx, id, endpoints, at)
	})
	if err != nil {
		return "", err
	}
	return id, nil
}

const (
	// recordTimeout bounds recording an attempt that was made. It doesn't end with the
	// run's context: a record lost to shutdown would post the message again.
	recordTimeout = 15 * time.Second
	recordTries   = 3
)

// queueDeliveries inserts a delivery of the message to each endpoint, and queues its run.
func (c *Client) queueDeliveries(ctx context.Context, tx pgx.Tx, message MessageID, endpoints []uuid.UUID, at time.Time) error {
	if len(endpoints) == 0 {
		return nil
	}
	ids, runs := make([]uuid.UUID, len(endpoints)), make([]uuid.UUID, len(endpoints))
	for i := range endpoints {
		ids[i], runs[i] = uuid.NewV7(), uuid.NewV7()
	}
	if err := c.queries.InsertDeliveries(ctx, c.on(tx), dbsqlc.InsertDeliveriesParams{
		Ids: ids, RunIds: runs, MessageID: string(message), EndpointIds: endpoints, CreatedAt: at,
	}); err != nil {
		return err
	}
	return c.queue.Enqueue(ctx, tx, runIDs(runs))
}

func runIDs(ids []uuid.UUID) []RunID {
	out := make([]RunID, len(ids))
	for i, id := range ids {
		out[i] = RunID(id)
	}
	return out
}

// Attempt makes the run's attempt at its delivery, if it is due and still wanted, records
// it, and says what the queue does next. An error is herald's own: see FaultWait.
func (c *Client) Attempt(ctx context.Context, run RunID) (Next, error) {
	return c.deliver(ctx, run)
}

// Abandon fails the runs' deliveries as abandoned, those still queued on those runs: their
// queue gave up on them. A queue calls it for each run it gives up on; a delivery that is
// no longer queued, or was sent again since, is left alone, so calling it again is
// harmless.
func (c *Client) Abandon(ctx context.Context, runs ...RunID) error {
	if len(runs) == 0 {
		return nil
	}
	ids := make([]uuid.UUID, len(runs))
	for i, r := range runs {
		ids[i] = uuid.UUID(r)
	}
	return c.queries.AbandonDeliveries(ctx, c.conn(), dbsqlc.AbandonDeliveriesParams{RunIds: ids, Now: c.clock()})
}

// MaxAttempts is the most attempts one run of a delivery makes: the first and its retries.
// A delivery sent again starts a new run.
func (c *Client) MaxAttempts() int {
	if c.retry.Schedule == nil {
		return len(webhooks.SpecSchedule()) + 1
	}
	return len(c.retry.Schedule) + 1
}

// deliver makes the run's attempt at its delivery and says what the run does next, or
// returns an error if herald couldn't tell.
func (c *Client) deliver(ctx context.Context, run RunID) (Next, error) {
	d, err := c.queries.DeliveryToAttempt(ctx, c.conn(), dbsqlc.DeliveryToAttemptParams{RunID: uuid.UUID(run), Now: c.clock()})
	if errors.Is(err, pgx.ErrNoRows) {
		return Next{Kind: Done}, nil // sent again since, or deleted with its endpoint or message
	}
	if err != nil {
		return Next{}, err
	}
	if d.Status != dbsqlc.DeliveryStatusQueued {
		return Next{Kind: Done}, nil // a re-run of a delivery already settled
	}
	if wait := d.NextAttemptAt.Sub(d.Now); wait > 0 {
		return Next{Kind: Wait, After: wait}, nil // run early, as after a lost lease
	}
	id := d.ID
	if EndpointState(d.EndpointState) != EndpointEnabled && !d.Test {
		return c.record(ctx, id, run, d.Attempts, func(tx pgx.Tx, state EndpointState, now time.Time) (Next, error) {
			if state == EndpointEnabled {
				return Next{Kind: Wait}, nil // enabled again since it was read: look again
			}
			return c.failDelivery(ctx, tx, id, d.Attempts, dbsqlc.DeliveryFailureEndpointDisabled, now, errEndpointDisabled)
		})
	}
	secrets, err := c.liveSecrets(ctx, c.conn(), SecretOwner{Tenant: Tenant(d.Tenant), Endpoint: EndpointID(d.EndpointID)})
	if err != nil {
		return Next{}, err
	}
	res := c.sender.Send(ctx, webhooks.Endpoint{URL: d.Url, Secrets: secrets}, webhooks.Message{ID: d.MessageID, Body: d.Body})
	if res.Outcome == webhooks.Cancelled {
		return Next{}, res.Err
	}
	a := attempt{
		delivery: id, run: run, endpoint: d.EndpointID, endpointSeen: d.EndpointRevision,
		n: d.Attempts + 1, roundBase: d.RoundBase, test: d.Test, started: d.Now, res: res,
	}
	return c.recordAttempt(ctx, a, d.Attempts)
}

var errEndpointDisabled = errors.New("herald: the endpoint was disabled")

// recordAttempt records an attempt that was made, trying a few times and outliving the
// run's context, since an attempt not recorded is made again.
func (c *Client) recordAttempt(ctx context.Context, a attempt, seen int32) (Next, error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), recordTimeout)
	defer cancel()
	for try := 1; ; try++ {
		v, err := c.record(ctx, a.delivery, a.run, seen, func(tx pgx.Tx, state EndpointState, now time.Time) (Next, error) {
			return c.settle(ctx, tx, a, state, now)
		})
		if err == nil || try == recordTries {
			return v, err
		}
		select {
		case <-ctx.Done():
			return Next{}, err
		case <-time.After(time.Duration(try) * time.Second):
		}
	}
}

// record runs fn in a transaction holding the delivery, if it is still queued on the run
// with seen attempts, with its endpoint's state now. If it isn't, another run got there first, and
// this one runs again to see what that left: ending it here could strand a delivery the
// other run left queued.
func (c *Client) record(ctx context.Context, id uuid.UUID, run RunID, seen int32, fn func(tx pgx.Tx, state EndpointState, now time.Time) (Next, error)) (Next, error) {
	v := Next{Kind: Wait}
	err := c.inTx(ctx, func(tx pgx.Tx) error {
		locked, err := c.queries.LockQueuedDelivery(ctx, c.on(tx), dbsqlc.LockQueuedDeliveryParams{ID: id, RunID: uuid.UUID(run), Attempts: seen, Now: c.clock()})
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
		return Next{}, err
	}
	return v, nil
}

// attempt is one POST of a delivery, made and waiting to be recorded.
type attempt struct {
	delivery, endpoint uuid.UUID
	run                RunID
	// endpointSeen is the endpoint's revision when the attempt read it.
	endpointSeen int64
	n            int32
	// roundBase is the attempts made before this run of retries began.
	roundBase int32
	// test is a test message's attempt: made once, whatever the endpoint's state, and
	// never counted against it.
	test    bool
	started time.Time
	res     webhooks.Result
}

// settle records the attempt and its outcome, and says what the run does next. state is the
// endpoint's now, which a concurrent attempt or the application may have changed.
func (c *Client) settle(ctx context.Context, tx pgx.Tx, a attempt, state EndpointState, now time.Time) (Next, error) {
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
		return Next{}, err
	}
	if a.test {
		return c.settleTest(ctx, tx, a, now)
	}
	switch a.res.Outcome {
	case webhooks.Delivered:
		if err := c.queries.DeliveryDelivered(ctx, q, dbsqlc.DeliveryDeliveredParams{ID: a.delivery, Attempts: a.n, Now: &now}); err != nil {
			return Next{}, err
		}
		return Next{Kind: Done}, c.queries.EndpointSucceeded(ctx, q, dbsqlc.EndpointSucceededParams{ID: a.endpoint, Seen: a.endpointSeen})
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
			return Next{}, err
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
		return Next{}, err
	}
	if overdue {
		// EndpointFailing found the endpoint unchanged and now holds it, so if this doesn't
		// disable it, a concurrent attempt has: the delivery fails either way.
		if _, err := c.disable(ctx, tx, a, EndpointFailed, now); err != nil {
			return Next{}, err
		}
		return c.failDelivery(ctx, tx, a.delivery, a.n, dbsqlc.DeliveryFailureEndpointDisabled, now, a.res.Err)
	}
	return c.retryLater(ctx, tx, a, now)
}

// retryLater schedules the delivery's next attempt, or fails it once the schedule is spent.
func (c *Client) retryLater(ctx context.Context, tx pgx.Tx, a attempt, now time.Time) (Next, error) {
	wait, ok := c.retry.Next(int(a.n-a.roundBase), a.res.RetryAfter)
	if !ok {
		return c.failDelivery(ctx, tx, a.delivery, a.n, dbsqlc.DeliveryFailureExhausted, now, a.res.Err)
	}
	if err := c.queries.DeliveryRetrying(ctx, c.on(tx), dbsqlc.DeliveryRetryingParams{
		ID: a.delivery, Attempts: a.n, NextAttemptAt: now.Add(wait), Now: now,
	}); err != nil {
		return Next{}, err
	}
	return Next{Kind: Retry, After: wait, Err: a.res.Err}, nil
}

// settleTest ends a test message's delivery on its only attempt, leaving the endpoint as
// it was.
func (c *Client) settleTest(ctx context.Context, tx pgx.Tx, a attempt, now time.Time) (Next, error) {
	failure := dbsqlc.DeliveryFailureExhausted
	switch a.res.Outcome {
	case webhooks.Delivered:
		return Next{Kind: Done}, c.queries.DeliveryDelivered(ctx, c.on(tx), dbsqlc.DeliveryDeliveredParams{ID: a.delivery, Attempts: a.n, Now: &now})
	case webhooks.Refused:
		failure = dbsqlc.DeliveryFailureRefused
	case webhooks.Gone:
		failure = dbsqlc.DeliveryFailureGone
	}
	return c.failDelivery(ctx, tx, a.delivery, a.n, failure, now, a.res.Err)
}

func (c *Client) failDelivery(ctx context.Context, tx pgx.Tx, id uuid.UUID, attempts int32, f dbsqlc.DeliveryFailure, now time.Time, cause error) (Next, error) {
	if err := c.queries.DeliveryFailed(ctx, c.on(tx), dbsqlc.DeliveryFailedParams{ID: id, Failure: &f, Attempts: attempts, Now: now}); err != nil {
		return Next{}, err
	}
	return Next{Kind: Done, Err: fmt.Errorf("herald: delivery failed (%s): %w", f, cause)}, nil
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
