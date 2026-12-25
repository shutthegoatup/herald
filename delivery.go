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
// one of the tenant's endpoints subscribes, enabled or not; if none does, nothing is
// stored and the id is empty. The message is kept for subscribers that are disabled, so
// it can be sent to them later.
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

// crashAllowance is how many attempts drover may lose to expired leases, a worker that
// died mid-attempt, before it gives up on a delivery herald still has retries for.
const crashAllowance = 10

// DeclareQueue creates herald's drover queue, or updates it. Migrate calls it; a host that
// applies Migrations itself calls it after.
func (c *Client) DeclareQueue(ctx context.Context) error {
	schedule := c.retry.Schedule
	if schedule == nil {
		schedule = webhooks.SpecSchedule()
	}
	// herald keeps the schedule; drover's own retries only catch attempts that never
	// reported back.
	return c.drover.DeclareQueue(ctx, c.queue, drover.QueueConfig{
		MaxAttempts: len(schedule) + 1 + crashAllowance,
	})
}

// Register has the worker make herald's attempts. The worker's transport must be a
// *drover.Client: attempts read and write herald's tables.
func (c *Client) Register(w *drover.Worker, opts ...drover.WorkOption) {
	drover.Work(w, c.queue, c.handle, opts...)
}

// retryLater is how long an attempt that herald itself couldn't finish waits, so a
// database or sealer outage costs neither the delivery's retries nor drover's.
const retryLater = 30 * time.Second

func (c *Client) handle(ctx context.Context, j *drover.Job[job]) error {
	settle, err := c.deliver(ctx, j.Data.Delivery)
	if err == nil {
		return settle
	}
	if ctx.Err() != nil {
		return drover.Snooze(0)
	}
	c.logger.ErrorContext(ctx, "herald: an attempt will be made again", "delivery", j.Data.Delivery, "error", err)
	return drover.Snooze(retryLater)
}

// deliver makes one attempt at the delivery. It returns how the job settles, or an error
// if herald couldn't tell.
func (c *Client) deliver(ctx context.Context, id uuid.UUID) (settle, err error) {
	d, err := c.queries.DeliveryToAttempt(ctx, c.conn(), dbsqlc.DeliveryToAttemptParams{ID: id, Now: c.clock()})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil // deleted with its endpoint or message
	}
	if err != nil {
		return nil, err
	}
	if d.Status != dbsqlc.DeliveryStatusQueued {
		return nil, nil // a re-run of a job already settled in herald
	}
	if wait := d.NextAttemptAt.Sub(d.Now); wait > 0 {
		return drover.Snooze(wait), nil // drover re-ran it early, after a lost lease
	}
	if EndpointState(d.EndpointState) != EndpointEnabled {
		return c.record(ctx, id, d.Attempts, func(tx pgx.Tx, now time.Time) (settle, err error) {
			return c.failDelivery(ctx, tx, id, d.Attempts, dbsqlc.DeliveryFailureEndpointDisabled, now, errEndpointDisabled)
		})
	}
	secrets, err := c.liveSecrets(ctx, c.conn(), SecretOwner{Tenant: Tenant(d.Tenant), Endpoint: EndpointID(d.EndpointID)})
	if err != nil {
		return nil, err
	}
	res := c.sender.Send(ctx, webhooks.Endpoint{URL: d.Url, Secrets: secrets}, webhooks.Message{ID: d.MessageID, Body: d.Body})
	if res.Outcome == webhooks.Cancelled {
		return drover.Snooze(0), nil
	}
	a := attempt{delivery: id, endpoint: d.EndpointID, n: d.Attempts + 1, started: d.Now, res: res}
	return c.record(ctx, id, d.Attempts, func(tx pgx.Tx, now time.Time) (settle, err error) {
		return c.settle(ctx, tx, a, now)
	})
}

var errEndpointDisabled = errors.New("herald: the endpoint was disabled")

// record runs fn in a transaction holding the delivery, if it is still queued with seen
// attempts. A re-run that finds it otherwise leaves it: another run recorded first.
func (c *Client) record(ctx context.Context, id uuid.UUID, seen int32, fn func(tx pgx.Tx, now time.Time) (settle, err error)) (settle, err error) {
	err = c.inTx(ctx, func(tx pgx.Tx) error {
		locked, err := c.queries.LockQueuedDelivery(ctx, c.on(tx), dbsqlc.LockQueuedDeliveryParams{ID: id, Attempts: seen, Now: c.clock()})
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		settle, err = fn(tx, locked.Now)
		return err
	})
	if err != nil {
		return nil, err
	}
	return settle, nil
}

// attempt is one POST of a delivery, made and waiting to be recorded.
type attempt struct {
	delivery, endpoint uuid.UUID
	n                  int32
	started            time.Time
	res                webhooks.Result
}

// settle records the attempt and its outcome, and returns how the job settles.
func (c *Client) settle(ctx context.Context, tx pgx.Tx, a attempt, now time.Time) (settle, err error) {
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
		return nil, err
	}
	switch a.res.Outcome {
	case webhooks.Delivered:
		if err := c.queries.DeliveryDelivered(ctx, q, dbsqlc.DeliveryDeliveredParams{ID: a.delivery, Attempts: a.n, Now: &now}); err != nil {
			return nil, err
		}
		return nil, c.queries.EndpointSucceeded(ctx, q, a.endpoint)
	case webhooks.Gone:
		if err := c.disable(ctx, tx, a.endpoint, EndpointGone, now); err != nil {
			return nil, err
		}
		return c.failDelivery(ctx, tx, a.delivery, a.n, dbsqlc.DeliveryFailureGone, now, a.res.Err)
	case webhooks.Refused:
		return c.failDelivery(ctx, tx, a.delivery, a.n, dbsqlc.DeliveryFailureRefused, now, a.res.Err)
	}
	overdue, err := c.queries.EndpointFailing(ctx, q, dbsqlc.EndpointFailingParams{ID: a.endpoint, Now: now, DisableAfter: c.disableAfter})
	if err != nil {
		return nil, err
	}
	if overdue {
		if err := c.disable(ctx, tx, a.endpoint, EndpointFailed, now); err != nil {
			return nil, err
		}
		return c.failDelivery(ctx, tx, a.delivery, a.n, dbsqlc.DeliveryFailureEndpointDisabled, now, a.res.Err)
	}
	wait, ok := c.retry.Next(int(a.n), a.res.RetryAfter)
	if !ok {
		return c.failDelivery(ctx, tx, a.delivery, a.n, dbsqlc.DeliveryFailureExhausted, now, a.res.Err)
	}
	if err := c.queries.DeliveryRetrying(ctx, q, dbsqlc.DeliveryRetryingParams{
		ID: a.delivery, Attempts: a.n, NextAttemptAt: now.Add(wait), Now: now,
	}); err != nil {
		return nil, err
	}
	return drover.RetryAfter(wait, a.res.Err), nil
}

func (c *Client) failDelivery(ctx context.Context, tx pgx.Tx, id uuid.UUID, attempts int32, f dbsqlc.DeliveryFailure, now time.Time, cause error) (settle, err error) {
	if err := c.queries.DeliveryFailed(ctx, c.on(tx), dbsqlc.DeliveryFailedParams{ID: id, Failure: &f, Attempts: attempts, Now: now}); err != nil {
		return nil, err
	}
	return drover.Discard(fmt.Errorf("herald: delivery failed (%s): %w", f, cause)), nil
}

// disable disables the endpoint for state if it is still enabled, and tells OnDisabled.
func (c *Client) disable(ctx context.Context, tx pgx.Tx, endpoint uuid.UUID, state EndpointState, now time.Time) error {
	row, err := c.queries.DisableEndpointFor(ctx, c.on(tx), dbsqlc.DisableEndpointForParams{
		ID: endpoint, State: dbsqlc.EndpointState(state), Now: now,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil || c.hooks.OnDisabled == nil {
		return err
	}
	return c.hooks.OnDisabled(ctx, tx, endpointFrom(row))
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
