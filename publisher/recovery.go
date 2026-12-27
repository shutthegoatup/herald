package publisher

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"github.com/shutthegoatup/herald"
	"github.com/shutthegoatup/herald/internal/dbsqlc"
	"github.com/shutthegoatup/herald/internal/store"
)

// SendTest sends a test message of the event type to one of the tenant's endpoints, as an
// application's "send example" does: whatever the endpoint's state or subscriptions, once.
// It never retries, counts against the endpoint, or is recovered or replayed.
func (c *Client) SendTest(ctx context.Context, tenant herald.Tenant, endpoint EndpointID, eventType EventType, data any) (MessageID, error) {
	if !store.ValidTenant(tenant) {
		return "", herald.ErrNotFound
	}
	if eventType == AllEvents || !eventType.valid() {
		return "", ErrInvalidEventType
	}
	var id MessageID
	err := c.db.InTx(ctx, func(tx pgx.Tx) error {
		held, err := c.endpointHeld(ctx, tx, tenant, endpoint)
		if err != nil {
			return err
		}
		at := held.Now
		body, err := json.Marshal(envelope{Type: string(eventType), Timestamp: at, Data: data})
		if err != nil {
			return fmt.Errorf("herald: encoding the message: %w", err)
		}
		id = MessageID("msg_" + uuid.NewV7().String())
		if err := c.queries.InsertMessage(ctx, c.db.On(tx), dbsqlc.InsertMessageParams{
			ID: string(id), Tenant: string(tenant), EventType: string(eventType), Body: body, CreatedAt: at, Test: true,
		}); err != nil {
			return err
		}
		return c.queueDeliveries(ctx, tx, id, []uuid.UUID{uuid.UUID(endpoint)}, at)
	})
	if err != nil {
		return "", err
	}
	return id, nil
}

// Resend sends the message to the endpoint again, if its delivery there has ended,
// delivered or failed: on a new run, due now, with the retry schedule afresh. A message the
// endpoint was never sent returns ErrNotFound (ReplayMissing sends those), one still
// queued ErrDeliveryQueued, and one to an endpoint that isn't enabled
// ErrEndpointNotEnabled, unless it is a test message.
func (c *Client) Resend(ctx context.Context, tenant herald.Tenant, endpoint EndpointID, message MessageID) error {
	if !store.ValidTenant(tenant) {
		return herald.ErrNotFound
	}
	return c.db.InTx(ctx, func(tx pgx.Tx) error {
		d, err := c.queries.LockDeliveryOfTenant(ctx, c.db.On(tx), dbsqlc.LockDeliveryOfTenantParams{
			MessageID: string(message), EndpointID: uuid.UUID(endpoint), Tenant: string(tenant),
		})
		if errors.Is(err, pgx.ErrNoRows) {
			return herald.ErrNotFound
		}
		if err != nil {
			return err
		}
		if d.Status == dbsqlc.DeliveryStatusQueued {
			return ErrDeliveryQueued
		}
		held, err := c.endpointHeld(ctx, tx, tenant, endpoint)
		if err != nil {
			return err
		}
		if EndpointState(held.State) != EndpointEnabled && !d.Test {
			return ErrEndpointNotEnabled
		}
		return c.requeue(ctx, tx, []uuid.UUID{d.ID})
	})
}

// Recovered is what a batch of RecoverFailed or ReplayMissing queued.
type Recovered struct {
	// Queued counts the deliveries queued.
	Queued int
	// Next is the message to pass as RecoverQuery.After for the next batch, or empty
	// after the last.
	Next MessageID
}

// RecoverQuery selects a batch of RecoverFailed or ReplayMissing: messages published since
// Since, after the message After, in the order they were published.
type RecoverQuery struct {
	Since time.Time
	// After is the previous batch's Next; "" for the first.
	After MessageID
	// Limit is the most queued; 0 is 50.
	Limit int
}

// RecoverFailed sends the endpoint's failed deliveries of the messages q selects again, as
// Resend does, in batches. The endpoint must be enabled.
func (c *Client) RecoverFailed(ctx context.Context, tenant herald.Tenant, endpoint EndpointID, q RecoverQuery) (Recovered, error) {
	if !store.ValidTenant(tenant) {
		return Recovered{}, herald.ErrNotFound
	}
	limit, err := store.BatchSize(q.Limit)
	if err != nil {
		return Recovered{}, err
	}
	var out Recovered
	err = c.db.InTx(ctx, func(tx pgx.Tx) error {
		failed, err := c.queries.LockFailedDeliveries(ctx, c.db.On(tx), dbsqlc.LockFailedDeliveriesParams{
			EndpointID: uuid.UUID(endpoint), Tenant: string(tenant), Since: q.Since, After: string(q.After),
			Max: int32(limit + 1), //nolint:gosec // store.BatchSize bounds it+1
		})
		if err != nil {
			return err
		}
		if err := c.enabledHeld(ctx, tx, tenant, endpoint); err != nil {
			return err
		}
		if len(failed) > limit {
			failed = failed[:limit]
			out.Next = MessageID(failed[limit-1].MessageID)
		}
		ids := make([]uuid.UUID, len(failed))
		for i, f := range failed {
			ids[i] = f.ID
		}
		out.Queued = len(ids)
		return c.requeue(ctx, tx, ids)
	})
	if err != nil {
		return Recovered{}, err
	}
	return out, nil
}

// ReplayMissing sends the endpoint the messages q selects that it subscribes to and was
// never sent, such as those published while it was disabled, in batches. The endpoint must
// be enabled.
//
// It sees only committed messages. A publish in flight as the endpoint was enabled, which
// read it as disabled, commits a message it misses: run it again a little later with the
// same Since to find those. Enabling doesn't wait for them, so that it can't be held up
// by a busy tenant's publishes.
func (c *Client) ReplayMissing(ctx context.Context, tenant herald.Tenant, endpoint EndpointID, q RecoverQuery) (Recovered, error) {
	if !store.ValidTenant(tenant) {
		return Recovered{}, herald.ErrNotFound
	}
	limit, err := store.BatchSize(q.Limit)
	if err != nil {
		return Recovered{}, err
	}
	var out Recovered
	err = c.db.InTx(ctx, func(tx pgx.Tx) error {
		if err := c.enabledHeld(ctx, tx, tenant, endpoint); err != nil {
			return err
		}
		missing, err := c.queries.MissingMessages(ctx, c.db.On(tx), dbsqlc.MissingMessagesParams{
			EndpointID: uuid.UUID(endpoint), Tenant: string(tenant), Since: q.Since, After: string(q.After),
			Max: int32(limit + 1), //nolint:gosec // store.BatchSize bounds it+1
		})
		if err != nil {
			return err
		}
		if len(missing) > limit {
			missing = missing[:limit]
			out.Next = MessageID(missing[limit-1])
		}
		if len(missing) == 0 {
			return nil
		}
		ids, runs, messages := make([]uuid.UUID, len(missing)), make([]uuid.UUID, len(missing)), make([]string, len(missing))
		for i, m := range missing {
			ids[i], runs[i], messages[i] = uuid.NewV7(), uuid.NewV7(), m
		}
		// A concurrent replay or publish may have sent some meanwhile: queue only what
		// this one inserted.
		inserted, err := c.queries.InsertMissingDeliveries(ctx, c.db.On(tx), dbsqlc.InsertMissingDeliveriesParams{
			Ids: ids, RunIds: runs, MessageIds: messages, EndpointID: uuid.UUID(endpoint), Now: c.db.Clock(),
		})
		if err != nil {
			return err
		}
		out.Queued = len(inserted)
		if len(inserted) == 0 {
			return nil
		}
		return c.queue.Enqueue(ctx, tx, runsNow(inserted))
	})
	if err != nil {
		return Recovered{}, err
	}
	return out, nil
}

// requeue starts a new run of each delivery, which the caller holds.
func (c *Client) requeue(ctx context.Context, tx pgx.Tx, ids []uuid.UUID) error {
	return c.requeueSpread(ctx, tx, ids, 0, 0)
}

// requeueSpread is requeue, with the deliveries due after after and over spread.
func (c *Client) requeueSpread(ctx context.Context, tx pgx.Tx, ids []uuid.UUID, after, spread time.Duration) error {
	if len(ids) == 0 {
		return nil
	}
	runs := make([]uuid.UUID, len(ids))
	for i := range ids {
		runs[i] = uuid.NewV7()
	}
	due, err := c.queries.RequeueDeliveries(ctx, c.db.On(tx), dbsqlc.RequeueDeliveriesParams{Ids: ids, RunIds: runs, Now: c.db.Clock(), After: after, Spread: spread})
	if err != nil {
		return err
	}
	queued := make([]herald.Run, len(due))
	for i, d := range due {
		queued[i] = herald.Run{ID: herald.RunID(d.RunID)}
		// Zero for one due now: a queue such as River holds any run given a time for its
		// scheduler, even one already past.
		if after > 0 || spread > 0 {
			queued[i].At = d.NextAttemptAt
		}
	}
	return c.queue.Enqueue(ctx, tx, queued)
}

// endpointHeld returns the tenant's endpoint's state and the time, holding the endpoint
// from deletion until tx ends.
func (c *Client) endpointHeld(ctx context.Context, tx pgx.Tx, tenant herald.Tenant, id EndpointID) (dbsqlc.EndpointStateSharedRow, error) {
	held, err := c.queries.EndpointStateShared(ctx, c.db.On(tx), dbsqlc.EndpointStateSharedParams{ID: uuid.UUID(id), Tenant: string(tenant), Now: c.db.Clock()})
	if errors.Is(err, pgx.ErrNoRows) {
		return held, herald.ErrNotFound
	}
	return held, err
}

func (c *Client) enabledHeld(ctx context.Context, tx pgx.Tx, tenant herald.Tenant, id EndpointID) error {
	held, err := c.endpointHeld(ctx, tx, tenant, id)
	if err != nil {
		return err
	}
	if EndpointState(held.State) != EndpointEnabled {
		return ErrEndpointNotEnabled
	}
	return nil
}
