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
)

// SendTest sends a test message of the event type to one of the tenant's endpoints, as an
// application's "send example" does: whatever the endpoint's state or subscriptions, once.
// It never retries, counts against the endpoint, or is recovered or replayed.
func (c *Client) SendTest(ctx context.Context, tenant Tenant, endpoint EndpointID, eventType EventType, data any) (MessageID, error) {
	if !tenant.valid() {
		return "", ErrNotFound
	}
	if eventType == AllEvents || !eventType.valid() {
		return "", ErrInvalidEventType
	}
	var id MessageID
	err := c.inTx(ctx, func(tx pgx.Tx) error {
		if _, err := c.endpointHeld(ctx, tx, tenant, endpoint); err != nil {
			return err
		}
		at, err := c.statementTime(ctx, tx)
		if err != nil {
			return err
		}
		body, err := json.Marshal(envelope{Type: string(eventType), Timestamp: at, Data: data})
		if err != nil {
			return fmt.Errorf("herald: encoding the message: %w", err)
		}
		id = MessageID("msg_" + uuid.NewV7().String())
		if err := c.queries.InsertMessage(ctx, c.on(tx), dbsqlc.InsertMessageParams{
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

// Resend sends a delivery that has ended, delivered or failed, again: on a new run, due
// now, with the retry schedule afresh. A delivery still queued returns ErrDeliveryQueued,
// and one to an endpoint that isn't enabled ErrEndpointNotEnabled, unless it is a test
// message's.
func (c *Client) Resend(ctx context.Context, tenant Tenant, delivery DeliveryID) error {
	if !tenant.valid() {
		return ErrNotFound
	}
	return c.inTx(ctx, func(tx pgx.Tx) error {
		d, err := c.queries.LockDeliveryOfTenant(ctx, c.on(tx), dbsqlc.LockDeliveryOfTenantParams{ID: uuid.UUID(delivery), Tenant: string(tenant)})
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		if d.Status == dbsqlc.DeliveryStatusQueued {
			return ErrDeliveryQueued
		}
		state, err := c.endpointHeld(ctx, tx, tenant, EndpointID(d.EndpointID))
		if err != nil {
			return err
		}
		if state != EndpointEnabled && !d.Test {
			return ErrEndpointNotEnabled
		}
		return c.requeue(ctx, tx, []uuid.UUID{uuid.UUID(delivery)})
	})
}

// Recovered is how much a call to RecoverFailed or ReplayMissing queued.
type Recovered struct {
	// Queued counts the deliveries queued.
	Queued int
	// More says whether more remain: call again for the next batch.
	More bool
}

// RecoverFailed sends the endpoint's failed deliveries since the time given again, oldest
// first, up to limit of them (0 is 50), as Resend does. The endpoint must be enabled.
func (c *Client) RecoverFailed(ctx context.Context, tenant Tenant, endpoint EndpointID, since time.Time, limit int) (Recovered, error) {
	limit, err := batch(tenant, limit)
	if err != nil {
		return Recovered{}, err
	}
	var out Recovered
	err = c.inTx(ctx, func(tx pgx.Tx) error {
		ids, err := c.queries.LockFailedDeliveries(ctx, c.on(tx), dbsqlc.LockFailedDeliveriesParams{
			EndpointID: uuid.UUID(endpoint), Tenant: string(tenant), Since: since, Max: int32(limit + 1), //nolint:gosec // at most maxListLimit+1
		})
		if err != nil {
			return err
		}
		if err := c.enabledHeld(ctx, tx, tenant, endpoint); err != nil {
			return err
		}
		if len(ids) > limit {
			ids, out.More = ids[:limit], true
		}
		out.Queued = len(ids)
		return c.requeue(ctx, tx, ids)
	})
	if err != nil {
		return Recovered{}, err
	}
	return out, nil
}

// ReplayMissing sends the endpoint the tenant's messages since the time given that it
// subscribes to and was never sent, such as those published while it was disabled, oldest
// first, up to limit of them (0 is 50). The endpoint must be enabled.
func (c *Client) ReplayMissing(ctx context.Context, tenant Tenant, endpoint EndpointID, since time.Time, limit int) (Recovered, error) {
	limit, err := batch(tenant, limit)
	if err != nil {
		return Recovered{}, err
	}
	var out Recovered
	err = c.inTx(ctx, func(tx pgx.Tx) error {
		if err := c.enabledHeld(ctx, tx, tenant, endpoint); err != nil {
			return err
		}
		missing, err := c.queries.MissingMessages(ctx, c.on(tx), dbsqlc.MissingMessagesParams{
			EndpointID: uuid.UUID(endpoint), Tenant: string(tenant), Since: since, Max: int32(limit + 1), //nolint:gosec // at most maxListLimit+1
		})
		if err != nil {
			return err
		}
		if len(missing) > limit {
			missing, out.More = missing[:limit], true
		}
		if len(missing) == 0 {
			return nil
		}
		ids, runs, messages := make([]uuid.UUID, len(missing)), make([]uuid.UUID, len(missing)), make([]string, len(missing))
		for i, m := range missing {
			ids[i], runs[i], messages[i] = uuid.NewV7(), uuid.NewV7(), m.ID
		}
		// A concurrent replay or publish may have sent some meanwhile: queue only what
		// this one inserted.
		inserted, err := c.queries.InsertMissingDeliveries(ctx, c.on(tx), dbsqlc.InsertMissingDeliveriesParams{
			Ids: ids, RunIds: runs, MessageIds: messages, EndpointID: uuid.UUID(endpoint), Now: c.clock(),
		})
		if err != nil {
			return err
		}
		out.Queued = len(inserted)
		if len(inserted) == 0 {
			return nil
		}
		return c.queue.Enqueue(ctx, tx, runIDs(inserted))
	})
	if err != nil {
		return Recovered{}, err
	}
	return out, nil
}

func batch(tenant Tenant, limit int) (int, error) {
	if !tenant.valid() {
		return 0, ErrNotFound
	}
	if limit < 0 || limit > maxListLimit {
		return 0, ErrInvalidLimit
	}
	if limit == 0 {
		return defaultListLimit, nil
	}
	return limit, nil
}

// requeue starts a new run of each delivery, which the caller holds.
func (c *Client) requeue(ctx context.Context, tx pgx.Tx, ids []uuid.UUID) error {
	if len(ids) == 0 {
		return nil
	}
	runs := make([]uuid.UUID, len(ids))
	for i := range ids {
		runs[i] = uuid.NewV7()
	}
	if err := c.queries.RequeueDeliveries(ctx, c.on(tx), dbsqlc.RequeueDeliveriesParams{Ids: ids, RunIds: runs, Now: c.clock()}); err != nil {
		return err
	}
	return c.queue.Enqueue(ctx, tx, runIDs(runs))
}

// endpointHeld returns the tenant's endpoint's state, holding it from deletion until tx
// ends.
func (c *Client) endpointHeld(ctx context.Context, tx pgx.Tx, tenant Tenant, id EndpointID) (EndpointState, error) {
	state, err := c.queries.EndpointStateShared(ctx, c.on(tx), dbsqlc.EndpointStateSharedParams{ID: uuid.UUID(id), Tenant: string(tenant)})
	if errors.Is(err, pgx.ErrNoRows) {
		return "", ErrNotFound
	}
	return EndpointState(state), err
}

func (c *Client) enabledHeld(ctx context.Context, tx pgx.Tx, tenant Tenant, id EndpointID) error {
	state, err := c.endpointHeld(ctx, tx, tenant, id)
	if err != nil {
		return err
	}
	if state != EndpointEnabled {
		return ErrEndpointNotEnabled
	}
	return nil
}

// statementTime is the time statements see: the client's clock, or the database's.
func (c *Client) statementTime(ctx context.Context, tx pgx.Tx) (time.Time, error) {
	if t := c.clock(); t != nil {
		return *t, nil
	}
	var t time.Time
	err := tx.QueryRow(ctx, "SELECT statement_timestamp()").Scan(&t)
	return t, err
}
