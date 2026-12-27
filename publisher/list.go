package publisher

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"github.com/shutthegoatup/herald"
	"github.com/shutthegoatup/herald/internal/dbsqlc"
	"github.com/shutthegoatup/herald/internal/store"
	"github.com/shutthegoatup/herald/webhooks"
)

// DeliveryID identifies a delivery: one message to one endpoint. Its text form is a UUID.
type DeliveryID uuid.UUID

// ParseDeliveryID parses the text form of a DeliveryID.
func ParseDeliveryID(s string) (DeliveryID, error) {
	id, err := uuid.Parse(s)
	if err != nil {
		return DeliveryID{}, fmt.Errorf("%w: %w", herald.ErrInvalidID, err)
	}
	return DeliveryID(id), nil
}

func (id DeliveryID) String() string { return uuid.UUID(id).String() }

func (id DeliveryID) MarshalText() ([]byte, error) { return uuid.UUID(id).MarshalText() }

func (id *DeliveryID) UnmarshalText(b []byte) error {
	if err := (*uuid.UUID)(id).UnmarshalText(b); err != nil {
		return fmt.Errorf("%w: %w", herald.ErrInvalidID, err)
	}
	return nil
}

// DeliveryStatus is where a delivery stands.
type DeliveryStatus string

const (
	// DeliveryQueued is a delivery still to be made, or being made.
	DeliveryQueued DeliveryStatus = DeliveryStatus(dbsqlc.DeliveryStatusQueued)
	// DeliveryDelivered is a delivery the endpoint accepted.
	DeliveryDelivered DeliveryStatus = DeliveryStatus(dbsqlc.DeliveryStatusDelivered)
	// DeliveryFailed is a delivery that ended without being accepted. Its Failure says why.
	DeliveryFailed DeliveryStatus = DeliveryStatus(dbsqlc.DeliveryStatusFailed)
)

func (s DeliveryStatus) valid() bool {
	return s == DeliveryQueued || s == DeliveryDelivered || s == DeliveryFailed
}

// DeliveryFailure is why a delivery failed.
type DeliveryFailure string

const (
	// DeliveryFailureExhausted is a delivery whose attempts all failed.
	DeliveryFailureExhausted DeliveryFailure = DeliveryFailure(dbsqlc.DeliveryFailureExhausted)
	// DeliveryFailureRefused is a delivery the Sender wouldn't make, such as to a private
	// address.
	DeliveryFailureRefused DeliveryFailure = DeliveryFailure(dbsqlc.DeliveryFailureRefused)
	// DeliveryFailureGone is a delivery the endpoint answered 410 Gone.
	DeliveryFailureGone DeliveryFailure = DeliveryFailure(dbsqlc.DeliveryFailureGone)
	// DeliveryFailureEndpointDisabled is a delivery to an endpoint disabled before it was
	// made.
	DeliveryFailureEndpointDisabled DeliveryFailure = DeliveryFailure(dbsqlc.DeliveryFailureEndpointDisabled)
	// DeliveryFailureAbandoned is a delivery herald gave up on through no fault of its
	// endpoint's: its own faults held it up for Config.FaultLimit, or its queue gave up on
	// a worker that kept dying.
	DeliveryFailureAbandoned DeliveryFailure = DeliveryFailure(dbsqlc.DeliveryFailureAbandoned)
	// DeliveryFailureUnwanted is a delivery Hooks.StillWanted said was no longer wanted.
	DeliveryFailureUnwanted DeliveryFailure = DeliveryFailure(dbsqlc.DeliveryFailureUnwanted)
)

// Delivery is a message's delivery to one endpoint.
type Delivery struct {
	ID        DeliveryID
	Message   MessageID
	Endpoint  EndpointID
	EventType EventType
	// Test is a test message's delivery, sent with SendTest.
	Test   bool
	Status DeliveryStatus
	// Failure says why a failed delivery failed; "" for one that hasn't.
	Failure DeliveryFailure
	// Attempts counts the attempts made, over every run.
	Attempts int
	// NextAttemptAt is when a queued delivery is next attempted; zero for one that isn't
	// queued.
	NextAttemptAt time.Time
	// DeliveredAt is when the endpoint accepted it; zero if it hasn't.
	DeliveredAt time.Time
	CreatedAt   time.Time
	// Body is the message as the endpoint receives it.
	Body []byte
	// Last is the latest attempt; nil before the first.
	Last *Attempt
}

// Attempt is one POST of a delivery.
type Attempt struct {
	// N numbers the delivery's attempts from 1, over every run.
	N         int
	StartedAt time.Time
	Duration  time.Duration
	Outcome   webhooks.Outcome
	// Status is the answer's HTTP status; 0 when there was none.
	Status int
	// Error says why it failed; "" when it didn't.
	Error string
	// Body is the start of the answer's body, as much as the Sender kept.
	Body []byte
}

// DeliveryQuery selects a page of an endpoint's deliveries, newest first.
type DeliveryQuery struct {
	// Status, if set, keeps only deliveries in it.
	Status DeliveryStatus
	// Before is the last message of the previous page; "" for the first.
	Before MessageID
	// Limit is the most returned; 0 is 50.
	Limit int
}

// AttemptQuery selects a page of a delivery's attempts, newest first.
type AttemptQuery struct {
	// Before is the last attempt's N of the previous page; 0 for the first.
	Before int
	// Limit is the most returned; 0 is 50.
	Limit int
}

// ErrInvalidStatus is the error of a DeliveryQuery whose Status is none of herald's.
var ErrInvalidStatus = errors.New("herald: not a delivery status")

// ListDeliveries returns a page of the tenant's endpoint's deliveries, newest first, each
// with its latest attempt.
func (c *Client) ListDeliveries(ctx context.Context, tenant herald.Tenant, endpoint EndpointID, q DeliveryQuery) ([]Delivery, error) {
	if !store.ValidTenant(tenant) {
		return nil, herald.ErrNotFound
	}
	limit, err := store.BatchSize(q.Limit)
	if err != nil {
		return nil, err
	}
	most := int32(limit) //nolint:gosec // store.BatchSize bounds it
	var rows []dbsqlc.GetDeliveryRow
	switch {
	case q.Status == "":
		got, err := c.queries.ListDeliveries(ctx, c.db.Conn(), dbsqlc.ListDeliveriesParams{
			EndpointID: uuid.UUID(endpoint), Tenant: string(tenant), Before: string(q.Before), Max: most,
		})
		if err != nil {
			return nil, err
		}
		for _, r := range got {
			rows = append(rows, dbsqlc.GetDeliveryRow(r))
		}
	case q.Status.valid():
		got, err := c.queries.ListDeliveriesOf(ctx, c.db.Conn(), dbsqlc.ListDeliveriesOfParams{
			EndpointID: uuid.UUID(endpoint), Tenant: string(tenant), Status: dbsqlc.DeliveryStatus(q.Status),
			Before: string(q.Before), Max: most,
		})
		if err != nil {
			return nil, err
		}
		for _, r := range got {
			rows = append(rows, dbsqlc.GetDeliveryRow(r))
		}
	default:
		return nil, ErrInvalidStatus
	}
	if len(rows) == 0 {
		// None, or no such endpoint: say which.
		return nil, c.endpointExists(ctx, tenant, endpoint)
	}
	out := make([]Delivery, len(rows))
	for i, r := range rows {
		out[i] = deliveryFrom(r)
	}
	return out, nil
}

// GetDelivery returns the tenant's message's delivery to the endpoint, with its latest
// attempt.
func (c *Client) GetDelivery(ctx context.Context, tenant herald.Tenant, endpoint EndpointID, message MessageID) (Delivery, error) {
	if !store.ValidTenant(tenant) {
		return Delivery{}, herald.ErrNotFound
	}
	row, err := c.queries.GetDelivery(ctx, c.db.Conn(), dbsqlc.GetDeliveryParams{
		EndpointID: uuid.UUID(endpoint), MessageID: string(message), Tenant: string(tenant),
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return Delivery{}, herald.ErrNotFound
	}
	if err != nil {
		return Delivery{}, err
	}
	return deliveryFrom(row), nil
}

// ListAttempts returns a page of the delivery's attempts, newest first.
func (c *Client) ListAttempts(ctx context.Context, tenant herald.Tenant, endpoint EndpointID, message MessageID, q AttemptQuery) ([]Attempt, error) {
	if !store.ValidTenant(tenant) {
		return nil, herald.ErrNotFound
	}
	limit, err := store.BatchSize(q.Limit)
	if err != nil {
		return nil, err
	}
	if q.Before < 0 || q.Before > math.MaxInt32 {
		return nil, fmt.Errorf("herald: attempts before %d", q.Before)
	}
	id, err := c.queries.DeliveryOfTenant(ctx, c.db.Conn(), dbsqlc.DeliveryOfTenantParams{
		EndpointID: uuid.UUID(endpoint), MessageID: string(message), Tenant: string(tenant),
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, herald.ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	rows, err := c.queries.ListAttempts(ctx, c.db.Conn(), dbsqlc.ListAttemptsParams{
		DeliveryID: id, Before: int32(q.Before), Max: int32(limit), //nolint:gosec // both bounded above
	})
	if err != nil {
		return nil, err
	}
	out := make([]Attempt, len(rows))
	for i, r := range rows {
		out[i] = Attempt{
			N: int(r.N), StartedAt: r.StartedAt, Duration: r.Duration, Outcome: outcomeOf(r.Outcome),
			Status: int(r.HttpStatus), Error: r.Error, Body: bodyOrNil(r.Body),
		}
	}
	return out, nil
}

// endpointExists is nil if the tenant has the endpoint, else ErrNotFound.
func (c *Client) endpointExists(ctx context.Context, tenant herald.Tenant, endpoint EndpointID) error {
	ok, err := c.queries.EndpointOfTenant(ctx, c.db.Conn(), dbsqlc.EndpointOfTenantParams{ID: uuid.UUID(endpoint), Tenant: string(tenant)})
	if err != nil {
		return err
	}
	if !ok {
		return herald.ErrNotFound
	}
	return nil
}

func deliveryFrom(r dbsqlc.GetDeliveryRow) Delivery {
	d := Delivery{
		ID: DeliveryID(r.ID), Message: MessageID(r.MessageID), Endpoint: EndpointID(r.EndpointID), EventType: EventType(r.EventType),
		Test: r.Test, Status: DeliveryStatus(r.Status), Attempts: int(r.Attempts), CreatedAt: r.CreatedAt, Body: r.Body,
	}
	if r.Failure != nil {
		d.Failure = DeliveryFailure(*r.Failure)
	}
	if d.Status == DeliveryQueued {
		d.NextAttemptAt = r.NextAttemptAt
	}
	if r.DeliveredAt != nil {
		d.DeliveredAt = *r.DeliveredAt
	}
	if r.LastN > 0 {
		d.Last = &Attempt{
			N: int(r.LastN), StartedAt: r.LastStartedAt, Duration: r.LastDuration, Outcome: outcomeOf(r.LastOutcome),
			Status: int(r.LastHttpStatus), Error: r.LastError, Body: bodyOrNil(r.LastBody),
		}
	}
	return d
}

// bodyOrNil is nil for an answer with no body kept.
func bodyOrNil(b []byte) []byte {
	if len(b) == 0 {
		return nil
	}
	return b
}

func outcomeOf(o dbsqlc.AttemptOutcome) webhooks.Outcome {
	switch o {
	case dbsqlc.AttemptOutcomeDelivered:
		return webhooks.Delivered
	case dbsqlc.AttemptOutcomeThrottled:
		return webhooks.Throttled
	case dbsqlc.AttemptOutcomeGone:
		return webhooks.Gone
	case dbsqlc.AttemptOutcomeRefused:
		return webhooks.Refused
	default:
		return webhooks.Failed
	}
}
