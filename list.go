package herald

import (
	"context"
	"errors"
	"fmt"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"github.com/shutthegoatup/herald/internal/dbsqlc"
	"github.com/shutthegoatup/herald/webhooks"
)

// DeliveryStatus is where a delivery stands.
type DeliveryStatus string

const (
	// DeliveryQueued is a delivery still to be made, or being made.
	DeliveryQueued DeliveryStatus = "queued"
	// DeliveryDelivered is a delivery the endpoint accepted.
	DeliveryDelivered DeliveryStatus = "delivered"
	// DeliveryFailed is a delivery that ended without being accepted. Its Failure says why.
	DeliveryFailed DeliveryStatus = "failed"
)

func (s DeliveryStatus) valid() bool {
	return s == DeliveryQueued || s == DeliveryDelivered || s == DeliveryFailed
}

// DeliveryFailure is why a delivery failed.
type DeliveryFailure string

const (
	// FailureExhausted is a delivery whose attempts all failed.
	FailureExhausted DeliveryFailure = "exhausted"
	// FailureRefused is a delivery the Sender wouldn't make, such as to a private address.
	FailureRefused DeliveryFailure = "refused"
	// FailureGone is a delivery the endpoint answered 410 Gone.
	FailureGone DeliveryFailure = "gone"
	// FailureEndpointDisabled is a delivery to an endpoint disabled before it was made.
	FailureEndpointDisabled DeliveryFailure = "endpoint_disabled"
	// FailureAbandoned is a delivery its queue gave up on.
	FailureAbandoned DeliveryFailure = "abandoned"
	// FailureUnwanted is a delivery Hooks.StillWanted said was no longer wanted.
	FailureUnwanted DeliveryFailure = "unwanted"
)

// Delivery is a message's delivery to one endpoint.
type Delivery struct {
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

// ErrInvalidStatus is the error of a DeliveryQuery whose Status is none of herald's.
var ErrInvalidStatus = errors.New("herald: not a delivery status")

// ListDeliveries returns a page of the tenant's endpoint's deliveries, newest first. An
// endpoint the tenant has none of returns none.
func (c *Client) ListDeliveries(ctx context.Context, tenant Tenant, endpoint EndpointID, q DeliveryQuery) ([]Delivery, error) {
	if !tenant.valid() {
		return nil, ErrInvalidTenant
	}
	limit, err := batchSize(q.Limit)
	if err != nil {
		return nil, err
	}
	var status *dbsqlc.DeliveryStatus
	if q.Status != "" {
		if !q.Status.valid() {
			return nil, ErrInvalidStatus
		}
		s := dbsqlc.DeliveryStatus(q.Status)
		status = &s
	}
	rows, err := c.queries.ListDeliveries(ctx, c.conn(), dbsqlc.ListDeliveriesParams{
		EndpointID: uuid.UUID(endpoint), Tenant: string(tenant), Before: string(q.Before), Status: status,
		Max: int32(limit), //nolint:gosec // at most maxListLimit
	})
	if err != nil {
		return nil, err
	}
	out := make([]Delivery, len(rows))
	ids := make([]uuid.UUID, len(rows))
	for i, r := range rows {
		ids[i] = r.ID
		out[i] = deliveryFrom(dbsqlc.GetDeliveryRow(r))
	}
	return out, c.withLast(ctx, ids, out)
}

// GetDelivery returns the tenant's message's delivery to the endpoint.
func (c *Client) GetDelivery(ctx context.Context, tenant Tenant, endpoint EndpointID, message MessageID) (Delivery, error) {
	if !tenant.valid() {
		return Delivery{}, ErrNotFound
	}
	row, err := c.queries.GetDelivery(ctx, c.conn(), dbsqlc.GetDeliveryParams{
		EndpointID: uuid.UUID(endpoint), MessageID: string(message), Tenant: string(tenant),
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return Delivery{}, ErrNotFound
	}
	if err != nil {
		return Delivery{}, err
	}
	out := []Delivery{deliveryFrom(row)}
	return out[0], c.withLast(ctx, []uuid.UUID{row.ID}, out)
}

// ListAttempts returns up to limit of the delivery's attempts numbered below before, newest
// first: 0 for the latest, then the last N returned. A limit of 0 is 50.
func (c *Client) ListAttempts(ctx context.Context, tenant Tenant, endpoint EndpointID, message MessageID, before, limit int) ([]Attempt, error) {
	if !tenant.valid() {
		return nil, ErrNotFound
	}
	limit, err := batchSize(limit)
	if err != nil {
		return nil, err
	}
	if before < 0 {
		return nil, fmt.Errorf("herald: attempts before %d", before)
	}
	d, err := c.queries.GetDelivery(ctx, c.conn(), dbsqlc.GetDeliveryParams{
		EndpointID: uuid.UUID(endpoint), MessageID: string(message), Tenant: string(tenant),
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	rows, err := c.queries.ListAttempts(ctx, c.conn(), dbsqlc.ListAttemptsParams{
		DeliveryID: d.ID, Before: int32(before), //nolint:gosec // an attempt number
		Max: int32(limit), //nolint:gosec // at most maxListLimit
	})
	if err != nil {
		return nil, err
	}
	out := make([]Attempt, len(rows))
	for i, r := range rows {
		out[i] = attemptFrom(dbsqlc.Attempt{N: r.N, StartedAt: r.StartedAt, Duration: r.Duration, Outcome: r.Outcome, HttpStatus: r.HttpStatus, Error: r.Error, Body: r.Body})
	}
	return out, nil
}

// withLast sets each delivery's latest attempt; ids are the deliveries' own, in order.
func (c *Client) withLast(ctx context.Context, ids []uuid.UUID, ds []Delivery) error {
	if len(ids) == 0 {
		return nil
	}
	rows, err := c.queries.LastAttempts(ctx, c.conn(), ids)
	if err != nil {
		return err
	}
	last := make(map[uuid.UUID]*Attempt, len(rows))
	for _, r := range rows {
		a := attemptFrom(r)
		last[r.DeliveryID] = &a
	}
	for i, id := range ids {
		ds[i].Last = last[id]
	}
	return nil
}

func deliveryFrom(r dbsqlc.GetDeliveryRow) Delivery {
	d := Delivery{
		Message: MessageID(r.MessageID), Endpoint: EndpointID(r.EndpointID), EventType: EventType(r.EventType),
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
	return d
}

func attemptFrom(r dbsqlc.Attempt) Attempt {
	a := Attempt{
		N: int(r.N), StartedAt: r.StartedAt, Duration: r.Duration, Outcome: outcomeOf(r.Outcome),
		Status: int(r.HttpStatus), Error: r.Error,
	}
	if len(r.Body) > 0 {
		a.Body = r.Body
	}
	return a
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
