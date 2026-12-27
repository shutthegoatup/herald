package publisher

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"github.com/shutthegoatup/herald"
	"github.com/shutthegoatup/herald/internal/dbsqlc"
	"github.com/shutthegoatup/herald/internal/store"
)

// EndpointID identifies an endpoint. Its text form is a UUID.
type EndpointID uuid.UUID

// ParseEndpointID parses the text form of an EndpointID.
func ParseEndpointID(s string) (EndpointID, error) {
	id, err := uuid.Parse(s)
	if err != nil {
		return EndpointID{}, fmt.Errorf("%w: %w", herald.ErrInvalidID, err)
	}
	return EndpointID(id), nil
}

func (id EndpointID) String() string { return uuid.UUID(id).String() }

func (id EndpointID) MarshalText() ([]byte, error) { return uuid.UUID(id).MarshalText() }

func (id *EndpointID) UnmarshalText(b []byte) error {
	if err := (*uuid.UUID)(id).UnmarshalText(b); err != nil {
		return fmt.Errorf("%w: %w", herald.ErrInvalidID, err)
	}
	return nil
}

// EventType names a kind of event, such as "invoice.paid".
type EventType string

// AllEvents subscribes an endpoint to every event type.
const AllEvents EventType = "*"

func (t EventType) valid() bool {
	return t != "" && len(t) <= 255 &&
		!strings.ContainsFunc(string(t), func(r rune) bool { return !isEventTypeChar(r) })
}

func isEventTypeChar(r rune) bool {
	return 'a' <= r && r <= 'z' || 'A' <= r && r <= 'Z' || '0' <= r && r <= '9' ||
		r == '.' || r == '_' || r == ':' || r == '-'
}

// EndpointState says whether an endpoint is sent anything, and if not, why.
type EndpointState string

const (
	// EndpointEnabled is sent the events it subscribes to.
	EndpointEnabled EndpointState = "enabled"
	// EndpointDisabled was disabled by the application.
	EndpointDisabled EndpointState = "disabled"
	// EndpointGone answered 410 Gone, which the spec reads as a request to stop.
	EndpointGone EndpointState = "gone"
	// EndpointFailed failed every attempt for too long.
	EndpointFailed EndpointState = "failed"
)

// Endpoint is a URL that receives webhooks for one tenant.
type Endpoint struct {
	ID          EndpointID
	Tenant      herald.Tenant
	URL         string
	Description string
	// EventTypes are sorted and distinct, or AllEvents alone.
	EventTypes     []EventType
	State          EndpointState
	StateChangedAt time.Time
	// FailingSince is when the endpoint's current run of failed attempts began; zero while
	// its latest attempt succeeded.
	FailingSince time.Time
	// HeldUntil is when the endpoint's throttled answers, or Retry-After, let herald send
	// it more; until then its deliveries wait, uncounted. Zero, or past, while it isn't
	// held. A test message isn't held. A new URL or enabling it again ends a hold.
	HeldUntil time.Time
	CreatedAt time.Time
	UpdatedAt time.Time
}

// EndpointInput is what the application sets on an endpoint.
type EndpointInput struct {
	URL         string
	Description string
	EventTypes  []EventType
}

const (
	maxURLLength   = 2048
	maxDescription = 1024
	maxEventTypes  = 100
	maxLiveSecrets = 3
)

// checked validates in and returns its event types sorted and distinct.
func (c *Client) checked(in EndpointInput) ([]string, error) {
	if len(in.URL) > maxURLLength {
		return nil, ErrInvalidURL
	}
	target, err := c.sender.ParseURL(in.URL)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidURL, err)
	}
	if c.hooks.ValidateURL != nil {
		if err := c.hooks.ValidateURL(target); err != nil {
			return nil, fmt.Errorf("%w: %w", ErrInvalidURL, err)
		}
	}
	if len(in.Description) > maxDescription || !store.ValidText(in.Description) {
		return nil, ErrInvalidDescription
	}
	if len(in.EventTypes) == 0 || len(in.EventTypes) > maxEventTypes {
		return nil, ErrInvalidEventTypes
	}
	types := make([]string, len(in.EventTypes))
	for i, t := range in.EventTypes {
		if t == AllEvents {
			if len(in.EventTypes) != 1 {
				return nil, ErrInvalidEventTypes
			}
		} else if !t.valid() {
			return nil, ErrInvalidEventTypes
		}
		types[i] = string(t)
	}
	slices.Sort(types)
	return slices.Compact(types), nil
}

// CreateEndpoint adds an enabled endpoint and returns it with its signing secret, which
// the receiver needs to verify signatures. The secret is stored sealed: show it now.
func (c *Client) CreateEndpoint(ctx context.Context, tenant herald.Tenant, in EndpointInput) (Endpoint, string, error) {
	if !store.ValidTenant(tenant) {
		return Endpoint{}, "", herald.ErrInvalidTenant
	}
	types, err := c.checked(in)
	if err != nil {
		return Endpoint{}, "", err
	}
	id := EndpointID(uuid.NewV7())
	secret, sealed, err := c.newSecret(ctx, SecretOwner{Tenant: tenant, Endpoint: id})
	if err != nil {
		return Endpoint{}, "", err
	}
	var e Endpoint
	err = c.db.InTx(ctx, func(tx pgx.Tx) error {
		row, err := c.queries.CreateEndpoint(ctx, c.db.On(tx), dbsqlc.CreateEndpointParams{
			ID:          uuid.UUID(id),
			Tenant:      string(tenant),
			Url:         in.URL,
			Description: in.Description,
			EventTypes:  types,
			Now:         c.db.Clock(),
		})
		if err != nil {
			return err
		}
		e = endpointFrom(row)
		return c.queries.InsertSecret(ctx, c.db.On(tx), dbsqlc.InsertSecretParams{
			ID: uuid.NewV7(), EndpointID: row.ID, Sealed: sealed, Now: c.db.Clock(),
		})
	})
	if err != nil {
		return Endpoint{}, "", err
	}
	return e, secret, nil
}

// GetEndpoint returns the tenant's endpoint, or ErrNotFound.
func (c *Client) GetEndpoint(ctx context.Context, tenant herald.Tenant, id EndpointID) (Endpoint, error) {
	if !store.ValidTenant(tenant) {
		return Endpoint{}, herald.ErrNotFound
	}
	return found(c.queries.GetEndpoint(ctx, c.db.Conn(), dbsqlc.GetEndpointParams{
		ID: uuid.UUID(id), Tenant: string(tenant),
	}))
}

// EndpointQuery selects a page of a tenant's endpoints, oldest first.
type EndpointQuery struct {
	// After is the last endpoint of the previous page; zero for the first.
	After EndpointID
	// Limit is the most returned; 0 is 50.
	Limit int
}

// ListEndpoints returns the page of the tenant's endpoints q selects, oldest first.
func (c *Client) ListEndpoints(ctx context.Context, tenant herald.Tenant, q EndpointQuery) ([]Endpoint, error) {
	if !store.ValidTenant(tenant) {
		return nil, herald.ErrInvalidTenant
	}
	limit, err := store.BatchSize(q.Limit)
	if err != nil {
		return nil, err
	}
	rows, err := c.queries.ListEndpoints(ctx, c.db.Conn(), dbsqlc.ListEndpointsParams{
		Tenant: string(tenant), After: uuid.UUID(q.After), Max: int32(limit), //nolint:gosec // store.BatchSize bounds it
	})
	if err != nil {
		return nil, err
	}
	out := make([]Endpoint, len(rows))
	for i, row := range rows {
		out[i] = endpointFrom(row)
	}
	return out, nil
}

// UpdateEndpoint replaces what the application set on the endpoint. Its state and
// secrets are unchanged. A new URL is a new receiver: the endpoint's failures and hold are
// forgotten, and each delivery that failed at the old URL and is still to be retried starts
// its schedule again, in a new run, five hundred a minute. Those are started after the
// update commits: if that fails, the update stands, with the error, and the rest keep their
// schedules. In a client bound to a transaction by With, all of it is the caller's to
// commit.
func (c *Client) UpdateEndpoint(ctx context.Context, tenant herald.Tenant, id EndpointID, in EndpointInput) (Endpoint, error) {
	if !store.ValidTenant(tenant) {
		return Endpoint{}, herald.ErrNotFound
	}
	types, err := c.checked(in)
	if err != nil {
		return Endpoint{}, err
	}
	var (
		out   Endpoint
		moved bool
	)
	err = c.db.InTx(ctx, func(tx pgx.Tx) error {
		was, err := c.queries.EndpointURL(ctx, c.db.On(tx), dbsqlc.EndpointURLParams{ID: uuid.UUID(id), Tenant: string(tenant)})
		if errors.Is(err, pgx.ErrNoRows) {
			return herald.ErrNotFound
		}
		if err != nil {
			return err
		}
		moved = was != in.URL
		out, err = found(c.queries.UpdateEndpoint(ctx, c.db.On(tx), dbsqlc.UpdateEndpointParams{
			ID:          uuid.UUID(id),
			Tenant:      string(tenant),
			Url:         in.URL,
			Description: in.Description,
			EventTypes:  types,
			Now:         c.db.Clock(),
		}))
		return err
	})
	if err != nil {
		return Endpoint{}, err
	}
	if moved {
		if err := c.restartSchedules(ctx, id, out.UpdatedAt); err != nil {
			return out, fmt.Errorf("herald: the endpoint is updated, but starting its retries' schedules again failed: %w", err)
		}
	}
	return out, nil
}

// restartBatch is how many deliveries one transaction of restartSchedules starts again: a
// variable for the tests.
var restartBatch = 500

// restartSpread is how long each batch is spread over, one after another, to maxHold.
const restartSpread = time.Minute

// restartSchedules starts the schedule again of each of the endpoint's deliveries that
// failed at the URL it had until moved and is still to be retried, in batches: a new URL is
// a new receiver. They are spread out, a batch a minute, so a backlog doesn't all come at
// once.
func (c *Client) restartSchedules(ctx context.Context, id EndpointID, moved time.Time) error {
	for batch := 0; ; batch++ {
		var n int
		err := c.db.InTx(ctx, func(tx pgx.Tx) error {
			ids, err := c.queries.LockEndpointRetries(ctx, c.db.On(tx), dbsqlc.LockEndpointRetriesParams{ID: uuid.UUID(id), Moved: moved, Max: int32(restartBatch)}) //nolint:gosec // small
			if err != nil {
				return err
			}
			n = len(ids)
			return c.requeueSpread(ctx, tx, ids, min(time.Duration(batch)*restartSpread, maxHold), restartSpread)
		})
		if err != nil || n < restartBatch {
			return err
		}
	}
}

// DisableEndpoint stops sending to an enabled endpoint. One herald disabled already keeps
// its state, so the reason isn't lost.
func (c *Client) DisableEndpoint(ctx context.Context, tenant herald.Tenant, id EndpointID) (Endpoint, error) {
	if !store.ValidTenant(tenant) {
		return Endpoint{}, herald.ErrNotFound
	}
	return found(c.queries.DisableEndpoint(ctx, c.db.Conn(), dbsqlc.DisableEndpointParams{
		ID: uuid.UUID(id), Tenant: string(tenant), Now: c.db.Clock(),
	}))
}

// EnableEndpoint resumes sending to the endpoint, whatever disabled it, with its failures
// forgotten. Nothing missed while it was disabled is sent by enabling it.
func (c *Client) EnableEndpoint(ctx context.Context, tenant herald.Tenant, id EndpointID) (Endpoint, error) {
	if !store.ValidTenant(tenant) {
		return Endpoint{}, herald.ErrNotFound
	}
	return found(c.queries.EnableEndpoint(ctx, c.db.Conn(), dbsqlc.EnableEndpointParams{
		ID: uuid.UUID(id), Tenant: string(tenant), Now: c.db.Clock(),
	}))
}

// DeleteEndpoint deletes the endpoint with its secrets and deliveries, or returns
// ErrNotFound.
func (c *Client) DeleteEndpoint(ctx context.Context, tenant herald.Tenant, id EndpointID) error {
	if !store.ValidTenant(tenant) {
		return herald.ErrNotFound
	}
	return c.db.InTx(ctx, func(tx pgx.Tx) error {
		if err := c.queries.LockEndpointDeliveries(ctx, c.db.On(tx), dbsqlc.LockEndpointDeliveriesParams{
			ID: uuid.UUID(id), Tenant: string(tenant),
		}); err != nil {
			return err
		}
		n, err := c.queries.DeleteEndpoint(ctx, c.db.On(tx), dbsqlc.DeleteEndpointParams{
			ID: uuid.UUID(id), Tenant: string(tenant),
		})
		if err != nil {
			return err
		}
		if n == 0 {
			return herald.ErrNotFound
		}
		return nil
	})
}

func found(row dbsqlc.Endpoint, err error) (Endpoint, error) {
	if errors.Is(err, pgx.ErrNoRows) {
		return Endpoint{}, herald.ErrNotFound
	}
	if err != nil {
		return Endpoint{}, err
	}
	return endpointFrom(row), nil
}

func endpointFrom(row dbsqlc.Endpoint) Endpoint {
	types := make([]EventType, len(row.EventTypes))
	for i, t := range row.EventTypes {
		types[i] = EventType(t)
	}
	var failingSince time.Time
	if row.FailingSince != nil {
		failingSince = *row.FailingSince
	}
	var heldUntil time.Time
	if row.HeldUntil != nil {
		heldUntil = *row.HeldUntil
	}
	return Endpoint{
		FailingSince:   failingSince,
		HeldUntil:      heldUntil,
		ID:             EndpointID(row.ID),
		Tenant:         herald.Tenant(row.Tenant),
		URL:            row.Url,
		Description:    row.Description,
		EventTypes:     types,
		State:          EndpointState(row.State),
		StateChangedAt: row.StateChangedAt,
		CreatedAt:      row.CreatedAt,
		UpdatedAt:      row.UpdatedAt,
	}
}
