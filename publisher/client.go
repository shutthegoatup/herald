package publisher

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/shutthegoatup/herald"
	"github.com/shutthegoatup/herald/internal/dbsqlc"
	"github.com/shutthegoatup/herald/internal/store"
	"github.com/shutthegoatup/herald/webhooks"
)

// SecretOwner is the endpoint a secret signs for. A Sealer can bind the sealed text to it,
// as an AEAD's associated data, so a sealed secret copied to another endpoint won't open.
type SecretOwner struct {
	Tenant   herald.Tenant
	Endpoint EndpointID
}

// Sealer encrypts endpoint secrets for storage, so herald never holds a key. Open reverses
// Seal for the same owner.
type Sealer interface {
	Seal(ctx context.Context, owner SecretOwner, secret string) (string, error)
	Open(ctx context.Context, owner SecretOwner, sealed string) (string, error)
}

// Hooks let the application add its own rules.
type Hooks struct {
	// ValidateURL refuses an endpoint URL the application doesn't want, after herald's own
	// checks. Its error is returned wrapped in ErrInvalidURL.
	ValidateURL func(*url.URL) error

	// OnEndpointDisabled is told, in the transaction that disables it, of an endpoint
	// herald disabled: it answered 410 Gone, or failed for Config.DisableAfter. Its State
	// says which. An error rolls the transaction back and the attempt is made again later,
	// as an attempt never recorded is (see Config.FaultLimit), so keep it to writes in the
	// same database, such as queueing a notice to the tenant.
	OnEndpointDisabled func(ctx context.Context, tx pgx.Tx, e Endpoint) error

	// StillWanted is asked, before each attempt but a test message's, whether the message
	// is still wanted: say not, such as when what it tells of was deleted, and the
	// delivery fails as unwanted, unposted and uncounted against the endpoint. An error is
	// herald's own, and the attempt is made again later: see FaultWait.
	StillWanted func(ctx context.Context, m WantedMessage) (bool, error)

	// OnDeliveryFailed is told, in the transaction that fails it, of each delivery that
	// fails for good, a test message's among them. Its Failure says why:
	// DeliveryFailureAbandoned is one herald gave up on through no fault of its endpoint's,
	// as its own faults held it up for Config.FaultLimit or its queue gave up on a worker
	// that kept dying. An error rolls the transaction back and herald tries again later;
	// one that always errors keeps the delivery queued. RecoverFailed and Resend send
	// failed deliveries again.
	OnDeliveryFailed func(ctx context.Context, tx pgx.Tx, f FailedDelivery) error

	// OnEndpointFailing is told, in the transaction of the attempt, when an endpoint begins
	// failing: its first failed attempt, or its first since it went quiet long enough for
	// its failure clock to restart. Its FailingSince is when. It comes once a spell, so an
	// application can warn the endpoint's owner before Config.DisableAfter disables it.
	//
	// A spell ends untold when the endpoint goes quiet long enough for its clock to
	// restart, and when the application changes its URL or enables it, so clear what
	// OnEndpointFailing started there too. OnEndpointRecovered may come without
	// OnEndpointFailing, for a spell begun before the hook was set.
	//
	// An error from OnEndpointFailing, OnEndpointRecovered or OnEndpointDisabled rolls back
	// the attempt's record, and the attempt is made again: a hook that always errors keeps
	// its endpoint's deliveries from being recorded, so they are sent again and abandoned
	// after Config.FaultLimit. Keep them to writes in the same database.
	OnEndpointFailing func(ctx context.Context, tx pgx.Tx, e Endpoint) error

	// OnEndpointRecovered is told, in the transaction of the attempt, when an endpoint that
	// was failing accepts a delivery, ending the spell OnEndpointFailing told of. See
	// OnEndpointFailing for its errors.
	OnEndpointRecovered func(ctx context.Context, tx pgx.Tx, e Endpoint) error
}

// FailedDelivery is a delivery OnDeliveryFailed is told of.
type FailedDelivery struct {
	Tenant    herald.Tenant
	Endpoint  EndpointID
	Message   MessageID
	EventType EventType
	// Test says it was a test message's, sent with SendTest.
	Test bool
	// Failure says why it failed.
	Failure DeliveryFailure
	// Err is the error behind it, such as the last attempt's. An attempt made by a worker
	// in another process, through a Remote, keeps only its text.
	Err error
}

// WantedMessage is the message StillWanted is asked about.
type WantedMessage struct {
	ID        MessageID
	Tenant    herald.Tenant
	EventType EventType
	// Body is the message as endpoints receive it: the spec's envelope, with its data.
	Body []byte
}

// Config configures a Client. Sealer and Queue are required.
type Config struct {
	// Schema holds herald's tables. Default "herald". It must be a lower-case SQL identifier.
	Schema string

	// Sealer encrypts endpoint secrets for storage. Required.
	Sealer Sealer

	// Queue runs herald's attempts. It must be on herald's database, so that a message
	// and its runs commit together.
	Queue herald.Queue

	// Retry is when a failed attempt is made again. Nil is webhooks.DefaultRetry().
	Retry *webhooks.Retry

	// DisableAfter disables an endpoint whose every attempt has failed for this long, as
	// Svix does. Default 5 days. Negative never disables one.
	DisableAfter time.Duration

	// FaultLimit is how long herald's own faults, such as its Sealer, StillWanted or
	// database failing, may hold a delivery up before herald abandons it, from the first
	// until an attempt is recorded. An attempt that was sent and never recorded is one, and
	// is sent again further apart each time, from FaultWait doubling to an hour. Until
	// then its queue waits FaultWait between runs and counts nothing, so an outage shorter
	// than this delivers late, not never; past it, the delivery is abandoned at its next run.
	// An outage that keeps herald from reading the delivery at all starts no clock, unless
	// an attempt was in flight as it began; an endpoint's hold starts it again at its end,
	// as the receiver's asking to wait is no fault of herald's. Writes
	// herald makes in an application's transaction, through With, go with it if it rolls
	// back. Default 24 hours. Negative never abandons one.
	FaultLimit time.Duration

	// Retention is how long Prune keeps a message, with its deliveries and attempts.
	// Default 90 days, as Svix keeps them. Negative keeps them for ever.
	Retention time.Duration

	// Logger receives the errors herald recovers from by trying again later. Default
	// slog.Default().
	Logger *slog.Logger

	// Sender decides which URLs an endpoint may have. Default webhooks.NewSender with
	// https and public addresses only, keeping the first KiB of each answer.
	Sender *webhooks.Sender

	// Hooks are told what becomes of deliveries and endpoints, and asked if a message is
	// still wanted.
	Hooks Hooks

	// RotationOverlap is how long a rotated-out secret keeps signing, so receivers can
	// switch. Default 24 hours; negative is an error, as a secret can't stop signing
	// before it is rotated out.
	RotationOverlap time.Duration

	// Now replaces the database's clock, for tests. Nil uses the database's clock, which
	// every statement reads, so hosts with skewed clocks agree.
	Now func() time.Time
}

const (
	defaultRotationOverlap = 24 * time.Hour
	defaultDisableAfter    = 5 * 24 * time.Hour
	defaultFaultLimit      = 24 * time.Hour
)

// Client stores endpoints, their secrets and the messages sent to them in one schema, and
// delivers the messages through a Queue. It is safe for concurrent use.
type Client struct {
	db           store.DB
	queries      *dbsqlc.Queries
	sealer       Sealer
	queue        herald.Queue
	sender       *webhooks.Sender
	retry        webhooks.Retry
	disableAfter *time.Duration
	// quiet is how long an endpoint must go without failing for its failure clock to
	// restart. See quietFor.
	quiet   time.Duration
	hooks   Hooks
	overlap time.Duration
	logger  *slog.Logger
	key     *ticketKey
	// retention is negative to keep messages for ever.
	retention time.Duration
	// faultLimit is negative never to abandon a delivery for herald's faults.
	faultLimit time.Duration
}

// defaultKeepBody is how much of each answer the default Sender keeps, for an attempt's
// Body.
const defaultKeepBody = 1 << 10

// New returns a Client that runs its statements on db, usually a *pgxpool.Pool.
func New(db herald.DB, cfg Config) (*Client, error) {
	if db == nil {
		return nil, errors.New("herald: nil DB")
	}
	if cfg.Sealer == nil {
		return nil, errors.New("herald: Config.Sealer is required")
	}
	if cfg.Queue == nil {
		return nil, errors.New("herald: Config.Queue is required")
	}
	retry := webhooks.DefaultRetry()
	if cfg.Retry != nil {
		retry = *cfg.Retry
	}
	var disableAfter *time.Duration
	switch {
	case cfg.DisableAfter == 0:
		d := defaultDisableAfter
		disableAfter = &d
	case cfg.DisableAfter > 0:
		disableAfter = &cfg.DisableAfter
	}
	if cfg.Retention == 0 {
		cfg.Retention = store.DefaultRetention
	}
	if cfg.FaultLimit == 0 {
		cfg.FaultLimit = defaultFaultLimit
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	sdb, err := store.Open(db, cfg.Schema, cfg.Now)
	if err != nil {
		return nil, err
	}
	if cfg.Sender == nil {
		cfg.Sender = webhooks.NewSender(webhooks.Options{KeepBody: defaultKeepBody})
	}
	switch {
	case cfg.RotationOverlap == 0:
		cfg.RotationOverlap = defaultRotationOverlap
	case cfg.RotationOverlap < 0:
		return nil, fmt.Errorf("herald: RotationOverlap %v is negative", cfg.RotationOverlap)
	}
	return &Client{
		db:           sdb,
		queries:      dbsqlc.New(),
		sealer:       cfg.Sealer,
		queue:        cfg.Queue,
		faultLimit:   cfg.FaultLimit,
		retention:    cfg.Retention,
		key:          &ticketKey{},
		sender:       cfg.Sender,
		retry:        retry,
		disableAfter: disableAfter,
		quiet:        quietFor(retry, cfg.FaultLimit),
		hooks:        cfg.Hooks,
		overlap:      cfg.RotationOverlap,
		logger:       cfg.Logger,
	}, nil
}

// quietFor is how long an endpoint must go without failing for its failure clock to
// restart: twice the longest wait between retries, jittered at its longest, an hour more
// for an attempt that ran late, twice maxHold for a hold and its release, and FaultLimit,
// as long as herald's own faults may hold one up before it is abandoned. A FaultLimit that
// never abandons adds nothing: faults that last longer than the rest restart the clock. A
// run of retries, however slow, doesn't restart it; an endpoint nobody sent to for that
// long does.
func quietFor(r webhooks.Retry, faultLimit time.Duration) time.Duration {
	schedule := r.Schedule
	if schedule == nil {
		schedule = webhooks.SpecSchedule()
	}
	longest := time.Duration(0)
	if len(schedule) > 0 {
		longest = slices.Max(schedule)
	}
	jittered := time.Duration(float64(longest) * (1 + min(max(r.Jitter, 0), 1)))
	return 2*jittered + time.Hour + 2*maxHold + max(faultLimit, 0)
}

// With returns a Client that runs its statements on db, typically the caller's
// transaction: a change made through it takes effect only if that transaction commits.
func (c *Client) With(db herald.DB) *Client {
	bound := *c
	bound.db = c.db.With(db)
	return &bound
}

// Schema returns the schema the client's tables are in.
func (c *Client) Schema() string { return c.db.Schema() }

// Migrations returns the steps Migrate applies to an empty database, for a host that runs
// its DDL through its own tooling. Run each in a transaction of its own, in order, as one
// may use an enum value an earlier one added; Migrate then finds the work done.
func (c *Client) Migrations() ([]herald.Migration, error) { return c.db.Migrations() }

// Migrate creates or upgrades herald's schema, which every channel shares. Racing calls are
// safe: one migrates and the rest find the work done. Each migration commits on its own: one
// that fails leaves those before it applied. It returns herald.ErrSchemaVersion if the schema
// is newer than this version of herald knows.
func (c *Client) Migrate(ctx context.Context) error { return c.db.Migrate(ctx) }
