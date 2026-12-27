package sms

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"github.com/shutthegoatup/herald"
	"github.com/shutthegoatup/herald/internal/dbsqlc"
	"github.com/shutthegoatup/herald/internal/engine"
	"github.com/shutthegoatup/herald/internal/store"
)

// Sender sends one text: a *twilio.Sender, or a test's fake.
type Sender interface {
	Send(ctx context.Context, m Message) Result
}

// TexterConfig configures a Texter. Queue and Sender are required.
type TexterConfig struct {
	// Schema holds herald's tables, as publisher.Config.Schema. Default "herald". A
	// schema holds one Texter's texts, sent through one provider.
	Schema string

	// Queue runs the Texter's sends. It must be on herald's database, so that a text and its
	// run commit together, and not a publisher.Client's or an email.Mailer's: each has its
	// own runs.
	Queue herald.Queue

	// Sender sends each text to the provider. Required.
	Sender Sender

	// EventQueue applies the provider's events, which RecordEvent stores: a queue of its
	// own, on herald's database. Required to record events.
	EventQueue herald.Queue

	// Lookup asks the provider what came of a text whose callbacks haven't come, for
	// Sweep, as twilio.API does. Sweep alone needs it.
	Lookup Lookup

	// LookupAfter is when a text accepted or unknown with no outcome is next asked about,
	// the first after it settled so, each next after the last. Nil is DefaultLookupAfter().
	LookupAfter []time.Duration

	// Retry is how long to wait after each send the provider defers before sending again.
	// Nil is DefaultRetry; empty, none. A text deferred once more fails as exhausted.
	Retry []time.Duration

	// SendLimit bounds one send, as email.MailerConfig.SendLimit. Default 2 minutes.
	SendLimit time.Duration

	// ShutdownGrace is how long a send already under way may go on once its run's context
	// ends, as email.MailerConfig.ShutdownGrace. Default 5 seconds; negative, none.
	ShutdownGrace time.Duration

	// Retention is how long Prune keeps a text and the provider's events. Default 90 days.
	// Negative keeps them for ever.
	Retention time.Duration

	// Logger receives the errors herald recovers from by trying again later. Default
	// slog.Default().
	Logger *slog.Logger

	// Hooks are told what becomes of texts and the provider.
	Hooks TexterHooks

	// Now replaces the database's clock, for tests.
	Now func() time.Time
}

// TexterHooks let the application act on what came of its texts, each in the transaction
// that records it, as email.MailerHooks: an error rolls it back, and the record is made
// again from the send's answer, which is kept.
type TexterHooks struct {
	// OnFailed is told of each text that fails for good.
	OnFailed func(ctx context.Context, tx pgx.Tx, t SettledMessage) error

	// OnUnknown is told of each text sent whose answer was lost: the provider may have
	// accepted it, so herald won't send it again.
	OnUnknown func(ctx context.Context, tx pgx.Tx, t SettledMessage) error

	// OnProviderHeld is told when the provider is first held: it couldn't be reached,
	// refused the account, or limited its rate. Every text waits, uncounted, until it can be
	// sent. It comes once a spell.
	OnProviderHeld func(ctx context.Context, tx pgx.Tx, p Hold) error

	// OnProviderRecovered is told when a held provider next accepts a text, ending the spell
	// OnProviderHeld told of: the provider as it was in the spell.
	OnProviderRecovered func(ctx context.Context, tx pgx.Tx, p Hold) error

	// OnEventApplied is told of each event applied to a text or a number.
	OnEventApplied func(ctx context.Context, tx pgx.Tx, e AppliedEvent) error
}

// SettledMessage is a text a hook is told of, as it is settled.
type SettledMessage struct {
	ID        ID
	Tenant    herald.Tenant
	Recipient string
	State     State
	// Failure says why a failed text failed; "" otherwise.
	Failure Failure
	Err     error
}

// Hold is the hold on the provider every text goes through.
type Hold struct {
	// HeldUntil is until when no text is sent: zero if the provider hasn't been held since
	// it last accepted one, and past once a hold is over and before it next accepts one.
	HeldUntil time.Time
	// HeldSince is when the spell began; zero when there is none.
	HeldSince time.Time
	// Holds counts the holds since the provider last accepted a text.
	Holds int
	// Err is the failure that held it last.
	Err string
}

// DefaultRetry is the waits between sends the provider defers: about ten hours in all,
// as long as a provider queues a text.
func DefaultRetry() []time.Duration {
	return []time.Duration{time.Minute, 5 * time.Minute, 15 * time.Minute, time.Hour, 3 * time.Hour, 6 * time.Hour}
}

// Texter stores texts and sends them through a Queue and a provider, one recipient each.
// It is safe for concurrent use.
type Texter struct {
	db          store.DB
	queries     *dbsqlc.Queries
	queue       herald.Queue
	events      herald.Queue
	sender      Sender
	lookup      Lookup
	lookupAfter []time.Duration
	retention   time.Duration
	retry       []time.Duration
	sendLimit   time.Duration
	// grace is negative for none.
	grace  time.Duration
	logger *slog.Logger
	hooks  TexterHooks
}

// NewTexter returns a Texter that runs its statements on db, usually a *pgxpool.Pool.
func NewTexter(db herald.DB, cfg TexterConfig) (*Texter, error) {
	if db == nil {
		return nil, errors.New("herald: nil DB")
	}
	if cfg.Queue == nil {
		return nil, errors.New("herald: TexterConfig.Queue is required")
	}
	if cfg.Sender == nil {
		return nil, errors.New("herald: TexterConfig.Sender is required")
	}
	sdb, err := store.Open(db, cfg.Schema, cfg.Now)
	if err != nil {
		return nil, err
	}
	if cfg.Retry == nil {
		cfg.Retry = DefaultRetry()
	}
	for _, d := range cfg.Retry {
		if d <= 0 {
			return nil, fmt.Errorf("herald: TexterConfig.Retry holds %v: each wait must be positive", d)
		}
	}
	if cfg.LookupAfter == nil {
		cfg.LookupAfter = DefaultLookupAfter()
	}
	if len(cfg.LookupAfter) == 0 {
		return nil, errors.New("herald: TexterConfig.LookupAfter is empty: nil is the default")
	}
	for _, d := range cfg.LookupAfter {
		if d <= 0 {
			return nil, fmt.Errorf("herald: TexterConfig.LookupAfter holds %v: each wait must be positive", d)
		}
	}
	if cfg.SendLimit <= 0 {
		cfg.SendLimit = engine.DefaultSendLimit
	}
	if cfg.ShutdownGrace == 0 {
		cfg.ShutdownGrace = engine.DefaultShutdownGrace
	}
	if cfg.Retention == 0 {
		cfg.Retention = store.DefaultRetention
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &Texter{
		db: sdb, queries: dbsqlc.New(),
		queue: cfg.Queue, events: cfg.EventQueue, sender: cfg.Sender, lookup: cfg.Lookup, lookupAfter: cfg.LookupAfter, retention: cfg.Retention, retry: cfg.Retry,
		sendLimit: cfg.SendLimit, grace: cfg.ShutdownGrace, logger: cfg.Logger, hooks: cfg.Hooks,
	}, nil
}

// With returns a Texter that runs its statements on db, typically the caller's
// transaction: a text sent through it is sent only if that transaction commits.
func (t *Texter) With(db herald.DB) *Texter {
	bound := *t
	bound.db = t.db.With(db)
	return &bound
}

// Schema returns the schema the texter's tables are in.
func (t *Texter) Schema() string { return t.db.Schema() }

// Migrate creates or upgrades herald's schema, which every channel shares: any one's Migrate
// does for them all. Racing calls are safe: one migrates and the rest find the work done. Each
// migration commits on its own: one that fails leaves those before it applied. It returns
// herald.ErrSchemaVersion if the schema is newer than this version of herald knows.
func (t *Texter) Migrate(ctx context.Context) error { return t.db.Migrate(ctx) }

// Migrations returns the steps Migrate applies to an empty database, for a host that runs
// its DDL through its own tooling. Run each in a transaction of its own, in order, as one
// may use an enum value an earlier one added; Migrate then finds the work done.
func (t *Texter) Migrations() ([]herald.Migration, error) { return t.db.Migrations() }

// RunKind is herald.RunText.
func (t *Texter) RunKind() herald.RunKind { return herald.RunText }

// MaxAttempts is the most sends of a text the provider answers about: the first and its
// retries.
func (t *Texter) MaxAttempts() int { return len(t.retry) + 1 }

// lookupAt is when a text looked up lookups times is next, or nil once it is done.
func (t *Texter) lookupAt(now time.Time, lookups int) *time.Time {
	if lookups >= len(t.lookupAfter) {
		return nil
	}
	n := now.Add(t.lookupAfter[lookups])
	return &n
}

// ID identifies a text. Its text form is a UUID, which the provider's callbacks name.
type ID uuid.UUID

// ParseID parses the text form of a ID.
func ParseID(s string) (ID, error) {
	id, err := uuid.Parse(s)
	if err != nil {
		return ID{}, fmt.Errorf("%w: %w", herald.ErrInvalidID, err)
	}
	return ID(id), nil
}

func (id ID) String() string { return uuid.UUID(id).String() }

func (id ID) MarshalText() ([]byte, error) { return uuid.UUID(id).MarshalText() }

func (id *ID) UnmarshalText(b []byte) error {
	if err := (*uuid.UUID)(id).UnmarshalText(b); err != nil {
		return fmt.Errorf("%w: %w", herald.ErrInvalidID, err)
	}
	return nil
}

// State is where a text is.
type State string

const (
	StateQueued State = "queued"
	// StateAccepted is a text the provider took.
	StateAccepted State = "accepted"
	// StateSent, StateDelivered and StateUndelivered come from the provider's events: sent to
	// the carrier, delivered to the handset, or not deliverable.
	StateSent        State = "sent"
	StateDelivered   State = "delivered"
	StateUndelivered State = "undelivered"
	StateFailed      State = "failed"
	// StateUnknown is a text sent whose answer was lost: it may have been accepted.
	StateUnknown State = "unknown"
)

// Failure says why a text failed.
type Failure string

const (
	// FailureRefused is a permanent refusal of the text by the provider.
	FailureRefused Failure = "refused"
	// FailureRejected is a permanent refusal for the recipient's number.
	FailureRejected Failure = "rejected"
	// FailureSuppressed is a text to a number that is suppressed: it wasn't sent.
	FailureSuppressed Failure = "suppressed"
	// FailureExpired is a text that couldn't be sent by its NotAfter.
	FailureExpired Failure = "expired"
	// FailureExhausted is a text the provider deferred more times than
	// TexterConfig.Retry allows.
	FailureExhausted Failure = "exhausted"
	// FailureInvalid is a text that couldn't be sent as it was.
	FailureInvalid Failure = "invalid"
	// FailureAbandoned is a text its queue gave up on before sending it.
	FailureAbandoned Failure = "abandoned"
)

// ProviderHold returns the provider's hold, as a health check would read it.
func (t *Texter) ProviderHold(ctx context.Context) (Hold, error) {
	row, err := t.queries.SMSProviderState(ctx, t.db.Conn())
	if err != nil {
		return Hold{}, err
	}
	p := Hold{Holds: int(row.Holds), Err: row.LastError}
	if row.HeldUntil != nil && row.HeldSince != nil {
		p.HeldUntil, p.HeldSince = *row.HeldUntil, *row.HeldSince
	}
	return p, nil
}
