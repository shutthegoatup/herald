package email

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

// Relay sends one email: a *Sender, or a test's fake.
type Relay interface {
	Send(ctx context.Context, m Message) Result
}

// ProviderSuppressions clears the relay provider's own suppression of an address, as
// postmark.API does.
type ProviderSuppressions interface {
	// Unsuppress clears the provider's suppression of the address, and succeeds if there
	// was none.
	Unsuppress(ctx context.Context, addr string) error
}

// MailerConfig configures a Mailer. Queue and Sender are required.
type MailerConfig struct {
	// Schema holds herald's tables, as publisher.Config.Schema. Default "herald". A
	// schema holds one Mailer's emails, sent through one relay.
	Schema string

	// Queue runs the Mailer's sends. It must be on herald's database, so that an email
	// and its run commit together, and not a publisher.Client's: each has its own runs.
	Queue herald.Queue

	// Sender sends each email to the relay: a *Sender, or one wrapping it, as
	// postmark.Sender does. Required.
	Sender Relay

	// EventQueue applies the relay's events that RecordEvent stores, as bounces and
	// complaints: a Queue of its own, so they don't wait behind sends, or share their rate
	// limit. Required to record events.
	EventQueue herald.Queue

	// ProviderSuppressions, if set, is cleared by Unsuppress with herald's own.
	ProviderSuppressions ProviderSuppressions

	// Lookup, if set, is how Sweep asks the provider what came of an email whose events
	// haven't come.
	Lookup Lookup

	// LookupAfter is when Sweep asks about an email accepted or unknown with no outcome:
	// the first after it settled so, each next after the last. Nil is DefaultLookupAfter().
	LookupAfter []time.Duration

	// Retry is how long to wait after each send the relay defers before sending again.
	// Nil is DefaultRetry: about three days in all; empty, none. An email deferred once
	// more fails as exhausted. Waits have no jitter, unlike publisher.Config.Retry's: a relay's
	// deferral is no thundering herd, and the relay hold spreads its release.
	Retry []time.Duration

	// SendLimit bounds one send. A send marked longer ago than SendLimit and
	// ShutdownGrace, with no outcome recorded, is taken to have been lost: its email
	// becomes unknown, and is never sent again by herald. Zero or negative is the default, 2
	// minutes.
	SendLimit time.Duration

	// ShutdownGrace is how long a send already under way may go on once its run's context
	// ends, as when the worker shuts down, so a message part-written isn't left unknown.
	// A send that hasn't begun doesn't begin. A worker's own shutdown time comes first:
	// drover's ShutdownTimeout, River's SoftStopTimeout. Keep ShutdownGrace, with a few
	// seconds to record the send, within how long the worker then waits for a cancelled
	// handler (drover's StuckTimeout, default 10 seconds): a process that exits mid-send
	// leaves the email unknown. Default 5 seconds. Negative: none, the send stops at once.
	ShutdownGrace time.Duration

	// Retention is how long Prune keeps an email. Default 90 days. Negative keeps them for
	// ever.
	Retention time.Duration

	// Logger receives the errors herald recovers from by trying again later. Default
	// slog.Default().
	Logger *slog.Logger

	// Hooks are told what becomes of emails, events and the relay.
	Hooks MailerHooks

	// Now replaces the database's clock, for tests. Nil uses the database's clock, as
	// publisher.Config.Now.
	Now func() time.Time
}

// MailerHooks let the application act on what came of its emails, each in the transaction
// that records it. An error rolls that transaction back, and the record is made again,
// from the send's answer, which is kept: an email isn't sent again for a hook's error.
// Keep them to writes in the same database.
type MailerHooks struct {
	// OnFailed is told of each email that fails for good.
	OnFailed func(ctx context.Context, tx pgx.Tx, e SettledMessage) error

	// OnUnknown is told of each email sent whose answer was lost: the relay may have
	// accepted it, so herald won't send it again. The relay's events, or its records,
	// settle it.
	OnUnknown func(ctx context.Context, tx pgx.Tx, e SettledMessage) error

	// OnProviderHeld is told when the relay is first held after accepting an email: it
	// couldn't be reached, secured or logged in to. Every email waits, uncounted, until it
	// can. It comes once a spell, so an application can alert whoever runs the relay.
	OnProviderHeld func(ctx context.Context, tx pgx.Tx, r Hold) error

	// OnProviderRecovered is told when a held relay next accepts an email, ending the spell
	// OnProviderHeld told of: the relay as it was in the spell.
	OnProviderRecovered func(ctx context.Context, tx pgx.Tx, r Hold) error

	// OnEventApplied is told of each event the relay sent of an email herald sent, once
	// applied: what the email is now, and whether its address was suppressed for it. A
	// bounce whose status has CausePolicy is the sender's reputation, not the
	// address: herald suppresses nothing for it, and an application would alert whoever
	// sends.
	OnEventApplied func(ctx context.Context, tx pgx.Tx, e AppliedEvent) error
}

// SettledMessage is an email a hook is told of, as it is settled.
type SettledMessage struct {
	ID        ID
	Tenant    herald.Tenant
	Recipient string
	State     State
	// Failure says why a failed email failed; "" otherwise.
	Failure Failure
	Err     error
}

// Hold is the hold on the relay every email goes through.
type Hold struct {
	// HeldUntil is until when no email is sent: zero if the relay hasn't been held since it
	// last accepted one, and past once a hold is over and before it next accepts one.
	HeldUntil time.Time
	// HeldSince is when the spell began; zero when there is none.
	HeldSince time.Time
	// Holds counts the holds since the relay last accepted an email.
	Holds int
	// Err is the failure that held it last.
	Err string
}

// DefaultRetry is the waits between sends the relay defers: about three days in all,
// as long as relays commonly keep trying a message themselves.
func DefaultRetry() []time.Duration {
	return []time.Duration{
		time.Minute, 5 * time.Minute, 15 * time.Minute, time.Hour, 3 * time.Hour,
		6 * time.Hour, 12 * time.Hour, 24 * time.Hour, 24 * time.Hour,
	}
}

// Mailer stores emails and sends them through a Queue and a relay, one recipient each. It
// is safe for concurrent use.
type Mailer struct {
	db          store.DB
	queries     *dbsqlc.Queries
	queue       herald.Queue
	events      herald.Queue
	provider    ProviderSuppressions
	lookup      Lookup
	lookupAfter []time.Duration
	sender      Relay
	retry       []time.Duration
	sendLimit   time.Duration
	// grace is negative for none.
	grace time.Duration
	// retention is negative to keep emails for ever.
	retention time.Duration
	logger    *slog.Logger
	hooks     MailerHooks
}

// NewMailer returns a Mailer that runs its statements on db, usually a *pgxpool.Pool.
func NewMailer(db herald.DB, cfg MailerConfig) (*Mailer, error) {
	if db == nil {
		return nil, errors.New("herald: nil DB")
	}
	if cfg.Queue == nil {
		return nil, errors.New("herald: MailerConfig.Queue is required")
	}
	if cfg.Sender == nil {
		return nil, errors.New("herald: MailerConfig.Sender is required")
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
			return nil, fmt.Errorf("herald: MailerConfig.Retry holds %v: each wait must be positive", d)
		}
	}
	if cfg.LookupAfter == nil {
		cfg.LookupAfter = DefaultLookupAfter()
	}
	if len(cfg.LookupAfter) == 0 {
		return nil, errors.New("herald: MailerConfig.LookupAfter is empty: nil is the default")
	}
	for _, d := range cfg.LookupAfter {
		if d <= 0 {
			return nil, fmt.Errorf("herald: MailerConfig.LookupAfter holds %v: each wait must be positive", d)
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
	return &Mailer{
		db: sdb, queries: dbsqlc.New(),
		queue: cfg.Queue, events: cfg.EventQueue, provider: cfg.ProviderSuppressions, lookup: cfg.Lookup, lookupAfter: cfg.LookupAfter, sender: cfg.Sender, retry: cfg.Retry, sendLimit: cfg.SendLimit,
		grace: cfg.ShutdownGrace, retention: cfg.Retention, logger: cfg.Logger, hooks: cfg.Hooks,
	}, nil
}

// With returns a Mailer that runs its statements on db, typically the caller's
// transaction: an email sent through it is sent only if that transaction commits.
func (m *Mailer) With(db herald.DB) *Mailer {
	bound := *m
	bound.db = m.db.With(db)
	return &bound
}

// Schema returns the schema the mailer's tables are in.
func (m *Mailer) Schema() string { return m.db.Schema() }

// Migrate creates or upgrades herald's schema, which every channel shares: any one's Migrate
// does for them all. Racing calls are safe: one migrates and the rest find the work done. Each
// migration commits on its own: one that fails leaves those before it applied. It returns
// herald.ErrSchemaVersion if the schema is newer than this version of herald knows.
func (m *Mailer) Migrate(ctx context.Context) error { return m.db.Migrate(ctx) }

// Migrations returns the steps Migrate applies to an empty database, for a host that runs
// its DDL through its own tooling. Run each in a transaction of its own, in order, as one
// may use an enum value an earlier one added; Migrate then finds the work done.
func (m *Mailer) Migrations() ([]herald.Migration, error) { return m.db.Migrations() }

// RunKind is herald.RunEmail.
func (m *Mailer) RunKind() herald.RunKind { return herald.RunEmail }

// MaxAttempts is the most sends of an email the relay answers about: the first and its
// retries. Sends that a held relay or a shutdown kept from being made count nothing.
func (m *Mailer) MaxAttempts() int { return len(m.retry) + 1 }

// ID identifies an email. Its text form is a UUID, which is also the left part of the
// email's Message-ID, so a relay's events can be matched to it.
type ID uuid.UUID

// ParseID parses the text form of an ID.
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

// State is where an email is.
type State string

const (
	StateQueued State = "queued"
	// StateAccepted is an email the relay took responsibility for.
	StateAccepted State = "accepted"
	// StateDelivered, StateBounced and StateComplained come from the relay's events.
	StateDelivered  State = "delivered"
	StateBounced    State = "bounced"
	StateComplained State = "complained"
	StateFailed     State = "failed"
	// StateUnknown is an email sent whose answer was lost: it may have been accepted.
	StateUnknown State = "unknown"
)

// Failure says why an email failed.
type Failure string

const (
	// FailureRefused is a permanent refusal of the email by the relay, such as for its
	// content.
	FailureRefused Failure = "refused"
	// FailureRejected is a permanent refusal of the recipient by the relay.
	FailureRejected Failure = "rejected"
	// FailureSuppressed is an email to an address that is suppressed: it wasn't sent.
	FailureSuppressed Failure = "suppressed"
	// FailureExpired is an email that couldn't be sent by its SendOptions.NotAfter.
	FailureExpired Failure = "expired"
	// FailureExhausted is an email the relay deferred more times than
	// MailerConfig.Retry allows.
	FailureExhausted Failure = "exhausted"
	// FailureInvalid is an email that couldn't be sent as it was.
	FailureInvalid Failure = "invalid"
	// FailureAbandoned is an email its queue gave up on before sending it.
	FailureAbandoned Failure = "abandoned"
)
