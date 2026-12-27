package herald

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"github.com/shutthegoatup/herald/email"
	"github.com/shutthegoatup/herald/internal/dbsqlc"
)

// EmailSender sends one email: an *email.Sender, or a test's fake.
type EmailSender interface {
	Send(ctx context.Context, m email.Message) email.Result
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
	// Schema holds herald's tables, as Config.Schema. Default "herald". A schema holds one
	// Mailer's emails, sent through one relay.
	Schema string

	// Queue runs the Mailer's sends. It must be on herald's database, so that an email
	// and its run commit together, and not the Client's: each has its own runs.
	Queue Queue

	// Sender sends each email to the relay: an *email.Sender, or one wrapping it, as
	// postmark.Sender does. Required.
	Sender EmailSender

	// EventQueue applies the relay's events that RecordEvent stores, as bounces and
	// complaints: a Queue of its own, so they don't wait behind sends, or share their rate
	// limit. Required to record events.
	EventQueue Queue

	// ProviderSuppressions, if set, is cleared by Unsuppress with herald's own.
	ProviderSuppressions ProviderSuppressions

	// Lookup, if set, is how Sweep asks the provider what came of an email whose events
	// haven't come.
	Lookup EmailLookup

	// LookupAfter is when Sweep asks about an email accepted or unknown with no outcome:
	// the first after it settled so, each next after the last. Nil is DefaultLookupAfter().
	LookupAfter []time.Duration

	// Retry is how long to wait after each send the relay defers before sending again.
	// Nil is DefaultEmailRetry: about three days in all; empty, none. An email deferred once
	// more fails as exhausted. Waits have no jitter, unlike Config.Retry's: a relay's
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
	// Config.Now.
	Now func() time.Time
}

// MailerHooks let the application act on what came of its emails, each in the transaction
// that records it. An error rolls that transaction back, and the record is made again,
// from the send's answer, which is kept: an email isn't sent again for a hook's error.
// Keep them to writes in the same database.
type MailerHooks struct {
	// OnEmailFailed is told of each email that fails for good.
	OnEmailFailed func(ctx context.Context, tx pgx.Tx, e SettledEmail) error

	// OnEmailUnknown is told of each email sent whose answer was lost: the relay may have
	// accepted it, so herald won't send it again. The relay's events, or its records,
	// settle it.
	OnEmailUnknown func(ctx context.Context, tx pgx.Tx, e SettledEmail) error

	// OnRelayHeld is told when the relay is first held after accepting an email: it
	// couldn't be reached, secured or logged in to. Every email waits, uncounted, until it
	// can. It comes once a spell, so an application can alert whoever runs the relay.
	OnRelayHeld func(ctx context.Context, tx pgx.Tx, r Relay) error

	// OnRelayRecovered is told when a held relay next accepts an email, ending the spell
	// OnRelayHeld told of: the relay as it was in the spell.
	OnRelayRecovered func(ctx context.Context, tx pgx.Tx, r Relay) error

	// OnEventApplied is told of each event the relay sent of an email herald sent, once
	// applied: what the email is now, and whether its address was suppressed for it. A
	// bounce whose status has email.CausePolicy is the sender's reputation, not the
	// address: herald suppresses nothing for it, and an application would alert whoever
	// sends.
	OnEventApplied func(ctx context.Context, tx pgx.Tx, e AppliedEvent) error
}

// SettledEmail is an email a hook is told of, as it is settled.
type SettledEmail struct {
	ID        EmailID
	Tenant    Tenant
	Recipient string
	State     EmailState
	// Failure says why a failed email failed; "" otherwise.
	Failure EmailFailure
	Err     error
}

// Relay is the state of the relay every email goes through.
type Relay struct {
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

// DefaultEmailRetry is the waits between sends the relay defers: about three days in all,
// as long as relays commonly keep trying a message themselves.
func DefaultEmailRetry() []time.Duration {
	return []time.Duration{
		time.Minute, 5 * time.Minute, 15 * time.Minute, time.Hour, 3 * time.Hour,
		6 * time.Hour, 12 * time.Hour, 24 * time.Hour, 24 * time.Hour,
	}
}

const (
	defaultSendLimit     = 2 * time.Minute
	defaultShutdownGrace = 5 * time.Second
	// sendSlack is how much longer than SendLimit and ShutdownGrace a send may seem to take,
	// for the time to record it and clocks that differ, before it is taken to be lost.
	sendSlack = 30 * time.Second
	// relayHold is the first hold of a relay, doubling for each hold since it last accepted
	// an email, to at most maxHold.
	relayHold = 30 * time.Second
)

// Mailer stores emails and sends them through a Queue and a relay, one recipient each. It
// is safe for concurrent use.
type Mailer struct {
	db          DB
	queries     *dbsqlc.Queries
	schema      string
	sql         *schemaSQL
	queue       Queue
	events      Queue
	provider    ProviderSuppressions
	lookup      EmailLookup
	lookupAfter []time.Duration
	sender      EmailSender
	retry       []time.Duration
	sendLimit   time.Duration
	// grace is negative for none.
	grace time.Duration
	// retention is negative to keep emails for ever.
	retention time.Duration
	logger    *slog.Logger
	hooks     MailerHooks
	now       func() time.Time
}

// NewMailer returns a Mailer that runs its statements on db, usually a *pgxpool.Pool.
func NewMailer(db DB, cfg MailerConfig) (*Mailer, error) {
	if db == nil {
		return nil, errors.New("herald: nil DB")
	}
	if cfg.Queue == nil {
		return nil, errors.New("herald: MailerConfig.Queue is required")
	}
	if cfg.Sender == nil {
		return nil, errors.New("herald: MailerConfig.Sender is required")
	}
	if cfg.Schema == "" {
		cfg.Schema = "herald"
	}
	if !identifier.MatchString(cfg.Schema) || len(cfg.Schema) > 63 {
		return nil, fmt.Errorf("herald: schema %q is not a lower-case SQL identifier", cfg.Schema)
	}
	if cfg.Retry == nil {
		cfg.Retry = DefaultEmailRetry()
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
		cfg.SendLimit = defaultSendLimit
	}
	if cfg.ShutdownGrace == 0 {
		cfg.ShutdownGrace = defaultShutdownGrace
	}
	if cfg.Retention == 0 {
		cfg.Retention = defaultRetention
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &Mailer{
		db: db, queries: dbsqlc.New(), schema: cfg.Schema, sql: newSchemaSQL(cfg.Schema),
		queue: cfg.Queue, events: cfg.EventQueue, provider: cfg.ProviderSuppressions, lookup: cfg.Lookup, lookupAfter: cfg.LookupAfter, sender: cfg.Sender, retry: cfg.Retry, sendLimit: cfg.SendLimit,
		grace: cfg.ShutdownGrace, retention: cfg.Retention, logger: cfg.Logger, hooks: cfg.Hooks,
		now: cfg.Now,
	}, nil
}

// With returns a Mailer that runs its statements on db, typically the caller's
// transaction: an email sent through it is sent only if that transaction commits.
func (m *Mailer) With(db DB) *Mailer {
	bound := *m
	bound.db = db
	return &bound
}

// Schema returns the schema the mailer's tables are in.
func (m *Mailer) Schema() string { return m.schema }

// Migrate creates or upgrades herald's schema, as Client.Migrate.
func (m *Mailer) Migrate(ctx context.Context) error { return migrate(ctx, m.db, m.schema, m.sql) }

// Migrations returns the steps Migrate applies, as Client.Migrations.
func (m *Mailer) Migrations() ([]Migration, error) { return schemaMigrations(m.schema, m.sql) }

// MaxAttempts is the most sends of an email the relay answers about: the first and its
// retries. Sends that a held relay or a shutdown kept from being made count nothing.
func (m *Mailer) MaxAttempts() int { return len(m.retry) + 1 }

func (m *Mailer) conn() templated { return m.on(m.db) }

func (m *Mailer) on(db DB) templated { return templated{db: db, sql: m.sql} }

func (m *Mailer) clock() *time.Time {
	if m.now == nil {
		return nil
	}
	t := m.now()
	return &t
}

func (m *Mailer) inTx(ctx context.Context, fn func(pgx.Tx) error) error {
	return pgx.BeginFunc(ctx, m.db, fn)
}

// EmailID identifies an email. Its text form is a UUID, which is also the left part of the
// email's Message-ID, so a relay's events can be matched to it.
type EmailID uuid.UUID

// ParseEmailID parses the text form of an EmailID.
func ParseEmailID(s string) (EmailID, error) {
	id, err := uuid.Parse(s)
	if err != nil {
		return EmailID{}, fmt.Errorf("%w: %w", ErrInvalidID, err)
	}
	return EmailID(id), nil
}

func (id EmailID) String() string { return uuid.UUID(id).String() }

func (id EmailID) MarshalText() ([]byte, error) { return uuid.UUID(id).MarshalText() }

func (id *EmailID) UnmarshalText(b []byte) error {
	if err := (*uuid.UUID)(id).UnmarshalText(b); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidID, err)
	}
	return nil
}

// EmailState is where an email is.
type EmailState string

const (
	EmailQueued EmailState = "queued"
	// EmailAccepted is an email the relay took responsibility for.
	EmailAccepted EmailState = "accepted"
	// EmailDelivered, EmailBounced and EmailComplained come from the relay's events.
	EmailDelivered  EmailState = "delivered"
	EmailBounced    EmailState = "bounced"
	EmailComplained EmailState = "complained"
	EmailFailed     EmailState = "failed"
	// EmailUnknown is an email sent whose answer was lost: it may have been accepted.
	EmailUnknown EmailState = "unknown"
)

// EmailFailure says why an email failed.
type EmailFailure string

const (
	// EmailFailureRefused is a permanent refusal of the email by the relay, such as for its
	// content.
	EmailFailureRefused EmailFailure = "refused"
	// EmailFailureRejected is a permanent refusal of the recipient by the relay.
	EmailFailureRejected EmailFailure = "rejected"
	// EmailFailureSuppressed is an email to an address that is suppressed: it wasn't sent.
	EmailFailureSuppressed EmailFailure = "suppressed"
	// EmailFailureExpired is an email that couldn't be sent by its SendOptions.NotAfter.
	EmailFailureExpired EmailFailure = "expired"
	// EmailFailureExhausted is an email the relay deferred more times than
	// MailerConfig.Retry allows.
	EmailFailureExhausted EmailFailure = "exhausted"
	// EmailFailureInvalid is an email that couldn't be sent as it was.
	EmailFailureInvalid EmailFailure = "invalid"
	// EmailFailureAbandoned is an email its queue gave up on before sending it.
	EmailFailureAbandoned EmailFailure = "abandoned"
)
