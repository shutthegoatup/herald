package herald

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"github.com/shutthegoatup/herald/internal/dbsqlc"
	"github.com/shutthegoatup/herald/sms"
)

// TextSender sends one text: a *twilio.Sender, or a test's fake.
type TextSender interface {
	Send(ctx context.Context, m sms.Message) sms.Result
}

// TexterConfig configures a Texter. Queue and Sender are required.
type TexterConfig struct {
	// Schema holds herald's tables, as Config.Schema. Default "herald". A schema holds one
	// Texter's texts, sent through one provider.
	Schema string

	// Queue runs the Texter's sends. It must be on herald's database, so that a text and its
	// run commit together, and not the Client's or a Mailer's: each has its own runs.
	Queue Queue

	// Sender sends each text to the provider. Required.
	Sender TextSender

	// EventQueue applies the provider's events, which RecordEvent stores: a queue of its
	// own, on herald's database. Required to record events.
	EventQueue Queue

	// Lookup asks the provider what came of a text whose callbacks haven't come, for
	// Sweep, as twilio.API does. Sweep alone needs it.
	Lookup TextLookup

	// LookupAfter is when a text accepted or unknown with no outcome is next asked about,
	// the first after it settled so, each next after the last. Nil is DefaultLookupAfter().
	LookupAfter []time.Duration

	// Retry is how long to wait after each send the provider defers before sending again.
	// Nil is DefaultTextRetry; empty, none. A text deferred once more fails as exhausted.
	Retry []time.Duration

	// SendLimit bounds one send, as MailerConfig.SendLimit. Default 2 minutes.
	SendLimit time.Duration

	// ShutdownGrace is how long a send already under way may go on once its run's context
	// ends, as MailerConfig.ShutdownGrace. Default 5 seconds; negative, none.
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
// that records it, as MailerHooks: an error rolls it back, and the record is made again from
// the send's answer, which is kept.
type TexterHooks struct {
	// OnTextFailed is told of each text that fails for good.
	OnTextFailed func(ctx context.Context, tx pgx.Tx, t SettledText) error

	// OnTextUnknown is told of each text sent whose answer was lost: the provider may have
	// accepted it, so herald won't send it again.
	OnTextUnknown func(ctx context.Context, tx pgx.Tx, t SettledText) error

	// OnProviderHeld is told when the provider is first held: it couldn't be reached,
	// refused the account, or limited its rate. Every text waits, uncounted, until it can be
	// sent. It comes once a spell.
	OnProviderHeld func(ctx context.Context, tx pgx.Tx, p ProviderHold) error

	// OnProviderRecovered is told when a held provider next accepts a text, ending the spell
	// OnProviderHeld told of: the provider as it was in the spell.
	OnProviderRecovered func(ctx context.Context, tx pgx.Tx, p ProviderHold) error

	// OnEventApplied is told of each event applied to a text or a number.
	OnEventApplied func(ctx context.Context, tx pgx.Tx, e AppliedTextEvent) error
}

// SettledText is a text a hook is told of, as it is settled.
type SettledText struct {
	ID        TextID
	Tenant    Tenant
	Recipient string
	State     TextState
	// Failure says why a failed text failed; "" otherwise.
	Failure TextFailure
	Err     error
}

// ProviderHold is the hold on the provider every text goes through.
type ProviderHold struct {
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

// DefaultTextRetry is the waits between sends the provider defers: about ten hours in all,
// as long as a provider queues a text.
func DefaultTextRetry() []time.Duration {
	return []time.Duration{time.Minute, 5 * time.Minute, 15 * time.Minute, time.Hour, 3 * time.Hour, 6 * time.Hour}
}

// Texter stores texts and sends them through a Queue and a provider, one recipient each.
// It is safe for concurrent use.
type Texter struct {
	db          DB
	queries     *dbsqlc.Queries
	schema      string
	sql         *schemaSQL
	queue       Queue
	events      Queue
	sender      TextSender
	lookup      TextLookup
	lookupAfter []time.Duration
	retention   time.Duration
	retry       []time.Duration
	sendLimit   time.Duration
	// grace is negative for none.
	grace  time.Duration
	logger *slog.Logger
	hooks  TexterHooks
	now    func() time.Time
}

// NewTexter returns a Texter that runs its statements on db, usually a *pgxpool.Pool.
func NewTexter(db DB, cfg TexterConfig) (*Texter, error) {
	if db == nil {
		return nil, errors.New("herald: nil DB")
	}
	if cfg.Queue == nil {
		return nil, errors.New("herald: TexterConfig.Queue is required")
	}
	if cfg.Sender == nil {
		return nil, errors.New("herald: TexterConfig.Sender is required")
	}
	if cfg.Schema == "" {
		cfg.Schema = "herald"
	}
	if !identifier.MatchString(cfg.Schema) || len(cfg.Schema) > 63 {
		return nil, fmt.Errorf("herald: schema %q is not a lower-case SQL identifier", cfg.Schema)
	}
	if cfg.Retry == nil {
		cfg.Retry = DefaultTextRetry()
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
	return &Texter{
		db: db, queries: dbsqlc.New(), schema: cfg.Schema, sql: newSchemaSQL(cfg.Schema),
		queue: cfg.Queue, events: cfg.EventQueue, sender: cfg.Sender, lookup: cfg.Lookup, lookupAfter: cfg.LookupAfter, retention: cfg.Retention, retry: cfg.Retry,
		sendLimit: cfg.SendLimit, grace: cfg.ShutdownGrace, logger: cfg.Logger, hooks: cfg.Hooks,
		now: cfg.Now,
	}, nil
}

// With returns a Texter that runs its statements on db, typically the caller's
// transaction: a text sent through it is sent only if that transaction commits.
func (t *Texter) With(db DB) *Texter {
	bound := *t
	bound.db = db
	return &bound
}

// Schema returns the schema the texter's tables are in.
func (t *Texter) Schema() string { return t.schema }

// Migrate creates or upgrades herald's schema, as Client.Migrate.
func (t *Texter) Migrate(ctx context.Context) error { return migrate(ctx, t.db, t.schema, t.sql) }

// Migrations returns the steps Migrate applies, as Client.Migrations.
func (t *Texter) Migrations() ([]Migration, error) { return schemaMigrations(t.schema, t.sql) }

// MaxAttempts is the most sends of a text the provider answers about: the first and its
// retries.
func (t *Texter) MaxAttempts() int { return len(t.retry) + 1 }

func (t *Texter) conn() templated { return t.on(t.db) }

func (t *Texter) on(db DB) templated { return templated{db: db, sql: t.sql} }

func (t *Texter) clock() *time.Time {
	if t.now == nil {
		return nil
	}
	n := t.now()
	return &n
}

func (t *Texter) inTx(ctx context.Context, fn func(pgx.Tx) error) error {
	return pgx.BeginFunc(ctx, t.db, fn)
}

// lookupAt is when a text looked up lookups times is next, or nil once it is done.
func (t *Texter) lookupAt(now time.Time, lookups int) *time.Time {
	if lookups >= len(t.lookupAfter) {
		return nil
	}
	n := now.Add(t.lookupAfter[lookups])
	return &n
}

// TextID identifies a text. Its text form is a UUID, which the provider's callbacks name.
type TextID uuid.UUID

// ParseTextID parses the text form of a TextID.
func ParseTextID(s string) (TextID, error) {
	id, err := uuid.Parse(s)
	if err != nil {
		return TextID{}, fmt.Errorf("%w: %w", ErrInvalidID, err)
	}
	return TextID(id), nil
}

func (id TextID) String() string { return uuid.UUID(id).String() }

func (id TextID) MarshalText() ([]byte, error) { return uuid.UUID(id).MarshalText() }

func (id *TextID) UnmarshalText(b []byte) error {
	if err := (*uuid.UUID)(id).UnmarshalText(b); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidID, err)
	}
	return nil
}

// TextState is where a text is.
type TextState string

const (
	TextQueued TextState = "queued"
	// TextAccepted is a text the provider took.
	TextAccepted TextState = "accepted"
	// TextSent, TextDelivered and TextUndelivered come from the provider's events: sent to
	// the carrier, delivered to the handset, or not deliverable.
	TextSent        TextState = "sent"
	TextDelivered   TextState = "delivered"
	TextUndelivered TextState = "undelivered"
	TextFailed      TextState = "failed"
	// TextUnknown is a text sent whose answer was lost: it may have been accepted.
	TextUnknown TextState = "unknown"
)

// TextFailure says why a text failed.
type TextFailure string

const (
	// TextFailureRefused is a permanent refusal of the text by the provider.
	TextFailureRefused TextFailure = "refused"
	// TextFailureRejected is a permanent refusal for the recipient's number.
	TextFailureRejected TextFailure = "rejected"
	// TextFailureSuppressed is a text to a number that is suppressed: it wasn't sent.
	TextFailureSuppressed TextFailure = "suppressed"
	// TextFailureExpired is a text that couldn't be sent by its NotAfter.
	TextFailureExpired TextFailure = "expired"
	// TextFailureExhausted is a text the provider deferred more times than
	// TexterConfig.Retry allows.
	TextFailureExhausted TextFailure = "exhausted"
	// TextFailureInvalid is a text that couldn't be sent as it was.
	TextFailureInvalid TextFailure = "invalid"
	// TextFailureAbandoned is a text its queue gave up on before sending it.
	TextFailureAbandoned TextFailure = "abandoned"
)

// Provider returns the provider's hold, as a health check would read it.
func (t *Texter) Provider(ctx context.Context) (ProviderHold, error) {
	row, err := t.queries.SMSProviderState(ctx, t.conn())
	if err != nil {
		return ProviderHold{}, err
	}
	p := ProviderHold{Holds: int(row.Holds), Err: row.LastError}
	if row.HeldUntil != nil && row.HeldSince != nil {
		p.HeldUntil, p.HeldSince = *row.HeldUntil, *row.HeldSince
	}
	return p, nil
}
