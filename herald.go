package herald

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/shutthegoatup/herald/internal/dbsqlc"
	"github.com/shutthegoatup/herald/webhooks"
)

// DB is what a Client runs statements on: a *pgxpool.Pool, a *pgx.Conn or a pgx.Tx.
type DB interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	Begin(ctx context.Context) (pgx.Tx, error)
}

// SecretOwner is the endpoint a secret signs for. A Sealer can bind the sealed text to it,
// as an AEAD's associated data, so a sealed secret copied to another endpoint won't open.
type SecretOwner struct {
	Tenant   Tenant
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
}

// Config configures a Client. Sealer is required.
type Config struct {
	// Schema holds herald's tables. Default "herald". It must be a lower-case SQL identifier.
	Schema string

	Sealer Sealer

	// Sender decides which URLs an endpoint may have. Default webhooks.NewSender with the
	// zero Options: https and public addresses only.
	Sender *webhooks.Sender

	Hooks Hooks

	// RotationOverlap is how long a rotated-out secret keeps signing, so receivers can
	// switch. Default 24 hours.
	RotationOverlap time.Duration

	// Now replaces the database's clock, for tests. Nil uses the database's clock, which
	// every statement reads, so hosts with skewed clocks agree.
	Now func() time.Time
}

const defaultRotationOverlap = 24 * time.Hour

// Client stores endpoints and their secrets in one schema. It is safe for concurrent use.
type Client struct {
	db      DB
	queries *dbsqlc.Queries
	schema  string
	sql     *schemaSQL
	sealer  Sealer
	sender  *webhooks.Sender
	hooks   Hooks
	overlap time.Duration
	now     func() time.Time
}

var identifier = regexp.MustCompile(`^[a-z_][a-z0-9_]*$`)

// New returns a Client that runs its statements on db, usually a *pgxpool.Pool.
func New(db DB, cfg Config) (*Client, error) {
	if db == nil {
		return nil, errors.New("herald: nil DB")
	}
	if cfg.Sealer == nil {
		return nil, errors.New("herald: Config.Sealer is required")
	}
	if cfg.Schema == "" {
		cfg.Schema = "herald"
	}
	if !identifier.MatchString(cfg.Schema) || len(cfg.Schema) > 63 {
		return nil, fmt.Errorf("herald: schema %q is not a lower-case SQL identifier", cfg.Schema)
	}
	if cfg.Sender == nil {
		cfg.Sender = webhooks.NewSender(webhooks.Options{})
	}
	switch {
	case cfg.RotationOverlap == 0:
		cfg.RotationOverlap = defaultRotationOverlap
	case cfg.RotationOverlap < 0:
		return nil, fmt.Errorf("herald: RotationOverlap %v is negative", cfg.RotationOverlap)
	}
	return &Client{
		db:      db,
		queries: dbsqlc.New(),
		schema:  cfg.Schema,
		sql:     newSchemaSQL(cfg.Schema),
		sealer:  cfg.Sealer,
		sender:  cfg.Sender,
		hooks:   cfg.Hooks,
		overlap: cfg.RotationOverlap,
		now:     cfg.Now,
	}, nil
}

// With returns a Client that runs its statements on db, typically the caller's
// transaction: a change made through it takes effect only if that transaction commits.
func (c *Client) With(db DB) *Client {
	bound := *c
	bound.db = db
	return &bound
}

// Schema returns the schema the client's tables are in.
func (c *Client) Schema() string { return c.schema }

func (c *Client) conn() templated { return templated{db: c.db, sql: c.sql} }

// clock returns the time to pass to statements: nil means the database's own.
func (c *Client) clock() *time.Time {
	if c.now == nil {
		return nil
	}
	t := c.now()
	return &t
}

// inTx runs fn in a transaction, or in a savepoint when the client is bound to one.
func (c *Client) inTx(ctx context.Context, fn func(templated) error) error {
	return pgx.BeginFunc(ctx, c.db, func(tx pgx.Tx) error {
		return fn(templated{db: tx, sql: c.sql})
	})
}

// schemaSQL rewrites the schema marker in sqlc's queries, once per query.
type schemaSQL struct {
	prefix string
	cache  sync.Map
}

const schemaMarker = "/* TEMPLATE: schema */"

func newSchemaSQL(schema string) *schemaSQL {
	return &schemaSQL{prefix: pgx.Identifier{schema}.Sanitize() + "."}
}

func (s *schemaSQL) rewrite(query string) string {
	if done, ok := s.cache.Load(query); ok {
		return done.(string)
	}
	done := strings.ReplaceAll(query, schemaMarker, s.prefix)
	s.cache.Store(query, done)
	return done
}

// templated is a dbsqlc.DBTX that rewrites the schema marker before each statement.
type templated struct {
	db  DB
	sql *schemaSQL
}

func (t templated) Exec(ctx context.Context, query string, args ...any) (pgconn.CommandTag, error) {
	return t.db.Exec(ctx, t.sql.rewrite(query), args...)
}

func (t templated) Query(ctx context.Context, query string, args ...any) (pgx.Rows, error) {
	return t.db.Query(ctx, t.sql.rewrite(query), args...)
}

func (t templated) QueryRow(ctx context.Context, query string, args ...any) pgx.Row {
	return t.db.QueryRow(ctx, t.sql.rewrite(query), args...)
}
