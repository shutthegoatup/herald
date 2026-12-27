package herald

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// DB is what herald runs statements on: a *pgxpool.Pool, a *pgx.Conn or a pgx.Tx.
type DB interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	Begin(ctx context.Context) (pgx.Tx, error)
}

// Tenant is whoever owns an endpoint, an email or a text in the application: an account, an
// organisation. herald only keeps tenants apart.
type Tenant string

// Migration is one step of herald's schema.
type Migration struct {
	Version int
	// SQL is the step's statements, written for the caller's schema. They end by recording
	// the version as applied.
	SQL string
}

var (
	// ErrNotFound is what was asked for, an endpoint, a message or its delivery, an email or
	// a text, its events or a suppression, that doesn't exist, or belongs to another tenant.
	ErrNotFound = errors.New("herald: not found")

	// ErrSchemaVersion reports a database schema newer than this version of herald.
	ErrSchemaVersion = errors.New("herald: the schema is newer than this version of herald")

	// ErrInvalidID is text that isn't an id.
	ErrInvalidID = errors.New("herald: invalid id")

	ErrInvalidTenant = errors.New("herald: the tenant must be 1 to 255 bytes of UTF-8, without NUL")
	ErrInvalidLimit  = errors.New("herald: the limit must be between 0 and 500")

	// ErrProviderBusy is what a lookup's error wraps when the provider refused it for its
	// rate, as Twilio's 429: a Sweep stops there, and the message is asked about again
	// shortly, uncounted, rather than every message due being asked of a provider that won't
	// answer.
	ErrProviderBusy = errors.New("herald: the provider is busy")
)
