// Package store is herald's schema in Postgres: the migrations that make it, and the handle
// a channel runs its queries on. The channels share one schema and its migrations, and each
// reads and writes only its own tables.
package store

import (
	"context"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/shutthegoatup/herald"
	"github.com/shutthegoatup/herald/internal/dbsqlc"
)

// DefaultRetention is how long a channel's Prune keeps what it stored.
const DefaultRetention = 90 * 24 * time.Hour

// DB runs statements on herald's schema of a database.
type DB struct {
	db     herald.DB
	schema string
	sql    *schemaSQL
	now    func() time.Time
}

var identifier = regexp.MustCompile(`^[a-z_][a-z0-9_]*$`)

// Open returns the schema named, "" being "herald", on db. now replaces the database's
// clock, unless it is nil.
func Open(db herald.DB, schema string, now func() time.Time) (DB, error) {
	if schema == "" {
		schema = "herald"
	}
	if !identifier.MatchString(schema) || len(schema) > 63 {
		return DB{}, fmt.Errorf("herald: schema %q is not a lower-case SQL identifier", schema)
	}
	return DB{db: db, schema: schema, sql: newSchemaSQL(schema), now: now}, nil
}

// With returns the schema on db, typically a caller's transaction.
func (d DB) With(db herald.DB) DB {
	d.db = db
	return d
}

// Schema returns the schema's name.
func (d DB) Schema() string { return d.schema }

// BoundToTx says whether d is on a caller's transaction.
func (d DB) BoundToTx() bool {
	_, ok := d.db.(pgx.Tx)
	return ok
}

// Conn is what queries outside a transaction run on.
func (d DB) Conn() dbsqlc.DBTX { return d.On(d.db) }

// On is what queries run on in db, such as a transaction of InTx's.
func (d DB) On(db herald.DB) dbsqlc.DBTX { return templated{db: db, sql: d.sql} }

// Clock returns the time to pass to statements: nil means the database's own.
func (d DB) Clock() *time.Time {
	if d.now == nil {
		return nil
	}
	t := d.now()
	return &t
}

// InTx runs fn in a transaction, or in a savepoint when d is on one.
func (d DB) InTx(ctx context.Context, fn func(pgx.Tx) error) error {
	return pgx.BeginFunc(ctx, d.db, fn)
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
	db  herald.DB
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

// ValidTenant says whether the tenant can be stored.
func ValidTenant(t herald.Tenant) bool { return t != "" && len(t) <= 255 && ValidText(string(t)) }

// ValidText says whether Postgres can hold the text, which it can't with a NUL.
func ValidText(s string) bool { return utf8.ValidString(s) && !strings.ContainsRune(s, 0) }

const (
	defaultBatch = 50
	maxBatch     = 500
)

// BatchSize is the rows a call given limit reads or deletes: 0 is 50, and one negative or
// over 500 is ErrInvalidLimit.
func BatchSize(limit int) (int, error) {
	if limit < 0 || limit > maxBatch {
		return 0, herald.ErrInvalidLimit
	}
	if limit == 0 {
		return defaultBatch, nil
	}
	return limit, nil
}

const (
	// RecordTimeout bounds recording what was already sent, and what a fault writes. It
	// doesn't end with the run's context: a record lost to shutdown would send a webhook
	// again or leave an email unknown, and a fault at the run's deadline would never count.
	RecordTimeout = 15 * time.Second
	// RecordTries is how many times a record that fails is tried.
	RecordTries = 3
)

// Outlive bounds a write made for a run that has failed or sent, so it outlives the run's
// own cancellation and deadline.
func Outlive(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), RecordTimeout)
}

// ErrorText is an error as its column holds it: "" for none.
func ErrorText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}
