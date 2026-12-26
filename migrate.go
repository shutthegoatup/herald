package herald

import (
	"context"
	"embed"
	"fmt"
	"io/fs"
	"slices"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
)

//go:embed migrations/*.sql
var migrationFiles embed.FS

type migration struct {
	version int
	sql     string
}

// migrations returns the embedded migrations in order. Each file is named NNN_name.sql.
func migrations() ([]migration, error) {
	names, err := fs.Glob(migrationFiles, "migrations/*.sql")
	if err != nil {
		return nil, err
	}
	slices.Sort(names)
	all := make([]migration, 0, len(names))
	for i, name := range names {
		prefix, _, _ := strings.Cut(strings.TrimPrefix(name, "migrations/"), "_")
		version, err := strconv.Atoi(prefix)
		if err != nil || version != i+1 {
			return nil, fmt.Errorf("herald: migration %s is out of sequence", name)
		}
		body, err := migrationFiles.ReadFile(name)
		if err != nil {
			return nil, err
		}
		all = append(all, migration{version: version, sql: string(body)})
	}
	return all, nil
}

func createSchema(schema string) string { return "CREATE SCHEMA IF NOT EXISTS " + schema }

func createMigrationTable(schema string) string {
	return "CREATE TABLE IF NOT EXISTS " + schema +
		".migration (version integer PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now())"
}

// Migration is one step of herald's schema.
type Migration struct {
	Version int
	// SQL is the step's statements, written for the client's schema. They end by recording
	// the version as applied.
	SQL string
}

// Migrations returns the steps Migrate applies to an empty database, for a host that runs
// its DDL through its own tooling. Run each in a transaction of its own, in order, as one
// may use an enum value an earlier one added; Migrate then finds the work done.
func (c *Client) Migrations() ([]Migration, error) { return schemaMigrations(c.schema, c.sql) }

func schemaMigrations(schemaName string, sql *schemaSQL) ([]Migration, error) {
	all, err := migrations()
	if err != nil {
		return nil, err
	}
	schema := pgx.Identifier{schemaName}.Sanitize()
	out := make([]Migration, len(all))
	for i, m := range all {
		var b strings.Builder
		if i == 0 {
			fmt.Fprintf(&b, "%s;\n\n%s;\n\n", createSchema(schema), createMigrationTable(schema))
		}
		b.WriteString(strings.TrimSpace(sql.rewrite(m.sql)))
		fmt.Fprintf(&b, "\n\nINSERT INTO %s.migration (version) VALUES (%d);\n", schema, m.version)
		out[i] = Migration{Version: m.version, SQL: b.String()}
	}
	return out, nil
}

// Migrate creates or upgrades herald's schema. Racing calls are safe: one migrates and the rest find the work
// done. Each migration commits on its own: one that fails leaves those before it applied. It returns ErrSchemaVersion if the schema is newer than this version of herald
// knows.
func (c *Client) Migrate(ctx context.Context) error { return migrate(ctx, c.db, c.schema, c.sql) }

func migrate(ctx context.Context, db DB, schemaName string, sql *schemaSQL) error {
	all, err := migrations()
	if err != nil {
		return err
	}
	schema := pgx.Identifier{schemaName}.Sanitize()
	// Each migration commits on its own, so one can use an enum value an earlier one added,
	// which Postgres refuses within the transaction that added it.
	for {
		var done bool
		err := pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", "herald.migrate."+schemaName); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, createSchema(schema)); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, createMigrationTable(schema)); err != nil {
				return err
			}
			var current int
			if err := tx.QueryRow(ctx, "SELECT coalesce(max(version), 0) FROM "+schema+".migration").Scan(&current); err != nil {
				return err
			}
			if current > len(all) {
				return fmt.Errorf("%w: schema %q is at version %d, this herald knows %d", ErrSchemaVersion, schemaName, current, len(all))
			}
			if done = current == len(all); done {
				return nil
			}
			m := all[current]
			if _, err := tx.Exec(ctx, sql.rewrite(m.sql)); err != nil {
				return fmt.Errorf("herald: migration %d: %w", m.version, err)
			}
			_, err := tx.Exec(ctx, "INSERT INTO "+schema+".migration (version) VALUES ($1)", m.version)
			return err
		})
		if err != nil || done {
			return err
		}
	}
}
