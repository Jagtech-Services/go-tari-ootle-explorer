// Package dbtest holds helpers for tests that run against Postgres.
package dbtest

import (
	"context"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Tables returns every table internal/db's migrations create, and schema_migrations.
// internal/db's tests check it against the tables Migrate creates, so a migration
// that adds a table fails them until the table is listed here.
func Tables() []string {
	return []string{
		"schema_migrations",
		"ootle_blocks",
		"validators",
		"burn_claims",
		"template_registry",
		"epoch_checkpoints",
	}
}

// Reset drops every table in Tables, so that the next Migrate starts from an empty
// database. It refuses, dropping nothing, a database whose name does not contain
// "test" (checkTestDatabase): a test pointed at a database the binaries use must not
// wipe it.
func Reset(ctx context.Context, pool *pgxpool.Pool) error {
	return reset(ctx, pool)
}

// conn is what reset needs of a connection; *pgxpool.Pool has it.
type conn interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

func reset(ctx context.Context, c conn) error {
	var name string
	if err := c.QueryRow(ctx, "SELECT current_database()").Scan(&name); err != nil {
		return fmt.Errorf("dbtest: read the database's name: %w", err)
	}
	if err := checkTestDatabase(name); err != nil {
		return err
	}
	_, err := c.Exec(ctx, "DROP TABLE IF EXISTS "+strings.Join(Tables(), ", ")+" CASCADE")
	return err
}

// checkTestDatabase accepts only a database whose name contains "test".
func checkTestDatabase(name string) error {
	if !strings.Contains(name, "test") {
		return fmt.Errorf("dbtest: refusing to drop the tables of database %q: its name does not contain \"test\", so it may be one the binaries use", name)
	}
	return nil
}
