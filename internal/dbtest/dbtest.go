// Package dbtest holds helpers for tests that run against Postgres.
package dbtest

import (
	"context"
	"strings"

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
// database.
func Reset(ctx context.Context, pool *pgxpool.Pool) error {
	_, err := pool.Exec(ctx, "DROP TABLE IF EXISTS "+strings.Join(Tables(), ", ")+" CASCADE")
	return err
}
