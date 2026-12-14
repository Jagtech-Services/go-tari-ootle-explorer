// Package db provides this repo's Postgres access layer: a minimal, hand-rolled
// embedded-SQL migration runner, mirroring go-tari-explorer's internal/db/db.go pattern
// (embedded *.up.sql files via //go:embed, a schema_migrations tracking table, a
// DB.Migrate method) rather than pulling in a full migration framework like
// golang-migrate.
//
// Schema is intentionally minimal-viable for v1 (see migrations/0001_init.up.sql) and
// is expected to grow incrementally as internal/explorer, internal/vnhealth,
// internal/burnclaim, and internal/registry gain real functionality - don't over-build
// this layer ahead of what's actually needed yet.
package db

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed migrations/*.up.sql
var migrationFS embed.FS

// DB wraps a pgx connection pool.
type DB struct {
	Pool *pgxpool.Pool
}

// Connect opens a pgx pool against dsn and returns a ready-to-use DB. Callers are
// responsible for calling Close when done. dsn is a standard Postgres connection
// string, e.g. "postgres://user:pass@localhost:5432/tari_ootle_explorer?sslmode=disable".
func Connect(ctx context.Context, dsn string) (*DB, error) {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		var parseErr *pgconn.ParseConfigError
		if errors.As(err, &parseErr) {
			// pgx's message quotes the DSN and masks its password only best effort,
			// so none of it is passed on.
			return nil, errors.New("db: connect: the Postgres DSN does not parse (the parser's message is left out: it can quote the password)")
		}
		return nil, fmt.Errorf("db: connect: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("db: ping: %w", err)
	}
	return &DB{Pool: pool}, nil
}

// Close releases the underlying connection pool.
func (d *DB) Close() {
	d.Pool.Close()
}

// migrateLockKey is the Postgres advisory lock Migrate holds while it migrates. The
// value is arbitrary ("tariootl" in ASCII) but must never change: two binaries
// using different keys would migrate at once.
const migrateLockKey int64 = 0x7461_7269_6f6f_746c

// unlockTimeout bounds Migrate's release of the migration lock.
const unlockTimeout = 5 * time.Second

// Migrate applies every embedded *.up.sql migration that hasn't already been recorded
// in schema_migrations, in filename order, each inside its own transaction. See the
// package doc comment for why this is a small hand-rolled runner rather than
// golang-migrate: migrations/*.up.sql is already named in golang-migrate's
// <version>_<name>.up.sql convention, so swapping to it later (if this schema ever
// grows enough to earn golang-migrate's down-migration/dirty-state tooling) is a
// drop-in change, not a rewrite.
//
// Every binary calls Migrate at startup, and they may start at once, so Migrate runs
// on one connection holding a session-level advisory lock (migrateLockKey): the first
// caller migrates while the others wait for the lock, then find every migration
// applied. Without it, concurrent first starts fail on Postgres's catalog (two
// CREATE TABLE IF NOT EXISTS of one table) or on a duplicate schema_migrations row.
// The lock is released when Migrate returns; if it cannot be, the connection is
// closed, which releases it, rather than returned to the pool still holding it.
func (d *DB) Migrate(ctx context.Context) error {
	conn, err := d.Pool.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("db: migrate: acquire a connection: %w", err)
	}
	defer conn.Release()

	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock($1)`, migrateLockKey); err != nil {
		// The wait can end with an error after the lock was granted; closing the
		// session releases it either way.
		closeConn(ctx, conn)
		return fmt.Errorf("db: migrate: wait for the migration lock: %w", err)
	}
	defer unlockMigrations(ctx, conn)

	return migrate(ctx, conn)
}

// unlockMigrations releases the migration lock conn holds, closing conn when it
// cannot.
func unlockMigrations(ctx context.Context, conn *pgxpool.Conn) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), unlockTimeout)
	defer cancel()
	var released bool
	if err := conn.QueryRow(ctx, `SELECT pg_advisory_unlock($1)`, migrateLockKey).Scan(&released); err != nil || !released {
		closeConn(ctx, conn)
	}
}

// closeConn closes conn's session, so that conn.Release drops it from the pool.
func closeConn(ctx context.Context, conn *pgxpool.Conn) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), unlockTimeout)
	defer cancel()
	_ = conn.Conn().Close(ctx)
}

// embeddedVersions returns the embedded migrations' versions, in the order Migrate
// applies them.
func embeddedVersions() ([]string, error) {
	entries, err := fs.Glob(migrationFS, "migrations/*.up.sql")
	if err != nil {
		return nil, err
	}
	sort.Strings(entries)
	versions := make([]string, len(entries))
	for i, entry := range entries {
		versions[i] = strings.TrimSuffix(strings.TrimPrefix(entry, "migrations/"), ".up.sql")
	}
	return versions, nil
}

// migrate applies the pending migrations on conn, which holds the migration lock.
func migrate(ctx context.Context, conn *pgxpool.Conn) error {
	if _, err := conn.Exec(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (version TEXT PRIMARY KEY, applied_at TIMESTAMPTZ NOT NULL DEFAULT now())`); err != nil {
		return fmt.Errorf("db: migrate: create schema_migrations: %w", err)
	}

	versions, err := embeddedVersions()
	if err != nil {
		return fmt.Errorf("db: migrate: glob: %w", err)
	}

	for _, version := range versions {
		var alreadyApplied bool
		err := conn.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM schema_migrations WHERE version = $1)`, version).Scan(&alreadyApplied)
		if err != nil {
			return fmt.Errorf("db: migrate: check %s: %w", version, err)
		}
		if alreadyApplied {
			continue
		}

		entry := "migrations/" + version + ".up.sql"
		sqlBytes, err := migrationFS.ReadFile(entry)
		if err != nil {
			return fmt.Errorf("db: migrate: read %s: %w", entry, err)
		}

		tx, err := conn.Begin(ctx)
		if err != nil {
			return fmt.Errorf("db: migrate: begin %s: %w", version, err)
		}
		if _, err := tx.Exec(ctx, string(sqlBytes)); err != nil {
			_ = tx.Rollback(ctx)
			return fmt.Errorf("db: migrate: apply %s: %w", version, err)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO schema_migrations (version) VALUES ($1)`, version); err != nil {
			_ = tx.Rollback(ctx)
			return fmt.Errorf("db: migrate: record %s: %w", version, err)
		}
		if err := tx.Commit(ctx); err != nil {
			return fmt.Errorf("db: migrate: commit %s: %w", version, err)
		}
	}
	return nil
}
