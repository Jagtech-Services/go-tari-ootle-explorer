package db

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"
)

// connectOrSkip connects to the test Postgres (testDSN), skipping the test when there
// is none.
// The skip message names no DSN: it can carry a password.
func connectOrSkip(t *testing.T) *DB {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	database, err := Connect(ctx, testDSN())
	if err != nil {
		t.Skip("SKIP: no reachable Postgres (set TEST_POSTGRES_DSN)")
	}
	t.Cleanup(database.Close)
	return database
}

// requireLockFree fails the test unless a new session can take the migration lock at
// once. Session-level advisory locks are re-entrant, so the check must not run on a
// connection of the pool under test: it could be the session holding the lock.
func requireLockFree(ctx context.Context, t *testing.T, when string) {
	t.Helper()
	other := connectOrSkip(t)
	conn, err := other.Pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("%s: acquire: %v", when, err)
	}
	defer conn.Release()
	var free bool
	if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock($1)`, migrateLockKey).Scan(&free); err != nil {
		t.Fatalf("%s: try the migration lock: %v", when, err)
	}
	if !free {
		t.Fatalf("%s: the migration lock is still held", when)
	}
	if _, err := conn.Exec(ctx, `SELECT pg_advisory_unlock($1)`, migrateLockKey); err != nil {
		t.Fatalf("%s: release the migration lock: %v", when, err)
	}
}

// migrationVersions returns the embedded migrations' versions.
func migrationVersions(t *testing.T) []string {
	t.Helper()
	versions, err := embeddedVersions()
	if err != nil {
		t.Fatalf("embedded migrations: %v", err)
	}
	return versions
}

// TestMigrate_ConcurrentStartsSerialize: the binaries call Migrate at startup, and
// may start at once. Every start must succeed, and every migration must be applied
// once.
func TestMigrate_ConcurrentStartsSerialize(t *testing.T) {
	setup := connectOrSkip(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	const starts = 6
	for round := 0; round < 5; round++ {
		if _, err := setup.Pool.Exec(ctx, `DROP TABLE IF EXISTS schema_migrations, ootle_blocks, validators, burn_claims, template_registry CASCADE`); err != nil {
			t.Fatalf("cleanup before round %d: %v", round, err)
		}

		dbs := make([]*DB, starts)
		for i := range dbs {
			dbs[i] = connectOrSkip(t)
		}
		errs := make([]error, starts)
		begin := make(chan struct{})
		var wg sync.WaitGroup
		for i := range dbs {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-begin
				errs[i] = dbs[i].Migrate(ctx)
			}()
		}
		close(begin)
		wg.Wait()
		for i, err := range errs {
			if err != nil {
				t.Errorf("round %d: Migrate #%d: %v", round, i, err)
			}
		}

		var applied int
		if err := setup.Pool.QueryRow(ctx, `SELECT count(*) FROM schema_migrations`).Scan(&applied); err != nil {
			t.Fatalf("round %d: count schema_migrations: %v", round, err)
		}
		if want := len(migrationVersions(t)); applied != want {
			t.Errorf("round %d: schema_migrations holds %d row(s), want %d", round, applied, want)
		}
		if t.Failed() {
			return
		}
	}
}

// TestMigrate_WaitsForTheMigrationLock: Migrate does not start while another
// session holds the migration lock, and goes on once it is released.
func TestMigrate_WaitsForTheMigrationLock(t *testing.T) {
	holder := connectOrSkip(t)
	migrator := connectOrSkip(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	conn, err := holder.Pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}
	defer conn.Release()
	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock($1)`, migrateLockKey); err != nil {
		t.Fatalf("take the migration lock: %v", err)
	}

	done := make(chan error, 1)
	go func() { done <- migrator.Migrate(ctx) }()
	select {
	case err := <-done:
		t.Fatalf("Migrate returned %v while another session held the migration lock", err)
	case <-time.After(300 * time.Millisecond):
	}

	if _, err := conn.Exec(ctx, `SELECT pg_advisory_unlock($1)`, migrateLockKey); err != nil {
		t.Fatalf("release the migration lock: %v", err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Migrate after the lock was released: %v", err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("Migrate did not go on after the lock was released")
	}
}

// TestMigrate_ReleasesTheLock: after Migrate returns, with or without an error,
// another session can take the migration lock at once.
func TestMigrate_ReleasesTheLock(t *testing.T) {
	database := connectOrSkip(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if _, err := database.Pool.Exec(ctx, `DROP TABLE IF EXISTS schema_migrations, ootle_blocks, validators, burn_claims, template_registry CASCADE`); err != nil {
		t.Fatalf("cleanup: %v", err)
	}
	if err := database.Migrate(ctx); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	requireLockFree(ctx, t, "after a migration")

	// A schema_migrations table Migrate cannot read makes it fail.
	if _, err := database.Pool.Exec(ctx, `DROP TABLE schema_migrations; CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY)`); err != nil {
		t.Fatalf("break schema_migrations: %v", err)
	}
	if err := database.Migrate(ctx); err == nil {
		t.Fatal("Migrate over an unreadable schema_migrations: want an error")
	}
	requireLockFree(ctx, t, "after a failed migration")

	if _, err := database.Pool.Exec(ctx, `DROP TABLE IF EXISTS schema_migrations, ootle_blocks, validators, burn_claims, template_registry CASCADE`); err != nil {
		t.Fatalf("cleanup: %v", err)
	}
}

// TestMigrate_StopsWaitingWhenTheContextEnds: a Migrate waiting for the migration
// lock returns when its context ends, and leaves no lock behind.
func TestMigrate_StopsWaitingWhenTheContextEnds(t *testing.T) {
	holder := connectOrSkip(t)
	migrator := connectOrSkip(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	conn, err := holder.Pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}
	defer conn.Release()
	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock($1)`, migrateLockKey); err != nil {
		t.Fatalf("take the migration lock: %v", err)
	}

	waitCtx, waitCancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer waitCancel()
	err = migrator.Migrate(waitCtx)
	if err == nil || !strings.Contains(err.Error(), "wait for the migration lock") {
		t.Fatalf("Migrate with a context that ends while waiting: %v, want the wait's error", err)
	}

	if _, err := conn.Exec(ctx, `SELECT pg_advisory_unlock($1)`, migrateLockKey); err != nil {
		t.Fatalf("release the migration lock: %v", err)
	}
	requireLockFree(ctx, t, "after Migrate gave up waiting")
}
