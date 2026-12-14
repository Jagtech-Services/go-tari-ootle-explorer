package db

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// burnClaimsTestDB connects to TEST_POSTGRES_DSN and migrates it, and skips the test
// when it is not set or not reachable. It never resets the database: the rows a test
// writes start with the prefix it returns, and are deleted when the test ends.
func burnClaimsTestDB(t *testing.T) (*DB, string) {
	t.Helper()
	dsn := os.Getenv("TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("SKIP: TEST_POSTGRES_DSN is not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	database, err := Connect(ctx, dsn)
	if err != nil {
		t.Skipf("SKIP: no reachable Postgres at TEST_POSTGRES_DSN: %v", err)
	}
	t.Cleanup(database.Close)
	if err := database.Migrate(ctx); err != nil {
		t.Fatalf("Migrate() error = %v", err)
	}
	prefix := fmt.Sprintf("bct%d-", time.Now().UnixNano())
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := database.Pool.Exec(ctx, `DELETE FROM burn_claims WHERE l1_burn_tx_hash LIKE $1 OR commitment LIKE $1`, prefix+"%"); err != nil {
			t.Errorf("delete the test's burn_claims rows: %v", err)
		}
	})
	return database, prefix
}

// burnRow reads the burn_claims row whose commitment is commitment.
func burnRow(t *testing.T, database *DB, commitment string) (BurnClaim, bool) {
	t.Helper()
	var b BurnClaim
	err := database.Pool.QueryRow(context.Background(), `
		SELECT l1_burn_tx_hash, commitment, burn_height, status FROM burn_claims WHERE commitment = $1
	`, commitment).Scan(&b.L1BurnTxHash, &b.Commitment, &b.BurnHeight, &b.Status)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return BurnClaim{}, false
		}
		t.Fatalf("read burn_claims row %s: %v", commitment, err)
	}
	return b, true
}

// TestInsertPendingBurnClaim_ConflictNamesBothBurns: each conflict returns a
// *BurnConflictError carrying the burn given and the row recorded, heights and status
// included, and the same kernel and commitment at another height is a conflict too.
func TestInsertPendingBurnClaim_ConflictNamesBothBurns(t *testing.T) {
	database, p := burnClaimsTestDB(t)
	ctx := context.Background()
	k1, c1, k2, c2 := p+"k1", p+"c1", p+"k2", p+"c2"
	for _, b := range []BurnClaim{{L1BurnTxHash: k1, Commitment: c1, BurnHeight: 1000}, {L1BurnTxHash: k2, Commitment: c2, BurnHeight: 2000}} {
		if err := database.InsertPendingBurnClaim(ctx, b); err != nil {
			t.Fatalf("InsertPendingBurnClaim(%s): %v", b.L1BurnTxHash, err)
		}
	}
	if err := database.MarkBurnStuck(ctx, k2); err != nil {
		t.Fatalf("MarkBurnStuck: %v", err)
	}
	if err := database.InsertPendingBurnClaim(ctx, BurnClaim{L1BurnTxHash: k1, Commitment: c1, BurnHeight: 1000}); err != nil {
		t.Fatalf("the same burn again: %v", err)
	}

	recorded1 := BurnClaim{L1BurnTxHash: k1, Commitment: c1, BurnHeight: 1000, Status: "pending"}
	recorded2 := BurnClaim{L1BurnTxHash: k2, Commitment: c2, BurnHeight: 2000, Status: "stuck"}
	for _, tc := range []struct {
		name     string
		seen     BurnClaim
		recorded BurnClaim
		want     string
	}{
		{"the same burn at another height", BurnClaim{L1BurnTxHash: k1, Commitment: c1, BurnHeight: 1005}, recorded1,
			fmt.Sprintf("burn kernel %s with commitment %s is recorded at L1 height 1000, not 1005", k1, c1)},
		{"commitment under another kernel", BurnClaim{L1BurnTxHash: p + "k3", Commitment: c1, BurnHeight: 1003}, recorded1,
			fmt.Sprintf("burn kernel %sk3 commits to %s, which is recorded under burn kernel %s (recorded at L1 height 1000, seen at 1003)", p, c1, k1)},
		{"kernel with another commitment", BurnClaim{L1BurnTxHash: k1, Commitment: p + "c3", BurnHeight: 1000}, recorded1,
			fmt.Sprintf("burn kernel %s is recorded with commitment %s, not %sc3 (recorded at L1 height 1000, seen at 1000)", k1, c1, p)},
		{"a stuck row's commitment", BurnClaim{L1BurnTxHash: p + "k4", Commitment: c2, BurnHeight: 2001}, recorded2,
			fmt.Sprintf("burn kernel %sk4 commits to %s, which is recorded under burn kernel %s (recorded at L1 height 2000, seen at 2001)", p, c2, k2)},
	} {
		err := database.InsertPendingBurnClaim(ctx, tc.seen)
		var conflict *BurnConflictError
		if !errors.As(err, &conflict) || !errors.Is(err, ErrBurnConflict) {
			t.Errorf("%s: InsertPendingBurnClaim() error = %v, want a *BurnConflictError", tc.name, err)
			continue
		}
		if conflict.Seen != tc.seen || conflict.Recorded != tc.recorded {
			t.Errorf("%s: conflict = %+v, want Seen %+v and Recorded %+v", tc.name, *conflict, tc.seen, tc.recorded)
		}
		if !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: error %q, want %q", tc.name, err, tc.want)
		}
	}
	if b, _ := burnRow(t, database, c1); b != recorded1 {
		t.Errorf("row %s = %+v, want it as recorded: %+v", c1, b, recorded1)
	}
	if _, ok := burnRow(t, database, p+"c3"); ok {
		t.Error("a conflicting burn was recorded")
	}
}

// TestMovePendingBurnClaim: a pending row moves to another kernel and height with
// its commitment and status kept, but only while it is pending as recorded, and
// never to another commitment.
func TestMovePendingBurnClaim(t *testing.T) {
	database, p := burnClaimsTestDB(t)
	ctx := context.Background()
	insert := func(k, c string, h uint64) BurnClaim {
		t.Helper()
		b := BurnClaim{L1BurnTxHash: p + k, Commitment: p + c, BurnHeight: h}
		if err := database.InsertPendingBurnClaim(ctx, b); err != nil {
			t.Fatalf("InsertPendingBurnClaim(%s): %v", b.L1BurnTxHash, err)
		}
		return b
	}
	from := insert("k1", "c1", 1000)
	to := BurnClaim{L1BurnTxHash: p + "k5", Commitment: from.Commitment, BurnHeight: 1010}

	if moved, err := database.MovePendingBurnClaim(ctx, from, to); err != nil || !moved {
		t.Fatalf("MovePendingBurnClaim() = %t, %v, want moved", moved, err)
	}
	want := BurnClaim{L1BurnTxHash: to.L1BurnTxHash, Commitment: from.Commitment, BurnHeight: 1010, Status: "pending"}
	if b, _ := burnRow(t, database, from.Commitment); b != want {
		t.Fatalf("row = %+v, want %+v", b, want)
	}

	// The row no longer matches from, or never matched these: nothing moves.
	for name, stale := range map[string]BurnClaim{
		"the kernel moved from": from,
		"another height":        {L1BurnTxHash: to.L1BurnTxHash, Commitment: to.Commitment, BurnHeight: 999},
	} {
		if moved, err := database.MovePendingBurnClaim(ctx, stale, BurnClaim{L1BurnTxHash: p + "k6", Commitment: to.Commitment, BurnHeight: 1020}); err != nil || moved {
			t.Errorf("%s: MovePendingBurnClaim() = %t, %v, want nothing moved", name, moved, err)
		}
	}
	if _, err := database.MovePendingBurnClaim(ctx, to, BurnClaim{L1BurnTxHash: p + "k6", Commitment: p + "c9", BurnHeight: 1020}); err == nil {
		t.Error("MovePendingBurnClaim() to another commitment: want an error")
	}
	if b, _ := burnRow(t, database, from.Commitment); b != want {
		t.Fatalf("row = %+v after refused moves, want %+v", b, want)
	}

	// A row that is not pending stays as it is.
	if err := database.MarkBurnStuck(ctx, to.L1BurnTxHash); err != nil {
		t.Fatalf("MarkBurnStuck: %v", err)
	}
	claimed := insert("k7", "c7", 3000)
	if err := database.MarkBurnClaimed(ctx, claimed.Commitment, time.Now()); err != nil {
		t.Fatalf("MarkBurnClaimed: %v", err)
	}
	for _, b := range []BurnClaim{to, claimed} {
		if moved, err := database.MovePendingBurnClaim(ctx, b, BurnClaim{L1BurnTxHash: b.L1BurnTxHash + "x", Commitment: b.Commitment, BurnHeight: b.BurnHeight + 1}); err != nil || moved {
			t.Errorf("%s: MovePendingBurnClaim() = %t, %v, want a row that is not pending left alone", b.L1BurnTxHash, moved, err)
		}
		if row, _ := burnRow(t, database, b.Commitment); row.L1BurnTxHash != b.L1BurnTxHash || row.BurnHeight != b.BurnHeight {
			t.Errorf("row = %+v, want %s at %d", row, b.L1BurnTxHash, b.BurnHeight)
		}
	}

	// A kernel another row has is an error, and nothing moves.
	other := insert("k8", "c8", 4000)
	taken := insert("k9", "c9b", 4001)
	if moved, err := database.MovePendingBurnClaim(ctx, other, BurnClaim{L1BurnTxHash: taken.L1BurnTxHash, Commitment: other.Commitment, BurnHeight: 4002}); err == nil || moved {
		t.Errorf("MovePendingBurnClaim() onto a recorded kernel = %t, %v, want an error", moved, err)
	}
	if row, _ := burnRow(t, database, other.Commitment); row.L1BurnTxHash != other.L1BurnTxHash {
		t.Errorf("row = %+v, want it left at %s", row, other.L1BurnTxHash)
	}
}
