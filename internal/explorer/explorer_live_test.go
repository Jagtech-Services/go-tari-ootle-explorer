package explorer

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle"
	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle/indexer"

	"github.com/Jagtech-Services/go-tari-ootle-explorer/internal/db"
	"github.com/Jagtech-Services/go-tari-ootle-explorer/internal/dbtest"
)

// TestBackfill_AgainstLiveIndexerAndRealPostgres is the real end-to-end integration
// test the v1 scope brief asks for: a genuine Backfill run against a LIVE indexer
// (https://ootle-indexer-a.tari.com serves esmeralda), persisting into a REAL Postgres
// database, then checking rows actually landed.
//
// Every dependency is gated behind an environment variable so this test SKIPS
// cleanly (rather than failing the whole suite, or - worse - fabricating a pass) when
// it is unavailable, per DISPATCH_BRIEF.md's explicit instruction:
//   - TEST_LIVE_INDEXER_URL: the indexer base URL to hit. Unset -> skip (no assumed
//     live-network dependency for the default `go test ./...` run in CI or an
//     offline dev machine). An indexer that cannot be reached -> skip.
//   - TEST_LIVE_OOTLE_NETWORK: the Ootle network the indexer must serve (default
//     esmeralda). The test fails, rather than skips, when a reachable indexer serves
//     another network or answers in a shape go-tari-grpc-lib does not read.
//   - TEST_POSTGRES_DSN: a reachable Postgres DSN. Unset or unreachable -> skip.
//
// Skip and failure messages never print the DSN or the indexer URL. An unreachable
// endpoint's error may name the host and port dialled, as go-tari-grpc-lib documents.
func TestBackfill_AgainstLiveIndexerAndRealPostgres(t *testing.T) {
	indexerURL := os.Getenv("TEST_LIVE_INDEXER_URL")
	if indexerURL == "" {
		t.Skip("SKIP: TEST_LIVE_INDEXER_URL not set - no live indexer to test Backfill against")
	}
	dsn := os.Getenv("TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("SKIP: TEST_POSTGRES_DSN not set - no Postgres to test Backfill against")
	}
	networkName := os.Getenv("TEST_LIVE_OOTLE_NETWORK")
	if networkName == "" {
		networkName = "esmeralda"
	}
	network, err := ootle.ParseNetwork(networkName)
	if err != nil {
		t.Fatalf("TEST_LIVE_OOTLE_NETWORK: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	idx, err := indexer.New(indexerURL, indexer.WithDefaultTimeout(IndexerTimeout))
	if err != nil {
		t.Fatalf("indexer.New: %v", err)
	}
	// The indexer must serve the network before anything it says is written. Only an
	// indexer that cannot be reached skips.
	info, err := idx.VerifyNetwork(ctx, network)
	if errors.Is(err, indexer.ErrNotSent) {
		t.Skipf("SKIP: live indexer not reachable: %v", err)
	}
	if err != nil {
		t.Fatalf("live indexer network check (want %s): %v", network, err)
	}
	t.Logf("live indexer: network=%s current_epoch=%d version=%q", info.Network, info.CurrentEpoch, info.Version)

	database, err := db.Connect(ctx, dsn)
	if err != nil {
		t.Skipf("SKIP: could not connect to Postgres (TEST_POSTGRES_DSN): %v", err)
	}
	defer database.Close()

	// Clean slate so this test is repeatable against a persistent dev Postgres
	// instance, matching internal/db's own live-Postgres test convention.
	if err := dbtest.Reset(ctx, database.Pool); err != nil {
		t.Fatalf("cleanup before test: %v", err)
	}
	if err := database.Migrate(ctx); err != nil {
		t.Fatalf("Migrate() error = %v", err)
	}

	e := New(idx, database)
	if err := e.Backfill(ctx); err != nil {
		t.Fatalf("Backfill() error = %v", err)
	}

	count := func(table string) int {
		t.Helper()
		var n int
		if err := database.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM `+table).Scan(&n); err != nil {
			t.Fatalf("count %s: %v", table, err)
		}
		t.Logf("%s table: %d rows", table, n)
		return n
	}
	if count("validators") == 0 {
		t.Errorf("expected at least one validator row after Backfill against a live network, got 0")
	}
	if count("template_registry") == 0 {
		t.Errorf("expected at least one template_registry row after Backfill against a live network, got 0")
	}
	// A live network past its first epoch has checkpoints; one that is not records
	// none, which is not an error.
	checkpoints := count("epoch_checkpoints")
	if info.CurrentEpoch > 1 && checkpoints == 0 {
		t.Errorf("expected epoch checkpoints at epoch %d, got none", info.CurrentEpoch)
	}
	latest, err := database.LatestEpochCheckpoints(ctx)
	if err != nil {
		t.Fatalf("LatestEpochCheckpoints() error = %v", err)
	}
	for _, c := range latest {
		t.Logf("latest checkpoint: epoch %d shard group %d-%d sha256 %s", c.Epoch, c.ShardGroupStart, c.ShardGroupEndInclusive, c.CheckpointSHA256)
	}
	if count("ootle_blocks") != 0 {
		t.Errorf("Backfill wrote ootle_blocks rows; the explorer no longer writes that table")
	}
}
