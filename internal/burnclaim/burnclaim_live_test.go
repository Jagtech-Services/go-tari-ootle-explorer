package burnclaim

import (
	"context"
	"crypto/tls"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle"
	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle/indexer"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"

	"github.com/Jagtech-Services/go-tari-ootle-explorer/internal/db"
)

// TestScan_AgainstLiveL1AndLiveIndexerAndRealPostgres is the real end-to-end
// integration test DISPATCH_BRIEF.md's verification bar asks for: a genuine Scan run
// against a LIVE public L1 base-node GRPC endpoint and a LIVE indexer, persisting into
// a REAL Postgres database.
//
// Every dependency is gated behind an environment variable so this test SKIPS
// cleanly (never fabricates a pass) when unavailable, same pattern as
// internal/explorer's own TestBackfill_AgainstLiveIndexerAndRealPostgres:
//   - TEST_LIVE_L1_GRPC_HOST: an L1 base-node GRPC "host:port" to scan. Unset ->
//     skip. grpc.esmeralda.tari.com:443 was used before (TLS - see
//     TEST_LIVE_L1_GRPC_TLS below).
//   - TEST_LIVE_L1_GRPC_TLS: "1" if the above host is TLS-terminated (the public
//     esmeralda endpoint is - grpc.NewClient's default insecure credentials do NOT
//     work against it).
//   - TEST_LIVE_INDEXER_URL: the indexer base URL. Unset -> skip.
//   - TEST_LIVE_OOTLE_NETWORK: the Ootle network the indexer must serve (default
//     esmeralda). The test fails, rather than skips, when a reachable indexer serves
//     another network or answers in a shape go-tari-grpc-lib does not read.
//   - TEST_POSTGRES_DSN: a reachable Postgres DSN. Unset or unreachable -> skip.
//
// Skip and failure messages never print the DSN or the indexer URL. An unreachable
// endpoint's error may name the host and port dialled, as go-tari-grpc-lib documents.
//
// IMPORTANT, per this package's own doc comment: this test's L1 range is real chain
// data but is NOT known to contain a real burn - so this test only proves the SCAN
// ITSELF runs cleanly against live data end to end (GetTipInfo, GetBlockByHeight,
// persisting whatever it finds, and a CheckClaims/DetectStuck pass against real
// Postgres), not that a real burn was correctly detected, claim-checked, and marked.
// That gap is covered by the mock-based tests elsewhere in this package instead - see
// scanner_test.go, claimcheck_test.go, claimcheck_wire_test.go and stuck_test.go.
func TestScan_AgainstLiveL1AndLiveIndexerAndRealPostgres(t *testing.T) {
	l1Host := os.Getenv("TEST_LIVE_L1_GRPC_HOST")
	if l1Host == "" {
		t.Skip("SKIP: TEST_LIVE_L1_GRPC_HOST not set - no live L1 base-node GRPC endpoint to test Scan against")
	}
	indexerURL := os.Getenv("TEST_LIVE_INDEXER_URL")
	if indexerURL == "" {
		t.Skip("SKIP: TEST_LIVE_INDEXER_URL not set - no live indexer to test CheckClaims against")
	}
	dsn := os.Getenv("TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("SKIP: TEST_POSTGRES_DSN not set - no Postgres to test Scan against")
	}
	networkName := os.Getenv("TEST_LIVE_OOTLE_NETWORK")
	if networkName == "" {
		networkName = "esmeralda"
	}
	network, err := ootle.ParseNetwork(networkName)
	if err != nil {
		t.Fatalf("TEST_LIVE_OOTLE_NETWORK: %v", err)
	}
	lag, ok := KnownBaseLayerConfirmations[network]
	if !ok {
		t.Fatalf("no known confirmation lag for Ootle network %s", network)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	idx, err := indexer.New(indexerURL, indexer.WithDefaultTimeout(IndexerTimeout))
	if err != nil {
		t.Fatalf("indexer.New: %v", err)
	}
	info, err := idx.VerifyNetwork(ctx, network)
	if errors.Is(err, indexer.ErrNotSent) {
		t.Skipf("SKIP: live indexer not reachable: %v", err)
	}
	if err != nil {
		t.Fatalf("live indexer network check (want %s): %v", network, err)
	}
	t.Logf("live indexer: network=%s current_epoch=%d version=%q verify_substate_proofs=%v",
		info.Network, info.CurrentEpoch, info.Version, info.VerifySubstateProofs)

	database, err := db.Connect(ctx, dsn)
	if err != nil {
		t.Skipf("SKIP: could not connect to Postgres (TEST_POSTGRES_DSN): %v", err)
	}
	defer database.Close()

	if _, err := database.Pool.Exec(ctx, `DROP TABLE IF EXISTS schema_migrations, ootle_blocks, validators, burn_claims, template_registry CASCADE`); err != nil {
		t.Fatalf("cleanup before test: %v", err)
	}
	if err := database.Migrate(ctx); err != nil {
		t.Fatalf("Migrate() error = %v", err)
	}

	var dialOpts []grpc.DialOption
	if os.Getenv("TEST_LIVE_L1_GRPC_TLS") == "1" {
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{})))
	}
	l1, err := NewGRPCClient([]string{l1Host}, network, dialOpts...)
	if err != nil {
		t.Fatalf("NewGRPCClient: %v", err)
	}
	defer func() { _ = l1.Close() }()

	// The L1 base node must be on the indexer's network. Only an unreachable base
	// node skips; any other failed check fails the test.
	if _, err := l1.CheckNetwork(ctx); err != nil {
		if !errors.Is(err, ErrWrongNetwork) && status.Code(err) == codes.Unavailable {
			t.Skipf("SKIP: live L1 GRPC endpoint (TEST_LIVE_L1_GRPC_HOST) not reachable: %v", err)
		}
		t.Fatalf("live L1 network check (want %s): %v", network, err)
	}

	// Sanity-check the live L1 endpoint is actually reachable before running the
	// full Scan against it, so a network hiccup surfaces as a clear skip here
	// rather than a confusing failure deep inside Scan.
	tip, err := l1.GetTipInfo(ctx)
	if err != nil {
		t.Skipf("SKIP: live L1 GRPC endpoint (TEST_LIVE_L1_GRPC_HOST) not reachable: %v", err)
	}
	tipHeight := tip.GetMetadata().GetBestBlockHeight()
	t.Logf("live L1 tip: height=%d", tipHeight)
	if tipHeight < ScanBatchSize {
		t.Skipf("SKIP: live L1 tip height %d is too low to scan a meaningful range", tipHeight)
	}

	tracker := New(l1, idx, database, lag, DefaultExtraStuckBlocks)

	// Scan a real, recent range - deliberately small (one ScanBatchSize) to keep
	// this live test fast; see this test's doc comment for why zero real burns in
	// this range is an expected, acceptable outcome.
	from := tipHeight - ScanBatchSize + 1
	found, err := tracker.Scan(ctx, from, tipHeight)
	if err != nil {
		t.Fatalf("Scan() error = %v", err)
	}
	t.Logf("live Scan([%d,%d]): found %d burn(s)", from, tipHeight, found)

	var burnClaimsRowCount int
	if err := database.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM burn_claims`).Scan(&burnClaimsRowCount); err != nil {
		t.Fatalf("count burn_claims: %v", err)
	}
	if burnClaimsRowCount != found {
		t.Errorf("burn_claims row count = %d, want %d (== Scan's own found count)", burnClaimsRowCount, found)
	}
	t.Logf("burn_claims table: %d row(s) after live scan", burnClaimsRowCount)
}
