package db

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	pgquery "github.com/pganalyze/pg_query_go/v5"

	"github.com/Jagtech-Services/go-tari-ootle-explorer/internal/dbtest"
)

// TestMigrationsParseAsValidPostgresSQL is the "dry parse" validation this package's
// migration files always get, regardless of whether a live Postgres is reachable: each
// embedded *.up.sql / *.down.sql file is run through pg_query_go, which vendors real
// Postgres's own libpg_query C parser (github.com/pganalyze/pg_query_go) - so this is
// genuine Postgres SQL syntax validation, not a hand-rolled approximation, even though
// it never opens a network connection. This is NOT a substitute for TestMigrate_
// AppliesCleanlyAgainstRealPostgres below (a syntactically valid statement can still
// fail against a real server - wrong types, missing extensions, etc.) - see that test's
// doc comment for the live-apply coverage this one deliberately doesn't provide.
func TestMigrationsParseAsValidPostgresSQL(t *testing.T) {
	entries, err := os.ReadDir("migrations")
	if err != nil {
		t.Fatalf("read migrations dir: %v", err)
	}

	var sqlFiles []string
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".sql") {
			sqlFiles = append(sqlFiles, e.Name())
		}
	}
	if len(sqlFiles) == 0 {
		t.Fatal("no *.sql migration files found under migrations/ - expected at least 0001_init.up.sql/.down.sql")
	}

	for _, name := range sqlFiles {
		name := name
		t.Run(name, func(t *testing.T) {
			raw, err := os.ReadFile(filepath.Join("migrations", name))
			if err != nil {
				t.Fatalf("read %s: %v", name, err)
			}
			if strings.TrimSpace(string(raw)) == "" {
				t.Fatalf("%s is empty", name)
			}
			if _, err := pgquery.Parse(string(raw)); err != nil {
				t.Fatalf("%s: not valid Postgres SQL: %v", name, err)
			}
		})
	}
}

// TestMigrate_AppliesCleanlyAgainstRealPostgres is the real live-apply integration test
// the v1 scope brief asks for: Connect + Migrate against an actual Postgres server,
// confirming both migration files apply without error and are correctly recorded in
// schema_migrations (including the "already applied" no-op path on a second run).
//
// It runs only when TEST_POSTGRES_DSN names a database, and SKIPS otherwise rather
// than failing the whole suite or fabricating a pass. There is no default DSN:
// dbtest.Reset drops every table, so the tests must never reach a database the
// binaries use (dbtest.Reset also refuses one whose name does not contain "test").
func TestMigrate_AppliesCleanlyAgainstRealPostgres(t *testing.T) {
	dsn := requireTestDSN(t)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	database, err := Connect(ctx, dsn)
	if err != nil {
		t.Skipf("SKIP: no reachable Postgres to test a real migration apply against (TEST_POSTGRES_DSN): %v", err)
	}
	defer database.Close()

	// Start from a clean slate so this test is repeatable against a persistent dev
	// Postgres instance, not just a throwaway one.
	if err := dbtest.Reset(ctx, database.Pool); err != nil {
		t.Fatalf("cleanup before test: %v", err)
	}

	if err := database.Migrate(ctx); err != nil {
		t.Fatalf("Migrate() error = %v", err)
	}

	wantTables := []string{"ootle_blocks", "validators", "burn_claims", "template_registry", "epoch_checkpoints"}
	for _, table := range wantTables {
		var exists bool
		err := database.Pool.QueryRow(ctx,
			`SELECT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_name = $1)`, table,
		).Scan(&exists)
		if err != nil {
			t.Fatalf("check table %s exists: %v", table, err)
		}
		if !exists {
			t.Errorf("expected table %q to exist after Migrate(), it does not", table)
		}
	}

	for _, version := range []string{"0001_init", "0002_template_registry_correction", "0003_burn_claims_correction", "0004_template_registry_metadata_server_fields", "0005_epoch_checkpoints"} {
		var got string
		if err := database.Pool.QueryRow(ctx, `SELECT version FROM schema_migrations WHERE version = $1`, version).Scan(&got); err != nil {
			t.Fatalf("expected schema_migrations to record %s: %v", version, err)
		}
	}

	// Running Migrate again must be a clean no-op (the "already applied" skip path),
	// not a duplicate-table error.
	if err := database.Migrate(ctx); err != nil {
		t.Fatalf("second Migrate() call error = %v, want nil (idempotent no-op)", err)
	}
}

// TestUpsertValidatorHealth_MergesWithoutClobberingOtherSourcesFields is the real,
// live-Postgres proof DISPATCH_BRIEF.md (step 4) asks for: internal/explorer's
// UpsertValidator (source A) and internal/vnhealth's UpsertValidatorHealth (source B)
// write the SAME validators row keyed on public_key, from two independent upstream
// sources that don't necessarily have the same fields available on any given poll -
// this proves B upserting a PARTIAL row (missing shard_group_start/end_inclusive,
// simulating a vnhealth poll where get_epoch_manager_stats's committee_info came back
// nil) does not null out - or otherwise clobber - the values A already wrote for
// those columns, while still applying B's own fields (consensus_status,
// last_seen_epoch) on top.
//
// Gated behind TEST_POSTGRES_DSN exactly like
// TestMigrate_AppliesCleanlyAgainstRealPostgres above - SKIPS rather than either
// failing the suite or fabricating a pass.
func TestUpsertValidatorHealth_MergesWithoutClobberingOtherSourcesFields(t *testing.T) {
	dsn := requireTestDSN(t)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	database, err := Connect(ctx, dsn)
	if err != nil {
		t.Skipf("SKIP: no reachable Postgres to test real upsert merge semantics against (TEST_POSTGRES_DSN): %v", err)
	}
	defer database.Close()

	if err := dbtest.Reset(ctx, database.Pool); err != nil {
		t.Fatalf("cleanup before test: %v", err)
	}
	if err := database.Migrate(ctx); err != nil {
		t.Fatalf("Migrate() error = %v", err)
	}

	const pubKey = "10780fe1b4d31f8350e4b881dccd8f8210ce056050ac6dd8cca88ca16710b044"

	// Source A (internal/explorer, from the indexer's REST /validators): writes
	// public_key/last_seen_epoch/shard_group_start/shard_group_end_inclusive. Never
	// touches consensus_status (see UpsertValidator's own doc comment).
	if err := database.UpsertValidator(ctx, Validator{
		PublicKey:              pubKey,
		LastSeenEpoch:          10990,
		ShardGroupStart:        1,
		ShardGroupEndInclusive: 256,
	}); err != nil {
		t.Fatalf("UpsertValidator() [source A] error = %v", err)
	}

	// Source B (internal/vnhealth, from the validator's own JSON-RPC): a PARTIAL
	// poll result - only consensus_status is known this round (e.g.
	// get_consensus_status succeeded but get_epoch_manager_stats's committee_info
	// came back nil, so shard_group_start/end_inclusive/last_seen_epoch are all
	// genuinely unknown THIS poll, not zero).
	consensusStatus := "Running"
	if err := database.UpsertValidatorHealth(ctx, ValidatorHealth{
		PublicKey:       pubKey,
		ConsensusStatus: &consensusStatus,
	}); err != nil {
		t.Fatalf("UpsertValidatorHealth() [source B, partial] error = %v", err)
	}

	var gotLastSeenEpoch int64
	var gotShardStart, gotShardEnd int32
	var gotConsensusStatus *string
	err = database.Pool.QueryRow(ctx,
		`SELECT last_seen_epoch, shard_group_start, shard_group_end_inclusive, consensus_status FROM validators WHERE public_key = $1`,
		pubKey,
	).Scan(&gotLastSeenEpoch, &gotShardStart, &gotShardEnd, &gotConsensusStatus)
	if err != nil {
		t.Fatalf("query merged row: %v", err)
	}

	// Source A's fields must have survived source B's partial upsert untouched.
	if gotLastSeenEpoch != 10990 {
		t.Errorf("last_seen_epoch = %d, want 10990 (source A's value clobbered)", gotLastSeenEpoch)
	}
	if gotShardStart != 1 || gotShardEnd != 256 {
		t.Errorf("shard_group = [%d,%d], want [1,256] (source A's value clobbered)", gotShardStart, gotShardEnd)
	}
	// Source B's own field must have been applied.
	if gotConsensusStatus == nil || *gotConsensusStatus != "Running" {
		t.Errorf("consensus_status = %v, want \"Running\" (source B's value not applied)", gotConsensusStatus)
	}

	// A subsequent source B poll WITH real shard_group/epoch data must correctly
	// update those columns too (merge semantics aren't "B can never write these
	// columns", just "a nil field on a given call doesn't clobber").
	lastSeenEpoch := uint64(10991)
	shardStart := uint32(1)
	shardEnd := uint32(256)
	newStatus := "Syncing"
	if err := database.UpsertValidatorHealth(ctx, ValidatorHealth{
		PublicKey:              pubKey,
		LastSeenEpoch:          &lastSeenEpoch,
		ShardGroupStart:        &shardStart,
		ShardGroupEndInclusive: &shardEnd,
		ConsensusStatus:        &newStatus,
	}); err != nil {
		t.Fatalf("UpsertValidatorHealth() [source B, full] error = %v", err)
	}
	err = database.Pool.QueryRow(ctx,
		`SELECT last_seen_epoch, consensus_status FROM validators WHERE public_key = $1`,
		pubKey,
	).Scan(&gotLastSeenEpoch, &gotConsensusStatus)
	if err != nil {
		t.Fatalf("query row after full B poll: %v", err)
	}
	if gotLastSeenEpoch != 10991 {
		t.Errorf("last_seen_epoch = %d, want 10991 after a full source B poll", gotLastSeenEpoch)
	}
	if gotConsensusStatus == nil || *gotConsensusStatus != "Syncing" {
		t.Errorf("consensus_status = %v, want \"Syncing\" after a full source B poll", gotConsensusStatus)
	}

	// Finally: a brand-new public_key vnhealth observes before internal/explorer
	// ever does (e.g. a VN not yet in the indexer's roster), with no epoch or shard
	// group known, gets no row at all: the NOT NULL shard/epoch columns would need
	// placeholders, which would show as data (shard group 0-0, epoch 0).
	const newPubKey = "c480fe3a76f03dcdce8d7c85ac7d0001ec97b667260172709b23818c8707e503"
	onlineStatus := "Running"
	if err := database.UpsertValidatorHealth(ctx, ValidatorHealth{
		PublicKey:       newPubKey,
		ConsensusStatus: &onlineStatus,
	}); err != nil {
		t.Fatalf("UpsertValidatorHealth() [new public_key, partial] error = %v", err)
	}
	if _, ok := readValidator(t, database, newPubKey); ok {
		t.Errorf("a partial poll of an unknown validator wrote a row, want none")
	}
}

// validatorRow is a validators row as the tests below read it.
type validatorRow struct {
	epoch           int64
	start, end      int32
	consensusStatus *string
}

// readValidator reads publicKey's row; ok is false when there is none.
func readValidator(t *testing.T, database *DB, publicKey string) (row validatorRow, ok bool) {
	t.Helper()
	err := database.Pool.QueryRow(context.Background(),
		`SELECT last_seen_epoch, shard_group_start, shard_group_end_inclusive, consensus_status FROM validators WHERE public_key = $1`,
		publicKey,
	).Scan(&row.epoch, &row.start, &row.end, &row.consensusStatus)
	if errors.Is(err, pgx.ErrNoRows) {
		return validatorRow{}, false
	}
	if err != nil {
		t.Fatalf("read validator %s: %v", publicKey, err)
	}
	return row, true
}

func ptr[T any](v T) *T { return &v }

func statusOf(row validatorRow) string {
	if row.consensusStatus == nil {
		return "<nil>"
	}
	return *row.consensusStatus
}

// TestUpsertValidatorHealth_NoIncompleteInsert: vnhealth adds a validator nobody has
// described yet only with its epoch and whole shard group; anything less writes
// nothing, without an error.
func TestUpsertValidatorHealth_NoIncompleteInsert(t *testing.T) {
	database := connectForReadTests(t)
	ctx := context.Background()
	const key = "10780fe1b4d31f8350e4b881dccd8f8210ce056050ac6dd8cca88ca16710b044"

	for _, partial := range []ValidatorHealth{
		{PublicKey: key},
		{PublicKey: key, ConsensusStatus: ptr("Running")},
		{PublicKey: key, LastSeenEpoch: ptr(uint64(10990))},
		{PublicKey: key, LastSeenEpoch: ptr(uint64(10990)), ConsensusStatus: ptr("Idle")},
	} {
		if err := database.UpsertValidatorHealth(ctx, partial); err != nil {
			t.Fatalf("UpsertValidatorHealth(%+v) error = %v", partial, err)
		}
		if row, ok := readValidator(t, database, key); ok {
			t.Fatalf("UpsertValidatorHealth(%+v) wrote %+v, want no row", partial, row)
		}
	}

	if err := database.UpsertValidatorHealth(ctx, ValidatorHealth{
		PublicKey:              key,
		LastSeenEpoch:          ptr(uint64(10990)),
		ShardGroupStart:        ptr(uint32(1)),
		ShardGroupEndInclusive: ptr(uint32(128)),
		ConsensusStatus:        ptr("Running"),
	}); err != nil {
		t.Fatalf("UpsertValidatorHealth(complete) error = %v", err)
	}
	row, ok := readValidator(t, database, key)
	if !ok || row.epoch != 10990 || row.start != 1 || row.end != 128 || statusOf(row) != "Running" {
		t.Errorf("row = %+v (status %s), found %v; want epoch 10990, shard group 1-128, Running", row, statusOf(row), ok)
	}
}

// TestUpsertValidatorHealth_RejectsIncompleteShardGroup: half a shard group, or one
// without the epoch it is for, is an error and changes nothing.
func TestUpsertValidatorHealth_RejectsIncompleteShardGroup(t *testing.T) {
	database := connectForReadTests(t)
	ctx := context.Background()
	const key = "10780fe1b4d31f8350e4b881dccd8f8210ce056050ac6dd8cca88ca16710b044"
	if err := database.UpsertValidator(ctx, Validator{PublicKey: key, LastSeenEpoch: 10, ShardGroupStart: 1, ShardGroupEndInclusive: 128}); err != nil {
		t.Fatal(err)
	}

	for _, bad := range []ValidatorHealth{
		{PublicKey: key, LastSeenEpoch: ptr(uint64(11)), ShardGroupStart: ptr(uint32(129))},
		{PublicKey: key, LastSeenEpoch: ptr(uint64(11)), ShardGroupEndInclusive: ptr(uint32(256))},
		{PublicKey: key, ShardGroupStart: ptr(uint32(129)), ShardGroupEndInclusive: ptr(uint32(256))},
	} {
		bad.ConsensusStatus = ptr("Running")
		err := database.UpsertValidatorHealth(ctx, bad)
		if !errors.Is(err, ErrIncompleteShardGroup) {
			t.Errorf("UpsertValidatorHealth(%+v) error = %v, want ErrIncompleteShardGroup", bad, err)
		}
	}
	row, ok := readValidator(t, database, key)
	if !ok || row.epoch != 10 || row.start != 1 || row.end != 128 || row.consensusStatus != nil {
		t.Errorf("row = %+v (status %s), want epoch 10, shard group 1-128 and no status, unchanged", row, statusOf(row))
	}
}

// TestUpsertValidatorHealth_EpochNeverRegresses: a poll behind the stored epoch moves
// neither the epoch nor the shard group; it still records the consensus status, which
// is the node's state now. A poll at the stored epoch or later moves the shard group.
func TestUpsertValidatorHealth_EpochNeverRegresses(t *testing.T) {
	database := connectForReadTests(t)
	ctx := context.Background()
	const key = "10780fe1b4d31f8350e4b881dccd8f8210ce056050ac6dd8cca88ca16710b044"

	steps := []struct {
		name       string
		epoch      uint64
		start, end uint32
		status     string
		want       validatorRow
	}{
		{"first", 10, 1, 128, "Running", validatorRow{epoch: 10, start: 1, end: 128}},
		{"older epoch", 5, 129, 256, "Syncing", validatorRow{epoch: 10, start: 1, end: 128}},
		{"same epoch", 10, 129, 256, "Running", validatorRow{epoch: 10, start: 129, end: 256}},
		{"later epoch", 11, 1, 64, "Idle", validatorRow{epoch: 11, start: 1, end: 64}},
	}
	for _, step := range steps {
		if err := database.UpsertValidatorHealth(ctx, ValidatorHealth{
			PublicKey:              key,
			LastSeenEpoch:          ptr(step.epoch),
			ShardGroupStart:        ptr(step.start),
			ShardGroupEndInclusive: ptr(step.end),
			ConsensusStatus:        ptr(step.status),
		}); err != nil {
			t.Fatalf("%s: UpsertValidatorHealth() error = %v", step.name, err)
		}
		row, ok := readValidator(t, database, key)
		if !ok || row.epoch != step.want.epoch || row.start != step.want.start || row.end != step.want.end || statusOf(row) != step.status {
			t.Errorf("%s: row = epoch %d, shard group %d-%d, %s; want epoch %d, shard group %d-%d, %s",
				step.name, row.epoch, row.start, row.end, statusOf(row), step.want.epoch, step.want.start, step.want.end, step.status)
		}
	}

	// An epoch alone, behind the stored one, changes nothing either.
	if err := database.UpsertValidatorHealth(ctx, ValidatorHealth{PublicKey: key, LastSeenEpoch: ptr(uint64(3))}); err != nil {
		t.Fatal(err)
	}
	if row, _ := readValidator(t, database, key); row.epoch != 11 || row.start != 1 || row.end != 64 {
		t.Errorf("after an older epoch alone: row = %+v, want epoch 11, shard group 1-64", row)
	}
}

// TestMaxValidatorEpoch: the highest epoch either source recorded, and none for an
// empty table.
func TestMaxValidatorEpoch(t *testing.T) {
	database := connectForReadTests(t)
	ctx := context.Background()

	if epoch, ok, err := database.MaxValidatorEpoch(ctx); err != nil || ok {
		t.Fatalf("empty table: MaxValidatorEpoch() = %d, %v, %v; want none", epoch, ok, err)
	}

	const (
		keyA = "10780fe1b4d31f8350e4b881dccd8f8210ce056050ac6dd8cca88ca16710b044"
		keyB = "df9ecf4c79e5ad77701cfc88c196632b353149d85810a381f469f8fc05dc1b92"
	)
	if err := database.UpsertValidator(ctx, Validator{PublicKey: keyA, LastSeenEpoch: 10, ShardGroupStart: 1, ShardGroupEndInclusive: 128}); err != nil {
		t.Fatal(err)
	}
	epoch12, start, end := uint64(12), uint32(129), uint32(256)
	if err := database.UpsertValidatorHealth(ctx, ValidatorHealth{PublicKey: keyB, LastSeenEpoch: &epoch12, ShardGroupStart: &start, ShardGroupEndInclusive: &end}); err != nil {
		t.Fatal(err)
	}
	if err := database.UpsertValidator(ctx, Validator{PublicKey: keyB, LastSeenEpoch: 3, ShardGroupStart: 1, ShardGroupEndInclusive: 128}); err != nil {
		t.Fatal(err)
	}
	if epoch, ok, err := database.MaxValidatorEpoch(ctx); err != nil || !ok || epoch != 12 {
		t.Errorf("MaxValidatorEpoch() = %d, %v, %v; want 12", epoch, ok, err)
	}
}

// TestUpsertValidator_EpochNeverRegresses: an indexer roster behind the stored epoch
// (an indexer still syncing) moves neither the epoch nor the shard group.
func TestUpsertValidator_EpochNeverRegresses(t *testing.T) {
	database := connectForReadTests(t)
	ctx := context.Background()
	const key = "10780fe1b4d31f8350e4b881dccd8f8210ce056050ac6dd8cca88ca16710b044"

	steps := []struct {
		name string
		in   Validator
		want validatorRow
	}{
		{"first", Validator{LastSeenEpoch: 10, ShardGroupStart: 1, ShardGroupEndInclusive: 128}, validatorRow{epoch: 10, start: 1, end: 128}},
		{"older epoch", Validator{LastSeenEpoch: 5, ShardGroupStart: 129, ShardGroupEndInclusive: 256}, validatorRow{epoch: 10, start: 1, end: 128}},
		{"same epoch", Validator{LastSeenEpoch: 10, ShardGroupStart: 129, ShardGroupEndInclusive: 256}, validatorRow{epoch: 10, start: 129, end: 256}},
		{"later epoch", Validator{LastSeenEpoch: 12, ShardGroupStart: 1, ShardGroupEndInclusive: 64}, validatorRow{epoch: 12, start: 1, end: 64}},
	}
	for _, step := range steps {
		step.in.PublicKey = key
		if err := database.UpsertValidator(ctx, step.in); err != nil {
			t.Fatalf("%s: UpsertValidator() error = %v", step.name, err)
		}
		row, ok := readValidator(t, database, key)
		if !ok || row.epoch != step.want.epoch || row.start != step.want.start || row.end != step.want.end {
			t.Errorf("%s: row = %+v, want epoch %d, shard group %d-%d", step.name, row, step.want.epoch, step.want.start, step.want.end)
		}
	}
}

// TestUpsertValidator_OlderEpochDoesNotMoveShardGroup: across the two sources, the
// shard group of the later epoch stays, whichever source wrote it, and the indexer's
// roster never touches the consensus status vnhealth recorded.
func TestUpsertValidator_OlderEpochDoesNotMoveShardGroup(t *testing.T) {
	database := connectForReadTests(t)
	ctx := context.Background()
	const key = "10780fe1b4d31f8350e4b881dccd8f8210ce056050ac6dd8cca88ca16710b044"

	if err := database.UpsertValidatorHealth(ctx, ValidatorHealth{
		PublicKey:              key,
		LastSeenEpoch:          ptr(uint64(11)),
		ShardGroupStart:        ptr(uint32(129)),
		ShardGroupEndInclusive: ptr(uint32(256)),
		ConsensusStatus:        ptr("Running"),
	}); err != nil {
		t.Fatal(err)
	}
	// The indexer, an epoch behind the validator node.
	if err := database.UpsertValidator(ctx, Validator{PublicKey: key, LastSeenEpoch: 10, ShardGroupStart: 1, ShardGroupEndInclusive: 128}); err != nil {
		t.Fatal(err)
	}
	row, _ := readValidator(t, database, key)
	if row.epoch != 11 || row.start != 129 || row.end != 256 || statusOf(row) != "Running" {
		t.Errorf("row = epoch %d, shard group %d-%d, %s; want the validator node's epoch 11, 129-256, Running",
			row.epoch, row.start, row.end, statusOf(row))
	}
	// The indexer, caught up.
	if err := database.UpsertValidator(ctx, Validator{PublicKey: key, LastSeenEpoch: 12, ShardGroupStart: 1, ShardGroupEndInclusive: 128}); err != nil {
		t.Fatal(err)
	}
	row, _ = readValidator(t, database, key)
	if row.epoch != 12 || row.start != 1 || row.end != 128 || statusOf(row) != "Running" {
		t.Errorf("row = epoch %d, shard group %d-%d, %s; want the indexer's epoch 12, 1-128, and the status kept",
			row.epoch, row.start, row.end, statusOf(row))
	}
}

// TestBurnClaimRowMethods_AgainstRealPostgres is the real live-Postgres proof for
// internal/burnclaim's Store methods (this dispatch, step 5): insert-if-new,
// list-by-status, claim-by-commitment, and stuck-by-kernel-hash, including the
// idempotent-re-insert and never-clobber-a-claimed-row guarantees those methods'
// own doc comments promise. Gated behind a reachable real Postgres exactly like the
// other tests in this file - SKIPS rather than failing the suite or fabricating a
// pass.
func TestBurnClaimRowMethods_AgainstRealPostgres(t *testing.T) {
	dsn := requireTestDSN(t)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	database, err := Connect(ctx, dsn)
	if err != nil {
		t.Skipf("SKIP: no reachable Postgres to test real burn_claims row methods against (TEST_POSTGRES_DSN): %v", err)
	}
	defer database.Close()

	if err := dbtest.Reset(ctx, database.Pool); err != nil {
		t.Fatalf("cleanup before test: %v", err)
	}
	if err := database.Migrate(ctx); err != nil {
		t.Fatalf("Migrate() error = %v", err)
	}

	b1 := BurnClaim{L1BurnTxHash: "kernel-aa", Commitment: "commit-aa", BurnHeight: 1000, Status: "pending"}
	b2 := BurnClaim{L1BurnTxHash: "kernel-bb", Commitment: "commit-bb", BurnHeight: 2000, Status: "pending"}

	if err := database.InsertPendingBurnClaim(ctx, b1); err != nil {
		t.Fatalf("InsertPendingBurnClaim(b1): %v", err)
	}
	if err := database.InsertPendingBurnClaim(ctx, b2); err != nil {
		t.Fatalf("InsertPendingBurnClaim(b2): %v", err)
	}
	// Re-inserting the same l1_burn_tx_hash must be a clean no-op, not a
	// constraint-violation error - internal/burnclaim's scanner re-scans
	// overlapping height ranges by design.
	if err := database.InsertPendingBurnClaim(ctx, b1); err != nil {
		t.Fatalf("InsertPendingBurnClaim(b1) [re-insert]: %v", err)
	}
	// A second kernel committing to b1's commitment, or b1's kernel with another
	// commitment, is not recorded, and says so with ErrBurnConflict - never a
	// constraint violation, which would stop the scanner at it on every pass.
	for _, tc := range []struct {
		name string
		b    BurnClaim
		want string
	}{
		{"commitment under another kernel", BurnClaim{L1BurnTxHash: "kernel-cc", Commitment: "commit-aa", BurnHeight: 3000},
			"burn kernel kernel-cc commits to commit-aa, which is recorded under burn kernel kernel-aa"},
		{"kernel with another commitment", BurnClaim{L1BurnTxHash: "kernel-aa", Commitment: "commit-cc", BurnHeight: 3000},
			"burn kernel kernel-aa is recorded with commitment commit-aa, not commit-cc"},
		// Both rows conflict: the one with this kernel is named.
		{"kernel and commitment of two burns", BurnClaim{L1BurnTxHash: "kernel-aa", Commitment: "commit-bb", BurnHeight: 3000},
			"burn kernel kernel-aa is recorded with commitment commit-aa, not commit-bb"},
	} {
		err := database.InsertPendingBurnClaim(ctx, tc.b)
		if !errors.Is(err, ErrBurnConflict) || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: InsertPendingBurnClaim() error = %v, want ErrBurnConflict: %s", tc.name, err, tc.want)
		}
	}

	pending, err := database.ListBurnClaimsByStatus(ctx, "pending")
	if err != nil {
		t.Fatalf("ListBurnClaimsByStatus(pending): %v", err)
	}
	if len(pending) != 2 {
		t.Fatalf("len(pending) = %d, want 2 (re-insert must not duplicate)", len(pending))
	}
	// Ordered by burn_height ASC.
	if pending[0].L1BurnTxHash != "kernel-aa" || pending[1].L1BurnTxHash != "kernel-bb" {
		t.Errorf("pending order = [%s, %s], want [kernel-aa, kernel-bb] (ORDER BY burn_height ASC)", pending[0].L1BurnTxHash, pending[1].L1BurnTxHash)
	}
	if pending[0].ClaimPublicKey != nil {
		t.Errorf("ClaimPublicKey = %v, want nil (never populated by the L1 scanner - see migration 0003's comment)", pending[0].ClaimPublicKey)
	}

	// Claim b1 by commitment.
	claimedAt := time.Now().UTC().Truncate(time.Second)
	if err := database.MarkBurnClaimed(ctx, "commit-aa", claimedAt); err != nil {
		t.Fatalf("MarkBurnClaimed: %v", err)
	}

	claimed, err := database.ListBurnClaimsByStatus(ctx, "claimed")
	if err != nil {
		t.Fatalf("ListBurnClaimsByStatus(claimed): %v", err)
	}
	if len(claimed) != 1 || claimed[0].L1BurnTxHash != "kernel-aa" {
		t.Fatalf("claimed = %+v, want exactly [kernel-aa]", claimed)
	}
	if claimed[0].ClaimedAt == nil || !claimed[0].ClaimedAt.Equal(claimedAt) {
		t.Errorf("ClaimedAt = %v, want %v", claimed[0].ClaimedAt, claimedAt)
	}

	// Mark b2 stuck.
	if err := database.MarkBurnStuck(ctx, "kernel-bb"); err != nil {
		t.Fatalf("MarkBurnStuck: %v", err)
	}
	stuck, err := database.ListBurnClaimsByStatus(ctx, "stuck")
	if err != nil {
		t.Fatalf("ListBurnClaimsByStatus(stuck): %v", err)
	}
	if len(stuck) != 1 || stuck[0].L1BurnTxHash != "kernel-bb" {
		t.Fatalf("stuck = %+v, want exactly [kernel-bb]", stuck)
	}

	// MarkBurnStuck must never touch an already-claimed row, even if (hypothetically)
	// called against it.
	if err := database.MarkBurnStuck(ctx, "kernel-aa"); err != nil {
		t.Fatalf("MarkBurnStuck(already-claimed): %v", err)
	}
	var statusAfter string
	if err := database.Pool.QueryRow(ctx, `SELECT status FROM burn_claims WHERE l1_burn_tx_hash = $1`, "kernel-aa").Scan(&statusAfter); err != nil {
		t.Fatalf("query status: %v", err)
	}
	if statusAfter != "claimed" {
		t.Errorf("status = %q, want \"claimed\" (MarkBurnStuck must not clobber an already-claimed row)", statusAfter)
	}

	// No rows remain 'pending' now.
	remaining, err := database.ListBurnClaimsByStatus(ctx, "pending")
	if err != nil {
		t.Fatalf("ListBurnClaimsByStatus(pending) [final]: %v", err)
	}
	if len(remaining) != 0 {
		t.Errorf("remaining pending = %d, want 0", len(remaining))
	}

	// 'stuck' is an alert, not a final state: a stuck burn whose claim appears later
	// (internal/burnclaim rechecks stuck burns) moves to 'claimed'.
	lateClaim := claimedAt.Add(time.Hour)
	if err := database.MarkBurnClaimed(ctx, "commit-bb", lateClaim); err != nil {
		t.Fatalf("MarkBurnClaimed(stuck row): %v", err)
	}
	var lateStatus string
	var lateClaimedAt *time.Time
	if err := database.Pool.QueryRow(ctx, `SELECT status, claimed_at FROM burn_claims WHERE l1_burn_tx_hash = $1`, "kernel-bb").Scan(&lateStatus, &lateClaimedAt); err != nil {
		t.Fatalf("query stuck row after claim: %v", err)
	}
	if lateStatus != "claimed" || lateClaimedAt == nil || !lateClaimedAt.Equal(lateClaim) {
		t.Errorf("stuck row after MarkBurnClaimed: status %q, claimed_at %v; want claimed at %v", lateStatus, lateClaimedAt, lateClaim)
	}
}

// TestUpsertTemplateRegistryMetadata_MergesWithoutClobberingOtherSourcesFields is the
// real, live-Postgres proof DISPATCH_BRIEF.md (step 6) asks for: internal/explorer's
// UpsertTemplateRegistryEntry (source A, from the indexer's own template catalogue)
// and internal/registry's UpsertTemplateRegistryMetadata (source B, from the
// community template-metadata server) write the SAME template_registry row keyed on
// template_address, from two independent upstream sources with different field
// coverage - this proves B upserting the metadata-server-only fields does not
// clobber A's core catalogue fields, and a later A upsert does not null out B's
// metadata-server-only fields either (since UpsertTemplateRegistryEntry's SQL never
// references those columns at all - see that method's doc comment).
//
// Gated behind a reachable real Postgres exactly like this file's other live tests -
// SKIPS rather than failing the suite or fabricating a pass.
func TestUpsertTemplateRegistryMetadata_MergesWithoutClobberingOtherSourcesFields(t *testing.T) {
	dsn := requireTestDSN(t)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	database, err := Connect(ctx, dsn)
	if err != nil {
		t.Skipf("SKIP: no reachable Postgres to test real upsert merge semantics against (TEST_POSTGRES_DSN): %v", err)
	}
	defer database.Close()

	if err := dbtest.Reset(ctx, database.Pool); err != nil {
		t.Fatalf("cleanup before test: %v", err)
	}
	if err := database.Migrate(ctx); err != nil {
		t.Fatalf("Migrate() error = %v", err)
	}

	const addr = "0bd8d5844741b0a76fa113f6bcd63121150961ae13c61bc4b18d92a63b98d303"

	// Source A (internal/explorer, from the indexer's REST /templates/catalogue):
	// writes only the core catalogue fields - has no concept of
	// author_friendly_name/code_size/is_featured/metadata/definition at all.
	if err := database.UpsertTemplateRegistryEntry(ctx, TemplateRegistryEntry{
		TemplateAddress: addr,
		TemplateName:    "TariStableCoin",
		AuthorPublicKey: "3c6eebdcb2939ebad646a9d464874005aa979f1e575b72cd2a690289f10e5e50",
		BinaryHash:      "2baac65d72f75cf7e0de433c7cab1d14d162f3c7249795c0d9add0dde59c9ce2",
		AtEpoch:         9013,
	}); err != nil {
		t.Fatalf("UpsertTemplateRegistryEntry() [source A] error = %v", err)
	}

	// Source B (internal/registry, from the community metadata server): a real
	// live-shaped partial upsert - metadata_hash/author_friendly_name are nil (both
	// genuinely null on this template, per the live fixture), definition is nil
	// (this is the /featured route's shape, not the per-address route), but
	// code_size/is_featured/metadata are real, non-nil values.
	codeSize := int64(157535)
	isFeatured := true
	metadataJSON := []byte(`{"name":"tari-stablecoin-minimal","version":"0.1.0","tags":["token","fungible","defi","stablecoin"],"category":"token"}`)
	if err := database.UpsertTemplateRegistryMetadata(ctx, TemplateRegistryMetadataEntry{
		TemplateAddress: addr,
		CodeSize:        &codeSize,
		IsFeatured:      &isFeatured,
		Metadata:        metadataJSON,
	}); err != nil {
		t.Fatalf("UpsertTemplateRegistryMetadata() [source B, partial] error = %v", err)
	}

	var gotName, gotAuthor, gotBinaryHash string
	var gotAtEpoch int64
	var gotCodeSize *int64
	var gotIsFeatured bool
	var gotMetadata []byte
	err = database.Pool.QueryRow(ctx,
		`SELECT template_name, author_public_key, binary_hash, at_epoch, code_size, is_featured, metadata
		 FROM template_registry WHERE template_address = $1`, addr,
	).Scan(&gotName, &gotAuthor, &gotBinaryHash, &gotAtEpoch, &gotCodeSize, &gotIsFeatured, &gotMetadata)
	if err != nil {
		t.Fatalf("query merged row: %v", err)
	}

	// Source A's core fields must have survived source B's partial upsert untouched.
	if gotName != "TariStableCoin" {
		t.Errorf("template_name = %q, want TariStableCoin (source A's value clobbered)", gotName)
	}
	if gotAuthor != "3c6eebdcb2939ebad646a9d464874005aa979f1e575b72cd2a690289f10e5e50" {
		t.Errorf("author_public_key = %q (source A's value clobbered)", gotAuthor)
	}
	if gotAtEpoch != 9013 {
		t.Errorf("at_epoch = %d, want 9013 (source A's value clobbered)", gotAtEpoch)
	}
	// Source B's own fields must have been applied.
	if gotCodeSize == nil || *gotCodeSize != 157535 {
		t.Errorf("code_size = %v, want 157535 (source B's value not applied)", gotCodeSize)
	}
	if !gotIsFeatured {
		t.Errorf("is_featured = false, want true (source B's value not applied)")
	}
	if len(gotMetadata) == 0 {
		t.Errorf("metadata = %q, want the real metadata JSON blob (source B's value not applied)", gotMetadata)
	}

	// A subsequent source A upsert (e.g. explorer re-walking the catalogue) must NOT
	// null out source B's metadata-server-only fields - UpsertTemplateRegistryEntry's
	// SQL never references those columns at all.
	if err := database.UpsertTemplateRegistryEntry(ctx, TemplateRegistryEntry{
		TemplateAddress: addr,
		TemplateName:    "TariStableCoin",
		AuthorPublicKey: "3c6eebdcb2939ebad646a9d464874005aa979f1e575b72cd2a690289f10e5e50",
		BinaryHash:      "2baac65d72f75cf7e0de433c7cab1d14d162f3c7249795c0d9add0dde59c9ce2",
		AtEpoch:         9014, // simulate a re-observation at a later epoch
	}); err != nil {
		t.Fatalf("UpsertTemplateRegistryEntry() [source A, re-observed] error = %v", err)
	}
	err = database.Pool.QueryRow(ctx,
		`SELECT at_epoch, code_size, is_featured, metadata FROM template_registry WHERE template_address = $1`, addr,
	).Scan(&gotAtEpoch, &gotCodeSize, &gotIsFeatured, &gotMetadata)
	if err != nil {
		t.Fatalf("query row after re-observed source A upsert: %v", err)
	}
	if gotAtEpoch != 9014 {
		t.Errorf("at_epoch = %d, want 9014 after a re-observed source A upsert", gotAtEpoch)
	}
	if gotCodeSize == nil || *gotCodeSize != 157535 {
		t.Errorf("code_size = %v, want 157535 to survive source A's upsert (which never touches this column)", gotCodeSize)
	}
	if !gotIsFeatured {
		t.Errorf("is_featured = false, want true to survive source A's upsert")
	}
	if len(gotMetadata) == 0 {
		t.Errorf("metadata = %q, want the metadata JSON blob to survive source A's upsert", gotMetadata)
	}

	// Finally: a brand-new template_address internal/registry observes before
	// internal/explorer ever does gets no row while any NOT NULL catalogue column is
	// unknown: a placeholder ("" or 0) would show as data.
	const newAddr = "0000000000000000000000000000000000000000000000000000000000000002"
	newCodeSize := int64(324798)
	for _, partial := range []TemplateRegistryMetadataEntry{
		{TemplateAddress: newAddr, CodeSize: &newCodeSize},
		{TemplateAddress: newAddr, TemplateName: ptr("Faucet"), AuthorPublicKey: ptr("00"), BinaryHash: ptr("bh"), CodeSize: &newCodeSize},
		{TemplateAddress: newAddr, TemplateName: ptr("Faucet"), AuthorPublicKey: ptr("00"), AtEpoch: ptr(uint64(7)), IsFeatured: ptr(true)},
	} {
		if err := database.UpsertTemplateRegistryMetadata(ctx, partial); err != nil {
			t.Fatalf("UpsertTemplateRegistryMetadata() [new template_address, partial] error = %v", err)
		}
		var n int
		if err := database.Pool.QueryRow(ctx, `SELECT count(*) FROM template_registry WHERE template_address = $1`, newAddr).Scan(&n); err != nil {
			t.Fatalf("count rows: %v", err)
		}
		if n != 0 {
			t.Fatalf("a partial entry for an unknown template wrote a row, want none")
		}
	}

	// With every catalogue column known it inserts, as given; an is_featured it does
	// not know is false, "not known to be featured".
	if err := database.UpsertTemplateRegistryMetadata(ctx, TemplateRegistryMetadataEntry{
		TemplateAddress: newAddr,
		TemplateName:    ptr("Faucet"),
		AuthorPublicKey: ptr("00"),
		BinaryHash:      ptr("bh"),
		AtEpoch:         ptr(uint64(0)),
		CodeSize:        &newCodeSize,
	}); err != nil {
		t.Fatalf("UpsertTemplateRegistryMetadata() [new template_address, complete] error = %v", err)
	}
	var newName, newAuthor, newBinaryHash string
	var newAtEpoch int64
	var newIsFeatured bool
	err = database.Pool.QueryRow(ctx,
		`SELECT template_name, author_public_key, binary_hash, at_epoch, code_size, is_featured FROM template_registry WHERE template_address = $1`, newAddr,
	).Scan(&newName, &newAuthor, &newBinaryHash, &newAtEpoch, &gotCodeSize, &newIsFeatured)
	if err != nil {
		t.Fatalf("query newly-inserted row: %v", err)
	}
	if newName != "Faucet" || newAuthor != "00" || newBinaryHash != "bh" || newAtEpoch != 0 ||
		gotCodeSize == nil || *gotCodeSize != newCodeSize || newIsFeatured {
		t.Errorf("new row = name=%q author=%q binary_hash=%q at_epoch=%d code_size=%v is_featured=%v, want the values given and is_featured false",
			newName, newAuthor, newBinaryHash, newAtEpoch, gotCodeSize, newIsFeatured)
	}

	// On a stored row, an entry of nil members changes nothing, and a member given as
	// a zero value replaces the stored one.
	readAll := func() string {
		t.Helper()
		var row string
		if err := database.Pool.QueryRow(ctx, `SELECT row_to_json(t)::text FROM (
			SELECT template_name, author_public_key, binary_hash, at_epoch, metadata_hash,
				author_friendly_name, code_size, is_featured, metadata, definition
			FROM template_registry WHERE template_address = $1) t`, addr).Scan(&row); err != nil {
			t.Fatalf("read row: %v", err)
		}
		return row
	}
	before := readAll()
	if err := database.UpsertTemplateRegistryMetadata(ctx, TemplateRegistryMetadataEntry{TemplateAddress: addr}); err != nil {
		t.Fatalf("UpsertTemplateRegistryMetadata() [nil members] error = %v", err)
	}
	if after := readAll(); after != before {
		t.Errorf("an entry of nil members changed the row:\n got %s\nwant %s", after, before)
	}
	if err := database.UpsertTemplateRegistryMetadata(ctx, TemplateRegistryMetadataEntry{
		TemplateAddress: addr,
		AtEpoch:         ptr(uint64(0)),
		CodeSize:        ptr(int64(0)),
		IsFeatured:      ptr(false),
	}); err != nil {
		t.Fatalf("UpsertTemplateRegistryMetadata() [zero values] error = %v", err)
	}
	err = database.Pool.QueryRow(ctx,
		`SELECT template_name, at_epoch, code_size, is_featured FROM template_registry WHERE template_address = $1`, addr,
	).Scan(&gotName, &gotAtEpoch, &gotCodeSize, &gotIsFeatured)
	if err != nil {
		t.Fatalf("query row after zero values: %v", err)
	}
	if gotName != "TariStableCoin" || gotAtEpoch != 0 || gotCodeSize == nil || *gotCodeSize != 0 || gotIsFeatured {
		t.Errorf("row = name=%q at_epoch=%d code_size=%v is_featured=%v, want the name kept and the zero values given",
			gotName, gotAtEpoch, gotCodeSize, gotIsFeatured)
	}
}

// TestConnect_UnparsableDSNErrorQuotesNoneOfIt confirms a DSN that does not parse
// gives an error with none of the DSN in it. pgx's own message quotes the DSN and
// masks its password only best effort: here it would keep "s3cret-tail", the half of
// a password with an unquoted space. No Postgres is needed: parsing fails first.
func TestConnect_UnparsableDSNErrorQuotesNoneOfIt(t *testing.T) {
	for _, dsn := range []string{
		"host=127.0.0.1 user=alice password=hunter2 s3cret-tail",
		"postgres://alice:s3cret-tail@127.0.0.1:notaport/db",
	} {
		_, err := Connect(context.Background(), dsn)
		if err == nil {
			t.Fatalf("Connect(%q) error = nil, want a parse error", dsn)
		}
		for _, leak := range []string{"s3cret-tail", "hunter2", "alice", "127.0.0.1"} {
			if strings.Contains(err.Error(), leak) {
				t.Errorf("Connect() error %q contains %q", err, leak)
			}
		}
		if !strings.Contains(err.Error(), "does not parse") {
			t.Errorf("Connect() error = %q, want it to say the DSN does not parse", err)
		}
	}
}
