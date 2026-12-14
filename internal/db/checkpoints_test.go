package db

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"reflect"
	"sort"
	"testing"
	"time"

	"github.com/Jagtech-Services/go-tari-ootle-explorer/internal/dbtest"
)

// migratedDB returns a connection to an empty, migrated test database, skipping the
// test when there is no Postgres.
func migratedDB(t *testing.T) (*DB, context.Context) {
	t.Helper()
	database := connectOrSkip(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	if err := dbtest.Reset(ctx, database.Pool); err != nil {
		t.Fatalf("reset: %v", err)
	}
	if err := database.Migrate(ctx); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	return database, ctx
}

// sha returns a lower-case hex SHA-256 standing for a checkpoint's bytes.
func sha(label string) string {
	sum := sha256.Sum256([]byte(label))
	return hex.EncodeToString(sum[:])
}

// cp is a checkpoint of epoch for shards start..end, whose hash names all three.
func cp(epoch uint64, start, end uint32) EpochCheckpoint {
	return EpochCheckpoint{
		Epoch:                  epoch,
		ShardGroupStart:        start,
		ShardGroupEndInclusive: end,
		CheckpointSHA256:       sha(fmt.Sprintf("%d:%d-%d", epoch, start, end)),
	}
}

func insertAll(ctx context.Context, t *testing.T, database *DB, rows ...EpochCheckpoint) {
	t.Helper()
	for _, c := range rows {
		inserted, recorded, err := database.InsertEpochCheckpoint(ctx, c)
		if err != nil || !inserted || recorded != c.CheckpointSHA256 {
			t.Fatalf("InsertEpochCheckpoint(%d %d-%d) = %v, %q, %v; want inserted", c.Epoch, c.ShardGroupStart, c.ShardGroupEndInclusive, inserted, recorded, err)
		}
	}
}

// keys names each row by epoch and shard group, e.g. "1092:1-128".
func keys(rows []EpochCheckpoint) []string {
	out := make([]string, len(rows))
	for i, c := range rows {
		out[i] = fmt.Sprintf("%d:%d-%d", c.Epoch, c.ShardGroupStart, c.ShardGroupEndInclusive)
	}
	return out
}

func TestResetCoversEveryMigratedTable(t *testing.T) {
	database, ctx := migratedDB(t)

	rows, err := database.Pool.Query(ctx, `
		SELECT table_name FROM information_schema.tables
		WHERE table_schema = current_schema() AND table_type = 'BASE TABLE'`)
	if err != nil {
		t.Fatalf("list tables: %v", err)
	}
	defer rows.Close()
	var got []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatalf("scan: %v", err)
		}
		got = append(got, name)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("list tables: %v", err)
	}
	want := dbtest.Tables()
	sort.Strings(got)
	sort.Strings(want)
	if !reflect.DeepEqual(got, want) {
		t.Errorf("Migrate creates %v, dbtest.Tables lists %v", got, want)
	}
}

func TestInsertEpochCheckpoint_FirstSeenWins(t *testing.T) {
	database, ctx := migratedDB(t)

	setHash := sha("next set")
	first := cp(1092, 1, 128)
	first.NextEpochValidatorSetHash = &setHash
	insertAll(ctx, t, database, first)

	stored, err := database.ListEpochCheckpoints(ctx, nil, 10)
	if err != nil || len(stored) != 1 {
		t.Fatalf("ListEpochCheckpoints = %v, %v; want the one row", stored, err)
	}
	if stored[0].FirstSeenAt.IsZero() || stored[0].NextEpochValidatorSetHash == nil || *stored[0].NextEpochValidatorSetHash != setHash {
		t.Errorf("stored row %+v, want first_seen_at set and the next-epoch set hash kept", stored[0])
	}

	again := first
	again.CheckpointSHA256 = sha("another checkpoint")
	again.NextEpochValidatorSetHash = nil
	inserted, recorded, err := database.InsertEpochCheckpoint(ctx, again)
	if err != nil {
		t.Fatalf("InsertEpochCheckpoint (same key): %v", err)
	}
	if inserted || recorded != first.CheckpointSHA256 {
		t.Errorf("InsertEpochCheckpoint (same key) = %v, %q; want not inserted, the first hash", inserted, recorded)
	}

	inserted, recorded, err = database.InsertEpochCheckpoint(ctx, first)
	if err != nil || inserted || recorded != first.CheckpointSHA256 {
		t.Errorf("InsertEpochCheckpoint (same checkpoint again) = %v, %q, %v; want not inserted, its hash", inserted, recorded, err)
	}

	after, err := database.ListEpochCheckpoints(ctx, nil, 10)
	if err != nil {
		t.Fatalf("ListEpochCheckpoints: %v", err)
	}
	if !reflect.DeepEqual(after, stored) {
		t.Errorf("row after the repeated inserts %+v, want it unchanged: %+v", after, stored)
	}
}

func TestInsertEpochCheckpoint_RefusesBadValues(t *testing.T) {
	database, ctx := migratedDB(t)

	upper := sha("x")
	upperHash := "ABCDEF" + upper[6:]
	short := "abc"
	cases := map[string]EpochCheckpoint{
		"start after end":        {Epoch: 1, ShardGroupStart: 129, ShardGroupEndInclusive: 128, CheckpointSHA256: sha("a")},
		"end past shard 256":     {Epoch: 1, ShardGroupStart: 1, ShardGroupEndInclusive: 257, CheckpointSHA256: sha("b")},
		"empty hash":             {Epoch: 1, ShardGroupStart: 1, ShardGroupEndInclusive: 256, CheckpointSHA256: ""},
		"upper-case hash":        {Epoch: 1, ShardGroupStart: 1, ShardGroupEndInclusive: 256, CheckpointSHA256: upperHash},
		"short set hash":         {Epoch: 1, ShardGroupStart: 1, ShardGroupEndInclusive: 256, CheckpointSHA256: sha("c"), NextEpochValidatorSetHash: &short},
		"epoch past int64 range": {Epoch: 1 << 63, ShardGroupStart: 1, ShardGroupEndInclusive: 256, CheckpointSHA256: sha("d")},
	}
	for name, c := range cases {
		if _, _, err := database.InsertEpochCheckpoint(ctx, c); err == nil {
			t.Errorf("%s: InsertEpochCheckpoint accepted %+v", name, c)
		}
	}
	if rows, err := database.ListEpochCheckpoints(ctx, nil, 10); err != nil || len(rows) != 0 {
		t.Errorf("ListEpochCheckpoints = %v, %v; want nothing recorded", keys(rows), err)
	}

	// Shard group 0 (the global shard) through 256, and a single shard, are valid.
	insertAll(ctx, t, database, cp(1, 0, 256), cp(2, 256, 256))
}

func TestListEpochCheckpoints_PagesNewestFirstInShardOrder(t *testing.T) {
	database, ctx := migratedDB(t)

	// Inserted out of order; two rows share epoch 11 and shard_group_start 1.
	insertAll(ctx, t, database,
		cp(10, 129, 256), cp(12, 1, 256), cp(11, 1, 64), cp(10, 1, 128),
		cp(11, 129, 256), cp(11, 1, 128), cp(11, 65, 128),
	)
	want := []string{"12:1-256", "11:1-64", "11:1-128", "11:65-128", "11:129-256", "10:1-128", "10:129-256"}

	all, err := database.ListEpochCheckpoints(ctx, nil, 100)
	if err != nil {
		t.Fatalf("ListEpochCheckpoints: %v", err)
	}
	if got := keys(all); !reflect.DeepEqual(got, want) {
		t.Fatalf("one page = %v, want %v", got, want)
	}

	for _, size := range []int{1, 2, 3} {
		var paged []string
		var after *CheckpointCursor
		for page := 0; page < 20; page++ {
			rows, err := database.ListEpochCheckpoints(ctx, after, size)
			if err != nil {
				t.Fatalf("page %d of %d: %v", page, size, err)
			}
			if len(rows) > size {
				t.Fatalf("page %d of %d holds %d rows", page, size, len(rows))
			}
			if len(rows) == 0 {
				break
			}
			paged = append(paged, keys(rows)...)
			last := rows[len(rows)-1]
			after = &CheckpointCursor{Epoch: last.Epoch, ShardGroupStart: last.ShardGroupStart, ShardGroupEndInclusive: last.ShardGroupEndInclusive}
		}
		if !reflect.DeepEqual(paged, want) {
			t.Errorf("pages of %d = %v, want %v", size, paged, want)
		}
	}

	for _, limit := range []int{0, -1} {
		if _, err := database.ListEpochCheckpoints(ctx, nil, limit); err == nil {
			t.Errorf("ListEpochCheckpoints(limit %d): want an error", limit)
		}
	}
}

func TestLatestEpochCheckpoints_WalksTheShards(t *testing.T) {
	cases := []struct {
		name string
		rows []EpochCheckpoint
		want []string
	}{
		{"nothing recorded", nil, nil},
		{"one group", []EpochCheckpoint{cp(7, 1, 256), cp(8, 1, 256)}, []string{"8:1-256"}},
		{
			// The second group is an epoch behind: it must be shown, not hidden by the
			// first group's newer epoch.
			"a group behind",
			[]EpochCheckpoint{cp(1092, 1, 128), cp(1091, 129, 256), cp(1091, 1, 128), cp(1090, 129, 256)},
			[]string{"1092:1-128", "1091:129-256"},
		},
		{
			"an older single group superseded per shard",
			[]EpochCheckpoint{cp(1090, 1, 256), cp(1092, 1, 128), cp(1091, 129, 256)},
			[]string{"1092:1-128", "1091:129-256"},
		},
		{
			// Upstream's walk stops at the first shard no checkpoint holds.
			"a gap",
			[]EpochCheckpoint{cp(5, 1, 128), cp(5, 200, 256)},
			[]string{"5:1-128"},
		},
		{
			// After a split, shard 129's latest checkpoint is still the whole range's.
			"a split not yet checkpointed everywhere",
			[]EpochCheckpoint{cp(10, 1, 256), cp(11, 1, 128)},
			[]string{"11:1-128", "10:1-256"},
		},
		{"a group holding the global shard", []EpochCheckpoint{cp(3, 0, 256)}, []string{"3:0-256"}},
		{"no group holds shard 1", []EpochCheckpoint{cp(3, 2, 256)}, nil},
		{
			"many single-shard groups",
			func() []EpochCheckpoint {
				var rows []EpochCheckpoint
				for s := uint32(1); s <= 256; s++ {
					rows = append(rows, cp(4, s, s))
				}
				return rows
			}(),
			func() []string {
				var want []string
				for s := 1; s <= 256; s++ {
					want = append(want, fmt.Sprintf("4:%d-%d", s, s))
				}
				return want
			}(),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			database, ctx := migratedDB(t)
			insertAll(ctx, t, database, tc.rows...)

			got, err := database.LatestEpochCheckpoints(ctx)
			if err != nil {
				t.Fatalf("LatestEpochCheckpoints: %v", err)
			}
			if g := keys(got); len(g) != len(tc.want) || (len(g) > 0 && !reflect.DeepEqual(g, tc.want)) {
				t.Errorf("LatestEpochCheckpoints = %v, want %v", g, tc.want)
			}
			for _, c := range got {
				if c.CheckpointSHA256 != sha(fmt.Sprintf("%d:%d-%d", c.Epoch, c.ShardGroupStart, c.ShardGroupEndInclusive)) {
					t.Errorf("row %d:%d-%d came back with another row's hash", c.Epoch, c.ShardGroupStart, c.ShardGroupEndInclusive)
				}
			}
		})
	}
}

// TestLatestCheckpointEpochForShard: the latest epoch of a recorded checkpoint whose
// shard group holds the shard, whatever the group's bounds, and none for a shard no
// recorded group holds.
func TestLatestCheckpointEpochForShard(t *testing.T) {
	database, ctx := migratedDB(t)

	if epoch, ok, err := database.LatestCheckpointEpochForShard(ctx, 1); err != nil || ok {
		t.Fatalf("nothing recorded: LatestCheckpointEpochForShard(1) = %d, %v, %v; want none", epoch, ok, err)
	}

	insertAll(ctx, t, database,
		cp(1090, 1, 256),
		cp(1091, 1, 128), cp(1091, 129, 256),
		cp(1092, 1, 128),
		cp(1093, 1, 64), cp(1093, 65, 128),
	)
	cases := []struct {
		shard uint32
		want  uint64
		ok    bool
	}{
		{shard: 0, ok: false},
		{shard: 1, want: 1093, ok: true},
		{shard: 64, want: 1093, ok: true},
		{shard: 65, want: 1093, ok: true},
		{shard: 128, want: 1093, ok: true},
		{shard: 129, want: 1091, ok: true},
		{shard: 256, want: 1091, ok: true},
		{shard: 257, ok: false},
	}
	for _, tc := range cases {
		epoch, ok, err := database.LatestCheckpointEpochForShard(ctx, tc.shard)
		if err != nil || ok != tc.ok || epoch != tc.want {
			t.Errorf("LatestCheckpointEpochForShard(%d) = %d, %v, %v; want %d, %v", tc.shard, epoch, ok, err, tc.want, tc.ok)
		}
	}

	// The global group 0-256 holds shard 0.
	insertAll(ctx, t, database, cp(5, 0, 256))
	if epoch, ok, err := database.LatestCheckpointEpochForShard(ctx, 0); err != nil || !ok || epoch != 5 {
		t.Errorf("LatestCheckpointEpochForShard(0) = %d, %v, %v; want 5", epoch, ok, err)
	}
}

// TestMigration0005_DeletesOnlyTheSyntheticBlockRow: 0005 deletes the row the
// pre-0005 explorer made up from an all-zero checkpoint header, and nothing else.
func TestMigration0005_DeletesOnlyTheSyntheticBlockRow(t *testing.T) {
	database, ctx := migratedDB(t)

	const synthetic = "1fb974657b9fa43283a1e393df71a3caa15bb998e8ccb085e06ca7646b83cdb0"
	if want := sha("0|0|0|0|0||||||"); synthetic != want {
		t.Fatalf("the synthetic row's id is %s, want the SHA-256 of the all-zero header string %s", synthetic, want)
	}
	if _, err := database.Pool.Exec(ctx, `
		INSERT INTO ootle_blocks (block_id, height, epoch, "timestamp", command_count) VALUES
			($1, 0, 0, 1700000000, 0),
			($2, 0, 0, 1700000000, 0),
			($1 || '-not', 5, 1, 1700000000, 0)
	`, synthetic, sha("another block")); err != nil {
		t.Fatalf("insert ootle_blocks rows: %v", err)
	}

	// Undo 0005 and apply it again.
	if _, err := database.Pool.Exec(ctx, `DROP TABLE epoch_checkpoints; DELETE FROM schema_migrations WHERE version = '0005_epoch_checkpoints'`); err != nil {
		t.Fatalf("undo 0005: %v", err)
	}
	if err := database.Migrate(ctx); err != nil {
		t.Fatalf("Migrate: %v", err)
	}

	rows, err := database.Pool.Query(ctx, `SELECT block_id FROM ootle_blocks ORDER BY block_id`)
	if err != nil {
		t.Fatalf("list ootle_blocks: %v", err)
	}
	defer rows.Close()
	var left []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			t.Fatalf("scan: %v", err)
		}
		left = append(left, id)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("list ootle_blocks: %v", err)
	}
	want := []string{synthetic + "-not", sha("another block")}
	sort.Strings(want)
	if !reflect.DeepEqual(left, want) {
		t.Errorf("ootle_blocks after 0005 = %v, want %v", left, want)
	}
}
