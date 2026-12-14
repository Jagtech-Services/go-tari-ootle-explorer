package db

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// EpochCheckpoint is a row of the epoch_checkpoints table: one shard group's
// checkpoint at the end of an epoch, as tari_indexer v0.57.0 serves it
// (indexer.EpochCheckpointEntry), less the CBOR-encoded checkpoint itself, of which
// it keeps the SHA-256 the explorer computed. Nothing in it is verified against the
// epoch's committee. See migrations/0005_epoch_checkpoints.up.sql.
//
// The JSON tags (the table's column names) are the /api shape.
type EpochCheckpoint struct {
	Epoch                  uint64 `json:"epoch"`
	ShardGroupStart        uint32 `json:"shard_group_start"`
	ShardGroupEndInclusive uint32 `json:"shard_group_end_inclusive"`
	// CheckpointSHA256 is the lower-case hex SHA-256 of the served checkpoint bytes,
	// computed by the explorer: the checkpoint's identity here, not a block id.
	CheckpointSHA256 string `json:"checkpoint_sha256"`
	// NextEpochValidatorSetHash is nil when the indexer served none.
	NextEpochValidatorSetHash *string `json:"next_epoch_validator_set_hash"`
	// FirstSeenAt is when the explorer first recorded the checkpoint; the database
	// sets it.
	FirstSeenAt time.Time `json:"first_seen_at"`
}

// CheckpointCursor is the position of a row in ListEpochCheckpoints' order: pass the
// last row of a page to get the next one.
type CheckpointCursor struct {
	Epoch                  uint64
	ShardGroupStart        uint32
	ShardGroupEndInclusive uint32
}

// InsertEpochCheckpoint records c unless a checkpoint of the same epoch and shard
// group is already recorded; it never overwrites one, and the database sets
// FirstSeenAt. It returns whether c was inserted and the checkpoint hash recorded for
// that epoch and shard group, which differs from c's when another checkpoint was
// recorded first: upstream never replaces a checkpoint, so a different one means
// another network or indexer served it, and the caller must treat it as an error.
func (d *DB) InsertEpochCheckpoint(ctx context.Context, c EpochCheckpoint) (inserted bool, recordedSHA256 string, err error) {
	err = d.Pool.QueryRow(ctx, `
		INSERT INTO epoch_checkpoints
			(epoch, shard_group_start, shard_group_end_inclusive, checkpoint_sha256, next_epoch_validator_set_hash)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (epoch, shard_group_start, shard_group_end_inclusive) DO NOTHING
		RETURNING checkpoint_sha256
	`, c.Epoch, c.ShardGroupStart, c.ShardGroupEndInclusive, c.CheckpointSHA256, c.NextEpochValidatorSetHash).Scan(&recordedSHA256)
	if err == nil {
		return true, recordedSHA256, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return false, "", fmt.Errorf("db: insert epoch checkpoint: %w", err)
	}

	// The checkpoint is already recorded. This statement sees it even when another
	// transaction recorded it after the insert began.
	err = d.Pool.QueryRow(ctx, `
		SELECT checkpoint_sha256 FROM epoch_checkpoints
		WHERE epoch = $1 AND shard_group_start = $2 AND shard_group_end_inclusive = $3
	`, c.Epoch, c.ShardGroupStart, c.ShardGroupEndInclusive).Scan(&recordedSHA256)
	if err != nil {
		return false, "", fmt.Errorf("db: insert epoch checkpoint: read the recorded checkpoint: %w", err)
	}
	return false, recordedSHA256, nil
}

// LatestCheckpointEpochsOfShards looks at the shards start..end that a recorded
// checkpoint holds and, for each, at the latest epoch of a recorded checkpoint whose
// shard group holds it. It returns the lowest and the highest of those epochs, and
// false when no recorded checkpoint holds any of the shards.
func (d *DB) LatestCheckpointEpochsOfShards(ctx context.Context, start, end uint32) (lowest, highest uint64, ok bool, err error) {
	if start > end {
		return 0, 0, false, fmt.Errorf("db: latest checkpoint epochs of shards %d-%d: the first shard is after the last", start, end)
	}
	var low, high *uint64
	err = d.Pool.QueryRow(ctx, `
		SELECT MIN(latest), MAX(latest) FROM (
			SELECT (SELECT c.epoch FROM epoch_checkpoints c
			         WHERE c.shard_group_start <= s AND c.shard_group_end_inclusive >= s
			         ORDER BY c.epoch DESC
			         LIMIT 1) AS latest
			  FROM generate_series($1::integer, $2::integer) AS s
		) per_shard
	`, start, end).Scan(&low, &high)
	if err != nil {
		return 0, 0, false, fmt.Errorf("db: latest checkpoint epochs of shards %d-%d: %w", start, end, err)
	}
	switch {
	case low == nil && high == nil:
		return 0, 0, false, nil
	case low == nil || high == nil:
		return 0, 0, false, fmt.Errorf("db: latest checkpoint epochs of shards %d-%d: the database answered one bound without the other", start, end)
	}
	return *low, *high, true, nil
}

const epochCheckpointColumns = `epoch, shard_group_start, shard_group_end_inclusive, checkpoint_sha256, next_epoch_validator_set_hash, first_seen_at`

func scanEpochCheckpoint(s rowScanner) (EpochCheckpoint, error) {
	var c EpochCheckpoint
	err := s.Scan(&c.Epoch, &c.ShardGroupStart, &c.ShardGroupEndInclusive, &c.CheckpointSHA256, &c.NextEpochValidatorSetHash, &c.FirstSeenAt)
	return c, err
}

// ListEpochCheckpoints returns up to limit recorded checkpoints, newest epoch first
// and, within an epoch, in shard order (shard_group_start, then
// shard_group_end_inclusive). With after set, it returns the rows that follow that
// position: pass the last row of the previous page. limit must be positive.
func (d *DB) ListEpochCheckpoints(ctx context.Context, after *CheckpointCursor, limit int) ([]EpochCheckpoint, error) {
	if limit < 1 {
		return nil, fmt.Errorf("db: list epoch checkpoints: limit %d is not positive", limit)
	}
	var (
		rows pgx.Rows
		err  error
	)
	if after == nil {
		rows, err = d.Pool.Query(ctx, `
			SELECT `+epochCheckpointColumns+` FROM epoch_checkpoints
			ORDER BY epoch DESC, shard_group_start, shard_group_end_inclusive
			LIMIT $1
		`, limit)
	} else {
		rows, err = d.Pool.Query(ctx, `
			SELECT `+epochCheckpointColumns+` FROM epoch_checkpoints
			WHERE epoch < $1
			   OR (epoch = $1 AND (shard_group_start, shard_group_end_inclusive) > ($2, $3))
			ORDER BY epoch DESC, shard_group_start, shard_group_end_inclusive
			LIMIT $4
		`, after.Epoch, after.ShardGroupStart, after.ShardGroupEndInclusive, limit)
	}
	if err != nil {
		return nil, fmt.Errorf("db: list epoch checkpoints: %w", err)
	}
	return collectEpochCheckpoints(rows, "list epoch checkpoints")
}

// LatestEpochCheckpoints returns, in shard order, the latest recorded checkpoint of
// the shard group holding each shard, each once: the latest checkpoint whose group
// holds shard 1, then the latest whose group holds the shard after that group's
// last, and so on until a shard no recorded checkpoint holds. That is the walk
// upstream's GET /epoch-checkpoints/latest/shard-groups makes over its own store
// (applications/tari_indexer/src/store.rs,
// epoch_checkpoint_get_latest_of_each_shard_group, tari-ootle v0.57.0), so the rows
// can be of different epochs: a shard group that is behind keeps its older
// checkpoint, and is not hidden by the others' newer ones. Of two checkpoints of the
// same epoch holding a shard, the one with the lower shard group comes first.
func (d *DB) LatestEpochCheckpoints(ctx context.Context) ([]EpochCheckpoint, error) {
	rows, err := d.Pool.Query(ctx, `
		WITH RECURSIVE walk AS (
			(SELECT `+epochCheckpointColumns+` FROM epoch_checkpoints
			  WHERE shard_group_start <= 1 AND shard_group_end_inclusive >= 1
			  ORDER BY epoch DESC, shard_group_start, shard_group_end_inclusive
			  LIMIT 1)
			UNION ALL
			SELECT next.* FROM walk
			CROSS JOIN LATERAL (
				SELECT `+epochCheckpointColumns+` FROM epoch_checkpoints c
				 WHERE c.shard_group_start <= walk.shard_group_end_inclusive + 1
				   AND c.shard_group_end_inclusive >= walk.shard_group_end_inclusive + 1
				 ORDER BY c.epoch DESC, c.shard_group_start, c.shard_group_end_inclusive
				 LIMIT 1
			) next
		)
		SELECT `+epochCheckpointColumns+` FROM walk ORDER BY shard_group_start, shard_group_end_inclusive
	`)
	if err != nil {
		return nil, fmt.Errorf("db: latest epoch checkpoints: %w", err)
	}
	return collectEpochCheckpoints(rows, "latest epoch checkpoints")
}

func collectEpochCheckpoints(rows pgx.Rows, what string) ([]EpochCheckpoint, error) {
	defer rows.Close()
	var out []EpochCheckpoint
	for rows.Next() {
		c, err := scanEpochCheckpoint(rows)
		if err != nil {
			return nil, fmt.Errorf("db: %s: scan: %w", what, err)
		}
		out = append(out, c)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("db: %s: %w", what, err)
	}
	return out, nil
}
