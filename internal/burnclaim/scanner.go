package burnclaim

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strings"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
	"github.com/Jagtech-Services/go-tari-ootle-explorer/internal/db"
)

// scanRange walks L1 blocks [fromHeight, toHeight] (inclusive) in ScanBatchSize-sized
// GetBlockByHeight calls, inserting every burn kernel found as a new 'pending'
// burn_claims row. Returns the number of burns found (including ones already
// recorded from an earlier overlapping scan - InsertPendingBurnClaim makes
// re-insertion a safe no-op, but this count still reflects every burn KERNEL seen in
// this call's range, not just newly-inserted ones - see this package's doc comment
// on why re-scanning overlapping ranges is expected). A burn that conflicts with a
// recorded one (db.ErrBurnConflict) goes to resolveConflict and the scan goes on past
// it: stopping there would stop the scan for good.
func (t *Tracker) scanRange(ctx context.Context, fromHeight, toHeight uint64) (int, error) {
	if fromHeight > toHeight {
		return 0, nil
	}

	found := 0
	for start := fromHeight; start <= toHeight; start += ScanBatchSize {
		end := start + ScanBatchSize - 1
		if end > toHeight {
			end = toHeight
		}
		heights := make([]uint64, 0, end-start+1)
		for h := start; h <= end; h++ {
			heights = append(heights, h)
		}

		blocks, err := t.L1.GetBlockByHeight(ctx, heights)
		if err == nil {
			err = checkBlockBatch(heights, blocks)
		}
		if err != nil {
			return found, fmt.Errorf("burnclaim: scan range: get blocks [%d,%d]: %w", start, end, err)
		}

		for _, blk := range blocks {
			burns, err := burnsInBlock(blk)
			if err != nil {
				return found, fmt.Errorf("burnclaim: scan range: %w", err)
			}
			for _, b := range burns {
				err := t.Store.InsertPendingBurnClaim(ctx, b)
				var conflict *db.BurnConflictError
				switch {
				case errors.As(err, &conflict):
					t.resolveConflict(ctx, conflict)
				case errors.Is(err, db.ErrBurnConflict):
					t.logOnce(fmt.Sprintf("burnclaim: warning: scan range: L1 block %d: %v; the recorded burn is kept. "+
						"One chain never holds a burn commitment twice: an operator should check the L1 hosts", b.BurnHeight, err))
				case err != nil:
					return found, fmt.Errorf("burnclaim: scan range: insert pending burn %s: %w", b.L1BurnTxHash, err)
				}
				found++
			}
		}
	}
	return found, nil
}

// resolveConflict handles a burn the scan saw that conflicts with a recorded one
// (db.ErrBurnConflict): its commitment recorded under another kernel, its kernel with
// another commitment, or the same burn at another height. One valid chain never holds
// a burn commitment twice, so the two were read from different chains (the recorded
// one from a block a reorg has since replaced, or from L1 hosts on different forks),
// or a host answered wrongly.
//
// The recorded row is moved to the burn just seen only when the chain shows it: the
// row is still pending with the same commitment, and the L1 block now at the
// recorded height no longer holds the recorded kernel. A block that could not be read
// shows nothing, so the row is then kept, as it is when the block still holds the
// kernel (the hosts disagree) or the row is no longer pending. A kept conflict is a
// warning for an operator, logged once.
func (t *Tracker) resolveConflict(ctx context.Context, c *db.BurnConflictError) {
	seen, rec := c.Seen, c.Recorded
	keep := func(why string) {
		t.logOnce(fmt.Sprintf("burnclaim: warning: scan range: L1 block %d: %v; %s. The recorded burn is kept. "+
			"One chain never holds a burn commitment twice, so a reorg, L1 hosts on different forks or a faulty "+
			"host is behind this: an operator should check the L1 hosts", seen.BurnHeight, c, why))
	}
	switch {
	case seen.Commitment != rec.Commitment:
		keep("a kernel's hash covers its burn commitment, so an L1 host served a wrong kernel")
		return
	case rec.Status != "pending":
		keep(fmt.Sprintf("the recorded burn is %s, and only a pending one is moved", rec.Status))
		return
	}

	held, err := t.blockHoldsKernel(ctx, rec.BurnHeight, rec.L1BurnTxHash)
	switch {
	case ctx.Err() != nil:
		return // shutting down: the next scan sees the conflict again
	case err != nil:
		keep(fmt.Sprintf("the L1 block at height %d, which would show whether it still holds burn kernel %s, could not be read: %v",
			rec.BurnHeight, rec.L1BurnTxHash, err))
		return
	case held:
		keep(fmt.Sprintf("the L1 block at height %d still holds burn kernel %s, so the L1 hosts disagree", rec.BurnHeight, rec.L1BurnTxHash))
		return
	}

	moved, err := t.Store.MovePendingBurnClaim(ctx, rec, seen)
	switch {
	case err != nil:
		keep(fmt.Sprintf("moving it to the burn seen failed: %v", err))
	case !moved:
		keep("the recorded row changed before it could be moved")
	default:
		log.Printf("burnclaim: scan range: the L1 block at height %d no longer holds burn kernel %s, so the burn with "+
			"commitment %s is now recorded as burn kernel %s at height %d, as the L1 host serves it",
			rec.BurnHeight, rec.L1BurnTxHash, rec.Commitment, seen.L1BurnTxHash, seen.BurnHeight)
	}
}

// blockHoldsKernel reports whether the L1 block now at height holds a burn kernel
// whose hash is kernel. A block that could not be read is an error, never "not held".
func (t *Tracker) blockHoldsKernel(ctx context.Context, height uint64, kernel string) (bool, error) {
	burns, err := t.burnsAt(ctx, []uint64{height})
	if err != nil {
		return false, err
	}
	for _, b := range burns[height] {
		if strings.EqualFold(b.L1BurnTxHash, kernel) {
			return true, nil
		}
	}
	return false, nil
}

// burnsAt reads the L1 blocks now at heights, strictly ascending and at most
// ScanBatchSize of them, and returns the burns each holds, by height. A block that
// could not be read, or that is not the one asked for, is an error, never "no burns".
func (t *Tracker) burnsAt(ctx context.Context, heights []uint64) (map[uint64][]db.BurnClaim, error) {
	blocks, err := t.L1.GetBlockByHeight(ctx, heights)
	if err == nil {
		err = checkBlockBatch(heights, blocks)
	}
	if err != nil {
		return nil, err
	}
	out := make(map[uint64][]db.BurnClaim, len(heights))
	for i, blk := range blocks {
		burns, err := burnsInBlock(blk)
		if err != nil {
			return nil, err
		}
		out[heights[i]] = burns
	}
	return out, nil
}

// errBadBlockBatch is the error checkBlockBatch wraps.
var errBadBlockBatch = errors.New("burnclaim: the L1 blocks are not the ones asked for")

// checkBlockBatch returns an error unless blocks are the blocks at heights, in order,
// each with a header and a body. A base node answers GetBlocks with the blocks it
// has, without an error for the rest: a host behind the tip (a failover host that
// lags, or one that switched to a shorter chain) answers with fewer, and a node caps
// a request at GetBlocksMaxHeights heights. Scanning such a batch as whole would
// skip the missing heights for good, burns in them included.
func checkBlockBatch(heights []uint64, blocks []*tari_generated.Block) error {
	if len(blocks) != len(heights) {
		return fmt.Errorf("%w: %d block(s) for %d height(s)", errBadBlockBatch, len(blocks), len(heights))
	}
	for i, blk := range blocks {
		if blk == nil || blk.Header == nil || blk.Body == nil {
			return fmt.Errorf("%w: the block for height %d has no header or body", errBadBlockBatch, heights[i])
		}
		if blk.Header.Height != heights[i] {
			return fmt.Errorf("%w: block %d of the batch is at height %d, want %d", errBadBlockBatch, i, blk.Header.Height, heights[i])
		}
	}
	return nil
}

// burnsInBlock extracts every burn from a single L1 block, scanning KERNELS ONLY
// (not outputs) for a non-empty BurnCommitment - the real, consensus-checked marker
// for a burn (TransactionKernel.is_burned()/get_burn_commitment() in the Rust source;
// TransactionKernel.burn_commitment on the wire, tari_protos/transaction.proto).
//
// This is deliberately NOT cross-referenced against OutputType::BURN outputs in the
// same block, even though every real burn has both: L1's own consensus validation
// (base_layer/core/src/validation/aggregate_body/aggregate_body_chain_validator.rs's
// check_total_burned, read directly during this dispatch) REQUIRES a burn kernel's
// burn_commitment to exactly equal its matching burned output's commitment, in BOTH
// directions ("Burned kernel does not match burned output" / "Burned output has no
// matching burned kernel" are both hard validation errors) - so scanning kernels
// alone already gives us everything a real, validly-mined burn's matching output
// would tell us (specifically: the same commitment), with no missed or
// double-counted cases and half the field-matching logic.
//
// A block without a header or body, a missing kernel, or a burn kernel without a hash
// is an error: none comes from a real node, and reading one as "no burns" could skip
// a burn for good. l1_burn_tx_hash, the kernel hash, is burn_claims' primary key.
func burnsInBlock(blk *tari_generated.Block) ([]db.BurnClaim, error) {
	if blk == nil || blk.Header == nil || blk.Body == nil {
		return nil, errors.New("burnclaim: an L1 block without a header or body")
	}
	height := blk.Header.Height

	var out []db.BurnClaim
	for i, k := range blk.Body.Kernels {
		if k == nil {
			return nil, fmt.Errorf("burnclaim: L1 block %d: kernel %d is missing", height, i)
		}
		if len(k.BurnCommitment) == 0 {
			continue
		}
		if len(k.Hash) == 0 {
			return nil, fmt.Errorf("burnclaim: L1 block %d: burn kernel %d has no hash", height, i)
		}
		out = append(out, db.BurnClaim{
			L1BurnTxHash: kernelHashHex(k.Hash),
			Commitment:   commitmentHex(k.BurnCommitment),
			BurnHeight:   height,
			Status:       "pending",
		})
	}
	return out, nil
}
