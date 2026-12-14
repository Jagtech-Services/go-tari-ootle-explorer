package burnclaim

import (
	"context"
	"errors"
	"fmt"
	"log"
	"maps"
	"slices"
	"strings"

	"github.com/Jagtech-Services/go-tari-ootle-explorer/internal/db"
)

// DetectStuck marks stuck each pending burn older than
// StuckThreshold(ConfirmationLag, ExtraStuckBlocks) at tipHeight that the claim check
// found unclaimed: its L1 transaction hash is in notClaimed (ClaimPass.NotClaimed),
// because the indexer's substate handler answered that its claim tombstone does not
// exist. A burn whose lookup failed, was not reached, or found a tombstone the indexer
// did not verify is never marked: nothing showed that it is unclaimed. Returns how
// many burns it marked.
//
// Before it marks a burn, it reads the L1 block at the burn's height again: a burn is
// marked only while that block still holds its kernel with its commitment. A burn
// the block no longer holds (a reorg has dropped it, or the host that served it
// answered wrongly) stays pending, and is logged once; should the scan read it at
// another height, resolveConflict moves it there. A block that could not be read
// shows nothing either way: its burns stay as they are, and the error is returned
// with the count of the burns that were marked.
//
// It lists the pending burns again instead of reusing the claim check's list, so a
// burn the check has just marked claimed is no candidate; db.MarkBurnStuck moves a
// row only while it is still pending. A stuck burn is not final: CheckClaims rechecks
// the stuck burns and marks one claimed once its tombstone appears.
func (t *Tracker) DetectStuck(ctx context.Context, tipHeight uint64, notClaimed map[string]bool) (int, error) {
	if len(notClaimed) == 0 {
		return 0, nil
	}
	pending, err := t.Store.ListBurnClaimsByStatus(ctx, "pending")
	if err != nil {
		return 0, fmt.Errorf("burnclaim: detect stuck: list pending: %w", err)
	}

	threshold := StuckThreshold(t.ConfirmationLag, t.ExtraStuckBlocks)
	var due []db.BurnClaim
	var heights []uint64
	for _, b := range pending {
		if notClaimed[b.L1BurnTxHash] && IsStuck(b.BurnHeight, tipHeight, threshold) {
			due = append(due, b)
			heights = append(heights, b.BurnHeight)
		}
	}
	if len(due) == 0 {
		return 0, nil
	}
	slices.Sort(heights)
	onChain, readErr := t.readBurns(ctx, slices.Compact(heights))

	marked := 0
	for _, b := range due {
		burns, read := onChain[b.BurnHeight]
		if !read {
			continue // readErr says why
		}
		if line := notOnChain(b, burns); line != "" {
			t.logOnce(line)
			continue
		}
		if err := t.Store.MarkBurnStuck(ctx, b.L1BurnTxHash); err != nil {
			log.Printf("burnclaim: detect stuck: mark stuck %s: %v", b.L1BurnTxHash, err)
			continue
		}
		marked++
	}
	if readErr != nil {
		return marked, fmt.Errorf("burnclaim: detect stuck: an overdue burn is marked stuck only while its L1 block "+
			"still holds it, and a block could not be read, so its burns stay as they are: %w", readErr)
	}
	return marked, nil
}

// notOnChain returns "" when burns, those the L1 block at b's height holds, include b's
// kernel with b's commitment, and otherwise the line to log for b.
func notOnChain(b db.BurnClaim, burns []db.BurnClaim) string {
	for _, seen := range burns {
		if !strings.EqualFold(seen.L1BurnTxHash, b.L1BurnTxHash) {
			continue
		}
		if strings.EqualFold(seen.Commitment, b.Commitment) {
			return ""
		}
		return fmt.Sprintf("burnclaim: warning: detect stuck: the L1 block at height %d holds burn kernel %s with "+
			"commitment %s, not the recorded %s, so the burn is not marked stuck. A kernel's hash covers its burn "+
			"commitment, so an L1 host answered wrongly: an operator should check the L1 hosts",
			b.BurnHeight, b.L1BurnTxHash, seen.Commitment, b.Commitment)
	}
	return fmt.Sprintf("burnclaim: detect stuck: burn %s (commitment %s) is overdue and its claim tombstone absent, "+
		"but the L1 block at height %d no longer holds it, so it is not marked stuck and stays pending: a reorg has "+
		"dropped it, or the L1 host that served it answered wrongly", b.L1BurnTxHash, b.Commitment, b.BurnHeight)
}

// readBurns reads the L1 blocks at heights, ascending and without repeats, in
// ScanBatchSize batches, and returns the burns each block it read holds, by height. A
// batch it could not read is left out, and its error is returned with the others.
func (t *Tracker) readBurns(ctx context.Context, heights []uint64) (map[uint64][]db.BurnClaim, error) {
	out := make(map[uint64][]db.BurnClaim, len(heights))
	var errs []error
	for batch := range slices.Chunk(heights, ScanBatchSize) {
		burns, err := t.burnsAt(ctx, batch)
		if err != nil {
			errs = append(errs, fmt.Errorf("get blocks at %d height(s) from %d: %w", len(batch), batch[0], err))
			if ctx.Err() != nil {
				break
			}
			continue
		}
		maps.Copy(out, burns)
	}
	return out, errors.Join(errs...)
}
