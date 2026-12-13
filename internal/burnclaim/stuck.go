package burnclaim

import (
	"context"
	"fmt"
	"log"
)

// DetectStuck marks stuck each pending burn older than
// StuckThreshold(ConfirmationLag, ExtraStuckBlocks) at tipHeight that the claim check
// found unclaimed: its L1 transaction hash is in notClaimed (ClaimPass.NotClaimed),
// because the indexer's substate handler answered that its claim tombstone does not
// exist. A burn whose lookup failed, was not reached, or found a tombstone the indexer
// did not verify is never marked: nothing showed that it is unclaimed. Returns how
// many burns it marked.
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
	marked := 0
	for _, b := range pending {
		if !notClaimed[b.L1BurnTxHash] || !IsStuck(b.BurnHeight, tipHeight, threshold) {
			continue
		}
		if err := t.Store.MarkBurnStuck(ctx, b.L1BurnTxHash); err != nil {
			log.Printf("burnclaim: detect stuck: mark stuck %s: %v", b.L1BurnTxHash, err)
			continue
		}
		marked++
	}
	return marked, nil
}
