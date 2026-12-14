package burnclaim

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle/indexer"

	"github.com/Jagtech-Services/go-tari-ootle-explorer/internal/netcheck"
)

// MaxFailuresInARow is how many claim lookups in a row may fail before CheckClaims
// stops its pass. An indexer that times out or answers 503 for one burn does the same
// for the next, and each timeout costs up to IndexerTimeout, so a long list would hold
// up the L1 scan for minutes. The next pass starts after the last burn that failed.
const MaxFailuresInARow = 3

// errRateLimited marks CheckClaims errors caused by the indexer's rate limit.
var errRateLimited = errors.New("indexer rate limit")

// ClaimPass is what one CheckClaims pass found. Checked is the sum of Claimed,
// len(NotClaimed), Unverified and Failed.
type ClaimPass struct {
	// Rows is how many burns the pass listed: the pending ones, and the stuck ones
	// when it rechecked those.
	Rows int
	// Checked is how many of them it took up before it ended; fewer than Rows when
	// it stopped early.
	Checked int
	// Claimed is how many it marked claimed.
	Claimed int
	// Unverified is how many have a claim tombstone the indexer served without
	// having verified it, left as they were because the Tracker does not accept
	// unverified claims.
	Unverified int
	// Failed is how many it could not settle: the lookup failed, the stored
	// commitment is not 32 bytes of hex, the indexer answered a state no claim
	// tombstone has, or the claim could not be written.
	Failed int
	// NotClaimed holds the L1 burn transaction hash of each burn whose claim
	// tombstone the indexer said does not exist: a 404 its substate handler
	// answered (indexer.IsNotFound). DetectStuck marks only these stuck.
	NotClaimed map[string]bool
}

// String reads "checked C of R burn(s): ...", with every count.
func (p ClaimPass) String() string {
	s := fmt.Sprintf("checked %d of %d burn(s): %d newly claimed, %d not claimed yet, %d unverified, %d failed",
		p.Checked, p.Rows, p.Claimed, len(p.NotClaimed), p.Unverified, p.Failed)
	if p.Unverified > 0 {
		s += "; the indexer served the claim tombstone of the unverified ones without verifying it " +
			"(it may not verify substate proofs), so they stay as they are unless burnclaim runs with -accept-unverified-claims"
	}
	return s
}

// CheckClaims looks up the claim tombstone of every pending burn, and of every stuck
// one when includeStuck is set (a burn marked stuck can still be claimed), and marks
// claimed each burn whose tombstone the indexer serves.
//
// The tombstone is the substate "tombstone_" + the burn's commitment
// (indexer.TombstoneSubstateID). Only a claim creates one, and nothing downs it:
// claim_burn creates it with new_substate (crates/engine/src/runtime/impl.rs at
// tari-ootle v0.57.0), after checking the claim proof and the claim key's signature.
// The lookup asks for the latest version and sends no query: local_search_only would
// answer from the indexer's cache, where a miss says nothing about the claim, and
// include_proof is refused by an indexer that does not verify proofs. Each answer
// counts as follows:
//
//   - Up and verified: the burn is claimed. Up but not verified (the indexer does not
//     verify proofs, or no committee member could supply one yet): claimed only with
//     AcceptUnverifiedClaims; otherwise the burn stays as it is and counts Unverified.
//     A stuck burn stays stuck then, and is logged, since its claim may well exist.
//   - A 404 the indexer's substate handler answered (indexer.IsNotFound): no claim
//     yet. The burn goes into NotClaimed. A v0.57 indexer settles that answer only
//     when more than f members of the committee agree, whether or not it verifies
//     proofs (CommitteeReadTally, crates/indexer_lib/src/committee_read.rs), and may
//     serve it from its cache for up to a minute after.
//   - A 404 without the indexer's error body (indexer.IsRouteNotFound): the server has
//     no substate route. The indexer URL is wrong, or something in front of the
//     indexer does not pass the route on. The pass stops with an error, because the
//     answer says nothing about any burn.
//   - 429 (indexer.IsRateLimited): the pass stops, and no pass starts before the
//     Retry-After the indexer asked for (at most netcheck.MaxRateLimitWait).
//   - Down: counted Failed and logged. A v0.57 indexer answers Down only to
//     include_proof lookups and nothing downs a claim tombstone, so this guard only
//     keeps a broken or foreign server from making a burn look claimed.
//   - Any other failure (a transport error, the per-call timeout, 503 while the
//     indexer syncs, an answer the library cannot read): counted Failed and logged;
//     the burn stays as it is. MaxFailuresInARow failures in a row stop the pass.
//
// A pass that stops early is resumed by the next one from where it stopped, so a rate
// limit or a failing indexer cannot keep the end of the list unchecked. The error is
// nil unless the pass could not list the burns or stopped early; the ClaimPass holds
// what it found either way, NotClaimed included.
func (t *Tracker) CheckClaims(ctx context.Context, includeStuck bool) (ClaimPass, error) {
	pass := ClaimPass{NotClaimed: make(map[string]bool)}
	if until := t.claimsNotBefore; t.clock().Before(until) {
		return pass, fmt.Errorf("burnclaim: check claims: skipped: %w until %s", errRateLimited, until.UTC().Format(time.RFC3339))
	}

	rows, err := t.listForClaimCheck(ctx, includeStuck)
	if err != nil {
		return pass, err
	}
	pass.Rows = len(rows)
	if len(rows) == 0 {
		t.resumeAt = 0
		return pass, nil
	}

	start := t.resumeAt % len(rows)
	t.resumeAt = 0
	failuresInARow := 0
	for i := range rows {
		at := (start + i) % len(rows)
		b := rows[at]
		pass.Checked++

		commitment, err := indexer.ParseHash32(b.Commitment)
		if err != nil {
			pass.Failed++
			log.Printf("burnclaim: check claims: burn %s left as %s: its commitment is not 32 bytes of hex, so it has no claim tombstone to look up",
				b.L1BurnTxHash, b.Status)
			continue
		}

		resp, err := t.Indexer.GetSubstate(ctx, indexer.TombstoneSubstateID(commitment), indexer.GetSubstateRequest{})
		if err != nil {
			if indexer.IsNotFound(err) {
				failuresInARow = 0
				pass.NotClaimed[b.L1BurnTxHash] = true
				continue
			}
			pass.Failed++
			if ctx.Err() != nil {
				t.resumeAt = at
				return pass, fmt.Errorf("burnclaim: check claims: %w", ctx.Err())
			}
			if indexer.IsRouteNotFound(err) {
				t.resumeAt = at
				return pass, fmt.Errorf("burnclaim: check claims: the indexer has no substate route, so no burn was looked up "+
					"(check the indexer URL, and that anything in front of the indexer passes /substates/ on): %w", err)
			}
			if after, limited := indexer.IsRateLimited(err); limited {
				wait := min(after, netcheck.MaxRateLimitWait)
				t.claimsNotBefore = t.clock().Add(wait)
				t.resumeAt = at
				return pass, fmt.Errorf("burnclaim: check claims: %w after %d of %d burn(s), next pass in %s or later: %w",
					errRateLimited, pass.Checked-1, pass.Rows, wait, err)
			}
			failuresInARow++
			log.Printf("burnclaim: check claims: burn %s left as %s: %v", b.L1BurnTxHash, b.Status, err)
			if failuresInARow >= MaxFailuresInARow {
				t.resumeAt = at + 1
				return pass, fmt.Errorf("burnclaim: check claims: stopped after %d failed lookups in a row (%d of %d burn(s) taken up): %w",
					failuresInARow, pass.Checked, pass.Rows, err)
			}
			continue
		}
		failuresInARow = 0

		if resp.State.Up == nil {
			pass.Failed++
			log.Printf("burnclaim: check claims: burn %s left as %s: the indexer answered that its claim tombstone is down "+
				"(version %d), which a v0.57 indexer never answers to this lookup, so it is read as neither claimed nor unclaimed",
				b.L1BurnTxHash, b.Status, resp.Version)
			continue
		}
		if !resp.Verified {
			if !t.AcceptUnverifiedClaims {
				pass.Unverified++
				if b.Status == "stuck" {
					log.Printf("burnclaim: check claims: stuck burn %s: the indexer serves its claim tombstone unverified, "+
						"so the burn stays stuck though it may be claimed; check the claim by hand, or run burnclaim "+
						"with -accept-unverified-claims", b.L1BurnTxHash)
				}
				continue
			}
			log.Printf("burnclaim: check claims: burn %s: recording a claim the indexer served unverified (-accept-unverified-claims)", b.L1BurnTxHash)
		}
		if err := t.Store.MarkBurnClaimed(ctx, b.Commitment, t.clock()); err != nil {
			pass.Failed++
			log.Printf("burnclaim: check claims: burn %s: mark claimed: %v", b.L1BurnTxHash, err)
			continue
		}
		pass.Claimed++
	}
	return pass, nil
}

// listForClaimCheck lists the pending burns, then the stuck ones when includeStuck is
// set, each with Status set to the list it came from. Pending burns come first, so a
// resume position (Tracker.resumeAt) points at the same pending burn whether or not
// the next pass includes the stuck ones.
func (t *Tracker) listForClaimCheck(ctx context.Context, includeStuck bool) ([]burnRow, error) {
	statuses := []string{"pending"}
	if includeStuck {
		statuses = append(statuses, "stuck")
	}
	var rows []burnRow
	for _, status := range statuses {
		listed, err := t.Store.ListBurnClaimsByStatus(ctx, status)
		if err != nil {
			return nil, fmt.Errorf("burnclaim: check claims: list %s burns: %w", status, err)
		}
		for _, b := range listed {
			rows = append(rows, burnRow{L1BurnTxHash: b.L1BurnTxHash, Commitment: b.Commitment, Status: status})
		}
	}
	return rows, nil
}

// burnRow is the part of a burn_claims row the claim check reads.
type burnRow struct {
	L1BurnTxHash string
	Commitment   string
	// Status is the list the row came from: "pending" or "stuck".
	Status string
}
