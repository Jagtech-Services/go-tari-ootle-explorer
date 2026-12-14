// Package burnclaim tracks the L1-Minotari-burn -> L2-Ootle-claim lifecycle (see
// AGENTS.md's build order step 5 and DISPATCH_BRIEF.md) for v1's `burn_claims` table:
//
//   - L1 side (this package's GRPCClient + Tracker.Scan/scanBurnsInBlock): walks L1
//     base-node blocks via go-tari-grpc-lib looking for burn kernels
//     (TransactionKernel.burn_commitment set - the real, consensus-checked marker for
//     a burn, per claim-burn.mdx and aggregate_body_chain_validator.rs's
//     check_total_burned/validate_burn_commitment_not_in_db, both read directly
//     during this dispatch), recording each as a new 'pending' burn_claims row.
//     Follow scans the heights past its cursor, and with them the ReorgWindow
//     heights below it again, so a burn in a block that a reorg that shallow
//     replaced is recorded; a burn seen again is a no-op, and one that conflicts
//     with a recorded burn is handled as resolveConflict says. A deeper reorg needs
//     a Scan over its range.
//     GRPCClient uses an L1 host only once its GetVersion answer names the network
//     burnclaim runs on, and fails every call with ErrWrongNetwork once a host names
//     another; Follow stops on it.
//   - L2 side (Tracker.CheckClaims): for every pending burn, and every stuck one from
//     time to time, asks the indexer through go-tari-grpc-lib's ootle/indexer client
//     (GET /substates/tombstone_<commitment>) whether the burn's claim tombstone
//     exists. Only a claim creates that substate. A burn is marked claimed only on
//     positive evidence: the indexer serves the tombstone and verified it against the
//     committee (or Tracker.AcceptUnverifiedClaims is set). An error, a timeout or an
//     answer the library cannot read leaves the burn as it was; only a 404 the
//     indexer's substate handler answered (indexer.IsNotFound) counts as "not claimed
//     yet". See CheckClaims for every case.
//   - Stuck-detection (Tracker.DetectStuck): flags a pending burn 'stuck' once it is
//     older than its network's REAL base_layer_confirmations lag (see
//     consensus_constants.go) plus a configurable extra margin, AND the claim check
//     has just found it unclaimed - not the instant it has no claim, since
//     claim-burn.mdx is explicit that a burn genuinely cannot be claimed until
//     validators have scanned its block, lagged by that same real constant, and not
//     when the check could not tell - AND the L1 block at its height, read again,
//     still holds its kernel, so a burn a reorg has dropped is not flagged. 'stuck'
//     is an alert, not a final state: stuck
//     burns are rechecked and marked claimed once their claim appears, on the same
//     terms as a pending burn (see Tracker.AcceptUnverifiedClaims).
//
// # What is and isn't extractable from a plain L1 block scan
//
// claim_public_key (the doc's "stealth claim public key S"/"burn_public_key") is
// NOT populated by this package's L1 scanner - see
// migrations/0003_burn_claims_correction.up.sql's comment for the real source
// citation (it's a wallet-daemon-derived value via GetBurnClaimProofRequest, not a
// field on the plain TransactionOutput/TransactionKernel a base-node block scan
// sees). This is a genuine, documented v1 scope gap, not an oversight - flagged
// explicitly here and in the dispatch report rather than silently left unmentioned.
//
// claim_tx_id is never populated either: the tombstone substate this package's L2
// checker queries carries only a `value: u64` field (crates/engine_types/src/
// confidential/unclaimed.rs) - no reference back to the claiming transaction's id at
// all. claimed_at is therefore this repo's own OBSERVATION time (when CheckClaims
// first saw the tombstone), not a real upstream claim timestamp - the same
// "flag the gap, don't fake it" rule as db.EpochCheckpoint's FirstSeenAt, which is
// when the explorer first recorded a checkpoint, not when the epoch ended.
//
// # Verification status
//
// L1: LIVE-verified against a real, reachable public endpoint
// (grpc.esmeralda.tari.com:443, over TLS - plain insecure credentials do NOT work
// against this host, it is TLS-terminated) - GetTipInfo and GetBlockByHeight were
// both run against real esmeralda chain data during this dispatch. Zero real burns
// were found in the height ranges scanned (see the dispatch report for exactly which
// ranges) - this package's burn-detection logic itself is therefore verified by
// mock-based tests (l1client_test.go's bufconn fake server), not by observing a real
// burn end to end.
//
// L2: claimcheck_wire_test.go runs CheckClaims through go-tari-grpc-lib's real
// indexer client against an httptest server that answers as a v0.57.0 indexer does,
// with the library's own fixtures (testdata/v057), and checks the request carries no
// query. The claim check reads only whether the tombstone is up and verified; it does
// not decode the tombstone's value. burnclaim_live_test.go runs a Scan against a live
// L1 node, a live indexer and Postgres when pointed at them; no real claim tombstone
// has been observed end to end.
package burnclaim

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle/indexer"
	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"

	"github.com/Jagtech-Services/go-tari-ootle-explorer/internal/db"
	"github.com/Jagtech-Services/go-tari-ootle-explorer/internal/netcheck"
)

// ScanBatchSize is the number of block heights requested per GetBlockByHeight call -
// matches go-tari-explorer/internal/nodeclient's own GetBlockByHeight batching
// rationale (bound the response size/round-trip count without needing a huge
// MaxCallRecvMsgSize for a single giant request). It must not exceed
// GetBlocksMaxHeights, the most a base node serves in one call.
const ScanBatchSize = 100

// IndexerTimeout bounds one indexer lookup. cmd/burnclaim gives it to the indexer
// client (indexer.WithDefaultTimeout); it is the old client's 15 seconds.
const IndexerTimeout = 15 * time.Second

// DefaultReorgWindow is Tracker.ReorgWindow's default: how many L1 heights below the
// highest it has scanned each Follow tick scans again. Reorgs a few blocks deep are
// common on Tari L1, and Follow scans right up to the tip, so a block it has read can
// be replaced by one holding another burn; 20 heights is far deeper than those reorgs
// and costs one GetBlocks batch of 20 blocks per tick. A deeper reorg is not seen:
// scan its range with Scan (-mode=scan).
const DefaultReorgWindow = 20

// StuckRecheckEvery is how often Follow's claim check includes the burns already
// marked stuck: on its first pass and on every StuckRecheckEvery-th pass after one
// that included them and completed. A stuck burn can still be claimed; checking it
// every tick would only cost lookups. Scan always includes them.
const StuckRecheckEvery = 10

// L1Client is the subset of *GRPCClient's methods Tracker needs. *GRPCClient
// satisfies this interface as-is; tests supply a fake. An error wrapping
// ErrWrongNetwork stops Follow.
type L1Client interface {
	GetTipInfo(ctx context.Context) (*tari_generated.TipInfoResponse, error)
	GetBlockByHeight(ctx context.Context, heights []uint64) ([]*tari_generated.Block, error)
}

// IndexerClient is the part of go-tari-grpc-lib's indexer client that Tracker calls.
// Tests supply a fake.
type IndexerClient interface {
	GetSubstate(ctx context.Context, id indexer.SubstateID, req indexer.GetSubstateRequest) (*indexer.GetSubstateResponse, error)
}

var _ IndexerClient = (*indexer.Client)(nil)

// NetworkGate is asked before every Follow tick checks claims. *netcheck.Check
// satisfies it: Recheck checks again, from time to time, that the indexer still
// serves the configured Ootle network.
type NetworkGate interface {
	Recheck(ctx context.Context) error
}

var _ NetworkGate = (*netcheck.Check)(nil)

// Store is the subset of *db.DB's methods Tracker needs to persist what it
// scans/checks. *db.DB satisfies this interface as-is; tests supply a fake.
type Store interface {
	InsertPendingBurnClaim(ctx context.Context, b db.BurnClaim) error
	MovePendingBurnClaim(ctx context.Context, from, to db.BurnClaim) (bool, error)
	ListBurnClaimsByStatus(ctx context.Context, status string) ([]db.BurnClaim, error)
	MarkBurnClaimed(ctx context.Context, commitment string, claimedAt time.Time) error
	MarkBurnStuck(ctx context.Context, l1BurnTxHash string) error
}

// Tracker bundles the dependencies and thresholds needed to scan L1 for burns, check
// L2 for claims, and detect stuck burns. Construct with New. A Tracker is not safe
// for concurrent use.
type Tracker struct {
	L1      L1Client
	Indexer IndexerClient
	Store   Store

	// ConfirmationLag is the network's REAL base_layer_confirmations consensus
	// constant (see consensus_constants.go's KnownBaseLayerConfirmations) - the
	// minimum number of L1 blocks a burn must age before it's even claimable.
	ConfirmationLag uint64
	// ExtraStuckBlocks is the configurable margin ON TOP of ConfirmationLag a
	// pending burn is allowed before DetectStuck flags it - see StuckThreshold.
	ExtraStuckBlocks uint64

	// ReorgWindow is how many L1 heights below the highest it has scanned each Follow
	// tick scans again, never below where that Follow began; 0 scans only new
	// heights. New sets it to DefaultReorgWindow.
	ReorgWindow uint64

	// AcceptUnverifiedClaims marks a burn claimed when the indexer serves its claim
	// tombstone without having verified it against the committee, as an indexer that
	// does not verify substate proofs always does. Unset, such a burn stays as it is
	// (CheckClaims counts it Unverified), because an unverified answer may come from a
	// single, possibly faulty validator: a pending burn stays pending and is not marked
	// stuck, and a stuck burn stays stuck (CheckClaims logs it). A burn whose tombstone
	// the indexer reports absent is marked stuck all the same once it is overdue: the
	// indexer settles that answer on the committee's agreement, verifying or not (see
	// CheckClaims).
	AcceptUnverifiedClaims bool

	// Gate, when set, is asked before every Follow tick checks claims. A tick it
	// fails writes nothing the indexer said; when netcheck.Retryable says the
	// failure is permanent (another network, an answer the library cannot read),
	// Follow stops. cmd/burnclaim sets it to the indexer's *netcheck.Check.
	Gate NetworkGate

	// lastScannedHeight is Follow's in-memory cursor: the highest L1 height its scan
	// has covered, or startHeight-1 before its first scan, when haveCursor is set.
	// Without a cursor, Follow's first scan starts near the tip. The cursor only
	// moves forward, and only past heights a scan has covered. Deliberately not
	// persisted across process restarts, same "acceptable v1 tradeoff, every write
	// is an idempotent upsert" rationale as internal/explorer's own
	// catalogueCursor - a restarted Follow resumes from -start-height, or near the
	// current tip (see Follow's doc comment).
	lastScannedHeight uint64
	haveCursor        bool
	// scanFloor is the first height this Follow scanned or starts at: the reorg
	// window never reaches below it. 0 is read as 1.
	scanFloor uint64

	// stuckCheckIn counts the Follow claim passes left before one includes the
	// stuck burns; 0 means the next one does.
	stuckCheckIn int
	// resumeAt is where in its list the next claim pass starts: after a pass
	// stopped early, the burn it stopped at.
	resumeAt int
	// claimsNotBefore is the earliest time the next claim pass may start, set by
	// an indexer rate limit.
	claimsNotBefore time.Time
	// now is the clock; nil means time.Now. Tests replace it.
	now func() time.Time
	// logged holds the lines logOnce has logged.
	logged map[string]bool
}

// maxLogged is how many lines logOnce remembers; past that it forgets them all.
const maxLogged = 1000

// logOnce logs line unless it has logged the same line before, so a warning that
// holds while the scan reads the same heights again is not logged on every tick.
func (t *Tracker) logOnce(line string) {
	if t.logged[line] {
		return
	}
	if t.logged == nil || len(t.logged) >= maxLogged {
		t.logged = map[string]bool{}
	}
	t.logged[line] = true
	log.Print(line)
}

// New constructs a Tracker.
func New(l1 L1Client, indexer IndexerClient, store Store, confirmationLag, extraStuckBlocks uint64) *Tracker {
	return &Tracker{
		L1:               l1,
		Indexer:          indexer,
		Store:            store,
		ConfirmationLag:  confirmationLag,
		ExtraStuckBlocks: extraStuckBlocks,
		ReorgWindow:      DefaultReorgWindow,
	}
}

// clock returns the current time.
func (t *Tracker) clock() time.Time {
	if t.now != nil {
		return t.now()
	}
	return time.Now()
}

// Scan performs one one-shot pass: walks L1 blocks [fromHeight, toHeight] (inclusive)
// for burns, inserting each as a new 'pending' row (idempotent - see
// db.InsertPendingBurnClaim's doc comment), then runs one CheckClaims pass over every
// pending and stuck burn (including rows from earlier runs, not just this call's own
// range) and DetectStuck over the burns it found unclaimed. Returns the number of
// burns found in this call's range.
//
// Gate is not asked: a one-shot run checks the indexer's network once before it
// starts. The error is non-nil when the L1 scan failed, or when the claim pass
// stopped early or stuck detection failed; burns already recorded stay recorded.
// Lookups that failed one by one are counted in the logged pass, not returned.
func (t *Tracker) Scan(ctx context.Context, fromHeight, toHeight uint64) (int, error) {
	found, err := t.scanRange(ctx, fromHeight, toHeight)
	if err != nil {
		return found, err
	}

	pass, claimErr := t.CheckClaims(ctx, true)
	if pass.Rows > 0 {
		log.Printf("burnclaim: scan: %s", pass)
	}
	if err := ctx.Err(); err != nil {
		return found, errors.Join(claimErr, fmt.Errorf("burnclaim: scan: %w", err))
	}
	return found, errors.Join(claimErr, t.detectStuckNow(ctx, "burnclaim: scan", pass.NotClaimed))
}

// detectStuckNow runs DetectStuck against the current L1 tip, when there is a burn the
// claim check found unclaimed, and logs how many it marked.
func (t *Tracker) detectStuckNow(ctx context.Context, prefix string, notClaimed map[string]bool) error {
	if len(notClaimed) == 0 {
		return nil
	}
	tip, err := t.L1.GetTipInfo(ctx)
	if err == nil {
		var height uint64
		if height, err = tipHeightOf(tip); err == nil {
			return t.detectStuckAt(ctx, prefix, height, notClaimed)
		}
	}
	return fmt.Errorf("%s: get tip info for stuck detection: %w", prefix, err)
}

// tipHeightOf returns the best block height tip reports. An answer without chain
// metadata is an error, never height 0.
func tipHeightOf(tip *tari_generated.TipInfoResponse) (uint64, error) {
	if tip.GetMetadata() == nil {
		return 0, errNoChainMetadata
	}
	return tip.GetMetadata().GetBestBlockHeight(), nil
}

// detectStuckAt runs DetectStuck at tipHeight and logs how many burns it marked.
func (t *Tracker) detectStuckAt(ctx context.Context, prefix string, tipHeight uint64, notClaimed map[string]bool) error {
	marked, err := t.DetectStuck(ctx, tipHeight, notClaimed)
	if marked > 0 {
		log.Printf("%s: marked %d burn(s) stuck (tip height %d)", prefix, marked, tipHeight)
	}
	return err
}

// Follow repeatedly scans new L1 blocks + checks pending claims + detects stuck
// burns, every pollInterval, until ctx is cancelled or Gate fails for good.
//
// startHeight, when not 0, is the first L1 height Follow scans. When it is 0, Follow's
// first scan covers the ScanBatchSize heights up to the tip (from height 1 at most)
// rather than starting from genesis or an arbitrary default - i.e. it starts
// "following" from roughly now, not backfilling all of history; a tip of 0 is not
// taken as a start. A real historical backfill needs an explicit Scan(ctx,
// fromHeight, toHeight) call with a deliberately chosen range instead (see
// cmd/burnclaim's -mode=scan) - Follow is the ongoing-health-tracking mode, not a
// substitute for one. After its first scan, every tick scans the heights past the
// highest it has scanned, up to the tip, and the ReorgWindow heights below that
// again (never below its first height), so a block a reorg has replaced is read;
// a host whose tip is below the highest height scanned scans nothing and does not
// move it back.
//
// A tick's failure is logged and the next tick tries again, except a Gate failure
// that netcheck.Retryable calls permanent: Follow then returns it, because the
// indexer is no longer one this process may take claims from.
func (t *Tracker) Follow(ctx context.Context, pollInterval time.Duration, startHeight uint64) error {
	t.lastScannedHeight, t.haveCursor, t.scanFloor = 0, false, 0
	if startHeight > 0 {
		t.setCursor(startHeight - 1)
		t.scanFloor = startHeight
	}

	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		err := t.followTick(ctx)
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		var stop *stopError
		if errors.As(err, &stop) {
			return stop.err
		}
		if errors.Is(err, ErrWrongNetwork) {
			return err // a configuration error: retrying cannot fix it
		}
		if err != nil {
			log.Printf("%v (next tick in %s)", err, pollInterval)
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(pollInterval):
		}
	}
}

// stopError is a followTick error that ends Follow.
type stopError struct{ err error }

func (e *stopError) Error() string { return e.err.Error() }
func (e *stopError) Unwrap() error { return e.err }

// setCursor records that Follow's scan has covered every height up to h.
func (t *Tracker) setCursor(h uint64) {
	t.lastScannedHeight, t.haveCursor = h, true
}

// followRange returns the heights a follow scan at tipHeight covers: from from, and
// new from newFrom (the first height past the cursor). Without a cursor, both are the
// first of the last ScanBatchSize heights up to the tip. With one, from is ReorgWindow
// heights below newFrom, but not below scanFloor.
func (t *Tracker) followRange(tipHeight uint64) (from, newFrom uint64) {
	if !t.haveCursor {
		from = 1
		if tipHeight > ScanBatchSize {
			from = tipHeight - ScanBatchSize + 1
		}
		return from, from
	}
	newFrom = t.lastScannedHeight + 1
	floor := max(t.scanFloor, 1)
	from = min(floor, newFrom)
	if newFrom > floor && newFrom-floor > t.ReorgWindow {
		from = newFrom - t.ReorgWindow
	}
	return from, newFrom
}

// followTick runs a single Follow iteration: determine the current tip, scan
// everything new since lastScannedHeight (or the last ScanBatchSize blocks if there
// is no cursor yet) and the reorg window below it, then, once Gate passes, check
// claims and detect stuck burns against that same tip.
func (t *Tracker) followTick(ctx context.Context) error {
	tip, err := t.L1.GetTipInfo(ctx)
	if err != nil {
		return fmt.Errorf("burnclaim: follow: get tip info: %w", err)
	}
	tipHeight, err := tipHeightOf(tip)
	if err != nil {
		return fmt.Errorf("burnclaim: follow: get tip info: %w", err)
	}

	// A tip below the cursor (a host behind the others, or one at genesis) scans
	// nothing, and the cursor stays.
	if !t.haveCursor || tipHeight >= t.lastScannedHeight {
		from, newFrom := t.followRange(tipHeight)
		if from < newFrom {
			// The reorg window: heights scanned before, whose blocks a reorg may
			// have replaced. A burn seen again there is a no-op.
			to := min(newFrom-1, tipHeight)
			if _, err := t.scanRange(ctx, from, to); err != nil {
				return fmt.Errorf("burnclaim: follow: scan range [%d,%d] again: %w", from, to, err)
			}
		}
		if newFrom <= tipHeight {
			found, err := t.scanRange(ctx, newFrom, tipHeight)
			if err != nil {
				return fmt.Errorf("burnclaim: follow: scan range [%d,%d]: %w", newFrom, tipHeight, err)
			}
			if found > 0 {
				log.Printf("burnclaim: follow: found %d new burn(s) in L1 height range [%d,%d]", found, newFrom, tipHeight)
			}
			if !t.haveCursor {
				t.scanFloor = newFrom
			}
			t.setCursor(tipHeight)
		}
	}

	if t.Gate != nil {
		if err := t.Gate.Recheck(ctx); err != nil {
			if !netcheck.Retryable(err) {
				return &stopError{err: fmt.Errorf("burnclaim: follow: %w", err)}
			}
			return fmt.Errorf("burnclaim: follow: claims not checked this tick: %w", err)
		}
	}

	includeStuck := t.stuckCheckIn == 0
	pass, err := t.CheckClaims(ctx, includeStuck)
	switch {
	case !includeStuck:
		t.stuckCheckIn--
	case err == nil:
		t.stuckCheckIn = StuckRecheckEvery - 1
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if pass.Rows > 0 {
		log.Printf("burnclaim: follow: %s", pass)
	}
	if err != nil {
		log.Print(err) // "burnclaim: check claims: ..."
	}

	return t.detectStuckAt(ctx, "burnclaim: follow", tipHeight, pass.NotClaimed)
}

// commitmentHex/kernelHashHex are tiny naming-only wrappers around hex.EncodeToString
// so call sites read as what they mean, not just "some hex string".
func commitmentHex(b []byte) string { return hex.EncodeToString(b) }
func kernelHashHex(b []byte) string { return hex.EncodeToString(b) }
