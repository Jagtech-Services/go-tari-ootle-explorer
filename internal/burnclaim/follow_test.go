package burnclaim

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle/indexer"
	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"

	"github.com/Jagtech-Services/go-tari-ootle-explorer/internal/db"
)

// fakeGate is a NetworkGate whose Recheck returns err and counts its calls.
type fakeGate struct {
	err   error
	calls int
}

func (g *fakeGate) Recheck(context.Context) error {
	g.calls++
	return g.err
}

// overdueTracker returns a Tracker following an L1 tip at height 100000 with one
// pending burn mined at height 1000 (kernel kOverdue, which block 1000 still holds),
// far past its stuck threshold (1100), whose claim tombstone lookup gets a.
func overdueTracker(a *answer) (*Tracker, *fakeStore, *fakeIndexer) {
	store := newFakeStore()
	store.pending = []db.BurnClaim{pendingBurn(kOverdue, commitment("aa"), 1000)}
	idx := &fakeIndexer{answers: map[indexer.SubstateID]answer{}}
	if a != nil {
		idx.answers[tombstoneOf(commitment("aa"))] = *a
	}
	tr := New(holding(tipAt(100000), store.pending...), idx, store, 100, 1000)
	tr.setCursor(100000) // nothing new to scan
	return tr, store, idx
}

func TestFollowTick_RouteNotFoundMarksNothingStuck(t *testing.T) {
	tr, store, idx := overdueTracker(&answer{err: routeNotFound})

	if err := tr.followTick(context.Background()); err != nil {
		t.Fatalf("followTick: %v", err)
	}
	if len(idx.calls) != 1 {
		t.Errorf("looked up %v, want the overdue burn once", idx.calls)
	}
	if store.stuck[kOverdue] || store.claimed[commitment("aa")] {
		t.Errorf("stuck = %v, claimed = %v; a 404 without the indexer's body must change nothing", store.stuck, store.claimed)
	}
}

func TestFollowTick_HandlerNotFoundMarksOverdueStuck(t *testing.T) {
	tr, store, _ := overdueTracker(nil)

	if err := tr.followTick(context.Background()); err != nil {
		t.Fatalf("followTick: %v", err)
	}
	if !store.stuck[kOverdue] {
		t.Error("an overdue burn the indexer found unclaimed was not marked stuck")
	}
}

func TestScan_RouteNotFoundMarksNothingStuck(t *testing.T) {
	tr, store, _ := overdueTracker(&answer{err: routeNotFound})

	found, err := tr.Scan(context.Background(), 1, 0) // an empty L1 range
	if err == nil || !strings.Contains(err.Error(), "no substate route") {
		t.Fatalf("Scan error = %v, want the claim pass's error", err)
	}
	if found != 0 {
		t.Errorf("found = %d, want 0", found)
	}
	if store.stuck[kOverdue] {
		t.Error("a 404 without the indexer's body marked a burn stuck")
	}
}

func TestScan_HandlerNotFoundMarksOverdueStuck(t *testing.T) {
	tr, store, _ := overdueTracker(nil)

	if _, err := tr.Scan(context.Background(), 1, 0); err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if !store.stuck[kOverdue] {
		t.Error("an overdue burn the indexer found unclaimed was not marked stuck")
	}
}

func TestScan_TipErrorIsReturned(t *testing.T) {
	tr, store, _ := overdueTracker(nil)
	tr.L1.(*fakeL1Client).tipErr = errors.New("l1 down")

	_, err := tr.Scan(context.Background(), 1, 0)
	if err == nil || !strings.Contains(err.Error(), "get tip info for stuck detection") {
		t.Fatalf("Scan error = %v, want the tip error", err)
	}
	if store.stuck[kOverdue] {
		t.Error("marked stuck without a tip")
	}
}

func TestScan_IncludesStuckRows(t *testing.T) {
	store := newFakeStore()
	store.pending = []db.BurnClaim{pendingBurn("tx-stuck", commitment("bb"), 1)}
	store.stuck["tx-stuck"] = true
	idx := &fakeIndexer{answers: map[indexer.SubstateID]answer{tombstoneOf(commitment("bb")): verifiedUp}}
	tr := New(tipAt(100000), idx, store, 100, 1000)

	if _, err := tr.Scan(context.Background(), 1, 0); err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if !store.claimed[commitment("bb")] {
		t.Error("a one-shot Scan did not recheck the stuck burn")
	}
}

// TestFollowTick_RechecksStuckEveryTenthPass: Follow's claim check includes the stuck
// burns on its first pass and every StuckRecheckEvery-th after.
func TestFollowTick_RechecksStuckEveryTenthPass(t *testing.T) {
	store := newFakeStore()
	store.pending = []db.BurnClaim{
		pendingBurn("tx-pending", commitment("aa"), 99990),
		pendingBurn("tx-stuck", commitment("bb"), 1),
	}
	store.stuck["tx-stuck"] = true
	idx := &fakeIndexer{answers: map[indexer.SubstateID]answer{}}
	tr := New(tipAt(100000), idx, store, 100, 1000)
	tr.setCursor(100000)

	var stuckTicks []int
	for tick := 1; tick <= 2*StuckRecheckEvery+1; tick++ {
		before := idx.called(tombstoneOf(commitment("bb")))
		if err := tr.followTick(context.Background()); err != nil {
			t.Fatalf("tick %d: %v", tick, err)
		}
		if idx.called(tombstoneOf(commitment("bb"))) > before {
			stuckTicks = append(stuckTicks, tick)
		}
	}
	want := []int{1, StuckRecheckEvery + 1, 2*StuckRecheckEvery + 1}
	if fmt.Sprint(stuckTicks) != fmt.Sprint(want) {
		t.Errorf("stuck burns rechecked on ticks %v, want %v", stuckTicks, want)
	}
	if got := idx.called(tombstoneOf(commitment("aa"))); got != 2*StuckRecheckEvery+1 {
		t.Errorf("pending burn looked up %d times, want every tick", got)
	}
}

// TestFollowTick_StuckRecheckRepeatsUntilAPassCompletes: a pass that includes the
// stuck burns but stops early is followed by another that includes them.
func TestFollowTick_StuckRecheckRepeatsUntilAPassCompletes(t *testing.T) {
	store := newFakeStore()
	store.pending = []db.BurnClaim{
		pendingBurn("tx-pending", commitment("aa"), 99990),
		pendingBurn("tx-stuck", commitment("bb"), 1),
	}
	store.stuck["tx-stuck"] = true
	idx := &fakeIndexer{answers: map[indexer.SubstateID]answer{tombstoneOf(commitment("aa")): {err: routeNotFound}}}
	tr := New(tipAt(100000), idx, store, 100, 1000)
	tr.setCursor(100000)

	if err := tr.followTick(context.Background()); err != nil {
		t.Fatalf("tick 1: %v", err)
	}
	if idx.called(tombstoneOf(commitment("bb"))) != 0 {
		t.Fatalf("calls = %v; the first pass should have stopped at the pending burn", idx.calls)
	}

	delete(idx.answers, tombstoneOf(commitment("aa")))
	if err := tr.followTick(context.Background()); err != nil {
		t.Fatalf("tick 2: %v", err)
	}
	if idx.called(tombstoneOf(commitment("bb"))) != 1 {
		t.Errorf("calls = %v; the second pass should include the stuck burn", idx.calls)
	}
}

func TestFollowTick_GateFailureChecksNoClaims(t *testing.T) {
	tr, store, idx := overdueTracker(nil)
	tr.setCursor(99990) // ten new heights to scan
	gate := &fakeGate{err: fmt.Errorf("network check: indexer: GET /info: %w",
		&indexer.StatusError{StatusCode: http.StatusServiceUnavailable})}
	tr.Gate = gate

	err := tr.followTick(context.Background())
	if err == nil || !strings.Contains(err.Error(), "claims not checked this tick") {
		t.Fatalf("followTick error = %v, want the gate failure", err)
	}
	var stop *stopError
	if errors.As(err, &stop) {
		t.Errorf("a retryable gate failure must not stop Follow: %v", err)
	}
	if gate.calls != 1 || len(idx.calls) != 0 || store.stuck[kOverdue] {
		t.Errorf("gate calls %d, lookups %v, stuck %v; want no claim check", gate.calls, idx.calls, store.stuck)
	}
	if tr.lastScannedHeight != 100000 {
		t.Errorf("lastScannedHeight = %d, want the L1 scan done before the gate", tr.lastScannedHeight)
	}
}

func TestFollowTick_GatePassesThenClaimsAreChecked(t *testing.T) {
	tr, store, idx := overdueTracker(nil)
	gate := &fakeGate{}
	tr.Gate = gate

	if err := tr.followTick(context.Background()); err != nil {
		t.Fatalf("followTick: %v", err)
	}
	if gate.calls != 1 || len(idx.calls) != 1 || !store.stuck[kOverdue] {
		t.Errorf("gate calls %d, lookups %v, stuck %v; want the claim check run", gate.calls, idx.calls, store.stuck)
	}
}

func TestFollow_StopsWhenTheGateFailsForGood(t *testing.T) {
	tr, store, idx := overdueTracker(nil)
	tr.Gate = &fakeGate{err: fmt.Errorf("network check: %w", indexer.ErrNetworkMismatch)}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err := tr.Follow(ctx, time.Millisecond, 100000)
	if !errors.Is(err, indexer.ErrNetworkMismatch) {
		t.Fatalf("Follow returned %v, want the network mismatch", err)
	}
	if ctx.Err() != nil {
		t.Fatal("Follow ran until the context ended instead of stopping")
	}
	if len(idx.calls) != 0 || store.stuck[kOverdue] {
		t.Errorf("lookups %v, stuck %v; want nothing checked", idx.calls, store.stuck)
	}
}

func TestFollow_KeepsGoingOnRetryableGateFailures(t *testing.T) {
	tr, _, idx := overdueTracker(nil)
	gate := &fakeGate{err: fmt.Errorf("network check: %w", indexer.ErrNotSent)}
	tr.Gate = gate

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	err := tr.Follow(ctx, 5*time.Millisecond, 100000)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Follow returned %v, want it to run until the context ended", err)
	}
	if gate.calls < 2 {
		t.Errorf("gate asked %d time(s), want Follow to keep ticking", gate.calls)
	}
	if len(idx.calls) != 0 {
		t.Errorf("looked up %v while the gate failed", idx.calls)
	}
}

// TestFollow_StopsOnAnL1HostOfAnotherNetwork: an L1 host of another network ends
// Follow, while any other L1 failure is logged and retried.
func TestFollow_StopsOnAnL1HostOfAnotherNetwork(t *testing.T) {
	tr, store, idx := overdueTracker(nil)
	tr.L1.(*fakeL1Client).tipErr = fmt.Errorf("%w: h0 reports igor (0x24)", ErrWrongNetwork)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err := tr.Follow(ctx, time.Millisecond, 100000)
	if !errors.Is(err, ErrWrongNetwork) {
		t.Fatalf("Follow returned %v, want ErrWrongNetwork", err)
	}
	if ctx.Err() != nil {
		t.Fatal("Follow ran until the context ended instead of stopping")
	}
	if len(idx.calls) != 0 || store.stuck[kOverdue] {
		t.Errorf("lookups %v, stuck %v; want nothing checked", idx.calls, store.stuck)
	}
}

func TestFollow_RetriesOtherL1Failures(t *testing.T) {
	tr, _, _ := overdueTracker(nil)
	tr.L1.(*fakeL1Client).tipErr = errors.New("all 1 L1 host(s) failed: h0: connection refused")

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := tr.Follow(ctx, 5*time.Millisecond, 100000); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Follow returned %v, want it to run until the context ended", err)
	}
}

// TestFollow_StartHeightIsTheFirstHeightScanned: -start-height N scans block N, the
// height the banner says following starts at, and nothing below it; 1 is a start
// height like any other. It runs with the default reorg window and with none: the
// window reads again the heights below the cursor down to the start height, so with
// it alone a cursor left at N rather than N-1 would still read block N.
func TestFollow_StartHeightIsTheFirstHeightScanned(t *testing.T) {
	for _, window := range []uint64{DefaultReorgWindow, 0} {
		for _, start := range []uint64{100, 1} {
			l1 := tipAt(start + 5)
			l1.blocks[start] = burnBlock(start, 0x64)
			store := newFakeStore()
			tr := New(l1, &fakeIndexer{answers: map[indexer.SubstateID]answer{}}, store, 100, 1000)
			tr.ReorgWindow = window
			// A gate that fails for good ends Follow after its first scan.
			tr.Gate = &fakeGate{err: fmt.Errorf("network check: %w", indexer.ErrNetworkMismatch)}

			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			err := tr.Follow(ctx, time.Hour, start)
			cancel()
			if !errors.Is(err, indexer.ErrNetworkMismatch) {
				t.Fatalf("window %d, start %d: Follow returned %v, want the gate's failure after one tick", window, start, err)
			}
			if len(l1.calls) == 0 || l1.calls[0][0] != start {
				t.Errorf("window %d, start %d: GetBlockByHeight calls %v, want the first to start at %d", window, start, l1.calls, start)
			}
			if len(store.pending) != 1 || store.pending[0].BurnHeight != start {
				t.Errorf("window %d, start %d: pending = %v, want the burn in the start block", window, start, store.pending)
			}
		}
	}
}

// TestFollowTick_TipBelowTheCursorDoesNotMoveItBack: a host at genesis (tip 0) or
// behind the others answers a tip below the cursor. Nothing is scanned, the reorg
// window included, and the cursor stays, so the next tick scans on from it rather
// than from near the tip.
func TestFollowTick_TipBelowTheCursorDoesNotMoveItBack(t *testing.T) {
	for _, window := range []uint64{0, DefaultReorgWindow} {
		l1 := tipAt(100000)
		l1.blocks[100200] = burnBlock(100200, 0x42)
		store := newFakeStore()
		tr := New(l1, &fakeIndexer{answers: map[indexer.SubstateID]answer{}}, store, 100, 1000)
		tr.ReorgWindow = window
		tr.setCursor(100000)

		for _, tip := range []uint64{0, 99990} {
			l1.tip = tipAt(tip).tip
			if err := tr.followTick(context.Background()); err != nil {
				t.Fatalf("window %d, tip %d: followTick: %v", window, tip, err)
			}
			if !tr.haveCursor || tr.lastScannedHeight != 100000 || len(l1.calls) != 0 {
				t.Fatalf("window %d, tip %d: cursor %d (set %t), GetBlockByHeight calls %v; want the cursor left at 100000 and nothing scanned",
					window, tip, tr.lastScannedHeight, tr.haveCursor, l1.calls)
			}
		}

		l1.tip = tipAt(100500).tip
		if err := tr.followTick(context.Background()); err != nil {
			t.Fatalf("window %d, tip 100500: followTick: %v", window, err)
		}
		// The window's heights up to 100000 in one batch, if any, then [100001,100500] in 5.
		wantFirst, wantCalls := uint64(100001), 5
		if window > 0 {
			wantFirst, wantCalls = 100001-window, 6
		}
		if len(l1.calls) != wantCalls || l1.calls[0][0] != wantFirst {
			t.Errorf("window %d: GetBlockByHeight calls %v (%d calls), want %d calls from %d", window, l1.calls, len(l1.calls), wantCalls, wantFirst)
		}
		if len(store.pending) != 1 || store.pending[0].BurnHeight != 100200 || tr.lastScannedHeight != 100500 {
			t.Errorf("window %d: pending = %v, cursor %d; want the burn at 100200 and the cursor at 100500", window, store.pending, tr.lastScannedHeight)
		}
	}
}

// TestFollowTick_TipWithoutMetadataIsAnError: a tip answer without chain metadata is
// a failed tick, not height 0: nothing is scanned or checked, and the cursor stays.
func TestFollowTick_TipWithoutMetadataIsAnError(t *testing.T) {
	tr, store, idx := overdueTracker(nil)
	l1 := tr.L1.(*fakeL1Client)
	l1.tip = &tari_generated.TipInfoResponse{}

	err := tr.followTick(context.Background())
	if !errors.Is(err, errNoChainMetadata) {
		t.Fatalf("followTick error = %v, want errNoChainMetadata", err)
	}
	if tr.lastScannedHeight != 100000 || len(l1.calls) != 0 || len(idx.calls) != 0 || store.stuck[kOverdue] {
		t.Errorf("cursor %d, scans %v, lookups %v, stuck %v; want nothing done", tr.lastScannedHeight, l1.calls, idx.calls, store.stuck)
	}
}

// TestScan_TipWithoutMetadataIsAnError: stuck detection needs the tip, and a tip
// answer without chain metadata is an error, not height 0.
func TestScan_TipWithoutMetadataIsAnError(t *testing.T) {
	tr, store, _ := overdueTracker(nil)
	tr.L1.(*fakeL1Client).tip = &tari_generated.TipInfoResponse{}

	_, err := tr.Scan(context.Background(), 1, 0)
	if !errors.Is(err, errNoChainMetadata) || !strings.Contains(err.Error(), "get tip info for stuck detection") {
		t.Fatalf("Scan error = %v, want the tip answer without metadata", err)
	}
	if store.stuck[kOverdue] {
		t.Error("marked stuck without a tip")
	}
}

// TestFollowTick_HostAtGenesisBetweenFailovers runs the case through the real L1
// client: l1[0] fails once, so l1[1], a node still at genesis, answers tip 0; then
// l1[1] fails and l1[0] answers. The heights between the cursor and l1[0]'s tip are
// all scanned, and the burn among them is recorded.
func TestFollowTick_HostAtGenesisBetweenFailovers(t *testing.T) {
	var heights []uint64
	for h := uint64(100001); h <= 100500; h++ {
		heights = append(heights, h)
	}
	synced := &fakeBaseNodeServer{tip: tipAt(100500).tip, blocks: blocksAt(heights...), fail: true}
	synced.blocks[100200] = burnBlock(100200, 0x42)
	atGenesis := &fakeBaseNodeServer{} // answers tip 0
	client := startFakeServers(t, synced, atGenesis)
	store := newFakeStore()
	tr := New(client, &fakeIndexer{answers: map[indexer.SubstateID]answer{}}, store, 100, 1000)
	tr.ReorgWindow = 0 // tested on its own
	tr.setCursor(100000)

	if err := tr.followTick(context.Background()); err != nil {
		t.Fatalf("tick 1: %v", err)
	}
	if atGenesis.called("GetTipInfo") != 1 || tr.lastScannedHeight != 100000 {
		t.Fatalf("tick 1: l1[1] asked %d time(s), cursor %d; want l1[1]'s tip 0 to leave the cursor at 100000",
			atGenesis.called("GetTipInfo"), tr.lastScannedHeight)
	}

	atGenesis.setFail(true)
	synced.setFail(false)
	if err := tr.followTick(context.Background()); err != nil {
		t.Fatalf("tick 2: %v", err)
	}
	if n := synced.called("GetBlocks"); n != 5 {
		t.Errorf("tick 2: l1[0] served %d GetBlocks batch(es), want 5 for [100001,100500]", n)
	}
	if len(store.pending) != 1 || store.pending[0].BurnHeight != 100200 || tr.lastScannedHeight != 100500 {
		t.Errorf("pending = %v, cursor %d; want the burn at 100200 and the cursor at 100500", store.pending, tr.lastScannedHeight)
	}
}

// TestFollowTick_ReorgWindowRecordsABurnInAReplacedBlock: a reorg replaces block 100,
// already scanned, with one holding another burn. Whether the tip has moved on or
// not, the next tick reads block 100 again and records that burn.
func TestFollowTick_ReorgWindowRecordsABurnInAReplacedBlock(t *testing.T) {
	for _, tipAfter := range []uint64{101, 100} {
		l1 := tipAt(100)
		l1.blocks[100] = burnBlock(100, 0xb1)
		store := newFakeStore()
		tr := New(l1, &fakeIndexer{answers: map[indexer.SubstateID]answer{}}, store, 100, 1000)
		tr.setCursor(99)

		if err := tr.followTick(context.Background()); err != nil {
			t.Fatalf("tip %d: tick 1: %v", tipAfter, err)
		}
		if len(store.pending) != 1 || store.pending[0].L1BurnTxHash != "b1" {
			t.Fatalf("tip %d: pending after tick 1 = %v, want the burn b1", tipAfter, store.pending)
		}

		l1.blocks[100] = burnBlock(100, 0xb2)
		l1.tip = tipAt(tipAfter).tip
		if err := tr.followTick(context.Background()); err != nil {
			t.Fatalf("tip %d: tick 2: %v", tipAfter, err)
		}
		if len(store.pending) != 2 || store.pending[1].L1BurnTxHash != "b2" || store.pending[1].BurnHeight != 100 {
			t.Errorf("tip %d: pending after tick 2 = %v, want the burn b2 of the block that replaced 100", tipAfter, store.pending)
		}
	}
}

// TestFollowTick_ReorgWindowBounds: each tick scans the new heights and the
// ReorgWindow heights below them again, never below where Follow began; a window of
// 0 scans only new heights.
func TestFollowTick_ReorgWindowBounds(t *testing.T) {
	l1 := tipAt(105)
	tr := New(l1, &fakeIndexer{answers: map[indexer.SubstateID]answer{}}, newFakeStore(), 100, 1000)
	tr.setCursor(99) // as Follow(..., 100) begins
	tr.scanFloor = 100

	ranges := func() string {
		var out []string
		for _, c := range l1.calls {
			out = append(out, fmt.Sprintf("[%d,%d]", c[0], c[len(c)-1]))
		}
		l1.calls = nil
		return strings.Join(out, " ")
	}
	for _, step := range []struct {
		tip    uint64
		window uint64
		want   string
	}{
		{105, 20, "[100,105]"},           // the first scan starts at the start height
		{130, 20, "[100,105] [106,130]"}, // the window stops at the start height
		{130, 20, "[111,130]"},           // an unchanged tip: the window alone
		{131, 0, "[131,131]"},            // no window
	} {
		l1.tip = tipAt(step.tip).tip
		tr.ReorgWindow = step.window
		if err := tr.followTick(context.Background()); err != nil {
			t.Fatalf("tip %d: %v", step.tip, err)
		}
		if got := ranges(); got != step.want || tr.lastScannedHeight != step.tip {
			t.Errorf("tip %d, window %d: scanned %s, cursor %d; want %s and %d", step.tip, step.window, got, tr.lastScannedHeight, step.want, step.tip)
		}
	}
}

// TestFollowTick_DroppedBurnIsNotMarkedStuck: an overdue burn the indexer finds
// unclaimed, but whose block no longer holds its kernel after a reorg, stays pending.
func TestFollowTick_DroppedBurnIsNotMarkedStuck(t *testing.T) {
	tr, store, idx := overdueTracker(nil)
	tr.L1.(*fakeL1Client).blocks[1000].Body.Kernels = nil

	if err := tr.followTick(context.Background()); err != nil {
		t.Fatalf("followTick: %v", err)
	}
	if len(idx.calls) != 1 || store.stuck[kOverdue] || store.statusOf(store.pending[0]) != "pending" {
		t.Errorf("lookups %v, stuck %v; want the burn looked up and left pending", idx.calls, store.stuck)
	}
}
