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
// pending burn mined at height 1000, far past its stuck threshold (1100), whose
// claim tombstone lookup gets a.
func overdueTracker(a *answer) (*Tracker, *fakeStore, *fakeIndexer) {
	store := newFakeStore()
	store.pending = []db.BurnClaim{pendingBurn("overdue", commitment("aa"), 1000)}
	idx := &fakeIndexer{answers: map[indexer.SubstateID]answer{}}
	if a != nil {
		idx.answers[tombstoneOf(commitment("aa"))] = *a
	}
	tr := New(tipAt(100000), idx, store, 100, 1000)
	tr.lastScannedHeight = 100000 // nothing new to scan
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
	if store.stuck["overdue"] || store.claimed[commitment("aa")] {
		t.Errorf("stuck = %v, claimed = %v; a 404 without the indexer's body must change nothing", store.stuck, store.claimed)
	}
}

func TestFollowTick_HandlerNotFoundMarksOverdueStuck(t *testing.T) {
	tr, store, _ := overdueTracker(nil)

	if err := tr.followTick(context.Background()); err != nil {
		t.Fatalf("followTick: %v", err)
	}
	if !store.stuck["overdue"] {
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
	if store.stuck["overdue"] {
		t.Error("a 404 without the indexer's body marked a burn stuck")
	}
}

func TestScan_HandlerNotFoundMarksOverdueStuck(t *testing.T) {
	tr, store, _ := overdueTracker(nil)

	if _, err := tr.Scan(context.Background(), 1, 0); err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if !store.stuck["overdue"] {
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
	if store.stuck["overdue"] {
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
	tr.lastScannedHeight = 100000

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
	tr.lastScannedHeight = 100000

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
	tr.lastScannedHeight = 99990 // ten new heights to scan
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
	if gate.calls != 1 || len(idx.calls) != 0 || store.stuck["overdue"] {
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
	if gate.calls != 1 || len(idx.calls) != 1 || !store.stuck["overdue"] {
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
	if len(idx.calls) != 0 || store.stuck["overdue"] {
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
	if len(idx.calls) != 0 || store.stuck["overdue"] {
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
