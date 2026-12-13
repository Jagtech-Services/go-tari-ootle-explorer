package burnclaim

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle"
	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle/indexer"

	"github.com/Jagtech-Services/go-tari-ootle-explorer/internal/db"
)

func TestStuckThreshold(t *testing.T) {
	if got := StuckThreshold(100, 1000); got != 1100 {
		t.Errorf("StuckThreshold(100, 1000) = %d, want 1100", got)
	}
	if got := StuckThreshold(780, 0); got != 780 {
		t.Errorf("StuckThreshold(780, 0) = %d, want 780", got)
	}
}

func TestIsStuck(t *testing.T) {
	tests := []struct {
		name                       string
		burnHeight, tipHeight, thr uint64
		want                       bool
	}{
		{"well within window", 1000, 1050, 1100, false},
		{"exactly at threshold - not yet stuck", 1000, 2100, 1100, false},
		{"one block past threshold - stuck", 1000, 2101, 1100, true},
		{"tip behind burn height - never stuck", 2000, 1000, 1100, false},
		{"tip equals burn height - never stuck", 1000, 1000, 1100, false},
		{"esmeralda real confirmation lag, fresh burn", 800000, 800050, 1100, false},
		{"esmeralda real confirmation lag, long overdue", 800000, 801200, 1100, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := IsStuck(tc.burnHeight, tc.tipHeight, tc.thr)
			if got != tc.want {
				t.Errorf("IsStuck(%d, %d, %d) = %v, want %v", tc.burnHeight, tc.tipHeight, tc.thr, got, tc.want)
			}
		})
	}
}

func TestKnownBaseLayerConfirmations_RealNetworkValues(t *testing.T) {
	// crates/consensus/src/consensus_constants.rs at tari-ootle v0.57.0 - see
	// consensus_constants.go's doc comment for the exact lines. This test pins those
	// values so an accidental edit to the map is caught.
	want := map[ootle.Network]uint64{
		ootle.MainNet:   780,
		ootle.Esmeralda: 100,
		ootle.StageNet:  100,
		ootle.NextNet:   100,
		ootle.Igor:      100,
		ootle.LocalNet:  3,
	}
	if !reflect.DeepEqual(KnownBaseLayerConfirmations, want) {
		t.Errorf("KnownBaseLayerConfirmations = %v, want %v", KnownBaseLayerConfirmations, want)
	}
}

// TestKnownBaseLayerConfirmations_EveryOotleNetwork fails when go-tari-grpc-lib learns
// a network this map has no lag for.
func TestKnownBaseLayerConfirmations_EveryOotleNetwork(t *testing.T) {
	for _, n := range ootle.Networks() {
		if _, ok := KnownBaseLayerConfirmations[n]; !ok {
			t.Errorf("KnownBaseLayerConfirmations has no entry for %s", n)
		}
	}
}

func TestDetectStuck_MarksOnlyOverdueRowsFoundUnclaimed(t *testing.T) {
	store := newFakeStore()
	store.pending = []db.BurnClaim{
		pendingBurn("fresh", commitment("aa"), 100000),
		pendingBurn("overdue", commitment("bb"), 1000),
		pendingBurn("overdue-unchecked", commitment("cc"), 1000),
	}
	tr := New(nil, nil, store, 100, 1000) // threshold = 1100

	notClaimed := map[string]bool{"fresh": true, "overdue": true}
	marked, err := tr.DetectStuck(context.Background(), 100050, notClaimed)
	if err != nil {
		t.Fatalf("DetectStuck: %v", err)
	}
	if marked != 1 {
		t.Fatalf("marked = %d, want 1", marked)
	}
	if store.stuck["fresh"] {
		t.Errorf("fresh burn (age 50) must not be marked stuck")
	}
	if !store.stuck["overdue"] {
		t.Errorf("overdue burn found unclaimed must be marked stuck")
	}
	if store.stuck["overdue-unchecked"] {
		t.Errorf("an overdue burn the claim check did not find unclaimed must not be marked stuck")
	}
}

// TestDetectStuck_SkipsRowsWhoseCheckFailed runs the claim check, then DetectStuck
// with what it found, for an overdue burn whose lookup fails: nothing showed the burn
// unclaimed, so it must not be marked stuck. The last case is the control: the
// indexer's own 404 does mark it.
func TestDetectStuck_SkipsRowsWhoseCheckFailed(t *testing.T) {
	tests := []struct {
		name      string
		answer    *answer // nil: the indexer's own 404
		wantStuck bool
	}{
		{name: "503 while syncing", answer: &answer{err: unavailable}},
		{name: "not sent", answer: &answer{err: errDialRefused}},
		{name: "429", answer: &answer{err: rateLimited(0)}},
		{name: "404 without the indexer's body", answer: &answer{err: routeNotFound}},
		{name: "unreadable answer", answer: &answer{err: errors.Join(indexer.ErrInvalidResponse, errors.New("bad json"))}},
		{name: "down", answer: &answer{resp: &indexer.GetSubstateResponse{State: indexer.SubstateState{Down: &indexer.SubstateDown{}}}}},
		{name: "the indexer's own 404", wantStuck: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			store := newFakeStore()
			store.pending = []db.BurnClaim{pendingBurn("overdue", commitment("aa"), 1000)}
			idx := &fakeIndexer{answers: map[indexer.SubstateID]answer{}}
			if tc.answer != nil {
				idx.answers[tombstoneOf(commitment("aa"))] = *tc.answer
			}
			tr := New(nil, idx, store, 100, 1000)

			pass, _ := tr.CheckClaims(context.Background(), false)
			marked, err := tr.DetectStuck(context.Background(), 100000, pass.NotClaimed)
			if err != nil {
				t.Fatalf("DetectStuck: %v", err)
			}
			if got := store.stuck["overdue"]; got != tc.wantStuck || (marked == 1) != tc.wantStuck {
				t.Errorf("stuck = %v (marked %d), want %v", got, marked, tc.wantStuck)
			}
		})
	}
}

func TestDetectStuck_SkipsUnverifiedClaims(t *testing.T) {
	store := newFakeStore()
	store.pending = []db.BurnClaim{pendingBurn("overdue", commitment("aa"), 1000)}
	idx := &fakeIndexer{answers: map[indexer.SubstateID]answer{tombstoneOf(commitment("aa")): unverifiedUp}}
	tr := New(nil, idx, store, 100, 1000)

	pass, err := tr.CheckClaims(context.Background(), false)
	if err != nil {
		t.Fatalf("CheckClaims: %v", err)
	}
	marked, err := tr.DetectStuck(context.Background(), 100000, pass.NotClaimed)
	if err != nil {
		t.Fatalf("DetectStuck: %v", err)
	}
	if marked != 0 || store.stuck["overdue"] {
		t.Errorf("marked = %d; a burn with an unverified claim tombstone must not be marked stuck", marked)
	}
}

func TestDetectStuck_NeverTouchesClaimedRows(t *testing.T) {
	store := newFakeStore()
	store.pending = []db.BurnClaim{pendingBurn("claimed-late", commitment("cc"), 1000)}
	store.claimed[commitment("cc")] = true // already claimed, per fakeStore's status derivation this is no longer 'pending'
	tr := New(nil, nil, store, 100, 1000)

	marked, err := tr.DetectStuck(context.Background(), 100000, map[string]bool{"claimed-late": true})
	if err != nil {
		t.Fatalf("DetectStuck: %v", err)
	}
	if marked != 0 {
		t.Errorf("marked = %d, want 0 (an already-claimed row must never be marked stuck)", marked)
	}
}

func TestDetectStuck_NothingFoundUnclaimedListsNothing(t *testing.T) {
	store := newFakeStore()
	store.pending = []db.BurnClaim{pendingBurn("overdue", commitment("aa"), 1000)}
	tr := New(nil, nil, store, 100, 1000)

	for _, notClaimed := range []map[string]bool{nil, {}} {
		marked, err := tr.DetectStuck(context.Background(), 100000, notClaimed)
		if err != nil {
			t.Fatalf("DetectStuck: %v", err)
		}
		if marked != 0 || len(store.listCalls) != 0 {
			t.Errorf("marked = %d, lists = %v; want nothing", marked, store.listCalls)
		}
	}
}

func TestDetectStuck_ListError(t *testing.T) {
	store := newFakeStore()
	store.listErr = map[string]error{"pending": errors.New("db down")}
	tr := New(nil, nil, store, 100, 1000)

	if _, err := tr.DetectStuck(context.Background(), 100000, map[string]bool{"x": true}); err == nil {
		t.Fatal("DetectStuck: want the list error")
	}
}
