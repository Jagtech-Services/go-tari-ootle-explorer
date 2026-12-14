package burnclaim

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle"
	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle/indexer"
	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"

	"github.com/Jagtech-Services/go-tari-ootle-explorer/internal/db"
)

// Kernel hashes of test burns that stuck detection may mark: hex, as the scanner
// records them, so that a fake L1 block can hold them (see holding).
const (
	kOverdue          = "0d01"
	kOverdueUnchecked = "0d02"
	kFresh            = "0f01"
)

// holding puts each burn's kernel, with its commitment, into l1's block at the
// burn's height, as the chain the burn was scanned from holds it, and returns l1.
// The burns' kernel hashes and commitments must be hex.
func holding(l1 *fakeL1Client, burns ...db.BurnClaim) *fakeL1Client {
	for _, b := range burns {
		hash, err := hex.DecodeString(b.L1BurnTxHash)
		if err != nil {
			panic("holding: kernel hash " + b.L1BurnTxHash + " is not hex")
		}
		c, err := hex.DecodeString(b.Commitment)
		if err != nil {
			panic("holding: commitment " + b.Commitment + " is not hex")
		}
		blk, ok := l1.blocks[b.BurnHeight]
		if !ok {
			blk = &tari_generated.Block{Header: &tari_generated.BlockHeader{Height: b.BurnHeight}, Body: &tari_generated.AggregateBody{}}
			l1.blocks[b.BurnHeight] = blk
		}
		blk.Body.Kernels = append(blk.Body.Kernels, &tari_generated.TransactionKernel{Hash: hash, BurnCommitment: c})
	}
	return l1
}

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
		pendingBurn(kFresh, commitment("aa"), 100000),
		pendingBurn(kOverdue, commitment("bb"), 1000),
		pendingBurn(kOverdueUnchecked, commitment("cc"), 1000),
	}
	tr := New(holding(tipAt(100050), store.pending...), nil, store, 100, 1000) // threshold = 1100

	notClaimed := map[string]bool{kFresh: true, kOverdue: true}
	marked, err := tr.DetectStuck(context.Background(), 100050, notClaimed)
	if err != nil {
		t.Fatalf("DetectStuck: %v", err)
	}
	if marked != 1 {
		t.Fatalf("marked = %d, want 1", marked)
	}
	if store.stuck[kFresh] {
		t.Errorf("fresh burn (age 50) must not be marked stuck")
	}
	if !store.stuck[kOverdue] {
		t.Errorf("overdue burn found unclaimed must be marked stuck")
	}
	if store.stuck[kOverdueUnchecked] {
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
			store.pending = []db.BurnClaim{pendingBurn(kOverdue, commitment("aa"), 1000)}
			idx := &fakeIndexer{answers: map[indexer.SubstateID]answer{}}
			if tc.answer != nil {
				idx.answers[tombstoneOf(commitment("aa"))] = *tc.answer
			}
			tr := New(holding(tipAt(100000), store.pending...), idx, store, 100, 1000)

			pass, _ := tr.CheckClaims(context.Background(), false)
			marked, err := tr.DetectStuck(context.Background(), 100000, pass.NotClaimed)
			if err != nil {
				t.Fatalf("DetectStuck: %v", err)
			}
			if got := store.stuck[kOverdue]; got != tc.wantStuck || (marked == 1) != tc.wantStuck {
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

// TestDetectStuck_OnlyABurnItsBlockStillHolds: an overdue burn found unclaimed is
// marked stuck only while the L1 block at its height holds its kernel with its
// commitment. One a reorg has dropped stays pending, logged once; one whose block
// holds its kernel with another commitment stays pending with a warning.
func TestDetectStuck_OnlyABurnItsBlockStillHolds(t *testing.T) {
	logged := captureLog(t)
	held := pendingBurn("0d03", commitment("aa"), 1000)
	dropped := pendingBurn("0d04", commitment("bb"), 1000)
	changed := pendingBurn("0d05", commitment("cc"), 1005)
	store := newFakeStore()
	store.pending = []db.BurnClaim{held, dropped, changed}
	l1 := holding(tipAt(100000), held, pendingBurn(changed.L1BurnTxHash, commitment("dd"), 1005))
	tr := New(l1, nil, store, 100, 1000)
	notClaimed := map[string]bool{held.L1BurnTxHash: true, dropped.L1BurnTxHash: true, changed.L1BurnTxHash: true}

	for pass := 1; pass <= 2; pass++ {
		marked, err := tr.DetectStuck(context.Background(), 100000, notClaimed)
		if err != nil || store.stuck[dropped.L1BurnTxHash] || store.stuck[changed.L1BurnTxHash] || !store.stuck[held.L1BurnTxHash] {
			t.Fatalf("pass %d: DetectStuck = %d, %v, stuck %v; want only %s marked", pass, marked, err, store.stuck, held.L1BurnTxHash)
		}
	}
	if len(l1.calls) != 2 || len(l1.calls[0]) != 2 {
		t.Errorf("GetBlockByHeight calls %v, want heights 1000 and 1005 read once a pass", l1.calls)
	}
	gone := "burnclaim: detect stuck: burn 0d04 (commitment " + commitment("bb") + ") is overdue and its claim tombstone absent, " +
		"but the L1 block at height 1000 no longer holds it, so it is not marked stuck and stays pending"
	other := "burnclaim: warning: detect stuck: the L1 block at height 1005 holds burn kernel 0d05 with commitment " +
		commitment("dd") + ", not the recorded " + commitment("cc")
	if strings.Count(logged.String(), gone) != 1 || strings.Count(logged.String(), other) != 1 {
		t.Errorf("logged %q, want each burn left pending logged once", logged)
	}
}

// TestDetectStuck_UnreadableBlockLeavesItsBurns: a batch of blocks that could not be
// read marks none of its burns, gone or not, and the error is returned; the burns of
// the batches that were read are marked.
func TestDetectStuck_UnreadableBlockLeavesItsBurns(t *testing.T) {
	store := newFakeStore()
	notClaimed := map[string]bool{}
	for h := uint64(1000); h <= 1100; h++ { // 101 heights: two batches
		b := pendingBurn(fmt.Sprintf("%04x", h), fmt.Sprintf("%064x", h), h)
		store.pending = append(store.pending, b)
		notClaimed[b.L1BurnTxHash] = true
	}
	l1 := holding(tipAt(100000), store.pending...)
	l1.failAt = map[uint64]error{1000: errors.New("all 2 L1 host(s) failed: l1[0]: unavailable")}
	tr := New(l1, nil, store, 100, 1000)

	marked, err := tr.DetectStuck(context.Background(), 100000, notClaimed)
	if err == nil || !strings.Contains(err.Error(), "get blocks at 100 height(s) from 1000: all 2 L1 host(s) failed") {
		t.Fatalf("DetectStuck error = %v, want the batch that could not be read", err)
	}
	if marked != 1 || len(store.stuck) != 1 || !store.stuck[fmt.Sprintf("%04x", 1100)] {
		t.Errorf("marked %d, stuck %v; want only the burn at 1100, in the batch that was read", marked, store.stuck)
	}
}
