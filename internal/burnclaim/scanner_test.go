package burnclaim

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle/indexer"
	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
	"github.com/Jagtech-Services/go-tari-ootle-explorer/internal/db"
)

func TestBurnsInBlock_FindsBurnKernel(t *testing.T) {
	blk := &tari_generated.Block{
		Header: &tari_generated.BlockHeader{Height: 42},
		Body: &tari_generated.AggregateBody{
			Kernels: []*tari_generated.TransactionKernel{
				{Hash: []byte{0xaa, 0xbb}, BurnCommitment: []byte{0x01, 0x02, 0x03}},
				{Hash: []byte{0xcc, 0xdd}}, // ordinary kernel, no burn
			},
		},
	}

	got, err := burnsInBlock(blk)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 {
		t.Fatalf("len(got) = %d, want 1", len(got))
	}
	if got[0].L1BurnTxHash != "aabb" {
		t.Errorf("L1BurnTxHash = %q, want aabb", got[0].L1BurnTxHash)
	}
	if got[0].Commitment != "010203" {
		t.Errorf("Commitment = %q, want 010203", got[0].Commitment)
	}
	if got[0].BurnHeight != 42 {
		t.Errorf("BurnHeight = %d, want 42", got[0].BurnHeight)
	}
	if got[0].Status != "pending" {
		t.Errorf("Status = %q, want pending", got[0].Status)
	}
}

func TestBurnsInBlock_NoBurns(t *testing.T) {
	blk := &tari_generated.Block{
		Header: &tari_generated.BlockHeader{Height: 1},
		Body: &tari_generated.AggregateBody{
			Kernels: []*tari_generated.TransactionKernel{
				{Hash: []byte{0x01}},
				{Hash: []byte{0x02}},
			},
		},
	}
	if got, err := burnsInBlock(blk); err != nil || len(got) != 0 {
		t.Fatalf("burnsInBlock() = %v, %v, want no burns", got, err)
	}
}

// TestBurnsInBlock_IncompleteBlockIsAnError: a block without a header or body, a
// missing kernel, or a burn kernel without a hash (burn_claims' primary key) is an
// error, never "no burns".
func TestBurnsInBlock_IncompleteBlockIsAnError(t *testing.T) {
	header := &tari_generated.BlockHeader{Height: 5}
	for name, blk := range map[string]*tari_generated.Block{
		"nil":       nil,
		"no header": {Body: &tari_generated.AggregateBody{}},
		"no body":   {Header: header},
		"nil kernel": {Header: header, Body: &tari_generated.AggregateBody{
			Kernels: []*tari_generated.TransactionKernel{{Hash: []byte{0x01}}, nil},
		}},
		"burn kernel without a hash": {Header: header, Body: &tari_generated.AggregateBody{
			Kernels: []*tari_generated.TransactionKernel{{Hash: nil, BurnCommitment: []byte{0x01}}},
		}},
	} {
		if got, err := burnsInBlock(blk); err == nil {
			t.Errorf("%s: burnsInBlock() = %v, nil, want an error", name, got)
		}
	}
	// An ordinary kernel needs no hash: it is not recorded.
	blk := &tari_generated.Block{Header: header, Body: &tari_generated.AggregateBody{
		Kernels: []*tari_generated.TransactionKernel{{Hash: nil}},
	}}
	if got, err := burnsInBlock(blk); err != nil || len(got) != 0 {
		t.Errorf("burnsInBlock() = %v, %v, want no burns", got, err)
	}
}

// fakeL1Client is a hand-built (not bufconn-real) fake for Tracker's own tests -
// l1client_test.go already exercises the real GRPC wire path against GRPCClient, so
// Tracker's tests can use a plain interface fake to isolate scan/pagination logic.
type fakeL1Client struct {
	tip    *tari_generated.TipInfoResponse
	tipErr error // returned by GetTipInfo when set
	// blocks holds the blocks with something in them; any other height answers with
	// an empty block, as a real node's would.
	blocks map[uint64]*tari_generated.Block
	// lagsAt, when not zero, makes the fake a host whose chain ends at that height:
	// it leaves out the blocks above it, without an error, as a base node does.
	lagsAt uint64
	calls  [][]uint64 // records every GetBlockByHeight call's height list, for pagination assertions
}

func (f *fakeL1Client) GetTipInfo(_ context.Context) (*tari_generated.TipInfoResponse, error) {
	if f.tipErr != nil {
		return nil, f.tipErr
	}
	return f.tip, nil
}

// tipAt returns a fakeL1Client whose tip is at height and which holds no blocks.
func tipAt(height uint64) *fakeL1Client {
	return &fakeL1Client{
		tip:    &tari_generated.TipInfoResponse{Metadata: &tari_generated.MetaData{BestBlockHeight: height}},
		blocks: map[uint64]*tari_generated.Block{},
	}
}

func (f *fakeL1Client) GetBlockByHeight(_ context.Context, heights []uint64) ([]*tari_generated.Block, error) {
	f.calls = append(f.calls, heights)
	var out []*tari_generated.Block
	for _, h := range heights {
		if f.lagsAt != 0 && h > f.lagsAt {
			continue
		}
		blk, ok := f.blocks[h]
		if !ok {
			blk = &tari_generated.Block{Header: &tari_generated.BlockHeader{Height: h}, Body: &tari_generated.AggregateBody{}}
		}
		out = append(out, blk)
	}
	return out, nil
}

// fakeStore is a hand-built fake db.Store for Tracker's own tests. Every row lives in
// pending; its status is claimed when claimed holds its commitment, else stuck when
// stuck holds its L1 transaction hash, else pending, so marking a stuck row claimed
// moves it as db.MarkBurnClaimed does.
type fakeStore struct {
	pending []db.BurnClaim
	claimed map[string]bool // by commitment
	stuck   map[string]bool // by l1_burn_tx_hash

	listErr        map[string]error // ListBurnClaimsByStatus fails for these statuses
	markClaimedErr error            // MarkBurnClaimed fails when set
	insertErr      error            // InsertPendingBurnClaim fails when set
	listCalls      []string         // the status of every ListBurnClaimsByStatus call
}

func newFakeStore() *fakeStore {
	return &fakeStore{claimed: map[string]bool{}, stuck: map[string]bool{}}
}

func (s *fakeStore) InsertPendingBurnClaim(_ context.Context, b db.BurnClaim) error {
	if err := s.insertErr; err != nil {
		return err
	}
	for _, existing := range s.pending {
		sameKernel, sameCommitment := existing.L1BurnTxHash == b.L1BurnTxHash, existing.Commitment == b.Commitment
		if sameKernel && sameCommitment {
			return nil // the same burn again, as the real store
		}
		if sameKernel || sameCommitment {
			return fmt.Errorf("%w: %s", db.ErrBurnConflict, b.L1BurnTxHash) // as the real store
		}
	}
	s.pending = append(s.pending, b)
	return nil
}

func (s *fakeStore) ListBurnClaimsByStatus(_ context.Context, status string) ([]db.BurnClaim, error) {
	s.listCalls = append(s.listCalls, status)
	if err := s.listErr[status]; err != nil {
		return nil, err
	}
	var out []db.BurnClaim
	for _, b := range s.pending {
		cur := "pending"
		if s.claimed[b.Commitment] {
			cur = "claimed"
		} else if s.stuck[b.L1BurnTxHash] {
			cur = "stuck"
		}
		if cur == status {
			out = append(out, b)
		}
	}
	return out, nil
}

func (s *fakeStore) MarkBurnClaimed(_ context.Context, commitment string, _ time.Time) error {
	if s.markClaimedErr != nil {
		return s.markClaimedErr
	}
	s.claimed[commitment] = true
	return nil
}

func (s *fakeStore) MarkBurnStuck(_ context.Context, l1BurnTxHash string) error {
	s.stuck[l1BurnTxHash] = true
	return nil
}

func TestScanRange_InsertsBurnsAndPaginates(t *testing.T) {
	blocks := map[uint64]*tari_generated.Block{}
	for h := uint64(1); h <= 250; h++ {
		blocks[h] = &tari_generated.Block{
			Header: &tari_generated.BlockHeader{Height: h},
			Body:   &tari_generated.AggregateBody{},
		}
	}
	// Plant a real burn kernel at height 150.
	blocks[150].Body.Kernels = []*tari_generated.TransactionKernel{
		{Hash: []byte{0x11}, BurnCommitment: []byte{0x22}},
	}

	l1 := &fakeL1Client{blocks: blocks}
	store := newFakeStore()
	tr := New(l1, nil, store, 100, 1000)

	found, err := tr.scanRange(context.Background(), 1, 250)
	if err != nil {
		t.Fatalf("scanRange: %v", err)
	}
	if found != 1 {
		t.Fatalf("found = %d, want 1", found)
	}
	if len(store.pending) != 1 {
		t.Fatalf("len(store.pending) = %d, want 1", len(store.pending))
	}
	if store.pending[0].BurnHeight != 150 {
		t.Errorf("BurnHeight = %d, want 150", store.pending[0].BurnHeight)
	}

	// 250 heights at ScanBatchSize=100 should be 3 calls: [1..100], [101..200], [201..250].
	if len(l1.calls) != 3 {
		t.Fatalf("len(l1.calls) = %d, want 3", len(l1.calls))
	}
	if len(l1.calls[0]) != 100 || len(l1.calls[1]) != 100 || len(l1.calls[2]) != 50 {
		t.Errorf("call sizes = %d,%d,%d, want 100,100,50", len(l1.calls[0]), len(l1.calls[1]), len(l1.calls[2]))
	}
}

func TestScanRange_Idempotent(t *testing.T) {
	blocks := map[uint64]*tari_generated.Block{
		5: {
			Header: &tari_generated.BlockHeader{Height: 5},
			Body: &tari_generated.AggregateBody{
				Kernels: []*tari_generated.TransactionKernel{{Hash: []byte{0x01}, BurnCommitment: []byte{0x02}}},
			},
		},
	}
	l1 := &fakeL1Client{blocks: blocks}
	store := newFakeStore()
	tr := New(l1, nil, store, 100, 1000)

	if _, err := tr.scanRange(context.Background(), 5, 5); err != nil {
		t.Fatalf("first scanRange: %v", err)
	}
	if _, err := tr.scanRange(context.Background(), 5, 5); err != nil {
		t.Fatalf("second scanRange (re-scan): %v", err)
	}
	if len(store.pending) != 1 {
		t.Fatalf("len(store.pending) = %d, want 1 (re-scanning the same burn must not duplicate it)", len(store.pending))
	}
}

// TestScanRange_ShortBatchIsAnError: a host behind the tip answers without the
// blocks it lacks. The scan stops with an error at that batch rather than reading the
// missing heights as having no burns.
func TestScanRange_ShortBatchIsAnError(t *testing.T) {
	l1 := tipAt(250)
	l1.lagsAt = 150
	l1.blocks[180] = burnBlock(180, 0x18)
	store := newFakeStore()
	tr := New(l1, nil, store, 100, 1000)

	_, err := tr.scanRange(context.Background(), 1, 250)
	if !errors.Is(err, errBadBlockBatch) || !strings.Contains(err.Error(), "[101,200]") {
		t.Fatalf("scanRange() error = %v, want a bad batch for [101,200]", err)
	}
	if len(l1.calls) != 2 {
		t.Errorf("GetBlockByHeight called %d times, want the scan to stop at the short batch", len(l1.calls))
	}
}

// TestScanRange_BlockAtAnotherHeightIsAnError: an answer whose blocks are not at the
// heights asked for is an error, even when the count matches.
func TestScanRange_BlockAtAnotherHeightIsAnError(t *testing.T) {
	l1 := tipAt(10)
	l1.blocks[5] = &tari_generated.Block{Header: &tari_generated.BlockHeader{Height: 6}, Body: &tari_generated.AggregateBody{}}
	tr := New(l1, nil, newFakeStore(), 100, 1000)

	if _, err := tr.scanRange(context.Background(), 1, 10); !errors.Is(err, errBadBlockBatch) {
		t.Fatalf("scanRange() error = %v, want a bad batch", err)
	}
}

// TestFollowTick_ShortBatchDoesNotMoveTheCursor: a tick whose scan gets a short
// batch leaves lastScannedHeight where it was, so a later tick scans those heights
// and finds the burn in them.
func TestFollowTick_ShortBatchDoesNotMoveTheCursor(t *testing.T) {
	l1 := tipAt(250)
	l1.lagsAt = 200
	l1.blocks[220] = burnBlock(220, 0x22)
	store := newFakeStore()
	tr := New(l1, &fakeIndexer{answers: map[indexer.SubstateID]answer{}}, store, 100, 1000)
	tr.lastScannedHeight = 150

	if err := tr.followTick(context.Background()); !errors.Is(err, errBadBlockBatch) {
		t.Fatalf("followTick() error = %v, want a bad batch", err)
	}
	if tr.lastScannedHeight != 150 {
		t.Fatalf("lastScannedHeight = %d after a failed scan, want 150", tr.lastScannedHeight)
	}

	l1.lagsAt = 0 // the host has caught up
	if err := tr.followTick(context.Background()); err != nil {
		t.Fatalf("followTick() error = %v", err)
	}
	if tr.lastScannedHeight != 250 || len(store.pending) != 1 || store.pending[0].BurnHeight != 220 {
		t.Fatalf("lastScannedHeight = %d, pending = %v, want 250 and the burn at 220", tr.lastScannedHeight, store.pending)
	}
}

// TestScanRange_BurnKernelWithoutHashIsAnError: a batch that matches its heights but
// holds a burn kernel without a hash stops the scan, rather than losing that burn.
func TestScanRange_BurnKernelWithoutHashIsAnError(t *testing.T) {
	l1 := tipAt(10)
	l1.blocks[4] = burnBlock(4, 0x04)
	l1.blocks[4].Body.Kernels[0].Hash = nil
	store := newFakeStore()
	tr := New(l1, nil, store, 100, 1000)

	if _, err := tr.scanRange(context.Background(), 1, 10); err == nil || !strings.Contains(err.Error(), "has no hash") {
		t.Fatalf("scanRange() error = %v, want the kernel without a hash", err)
	}
	if len(store.pending) != 0 {
		t.Errorf("pending = %v, want nothing recorded", store.pending)
	}
}

// TestScanRange_CommitmentUnderAnotherKernelDoesNotStopTheScan: a second burn
// kernel committing to a recorded commitment is passed over, and the scan goes on to
// the burns after it, rather than failing at it on every pass.
func TestScanRange_CommitmentUnderAnotherKernelDoesNotStopTheScan(t *testing.T) {
	l1 := tipAt(30)
	l1.blocks[5] = burnBlock(5, 0x05)
	l1.blocks[12] = burnBlock(12, 0x0c)
	l1.blocks[12].Body.Kernels[0].BurnCommitment = l1.blocks[5].Body.Kernels[0].BurnCommitment
	l1.blocks[25] = burnBlock(25, 0x19)
	store := newFakeStore()
	tr := New(l1, nil, store, 100, 1000)

	found, err := tr.scanRange(context.Background(), 1, 30)
	if err != nil {
		t.Fatalf("scanRange() error = %v", err)
	}
	if found != 3 || len(store.pending) != 2 || store.pending[0].BurnHeight != 5 || store.pending[1].BurnHeight != 25 {
		t.Fatalf("found = %d, pending = %v, want 3 burns seen and those at 5 and 25 recorded", found, store.pending)
	}

	// Any other store error stops the scan.
	store.insertErr = errors.New("connection reset")
	if _, err := tr.scanRange(context.Background(), 1, 30); err == nil || !strings.Contains(err.Error(), "connection reset") {
		t.Fatalf("scanRange() error = %v, want the store's error", err)
	}
}

// TestCheckBlockBatch covers each way a batch can fail to match its heights.
func TestCheckBlockBatch(t *testing.T) {
	at := func(h uint64) *tari_generated.Block {
		return &tari_generated.Block{Header: &tari_generated.BlockHeader{Height: h}, Body: &tari_generated.AggregateBody{}}
	}
	heights := []uint64{7, 8, 9}
	if err := checkBlockBatch(heights, []*tari_generated.Block{at(7), at(8), at(9)}); err != nil {
		t.Fatalf("a matching batch: %v", err)
	}
	if err := checkBlockBatch(nil, nil); err != nil {
		t.Fatalf("an empty batch for no heights: %v", err)
	}
	for name, blocks := range map[string][]*tari_generated.Block{
		"short":        {at(7), at(8)},
		"long":         {at(7), at(8), at(9), at(10)},
		"out of order": {at(7), at(9), at(8)},
		"other height": {at(7), at(8), at(10)},
		"nil block":    {at(7), nil, at(9)},
		"no header":    {at(7), {Body: &tari_generated.AggregateBody{}}, at(9)},
		"no body":      {at(7), {Header: &tari_generated.BlockHeader{Height: 8}}, at(9)},
	} {
		if err := checkBlockBatch(heights, blocks); !errors.Is(err, errBadBlockBatch) {
			t.Errorf("%s: checkBlockBatch() = %v, want errBadBlockBatch", name, err)
		}
	}
}

// burnBlock is the block at height h holding one burn kernel whose hash is tag.
func burnBlock(h uint64, tag byte) *tari_generated.Block {
	return &tari_generated.Block{
		Header: &tari_generated.BlockHeader{Height: h},
		Body: &tari_generated.AggregateBody{
			Kernels: []*tari_generated.TransactionKernel{{Hash: []byte{tag}, BurnCommitment: []byte{tag, tag}}},
		},
	}
}

func TestScanRange_EmptyRange(t *testing.T) {
	l1 := &fakeL1Client{blocks: map[uint64]*tari_generated.Block{}}
	store := newFakeStore()
	tr := New(l1, nil, store, 100, 1000)

	found, err := tr.scanRange(context.Background(), 10, 5) // from > to
	if err != nil {
		t.Fatalf("scanRange: %v", err)
	}
	if found != 0 {
		t.Fatalf("found = %d, want 0", found)
	}
	if len(l1.calls) != 0 {
		t.Fatalf("expected no GetBlockByHeight calls for an empty range, got %d", len(l1.calls))
	}
}
