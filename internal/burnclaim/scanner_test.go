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
	// failAt makes a GetBlockByHeight call that asks for one of its heights fail with
	// that height's error.
	failAt map[uint64]error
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
	for _, h := range heights {
		if err := f.failAt[h]; err != nil {
			return nil, err
		}
	}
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
	moveErr        error            // MovePendingBurnClaim fails when set
	listCalls      []string         // the status of every ListBurnClaimsByStatus call
	moveCalls      int              // MovePendingBurnClaim calls
}

func newFakeStore() *fakeStore {
	return &fakeStore{claimed: map[string]bool{}, stuck: map[string]bool{}}
}

// statusOf is b's status.
func (s *fakeStore) statusOf(b db.BurnClaim) string {
	switch {
	case s.claimed[b.Commitment]:
		return "claimed"
	case s.stuck[b.L1BurnTxHash]:
		return "stuck"
	default:
		return "pending"
	}
}

// InsertPendingBurnClaim records b as the real store does: the same burn again is a
// no-op, and a burn whose kernel, or else whose commitment, is recorded otherwise is
// a *db.BurnConflictError naming that row.
func (s *fakeStore) InsertPendingBurnClaim(_ context.Context, b db.BurnClaim) error {
	if err := s.insertErr; err != nil {
		return err
	}
	rec := -1
	for i, existing := range s.pending {
		if existing.L1BurnTxHash == b.L1BurnTxHash {
			rec = i
			break
		}
	}
	for i, existing := range s.pending {
		if rec < 0 && existing.Commitment == b.Commitment {
			rec = i
		}
	}
	if rec < 0 {
		s.pending = append(s.pending, b)
		return nil
	}
	recorded := s.pending[rec]
	if recorded.L1BurnTxHash == b.L1BurnTxHash && recorded.Commitment == b.Commitment && recorded.BurnHeight == b.BurnHeight {
		return nil
	}
	recorded.Status = s.statusOf(recorded)
	return &db.BurnConflictError{Seen: b, Recorded: recorded}
}

// MovePendingBurnClaim moves the row as the real store does.
func (s *fakeStore) MovePendingBurnClaim(_ context.Context, from, to db.BurnClaim) (bool, error) {
	s.moveCalls++
	if s.moveErr != nil {
		return false, s.moveErr
	}
	if to.Commitment != from.Commitment {
		return false, fmt.Errorf("commitment %s is not the recorded %s", to.Commitment, from.Commitment)
	}
	for i, b := range s.pending {
		if b.L1BurnTxHash == from.L1BurnTxHash && b.Commitment == from.Commitment && b.BurnHeight == from.BurnHeight && s.statusOf(b) == "pending" {
			s.pending[i].L1BurnTxHash, s.pending[i].BurnHeight = to.L1BurnTxHash, to.BurnHeight
			return true, nil
		}
	}
	return false, nil
}

func (s *fakeStore) ListBurnClaimsByStatus(_ context.Context, status string) ([]db.BurnClaim, error) {
	s.listCalls = append(s.listCalls, status)
	if err := s.listErr[status]; err != nil {
		return nil, err
	}
	var out []db.BurnClaim
	for _, b := range s.pending {
		if s.statusOf(b) == status {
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
	tr.setCursor(150)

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
// the burns after it, rather than failing at it on every pass. The block at the
// recorded height still holds the recorded kernel, so the hosts disagree: the row is
// kept, and the conflict is logged once as a warning for an operator.
func TestScanRange_CommitmentUnderAnotherKernelDoesNotStopTheScan(t *testing.T) {
	logged := captureLog(t)
	l1 := tipAt(30)
	l1.blocks[5] = burnBlock(5, 0x05)
	l1.blocks[12] = burnBlock(12, 0x0c)
	l1.blocks[12].Body.Kernels[0].BurnCommitment = l1.blocks[5].Body.Kernels[0].BurnCommitment
	l1.blocks[25] = burnBlock(25, 0x19)
	store := newFakeStore()
	tr := New(l1, nil, store, 100, 1000)

	for scan := 1; scan <= 2; scan++ {
		found, err := tr.scanRange(context.Background(), 1, 30)
		if err != nil {
			t.Fatalf("scan %d: scanRange() error = %v", scan, err)
		}
		if found != 3 || len(store.pending) != 2 || store.pending[0].BurnHeight != 5 || store.pending[1].BurnHeight != 25 {
			t.Fatalf("scan %d: found = %d, pending = %v, want 3 burns seen and those at 5 and 25 recorded", scan, found, store.pending)
		}
	}
	line := "burnclaim: warning: scan range: L1 block 12: db: burn conflicts with a recorded burn: burn kernel 0c commits to 0505, " +
		"which is recorded under burn kernel 05 (recorded at L1 height 5, seen at 12); the L1 block at height 5 still holds burn kernel 05, " +
		"so the L1 hosts disagree. The recorded burn is kept."
	if n := strings.Count(logged.String(), line); n != 1 || !strings.Contains(logged.String(), "an operator should check the L1 hosts") {
		t.Errorf("logged %q; want the warning naming the commitment, both kernels and both heights logged once", logged)
	}
	if strings.Contains(logged.String(), "only one of them can be claimed") || store.moveCalls != 0 {
		t.Errorf("logged %q, %d move(s); want no move, and no word that a burn can be made twice", logged, store.moveCalls)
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

// conflictChain is an L1 chain up to height 30 whose block 12 holds burn kernel 0c
// committing to 0505, and a store whose pending row records that commitment under
// burn kernel 05 at height 5, a block the chain no longer holds it in.
func conflictChain() (*fakeL1Client, *fakeStore) {
	l1 := tipAt(30)
	l1.blocks[12] = burnBlock(12, 0x0c)
	l1.blocks[12].Body.Kernels[0].BurnCommitment = []byte{0x05, 0x05}
	store := newFakeStore()
	store.pending = []db.BurnClaim{pendingBurn("05", "0505", 5)}
	return l1, store
}

// TestScanRange_ConflictMovesARowTheChainNoLongerHolds: the recorded kernel's block
// no longer holds it, after a reorg, and the chain now holds the burn's commitment
// under another kernel, or the same kernel at another height. The pending row moves
// to the burn as the chain now holds it.
func TestScanRange_ConflictMovesARowTheChainNoLongerHolds(t *testing.T) {
	for _, tc := range []struct {
		name   string
		kernel byte
		height uint64
	}{
		{"commitment under another kernel", 0x0c, 12},
		{"the same burn at another height", 0x05, 7},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logged := captureLog(t)
			l1, store := conflictChain()
			delete(l1.blocks, 12)
			l1.blocks[tc.height] = burnBlock(tc.height, tc.kernel)
			l1.blocks[tc.height].Body.Kernels[0].BurnCommitment = []byte{0x05, 0x05}
			tr := New(l1, nil, store, 100, 1000)

			if found, err := tr.scanRange(context.Background(), 1, 30); err != nil || found != 1 {
				t.Fatalf("scanRange() = %d, %v, want the one burn", found, err)
			}
			want := db.BurnClaim{L1BurnTxHash: fmt.Sprintf("%02x", tc.kernel), Commitment: "0505", BurnHeight: tc.height, Status: "pending"}
			if len(store.pending) != 1 || store.pending[0] != want || store.statusOf(store.pending[0]) != "pending" {
				t.Fatalf("pending = %v, want only %v", store.pending, want)
			}
			line := fmt.Sprintf("the L1 block at height 5 no longer holds burn kernel 05, so the burn with commitment 0505 "+
				"is now recorded as burn kernel %02x at height %d", tc.kernel, tc.height)
			if !strings.Contains(logged.String(), line) || strings.Contains(logged.String(), "warning") {
				t.Errorf("logged %q, want the move and no warning", logged)
			}
		})
	}
}

// TestScanRange_ConflictKeepsTheRowWithoutProof: the row is kept, with a warning for
// an operator, when the recorded block cannot be read (a failed host shows nothing),
// when the row is no longer pending, when the kernel comes with another commitment,
// and when the move fails.
func TestScanRange_ConflictKeepsTheRowWithoutProof(t *testing.T) {
	for _, tc := range []struct {
		name    string
		prepare func(*fakeL1Client, *fakeStore)
		reads   int // GetBlockByHeight calls past the scan's own
		why     string
	}{
		{"the recorded block cannot be read", func(l1 *fakeL1Client, _ *fakeStore) {
			l1.failAt = map[uint64]error{5: errors.New("all 2 L1 host(s) failed")}
		}, 1, "the L1 block at height 5, which would show whether it still holds burn kernel 05, could not be read: all 2 L1 host(s) failed"},
		{"the recorded burn is stuck", func(_ *fakeL1Client, s *fakeStore) { s.stuck["05"] = true }, 0,
			"the recorded burn is stuck, and only a pending one is moved"},
		{"the recorded burn is claimed", func(_ *fakeL1Client, s *fakeStore) { s.claimed["0505"] = true }, 0,
			"the recorded burn is claimed, and only a pending one is moved"},
		{"the kernel with another commitment", func(l1 *fakeL1Client, _ *fakeStore) {
			l1.blocks[12].Body.Kernels[0].Hash = []byte{0x05}
			l1.blocks[12].Body.Kernels[0].BurnCommitment = []byte{0x06, 0x06}
		}, 0, "a kernel's hash covers its burn commitment, so an L1 host served a wrong kernel"},
		{"the move fails", func(_ *fakeL1Client, s *fakeStore) { s.moveErr = errors.New("connection reset") }, 1,
			"moving it to the burn seen failed: connection reset"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logged := captureLog(t)
			l1, store := conflictChain()
			tc.prepare(l1, store)
			tr := New(l1, nil, store, 100, 1000)

			if found, err := tr.scanRange(context.Background(), 10, 30); err != nil || found != 1 {
				t.Fatalf("scanRange() = %d, %v, want the one burn seen and the scan done", found, err)
			}
			if len(store.pending) != 1 || store.pending[0] != pendingBurn("05", "0505", 5) {
				t.Errorf("pending = %v, want the recorded row kept", store.pending)
			}
			if n := len(l1.calls) - 1; n != tc.reads {
				t.Errorf("%d extra GetBlockByHeight call(s) %v, want %d", n, l1.calls, tc.reads)
			}
			if !strings.Contains(logged.String(), "burnclaim: warning: scan range: L1 block 12: ") ||
				!strings.Contains(logged.String(), "; "+tc.why+". The recorded burn is kept.") {
				t.Errorf("logged %q, want the warning saying %q", logged, tc.why)
			}
		})
	}
}
