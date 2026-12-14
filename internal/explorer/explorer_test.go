package explorer

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle/indexer"

	"github.com/Jagtech-Services/go-tari-ootle-explorer/internal/db"
)

// fakeIndexer is an in-memory IndexerClient that answers as a v0.57 indexer does:
// the shard-group checkpoints from latest, a shard's checkpoints in ascending epochs
// from stored (at most one per epoch, of the group holding the shard), and the
// catalogue in stored order after a cursor, with HTTP 500 for a cursor it does not
// hold.
type fakeIndexer struct {
	mu sync.Mutex

	validators    *indexer.ListValidatorsResponse
	validatorsErr error

	latest    []indexer.EpochCheckpointEntry
	latestErr error
	stored    []indexer.EpochCheckpointEntry
	listErr   error
	// listHook, when set, answers ListEpochCheckpoints instead. It runs with mu held,
	// so it may call storedPage.
	listHook func(indexer.ListEpochCheckpointsRequest) (*indexer.ListEpochCheckpointsResponse, error)

	catalogue    []indexer.TemplateCatalogueItem
	catalogueErr error
	// catalogueHook, when set, answers ListTemplateCatalogue instead.
	catalogueHook func(indexer.ListTemplateCatalogueRequest) (*indexer.ListTemplateCatalogueResponse, error)

	validatorCalls  int
	latestCalls     int
	listRequests    []indexer.ListEpochCheckpointsRequest
	catalogueAfters []*indexer.Hash32
}

func (f *fakeIndexer) ListValidators(_ context.Context, req indexer.ListValidatorsRequest) (*indexer.ListValidatorsResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.validatorCalls++
	if req.Epoch != nil {
		return nil, errors.New("fake: the explorer asks for the current epoch's roster")
	}
	if f.validatorsErr != nil {
		return nil, f.validatorsErr
	}
	return f.validators, nil
}

func (f *fakeIndexer) GetLatestShardGroupCheckpoints(context.Context) (*indexer.GetLatestShardGroupCheckpointsResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.latestCalls++
	if f.latestErr != nil {
		return nil, f.latestErr
	}
	return &indexer.GetLatestShardGroupCheckpointsResponse{Checkpoints: f.latest}, nil
}

func (f *fakeIndexer) ListEpochCheckpoints(_ context.Context, req indexer.ListEpochCheckpointsRequest) (*indexer.ListEpochCheckpointsResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.listRequests = append(f.listRequests, req)
	if f.listHook != nil {
		return f.listHook(req)
	}
	if f.listErr != nil {
		return nil, f.listErr
	}
	return f.storedPage(req)
}

// storedPage answers req from stored, as the v0.57 indexer does. The caller holds mu.
func (f *fakeIndexer) storedPage(req indexer.ListEpochCheckpointsRequest) (*indexer.ListEpochCheckpointsResponse, error) {
	if req.Shard == nil || req.FromEpoch == nil || req.Limit == nil || req.IncludeCommittees {
		return nil, fmt.Errorf("fake: unexpected request %+v", req)
	}
	var out []indexer.EpochCheckpointEntry
	for _, c := range f.stored {
		if c.Epoch >= *req.FromEpoch && c.ShardGroup.Contains(*req.Shard) {
			out = append(out, c)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Epoch < out[j].Epoch })
	if len(out) > int(*req.Limit) {
		out = out[:*req.Limit]
	}
	return &indexer.ListEpochCheckpointsResponse{Checkpoints: out}, nil
}

func (f *fakeIndexer) ListTemplateCatalogue(_ context.Context, req indexer.ListTemplateCatalogueRequest) (*indexer.ListTemplateCatalogueResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.catalogueAfters = append(f.catalogueAfters, req.After)
	if f.catalogueHook != nil {
		return f.catalogueHook(req)
	}
	if f.catalogueErr != nil {
		return nil, f.catalogueErr
	}
	if req.Limit == nil || *req.Limit != CatalogueBatchSize || req.NameFilter != nil {
		return nil, fmt.Errorf("fake: unexpected request %+v", req)
	}
	start := 0
	if req.After != nil {
		start = -1
		for i, e := range f.catalogue {
			if e.TemplateAddress == *req.After {
				start = i + 1
				break
			}
		}
		if start < 0 {
			// The v0.57 handler's answer to a cursor it does not hold.
			return nil, &indexer.StatusError{StatusCode: http.StatusInternalServerError, Message: "Internal server error", FromIndexer: true}
		}
	}
	end := min(start+int(*req.Limit), len(f.catalogue))
	return &indexer.ListTemplateCatalogueResponse{Entries: append([]indexer.TemplateCatalogueItem(nil), f.catalogue[start:end]...)}, nil
}

// fakeStore is an in-memory Store with the database's rules: validators keep their
// highest epoch, and a checkpoint is recorded once.
type fakeStore struct {
	validators  map[string]db.Validator
	checkpoints map[db.CheckpointCursor]db.EpochCheckpoint
	templates   map[string]db.TemplateRegistryEntry
	inserted    []db.CheckpointCursor // in insertion order
	insertCalls int

	upsertValidatorErr error
	maxEpochErr        error
	insertErr          error
	insertErrFor       map[db.CheckpointCursor]error // per checkpoint, after insertErr
	latestEpochsErr    error
	upsertTemplateErr  error
}

func newFakeStore() *fakeStore {
	return &fakeStore{
		validators:  map[string]db.Validator{},
		checkpoints: map[db.CheckpointCursor]db.EpochCheckpoint{},
		templates:   map[string]db.TemplateRegistryEntry{},
	}
}

func (f *fakeStore) UpsertValidator(_ context.Context, v db.Validator) error {
	if f.upsertValidatorErr != nil {
		return f.upsertValidatorErr
	}
	if old, ok := f.validators[v.PublicKey]; ok && old.LastSeenEpoch > v.LastSeenEpoch {
		return nil
	}
	f.validators[v.PublicKey] = v
	return nil
}

func (f *fakeStore) MaxValidatorEpoch(context.Context) (uint64, bool, error) {
	if f.maxEpochErr != nil {
		return 0, false, f.maxEpochErr
	}
	var (
		maxEpoch uint64
		ok       bool
	)
	for _, v := range f.validators {
		if !ok || v.LastSeenEpoch > maxEpoch {
			maxEpoch, ok = v.LastSeenEpoch, true
		}
	}
	return maxEpoch, ok, nil
}

func (f *fakeStore) InsertEpochCheckpoint(_ context.Context, c db.EpochCheckpoint) (bool, string, error) {
	f.insertCalls++
	if f.insertErr != nil {
		return false, "", f.insertErr
	}
	key := db.CheckpointCursor{Epoch: c.Epoch, ShardGroupStart: c.ShardGroupStart, ShardGroupEndInclusive: c.ShardGroupEndInclusive}
	if err := f.insertErrFor[key]; err != nil {
		return false, "", err
	}
	if old, ok := f.checkpoints[key]; ok {
		return false, old.CheckpointSHA256, nil
	}
	f.checkpoints[key] = c
	f.inserted = append(f.inserted, key)
	return true, c.CheckpointSHA256, nil
}

func (f *fakeStore) LatestCheckpointEpochsOfShards(_ context.Context, start, end uint32) (uint64, uint64, bool, error) {
	if f.latestEpochsErr != nil {
		return 0, 0, false, f.latestEpochsErr
	}
	var (
		lowest, highest uint64
		ok              bool
	)
	for shard := start; shard <= end; shard++ {
		var (
			latest uint64
			held   bool
		)
		for k := range f.checkpoints {
			if k.ShardGroupStart <= shard && shard <= k.ShardGroupEndInclusive && (!held || k.Epoch > latest) {
				latest, held = k.Epoch, true
			}
		}
		if !held {
			continue
		}
		if !ok || latest < lowest {
			lowest = latest
		}
		if !ok || latest > highest {
			highest = latest
		}
		ok = true
	}
	return lowest, highest, ok, nil
}

func (f *fakeStore) UpsertTemplateRegistryEntry(_ context.Context, t db.TemplateRegistryEntry) error {
	if f.upsertTemplateErr != nil {
		return f.upsertTemplateErr
	}
	f.templates[t.TemplateAddress] = t
	return nil
}

// record stores c as already recorded, with the hash of its bytes.
func (f *fakeStore) record(cs ...indexer.EpochCheckpointEntry) {
	for _, c := range cs {
		key := db.CheckpointCursor{Epoch: c.Epoch, ShardGroupStart: c.ShardGroup.Start, ShardGroupEndInclusive: c.ShardGroup.EndInclusive}
		f.checkpoints[key] = db.EpochCheckpoint{
			Epoch:                  c.Epoch,
			ShardGroupStart:        c.ShardGroup.Start,
			ShardGroupEndInclusive: c.ShardGroup.EndInclusive,
			CheckpointSHA256:       sha256Hex(c.Checkpoint),
		}
	}
}

// checkpointKeys names the checkpoints inserted through the Store, in insertion
// order, e.g. "1092:1-128".
func (f *fakeStore) checkpointKeys() []string {
	out := make([]string, len(f.inserted))
	for i, k := range f.inserted {
		out[i] = fmt.Sprintf("%d:%d-%d", k.Epoch, k.ShardGroupStart, k.ShardGroupEndInclusive)
	}
	return out
}

func (f *fakeStore) rows() int { return len(f.validators) + len(f.checkpoints) + len(f.templates) }

// hash32 is a 32-byte value whose every byte is b.
func hash32(b byte) indexer.Hash32 {
	var h indexer.Hash32
	for i := range h {
		h[i] = b
	}
	return h
}

func publicKey(b byte) indexer.PublicKey { return indexer.PublicKey(hash32(b)) }

func sampleValidators(epoch uint64) *indexer.ListValidatorsResponse {
	return &indexer.ListValidatorsResponse{
		Epoch: epoch,
		Validators: []indexer.ValidatorInfo{
			{PublicKey: publicKey(0x11), ShardGroup: indexer.ShardGroup{Start: 1, EndInclusive: 128}, StartEpoch: 10, VotePower: 1},
			{PublicKey: publicKey(0x22), ShardGroup: indexer.ShardGroup{Start: 129, EndInclusive: 256}, StartEpoch: 10, VotePower: 1},
		},
	}
}

// checkpoint is a checkpoint of epoch for shards start..end whose bytes name all
// three.
func checkpoint(epoch uint64, start, end uint32) indexer.EpochCheckpointEntry {
	return indexer.EpochCheckpointEntry{
		Epoch:      epoch,
		ShardGroup: indexer.ShardGroup{Start: start, EndInclusive: end},
		Checkpoint: []byte(fmt.Sprintf("cbor %d:%d-%d", epoch, start, end)),
	}
}

func sha256Hex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// sampleCatalogue is n entries with distinct addresses 1..n.
func sampleCatalogue(n int) []indexer.TemplateCatalogueItem {
	out := make([]indexer.TemplateCatalogueItem, n)
	for i := range out {
		var addr indexer.Hash32
		addr[30], addr[31] = byte((i+1)>>8), byte(i+1)
		out[i] = indexer.TemplateCatalogueItem{
			TemplateAddress: addr,
			TemplateName:    fmt.Sprintf("Template%d", i+1),
			AuthorPublicKey: publicKey(0xaa),
			BinaryHash:      hash32(byte(i + 1)),
			AtEpoch:         uint64(i + 1),
		}
	}
	return out
}

// healthyIndexer is a fake indexer with two validators at epoch 1093, two shard
// groups at epoch 1092 and three catalogue entries.
func healthyIndexer() *fakeIndexer {
	return &fakeIndexer{
		validators: sampleValidators(1093),
		latest:     []indexer.EpochCheckpointEntry{checkpoint(1092, 1, 128), checkpoint(1092, 129, 256)},
		catalogue:  sampleCatalogue(3),
	}
}

// captureLog sends the standard logger's output to a buffer for the rest of the test.
func captureLog(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	log.SetOutput(&buf)
	t.Cleanup(func() { log.SetOutput(os.Stderr) })
	return &buf
}

// TestBackfill_SyncsValidatorsCheckpointsAndCatalogue covers the one-shot path: a
// single Backfill records every validator, the latest checkpoint of each shard group
// and every catalogue entry (paginated across multiple pages).
func TestBackfill_SyncsValidatorsCheckpointsAndCatalogue(t *testing.T) {
	idx := healthyIndexer()
	idx.catalogue = sampleCatalogue(CatalogueBatchSize + 5) // forces 2 pages
	idx.catalogue[0].MetadataHash = indexer.MetadataHash{0xb9, 0xe1}
	store := newFakeStore()
	e := New(idx, store)

	if err := e.Backfill(context.Background()); err != nil {
		t.Fatalf("Backfill() error = %v", err)
	}

	if len(store.validators) != 2 {
		t.Errorf("len(validators) = %d, want 2", len(store.validators))
	}
	key := publicKey(0x11).String()
	if v := store.validators[key]; v.LastSeenEpoch != 1093 || v.ShardGroupStart != 1 || v.ShardGroupEndInclusive != 128 {
		t.Errorf("validator %s = %+v, want epoch 1093, shard group 1-128", key, v)
	}

	if got := strings.Join(store.checkpointKeys(), ","); got != "1092:1-128,1092:129-256" {
		t.Errorf("checkpoints = %s, want 1092:1-128 and 1092:129-256", got)
	}
	row := store.checkpoints[db.CheckpointCursor{Epoch: 1092, ShardGroupStart: 1, ShardGroupEndInclusive: 128}]
	if row.CheckpointSHA256 != sha256Hex(checkpoint(1092, 1, 128).Checkpoint) || row.NextEpochValidatorSetHash != nil {
		t.Errorf("checkpoint row = %+v, want the SHA-256 of the served bytes and no set hash", row)
	}
	if len(idx.listRequests) != 0 {
		t.Errorf("history requests = %d, want none with nothing recorded before", len(idx.listRequests))
	}

	if len(store.templates) != len(idx.catalogue) {
		t.Errorf("len(templates) = %d, want %d", len(store.templates), len(idx.catalogue))
	}
	if len(idx.catalogueAfters) != 2 {
		t.Errorf("catalogue requests = %d, want 2 (paginated)", len(idx.catalogueAfters))
	}
	first := idx.catalogue[0]
	tmpl := store.templates[first.TemplateAddress.String()]
	if tmpl.TemplateName != "Template1" || tmpl.AuthorPublicKey != publicKey(0xaa).String() ||
		tmpl.BinaryHash != hash32(1).String() || tmpl.AtEpoch != 1 || tmpl.MetadataHash == nil || *tmpl.MetadataHash != "b9e1" {
		t.Errorf("template row = %+v, want the entry's values in lower-case hex", tmpl)
	}
	if second := store.templates[idx.catalogue[1].TemplateAddress.String()]; second.MetadataHash != nil {
		t.Errorf("template without a metadata hash: MetadataHash = %q, want NULL", *second.MetadataHash)
	}
	if last := idx.catalogue[len(idx.catalogue)-1].TemplateAddress; e.catalogueCursor == nil || *e.catalogueCursor != last {
		t.Errorf("catalogueCursor = %v, want %s", e.catalogueCursor, last)
	}
}

// TestBackfill_EmptyIndexer: an indexer with no checkpoint and an empty catalogue
// records nothing and is not an error.
func TestBackfill_EmptyIndexer(t *testing.T) {
	idx := &fakeIndexer{validators: &indexer.ListValidatorsResponse{Epoch: 3}}
	store := newFakeStore()
	e := New(idx, store)

	if err := e.Backfill(context.Background()); err != nil {
		t.Fatalf("Backfill() error = %v", err)
	}
	if store.rows() != 0 {
		t.Errorf("recorded %d rows, want none", store.rows())
	}
	if e.catalogueCursor != nil {
		t.Errorf("catalogueCursor = %s, want nil", e.catalogueCursor)
	}
}

// TestBackfill_StepsRunIndependently: whichever step fails, the others still run and
// write, and Backfill returns the failure.
func TestBackfill_StepsRunIndependently(t *testing.T) {
	unavailable := &indexer.StatusError{StatusCode: http.StatusServiceUnavailable, Message: "syncing", FromIndexer: true}
	cases := map[string]struct {
		breakIt          func(*fakeIndexer, *fakeStore)
		wantV, wantC, wT int
	}{
		"validators fail":             {func(f *fakeIndexer, _ *fakeStore) { f.validatorsErr = unavailable }, 0, 2, 3},
		"checkpoints fail":            {func(f *fakeIndexer, _ *fakeStore) { f.latestErr = unavailable }, 2, 0, 3},
		"catalogue fails":             {func(f *fakeIndexer, _ *fakeStore) { f.catalogueErr = unavailable }, 2, 2, 0},
		"store fails for validators":  {func(_ *fakeIndexer, s *fakeStore) { s.upsertValidatorErr = errors.New("store boom") }, 0, 2, 3},
		"store fails for checkpoints": {func(_ *fakeIndexer, s *fakeStore) { s.insertErr = errors.New("store boom") }, 2, 0, 3},
		"store fails for templates":   {func(_ *fakeIndexer, s *fakeStore) { s.upsertTemplateErr = errors.New("store boom") }, 2, 2, 0},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			idx, store := healthyIndexer(), newFakeStore()
			tc.breakIt(idx, store)
			if err := New(idx, store).Backfill(context.Background()); err == nil {
				t.Fatal("Backfill() = nil, want the failed step's error")
			}
			if len(store.validators) != tc.wantV || len(store.checkpoints) != tc.wantC || len(store.templates) != tc.wT {
				t.Errorf("recorded %d validators, %d checkpoints, %d templates; want %d, %d, %d",
					len(store.validators), len(store.checkpoints), len(store.templates), tc.wantV, tc.wantC, tc.wT)
			}
		})
	}
}

// TestBackfill_JoinsEveryFailure: with every step failing, the error holds each
// failure, on one line.
func TestBackfill_JoinsEveryFailure(t *testing.T) {
	errV, errC, errT := errors.New("validators boom"), errors.New("checkpoints boom"), errors.New("catalogue boom")
	idx := &fakeIndexer{validatorsErr: errV, latestErr: errC, catalogueErr: errT}
	err := New(idx, newFakeStore()).Backfill(context.Background())
	for _, want := range []error{errV, errC, errT} {
		if !errors.Is(err, want) {
			t.Errorf("Backfill() error = %v, want it to wrap %v", err, want)
		}
	}
	if err != nil && strings.Contains(err.Error(), "\n") {
		t.Errorf("Backfill() error %q spans several lines", err)
	}
}

// TestSyncValidators_IndexerBehindRecordedEpochWritesNothing: an indexer more than one
// epoch behind the recorded epoch writes no validator; one epoch behind is fine.
func TestSyncValidators_IndexerBehindRecordedEpochWritesNothing(t *testing.T) {
	cases := []struct {
		served    uint64
		wantError bool
	}{
		{served: 1093},
		{served: 1094},
		{served: 1092},
		{served: 1091, wantError: true},
		{served: 0, wantError: true},
	}
	for _, tc := range cases {
		t.Run(fmt.Sprint(tc.served), func(t *testing.T) {
			store := newFakeStore()
			other := publicKey(0x33).String()
			store.validators[other] = db.Validator{PublicKey: other, LastSeenEpoch: 1093, ShardGroupStart: 1, ShardGroupEndInclusive: 256}
			idx := &fakeIndexer{validators: sampleValidators(tc.served)}

			err := New(idx, store).syncValidators(context.Background())
			if tc.wantError {
				if !errors.Is(err, ErrIndexerBehind) {
					t.Fatalf("syncValidators() error = %v, want ErrIndexerBehind", err)
				}
				for _, want := range []string{fmt.Sprintf("epoch %d,", tc.served), "epoch 1093 is recorded"} {
					if !strings.Contains(err.Error(), want) {
						t.Errorf("error %q does not name %q", err, want)
					}
				}
				if len(store.validators) != 1 {
					t.Errorf("validators = %d rows, want only the one recorded before", len(store.validators))
				}
				return
			}
			if err != nil {
				t.Fatalf("syncValidators() error = %v", err)
			}
			if len(store.validators) != 3 {
				t.Errorf("validators = %d rows, want 3", len(store.validators))
			}
		})
	}
}

// TestSyncValidators_StoreReadErrorWritesNothing: when the recorded epoch cannot be
// read, no validator is written.
func TestSyncValidators_StoreReadErrorWritesNothing(t *testing.T) {
	store := newFakeStore()
	store.maxEpochErr = errors.New("db down")
	err := New(&fakeIndexer{validators: sampleValidators(5)}, store).syncValidators(context.Background())
	if !errors.Is(err, store.maxEpochErr) || len(store.validators) != 0 {
		t.Errorf("syncValidators() = %v with %d rows, want the store error and no row", err, len(store.validators))
	}
}

// TestSyncCheckpoints_RecordsTheSetHash: a served next-epoch validator set hash is
// recorded in lower-case hex.
func TestSyncCheckpoints_RecordsTheSetHash(t *testing.T) {
	c := checkpoint(1091, 1, 128)
	set := indexer.ValidatorSetHash(hash32(0xcd))
	c.NextEpochValidatorSetHash = &set
	store := newFakeStore()
	if err := New(&fakeIndexer{latest: []indexer.EpochCheckpointEntry{c}}, store).syncCheckpoints(context.Background()); err != nil {
		t.Fatalf("syncCheckpoints() error = %v", err)
	}
	row := store.checkpoints[db.CheckpointCursor{Epoch: 1091, ShardGroupStart: 1, ShardGroupEndInclusive: 128}]
	if row.NextEpochValidatorSetHash == nil || *row.NextEpochValidatorSetHash != strings.Repeat("cd", 32) {
		t.Errorf("NextEpochValidatorSetHash = %v, want cd...cd", row.NextEpochValidatorSetHash)
	}
}

// TestSyncCheckpoints_EmptyCheckpointRefused: an empty checkpoint is never hashed or
// recorded; the other shard group still is.
func TestSyncCheckpoints_EmptyCheckpointRefused(t *testing.T) {
	empty := checkpoint(1092, 1, 128)
	empty.Checkpoint = []byte{}
	idx := &fakeIndexer{latest: []indexer.EpochCheckpointEntry{empty, checkpoint(1092, 129, 256)}}
	store := newFakeStore()

	err := New(idx, store).syncCheckpoints(context.Background())
	if err == nil || !strings.Contains(err.Error(), "epoch 1092 shard group 1-128: empty checkpoint") {
		t.Fatalf("syncCheckpoints() error = %v, want the empty checkpoint refused", err)
	}
	if got := strings.Join(store.checkpointKeys(), ","); got != "1092:129-256" {
		t.Errorf("checkpoints = %s, want only 1092:129-256", got)
	}
}

// TestSyncCheckpoints_DifferentHashIsAnError: a checkpoint served with other bytes
// than the ones recorded is ErrCheckpointChanged and the recorded one stays.
func TestSyncCheckpoints_DifferentHashIsAnError(t *testing.T) {
	store := newFakeStore()
	idx := healthyIndexer()
	e := New(idx, store)
	if err := e.syncCheckpoints(context.Background()); err != nil {
		t.Fatalf("first sync: %v", err)
	}
	key := db.CheckpointCursor{Epoch: 1092, ShardGroupStart: 129, ShardGroupEndInclusive: 256}
	before := store.checkpoints[key]

	idx.latest[1].Checkpoint = []byte("another network's checkpoint")
	err := e.syncCheckpoints(context.Background())
	if !errors.Is(err, ErrCheckpointChanged) {
		t.Fatalf("second sync: error = %v, want ErrCheckpointChanged", err)
	}
	for _, want := range []string{"epoch 1092 shard group 129-256", before.CheckpointSHA256, sha256Hex(idx.latest[1].Checkpoint)} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not name %q", err, want)
		}
	}
	if store.checkpoints[key] != before {
		t.Errorf("recorded checkpoint changed to %+v", store.checkpoints[key])
	}
}

// TestSyncCheckpoints_SameCheckpointAgainIsFine: the same checkpoint served again is
// not an error and records nothing new.
func TestSyncCheckpoints_SameCheckpointAgainIsFine(t *testing.T) {
	store := newFakeStore()
	e := New(healthyIndexer(), store)
	for i := range 2 {
		if err := e.syncCheckpoints(context.Background()); err != nil {
			t.Fatalf("sync %d: %v", i, err)
		}
	}
	if len(store.inserted) != 2 {
		t.Errorf("inserted %d checkpoints, want 2", len(store.inserted))
	}
}

// TestSyncCheckpoints_FillsTheGapSinceTheLastRecorded: with epoch 1090 recorded for
// shard 1 and 1093 for shard 129, and 1095 served for both groups, each shard's
// checkpoints since are read, one shard at a time, and recorded before 1095.
func TestSyncCheckpoints_FillsTheGapSinceTheLastRecorded(t *testing.T) {
	idx := &fakeIndexer{latest: []indexer.EpochCheckpointEntry{checkpoint(1095, 1, 128), checkpoint(1095, 129, 256)}}
	for epoch := uint64(1085); epoch <= 1095; epoch++ {
		idx.stored = append(idx.stored, checkpoint(epoch, 1, 128), checkpoint(epoch, 129, 256))
	}
	store := newFakeStore()
	store.record(checkpoint(1090, 1, 128), checkpoint(1093, 129, 256))

	if err := New(idx, store).syncCheckpoints(context.Background()); err != nil {
		t.Fatalf("syncCheckpoints() error = %v", err)
	}
	want := "1091:1-128,1092:1-128,1093:1-128,1094:1-128,1095:1-128,1094:129-256,1095:129-256"
	if got := strings.Join(store.checkpointKeys(), ","); got != want {
		t.Errorf("recorded %s, want %s", got, want)
	}
	wantHistoryRequests(t, idx, historyRequest{1, 1091}, historyRequest{129, 1094})
	row := store.checkpoints[db.CheckpointCursor{Epoch: 1092, ShardGroupStart: 1, ShardGroupEndInclusive: 128}]
	if row.CheckpointSHA256 != sha256Hex(checkpoint(1092, 1, 128).Checkpoint) {
		t.Errorf("1092:1-128 sha256 = %s, want the hash of its bytes", row.CheckpointSHA256)
	}
}

// TestSyncCheckpoints_HistoryAcrossASplit: before a split the shard's checkpoints are
// those of the larger group, and they are recorded as they are.
func TestSyncCheckpoints_HistoryAcrossASplit(t *testing.T) {
	idx := &fakeIndexer{
		latest: []indexer.EpochCheckpointEntry{checkpoint(1093, 1, 128), checkpoint(1093, 129, 256)},
		stored: []indexer.EpochCheckpointEntry{
			checkpoint(1090, 1, 256), checkpoint(1091, 1, 256),
			checkpoint(1092, 1, 128), checkpoint(1092, 129, 256),
			checkpoint(1093, 1, 128), checkpoint(1093, 129, 256),
		},
	}
	store := newFakeStore()
	store.record(checkpoint(1090, 1, 256))

	if err := New(idx, store).syncCheckpoints(context.Background()); err != nil {
		t.Fatalf("syncCheckpoints() error = %v", err)
	}
	want := "1091:1-256,1092:1-128,1093:1-128,1092:129-256,1093:129-256"
	if got := strings.Join(store.checkpointKeys(), ","); got != want {
		t.Errorf("recorded %s, want %s", got, want)
	}
}

// historyRequest is a GET /epoch-checkpoints request of the history: a shard's
// checkpoints from an epoch.
type historyRequest struct {
	shard uint32
	from  uint64
}

// wantHistoryRequests checks that the history asked for exactly want, in order, each
// for a page of CheckpointPageSize.
func wantHistoryRequests(t *testing.T, idx *fakeIndexer, want ...historyRequest) {
	t.Helper()
	got := make([]historyRequest, len(idx.listRequests))
	for i, r := range idx.listRequests {
		if r.Shard == nil || r.FromEpoch == nil || r.Limit == nil || *r.Limit != CheckpointPageSize || r.IncludeCommittees {
			t.Errorf("history request %d = %+v, want a shard's page of %d from an epoch", i, r, CheckpointPageSize)
			return
		}
		got[i] = historyRequest{*r.Shard, *r.FromEpoch}
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("history requests (shard, from) = %v, want %v", got, want)
	}
}

// mergedGroups is an indexer whose shard groups 1-128 and 129-256 made their
// checkpoints of epochs from to to and then merged: 1-256 made the checkpoint of
// epoch to+1, the latest. It returns the checkpoints in the order the explorer
// records them.
func mergedGroups(from, to uint64) (*fakeIndexer, []string) {
	idx := &fakeIndexer{latest: []indexer.EpochCheckpointEntry{checkpoint(to+1, 1, 256)}}
	var keys []string
	for epoch := from; epoch <= to; epoch++ {
		idx.stored = append(idx.stored, checkpoint(epoch, 1, 128), checkpoint(epoch, 129, 256))
		keys = append(keys, fmt.Sprintf("%d:1-128", epoch), fmt.Sprintf("%d:129-256", epoch))
	}
	idx.stored = append(idx.stored, checkpoint(to+1, 1, 256))
	return idx, append(keys, fmt.Sprintf("%d:1-256", to+1))
}

// TestSyncCheckpoints_HistoryAcrossAMerge: shard groups 1-128 and 129-256 are recorded
// at epoch 10, and the indexer's latest checkpoint is 1-256's of epoch 21, after they
// merged. The checkpoints of both groups in epochs 11 to 20 are recorded, in
// ascending epochs, before 1-256's, though no shard group the indexer serves now
// starts at shard 129: the shard after 1-128 is read too.
func TestSyncCheckpoints_HistoryAcrossAMerge(t *testing.T) {
	idx, want := mergedGroups(11, 20)
	store := newFakeStore()
	store.record(checkpoint(10, 1, 128), checkpoint(10, 129, 256))

	if err := New(idx, store).syncCheckpoints(context.Background()); err != nil {
		t.Fatalf("syncCheckpoints() error = %v", err)
	}
	if got := strings.Join(store.checkpointKeys(), ","); got != strings.Join(want, ",") {
		t.Errorf("recorded %s, want %s", got, strings.Join(want, ","))
	}
	wantHistoryRequests(t, idx, historyRequest{1, 11}, historyRequest{129, 11})
}

// TestSyncCheckpoints_HistoryOfASplitUndoneInTheGap: shard group 1-256 split at epoch
// 13 and merged again at 17, all while the explorer did not run. Shard 129 is read
// from epoch 13, the first in which a shard group read ends before it, and a
// checkpoint both shards' pages hold is written once.
func TestSyncCheckpoints_HistoryOfASplitUndoneInTheGap(t *testing.T) {
	idx := &fakeIndexer{latest: []indexer.EpochCheckpointEntry{checkpoint(21, 1, 256)}}
	var want []string
	for epoch := uint64(11); epoch <= 21; epoch++ {
		if epoch >= 13 && epoch <= 16 {
			idx.stored = append(idx.stored, checkpoint(epoch, 1, 128), checkpoint(epoch, 129, 256))
			want = append(want, fmt.Sprintf("%d:1-128", epoch), fmt.Sprintf("%d:129-256", epoch))
			continue
		}
		idx.stored = append(idx.stored, checkpoint(epoch, 1, 256))
		want = append(want, fmt.Sprintf("%d:1-256", epoch))
	}
	store := newFakeStore()
	store.record(checkpoint(10, 1, 256))

	if err := New(idx, store).syncCheckpoints(context.Background()); err != nil {
		t.Fatalf("syncCheckpoints() error = %v", err)
	}
	if got := strings.Join(store.checkpointKeys(), ","); got != strings.Join(want, ",") {
		t.Errorf("recorded %s, want %s", got, strings.Join(want, ","))
	}
	wantHistoryRequests(t, idx, historyRequest{1, 11}, historyRequest{129, 13})
	if store.insertCalls != len(want) {
		t.Errorf("%d inserts for %d checkpoints: one that two pages hold was written twice", store.insertCalls, len(want))
	}
}

// TestSyncCheckpoints_HistoryFromTheOldestShard: the history of a shard group starts
// after the oldest of its shards' latest recorded checkpoints. 129-256 was recorded
// up to epoch 15 only, though 1-128 was up to 20, when they merged at 21.
func TestSyncCheckpoints_HistoryFromTheOldestShard(t *testing.T) {
	idx, _ := mergedGroups(11, 20)
	store := newFakeStore()
	for epoch := uint64(11); epoch <= 20; epoch++ {
		store.record(checkpoint(epoch, 1, 128))
		if epoch <= 15 {
			store.record(checkpoint(epoch, 129, 256))
		}
	}

	if err := New(idx, store).syncCheckpoints(context.Background()); err != nil {
		t.Fatalf("syncCheckpoints() error = %v", err)
	}
	want := "16:129-256,17:129-256,18:129-256,19:129-256,20:129-256,21:1-256"
	if got := strings.Join(store.checkpointKeys(), ","); got != want {
		t.Errorf("recorded %s, want %s", got, want)
	}
	wantHistoryRequests(t, idx, historyRequest{1, 16}, historyRequest{129, 16})
}

// TestSyncCheckpoints_HistoryErrorOfAnotherShardWritesNothingOfItsWindow: a page of
// the shard after a shard group that the indexer fails to answer is a failure, not an
// epoch without checkpoints. Nothing of its window is recorded, nor the latest
// checkpoint, and the next pass records it all.
func TestSyncCheckpoints_HistoryErrorOfAnotherShardWritesNothingOfItsWindow(t *testing.T) {
	idx, want := mergedGroups(11, 20)
	down := true
	idx.listHook = func(req indexer.ListEpochCheckpointsRequest) (*indexer.ListEpochCheckpointsResponse, error) {
		if down && *req.Shard == 129 {
			return nil, &indexer.StatusError{StatusCode: http.StatusServiceUnavailable, Message: "busy"}
		}
		return idx.storedPage(req)
	}
	store := newFakeStore()
	store.record(checkpoint(10, 1, 128), checkpoint(10, 129, 256))
	e := New(idx, store)

	err := e.syncCheckpoints(context.Background())
	var status *indexer.StatusError
	if !errors.As(err, &status) || !strings.Contains(err.Error(), "shard group 1-256: shard 129 from epoch 11") {
		t.Fatalf("syncCheckpoints() error = %v, want the failed request of shard 129", err)
	}
	if len(store.inserted) != 0 {
		t.Fatalf("recorded %v, want nothing", store.checkpointKeys())
	}

	down = false
	if err := e.syncCheckpoints(context.Background()); err != nil {
		t.Fatalf("syncCheckpoints() [2] error = %v", err)
	}
	if got := strings.Join(store.checkpointKeys(), ","); got != strings.Join(want, ",") {
		t.Errorf("recorded %s, want %s", got, strings.Join(want, ","))
	}
}

// TestSyncCheckpoints_TwoCheckpointsOfOneShardGroupInAWindow: two pages that hold other
// bytes for the same epoch and shard group are an answer the explorer does not
// record: nothing of the window is written.
func TestSyncCheckpoints_TwoCheckpointsOfOneShardGroupInAWindow(t *testing.T) {
	idx := &fakeIndexer{
		latest: []indexer.EpochCheckpointEntry{checkpoint(14, 1, 256)},
		stored: []indexer.EpochCheckpointEntry{
			checkpoint(11, 1, 128), checkpoint(11, 129, 256),
			checkpoint(12, 1, 256), checkpoint(13, 1, 256), checkpoint(14, 1, 256),
		},
	}
	idx.listHook = func(req indexer.ListEpochCheckpointsRequest) (*indexer.ListEpochCheckpointsResponse, error) {
		resp, err := idx.storedPage(req)
		if err == nil && *req.Shard == 129 {
			for i, c := range resp.Checkpoints {
				if c.Epoch == 12 {
					resp.Checkpoints[i].Checkpoint = []byte("other bytes")
				}
			}
		}
		return resp, err
	}
	store := newFakeStore()
	store.record(checkpoint(10, 1, 256))

	err := New(idx, store).syncCheckpoints(context.Background())
	if err == nil || !strings.Contains(err.Error(), "two checkpoints of epoch 12 shard group 1-256") {
		t.Fatalf("syncCheckpoints() error = %v, want the two checkpoints refused", err)
	}
	if len(store.inserted) != 0 {
		t.Errorf("recorded %v, want nothing", store.checkpointKeys())
	}
}

// TestSyncCheckpoints_HistoryPagesPerPassAreBounded: a long gap across a merge reads
// at most MaxCheckpointPagesPerGroup pages a pass, two a window here, and takes
// several passes; the latest checkpoint comes last.
func TestSyncCheckpoints_HistoryPagesPerPassAreBounded(t *testing.T) {
	const first, merged = 100, 100 + CheckpointPageSize*MaxCheckpointPagesPerGroup + 50
	idx, want := mergedGroups(first+1, merged-1)
	store := newFakeStore()
	store.record(checkpoint(first, 1, 128), checkpoint(first, 129, 256))
	logs := captureLog(t)
	e := New(idx, store)

	for pass := 1; pass <= 3; pass++ {
		idx.listRequests = nil
		if err := e.syncCheckpoints(context.Background()); err != nil {
			t.Fatalf("pass %d: %v", pass, err)
		}
		if n := len(idx.listRequests); n > MaxCheckpointPagesPerGroup {
			t.Errorf("pass %d read %d pages, want at most %d", pass, n, MaxCheckpointPagesPerGroup)
		}
		if pass == 1 {
			if got, want := len(store.inserted), CheckpointPageSize*MaxCheckpointPagesPerGroup; got != want {
				t.Errorf("pass 1 recorded %d checkpoints, want %d", got, want)
			}
			// Two pages a window: five windows of CheckpointPageSize epochs.
			msg := fmt.Sprintf("shard group 1-256: recorded history up to epoch %d of %d; the next pass goes on",
				first+MaxCheckpointPagesPerGroup/2*CheckpointPageSize, merged)
			if !strings.Contains(logs.String(), msg) {
				t.Errorf("log %q does not say %q", logs, msg)
			}
		}
	}
	if got := strings.Join(store.checkpointKeys(), ","); got != strings.Join(want, ",") {
		t.Errorf("after three passes recorded %d checkpoints, want %d in ascending epochs", len(store.inserted), len(want))
	}
}

// TestSyncCheckpoints_RefusesAShardGroupThatIsNotOne: a latest checkpoint whose shard
// group is no range of shards is refused, and nothing is asked or written for it.
func TestSyncCheckpoints_RefusesAShardGroupThatIsNotOne(t *testing.T) {
	for _, group := range []indexer.ShardGroup{{Start: 129, EndInclusive: 128}, {Start: 1, EndInclusive: 257}} {
		bad := checkpoint(21, group.Start, group.EndInclusive)
		idx := &fakeIndexer{latest: []indexer.EpochCheckpointEntry{bad}}
		store := newFakeStore()
		store.record(checkpoint(10, 1, 256))

		err := New(idx, store).syncCheckpoints(context.Background())
		if err == nil || !strings.Contains(err.Error(), "shard group "+group.String()+", which is not a range of shards") {
			t.Errorf("shard group %s: syncCheckpoints() error = %v, want it refused", group, err)
		}
		if len(store.inserted) != 0 || len(idx.listRequests) != 0 {
			t.Errorf("shard group %s: recorded %v after %d history requests, want nothing", group, store.checkpointKeys(), len(idx.listRequests))
		}
	}
}

// TestSyncCheckpoints_NoHistoryForTheNextEpoch: the epoch right after the recorded one
// needs no history request.
func TestSyncCheckpoints_NoHistoryForTheNextEpoch(t *testing.T) {
	store := newFakeStore()
	idx := healthyIndexer()
	e := New(idx, store)
	if err := e.syncCheckpoints(context.Background()); err != nil {
		t.Fatal(err)
	}
	idx.latest = []indexer.EpochCheckpointEntry{checkpoint(1093, 1, 128), checkpoint(1093, 129, 256)}
	if err := e.syncCheckpoints(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(idx.listRequests) != 0 || len(store.inserted) != 4 {
		t.Errorf("history requests = %d, inserted = %v; want none and 4 checkpoints", len(idx.listRequests), store.checkpointKeys())
	}
}

// TestSyncCheckpoints_LongGapTakesSeveralPasses: a gap of more than
// MaxCheckpointPagesPerGroup pages is filled over several passes, and the latest
// checkpoint is recorded only once the gap before it is.
func TestSyncCheckpoints_LongGapTakesSeveralPasses(t *testing.T) {
	const first, latest = 100, 100 + CheckpointPageSize*MaxCheckpointPagesPerGroup + 50
	idx := &fakeIndexer{latest: []indexer.EpochCheckpointEntry{checkpoint(latest, 1, 256)}}
	for epoch := uint64(first); epoch <= latest; epoch++ {
		idx.stored = append(idx.stored, checkpoint(epoch, 1, 256))
	}
	store := newFakeStore()
	store.record(checkpoint(first, 1, 256))
	logs := captureLog(t)
	e := New(idx, store)

	if err := e.syncCheckpoints(context.Background()); err != nil {
		t.Fatalf("first pass: %v", err)
	}
	if got := len(store.inserted); got != CheckpointPageSize*MaxCheckpointPagesPerGroup {
		t.Fatalf("first pass recorded %d checkpoints, want %d", got, CheckpointPageSize*MaxCheckpointPagesPerGroup)
	}
	if _, ok := store.checkpoints[db.CheckpointCursor{Epoch: latest, ShardGroupStart: 1, ShardGroupEndInclusive: 256}]; ok {
		t.Fatal("the latest checkpoint was recorded before the gap before it")
	}
	if !strings.Contains(logs.String(), "the next pass goes on") {
		t.Errorf("log %q does not say the next pass goes on", logs)
	}

	if err := e.syncCheckpoints(context.Background()); err != nil {
		t.Fatalf("second pass: %v", err)
	}
	if got, want := len(store.checkpoints), latest-first+1; got != want {
		t.Errorf("after two passes %d checkpoints are recorded, want every epoch %d..%d (%d)", got, first, latest, want)
	}
}

// TestSyncCheckpoints_HistoryErrorRecordsNotTheLatest: when the history cannot be read,
// the latest checkpoint is not recorded either, so the next pass fills the gap.
func TestSyncCheckpoints_HistoryErrorRecordsNotTheLatest(t *testing.T) {
	idx := &fakeIndexer{
		latest:  []indexer.EpochCheckpointEntry{checkpoint(1095, 1, 256)},
		listErr: &indexer.StatusError{StatusCode: http.StatusTooManyRequests, Message: "rate limited"},
	}
	store := newFakeStore()
	store.record(checkpoint(1090, 1, 256))

	err := New(idx, store).syncCheckpoints(context.Background())
	if err == nil || !strings.Contains(err.Error(), "shard 1 from epoch 1091") {
		t.Fatalf("syncCheckpoints() error = %v, want the history request's error", err)
	}
	if len(store.inserted) != 0 {
		t.Errorf("recorded %v, want nothing", store.checkpointKeys())
	}
}

// A history checkpoint the store fails to record leaves the gap open: the latest
// checkpoint is not recorded after it, and the next pass goes on from the last one
// recorded.
func TestSyncCheckpoints_HistoryWriteErrorRecordsNotTheLatest(t *testing.T) {
	idx := &fakeIndexer{latest: []indexer.EpochCheckpointEntry{checkpoint(1094, 1, 256)}}
	for epoch := uint64(1091); epoch <= 1094; epoch++ {
		idx.stored = append(idx.stored, checkpoint(epoch, 1, 256))
	}
	store := newFakeStore()
	store.record(checkpoint(1090, 1, 256))
	boom := errors.New("store boom")
	store.insertErrFor = map[db.CheckpointCursor]error{{Epoch: 1092, ShardGroupStart: 1, ShardGroupEndInclusive: 256}: boom}
	e := New(idx, store)

	if err := e.syncCheckpoints(context.Background()); !errors.Is(err, boom) {
		t.Fatalf("syncCheckpoints() error = %v, want the store's", err)
	}
	if got := strings.Join(store.checkpointKeys(), ","); got != "1091:1-256" {
		t.Fatalf("recorded %s, want only 1091:1-256: nothing after the checkpoint that failed", got)
	}

	store.insertErrFor = nil
	if err := e.syncCheckpoints(context.Background()); err != nil {
		t.Fatalf("syncCheckpoints() [2] error = %v", err)
	}
	if got, want := strings.Join(store.checkpointKeys(), ","), "1091:1-256,1092:1-256,1093:1-256,1094:1-256"; got != want {
		t.Errorf("recorded %s, want %s", got, want)
	}
}

// The history ends before the latest checkpoint's epoch, even when the indexer holds
// a newer checkpoint than the latest it served a moment before: the next pass
// records that one.
func TestSyncCheckpoints_HistoryStopsAtTheLatest(t *testing.T) {
	idx := &fakeIndexer{latest: []indexer.EpochCheckpointEntry{checkpoint(1093, 1, 256)}}
	for epoch := uint64(1091); epoch <= 1094; epoch++ {
		idx.stored = append(idx.stored, checkpoint(epoch, 1, 256))
	}
	store := newFakeStore()
	store.record(checkpoint(1090, 1, 256))

	if err := New(idx, store).syncCheckpoints(context.Background()); err != nil {
		t.Fatalf("syncCheckpoints() error = %v", err)
	}
	if got, want := strings.Join(store.checkpointKeys(), ","), "1091:1-256,1092:1-256,1093:1-256"; got != want {
		t.Errorf("recorded %s, want %s", got, want)
	}
}

// A short history page is the end of what the indexer holds for the shard: the
// explorer asks for no further page, and records the latest checkpoint.
func TestSyncCheckpoints_ShortHistoryPageEndsTheHistory(t *testing.T) {
	idx := &fakeIndexer{
		latest: []indexer.EpochCheckpointEntry{checkpoint(1095, 1, 256)},
		stored: []indexer.EpochCheckpointEntry{checkpoint(1091, 1, 256), checkpoint(1092, 1, 256)},
	}
	store := newFakeStore()
	store.record(checkpoint(1090, 1, 256))

	if err := New(idx, store).syncCheckpoints(context.Background()); err != nil {
		t.Fatalf("syncCheckpoints() error = %v", err)
	}
	if got, want := strings.Join(store.checkpointKeys(), ","), "1091:1-256,1092:1-256,1095:1-256"; got != want {
		t.Errorf("recorded %s, want %s", got, want)
	}
	if len(idx.listRequests) != 1 {
		t.Errorf("history requests = %d, want 1", len(idx.listRequests))
	}
}

// A store that cannot say what it holds for a group's shards writes nothing for the
// group: read as "nothing recorded", the error would record the latest checkpoint
// without the history before it, and close the gap for good.
func TestSyncCheckpoints_StoreReadErrorWritesNothing(t *testing.T) {
	idx := &fakeIndexer{latest: []indexer.EpochCheckpointEntry{checkpoint(1095, 1, 128), checkpoint(1095, 129, 256)}}
	store := newFakeStore()
	boom := errors.New("store read boom")
	store.latestEpochsErr = boom

	err := New(idx, store).syncCheckpoints(context.Background())
	if !errors.Is(err, boom) {
		t.Fatalf("syncCheckpoints() error = %v, want the store's", err)
	}
	for _, group := range []string{"1-128", "129-256"} {
		if !strings.Contains(err.Error(), "shard group "+group) {
			t.Errorf("error %q does not name shard group %s", err, group)
		}
	}
	if len(store.inserted) != 0 || len(idx.listRequests) != 0 {
		t.Errorf("recorded %v after %d history requests, want nothing", store.checkpointKeys(), len(idx.listRequests))
	}
}

// TestSyncCheckpoints_RefusesAHistoryPageOutOfOrder: a history page whose checkpoints
// are not the shard's next ones, in ascending epochs, is refused, and nothing of its
// window is recorded.
func TestSyncCheckpoints_RefusesAHistoryPageOutOfOrder(t *testing.T) {
	over := make([]indexer.EpochCheckpointEntry, CheckpointPageSize+1)
	for i := range over {
		over[i] = checkpoint(uint64(1091+i), 1, 256)
	}
	cases := map[string][]indexer.EpochCheckpointEntry{
		"before from_epoch":        {checkpoint(1089, 1, 256)},
		"descending":               {checkpoint(1092, 1, 256), checkpoint(1091, 1, 256)},
		"twice the same epoch":     {checkpoint(1091, 1, 128), checkpoint(1091, 1, 256)},
		"group without the shard":  {checkpoint(1091, 129, 256)},
		"more than the page limit": over,
	}
	for name, page := range cases {
		t.Run(name, func(t *testing.T) {
			idx := &fakeIndexer{
				latest: []indexer.EpochCheckpointEntry{checkpoint(1095, 1, 256)},
				listHook: func(indexer.ListEpochCheckpointsRequest) (*indexer.ListEpochCheckpointsResponse, error) {
					return &indexer.ListEpochCheckpointsResponse{Checkpoints: page}, nil
				},
			}
			store := newFakeStore()
			store.record(checkpoint(1090, 1, 256))

			if err := New(idx, store).syncCheckpoints(context.Background()); err == nil {
				t.Fatal("syncCheckpoints() = nil, want the page refused")
			}
			for _, k := range store.checkpointKeys() {
				if k == "1095:1-256" {
					t.Errorf("the latest checkpoint was recorded after a refused history page")
				}
			}
		})
	}
}

// TestSyncCheckpoints_IndexerBehindWritesNothingForTheGroup: a shard group whose
// latest checkpoint is more than one epoch behind the recorded one writes nothing;
// the other group, one epoch behind, is still recorded.
func TestSyncCheckpoints_IndexerBehindWritesNothingForTheGroup(t *testing.T) {
	store := newFakeStore()
	store.record(checkpoint(1092, 1, 128), checkpoint(1092, 129, 256))
	idx := &fakeIndexer{latest: []indexer.EpochCheckpointEntry{checkpoint(5, 1, 128), checkpoint(1091, 129, 256)}}

	err := New(idx, store).syncCheckpoints(context.Background())
	if !errors.Is(err, ErrIndexerBehind) {
		t.Fatalf("syncCheckpoints() error = %v, want ErrIndexerBehind", err)
	}
	if !strings.Contains(err.Error(), "shard group 1-128 is of epoch 5, and epoch 1092 is recorded") {
		t.Errorf("error %q does not name the group and both epochs", err)
	}
	if got := strings.Join(store.checkpointKeys(), ","); got != "1091:129-256" {
		t.Errorf("recorded %s, want only 1091:129-256", got)
	}
}

// TestSyncCheckpoints_IndexerBehindAnyShardOfTheGroup: the latest checkpoint of a
// shard group is compared with the latest recorded for each of its shards, not only
// for its first: 129-256 is recorded at epoch 1092, so 1-256's latest of epoch 1085
// is from an indexer behind it, though shard 1 is recorded only up to 1080.
func TestSyncCheckpoints_IndexerBehindAnyShardOfTheGroup(t *testing.T) {
	idx, _ := mergedGroups(1081, 1084)
	store := newFakeStore()
	store.record(checkpoint(1080, 1, 128), checkpoint(1092, 129, 256))

	err := New(idx, store).syncCheckpoints(context.Background())
	if !errors.Is(err, ErrIndexerBehind) {
		t.Fatalf("syncCheckpoints() error = %v, want ErrIndexerBehind", err)
	}
	if !strings.Contains(err.Error(), "shard group 1-256 is of epoch 1085, and epoch 1092 is recorded") {
		t.Errorf("error %q does not name the group and both epochs", err)
	}
	if len(store.inserted) != 0 || len(idx.listRequests) != 0 {
		t.Errorf("recorded %v after %d history requests, want nothing", store.checkpointKeys(), len(idx.listRequests))
	}
}

// TestSyncCheckpoints_StoreErrorIsReturned: a failed insert is the step's error.
func TestSyncCheckpoints_StoreErrorIsReturned(t *testing.T) {
	store := newFakeStore()
	store.insertErr = errors.New("insert boom")
	err := New(healthyIndexer(), store).syncCheckpoints(context.Background())
	if !errors.Is(err, store.insertErr) {
		t.Errorf("syncCheckpoints() error = %v, want the insert error", err)
	}
}

// TestFollow_PollsUntilContextCancelled confirms Follow ticks at least twice within a
// bounded window and then returns cleanly once ctx is cancelled.
func TestFollow_PollsUntilContextCancelled(t *testing.T) {
	idx := healthyIndexer()
	e := New(idx, newFakeStore())

	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
	defer cancel()

	err := e.Follow(ctx, 5*time.Millisecond)
	if err == nil || ctx.Err() == nil {
		t.Fatalf("Follow() error = %v, ctx.Err() = %v, want a context-cancellation error", err, ctx.Err())
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	if idx.validatorCalls < 2 || idx.latestCalls < 2 {
		t.Errorf("validator calls = %d, checkpoint calls = %d, want >= 2 each", idx.validatorCalls, idx.latestCalls)
	}
}

// TestFollow_OnlyFetchesNewCatalogueEntriesAcrossTicks confirms Follow's cursor
// advances between passes, so a steady catalogue is read from the cursor after the
// first pass, not walked whole each time.
func TestFollow_OnlyFetchesNewCatalogueEntriesAcrossTicks(t *testing.T) {
	idx := healthyIndexer()
	store := newFakeStore()
	e := New(idx, store)

	if err := e.pollOnce(context.Background()); err != nil {
		t.Fatalf("pollOnce() [1] error = %v", err)
	}
	if len(store.templates) != 3 {
		t.Fatalf("len(templates) after first poll = %d, want 3", len(store.templates))
	}
	third := idx.catalogue[2].TemplateAddress
	if e.catalogueCursor == nil || *e.catalogueCursor != third {
		t.Fatalf("catalogueCursor = %v, want %s", e.catalogueCursor, third)
	}

	if err := e.pollOnce(context.Background()); err != nil {
		t.Fatalf("pollOnce() [2] error = %v", err)
	}
	if after := idx.catalogueAfters[len(idx.catalogueAfters)-1]; after == nil || *after != third {
		t.Errorf("second pass asked after %v, want %s", after, third)
	}

	idx.catalogue = append(idx.catalogue, sampleCatalogue(4)[3])
	if err := e.pollOnce(context.Background()); err != nil {
		t.Fatalf("pollOnce() [3] error = %v", err)
	}
	if len(store.templates) != 4 {
		t.Fatalf("len(templates) after third poll = %d, want 4", len(store.templates))
	}
	if fourth := idx.catalogue[3].TemplateAddress; *e.catalogueCursor != fourth {
		t.Errorf("catalogueCursor = %s, want %s", e.catalogueCursor, fourth)
	}
}

// TestFollow_CatalogueCursorResetsAfterError: the indexer was replaced and does not
// hold the cursor's entry (HTTP 500 for as long as it is asked); the next pass walks
// from the beginning.
// Backfill reads the whole catalogue even on an Explorer whose Follow passes moved
// the cursor.
func TestBackfill_WalksTheWholeCatalogueAfterFollowPasses(t *testing.T) {
	idx := healthyIndexer()
	e := New(idx, newFakeStore())
	if err := e.pollOnce(context.Background()); err != nil {
		t.Fatalf("pollOnce() error = %v", err)
	}
	if e.catalogueCursor == nil {
		t.Fatal("catalogueCursor = nil after a pass, want the last entry")
	}

	if err := e.Backfill(context.Background()); err != nil {
		t.Fatalf("Backfill() error = %v", err)
	}
	if after := idx.catalogueAfters[len(idx.catalogueAfters)-1]; after != nil {
		t.Errorf("Backfill asked after %s, want the catalogue from the beginning", after)
	}
}

func TestFollow_CatalogueCursorResetsAfterError(t *testing.T) {
	idx := healthyIndexer()
	store := newFakeStore()
	e := New(idx, store)
	if err := e.pollOnce(context.Background()); err != nil {
		t.Fatal(err)
	}

	idx.catalogue = sampleCatalogue(5)[3:] // another indexer: entries 4 and 5 only
	err := e.pollOnce(context.Background())
	var status *indexer.StatusError
	if !errors.As(err, &status) || status.StatusCode != http.StatusInternalServerError {
		t.Fatalf("pollOnce() after the switch: error = %v, want the 500", err)
	}
	if e.catalogueCursor != nil {
		t.Fatalf("catalogueCursor = %s after an error, want nil", e.catalogueCursor)
	}

	if err := e.pollOnce(context.Background()); err != nil {
		t.Fatalf("pollOnce() after the reset: %v", err)
	}
	afters := idx.catalogueAfters
	if afters[len(afters)-1] != nil {
		t.Errorf("the pass after the error asked after %s, want from the beginning", afters[len(afters)-1])
	}
	if len(store.templates) != 5 {
		t.Errorf("len(templates) = %d, want 5", len(store.templates))
	}
}

// TestFollow_PeriodicFullRewalk: the whole catalogue is read again every
// CatalogueRewalkEvery passes, so an entry the indexer changed in place is seen.
func TestFollow_PeriodicFullRewalk(t *testing.T) {
	idx := healthyIndexer()
	store := newFakeStore()
	e := New(idx, store)
	addr := idx.catalogue[0].TemplateAddress.String()

	var whole []int
	for pass := range 2*CatalogueRewalkEvery + 1 {
		if pass == 1 {
			idx.catalogue[0].TemplateName = "Renamed in place"
		}
		before := len(idx.catalogueAfters)
		if err := e.pollOnce(context.Background()); err != nil {
			t.Fatalf("pass %d: %v", pass, err)
		}
		if idx.catalogueAfters[before] == nil {
			whole = append(whole, pass)
		}
		renamed := store.templates[addr].TemplateName == "Renamed in place"
		if wantRenamed := pass >= CatalogueRewalkEvery; renamed != wantRenamed {
			t.Errorf("after pass %d the renamed entry is recorded = %v, want %v", pass, renamed, wantRenamed)
		}
	}
	want := []int{0, CatalogueRewalkEvery, 2 * CatalogueRewalkEvery}
	if fmt.Sprint(whole) != fmt.Sprint(want) {
		t.Errorf("whole walks on passes %v, want %v", whole, want)
	}
}

// TestWalkTemplateCatalogue_RefusesAnIndexerThatIgnoresTheCursor: an indexer that
// answers the cursor's own entry again (it ignores "after") ends the walk with an
// error instead of looping.
func TestWalkTemplateCatalogue_RefusesAnIndexerThatIgnoresTheCursor(t *testing.T) {
	full := sampleCatalogue(CatalogueBatchSize)
	idx := &fakeIndexer{catalogueHook: func(indexer.ListTemplateCatalogueRequest) (*indexer.ListTemplateCatalogueResponse, error) {
		return &indexer.ListTemplateCatalogueResponse{Entries: full}, nil
	}}
	_, _, err := New(idx, newFakeStore()).walkTemplateCatalogue(context.Background(), nil)
	if err == nil || !strings.Contains(err.Error(), "among the entries after it") {
		t.Fatalf("walkTemplateCatalogue() error = %v, want the repeated entry refused", err)
	}
	if len(idx.catalogueAfters) != 2 {
		t.Errorf("catalogue requests = %d, want 2", len(idx.catalogueAfters))
	}
}

// TestWalkTemplateCatalogue_RefusesAnOversizePage: more entries than asked for is not
// an answer the walk can trust.
func TestWalkTemplateCatalogue_RefusesAnOversizePage(t *testing.T) {
	idx := &fakeIndexer{catalogueHook: func(indexer.ListTemplateCatalogueRequest) (*indexer.ListTemplateCatalogueResponse, error) {
		return &indexer.ListTemplateCatalogueResponse{Entries: sampleCatalogue(CatalogueBatchSize + 1)}, nil
	}}
	store := newFakeStore()
	_, _, err := New(idx, store).walkTemplateCatalogue(context.Background(), nil)
	if err == nil || len(store.templates) != 0 {
		t.Fatalf("walkTemplateCatalogue() = %v with %d rows, want an error and no row", err, len(store.templates))
	}
}

// TestWalkTemplateCatalogue_StopsAfterMaxPages: an indexer that keeps answering new
// full pages stops the walk at MaxCataloguePages.
func TestWalkTemplateCatalogue_StopsAfterMaxPages(t *testing.T) {
	page := 0
	idx := &fakeIndexer{catalogueHook: func(indexer.ListTemplateCatalogueRequest) (*indexer.ListTemplateCatalogueResponse, error) {
		page++
		entries := sampleCatalogue(CatalogueBatchSize)
		for i := range entries {
			entries[i].TemplateAddress[0], entries[i].TemplateAddress[1] = byte(page>>8), byte(page)
		}
		return &indexer.ListTemplateCatalogueResponse{Entries: entries}, nil
	}}
	_, _, err := New(idx, discardStore{}).walkTemplateCatalogue(context.Background(), nil)
	if err == nil || !strings.Contains(err.Error(), fmt.Sprintf("no end after %d pages", MaxCataloguePages)) {
		t.Fatalf("walkTemplateCatalogue() error = %v, want it stopped", err)
	}
	if page != MaxCataloguePages {
		t.Errorf("pages read = %d, want %d", page, MaxCataloguePages)
	}
}

// discardStore records nothing.
type discardStore struct{ Store }

func (discardStore) UpsertTemplateRegistryEntry(context.Context, db.TemplateRegistryEntry) error {
	return nil
}

// fakeGate is a NetworkGate whose answer the test sets.
type fakeGate struct {
	err   error
	calls int
}

func (g *fakeGate) Recheck(context.Context) error {
	g.calls++
	return g.err
}

// TestFollow_GateFailureWritesNothing: a retryable gate failure skips the pass, writing
// nothing, and Follow goes on.
func TestFollow_GateFailureWritesNothing(t *testing.T) {
	idx := healthyIndexer()
	store := newFakeStore()
	gate := &fakeGate{err: &indexer.StatusError{StatusCode: http.StatusServiceUnavailable}}
	e := New(idx, store)
	e.Gate = gate
	logs := captureLog(t)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if err := e.Follow(ctx, 5*time.Millisecond); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Follow() = %v, want it to run until the context ends", err)
	}
	if gate.calls < 2 {
		t.Errorf("gate asked %d times, want every pass", gate.calls)
	}
	idx.mu.Lock()
	calls := idx.validatorCalls + idx.latestCalls + len(idx.catalogueAfters)
	idx.mu.Unlock()
	if calls != 0 || store.rows() != 0 {
		t.Errorf("indexer calls = %d, rows = %d; want none while the gate fails", calls, store.rows())
	}
	if !strings.Contains(logs.String(), "explorer: pass skipped, nothing written") {
		t.Errorf("log %q does not say the pass was skipped", logs)
	}
}

// TestFollow_StopsWhenTheGateFailsForGood: an indexer of another network ends Follow
// with the gate's error.
func TestFollow_StopsWhenTheGateFailsForGood(t *testing.T) {
	gate := &fakeGate{err: fmt.Errorf("network check: %w", indexer.ErrNetworkMismatch)}
	idx := healthyIndexer()
	e := New(idx, newFakeStore())
	e.Gate = gate

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := e.Follow(ctx, time.Millisecond)
	if !errors.Is(err, indexer.ErrNetworkMismatch) || ctx.Err() != nil {
		t.Fatalf("Follow() = %v (ctx %v), want the gate's error at once", err, ctx.Err())
	}
	if gate.calls != 1 || idx.validatorCalls != 0 {
		t.Errorf("gate calls = %d, validator calls = %d; want 1 and 0", gate.calls, idx.validatorCalls)
	}
}

// TestFollow_PassingGateRunsThePass: with the gate passing, the pass runs.
func TestFollow_PassingGateRunsThePass(t *testing.T) {
	gate := &fakeGate{}
	store := newFakeStore()
	e := New(healthyIndexer(), store)
	e.Gate = gate
	if err := e.followPass(context.Background()); err != nil {
		t.Fatalf("followPass() = %v", err)
	}
	if gate.calls != 1 || len(store.validators) != 2 || len(store.checkpoints) != 2 || len(store.templates) != 3 {
		t.Errorf("gate calls = %d, rows = %d/%d/%d; want 1 and 2/2/3", gate.calls, len(store.validators), len(store.checkpoints), len(store.templates))
	}
}

// TestFollow_LogsAPassOnOneLine: a pass whose steps fail is logged on one line.
func TestFollow_LogsAPassOnOneLine(t *testing.T) {
	idx := &fakeIndexer{validatorsErr: errors.New("validators boom"), latestErr: errors.New("checkpoints boom"), catalogueErr: errors.New("catalogue boom")}
	logs := captureLog(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	_ = New(idx, newFakeStore()).Follow(ctx, time.Hour)
	line := strings.TrimSpace(logs.String())
	if strings.Contains(line, "\n") || !strings.Contains(line, "validators boom") || !strings.Contains(line, "checkpoints boom") ||
		!strings.Contains(line, "catalogue boom") || !strings.HasSuffix(line, "(next pass in 1h0m0s)") {
		t.Errorf("log = %q, want one line with every failure", line)
	}
}
