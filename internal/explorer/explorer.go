// Package explorer records what a tari_indexer serves about its network in Postgres
// (internal/db): the validator roster, the latest epoch checkpoint of each shard
// group, and the template catalogue. It reads them through go-tari-grpc-lib's indexer
// client (ootle/indexer), which mirrors the REST API of tari-ootle v0.57.0.
//
// Two modes, matching the same structural split as go-tari-explorer's own
// internal/indexer (see https://github.com/Snipa22/go-tari-explorer/blob/main/internal/indexer/indexer.go):
//   - Backfill(ctx): one pass. It records the validator roster, the latest checkpoint
//     of each shard group, and the whole template catalogue.
//   - Follow(ctx, pollInterval): a pass every pollInterval until ctx ends. The
//     catalogue is read on from where the last pass stopped (an in-memory cursor,
//     see Explorer.catalogueCursor), and read whole again after an error and every
//     CatalogueRewalkEvery passes. This is a simple polling loop, not a
//     push/subscription-based follower - consistent with go-tari-explorer's own
//     "good enough starting point" convention for this same Backfill/Follow split.
//
// A pass runs its three steps (validators, checkpoints, catalogue) independently: a
// step that fails does not stop the others, and the pass returns the errors of all
// that failed.
//
// # Checkpoints
//
// The v0.57 indexer serves a checkpoint's epoch, shard group and next-epoch validator
// set hash as JSON, and the end-of-epoch block's commit proof as CBOR, which neither
// go-tari-grpc-lib nor this package decodes. The explorer records the JSON members and
// its own SHA-256 of the CBOR bytes (db.EpochCheckpoint). That hash identifies the
// checkpoint here but is not a block id, and nothing is verified against the epoch's
// committee. A checkpoint is recorded once, when first seen.
//
// Each pass also records the checkpoints a shard group made since the latest one
// recorded for its first shard (GET /epoch-checkpoints, one shard at a time), so the
// epochs in which the explorer did not run are filled in, at most
// MaxCheckpointPagesPerGroup pages per shard group and pass. A shard with nothing
// recorded yet gets only its latest checkpoint: history before the first pass is not
// read.
//
// # Answers that stop a step
//
// Two answers make a step write nothing more. Both mean the indexer is not the one
// the database was recorded from, or is far behind it: an indexer still syncing, one
// that started over, or a network reset under the same name and network byte, which
// the network check cannot tell apart.
//   - ErrIndexerBehind: the indexer's epoch is more than one epoch behind the epoch
//     recorded for the validators, or its latest checkpoint of a shard group is more
//     than one epoch behind the latest recorded for that group's first shard.
//   - ErrCheckpointChanged: the indexer serves other bytes for a checkpoint already
//     recorded. Upstream never replaces a stored checkpoint.
//
// Either needs an operator: wait for the indexer to catch up, or, after a network
// reset, start from an empty database.
//
// An error, a non-2xx answer, a timeout or an answer the library cannot read is never
// taken as "nothing new": the step fails, and what it had not written stays
// unwritten. Errors and log lines never contain the indexer's URL: the library leaves
// it out of every error.
//
// Explorer depends on narrow interfaces (IndexerClient, Store, NetworkGate) rather
// than the concrete *indexer.Client/*db.DB/*netcheck.Check types directly, so tests
// can exercise this package's polling/pagination/upsert logic against fakes without a
// live indexer or a real Postgres connection - see explorer_test.go.
package explorer

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle/indexer"

	"github.com/Jagtech-Services/go-tari-ootle-explorer/internal/db"
	"github.com/Jagtech-Services/go-tari-ootle-explorer/internal/netcheck"
)

const (
	// IndexerTimeout bounds one indexer request. cmd/explorer gives it to the indexer
	// client (indexer.WithDefaultTimeout).
	IndexerTimeout = 15 * time.Second

	// CatalogueBatchSize is the page size requested per ListTemplateCatalogue call:
	// the most the v0.57 handler accepts (1 to 100,
	// applications/tari_indexer/src/rest_api/handlers/templates.rs), to keep a whole
	// walk to few round trips.
	CatalogueBatchSize = 100

	// CatalogueRewalkEvery is how often Follow reads the whole catalogue again: on
	// its first pass and on every CatalogueRewalkEvery-th pass after one. The
	// indexer upserts its built-in templates on every start
	// (applications/tari_indexer/src/bootstrap.rs), and an entry changed in place
	// keeps its place in the catalogue's order, so a walk from the cursor never sees
	// the change.
	CatalogueRewalkEvery = 60

	// MaxCataloguePages bounds one walk of the catalogue, so that an indexer that
	// keeps answering full pages cannot keep a pass going for ever.
	MaxCataloguePages = 10_000

	// CheckpointPageSize is the page size requested per ListEpochCheckpoints call:
	// the most the v0.57 handler returns (MAX_LIMIT,
	// applications/tari_indexer/src/rest_api/handlers/epoch_checkpoints.rs).
	CheckpointPageSize = 100

	// MaxCheckpointPagesPerGroup bounds the checkpoint history one pass reads for a
	// shard group. A longer gap is filled over several passes.
	MaxCheckpointPagesPerGroup = 10
)

var (
	// ErrIndexerBehind marks a step that wrote nothing because the indexer is more
	// than one epoch behind what was recorded: see the package doc.
	ErrIndexerBehind = errors.New("explorer: the indexer is behind the recorded epoch")

	// ErrCheckpointChanged marks a checkpoint the indexer serves with other bytes
	// than the ones recorded for its epoch and shard group: see the package doc.
	ErrCheckpointChanged = errors.New("explorer: the indexer serves another checkpoint than the one recorded")
)

// IndexerClient is the subset of go-tari-grpc-lib's *indexer.Client that Explorer
// needs. Tests supply a fake.
type IndexerClient interface {
	ListValidators(ctx context.Context, req indexer.ListValidatorsRequest) (*indexer.ListValidatorsResponse, error)
	GetLatestShardGroupCheckpoints(ctx context.Context) (*indexer.GetLatestShardGroupCheckpointsResponse, error)
	ListEpochCheckpoints(ctx context.Context, req indexer.ListEpochCheckpointsRequest) (*indexer.ListEpochCheckpointsResponse, error)
	ListTemplateCatalogue(ctx context.Context, req indexer.ListTemplateCatalogueRequest) (*indexer.ListTemplateCatalogueResponse, error)
}

var _ IndexerClient = (*indexer.Client)(nil)

// Store is the subset of *db.DB's methods Explorer needs to persist what it fetches.
// *db.DB satisfies this interface as-is; tests supply a fake.
type Store interface {
	UpsertValidator(ctx context.Context, v db.Validator) error
	MaxValidatorEpoch(ctx context.Context) (epoch uint64, ok bool, err error)
	InsertEpochCheckpoint(ctx context.Context, c db.EpochCheckpoint) (inserted bool, recordedSHA256 string, err error)
	LatestCheckpointEpochForShard(ctx context.Context, shard uint32) (epoch uint64, ok bool, err error)
	UpsertTemplateRegistryEntry(ctx context.Context, t db.TemplateRegistryEntry) error
}

var _ Store = (*db.DB)(nil)

// NetworkGate is asked before every Follow pass. *netcheck.Check satisfies it:
// Recheck checks again, from time to time, that the indexer still serves the
// configured Ootle network.
type NetworkGate interface {
	Recheck(ctx context.Context) error
}

var _ NetworkGate = (*netcheck.Check)(nil)

// Explorer bundles the dependencies needed to poll and persist. Construct with New.
type Explorer struct {
	Indexer IndexerClient
	Store   Store

	// Gate, when set, is asked before every Follow pass. A pass it fails writes
	// nothing; when netcheck.Retryable says the failure is permanent, Follow returns
	// it, because the indexer is no longer one this process may record from.
	// Backfill does not ask it: a one-shot run checks the indexer's network once
	// before it starts.
	Gate NetworkGate

	// catalogueCursor is the address of the last catalogue entry recorded (the
	// API's own pagination cursor: the indexer lists the catalogue in the order it
	// stored the entries, and continues after an address). nil means the next walk
	// starts from the beginning. Deliberately in-memory only - not persisted across
	// process restarts, so a restarted Follow reads the whole catalogue once on its
	// first pass (safe: every upsert is idempotent on template_address).
	catalogueCursor *indexer.Hash32
	// walksFromCursor counts the catalogue walks since the last whole one.
	walksFromCursor int
}

// New constructs an Explorer.
func New(idx IndexerClient, store Store) *Explorer {
	return &Explorer{Indexer: idx, Store: store}
}

// Backfill performs a one-shot sync: it records the validator roster and the latest
// checkpoint of each shard group (with any gap since the last recorded checkpoint,
// see the package doc), and walks the entire template catalogue from the beginning.
// The three steps run independently; the error joins those of the steps that failed.
// Safe to re-run: every write is idempotent.
func (e *Explorer) Backfill(ctx context.Context) error {
	errs := []error{e.syncValidators(ctx), e.syncCheckpoints(ctx)}
	n, err := e.syncCatalogue(ctx, true)
	if err == nil {
		log.Printf("explorer: backfill: synced %d template catalogue entries", n)
	}
	return join(append(errs, err)...)
}

// Follow runs a pass every pollInterval until ctx is cancelled, or until Gate fails
// for good. A failed pass is logged and the next one tries again, matching
// go-tari-explorer's own Follow convention of treating a single failed poll as
// transient.
func (e *Explorer) Follow(ctx context.Context, pollInterval time.Duration) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		err := e.followPass(ctx)
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		var stop *stopError
		if errors.As(err, &stop) {
			return stop.err
		}
		if err != nil {
			log.Printf("%v (next pass in %s)", err, pollInterval)
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(pollInterval):
		}
	}
}

// stopError is a followPass error that ends Follow.
type stopError struct{ err error }

func (e *stopError) Error() string { return e.err.Error() }
func (e *stopError) Unwrap() error { return e.err }

// followPass asks Gate, then runs a pass.
func (e *Explorer) followPass(ctx context.Context) error {
	if e.Gate != nil {
		if err := e.Gate.Recheck(ctx); err != nil {
			if !netcheck.Retryable(err) {
				return &stopError{err}
			}
			return fmt.Errorf("explorer: pass skipped, nothing written: %w", err)
		}
	}
	return e.pollOnce(ctx)
}

// pollOnce runs a single Follow pass: the three steps, independently.
func (e *Explorer) pollOnce(ctx context.Context) error {
	errs := []error{e.syncValidators(ctx), e.syncCheckpoints(ctx)}
	n, err := e.syncCatalogue(ctx, false)
	if err == nil && n > 0 {
		log.Printf("explorer: follow: synced %d template catalogue entries", n)
	}
	return join(append(errs, err)...)
}

// behind reports whether an indexer at epoch served is more than one epoch behind
// the epoch recorded. One epoch behind is allowed: around an epoch boundary one
// source can be an epoch ahead of the other.
func behind(served, recorded uint64) bool {
	return recorded > served && recorded-served > 1
}

// syncValidators fetches the current validator roster and upserts every entry, unless
// the indexer's epoch is more than one epoch behind the highest one recorded
// (ErrIndexerBehind): then it writes nothing.
func (e *Explorer) syncValidators(ctx context.Context) error {
	resp, err := e.Indexer.ListValidators(ctx, indexer.ListValidatorsRequest{})
	if err != nil {
		return fmt.Errorf("explorer: sync validators: %w", err)
	}
	recorded, ok, err := e.Store.MaxValidatorEpoch(ctx)
	if err != nil {
		return fmt.Errorf("explorer: sync validators: %w", err)
	}
	if ok && behind(resp.Epoch, recorded) {
		return fmt.Errorf("explorer: sync validators: %w: the indexer's roster is for epoch %d, and epoch %d "+
			"is recorded; nothing written. The indexer is still syncing, or the network was reset "+
			"(then start from an empty database)", ErrIndexerBehind, resp.Epoch, recorded)
	}
	for _, v := range resp.Validators {
		row := db.Validator{
			PublicKey:              v.PublicKey.String(),
			LastSeenEpoch:          resp.Epoch,
			ShardGroupStart:        v.ShardGroup.Start,
			ShardGroupEndInclusive: v.ShardGroup.EndInclusive,
		}
		if err := e.Store.UpsertValidator(ctx, row); err != nil {
			return fmt.Errorf("explorer: sync validators: %w", err)
		}
	}
	return nil
}

// syncCheckpoints records the latest checkpoint of each shard group the indexer
// serves, with the checkpoints since the latest one recorded for the group's first
// shard. Shard groups are independent: one that fails does not stop the others. An
// indexer that holds no checkpoint yet serves an empty list, which records nothing.
func (e *Explorer) syncCheckpoints(ctx context.Context) error {
	resp, err := e.Indexer.GetLatestShardGroupCheckpoints(ctx)
	if err != nil {
		return fmt.Errorf("explorer: sync checkpoints: %w", err)
	}
	var (
		errs     []error
		recorded int
	)
	for _, latest := range resp.Checkpoints {
		n, err := e.syncShardGroup(ctx, latest)
		recorded += n
		if err != nil {
			errs = append(errs, err)
		}
	}
	if recorded > 0 {
		log.Printf("explorer: sync checkpoints: recorded %d new epoch checkpoint(s)", recorded)
	}
	return join(errs...)
}

// syncShardGroup records latest, the latest checkpoint of a shard group, after the
// checkpoints that precede it since the latest one recorded for the group's first
// shard. It returns how many checkpoints it recorded. When the history takes more
// than MaxCheckpointPagesPerGroup pages, it records those and leaves the rest, and
// latest, to the next pass: recording latest first would close the gap for good.
func (e *Explorer) syncShardGroup(ctx context.Context, latest indexer.EpochCheckpointEntry) (int, error) {
	shard := latest.ShardGroup.Start
	last, ok, err := e.Store.LatestCheckpointEpochForShard(ctx, shard)
	if err != nil {
		return 0, fmt.Errorf("explorer: sync checkpoints: shard group %s: %w", latest.ShardGroup, err)
	}
	if ok && behind(latest.Epoch, last) {
		return 0, fmt.Errorf("explorer: sync checkpoints: %w: the latest checkpoint of shard group %s is "+
			"of epoch %d, and epoch %d is recorded for shard %d; nothing written. The indexer is still "+
			"syncing, or the network was reset (then start from an empty database)",
			ErrIndexerBehind, latest.ShardGroup, latest.Epoch, last, shard)
	}
	recorded := 0
	if ok && latest.Epoch > last+1 {
		n, done, err := e.fillHistory(ctx, shard, last+1, latest.Epoch)
		recorded += n
		if err != nil || !done {
			return recorded, err
		}
	}
	inserted, err := e.recordCheckpoint(ctx, latest)
	if inserted {
		recorded++
	}
	return recorded, err
}

// fillHistory records the checkpoints of the shard groups holding shard from epoch
// from up to, not including, epoch upTo, reading GET /epoch-checkpoints page by page
// in ascending epochs. done is false when it stopped at MaxCheckpointPagesPerGroup
// pages before reaching upTo or the end of what the indexer holds.
func (e *Explorer) fillHistory(ctx context.Context, shard uint32, from, upTo uint64) (recorded int, done bool, err error) {
	next := from
	limit := uint32(CheckpointPageSize)
	for range MaxCheckpointPagesPerGroup {
		fromEpoch := next
		resp, err := e.Indexer.ListEpochCheckpoints(ctx, indexer.ListEpochCheckpointsRequest{
			FromEpoch: &fromEpoch,
			Limit:     &limit,
			Shard:     &shard,
		})
		if err != nil {
			return recorded, false, fmt.Errorf("explorer: sync checkpoints: shard %d from epoch %d: %w", shard, fromEpoch, err)
		}
		if len(resp.Checkpoints) > CheckpointPageSize {
			return recorded, false, fmt.Errorf("explorer: sync checkpoints: shard %d from epoch %d: the indexer "+
				"answered %d checkpoints to a request for at most %d", shard, fromEpoch, len(resp.Checkpoints), CheckpointPageSize)
		}
		for _, c := range resp.Checkpoints {
			// The indexer lists a shard's checkpoints in ascending epochs, at most one
			// per epoch (the one of the shard group holding the shard): anything else
			// is an answer this pass must not record.
			if c.Epoch < next || !c.ShardGroup.Contains(shard) {
				return recorded, false, fmt.Errorf("explorer: sync checkpoints: shard %d from epoch %d: the "+
					"indexer answered the checkpoint of epoch %d shard group %s, which is not the next one of "+
					"the shard", shard, fromEpoch, c.Epoch, c.ShardGroup)
			}
			if c.Epoch >= upTo {
				return recorded, true, nil
			}
			inserted, err := e.recordCheckpoint(ctx, c)
			if inserted {
				recorded++
			}
			if err != nil {
				return recorded, false, err
			}
			next = c.Epoch + 1
		}
		if len(resp.Checkpoints) < CheckpointPageSize {
			return recorded, true, nil // the indexer holds no more
		}
	}
	log.Printf("explorer: sync checkpoints: shard %d: recorded history up to epoch %d of %d; the next pass goes on",
		shard, next-1, upTo)
	return recorded, false, nil
}

// recordCheckpoint records c, first seen wins. A checkpoint recorded with other bytes
// is ErrCheckpointChanged: the recorded one stays. An empty checkpoint is refused,
// never hashed: upstream's CBOR encoding of a checkpoint is never empty.
func (e *Explorer) recordCheckpoint(ctx context.Context, c indexer.EpochCheckpointEntry) (inserted bool, err error) {
	if len(c.Checkpoint) == 0 {
		return false, fmt.Errorf("explorer: sync checkpoints: epoch %d shard group %s: empty checkpoint", c.Epoch, c.ShardGroup)
	}
	sum := sha256.Sum256(c.Checkpoint)
	row := db.EpochCheckpoint{
		Epoch:                  c.Epoch,
		ShardGroupStart:        c.ShardGroup.Start,
		ShardGroupEndInclusive: c.ShardGroup.EndInclusive,
		CheckpointSHA256:       hex.EncodeToString(sum[:]),
	}
	if c.NextEpochValidatorSetHash != nil {
		h := c.NextEpochValidatorSetHash.String()
		row.NextEpochValidatorSetHash = &h
	}
	inserted, recorded, err := e.Store.InsertEpochCheckpoint(ctx, row)
	if err != nil {
		return false, fmt.Errorf("explorer: sync checkpoints: epoch %d shard group %s: %w", c.Epoch, c.ShardGroup, err)
	}
	if !inserted && recorded != row.CheckpointSHA256 {
		return false, fmt.Errorf("explorer: sync checkpoints: %w: epoch %d shard group %s: recorded sha256 %s, "+
			"served sha256 %s; the recorded one is kept. The indexer was reset or replaced, or the network "+
			"was (then start from an empty database)", ErrCheckpointChanged, c.Epoch, c.ShardGroup, recorded, row.CheckpointSHA256)
	}
	return inserted, nil
}

// syncCatalogue walks the template catalogue: from the beginning when whole is set,
// on the first walk, after a failed walk and every CatalogueRewalkEvery walks, and
// from the cursor otherwise. It returns how many entries it upserted.
func (e *Explorer) syncCatalogue(ctx context.Context, whole bool) (int, error) {
	start := e.catalogueCursor
	if whole || e.walksFromCursor >= CatalogueRewalkEvery-1 {
		start = nil
	}
	n, last, err := e.walkTemplateCatalogue(ctx, start)
	switch {
	case err != nil:
		// The next walk starts from the beginning: the cursor can name an entry this
		// indexer does not hold (it was reset or replaced), which the v0.57 indexer
		// answers with HTTP 500 for as long as it is asked
		// (applications/tari_indexer/src/storage_sqlite/reader.rs,
		// list_template_catalogue).
		e.catalogueCursor, e.walksFromCursor = nil, 0
	case start == nil:
		e.catalogueCursor, e.walksFromCursor = last, 0
	default:
		e.walksFromCursor++
		if last != nil {
			e.catalogueCursor = last
		}
	}
	return n, err
}

// walkTemplateCatalogue walks GET /templates/catalogue page by page, starting after
// startAfter (nil means "from the beginning"), upserting every entry it finds, until a
// short page (fewer than CatalogueBatchSize entries) signals the catalogue is
// exhausted. Returns the number of entries upserted and the address of the last entry
// seen (nil if none were seen at all).
func (e *Explorer) walkTemplateCatalogue(ctx context.Context, startAfter *indexer.Hash32) (count int, last *indexer.Hash32, err error) {
	after := startAfter
	limit := uint64(CatalogueBatchSize)
	for range MaxCataloguePages {
		resp, err := e.Indexer.ListTemplateCatalogue(ctx, indexer.ListTemplateCatalogueRequest{Limit: &limit, After: after})
		if err != nil {
			return count, last, fmt.Errorf("explorer: walk template catalogue: %w", err)
		}
		if len(resp.Entries) > CatalogueBatchSize {
			return count, last, fmt.Errorf("explorer: walk template catalogue: the indexer answered %d entries "+
				"to a request for at most %d", len(resp.Entries), CatalogueBatchSize)
		}
		for _, entry := range resp.Entries {
			if after != nil && entry.TemplateAddress == *after {
				return count, last, fmt.Errorf("explorer: walk template catalogue: the indexer answered %s "+
					"among the entries after it", entry.TemplateAddress)
			}
			row := db.TemplateRegistryEntry{
				TemplateAddress: entry.TemplateAddress.String(),
				TemplateName:    entry.TemplateName,
				AuthorPublicKey: entry.AuthorPublicKey.String(),
				BinaryHash:      entry.BinaryHash.String(),
				AtEpoch:         entry.AtEpoch,
				MetadataHash:    metadataHash(entry.MetadataHash),
			}
			if err := e.Store.UpsertTemplateRegistryEntry(ctx, row); err != nil {
				return count, last, fmt.Errorf("explorer: walk template catalogue: %w", err)
			}
			count++
			addr := entry.TemplateAddress
			last = &addr
		}
		if len(resp.Entries) < CatalogueBatchSize {
			// A short page means we've reached the end - the real handler never
			// returns fewer than the requested limit unless it ran out of rows (see
			// list_template_catalogue in templates.rs: it's a plain LIMIT query, not
			// a filter that could return a short page with more rows still behind
			// it).
			return count, last, nil
		}
		after = last
	}
	return count, last, fmt.Errorf("explorer: walk template catalogue: no end after %d pages of %d entries",
		MaxCataloguePages, CatalogueBatchSize)
}

// metadataHash is the template_registry form of a catalogue entry's metadata hash:
// NULL when the indexer served none.
func metadataHash(h indexer.MetadataHash) *string {
	if len(h) == 0 {
		return nil
	}
	s := h.String()
	return &s
}

// joinedError is the errors of a pass's steps, on one line so that one log line
// holds them all.
type joinedError struct{ errs []error }

func (j *joinedError) Error() string {
	msgs := make([]string, len(j.errs))
	for i, err := range j.errs {
		msgs[i] = err.Error()
	}
	return strings.Join(msgs, "; ")
}

func (j *joinedError) Unwrap() []error { return j.errs }

// join returns nil when every err is nil, the one error when only one is not, and
// otherwise all of them, which errors.Is and errors.As look through.
func join(errs ...error) error {
	var kept []error
	for _, err := range errs {
		if err != nil {
			kept = append(kept, err)
		}
	}
	switch len(kept) {
	case 0:
		return nil
	case 1:
		return kept[0]
	default:
		return &joinedError{errs: kept}
	}
}
