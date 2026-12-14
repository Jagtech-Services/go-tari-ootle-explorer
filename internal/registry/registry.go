// Package registry polls internal/registrymetaclient's ListFeatured and upserts the
// results into Postgres (via internal/db.UpsertTemplateRegistryMetadata) - the
// template-registry-mirroring subsystem for v1's `template_registry` table, per
// AGENTS.md's build order.
//
// Two modes, matching every other subsystem's Backfill/Follow (or Sync/Follow) split
// per AGENTS.md's stated shape convention:
//   - Sync(ctx): one-shot. Fetches the full (currently: featured-only, see below)
//     template list once and upserts every entry.
//   - Follow(ctx, pollInterval): repeatedly calls Sync on a timer until ctx is
//     cancelled - a simple polling loop, matching internal/vnhealth's own
//     Poll/Follow shape (there's no incremental-since-last-poll cursor here, unlike
//     internal/explorer's catalogue walk, because ListFeatured has no cursor/paging
//     concept at all - it's a single bounded list every time, see
//     internal/registrymetaclient's doc comment on the "no unfiltered list route"
//     gap).
//
// # Why this only mirrors "featured" templates, not the full catalogue
//
// Per internal/registrymetaclient's doc comment (confirmed live this session): the
// community metadata server has no unfiltered GET /api/templates list/paginated
// route - only GET /api/templates/featured (used here) and a per-address GET
// /api/templates/{address} route (not a list route, not used here). So this package
// can only ever mirror whichever templates the metadata server itself has chosen to
// feature, NOT every template that has ever published metadata to it. This is a
// genuine, confirmed gap flagged explicitly per DISPATCH_BRIEF.md's instruction,
// rather than silently presented as a complete mirror - see this dispatch's report
// for the full citation trail.
//
// # Relationship to internal/explorer's own template_registry writes
//
// internal/explorer (a separate, earlier dispatch) also writes to template_registry,
// from a completely different upstream source (the indexer's own
// GET /templates/catalogue) with different field coverage - it has the core
// template_address/template_name/author_public_key/binary_hash/at_epoch/
// metadata_hash fields but none of the five metadata-server-only fields
// (author_friendly_name/code_size/is_featured/metadata/definition) this package
// populates. See db.UpsertTemplateRegistryMetadata's doc comment for the exact
// COALESCE-based merge mechanics that let both sources safely write the same table
// without one clobbering the other's fields.
package registry

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle/indexer"

	"github.com/Jagtech-Services/go-tari-ootle-explorer/internal/db"
	"github.com/Jagtech-Services/go-tari-ootle-explorer/internal/registrymetaclient"
)

// MetadataClient is the subset of *registrymetaclient.Client's methods Registry
// needs. *registrymetaclient.Client satisfies this interface as-is; tests supply a
// fake.
type MetadataClient interface {
	ListFeatured(ctx context.Context) ([]registrymetaclient.FeaturedTemplate, error)
}

// Store is the subset of *db.DB's methods Registry needs to persist what it fetches.
// *db.DB satisfies this interface as-is; tests supply a fake.
type Store interface {
	UpsertTemplateRegistryMetadata(ctx context.Context, t db.TemplateRegistryMetadataEntry) error
}

// Registry bundles the dependencies needed to poll and persist. Construct with New.
type Registry struct {
	Client MetadataClient
	Store  Store
}

// New constructs a Registry.
func New(client MetadataClient, store Store) *Registry {
	return &Registry{Client: client, Store: store}
}

// Sync performs a one-shot sync: fetches the current featured-template list and
// upserts every entry. Safe to re-run (every write is an idempotent, merge-safe
// upsert - see db.UpsertTemplateRegistryMetadata's doc comment).
//
// A list with an entry whose template address is not 64 lower-case hex digits (the
// form registrymetaclient.ListFeatured gives, and internal/explorer records) is an
// error, and nothing of it is written: the entry has no key to be recorded under.
func (r *Registry) Sync(ctx context.Context) (int, error) {
	entries, err := r.Client.ListFeatured(ctx)
	if err != nil {
		return 0, fmt.Errorf("registry: sync: %w", err)
	}
	for i, e := range entries {
		if addr, err := indexer.ParseHash32(e.TemplateAddress); err != nil || addr.String() != e.TemplateAddress {
			// The value is not quoted: it is whatever the server sent.
			return 0, fmt.Errorf("registry: sync: entry %d of %d: the template address is not 64 lower-case hex digits; nothing was written", i, len(entries))
		}
	}
	for _, e := range entries {
		row := toRow(e)
		if err := r.Store.UpsertTemplateRegistryMetadata(ctx, row); err != nil {
			return 0, fmt.Errorf("registry: sync: upsert %s: %w", e.TemplateAddress, err)
		}
	}
	return len(entries), nil
}

// Follow repeatedly calls Sync every pollInterval until ctx is cancelled. A single
// failed Sync is logged and retried on the next tick rather than aborting the whole
// loop, matching internal/explorer/internal/vnhealth's own Follow convention of
// treating a single failed poll as transient.
func (r *Registry) Follow(ctx context.Context, pollInterval time.Duration) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		if n, err := r.Sync(ctx); err != nil {
			log.Printf("registry: follow: sync: %v (will retry)", err)
		} else {
			log.Printf("registry: follow: synced %d featured template(s)", n)
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(pollInterval):
		}
	}
}

// toRow converts a real FeaturedTemplate response entry into the merge-safe upsert
// row shape. Every member is passed through as the pointer it was decoded into (even
// the "always present in practice" core fields): a member the answer left out or gave
// as null is nil, so it never clobbers whatever internal/explorer's OWN upsert, or an
// earlier sync, already stored for that column, and never adds a placeholder - see
// db.UpsertTemplateRegistryMetadata's doc comment for the exact mechanics this relies
// on. A member that is present is written as given, zero or not.
//
// json.RawMessage's null-handling: encoding/json decodes a JSON `null` value into a
// non-nil json.RawMessage containing the literal 4 bytes "null" (NOT a nil/empty
// slice) - see registrymetaclient.FeaturedTemplate's doc comment. rawOrNil below
// normalizes that real JSON-decoding quirk into a genuine nil []byte before handing
// it to the DB layer, so Metadata/Definition correctly read back as SQL NULL (via
// UpsertTemplateRegistryMetadata's COALESCE) rather than storing the literal string
// "null" as a JSONB value.
func toRow(e registrymetaclient.FeaturedTemplate) db.TemplateRegistryMetadataEntry {
	return db.TemplateRegistryMetadataEntry{
		TemplateAddress:    e.TemplateAddress,
		TemplateName:       e.TemplateName,
		AuthorPublicKey:    e.AuthorPublicKey,
		BinaryHash:         e.BinaryHash,
		AtEpoch:            e.AtEpoch,
		MetadataHash:       e.MetadataHash,
		AuthorFriendlyName: e.AuthorFriendlyName,
		CodeSize:           e.CodeSize,
		IsFeatured:         e.IsFeatured,
		Metadata:           rawOrNil(e.Metadata),
		Definition:         rawOrNil(e.Definition),
	}
}

// rawOrNil normalizes a json.RawMessage that may be the literal 4-byte "null" (see
// toRow's doc comment) into a genuine nil []byte, and passes any other non-empty
// value through unchanged.
func rawOrNil(raw []byte) []byte {
	if len(raw) == 0 || string(raw) == "null" {
		return nil
	}
	return raw
}
