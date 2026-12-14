package db

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// This file adds the row shapes and upsert methods internal/explorer needs against the
// ootle_blocks/validators/template_registry tables (see migrations/0001_init.up.sql and
// migrations/0002_template_registry_correction.up.sql for the schema these mirror).
// Read-side query methods aren't added yet - v1's internal/server (a later dispatch per
// AGENTS.md's build order) is the first actual consumer of reads against these tables,
// so per this repo's "don't front-load speculative code" convention, only what
// internal/explorer needs to WRITE is added here.

// Validator is the row shape for the `validators` table: this repo's own per-epoch
// snapshot of a single validator's roster entry, keyed on public_key (see
// migrations/0001_init.up.sql - the table only ever holds the MOST RECENTLY seen
// roster entry per validator, not a full history).
//
// ConsensusStatus is deliberately NOT set by internal/explorer (always left as its
// zero value, nil, here) - it comes from tari_validator_node's JSON-RPC
// get_consensus_status, which internal/vnhealth (a separate, later dispatch per
// AGENTS.md) is responsible for. UpsertValidator's SQL reflects this: it never writes
// to consensus_status on either INSERT or UPDATE, so it can never clobber a value
// vnhealth already stored, regardless of which of the two subsystems happens to run
// first or more recently against a given validator's row.
type Validator struct {
	PublicKey              string
	LastSeenEpoch          uint64
	ShardGroupStart        uint32
	ShardGroupEndInclusive uint32 // see migrations/0002_template_registry_correction.up.sql for the shard_group_end -> shard_group_end_inclusive rename
}

// UpsertValidator inserts or updates a single validator roster row, keyed on
// public_key. Never touches consensus_status - see Validator's doc comment.
//
// last_seen_epoch is the highest epoch the validator was seen in (see
// migrations/0001_init.up.sql), so it never goes down: a source that is behind the
// other one (an indexer still syncing, a validator node a poll behind) cannot move it
// back. The shard group is the one of the latest epoch: it is replaced only by one
// seen in an epoch at least as late as the stored one, so the two sources cannot flip
// it back and forth across an epoch boundary. UpsertValidatorHealth follows the same
// rules.
func (d *DB) UpsertValidator(ctx context.Context, v Validator) error {
	_, err := d.Pool.Exec(ctx, `
		INSERT INTO validators (public_key, last_seen_epoch, shard_group_start, shard_group_end_inclusive, last_checked_at)
		VALUES ($1, $2, $3, $4, now())
		ON CONFLICT (public_key) DO UPDATE SET
			last_seen_epoch = GREATEST(validators.last_seen_epoch, EXCLUDED.last_seen_epoch),
			shard_group_start = CASE WHEN EXCLUDED.last_seen_epoch >= validators.last_seen_epoch
				THEN EXCLUDED.shard_group_start ELSE validators.shard_group_start END,
			shard_group_end_inclusive = CASE WHEN EXCLUDED.last_seen_epoch >= validators.last_seen_epoch
				THEN EXCLUDED.shard_group_end_inclusive ELSE validators.shard_group_end_inclusive END,
			last_checked_at = now()
	`, v.PublicKey, v.LastSeenEpoch, v.ShardGroupStart, v.ShardGroupEndInclusive)
	if err != nil {
		return fmt.Errorf("db: upsert validator %s: %w", v.PublicKey, err)
	}
	return nil
}

// MaxValidatorEpoch returns the highest last_seen_epoch recorded for any validator,
// by either source, and false when no validator is recorded.
func (d *DB) MaxValidatorEpoch(ctx context.Context) (epoch uint64, ok bool, err error) {
	var maxEpoch *uint64
	if err := d.Pool.QueryRow(ctx, `SELECT MAX(last_seen_epoch) FROM validators`).Scan(&maxEpoch); err != nil {
		return 0, false, fmt.Errorf("db: max validator epoch: %w", err)
	}
	if maxEpoch == nil {
		return 0, false, nil
	}
	return *maxEpoch, true, nil
}

// ValidatorHealth is the row shape internal/vnhealth upserts into the SAME
// `validators` table UpsertValidator (above) writes to, from a completely different
// upstream source (tari_validator_node's own JSON-RPC, not the indexer's REST
// /validators route - see internal/vnhealth's doc comment). Every field except
// PublicKey is a pointer because a single vnhealth poll may only have SOME of them:
// e.g. get_identity succeeding but get_epoch_manager_stats/get_consensus_status
// failing (or returning a nil committee_info because the validator isn't registered
// yet) still gives vnhealth a public_key worth recording as "recently seen", just not
// a fresh last_seen_epoch/shard_group/consensus_status to go with it.
//
// The shard group is given whole, with the epoch it is for: ShardGroupStart and
// ShardGroupEndInclusive are both nil or both set, and set only with LastSeenEpoch.
// UpsertValidatorHealth refuses anything else (ErrIncompleteShardGroup). A caller
// gives LastSeenEpoch only with the shard group of that epoch, too: alone it would
// raise last_seen_epoch past the epoch of the stored shard group.
//
// UpsertValidatorHealth's SQL (below) merges rather than overwrites: a nil field here
// never clobbers a non-nil value already stored by EITHER source (explorer's
// UpsertValidator or a previous vnhealth poll) - see that method's own doc comment for
// the exact mechanics.
type ValidatorHealth struct {
	PublicKey              string
	LastSeenEpoch          *uint64
	ShardGroupStart        *uint32
	ShardGroupEndInclusive *uint32
	ConsensusStatus        *string
}

// ErrIncompleteShardGroup is returned by UpsertValidatorHealth for a ValidatorHealth
// with only one end of its shard group, or a shard group without the epoch it is for.
var ErrIncompleteShardGroup = errors.New("db: a validator's shard group needs both ends and the epoch it is for")

// UpsertValidatorHealth updates a single validators row from internal/vnhealth, keyed
// on public_key, WITHOUT letting a nil field on this specific call clobber a non-nil
// value already stored (by internal/explorer's UpsertValidator, or an earlier
// UpsertValidatorHealth call) for that same column. It inserts a row only for a
// complete description: epoch, shard group start and end all known.
//
// The mechanics:
//   - last_seen_epoch = GREATEST(stored, $2): it never goes down, and a nil $2 leaves
//     it as it is (GREATEST ignores NULL).
//   - The shard group is replaced only when $2 is known and at least the stored
//     epoch, as in UpsertValidator; a nil shard group leaves it as it is.
//   - consensus_status = COALESCE($5, stored).
//   - A public_key with no row yet gets one only when $2, $3 and $4 are all known.
//     last_seen_epoch, shard_group_start and shard_group_end_inclusive are NOT NULL
//     (migrations/0001_init.up.sql), and a placeholder such as 0 would show as data.
//     Otherwise nothing is written: such a validator appears once the indexer's roster
//     or a complete poll describes it.
//
// The update runs first; the insert only when it found no row. Should another writer
// insert the same public_key in between, the insert yields to it (ON CONFLICT DO
// NOTHING), and this call's values wait for the next poll.
func (d *DB) UpsertValidatorHealth(ctx context.Context, v ValidatorHealth) error {
	if (v.ShardGroupStart == nil) != (v.ShardGroupEndInclusive == nil) ||
		(v.ShardGroupStart != nil && v.LastSeenEpoch == nil) {
		return fmt.Errorf("db: upsert validator health %s: %w", v.PublicKey, ErrIncompleteShardGroup)
	}
	_, err := d.Pool.Exec(ctx, `
		WITH upd AS (
			UPDATE validators SET
				last_seen_epoch = GREATEST(validators.last_seen_epoch, $2::bigint),
				shard_group_start = CASE WHEN $3::integer IS NOT NULL AND $2::bigint >= validators.last_seen_epoch
					THEN $3::integer ELSE validators.shard_group_start END,
				shard_group_end_inclusive = CASE WHEN $4::integer IS NOT NULL AND $2::bigint >= validators.last_seen_epoch
					THEN $4::integer ELSE validators.shard_group_end_inclusive END,
				consensus_status = COALESCE($5::text, validators.consensus_status),
				last_checked_at = now()
			WHERE public_key = $1
			RETURNING 1
		)
		INSERT INTO validators (public_key, last_seen_epoch, shard_group_start, shard_group_end_inclusive, consensus_status, last_checked_at)
		SELECT $1, $2::bigint, $3::integer, $4::integer, $5::text, now()
		WHERE NOT EXISTS (SELECT 1 FROM upd)
			AND $2::bigint IS NOT NULL AND $3::integer IS NOT NULL AND $4::integer IS NOT NULL
		ON CONFLICT (public_key) DO NOTHING
	`, v.PublicKey, v.LastSeenEpoch, v.ShardGroupStart, v.ShardGroupEndInclusive, v.ConsensusStatus)
	if err != nil {
		return fmt.Errorf("db: upsert validator health %s: %w", v.PublicKey, err)
	}
	return nil
}

// TemplateRegistryEntry is the row shape for the `template_registry` table, mirroring
// GET /templates/catalogue's real TemplateCatalogueItem shape - see
// migrations/0002_template_registry_correction.up.sql for the full derivation.
type TemplateRegistryEntry struct {
	TemplateAddress string
	TemplateName    string
	AuthorPublicKey string
	BinaryHash      string
	AtEpoch         uint64
	MetadataHash    *string // nil when unset upstream (see migration 0002's comment)
}

// UpsertTemplateRegistryEntry inserts or updates a single template_registry row, keyed
// on template_address. first_seen_at is only ever set on initial INSERT (via its
// column DEFAULT now()) - a re-observed template (e.g. re-walked during a later
// Backfill) keeps its original first_seen_at rather than having it bumped forward,
// which is why it's absent from the UPDATE SET clause below.
func (d *DB) UpsertTemplateRegistryEntry(ctx context.Context, t TemplateRegistryEntry) error {
	_, err := d.Pool.Exec(ctx, `
		INSERT INTO template_registry (template_address, template_name, author_public_key, binary_hash, at_epoch, metadata_hash)
		VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT (template_address) DO UPDATE SET
			template_name = EXCLUDED.template_name,
			author_public_key = EXCLUDED.author_public_key,
			binary_hash = EXCLUDED.binary_hash,
			at_epoch = EXCLUDED.at_epoch,
			metadata_hash = EXCLUDED.metadata_hash
	`, t.TemplateAddress, t.TemplateName, t.AuthorPublicKey, t.BinaryHash, t.AtEpoch, t.MetadataHash)
	if err != nil {
		return fmt.Errorf("db: upsert template registry entry %s: %w", t.TemplateAddress, err)
	}
	return nil
}

// TemplateRegistryMetadataEntry is the row shape internal/registry upserts into the
// SAME `template_registry` table UpsertTemplateRegistryEntry (above) writes to, from
// a completely different upstream source (the community template-metadata server's
// GET /community-templates/api/templates/featured, not the indexer's REST
// /templates/catalogue route - see internal/registry's doc comment and
// migrations/0004_template_registry_metadata_server_fields.up.sql for the live
// citation).
//
// The metadata server's response includes the same core fields the indexer catalogue
// does (template_address/template_name/author_public_key/binary_hash/at_epoch/
// metadata_hash) PLUS five fields the indexer catalogue doesn't have at all
// (AuthorFriendlyName/CodeSize/IsFeatured/Metadata/Definition). Every field below
// (other than the TemplateAddress key) is a pointer/nilable-JSON so
// UpsertTemplateRegistryMetadata can merge rather than overwrite - see that method's
// own doc comment for why, same reasoning as db.ValidatorHealth/
// UpsertValidatorHealth.
type TemplateRegistryMetadataEntry struct {
	TemplateAddress    string
	TemplateName       *string
	AuthorPublicKey    *string
	BinaryHash         *string
	AtEpoch            *uint64
	MetadataHash       *string
	AuthorFriendlyName *string
	CodeSize           *int64
	IsFeatured         *bool
	Metadata           []byte // opaque JSONB blob, nil when unset upstream - see migration 0004's comment
	Definition         []byte // opaque JSONB blob, nil when unset upstream - see migration 0004's comment
}

// UpsertTemplateRegistryMetadata inserts or updates a single template_registry row
// from internal/registry, keyed on template_address, WITHOUT letting a nil field on
// THIS call clobber a non-nil value already stored (by internal/explorer's
// UpsertTemplateRegistryEntry, or an earlier UpsertTemplateRegistryMetadata call) for
// that same column.
//
// Same mechanics as db.UpsertValidatorHealth (see that method's doc comment for the
// full reasoning): every column's UPDATE assignment is
// `COALESCE($n, template_registry.column)`, so a nil field leaves the stored value.
// A template_address with no row yet gets one only when template_name,
// author_public_key, binary_hash and at_epoch are all known: those columns are NOT
// NULL, and a placeholder such as "" or 0 would show as data. Otherwise nothing is
// written, and the template appears once internal/explorer's catalogue walk, or a
// complete metadata-server entry, describes it. is_featured, when nil, takes its
// column default false, which the column documents as "not known to be featured".
// The update runs first; the insert only when it found no row. Should another writer
// insert the same template_address in between, the insert yields to it (ON CONFLICT
// DO NOTHING), and this call's values wait for the next sync.
//
// This is deliberately used for EVERY shared column (template_name/author_public_key/
// binary_hash/at_epoch/metadata_hash), not just the five metadata-server-only ones:
// DISPATCH_BRIEF.md's core concern - "don't let one source's upsert null out fields
// only the other source populates" - cuts both ways for metadata_hash in particular
// (a real, non-pointer-shared field on BOTH the indexer catalogue's
// TemplateCatalogueItem and this server's response, but observed null on every live
// metadata-server entry checked this session while some indexer-catalogue entries do
// carry a real value - see 0002_template_registry_correction's own note on that
// field). Using COALESCE uniformly means whichever source most recently saw a REAL
// (non-nil) value for a shared column wins, and neither source can blank out the
// other's value by reporting nil for a field it simply doesn't have data for this
// round.
func (d *DB) UpsertTemplateRegistryMetadata(ctx context.Context, t TemplateRegistryMetadataEntry) error {
	_, err := d.Pool.Exec(ctx, `
		WITH upd AS (
			UPDATE template_registry SET
				template_name = COALESCE($2::text, template_registry.template_name),
				author_public_key = COALESCE($3::text, template_registry.author_public_key),
				binary_hash = COALESCE($4::text, template_registry.binary_hash),
				at_epoch = COALESCE($5::bigint, template_registry.at_epoch),
				metadata_hash = COALESCE($6::text, template_registry.metadata_hash),
				author_friendly_name = COALESCE($7::text, template_registry.author_friendly_name),
				code_size = COALESCE($8::bigint, template_registry.code_size),
				is_featured = COALESCE($9::boolean, template_registry.is_featured),
				metadata = COALESCE($10::jsonb, template_registry.metadata),
				definition = COALESCE($11::jsonb, template_registry.definition)
			WHERE template_address = $1
			RETURNING 1
		)
		INSERT INTO template_registry (
			template_address, template_name, author_public_key, binary_hash, at_epoch,
			metadata_hash, author_friendly_name, code_size, is_featured, metadata, definition
		)
		SELECT $1, $2::text, $3::text, $4::text, $5::bigint,
			$6::text, $7::text, $8::bigint, COALESCE($9::boolean, false), $10::jsonb, $11::jsonb
		WHERE NOT EXISTS (SELECT 1 FROM upd)
			AND $2::text IS NOT NULL AND $3::text IS NOT NULL AND $4::text IS NOT NULL AND $5::bigint IS NOT NULL
		ON CONFLICT (template_address) DO NOTHING
	`,
		t.TemplateAddress, t.TemplateName, t.AuthorPublicKey, t.BinaryHash, t.AtEpoch,
		t.MetadataHash, t.AuthorFriendlyName, t.CodeSize, t.IsFeatured, t.Metadata, t.Definition,
	)
	if err != nil {
		return fmt.Errorf("db: upsert template registry metadata %s: %w", t.TemplateAddress, err)
	}
	return nil
}

// BurnClaim is the row shape for the `burn_claims` table - see
// migrations/0003_burn_claims_correction.up.sql for the full real-source derivation
// of every column (in particular: why ClaimPublicKey is a pointer/always nil coming
// from internal/burnclaim's L1 scanner, and why Commitment - not just
// L1BurnTxHash - is needed at all).
//
// JSON tags below (snake_case, matching this table's own column names) exist for
// internal/server's GET /api/burn-claims - see db.OotleBlock's own doc comment for
// why (same reasoning, first direct-marshal consumer of this struct).
type BurnClaim struct {
	L1BurnTxHash   string     `json:"l1_burn_tx_hash"`
	Commitment     string     `json:"commitment"`
	ClaimPublicKey *string    `json:"claim_public_key"`
	BurnHeight     uint64     `json:"burn_height"`
	ClaimTxID      *string    `json:"claim_tx_id"`
	ClaimedAt      *time.Time `json:"claimed_at"`
	Status         string     `json:"status"`
}

// ErrBurnConflict is wrapped by InsertPendingBurnClaim's error, a *BurnConflictError,
// when the burn cannot be recorded because burn_claims holds its commitment under
// another kernel, its kernel with another commitment, or the same burn at another L1
// height. One valid chain never holds a burn commitment twice: Tari's consensus
// rejects a block holding a burn commitment the chain already has, or holding one twice
// (validate_burn_commitment_not_in_db, base_layer/core/src/validation/aggregate_body/
// aggregate_body_chain_validator.rs), and a kernel's hash covers its burn commitment.
// A conflict therefore means the two burns were read from different chains (the
// recorded one from a block a reorg has since replaced, or from an L1 host on another
// fork) or that an L1 host answered wrongly; it is not a burn made twice. The error
// is not a failure of the store: a scanner must go on past it.
var ErrBurnConflict = errors.New("db: burn conflicts with a recorded burn")

// BurnConflictError is InsertPendingBurnClaim's error when Seen, the burn it was
// given, conflicts with Recorded, the row burn_claims holds (its kernel, commitment,
// burn height and status). It wraps ErrBurnConflict.
type BurnConflictError struct {
	Seen     BurnClaim
	Recorded BurnClaim
}

func (e *BurnConflictError) Error() string {
	seen, rec := e.Seen, e.Recorded
	switch {
	case seen.L1BurnTxHash == rec.L1BurnTxHash && seen.Commitment == rec.Commitment:
		return fmt.Sprintf("%v: burn kernel %s with commitment %s is recorded at L1 height %d, not %d",
			ErrBurnConflict, rec.L1BurnTxHash, rec.Commitment, rec.BurnHeight, seen.BurnHeight)
	case seen.L1BurnTxHash == rec.L1BurnTxHash:
		return fmt.Sprintf("%v: burn kernel %s is recorded with commitment %s, not %s (recorded at L1 height %d, seen at %d)",
			ErrBurnConflict, rec.L1BurnTxHash, rec.Commitment, seen.Commitment, rec.BurnHeight, seen.BurnHeight)
	default:
		return fmt.Sprintf("%v: burn kernel %s commits to %s, which is recorded under burn kernel %s (recorded at L1 height %d, seen at %d)",
			ErrBurnConflict, seen.L1BurnTxHash, seen.Commitment, rec.L1BurnTxHash, rec.BurnHeight, seen.BurnHeight)
	}
}

func (e *BurnConflictError) Unwrap() error { return ErrBurnConflict }

// InsertPendingBurnClaim inserts a single newly-observed L1 burn as a 'pending' row,
// keyed on l1_burn_tx_hash (the burn kernel's hash - see migration 0003's comment).
// Recording the same burn again (the same kernel, commitment and height) is a no-op
// rather than an error: internal/burnclaim's L1 scanner reads the last ReorgWindow
// heights again on every Follow tick, so that a block a reorg replaced is read (see
// Tracker.ReorgWindow), and a one-shot Scan may cover heights read before, so
// re-observing the same real burn is an expected, frequent event, not a bug. A burn
// whose kernel or commitment is recorded with another commitment or kernel (both are
// UNIQUE), or whose kernel and commitment are recorded at another L1 height, is not
// recorded, and the error is a *BurnConflictError (see ErrBurnConflict).
func (d *DB) InsertPendingBurnClaim(ctx context.Context, b BurnClaim) error {
	tag, err := d.Pool.Exec(ctx, `
		INSERT INTO burn_claims (l1_burn_tx_hash, commitment, burn_height, status)
		VALUES ($1, $2, $3, 'pending')
		ON CONFLICT DO NOTHING
	`, b.L1BurnTxHash, b.Commitment, b.BurnHeight)
	if err != nil {
		return fmt.Errorf("db: insert pending burn claim %s: %w", b.L1BurnTxHash, err)
	}
	if tag.RowsAffected() == 1 {
		return nil
	}
	// Not inserted: the kernel or the commitment is recorded already. The row with
	// this kernel, if there is one, comes first.
	var rec BurnClaim
	err = d.Pool.QueryRow(ctx, `
		SELECT l1_burn_tx_hash, commitment, burn_height, status FROM burn_claims
		WHERE l1_burn_tx_hash = $1 OR commitment = $2
		ORDER BY l1_burn_tx_hash = $1 DESC
		LIMIT 1
	`, b.L1BurnTxHash, b.Commitment).Scan(&rec.L1BurnTxHash, &rec.Commitment, &rec.BurnHeight, &rec.Status)
	if err != nil {
		// A conflicting row is never deleted, so none found is an error too.
		return fmt.Errorf("db: insert pending burn claim %s: read the recorded burn: %w", b.L1BurnTxHash, err)
	}
	if rec.L1BurnTxHash == b.L1BurnTxHash && rec.Commitment == b.Commitment && rec.BurnHeight == b.BurnHeight {
		return nil // the same burn, seen again
	}
	return &BurnConflictError{Seen: b, Recorded: rec}
}

// MovePendingBurnClaim gives the pending row recorded as from the kernel and burn
// height of to, a burn with the same commitment, and reports whether it did. It moves
// the row only while it is still pending with from's kernel, commitment and height;
// its status and every other column are kept. internal/burnclaim calls it for a
// conflict (ErrBurnConflict) once the L1 block at from's height no longer holds from's
// kernel. It is an error for to to have another commitment.
func (d *DB) MovePendingBurnClaim(ctx context.Context, from, to BurnClaim) (bool, error) {
	if to.Commitment != from.Commitment {
		return false, fmt.Errorf("db: move pending burn claim %s: commitment %s is not the recorded %s",
			from.L1BurnTxHash, to.Commitment, from.Commitment)
	}
	tag, err := d.Pool.Exec(ctx, `
		UPDATE burn_claims SET l1_burn_tx_hash = $4, burn_height = $5
		WHERE l1_burn_tx_hash = $1 AND commitment = $2 AND burn_height = $3 AND status = 'pending'
	`, from.L1BurnTxHash, from.Commitment, from.BurnHeight, to.L1BurnTxHash, to.BurnHeight)
	if err != nil {
		return false, fmt.Errorf("db: move pending burn claim %s: %w", from.L1BurnTxHash, err)
	}
	return tag.RowsAffected() == 1, nil
}

// ListBurnClaimsByStatus returns every burn_claims row with the given status
// ('pending', 'claimed', or 'stuck'), ordered by burn_height so callers processing a
// large backlog see older (more overdue) burns first.
func (d *DB) ListBurnClaimsByStatus(ctx context.Context, status string) ([]BurnClaim, error) {
	rows, err := d.Pool.Query(ctx, `
		SELECT l1_burn_tx_hash, commitment, claim_public_key, burn_height, claim_tx_id, claimed_at, status
		FROM burn_claims
		WHERE status = $1
		ORDER BY burn_height ASC
	`, status)
	if err != nil {
		return nil, fmt.Errorf("db: list burn claims by status %s: %w", status, err)
	}
	defer rows.Close()

	var out []BurnClaim
	for rows.Next() {
		var b BurnClaim
		if err := rows.Scan(&b.L1BurnTxHash, &b.Commitment, &b.ClaimPublicKey, &b.BurnHeight, &b.ClaimTxID, &b.ClaimedAt, &b.Status); err != nil {
			return nil, fmt.Errorf("db: list burn claims by status %s: scan: %w", status, err)
		}
		out = append(out, b)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("db: list burn claims by status %s: %w", status, err)
	}
	return out, nil
}

// MarkBurnClaimed transitions a burn_claims row to status='claimed', keyed on
// commitment (not l1_burn_tx_hash) since that's what internal/burnclaim's L2 checker
// looks the row up by (it queries the indexer using the commitment, has no kernel
// hash to hand at that point). claimedAt is this repo's own OBSERVATION time, not a
// real upstream claim timestamp - see migration 0003's comment on why the substate
// this is derived from carries no timestamp at all. It moves a 'stuck' row too: stuck
// is an alert, and internal/burnclaim rechecks stuck burns. A no-op (0 rows affected)
// if the commitment is unknown or already claimed; callers don't need to treat that as
// an error - see internal/burnclaim's own doc comment.
func (d *DB) MarkBurnClaimed(ctx context.Context, commitment string, claimedAt time.Time) error {
	_, err := d.Pool.Exec(ctx, `
		UPDATE burn_claims SET status = 'claimed', claimed_at = $2
		WHERE commitment = $1 AND status != 'claimed'
	`, commitment, claimedAt)
	if err != nil {
		return fmt.Errorf("db: mark burn claimed %s: %w", commitment, err)
	}
	return nil
}

// MarkBurnStuck transitions a burn_claims row from 'pending' to 'stuck', keyed on
// l1_burn_tx_hash. Deliberately only touches rows still 'pending' (never overwrites
// an already-'claimed' row, even one that took long enough to look stuck by the time
// it was actually claimed) - see internal/burnclaim's stuck-detection doc comment for
// why a claim can legitimately race a stuck-detection pass.
func (d *DB) MarkBurnStuck(ctx context.Context, l1BurnTxHash string) error {
	_, err := d.Pool.Exec(ctx, `
		UPDATE burn_claims SET status = 'stuck'
		WHERE l1_burn_tx_hash = $1 AND status = 'pending'
	`, l1BurnTxHash)
	if err != nil {
		return fmt.Errorf("db: mark burn stuck %s: %w", l1BurnTxHash, err)
	}
	return nil
}
