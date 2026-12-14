// Package vnhealth polls every configured tari_validator_node's JSON-RPC API through
// go-tari-grpc-lib's ootle/validatornode client and upserts the results into Postgres
// (via internal/db): the validator-health-polling subsystem for v1's `validators`
// table, per AGENTS.md's build order.
//
// The library mirrors the v0.57.0 node's JSON-RPC types and decodes every answer
// strictly: a missing member, a value of the wrong form or an oversize answer is an
// error wrapping validatornode.ErrInvalidResponse, never a zero value. This package's
// tests run the real client against an httptest server that answers with the
// library's own v0.57 fixtures (vnhealth_wire_test.go), and against a fake VNClient.
// No live validator node was reachable when this package was written.
//
// Two modes, matching internal/explorer's own Backfill/Follow split (see that
// package's doc comment) even though this package only has one meaningful mode: a
// single Poll(ctx) covers everything, so Follow(ctx, interval) is just Poll on a
// timer - there's no separate "one-shot full walk vs incremental" distinction here
// the way there is for internal/explorer's paginated template catalogue.
//
// # How a single VN endpoint is polled (see pollOne)
//
// For each configured endpoint: get_identity first (the cheapest possible liveness
// check - confirmed against handlers.rs, it does a single already-cached
// get_local_peer_info() call, no I/O to consensus/epoch-manager state). If that
// fails, the endpoint is considered unreachable/unhealthy for this poll and skipped
// entirely - no partial row is written, since there is no public_key to key it on.
//
// get_identity also names the network the node takes part in: its protocol_version
// is its peer-to-peer swarm's "/tari/<network>/<version>", and the node's own
// networking drops peers whose protocol version names another network
// (validatornode.GetIdentityResponse.Network). A node of another Ootle network than
// the one this explorer records, or one whose protocol_version names no network, is
// skipped the same way, with an error wrapping ErrWrongNetwork: its epochs and
// committees are not this network's.
//
// If get_identity succeeds, every other method is polled best-effort: a failure from
// any of them is logged and skipped, never aborts the whole poll for that endpoint
// (independent, additive enrichment - not a required chain), per the merge semantics
// UpsertValidatorHealth (internal/db) provides.
//
// Endpoints are named in logs and errors by their label ("vn[0]" for the first
// configured URL), followed by the node's public key once get_identity has answered,
// never by their URL, which can carry credentials (see NewEndpoints).
//
// # Which epoch is recorded
//
// The node's own row takes its last_seen_epoch and its shard group as a pair, from
// get_epoch_manager_stats's committee_info: the epoch manager's current epoch and the
// node's committee in it (handlers.rs get_epoch_manager_stats calls
// get_local_committee_info(current_epoch)). A node in no committee (committee_info
// null) records no epoch and no shard group.
//
// get_consensus_status's epoch is the consensus pacemaker's view, not the epoch
// manager's: it is epoch 0 (View::default(), crates/consensus/src/hotstuff/
// pacemaker.rs) until consensus enters an epoch, and can be an epoch behind at an
// epoch boundary. It is logged with the consensus state, never recorded.
//
// get_all_vns is asked for the roster of the epoch manager's current epoch, or, when
// get_epoch_manager_stats failed, of the consensus epoch while consensus is Running,
// and otherwise not at all: the node answers an epoch it holds no data for with an
// internal error (handlers.rs get_all_vns). A roster entry names a validator and its
// shard key, not the shard group it serves in that epoch, so it records no epoch
// either: it only refreshes the last_checked_at of a validator already recorded. A
// validator's last_seen_epoch moves only together with the shard group of that
// epoch, from the indexer's roster (internal/explorer) or the node's own
// committee_info.
//
// internal/db keeps the highest epoch seen and the shard group of that epoch,
// whichever source is behind, and adds a validator to the table only once its epoch
// and whole shard group are known (db.UpsertValidatorHealth): a roster entry the
// indexer has not described yet, or a node in no committee, is not written.
//
// # Why get_committee is NOT part of this poll
//
// DISPATCH_BRIEF.md's method list includes get_committee as something to poll for
// shard_group enrichment. The real response shapes show this doesn't work the way the
// brief assumed:
//   - get_committee's answer is a flat committee MEMBER LIST with no shard_group field
//     anywhere on it (validatornode.GetCommitteeResponse; Committee<TAddr> in the Rust
//     source) - there is nothing in it to populate shard_group_start/end_inclusive
//     FROM.
//   - The request itself (GetCommitteeRequest{epoch, substate_address}) needs a
//     substate_address the caller must already know - there's no "get my own
//     committee" variant. The real handler that WOULD answer that ("this validator's
//     own current shard_group") is get_epoch_manager_stats's committee_info field
//     instead (handlers.rs's get_epoch_manager_stats populates CommitteeInfo from
//     epoch_manager.get_local_committee_info - explicitly the LOCAL, i.e. this
//     validator's own, committee).
//
// So this package uses get_epoch_manager_stats for shard_group enrichment (see
// pollOne) and doesn't call get_committee at all.
//
// get_comms_stats/get_connections are polled for observability (logged) but have no
// corresponding validators-table column in v1's schema, so their results aren't
// persisted - see migrations/0001_init.up.sql's validators columns.
package vnhealth

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle"
	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle/validatornode"

	"github.com/Jagtech-Services/go-tari-ootle-explorer/internal/db"
)

// VNTimeout bounds each JSON-RPC call to a validator node: the timeout the in-repo
// client this package used before go-tari-grpc-lib's had.
const VNTimeout = 15 * time.Second

// ErrWrongNetwork is wrapped into the error of a poll whose node takes part in another
// Ootle network than the one this explorer records, or whose get_identity answer names
// no network this package can read. Such a poll writes nothing.
var ErrWrongNetwork = errors.New("vnhealth: validator node is not on this network")

// VNClient is the subset of go-tari-grpc-lib's *validatornode.Client that VNHealth
// needs. *validatornode.Client satisfies it as-is; tests supply a fake.
type VNClient interface {
	GetIdentity(ctx context.Context) (*validatornode.GetIdentityResponse, error)
	GetConsensusStatus(ctx context.Context) (*validatornode.GetConsensusStatusResponse, error)
	GetEpochManagerStats(ctx context.Context) (*validatornode.GetEpochManagerStatsResponse, error)
	GetAllVNs(ctx context.Context, epoch uint64) (*validatornode.GetAllVNsResponse, error)
	GetCommsStats(ctx context.Context) (*validatornode.GetCommsStatsResponse, error)
	GetConnections(ctx context.Context) (*validatornode.GetConnectionsResponse, error)
}

// Store is the subset of *db.DB's methods VNHealth needs to persist what it polls.
// *db.DB satisfies this interface as-is; tests supply a fake.
type Store interface {
	UpsertValidatorHealth(ctx context.Context, v db.ValidatorHealth) error
}

// Endpoint is one configured validator node.
type Endpoint struct {
	// Label names the endpoint in logs and errors: "vn[i]" for the i-th configured
	// URL (config.NetworkConfig.ValidatorJSONRPCURLs[i]). The URL itself is never
	// kept here, so that it cannot reach a log line.
	Label  string
	Client VNClient
}

// NewEndpoints builds one Endpoint per configured validator JSON-RPC URL, labelled by
// its index ("vn[0]", "vn[1]", ...), with go-tari-grpc-lib's validatornode client and
// opts. It fails on the first URL the client refuses (a scheme other than http or
// https, say); the error names the endpoint's label, never the URL, which may carry
// credentials.
func NewEndpoints(urls []string, opts ...validatornode.Option) ([]Endpoint, error) {
	endpoints := make([]Endpoint, 0, len(urls))
	for i, u := range urls {
		label := fmt.Sprintf("vn[%d]", i)
		client, err := validatornode.New(u, opts...)
		if err != nil {
			return nil, fmt.Errorf("vnhealth: validator endpoint %s: %w", label, err)
		}
		endpoints = append(endpoints, Endpoint{Label: label, Client: client})
	}
	return endpoints, nil
}

// VNHealth bundles the dependencies needed to poll every configured VN endpoint and
// persist the result. Construct with New.
type VNHealth struct {
	endpoints []Endpoint
	network   ootle.Network
	store     Store

	// warnedNoEndpoints ensures the "no VN endpoints configured" log line (see Poll)
	// is emitted once per process, not once per poll tick during Follow - a
	// zero-endpoint network is an expected steady state (see this package's doc
	// comment), not a transient condition worth re-announcing every interval.
	warnedNoEndpoints bool
}

// New constructs a VNHealth that records what the nodes at endpoints say about
// network, the Ootle network this explorer records (config.Config.ResolveOotleNetwork):
// a node that takes part in another network is skipped (ErrWrongNetwork). endpoints
// may be empty - see Poll's doc comment for how that's handled.
func New(endpoints []Endpoint, network ootle.Network, store Store) *VNHealth {
	return &VNHealth{endpoints: endpoints, network: network, store: store}
}

// Poll runs a single polling pass across every configured endpoint. Each endpoint is
// independent: one endpoint's failure is logged and does not prevent the others from
// being polled. Returns a joined (errors.Join) error if any endpoint's poll failed,
// each prefixed with its endpoint's label, primarily so Follow's own per-tick logging
// has something concrete to report - the data for every OTHER, successfully-polled
// endpoint is still persisted regardless.
//
// If no VN endpoints are configured for the active network (endpoints is empty - a
// valid, expected state, e.g. this repo's own current environment which only has a
// public indexer reachable, no VN - see AGENTS.md/DISPATCH_BRIEF.md), Poll logs that
// fact ONCE and returns nil rather than erroring or crashing. The validators table can
// still be populated by internal/explorer from the indexer's own REST /validators
// route in that case - this package only ADDS richer, VN-JSON-RPC-sourced data on top
// when an endpoint IS configured.
func (h *VNHealth) Poll(ctx context.Context) error {
	if len(h.endpoints) == 0 {
		if !h.warnedNoEndpoints {
			log.Printf("vnhealth: no validator JSON-RPC endpoints configured for this network - skipping VN health polling (the validators table can still be populated by internal/explorer from the indexer's REST /validators route)")
			h.warnedNoEndpoints = true
		}
		return nil
	}

	var errs []error
	for _, ep := range h.endpoints {
		if err := h.pollOne(ctx, ep); err != nil {
			log.Printf("vnhealth: poll %s: %v", ep.Label, err)
			errs = append(errs, fmt.Errorf("%s: %w", ep.Label, err))
		}
	}
	return errors.Join(errs...)
}

// Follow repeatedly calls Poll every pollInterval until ctx is cancelled. A single
// failed Poll (i.e. errors.Join returned non-nil because at least one endpoint's poll
// failed) is already logged per-endpoint inside Poll itself - Follow doesn't log it
// again, it just keeps ticking, matching internal/explorer's own Follow convention of
// treating a failed poll as transient and retried on the next tick.
func (h *VNHealth) Follow(ctx context.Context, pollInterval time.Duration) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		_ = h.Poll(ctx)

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(pollInterval):
		}
	}
}

// checkNetwork returns nil when the node identity describes takes part in want, and
// otherwise an error wrapping ErrWrongNetwork.
func checkNetwork(identity *validatornode.GetIdentityResponse, want ootle.Network) error {
	got, err := identity.Network()
	if err != nil {
		return fmt.Errorf("%w: %w", ErrWrongNetwork, err)
	}
	if got != want {
		return fmt.Errorf("%w: the node takes part in %s, this explorer records %s", ErrWrongNetwork, got, want)
	}
	return nil
}

// pollOne runs a single endpoint's poll: get_identity first (cheapest liveness
// check - see this package's doc comment); if that fails, or names another network,
// the endpoint is skipped entirely for this poll. Otherwise every other method is
// polled best-effort and merged into a single UpsertValidatorHealth call for this
// validator's own row, plus (when a roster epoch is known) a best-effort pass over
// get_all_vns's roster, which refreshes the last_checked_at of the other validators
// already recorded and writes nothing else. See this package's doc comment for which
// epoch each comes from.
func (h *VNHealth) pollOne(ctx context.Context, ep Endpoint) error {
	identity, err := ep.Client.GetIdentity(ctx)
	if err != nil {
		return fmt.Errorf("get_identity: %w", err)
	}
	if err := checkNetwork(identity, h.network); err != nil {
		return err
	}

	self := identity.PublicKey.String()
	who := ep.Label + " (" + self + ")"
	health := db.ValidatorHealth{PublicKey: self}
	// rosterEpoch is the epoch whose roster get_all_vns is asked for.
	var rosterEpoch *uint64

	status, err := ep.Client.GetConsensusStatus(ctx)
	if err != nil {
		log.Printf("vnhealth: %s: get_consensus_status: %v (continuing with partial data)", who, err)
	} else {
		state := string(status.State)
		health.ConsensusStatus = &state
		// The consensus epoch is the pacemaker's: shown, never recorded.
		log.Printf("vnhealth: %s: consensus %q at epoch %d, height %d", who, state, status.Epoch, status.Height)
	}

	if stats, err := ep.Client.GetEpochManagerStats(ctx); err != nil {
		log.Printf("vnhealth: %s: get_epoch_manager_stats: %v (continuing with partial data)", who, err)
	} else {
		current := stats.CurrentEpoch
		rosterEpoch = &current
		if ci := stats.CommitteeInfo; ci != nil {
			// See this package's doc comment for why CommitteeInfo (not get_committee)
			// is the real source for this validator's OWN shard_group, and why its
			// epoch, not the consensus epoch, goes with it.
			epoch, start, end := ci.Epoch, ci.ShardGroup.Start, ci.ShardGroup.EndInclusive
			health.LastSeenEpoch = &epoch
			health.ShardGroupStart = &start
			health.ShardGroupEndInclusive = &end
		}
	}
	if rosterEpoch == nil && status != nil && status.State.IsRunning() {
		epoch := status.Epoch
		rosterEpoch = &epoch
	}

	if err := h.store.UpsertValidatorHealth(ctx, health); err != nil {
		return fmt.Errorf("upsert validator health for %s: %w", self, err)
	}

	// Best-effort: the roster of get_all_vns, when a roster epoch is known from one of
	// the calls above. An entry has no shard group, so it gives no epoch: the upsert
	// only refreshes last_checked_at of a validator already recorded (see this
	// package's doc comment). A failure here doesn't fail the whole poll - this
	// validator's own row (above) is the one piece of data this endpoint is
	// authoritative for; the rest of the roster is supplementary.
	if rosterEpoch != nil {
		if vns, err := ep.Client.GetAllVNs(ctx, *rosterEpoch); err != nil {
			log.Printf("vnhealth: %s: get_all_vns: %v", who, err)
		} else {
			for _, vn := range vns.VNs {
				key := vn.PublicKey.String()
				if key == self {
					continue // its own row is written above
				}
				if err := h.store.UpsertValidatorHealth(ctx, db.ValidatorHealth{PublicKey: key}); err != nil {
					log.Printf("vnhealth: %s: upsert roster entry %s: %v", who, key, err)
				}
			}
		}
	}

	// get_comms_stats/get_connections: observability-only for v1 - see this
	// package's doc comment for why there's no validators-table column for either.
	if comms, err := ep.Client.GetCommsStats(ctx); err != nil {
		log.Printf("vnhealth: %s: get_comms_stats: %v", who, err)
	} else {
		// The node writes connection_status as free text: quoted, so that it cannot
		// start a log line of its own.
		log.Printf("vnhealth: %s: comms status = %q", who, comms.ConnectionStatus)
	}
	if conns, err := ep.Client.GetConnections(ctx); err != nil {
		log.Printf("vnhealth: %s: get_connections: %v", who, err)
	} else {
		log.Printf("vnhealth: %s: %d active connection(s)", who, len(conns.Connections))
	}

	return nil
}
