package burnclaim

import "github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle"

// KnownBaseLayerConfirmations maps each Ootle network to its base_layer_confirmations
// consensus constant: the number of L1 blocks validators deliberately lag behind the
// L1 tip, so a burn mined in a given block cannot be claimed before that many more
// blocks are mined (see this package's doc comment and claim-burn.mdx's "Claims are
// delayed by the confirmation depth" aside).
//
// Read from crates/consensus/src/consensus_constants.rs at tari-ootle v0.57.0
// (015986c1e60e7303747b9ddf514d6f5de365bf3e), not taken from any summary:
//
//	ConsensusConstants::MAINNET.base_layer_confirmations   = 780  (lines 297, 306)
//	ConsensusConstants::ESMERALDA.base_layer_confirmations = 100  (lines 245-246)
//	ConsensusConstants::TESTNET.base_layer_confirmations   = 100  (lines 357-358)
//	ConsensusConstants::devnet(_).base_layer_confirmations = 3    (lines 422, 424)
//
// and From<Network> for ConsensusConstants (line 498) picks them per network:
// MainNet -> mainnet(), Esmeralda -> esmeralda(), StageNet, NextNet and Igor ->
// testnet(), LocalNet -> DEVNET. Every network ootle.Networks() lists has an entry
// (TestKnownBaseLayerConfirmations_EveryOotleNetwork checks it), so the map only
// lacks a network that go-tari-grpc-lib does not know either; cmd/burnclaim refuses
// to guess one then, and needs -confirmation-lag.
var KnownBaseLayerConfirmations = map[ootle.Network]uint64{
	ootle.MainNet:   780,
	ootle.Esmeralda: 100,
	ootle.StageNet:  100,
	ootle.NextNet:   100,
	ootle.Igor:      100,
	ootle.LocalNet:  3,
}

// DefaultExtraStuckBlocks is the default number of L1 blocks a burn may sit
// unclaimed PAST its network's real base_layer_confirmations lag before
// DetectStuck may flag it 'stuck' (it also needs the indexer to say it has no claim
// tombstone for it) - see StuckThreshold. Per DISPATCH_BRIEF.md: "a
// sane configurable default like 1000 extra blocks" on top of the real per-network
// confirmation lag, not a single universal number that ignores it. Callers should
// treat this as a starting point, not a tuned production value - v1 has no
// operational data yet on how long legitimate claims actually take beyond the
// confirmation window.
const DefaultExtraStuckBlocks = 1000

// StuckThreshold returns the total number of L1 blocks (since burn_height) a burn
// may remain unclaimed before it is considered stuck: the network's real
// confirmation lag PLUS a configurable extra margin, per DISPATCH_BRIEF.md's
// explicit instruction not to flag every fresh, still-within-confirmation-window
// burn as stuck.
func StuckThreshold(confirmationLag, extraBlocks uint64) uint64 {
	return confirmationLag + extraBlocks
}

// IsStuck reports whether a pending burn mined at burnHeight should be considered
// stuck, given the current L1 tip height and a threshold (see StuckThreshold) - true
// exactly when the burn is older than the threshold AND still has no claim (the
// caller is expected to only call this for rows already known to be 'pending', i.e.
// not yet claimed).
func IsStuck(burnHeight, tipHeight, threshold uint64) bool {
	if tipHeight <= burnHeight {
		return false // not even mined yet from this node's view (shouldn't happen for an already-recorded burn, but never treat it as "old" if so)
	}
	return tipHeight-burnHeight > threshold
}
