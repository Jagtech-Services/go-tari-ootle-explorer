package vnhealth

import (
	"bytes"
	"context"
	"errors"
	"log"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle"
	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle/validatornode"

	"github.com/Jagtech-Services/go-tari-ootle-explorer/internal/db"
)

// The fakes in this file answer what a v0.57 node on esmeralda answers: 64-hex
// public keys, 80-hex shard keys, protocol_version "/tari/esmeralda/0.0.1", shard
// groups within 1-256 (shard 0 is the global shard). selfKeyHex and otherKeyHex are the two validators of
// testdata/v057/get_all_vns.json, whose first is the node of get_identity.json.
const (
	selfKeyHex        = "10780fe1b4d31f8350e4b881dccd8f8210ce056050ac6dd8cca88ca16710b044"
	otherKeyHex       = "c480fe3a76f03dcdce8d7c85ac7d0001ec97b667260172709b23818c8707e503"
	selfShardKeyHex   = "0f37a1c90e6d2b4f81c3d5e7f9a1b3c5d7e9f1a3b5c7d9e1f3a5b7c9d1e3f5a70000000000000000"
	otherShardKeyHex  = "a4c2e6081b3d5f7092b4d6f8a0c2e4f6182a3c4e5f607182a3b4c5d6e7f809100000000000000000"
	esmeraldaProtocol = "/tari/esmeralda/0.0.1"
)

func mustKey(t *testing.T, s string) validatornode.PublicKey {
	t.Helper()
	k, err := validatornode.ParsePublicKey(s)
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func mustShardKey(t *testing.T, s string) validatornode.SubstateAddress {
	t.Helper()
	a, err := validatornode.ParseSubstateAddress(s)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

// fakeVNClient is an in-memory VNClient double, with no network and no JSON-RPC.
// vnhealth_wire_test.go runs the real client instead.
type fakeVNClient struct {
	identity    *validatornode.GetIdentityResponse
	identityErr error

	consensusStatus    *validatornode.GetConsensusStatusResponse
	consensusStatusErr error

	epochManagerStats    *validatornode.GetEpochManagerStatsResponse
	epochManagerStatsErr error

	allVNs    *validatornode.GetAllVNsResponse
	allVNsErr error

	commsStats    *validatornode.GetCommsStatsResponse
	commsStatsErr error

	connections    *validatornode.GetConnectionsResponse
	connectionsErr error

	// calls records how many times each method was invoked.
	getIdentityCalls          int
	getConsensusStatusCalls   int
	getEpochManagerStatsCalls int
	getAllVNsCalls            int
	getCommsStatsCalls        int
	getConnectionsCalls       int
	lastAllVNsEpoch           uint64
}

func (f *fakeVNClient) GetIdentity(ctx context.Context) (*validatornode.GetIdentityResponse, error) {
	f.getIdentityCalls++
	if f.identityErr != nil {
		return nil, f.identityErr
	}
	return f.identity, nil
}

func (f *fakeVNClient) GetConsensusStatus(ctx context.Context) (*validatornode.GetConsensusStatusResponse, error) {
	f.getConsensusStatusCalls++
	if f.consensusStatusErr != nil {
		return nil, f.consensusStatusErr
	}
	return f.consensusStatus, nil
}

func (f *fakeVNClient) GetEpochManagerStats(ctx context.Context) (*validatornode.GetEpochManagerStatsResponse, error) {
	f.getEpochManagerStatsCalls++
	if f.epochManagerStatsErr != nil {
		return nil, f.epochManagerStatsErr
	}
	return f.epochManagerStats, nil
}

func (f *fakeVNClient) GetAllVNs(ctx context.Context, epoch uint64) (*validatornode.GetAllVNsResponse, error) {
	f.getAllVNsCalls++
	f.lastAllVNsEpoch = epoch
	if f.allVNsErr != nil {
		return nil, f.allVNsErr
	}
	return f.allVNs, nil
}

func (f *fakeVNClient) GetCommsStats(ctx context.Context) (*validatornode.GetCommsStatsResponse, error) {
	f.getCommsStatsCalls++
	if f.commsStatsErr != nil {
		return nil, f.commsStatsErr
	}
	return f.commsStats, nil
}

func (f *fakeVNClient) GetConnections(ctx context.Context) (*validatornode.GetConnectionsResponse, error) {
	f.getConnectionsCalls++
	if f.connectionsErr != nil {
		return nil, f.connectionsErr
	}
	return f.connections, nil
}

// callsAfterIdentity is the number of calls the fake answered after get_identity.
func (f *fakeVNClient) callsAfterIdentity() int {
	return f.getConsensusStatusCalls + f.getEpochManagerStatsCalls + f.getAllVNsCalls +
		f.getCommsStatsCalls + f.getConnectionsCalls
}

// fakeStore is an in-memory Store double, recording every upsert for assertions.
type fakeStore struct {
	upserts          []db.ValidatorHealth
	upsertErrFor     map[string]error // public_key -> error to return for that upsert
	defaultUpsertErr error
}

func newFakeStore() *fakeStore {
	return &fakeStore{upsertErrFor: make(map[string]error)}
}

func (f *fakeStore) UpsertValidatorHealth(ctx context.Context, v db.ValidatorHealth) error {
	if err, ok := f.upsertErrFor[v.PublicKey]; ok {
		return err
	}
	if f.defaultUpsertErr != nil {
		return f.defaultUpsertErr
	}
	f.upserts = append(f.upserts, v)
	return nil
}

// find returns the first upsert for publicKey: for the polled node, its own row.
func (f *fakeStore) find(publicKey string) (db.ValidatorHealth, bool) {
	for _, u := range f.upserts {
		if u.PublicKey == publicKey {
			return u, true
		}
	}
	return db.ValidatorHealth{}, false
}

// count returns the number of upserts for publicKey.
func (f *fakeStore) count(publicKey string) int {
	n := 0
	for _, u := range f.upserts {
		if u.PublicKey == publicKey {
			n++
		}
	}
	return n
}

// sampleIdentity is the get_identity answer of an esmeralda node whose public key is
// keyHex.
func sampleIdentity(t *testing.T, keyHex string) *validatornode.GetIdentityResponse {
	t.Helper()
	return &validatornode.GetIdentityResponse{
		PeerID:             "12D3L7AUxJ5fk7wTmMEW9cZ1g8q2kUj3rXbN4sYv6pHa9dWeRtQ",
		PublicKey:          mustKey(t, keyHex),
		PublicAddresses:    []string{"/ip4/127.0.0.1/tcp/18000"},
		SupportedProtocols: []string{"/tari/validator/1.0.0"},
		ProtocolVersion:    esmeraldaProtocol,
		UserAgent:          "/tari/validator/0.57.0",
	}
}

// healthyClient is a fake esmeralda node whose public key is keyHex and whose every
// call succeeds, in epoch 1 with no committee and an empty roster.
func healthyClient(t *testing.T, keyHex string) *fakeVNClient {
	t.Helper()
	return &fakeVNClient{
		identity:          sampleIdentity(t, keyHex),
		consensusStatus:   &validatornode.GetConsensusStatusResponse{Epoch: 1, Height: 1, State: validatornode.ConsensusRunning},
		epochManagerStats: &validatornode.GetEpochManagerStatsResponse{CurrentEpoch: 1},
		allVNs:            &validatornode.GetAllVNsResponse{},
		commsStats:        &validatornode.GetCommsStatsResponse{ConnectionStatus: validatornode.ConnectionOnline},
		connections:       &validatornode.GetConnectionsResponse{},
	}
}

// captureLog sends the standard logger's output to a buffer until the test ends.
func captureLog(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	prevOut, prevFlags := log.Writer(), log.Flags()
	log.SetOutput(&buf)
	log.SetFlags(0)
	t.Cleanup(func() {
		log.SetOutput(prevOut)
		log.SetFlags(prevFlags)
	})
	return &buf
}

// TestPoll_ZeroEndpoints_NoOpNoError confirms a network with no configured VN
// endpoints (a valid, expected state - see AGENTS.md/DISPATCH_BRIEF.md) doesn't error
// or panic, and logs the "no VN endpoints configured" message exactly ONCE across
// multiple Poll calls, not once per call.
func TestPoll_ZeroEndpoints_NoOpNoError(t *testing.T) {
	logBuf := captureLog(t)

	store := newFakeStore()
	h := New(nil, ootle.Esmeralda, store)

	for i := 0; i < 3; i++ {
		if err := h.Poll(context.Background()); err != nil {
			t.Fatalf("Poll() [%d] error = %v, want nil", i, err)
		}
	}

	if len(store.upserts) != 0 {
		t.Errorf("len(upserts) = %d, want 0", len(store.upserts))
	}
	logged := strings.Count(logBuf.String(), "no validator JSON-RPC endpoints configured")
	if logged != 1 {
		t.Errorf("logged the no-endpoints message %d times, want exactly 1", logged)
	}
}

// TestPoll_FullySuccessfulPoll_UpsertsSelfAndEnrichesRoster covers the "everything
// succeeds" path: get_identity + get_consensus_status + get_epoch_manager_stats (with
// a non-nil committee_info) + get_all_vns (roster including a second validator) all
// succeed. Confirms the polled validator's own row gets full data (epoch, shard
// group, consensus status) and the OTHER roster entry gets an upsert of its public
// key only, which refreshes its row's last_checked_at: vnhealth has no shard group
// for other roster members, so it records no epoch for them either (see pollOne's
// doc comment).
func TestPoll_FullySuccessfulPoll_UpsertsSelfAndEnrichesRoster(t *testing.T) {
	logBuf := captureLog(t)

	client := &fakeVNClient{
		identity: sampleIdentity(t, selfKeyHex),
		consensusStatus: &validatornode.GetConsensusStatusResponse{
			Epoch:  10990,
			Height: 1794,
			State:  validatornode.ConsensusRunning,
		},
		epochManagerStats: &validatornode.GetEpochManagerStatsResponse{
			CurrentEpoch: 10990,
			IsValid:      true,
			CommitteeInfo: &validatornode.CommitteeInfo{
				NumShards:            validatornode.P256,
				NumShardGroupMembers: 4,
				NumCommittees:        2,
				ShardGroup:           validatornode.ShardGroup{Start: 1, EndInclusive: 128},
				Epoch:                10990,
				TotalPower:           4,
			},
		},
		allVNs: &validatornode.GetAllVNsResponse{
			VNs: []validatornode.BaseLayerValidatorNode{
				{PublicKey: mustKey(t, selfKeyHex), ShardKey: mustShardKey(t, selfShardKeyHex)},
				{PublicKey: mustKey(t, otherKeyHex), ShardKey: mustShardKey(t, otherShardKeyHex)},
			},
		},
		commsStats:  &validatornode.GetCommsStatsResponse{ConnectionStatus: validatornode.ConnectionOnline},
		connections: &validatornode.GetConnectionsResponse{},
	}
	store := newFakeStore()
	h := New([]Endpoint{{Label: "vn[0]", Client: client}}, ootle.Esmeralda, store)

	if err := h.Poll(context.Background()); err != nil {
		t.Fatalf("Poll() error = %v", err)
	}

	self, ok := store.find(selfKeyHex)
	if !ok {
		t.Fatalf("expected an upsert for %s", selfKeyHex)
	}
	if self.LastSeenEpoch == nil || *self.LastSeenEpoch != 10990 {
		t.Errorf("self.LastSeenEpoch = %v, want 10990", self.LastSeenEpoch)
	}
	if self.ShardGroupStart == nil || *self.ShardGroupStart != 1 {
		t.Errorf("self.ShardGroupStart = %v, want 1", self.ShardGroupStart)
	}
	if self.ShardGroupEndInclusive == nil || *self.ShardGroupEndInclusive != 128 {
		t.Errorf("self.ShardGroupEndInclusive = %v, want 128", self.ShardGroupEndInclusive)
	}
	if self.ConsensusStatus == nil || *self.ConsensusStatus != "Running" {
		t.Errorf("self.ConsensusStatus = %v, want Running", self.ConsensusStatus)
	}

	other, ok := store.find(otherKeyHex)
	if !ok {
		t.Fatalf("expected an upsert for %s (from get_all_vns)", otherKeyHex)
	}
	if other != (db.ValidatorHealth{PublicKey: otherKeyHex}) {
		t.Errorf("other = %+v, want its public key only (vnhealth has no shard group for non-self roster entries, so no epoch either)", other)
	}
	if len(store.upserts) != 2 {
		t.Errorf("len(upserts) = %d, want 2 (self once, the other roster entry once)", len(store.upserts))
	}

	if client.getAllVNsCalls != 1 {
		t.Errorf("getAllVNsCalls = %d, want 1", client.getAllVNsCalls)
	}
	if client.lastAllVNsEpoch != 10990 {
		t.Errorf("lastAllVNsEpoch = %d, want 10990", client.lastAllVNsEpoch)
	}
	if client.getCommsStatsCalls != 1 || client.getConnectionsCalls != 1 {
		t.Errorf("getCommsStatsCalls/getConnectionsCalls = %d/%d, want 1/1 (observability calls, always attempted)",
			client.getCommsStatsCalls, client.getConnectionsCalls)
	}
	for _, want := range []string{
		"vnhealth: vn[0] (" + selfKeyHex + "): consensus \"Running\" at epoch 10990, height 1794",
		"vnhealth: vn[0] (" + selfKeyHex + "): comms status = \"Online\"",
	} {
		if !strings.Contains(logBuf.String(), want) {
			t.Errorf("log = %q, want it to contain %q", logBuf.String(), want)
		}
	}
}

// committeeStats is a get_epoch_manager_stats answer for a node registered in the
// current epoch, in the shard group start-end of a P256 network of two committees.
func committeeStats(epoch uint64, start, end uint32) *validatornode.GetEpochManagerStatsResponse {
	return &validatornode.GetEpochManagerStatsResponse{
		CurrentEpoch:              epoch,
		IsValid:                   true,
		IsInitialScanningComplete: true,
		CommitteeInfo: &validatornode.CommitteeInfo{
			NumShards:            validatornode.P256,
			NumShardGroupMembers: 4,
			NumCommittees:        2,
			ShardGroup:           validatornode.ShardGroup{Start: start, EndInclusive: end},
			Epoch:                epoch,
			TotalPower:           4,
		},
	}
}

// TestPoll_ConsensusInitialising_NoEpochZero: while consensus has not entered an epoch
// its epoch is 0 (the pacemaker's default view). The own row takes the epoch manager's
// epoch with its shard group, and get_all_vns is asked for that epoch, never for 0.
func TestPoll_ConsensusInitialising_NoEpochZero(t *testing.T) {
	captureLog(t)
	client := healthyClient(t, selfKeyHex)
	client.consensusStatus = &validatornode.GetConsensusStatusResponse{Epoch: 0, Height: 0, State: validatornode.ConsensusInitialising}
	client.epochManagerStats = committeeStats(10990, 1, 128)
	store := newFakeStore()

	if err := New([]Endpoint{{Label: "vn[0]", Client: client}}, ootle.Esmeralda, store).Poll(context.Background()); err != nil {
		t.Fatalf("Poll() error = %v", err)
	}
	self, _ := store.find(selfKeyHex)
	if self.LastSeenEpoch == nil || *self.LastSeenEpoch != 10990 ||
		self.ShardGroupStart == nil || *self.ShardGroupStart != 1 || self.ShardGroupEndInclusive == nil || *self.ShardGroupEndInclusive != 128 {
		t.Errorf("self = %+v, want epoch 10990 and shard group 1-128", self)
	}
	if self.ConsensusStatus == nil || *self.ConsensusStatus != "Initialising" {
		t.Errorf("self.ConsensusStatus = %v, want Initialising", self.ConsensusStatus)
	}
	if client.getAllVNsCalls != 1 || client.lastAllVNsEpoch != 10990 {
		t.Errorf("get_all_vns called %d time(s), last for epoch %d; want once, for 10990", client.getAllVNsCalls, client.lastAllVNsEpoch)
	}
}

// TestPoll_IdleNoCommittee_NoEpoch: a node in no committee (committee_info null, as
// in the library's get_consensus_status_no_committee and
// get_epoch_manager_stats_unregistered fixtures) records its consensus state only.
func TestPoll_IdleNoCommittee_NoEpoch(t *testing.T) {
	captureLog(t)
	client := healthyClient(t, selfKeyHex)
	client.consensusStatus = &validatornode.GetConsensusStatusResponse{Epoch: 10990, Height: 0, State: validatornode.ConsensusIdle}
	client.epochManagerStats = &validatornode.GetEpochManagerStatsResponse{CurrentEpoch: 10990, IsInitialScanningComplete: true}
	store := newFakeStore()

	if err := New([]Endpoint{{Label: "vn[0]", Client: client}}, ootle.Esmeralda, store).Poll(context.Background()); err != nil {
		t.Fatalf("Poll() error = %v", err)
	}
	self, _ := store.find(selfKeyHex)
	if self.LastSeenEpoch != nil || self.ShardGroupStart != nil || self.ShardGroupEndInclusive != nil {
		t.Errorf("self = %+v, want no epoch and no shard group", self)
	}
	if self.ConsensusStatus == nil || *self.ConsensusStatus != "Idle" {
		t.Errorf("self.ConsensusStatus = %v, want Idle", self.ConsensusStatus)
	}
	if client.lastAllVNsEpoch != 10990 {
		t.Errorf("get_all_vns epoch = %d, want the epoch manager's 10990", client.lastAllVNsEpoch)
	}
}

// TestPoll_EpochAndShardGroupComeFromCommitteeInfo: at an epoch boundary consensus can
// still be in the previous epoch. The own row's epoch is the one its shard group is
// for, committee_info's, not the consensus epoch.
func TestPoll_EpochAndShardGroupComeFromCommitteeInfo(t *testing.T) {
	captureLog(t)
	client := healthyClient(t, selfKeyHex)
	client.consensusStatus = &validatornode.GetConsensusStatusResponse{Epoch: 10989, Height: 2210, State: validatornode.ConsensusRunning}
	client.epochManagerStats = committeeStats(10990, 129, 256)
	client.allVNs = &validatornode.GetAllVNsResponse{VNs: []validatornode.BaseLayerValidatorNode{
		{PublicKey: mustKey(t, selfKeyHex), ShardKey: mustShardKey(t, selfShardKeyHex)},
		{PublicKey: mustKey(t, otherKeyHex), ShardKey: mustShardKey(t, otherShardKeyHex)},
	}}
	store := newFakeStore()

	if err := New([]Endpoint{{Label: "vn[0]", Client: client}}, ootle.Esmeralda, store).Poll(context.Background()); err != nil {
		t.Fatalf("Poll() error = %v", err)
	}
	self, _ := store.find(selfKeyHex)
	if self.LastSeenEpoch == nil || *self.LastSeenEpoch != 10990 ||
		self.ShardGroupStart == nil || *self.ShardGroupStart != 129 || self.ShardGroupEndInclusive == nil || *self.ShardGroupEndInclusive != 256 {
		t.Errorf("self = %+v, want epoch 10990 with shard group 129-256", self)
	}
	if client.lastAllVNsEpoch != 10990 {
		t.Errorf("get_all_vns epoch = %d, want 10990", client.lastAllVNsEpoch)
	}
	if n := store.count(selfKeyHex); n != 1 {
		t.Errorf("%d upserts for the node, want 1: its roster entry adds nothing to its own row", n)
	}
	if other, ok := store.find(otherKeyHex); !ok || other != (db.ValidatorHealth{PublicKey: otherKeyHex}) {
		t.Errorf("other = %+v (found %v), want its public key only", other, ok)
	}
}

// TestPoll_StatsFail_RosterOfRunningConsensusEpoch: without get_epoch_manager_stats
// the own row gets no epoch, but the roster is asked for the consensus epoch while
// consensus is Running. The consensus epoch is still recorded nowhere: the node's own
// roster entry adds nothing to its row, and another validator's entry is its public
// key only.
func TestPoll_StatsFail_RosterOfRunningConsensusEpoch(t *testing.T) {
	captureLog(t)
	client := healthyClient(t, selfKeyHex)
	client.consensusStatus = &validatornode.GetConsensusStatusResponse{Epoch: 10990, Height: 1794, State: validatornode.ConsensusRunning}
	client.epochManagerStatsErr = errors.New("get_epoch_manager_stats: timeout")
	client.allVNs = &validatornode.GetAllVNsResponse{VNs: []validatornode.BaseLayerValidatorNode{
		{PublicKey: mustKey(t, selfKeyHex), ShardKey: mustShardKey(t, selfShardKeyHex)},
		{PublicKey: mustKey(t, otherKeyHex), ShardKey: mustShardKey(t, otherShardKeyHex)},
	}}
	store := newFakeStore()

	if err := New([]Endpoint{{Label: "vn[0]", Client: client}}, ootle.Esmeralda, store).Poll(context.Background()); err != nil {
		t.Fatalf("Poll() error = %v", err)
	}
	if len(store.upserts) != 2 {
		t.Fatalf("upserts = %+v, want the own row then the other validator's roster entry", store.upserts)
	}
	own, roster := store.upserts[0], store.upserts[1]
	if own.PublicKey != selfKeyHex || own.LastSeenEpoch != nil || own.ShardGroupStart != nil || own.ConsensusStatus == nil || *own.ConsensusStatus != "Running" {
		t.Errorf("own row = %+v, want status Running only", own)
	}
	if roster != (db.ValidatorHealth{PublicKey: otherKeyHex}) {
		t.Errorf("roster entry = %+v, want the other validator's public key only", roster)
	}
	if client.lastAllVNsEpoch != 10990 {
		t.Errorf("get_all_vns epoch = %d, want the consensus epoch 10990", client.lastAllVNsEpoch)
	}
}

// TestPoll_EpochOnlyWithItsShardGroup: whatever a node answers, no upsert carries an
// epoch without the shard group of that epoch. A roster entry has no shard group, so
// it records no epoch: the row of a validator a node lists in epoch 10991 keeps the
// epoch and shard group last recorded for it, together.
func TestPoll_EpochOnlyWithItsShardGroup(t *testing.T) {
	roster := &validatornode.GetAllVNsResponse{VNs: []validatornode.BaseLayerValidatorNode{
		{PublicKey: mustKey(t, selfKeyHex), ShardKey: mustShardKey(t, selfShardKeyHex)},
		{PublicKey: mustKey(t, otherKeyHex), ShardKey: mustShardKey(t, otherShardKeyHex)},
	}}
	for name, setup := range map[string]func(c *fakeVNClient){
		"in a committee": func(c *fakeVNClient) {
			c.consensusStatus = &validatornode.GetConsensusStatusResponse{Epoch: 10991, Height: 5, State: validatornode.ConsensusRunning}
			c.epochManagerStats = committeeStats(10991, 1, 64)
		},
		"in no committee": func(c *fakeVNClient) {
			c.consensusStatus = &validatornode.GetConsensusStatusResponse{Epoch: 10991, State: validatornode.ConsensusIdle}
			c.epochManagerStats = &validatornode.GetEpochManagerStatsResponse{CurrentEpoch: 10991, IsInitialScanningComplete: true}
		},
		"no epoch manager stats": func(c *fakeVNClient) {
			c.consensusStatus = &validatornode.GetConsensusStatusResponse{Epoch: 10991, Height: 5, State: validatornode.ConsensusRunning}
			c.epochManagerStatsErr = errors.New("get_epoch_manager_stats: timeout")
		},
	} {
		t.Run(name, func(t *testing.T) {
			captureLog(t)
			client := healthyClient(t, selfKeyHex)
			client.allVNs = roster
			setup(client)
			store := newFakeStore()

			if err := New([]Endpoint{{Label: "vn[0]", Client: client}}, ootle.Esmeralda, store).Poll(context.Background()); err != nil {
				t.Fatalf("Poll() error = %v", err)
			}
			if client.getAllVNsCalls != 1 || client.lastAllVNsEpoch != 10991 {
				t.Fatalf("get_all_vns called %d time(s), for epoch %d; want once, for 10991", client.getAllVNsCalls, client.lastAllVNsEpoch)
			}
			for _, u := range store.upserts {
				if (u.LastSeenEpoch != nil) != (u.ShardGroupStart != nil && u.ShardGroupEndInclusive != nil) {
					t.Errorf("upsert %+v: an epoch without its shard group, or a shard group without its epoch", u)
				}
			}
			if other, ok := store.find(otherKeyHex); !ok || other != (db.ValidatorHealth{PublicKey: otherKeyHex}) {
				t.Errorf("other = %+v (found %v), want its public key only", other, ok)
			}
		})
	}
}

// TestPoll_StatsFail_ConsensusNotRunning_NoRoster: with neither the epoch manager's
// epoch nor a running consensus, no epoch is known and get_all_vns is not called.
func TestPoll_StatsFail_ConsensusNotRunning_NoRoster(t *testing.T) {
	for _, state := range []validatornode.ConsensusState{validatornode.ConsensusInitialising, validatornode.ConsensusSyncing, validatornode.ConsensusIdle} {
		t.Run(string(state), func(t *testing.T) {
			captureLog(t)
			client := healthyClient(t, selfKeyHex)
			client.consensusStatus = &validatornode.GetConsensusStatusResponse{Epoch: 0, State: state}
			client.epochManagerStatsErr = errors.New("get_epoch_manager_stats: timeout")
			store := newFakeStore()

			if err := New([]Endpoint{{Label: "vn[0]", Client: client}}, ootle.Esmeralda, store).Poll(context.Background()); err != nil {
				t.Fatalf("Poll() error = %v", err)
			}
			if client.getAllVNsCalls != 0 {
				t.Errorf("get_all_vns called for epoch %d, want no call", client.lastAllVNsEpoch)
			}
			if self, _ := store.find(selfKeyHex); self.LastSeenEpoch != nil {
				t.Errorf("self.LastSeenEpoch = %d, want unset", *self.LastSeenEpoch)
			}
		})
	}
}

// TestPoll_GetIdentityFails_SkipsEndpointEntirely confirms a get_identity failure
// (the cheapest liveness check) skips this endpoint entirely for this poll - no
// upsert happens at all (there's no public_key to key one on), and the failure is
// surfaced via Poll's returned error, under the endpoint's label.
func TestPoll_GetIdentityFails_SkipsEndpointEntirely(t *testing.T) {
	logBuf := captureLog(t)

	wantErr := errors.New("dial tcp: connection refused")
	client := &fakeVNClient{identityErr: wantErr}
	store := newFakeStore()
	h := New([]Endpoint{{Label: "vn[0]", Client: client}}, ootle.Esmeralda, store)

	err := h.Poll(context.Background())
	if err == nil || !errors.Is(err, wantErr) {
		t.Fatalf("Poll() error = %v, want wrapping %v", err, wantErr)
	}
	if want := "vn[0]: get_identity: " + wantErr.Error(); err.Error() != want {
		t.Errorf("Poll() error = %q, want %q", err, want)
	}
	if want := "vnhealth: poll vn[0]: get_identity: " + wantErr.Error(); !strings.Contains(logBuf.String(), want) {
		t.Errorf("log = %q, want it to contain %q", logBuf.String(), want)
	}
	if len(store.upserts) != 0 {
		t.Errorf("len(upserts) = %d, want 0 (no public_key to key an upsert on)", len(store.upserts))
	}
	if n := client.callsAfterIdentity(); n != 0 {
		t.Errorf("%d call(s) after get_identity failed, want 0", n)
	}
}

// TestPoll_WrongNetworkVNWritesNothing: a node of another Ootle network is skipped as
// soon as get_identity names its network, before anything is asked of it or written:
// its epochs, committees and roster are another network's.
func TestPoll_WrongNetworkVNWritesNothing(t *testing.T) {
	client := healthyClient(t, selfKeyHex)
	client.identity.ProtocolVersion = "/tari/nextnet/0.0.1"
	store := newFakeStore()
	h := New([]Endpoint{{Label: "vn[0]", Client: client}}, ootle.Esmeralda, store)

	err := h.Poll(context.Background())
	if !errors.Is(err, ErrWrongNetwork) {
		t.Fatalf("Poll() error = %v, want ErrWrongNetwork", err)
	}
	for _, want := range []string{"vn[0]: ", "takes part in nextnet", "records esmeralda"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("Poll() error = %q, want it to contain %q", err, want)
		}
	}
	if len(store.upserts) != 0 {
		t.Errorf("upserts = %+v, want none", store.upserts)
	}
	if n := client.callsAfterIdentity(); n != 0 {
		t.Errorf("%d call(s) after get_identity named another network, want 0", n)
	}

	// The same node, recorded as the network it takes part in, is polled.
	if err := New([]Endpoint{{Label: "vn[0]", Client: client}}, ootle.NextNet, store).Poll(context.Background()); err != nil {
		t.Fatalf("Poll() on nextnet: %v", err)
	}
	if _, ok := store.find(selfKeyHex); !ok {
		t.Errorf("no upsert for the nextnet node polled as nextnet")
	}
}

// TestPoll_UnreadableProtocolVersionWritesNothing: a get_identity answer whose
// protocol_version names no network this package can read is not taken for this
// network's, so the node is skipped as one of another network.
func TestPoll_UnreadableProtocolVersionWritesNothing(t *testing.T) {
	for _, pv := range []string{
		"",
		"/tari/esmeralda",
		"/tari/esmeralda/0.0",
		"tari/esmeralda/0.0.1",
		"/tari/Esmeralda/0.0.1",
		"/tari/devnet/0.0.1",
		"/minotari/esmeralda/0.0.1",
		"/tari/esmeralda/0.0.1/extra",
	} {
		t.Run(pv, func(t *testing.T) {
			client := healthyClient(t, selfKeyHex)
			client.identity.ProtocolVersion = pv
			store := newFakeStore()
			err := New([]Endpoint{{Label: "vn[0]", Client: client}}, ootle.Esmeralda, store).Poll(context.Background())
			if !errors.Is(err, ErrWrongNetwork) {
				t.Fatalf("Poll() error = %v, want ErrWrongNetwork", err)
			}
			if len(store.upserts) != 0 {
				t.Errorf("upserts = %+v, want none", store.upserts)
			}
			if n := client.callsAfterIdentity(); n != 0 {
				t.Errorf("%d call(s) after get_identity, want 0", n)
			}
		})
	}
}

// TestPoll_ConsensusStatusFails_StillEnrichesFromEpochManagerStats confirms a partial
// failure (get_consensus_status errors, but get_epoch_manager_stats still succeeds
// with a non-nil committee_info) still upserts shard_group AND falls back to
// committee_info's own epoch for last_seen_epoch, since consensus_status's epoch
// wasn't available this round - proving the two enrichment calls are independent, not
// a required chain.
func TestPoll_ConsensusStatusFails_StillEnrichesFromEpochManagerStats(t *testing.T) {
	client := &fakeVNClient{
		identity:           sampleIdentity(t, selfKeyHex),
		consensusStatusErr: errors.New("get_consensus_status: internal error"),
		epochManagerStats: &validatornode.GetEpochManagerStatsResponse{
			CurrentEpoch: 10991,
			IsValid:      true,
			CommitteeInfo: &validatornode.CommitteeInfo{
				NumShards:            validatornode.P256,
				NumShardGroupMembers: 4,
				NumCommittees:        2,
				ShardGroup:           validatornode.ShardGroup{Start: 129, EndInclusive: 256},
				Epoch:                10991,
				TotalPower:           4,
			},
		},
		allVNs:      &validatornode.GetAllVNsResponse{},
		commsStats:  &validatornode.GetCommsStatsResponse{ConnectionStatus: validatornode.ConnectionOnline},
		connections: &validatornode.GetConnectionsResponse{},
	}
	store := newFakeStore()
	h := New([]Endpoint{{Label: "vn[0]", Client: client}}, ootle.Esmeralda, store)

	if err := h.Poll(context.Background()); err != nil {
		t.Fatalf("Poll() error = %v, want nil (get_consensus_status failing shouldn't fail the whole poll)", err)
	}

	self, ok := store.find(selfKeyHex)
	if !ok {
		t.Fatalf("expected an upsert for %s", selfKeyHex)
	}
	if self.ConsensusStatus != nil {
		t.Errorf("self.ConsensusStatus = %v, want nil (get_consensus_status failed)", self.ConsensusStatus)
	}
	if self.LastSeenEpoch == nil || *self.LastSeenEpoch != 10991 {
		t.Errorf("self.LastSeenEpoch = %v, want 10991 (falls back to committee_info's epoch)", self.LastSeenEpoch)
	}
	if self.ShardGroupStart == nil || *self.ShardGroupStart != 129 {
		t.Errorf("self.ShardGroupStart = %v, want 129", self.ShardGroupStart)
	}
	if self.ShardGroupEndInclusive == nil || *self.ShardGroupEndInclusive != 256 {
		t.Errorf("self.ShardGroupEndInclusive = %v, want 256", self.ShardGroupEndInclusive)
	}
	if client.lastAllVNsEpoch != 10991 {
		t.Errorf("lastAllVNsEpoch = %d, want 10991 (fallback epoch used for get_all_vns too)", client.lastAllVNsEpoch)
	}
}

// TestPoll_NilCommitteeInfo_LeavesShardGroupUnset confirms a nil committee_info (the
// real handler's own behavior when the validator isn't registered for the epoch - see
// validatornode.GetEpochManagerStatsResponse.CommitteeInfo) results in a
// ValidatorHealth with nil ShardGroupStart/EndInclusive, not zero values - preserving
// UpsertValidatorHealth's "nil means unknown, don't touch" merge semantics
// (internal/db) end to end.
func TestPoll_NilCommitteeInfo_LeavesShardGroupUnset(t *testing.T) {
	client := &fakeVNClient{
		identity: sampleIdentity(t, selfKeyHex),
		consensusStatus: &validatornode.GetConsensusStatusResponse{
			Epoch: 5, Height: 1, State: validatornode.ConsensusInitialising,
		},
		epochManagerStats: &validatornode.GetEpochManagerStatsResponse{
			CurrentEpoch:  5,
			CommitteeInfo: nil, // not registered
		},
		allVNs:      &validatornode.GetAllVNsResponse{},
		commsStats:  &validatornode.GetCommsStatsResponse{ConnectionStatus: validatornode.ConnectionOffline},
		connections: &validatornode.GetConnectionsResponse{},
	}
	store := newFakeStore()
	h := New([]Endpoint{{Label: "vn[0]", Client: client}}, ootle.Esmeralda, store)

	if err := h.Poll(context.Background()); err != nil {
		t.Fatalf("Poll() error = %v", err)
	}

	self, ok := store.find(selfKeyHex)
	if !ok {
		t.Fatalf("expected an upsert for %s", selfKeyHex)
	}
	if self.ShardGroupStart != nil || self.ShardGroupEndInclusive != nil {
		t.Errorf("self.ShardGroup = [%v,%v], want both nil", self.ShardGroupStart, self.ShardGroupEndInclusive)
	}
	if self.ConsensusStatus == nil || *self.ConsensusStatus != "Initialising" {
		t.Errorf("self.ConsensusStatus = %v, want Initialising", self.ConsensusStatus)
	}
	if self.LastSeenEpoch != nil {
		t.Errorf("self.LastSeenEpoch = %d, want unset (no committee_info; the consensus epoch is not recorded)", *self.LastSeenEpoch)
	}
	if client.lastAllVNsEpoch != 5 {
		t.Errorf("get_all_vns epoch = %d, want the epoch manager's 5", client.lastAllVNsEpoch)
	}
}

// TestPoll_MultipleEndpoints_OneFailingDoesNotBlockOthers confirms independent
// endpoints are each polled regardless of another endpoint's failure - a single dead
// VN doesn't prevent the others from being health-checked - and that the joined
// error names only the failing endpoint, by its label.
func TestPoll_MultipleEndpoints_OneFailingDoesNotBlockOthers(t *testing.T) {
	failing := &fakeVNClient{identityErr: errors.New("boom")}
	healthy := healthyClient(t, otherKeyHex)
	store := newFakeStore()
	h := New([]Endpoint{
		{Label: "vn[0]", Client: failing},
		{Label: "vn[1]", Client: healthy},
	}, ootle.Esmeralda, store)

	err := h.Poll(context.Background())
	if err == nil {
		t.Fatal("expected a non-nil joined error (one endpoint failed)")
	}
	if want := "vn[0]: get_identity: boom"; err.Error() != want {
		t.Errorf("Poll() error = %q, want %q", err, want)
	}

	if _, ok := store.find(otherKeyHex); !ok {
		t.Errorf("expected the healthy endpoint's validator to still be upserted despite the other endpoint failing")
	}
	if healthy.getIdentityCalls != 1 {
		t.Errorf("healthy.getIdentityCalls = %d, want 1", healthy.getIdentityCalls)
	}
}

// TestPoll_StoreErrorPropagates confirms a Store failure (e.g. a real DB error)
// surfaces via Poll's returned error rather than being silently swallowed.
func TestPoll_StoreErrorPropagates(t *testing.T) {
	wantErr := errors.New("db boom")
	client := healthyClient(t, selfKeyHex)
	store := newFakeStore()
	store.defaultUpsertErr = wantErr
	h := New([]Endpoint{{Label: "vn[0]", Client: client}}, ootle.Esmeralda, store)

	err := h.Poll(context.Background())
	if err == nil || !errors.Is(err, wantErr) {
		t.Fatalf("Poll() error = %v, want wrapping %v", err, wantErr)
	}
}

// TestFollow_PollsUntilContextCancelled confirms Follow ticks at least twice within a
// bounded window and then returns cleanly once ctx is cancelled - same shape as
// internal/explorer's TestFollow_PollsUntilContextCancelled.
func TestFollow_PollsUntilContextCancelled(t *testing.T) {
	client := healthyClient(t, selfKeyHex)
	store := newFakeStore()
	h := New([]Endpoint{{Label: "vn[0]", Client: client}}, ootle.Esmeralda, store)

	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
	defer cancel()

	err := h.Follow(ctx, 5*time.Millisecond)
	if err == nil || ctx.Err() == nil {
		t.Fatalf("Follow() error = %v, ctx.Err() = %v, want a context-cancellation error", err, ctx.Err())
	}
	if client.getIdentityCalls < 2 {
		t.Errorf("getIdentityCalls = %d, want >= 2", client.getIdentityCalls)
	}
}

func TestNewEndpoints_LabelsEachURLByItsIndex(t *testing.T) {
	endpoints, err := NewEndpoints([]string{"http://127.0.0.1:18200", "https://vn.example:18200/json_rpc"})
	if err != nil {
		t.Fatalf("NewEndpoints() error = %v", err)
	}
	if len(endpoints) != 2 {
		t.Fatalf("len(endpoints) = %d, want 2", len(endpoints))
	}
	for i, want := range []string{"vn[0]", "vn[1]"} {
		if endpoints[i].Label != want {
			t.Errorf("endpoints[%d].Label = %q, want %q", i, endpoints[i].Label, want)
		}
		if c, ok := endpoints[i].Client.(*validatornode.Client); !ok || c == nil {
			t.Errorf("endpoints[%d].Client = %T, want a *validatornode.Client", i, endpoints[i].Client)
		}
	}

	none, err := NewEndpoints(nil)
	if err != nil || len(none) != 0 {
		t.Errorf("NewEndpoints(nil) = %v, %v; want no endpoints and no error", none, err)
	}
}

// TestNewEndpoints_RejectsBadURLWithoutEchoingIt: a URL the client refuses fails the
// whole configuration, under its label: the URL may carry credentials.
func TestNewEndpoints_RejectsBadURLWithoutEchoingIt(t *testing.T) {
	_, err := NewEndpoints([]string{"http://127.0.0.1:18200", "ftp://alice:s3cret@vn.example/json_rpc"})
	if err == nil {
		t.Fatal("NewEndpoints() error = nil, want the ftp URL refused")
	}
	if !strings.Contains(err.Error(), "validator endpoint vn[1]") {
		t.Errorf("error = %q, want it to name vn[1]", err)
	}
	for _, secret := range []string{"s3cret", "alice", "vn.example"} {
		if strings.Contains(err.Error(), secret) {
			t.Errorf("error = %q, want no %q from the URL", err, secret)
		}
	}
}

// TestPoll_NoEndpointSecretsInLogsOrErrors runs the real client against a URL that
// carries credentials and a token, at an address nothing listens on: neither the
// poll's error nor its log lines may carry any of them.
func TestPoll_NoEndpointSecretsInLogsOrErrors(t *testing.T) {
	logBuf := captureLog(t)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	if err := ln.Close(); err != nil {
		t.Fatal(err)
	}

	endpoints, err := NewEndpoints([]string{"http://alice:s3cret@" + addr + "/json_rpc?token=t0k"},
		validatornode.WithDefaultTimeout(5*time.Second))
	if err != nil {
		t.Fatalf("NewEndpoints() error = %v", err)
	}
	store := newFakeStore()
	err = New(endpoints, ootle.Esmeralda, store).Poll(context.Background())
	if err == nil {
		t.Fatal("Poll() error = nil, want get_identity to fail")
	}
	if !strings.HasPrefix(err.Error(), "vn[0]: get_identity: ") {
		t.Errorf("Poll() error = %q, want it to start with the label", err)
	}
	for _, where := range []struct{ name, text string }{{"error", err.Error()}, {"log", logBuf.String()}} {
		for _, secret := range []string{"s3cret", "t0k", "alice", "json_rpc?"} {
			if strings.Contains(where.text, secret) {
				t.Errorf("%s = %q, want no %q from the URL", where.name, where.text, secret)
			}
		}
	}
	if len(store.upserts) != 0 {
		t.Errorf("upserts = %+v, want none", store.upserts)
	}
}
