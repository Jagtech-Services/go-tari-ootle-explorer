package vnhealth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle"
	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle/validatornode"

	"github.com/Jagtech-Services/go-tari-ootle-explorer/internal/libfixture"
)

// The tests in this file run Poll against go-tari-grpc-lib's real validatornode client
// and an httptest server that answers as a v0.57 tari_validator_node's JSON-RPC
// endpoint does, with go-tari-grpc-lib's own fixtures (testdata/v057).

// TestV057FixturesMatchLibrary fails once a copy in testdata/v057 is no longer the
// library's fixture at the version go.mod pins.
func TestV057FixturesMatchLibrary(t *testing.T) {
	libfixture.CheckCopies(t, filepath.Join("testdata", "v057"), "ootle/validatornode/testdata")
}

func readFixture(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", "v057", name))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// fakeNode answers each JSON-RPC method with the body answers holds for it, and a
// method it holds none for as the node answers a method it does not know. It
// records the methods called, in order, and the params each was sent.
type fakeNode struct {
	t       *testing.T
	answers map[string][]byte

	mu     sync.Mutex
	calls  []string
	params map[string]json.RawMessage
}

// newFakeNode starts a fakeNode answering with answers (method -> fixture file in
// testdata/v057) and returns it with its base URL.
func newFakeNode(t *testing.T, answers map[string]string) (*fakeNode, string) {
	t.Helper()
	n := &fakeNode{t: t, answers: make(map[string][]byte), params: make(map[string]json.RawMessage)}
	for method, file := range answers {
		n.answers[method] = readFixture(t, file)
	}
	srv := httptest.NewUnstartedServer(n)
	srv.Config.ErrorLog = log.New(io.Discard, "", 0)
	srv.Start()
	t.Cleanup(srv.Close)
	return n, srv.URL
}

func (n *fakeNode) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost || r.URL.Path != "/json_rpc" {
		n.t.Errorf("request %s %s, want POST /json_rpc", r.Method, r.URL.Path)
		http.NotFound(w, r)
		return
	}
	var req struct {
		JSONRPC string          `json:"jsonrpc"`
		ID      uint64          `json:"id"`
		Method  string          `json:"method"`
		Params  json.RawMessage `json:"params"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.JSONRPC != "2.0" {
		n.t.Errorf("request body is not a JSON-RPC 2.0 request (%v)", err)
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	n.mu.Lock()
	n.calls = append(n.calls, req.Method)
	n.params[req.Method] = req.Params
	body, ok := n.answers[req.Method]
	n.mu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	if !ok {
		_, _ = fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%d,"error":{"code":-32601,"message":"Method not found"}}`, req.ID)
		return
	}
	_, _ = w.Write(body)
}

func (n *fakeNode) called() []string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return append([]string(nil), n.calls...)
}

func (n *fakeNode) paramsOf(method string) string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return string(n.params[method])
}

// v057Answers are the answers of a registered, running v0.57 node on esmeralda.
func v057Answers() map[string]string {
	return map[string]string{
		"get_identity":            "get_identity.json",
		"get_consensus_status":    "get_consensus_status.json",
		"get_epoch_manager_stats": "get_epoch_manager_stats.json",
		"get_all_vns":             "get_all_vns.json",
		"get_comms_stats":         "get_comms_stats.json",
		"get_connections":         "get_connections.json",
	}
}

// pollWire polls the node at baseURL as an explorer recording network.
func pollWire(t *testing.T, baseURL string, network ootle.Network) (*fakeStore, error) {
	t.Helper()
	endpoints, err := NewEndpoints([]string{baseURL}, validatornode.WithDefaultTimeout(10*time.Second))
	if err != nil {
		t.Fatalf("NewEndpoints() error = %v", err)
	}
	store := newFakeStore()
	return store, New(endpoints, network, store).Poll(context.Background())
}

func TestPoll_V057Wire(t *testing.T) {
	logs := captureLog(t)
	node, url := newFakeNode(t, v057Answers())

	store, err := pollWire(t, url, ootle.Esmeralda)
	if err != nil {
		t.Fatalf("Poll() error = %v", err)
	}

	wantCalls := []string{"get_identity", "get_consensus_status", "get_epoch_manager_stats", "get_all_vns", "get_comms_stats", "get_connections"}
	if got := node.called(); !reflect.DeepEqual(got, wantCalls) {
		t.Errorf("calls = %v, want %v", got, wantCalls)
	}
	if got := node.paramsOf("get_all_vns"); got != `{"epoch":10990}` {
		t.Errorf("get_all_vns params = %s, want {\"epoch\":10990} (get_consensus_status's epoch)", got)
	}

	if len(store.upserts) != 2 {
		t.Fatalf("upserts = %+v, want the node's own row and the other validator's", store.upserts)
	}
	self, ok := store.find(selfKeyHex)
	if !ok {
		t.Fatalf("no upsert for the node of get_identity.json (%s)", selfKeyHex)
	}
	if self.LastSeenEpoch == nil || *self.LastSeenEpoch != 10990 ||
		self.ShardGroupStart == nil || *self.ShardGroupStart != 1 ||
		self.ShardGroupEndInclusive == nil || *self.ShardGroupEndInclusive != 64 ||
		self.ConsensusStatus == nil || *self.ConsensusStatus != "Running" {
		t.Errorf("self = epoch %v, shard group [%v,%v], status %v; want 10990, [1,64], Running",
			deref(self.LastSeenEpoch), deref(self.ShardGroupStart), deref(self.ShardGroupEndInclusive), deref(self.ConsensusStatus))
	}
	other, ok := store.find(otherKeyHex)
	if !ok {
		t.Fatalf("no upsert for the roster's other validator (%s)", otherKeyHex)
	}
	if other.LastSeenEpoch == nil || *other.LastSeenEpoch != 10990 ||
		other.ShardGroupStart != nil || other.ShardGroupEndInclusive != nil || other.ConsensusStatus != nil {
		t.Errorf("other = %+v, want last_seen_epoch 10990 only", other)
	}

	for _, want := range []string{
		"vnhealth: vn[0] (" + selfKeyHex + "): comms status = \"Online\"",
		"vnhealth: vn[0] (" + selfKeyHex + "): 2 active connection(s)",
	} {
		if !strings.Contains(logs.String(), want) {
			t.Errorf("log = %q, want it to contain %q", logs.String(), want)
		}
	}
}

// TestPoll_V057Wire_UnregisteredNode: a node in no committee answers committee_info
// null, so its own row gets no epoch and no shard group, only its consensus state;
// get_consensus_status's epoch is not recorded. The roster is still asked for the
// epoch manager's current epoch.
func TestPoll_V057Wire_UnregisteredNode(t *testing.T) {
	logs := captureLog(t)
	answers := v057Answers()
	answers["get_consensus_status"] = "get_consensus_status_no_committee.json"
	answers["get_epoch_manager_stats"] = "get_epoch_manager_stats_unregistered.json"
	node, url := newFakeNode(t, answers)

	store, err := pollWire(t, url, ootle.Esmeralda)
	if err != nil {
		t.Fatalf("Poll() error = %v", err)
	}
	self, ok := store.find(selfKeyHex) // the first upsert for the node: its own row
	if !ok {
		t.Fatalf("no upsert for %s", selfKeyHex)
	}
	if self.LastSeenEpoch != nil || self.ShardGroupStart != nil || self.ShardGroupEndInclusive != nil {
		t.Errorf("self = epoch %v, shard group [%v,%v]; want all unset",
			deref(self.LastSeenEpoch), deref(self.ShardGroupStart), deref(self.ShardGroupEndInclusive))
	}
	if self.ConsensusStatus == nil || *self.ConsensusStatus != "Idle" {
		t.Errorf("self status = %v, want Idle", deref(self.ConsensusStatus))
	}
	if want := "vnhealth: vn[0] (" + selfKeyHex + "): consensus \"Idle\" at epoch 10990, height 0"; !strings.Contains(logs.String(), want) {
		t.Errorf("log = %q, want it to contain %q", logs.String(), want)
	}
	if got := node.paramsOf("get_all_vns"); got != `{"epoch":10990}` {
		t.Errorf("get_all_vns params = %s, want {\"epoch\":10990} (the epoch manager's current epoch)", got)
	}
}

// TestPoll_V057Wire_NodeOfAnotherNetworkWritesNothing: the esmeralda node of
// get_identity.json, configured for an explorer recording nextnet, is asked nothing
// past get_identity and leaves no row.
func TestPoll_V057Wire_NodeOfAnotherNetworkWritesNothing(t *testing.T) {
	captureLog(t)
	node, url := newFakeNode(t, v057Answers())

	store, err := pollWire(t, url, ootle.NextNet)
	if !errors.Is(err, ErrWrongNetwork) {
		t.Fatalf("Poll() error = %v, want ErrWrongNetwork", err)
	}
	if !strings.Contains(err.Error(), "takes part in esmeralda, this explorer records nextnet") {
		t.Errorf("Poll() error = %q, want it to name both networks", err)
	}
	if got := node.called(); !reflect.DeepEqual(got, []string{"get_identity"}) {
		t.Errorf("calls = %v, want get_identity only", got)
	}
	if len(store.upserts) != 0 {
		t.Errorf("upserts = %+v, want none", store.upserts)
	}
}

// TestPoll_V057Wire_MalformedRosterIsNotEmpty: a get_all_vns answer the client cannot
// read fails that call, which is logged; it is not taken for an empty roster, and the
// node's own row is still written.
func TestPoll_V057Wire_MalformedRosterIsNotEmpty(t *testing.T) {
	logs := captureLog(t)
	answers := v057Answers()
	answers["get_all_vns"] = "get_comms_stats.json" // a result without "vns"
	_, url := newFakeNode(t, answers)

	store, err := pollWire(t, url, ootle.Esmeralda)
	if err != nil {
		t.Fatalf("Poll() error = %v, want nil (the roster is best-effort)", err)
	}
	if _, ok := store.find(selfKeyHex); !ok || len(store.upserts) != 1 {
		t.Errorf("upserts = %+v, want the node's own row only", store.upserts)
	}
	if want := "vnhealth: vn[0] (" + selfKeyHex + "): get_all_vns: "; !strings.Contains(logs.String(), want) {
		t.Errorf("log = %q, want it to contain %q", logs.String(), want)
	}
}

func deref[T any](p *T) any {
	if p == nil {
		return "<nil>"
	}
	return *p
}
