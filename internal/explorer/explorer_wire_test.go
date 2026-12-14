package explorer

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle/indexer"

	"github.com/Jagtech-Services/go-tari-ootle-explorer/internal/db"
	"github.com/Jagtech-Services/go-tari-ootle-explorer/internal/libfixture"
)

// The tests in this file run Backfill and Follow passes through go-tari-grpc-lib's
// real indexer client against an httptest server that answers as a v0.57.0
// tari_indexer does (applications/tari_indexer/src/rest_api/handlers/ and
// rest_api/error.rs), with go-tari-grpc-lib's own fixtures (testdata/v057).

// TestV057FixturesMatchLibrary fails once a copy in testdata/v057 is no longer the
// library's fixture at the version go.mod pins.
func TestV057FixturesMatchLibrary(t *testing.T) {
	libfixture.CheckCopies(t, filepath.Join("testdata", "v057"), "ootle/indexer/testdata")
}

func readFixture(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", "v057", name))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// The SHA-256 of the two placeholder checkpoints of
// epoch_checkpoints_shard_groups.json ("ggEC" and "oWZWYXVsdKA=", base64) and of
// epoch 1091's in epoch_checkpoints.json ("oWJWMaFkYm9keQA=").
const (
	sha1092Low  = "94f3e3eb591c6fbe01668206677a28adc2c950a15a69f508e320af788f9a3629"
	sha1092High = "ad2bcac770cad1f80f5cc7a1db12bf4a06df36d51b570ad906a57c17bbca14a4"
	sha1091Low  = "cdcdc247185346bd60e797c92eee07399138dba42658e83a3cb8462ab097a5e0"
)

// route answers one path: status and JSON body, from the request's query.
type route func(q url.Values) (int, []byte)

// fixtureRoute answers 200 with a fixture.
func fixtureRoute(t *testing.T, name string) route {
	body := readFixture(t, name)
	return func(url.Values) (int, []byte) { return http.StatusOK, body }
}

// wireIndexer serves routes by path, as the v0.57 indexer's handlers do, and records
// every request. A path it has no route for is answered as axum's fallback answers
// one (404, no body) and fails the test.
type wireIndexer struct {
	t *testing.T

	mu       sync.Mutex
	routes   map[string]route
	requests []*url.URL
}

func newWireIndexer(t *testing.T, routes map[string]route) (*wireIndexer, *indexer.Client) {
	t.Helper()
	w := &wireIndexer{t: t, routes: routes}
	srv := httptest.NewUnstartedServer(w)
	srv.Config.ErrorLog = log.New(io.Discard, "", 0)
	srv.Start()
	t.Cleanup(srv.Close)
	client, err := indexer.New(srv.URL, indexer.WithDefaultTimeout(10*time.Second))
	if err != nil {
		t.Fatalf("indexer.New: %v", err)
	}
	return w, client
}

func (w *wireIndexer) ServeHTTP(rw http.ResponseWriter, r *http.Request) {
	w.mu.Lock()
	w.requests = append(w.requests, r.URL)
	rt, ok := w.routes[r.URL.Path]
	w.mu.Unlock()
	if !ok || r.Method != http.MethodGet {
		w.t.Errorf("unexpected request %s %s", r.Method, r.URL)
		rw.WriteHeader(http.StatusNotFound)
		return
	}
	status, body := rt(r.URL.Query())
	rw.Header().Set("Content-Type", "application/json")
	rw.WriteHeader(status)
	_, _ = rw.Write(body)
}

func (w *wireIndexer) setRoute(path string, rt route) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.routes[path] = rt
}

// requestsTo returns the queries of the requests to path, in order.
func (w *wireIndexer) requestsTo(path string) []url.Values {
	w.mu.Lock()
	defer w.mu.Unlock()
	var out []url.Values
	for _, u := range w.requests {
		if u.Path == path {
			out = append(out, u.Query())
		}
	}
	return out
}

// v057Routes are the routes of a healthy v0.57 indexer, from the fixtures.
func v057Routes(t *testing.T) map[string]route {
	return map[string]route{
		"/validators":                            fixtureRoute(t, "validators.json"),
		"/epoch-checkpoints/latest/shard-groups": fixtureRoute(t, "epoch_checkpoints_shard_groups.json"),
		"/templates/catalogue":                   fixtureRoute(t, "templates_catalogue.json"),
	}
}

func TestBackfill_V057Wire(t *testing.T) {
	w, client := newWireIndexer(t, v057Routes(t))
	store := newFakeStore()

	if err := New(client, store).Backfill(context.Background()); err != nil {
		t.Fatalf("Backfill() error = %v", err)
	}

	// GET /validators: the current epoch's roster, so no epoch query.
	if qs := w.requestsTo("/validators"); len(qs) != 1 || len(qs[0]) != 0 {
		t.Errorf("/validators requests = %v, want one without a query", qs)
	}
	wantValidators := map[string][2]uint32{
		"df9ecf4c79e5ad77701cfc88c196632b353149d85810a381f469f8fc05dc1b92": {1, 128},
		"daa7e410dcf14156d3ab3a94f42aad2b43806b9e2d50c2a63241c1d6aee238e5": {129, 256},
	}
	if len(store.validators) != len(wantValidators) {
		t.Errorf("validators = %d rows, want %d", len(store.validators), len(wantValidators))
	}
	for key, group := range wantValidators {
		v, ok := store.validators[key]
		if !ok || v.LastSeenEpoch != 1093 || v.ShardGroupStart != group[0] || v.ShardGroupEndInclusive != group[1] {
			t.Errorf("validator %s = %+v (recorded %v), want epoch 1093, shard group %d-%d", key, v, ok, group[0], group[1])
		}
	}

	// K1: exactly the two served checkpoints, as the SHA-256 of their bytes.
	want := map[db.CheckpointCursor]string{
		{Epoch: 1092, ShardGroupStart: 1, ShardGroupEndInclusive: 128}:   sha1092Low,
		{Epoch: 1092, ShardGroupStart: 129, ShardGroupEndInclusive: 256}: sha1092High,
	}
	if len(store.checkpoints) != len(want) {
		t.Errorf("checkpoints = %v, want 1092:1-128 and 1092:129-256", store.checkpointKeys())
	}
	for key, sha := range want {
		c, ok := store.checkpoints[key]
		if !ok || c.CheckpointSHA256 != sha || c.NextEpochValidatorSetHash != nil {
			t.Errorf("checkpoint %+v = %+v (recorded %v), want sha256 %s and no set hash", key, c, ok, sha)
		}
	}
	if qs := w.requestsTo("/epoch-checkpoints"); len(qs) != 0 {
		t.Errorf("history requests = %v, want none with nothing recorded before", qs)
	}

	// The whole catalogue: one short page, asked for with the largest page and no
	// cursor.
	if qs := w.requestsTo("/templates/catalogue"); len(qs) != 1 || qs[0].Encode() != "limit=100" {
		t.Errorf("/templates/catalogue requests = %v, want one with limit=100 alone", qs)
	}
	counter := store.templates["3fd87df82c3d4d8a3521729b27607a8e73df04e2b3014eac276d06397ed772f2"]
	if counter.TemplateName != "Counter" || counter.AuthorPublicKey != "df9ecf4c79e5ad77701cfc88c196632b353149d85810a381f469f8fc05dc1b92" ||
		counter.BinaryHash != "668e602ae82ce19345da0159caba9986398c4d9f6b815a7859067c13d6eaddf1" || counter.AtEpoch != 12 ||
		counter.MetadataHash == nil || *counter.MetadataHash != "b9e1e9b068c94af0129d20f775a395e4e0ab28cd2026f45eea0821b72bf58d93" {
		t.Errorf("Counter = %+v, want the fixture's values", counter)
	}
	faucet := store.templates["668e602ae82ce19345da0159caba9986398c4d9f6b815a7859067c13d6eaddf1"]
	if faucet.TemplateName != "Faucet" || faucet.AtEpoch != 15 || faucet.MetadataHash != nil {
		t.Errorf("Faucet = %+v, want at epoch 15 and no metadata hash", faucet)
	}
}

// TestSyncCheckpoints_V057WireHistory: with epoch 1090 recorded for shard 1, the pass
// reads shard 1's checkpoints from epoch 1091 and records 1091 with its next-epoch
// validator set hash, then the served 1092.
func TestSyncCheckpoints_V057WireHistory(t *testing.T) {
	routes := v057Routes(t)
	history := readFixture(t, "epoch_checkpoints.json")
	routes["/epoch-checkpoints"] = func(q url.Values) (int, []byte) {
		if q.Get("shard") != "1" || q.Get("from_epoch") != "1091" || q.Get("limit") != "100" || q.Has("include_committees") {
			t.Errorf("/epoch-checkpoints query = %s, want shard=1, from_epoch=1091, limit=100", q.Encode())
		}
		return http.StatusOK, history
	}
	w, client := newWireIndexer(t, routes)
	store := newFakeStore()
	store.record(checkpoint(1090, 1, 128))

	if err := New(client, store).syncCheckpoints(context.Background()); err != nil {
		t.Fatalf("syncCheckpoints() error = %v", err)
	}
	if got := strings.Join(store.checkpointKeys(), ","); got != "1091:1-128,1092:1-128,1092:129-256" {
		t.Errorf("recorded %s, want 1091:1-128, 1092:1-128 and 1092:129-256", got)
	}
	c1091 := store.checkpoints[db.CheckpointCursor{Epoch: 1091, ShardGroupStart: 1, ShardGroupEndInclusive: 128}]
	if c1091.CheckpointSHA256 != sha1091Low || c1091.NextEpochValidatorSetHash == nil ||
		*c1091.NextEpochValidatorSetHash != "cd8f4c9a9fddf19b0235fcf4a6caa333847123e1541ae74c77b90a79269c7145" {
		t.Errorf("1091:1-128 = %+v, want sha256 %s and the fixture's set hash", c1091, sha1091Low)
	}
	if c := store.checkpoints[db.CheckpointCursor{Epoch: 1092, ShardGroupStart: 1, ShardGroupEndInclusive: 128}]; c.CheckpointSHA256 != sha1092Low {
		t.Errorf("1092:1-128 sha256 = %s, want %s", c.CheckpointSHA256, sha1092Low)
	}
	if qs := w.requestsTo("/epoch-checkpoints"); len(qs) != 1 {
		t.Errorf("history requests = %d, want 1 (shard 129 has nothing recorded)", len(qs))
	}
}

// TestSyncCheckpoints_OldShapeWritesNothing: the checkpoint answer of an indexer
// before v0.57.0 is an invalid response, and nothing is recorded.
func TestSyncCheckpoints_OldShapeWritesNothing(t *testing.T) {
	routes := v057Routes(t)
	routes["/epoch-checkpoints/latest/shard-groups"] = fixtureRoute(t, "old_epoch_checkpoint_latest.json")
	_, client := newWireIndexer(t, routes)
	store := newFakeStore()

	err := New(client, store).Backfill(context.Background())
	if !errors.Is(err, indexer.ErrInvalidResponse) {
		t.Fatalf("Backfill() error = %v, want indexer.ErrInvalidResponse", err)
	}
	if !strings.Contains(err.Error(), "explorer: sync checkpoints: ") {
		t.Errorf("error %q does not name the step", err)
	}
	if len(store.checkpoints) != 0 {
		t.Errorf("checkpoints = %v, want none", store.checkpointKeys())
	}
	if len(store.validators) != 2 || len(store.templates) != 2 {
		t.Errorf("validators = %d, templates = %d; want the other steps to record 2 and 2", len(store.validators), len(store.templates))
	}
}

// TestSyncCheckpoints_V057WireNoCheckpointYet: an indexer whose network has not ended
// its first epoch serves an empty list, which records nothing and is not an error.
func TestSyncCheckpoints_V057WireNoCheckpointYet(t *testing.T) {
	routes := v057Routes(t)
	routes["/epoch-checkpoints/latest/shard-groups"] = func(url.Values) (int, []byte) {
		return http.StatusOK, []byte(`{"checkpoints":[]}`)
	}
	_, client := newWireIndexer(t, routes)
	store := newFakeStore()
	if err := New(client, store).syncCheckpoints(context.Background()); err != nil || len(store.checkpoints) != 0 {
		t.Errorf("syncCheckpoints() = %v with %d rows, want nil and none", err, len(store.checkpoints))
	}
}

// TestBackfill_V057WireSyncing: an indexer that answers 503 while it syncs fails
// every step, and nothing is recorded: a failure is never "nothing new".
func TestBackfill_V057WireSyncing(t *testing.T) {
	unavailable := func(url.Values) (int, []byte) {
		return http.StatusServiceUnavailable, []byte(`{"error":"Indexer is syncing"}`)
	}
	_, client := newWireIndexer(t, map[string]route{
		"/validators":                            unavailable,
		"/epoch-checkpoints/latest/shard-groups": unavailable,
		"/templates/catalogue":                   unavailable,
	})
	store := newFakeStore()
	err := New(client, store).Backfill(context.Background())
	var status *indexer.StatusError
	if !errors.As(err, &status) || status.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("Backfill() error = %v, want the 503", err)
	}
	for _, step := range []string{"sync validators", "sync checkpoints", "walk template catalogue"} {
		if !strings.Contains(err.Error(), step) {
			t.Errorf("error %q does not name step %q", err, step)
		}
	}
	if store.rows() != 0 {
		t.Errorf("recorded %d rows, want none", store.rows())
	}
}

// TestFollow_V057WireCatalogueCursor: a later pass asks for the entries after the
// last one recorded, as 64 lower-case hex digits; when the indexer no longer holds
// that entry (HTTP 500, as the v0.57 indexer answers an unknown cursor for as long as
// it is asked), the pass after walks from the beginning.
func TestFollow_V057WireCatalogueCursor(t *testing.T) {
	const faucet = "668e602ae82ce19345da0159caba9986398c4d9f6b815a7859067c13d6eaddf1"
	page := readFixture(t, "templates_catalogue.json")
	holdsCursor := true
	w, client := newWireIndexer(t, v057Routes(t))
	w.setRoute("/templates/catalogue", func(q url.Values) (int, []byte) {
		switch {
		case !q.Has("after"):
			return http.StatusOK, page
		case holdsCursor:
			return http.StatusOK, []byte(`{"entries":[]}`)
		default:
			return http.StatusInternalServerError, []byte(`{"error":"Internal server error"}`)
		}
	})
	e := New(client, newFakeStore())

	pass := func() error {
		t.Helper()
		return e.pollOnce(context.Background())
	}
	if err := pass(); err != nil {
		t.Fatalf("first pass: %v", err)
	}
	if err := pass(); err != nil {
		t.Fatalf("second pass: %v", err)
	}
	holdsCursor = false
	err := pass()
	var status *indexer.StatusError
	if !errors.As(err, &status) || status.StatusCode != http.StatusInternalServerError {
		t.Fatalf("third pass: error = %v, want the 500", err)
	}
	if err := pass(); err != nil {
		t.Fatalf("fourth pass: %v", err)
	}

	qs := w.requestsTo("/templates/catalogue")
	var afters []string
	for _, q := range qs {
		if q.Get("limit") != "100" {
			t.Errorf("catalogue query %s, want limit=100", q.Encode())
		}
		afters = append(afters, q.Get("after"))
	}
	if want := []string{"", faucet, faucet, ""}; fmt.Sprint(afters) != fmt.Sprint(want) {
		t.Errorf("catalogue cursors = %q, want %q", afters, want)
	}
}

// TestBackfill_NoURLInErrorsOrLogs: an indexer URL carrying credentials and a token
// never reaches an error or a log line, whatever the steps fail with.
func TestBackfill_NoURLInErrorsOrLogs(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close() // nothing listens there now: every request fails before it is sent

	client, err := indexer.New("http://alice:s3cret@"+addr+"/indexer-path?token=t0k", indexer.WithDefaultTimeout(2*time.Second))
	if err != nil {
		t.Fatalf("indexer.New: %v", err)
	}
	logs := captureLog(t)
	err = New(client, newFakeStore()).Backfill(context.Background())
	if !errors.Is(err, indexer.ErrNotSent) {
		t.Fatalf("Backfill() error = %v, want indexer.ErrNotSent", err)
	}
	for _, text := range []string{err.Error(), logs.String()} {
		for _, secret := range []string{"alice", "s3cret", "t0k", "indexer-path"} {
			if strings.Contains(text, secret) {
				t.Errorf("%q contains %q", text, secret)
			}
		}
	}
}
