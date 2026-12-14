package burnclaim

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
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

// The tests in this file run CheckClaims, DetectStuck and Scan through
// go-tari-grpc-lib's real indexer client against an httptest server that answers as
// a v0.57.0 tari_indexer does (applications/tari_indexer/src/rest_api/handlers/
// substates.rs and rest_api/error.rs), with go-tari-grpc-lib's own fixtures
// (testdata/v057).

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

// reply is one answer of wireIndexer.
type reply struct {
	status      int
	contentType string
	header      map[string]string
	body        []byte
}

// jsonReply is a 200 with a JSON body.
func jsonReply(body []byte) reply {
	return reply{status: http.StatusOK, contentType: "application/json", body: body}
}

// handlerError is an answer of the indexer's own ErrorResponse: status and
// {"error": message}.
func handlerError(status int, message string) reply {
	return reply{status: status, contentType: "application/json", body: []byte(fmt.Sprintf(`{"error":%q}`, message))}
}

// wireRequest is a request wireIndexer received.
type wireRequest struct {
	method, path, rawQuery string
}

// wireIndexer answers GET /substates/<id> from replies, and any id it holds no reply
// for as the v0.57.0 handler answers a substate that does not exist.
type wireIndexer struct {
	t       *testing.T
	replies map[string]reply // by path

	mu       sync.Mutex
	requests []wireRequest
}

func newWireIndexer(t *testing.T, replies map[string]reply) (*wireIndexer, *indexer.Client) {
	t.Helper()
	w := &wireIndexer{t: t, replies: replies}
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
	w.requests = append(w.requests, wireRequest{method: r.Method, path: r.URL.Path, rawQuery: r.URL.RawQuery})
	w.mu.Unlock()

	rep, ok := w.replies[r.URL.Path]
	if !ok {
		id, found := strings.CutPrefix(r.URL.Path, "/substates/")
		if !found || r.Method != http.MethodGet {
			w.t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			rep = reply{status: http.StatusNotFound} // axum's fallback: no body
		} else {
			rep = handlerError(http.StatusNotFound, fmt.Sprintf("Substate %s not found", id))
		}
	}
	if rep.contentType != "" {
		rw.Header().Set("Content-Type", rep.contentType)
	}
	for k, v := range rep.header {
		rw.Header().Set(k, v)
	}
	rw.WriteHeader(rep.status)
	_, _ = rw.Write(rep.body)
}

func (w *wireIndexer) seen() []wireRequest {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]wireRequest(nil), w.requests...)
}

// tombstonePath is the route path of the claim tombstone of a commitment made by
// commitment.
func tombstonePath(c string) string { return "/substates/" + string(tombstoneOf(c)) }

func TestCheckClaims_V057Wire(t *testing.T) {
	store := newFakeStore()
	store.pending = []db.BurnClaim{
		pendingBurn("tx-claimed", commitment("aa"), 1),
		pendingBurn("tx-unclaimed", commitment("bb"), 2),
	}
	w, client := newWireIndexer(t, map[string]reply{
		tombstonePath(commitment("aa")): jsonReply(readFixture(t, "substate_up.json")),
	})
	tr := New(nil, client, store, 100, 1000)

	pass, err := tr.CheckClaims(context.Background(), false)
	if err != nil {
		t.Fatalf("CheckClaims: %v", err)
	}
	checkSums(t, pass)
	if pass.Claimed != 1 || !pass.NotClaimed["tx-unclaimed"] || pass.Failed != 0 {
		t.Errorf("pass = %+v, want aa claimed and bb not claimed", pass)
	}
	if !store.claimed[commitment("aa")] || store.claimed[commitment("bb")] {
		t.Errorf("claimed = %v", store.claimed)
	}

	want := []wireRequest{
		{method: http.MethodGet, path: tombstonePath(commitment("aa"))},
		{method: http.MethodGet, path: tombstonePath(commitment("bb"))},
	}
	got := w.seen()
	if len(got) != len(want) {
		t.Fatalf("requests = %+v, want %+v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("request %d = %+v, want %+v (no query: no local_search_only, include_proof or version)", i, got[i], want[i])
		}
	}
}

// TestCheckClaims_V057Wire_RouteNotFound: a 404 without the indexer's error body
// (axum's fallback has none; a proxy may send text) is a configuration error, not
// "not claimed".
func TestCheckClaims_V057Wire_RouteNotFound(t *testing.T) {
	for name, rep := range map[string]reply{
		"empty body":      {status: http.StatusNotFound},
		"plain-text body": {status: http.StatusNotFound, contentType: "text/plain; charset=utf-8", body: []byte("404 page not found\n")},
	} {
		t.Run(name, func(t *testing.T) {
			store := newFakeStore()
			store.pending = []db.BurnClaim{
				pendingBurn("overdue1", commitment("aa"), 1000),
				pendingBurn("overdue2", commitment("bb"), 1000),
			}
			_, client := newWireIndexer(t, map[string]reply{
				tombstonePath(commitment("aa")): rep,
				tombstonePath(commitment("bb")): rep,
			})
			tr := New(tipAt(100000), client, store, 100, 1000)

			_, err := tr.Scan(context.Background(), 1, 0)
			if !indexer.IsRouteNotFound(err) || !strings.Contains(err.Error(), "no substate route") {
				t.Fatalf("Scan error = %v, want the missing route", err)
			}
			if len(store.claimed) != 0 || len(store.stuck) != 0 {
				t.Errorf("claimed = %v, stuck = %v; want no change", store.claimed, store.stuck)
			}
		})
	}
}

func TestCheckClaims_V057Wire_Unverified(t *testing.T) {
	up := readFixture(t, "substate_up.json")
	unverified := bytes.Replace(up, []byte(`"verified":true`), []byte(`"verified":false`), 1)
	if bytes.Equal(unverified, up) {
		t.Fatal(`substate_up.json has no "verified":true to change`)
	}

	for _, accept := range []bool{false, true} {
		t.Run(fmt.Sprintf("accept=%v", accept), func(t *testing.T) {
			store := newFakeStore()
			store.pending = []db.BurnClaim{pendingBurn("overdue", commitment("aa"), 1000)}
			_, client := newWireIndexer(t, map[string]reply{tombstonePath(commitment("aa")): jsonReply(unverified)})
			tr := New(tipAt(100000), client, store, 100, 1000)
			tr.AcceptUnverifiedClaims = accept

			if _, err := tr.Scan(context.Background(), 1, 0); err != nil {
				t.Fatalf("Scan: %v", err)
			}
			if got := store.claimed[commitment("aa")]; got != accept {
				t.Errorf("claimed = %v, want %v", got, accept)
			}
			if store.stuck["overdue"] {
				t.Error("a burn with a claim tombstone was marked stuck")
			}
		})
	}
}

// TestCheckClaims_V057Wire_UnreadAnswers: answers that say nothing about the claim
// leave the burn as it was, and never mark it stuck.
func TestCheckClaims_V057Wire_UnreadAnswers(t *testing.T) {
	tests := []struct {
		name string
		rep  reply
	}{
		{name: "down", rep: jsonReply(readFixture(t, "substate_down.json"))},
		{name: "pre-v0.57 shape", rep: jsonReply(readFixture(t, "old_substate.json"))},
		{name: "503 while syncing", rep: handlerError(http.StatusServiceUnavailable, "Indexer is still syncing. Please try again later.")},
		{name: "500", rep: handlerError(http.StatusInternalServerError, "Internal server error")},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			store := newFakeStore()
			store.pending = []db.BurnClaim{pendingBurn("overdue", commitment("aa"), 1000)}
			_, client := newWireIndexer(t, map[string]reply{tombstonePath(commitment("aa")): tc.rep})
			tr := New(tipAt(100000), client, store, 100, 1000)
			tr.AcceptUnverifiedClaims = true // not a matter of verification

			pass, err := tr.CheckClaims(context.Background(), false)
			if err != nil {
				t.Fatalf("CheckClaims: %v (one failed lookup does not stop the pass)", err)
			}
			checkSums(t, pass)
			if pass.Failed != 1 || pass.Claimed != 0 || len(pass.NotClaimed) != 0 {
				t.Errorf("pass = %+v, want the answer counted failed", pass)
			}
			if _, err := tr.DetectStuck(context.Background(), 100000, pass.NotClaimed); err != nil {
				t.Fatalf("DetectStuck: %v", err)
			}
			if len(store.claimed) != 0 || len(store.stuck) != 0 {
				t.Errorf("claimed = %v, stuck = %v; want no change", store.claimed, store.stuck)
			}
		})
	}
}

func TestCheckClaims_V057Wire_RateLimited(t *testing.T) {
	store := newFakeStore()
	store.pending = []db.BurnClaim{
		pendingBurn("tx1", commitment("aa"), 1),
		pendingBurn("tx2", commitment("bb"), 2),
	}
	w, client := newWireIndexer(t, map[string]reply{
		tombstonePath(commitment("aa")): {status: http.StatusTooManyRequests, header: map[string]string{"Retry-After": "7"}},
	})
	now := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	tr := New(nil, client, store, 100, 1000)
	tr.now = func() time.Time { return now }

	_, err := tr.CheckClaims(context.Background(), false)
	if !errors.Is(err, errRateLimited) {
		t.Fatalf("CheckClaims error = %v, want a rate-limit stop", err)
	}
	if want := now.Add(7 * time.Second); !tr.claimsNotBefore.Equal(want) {
		t.Errorf("next pass not before %s, want %s", tr.claimsNotBefore, want)
	}
	if got := w.seen(); len(got) != 1 {
		t.Errorf("requests = %+v, want the pass stopped at the first", got)
	}
}

func TestScan_V057Wire_StuckOnlyWhenTheIndexerSaysNotClaimed(t *testing.T) {
	store := newFakeStore()
	store.pending = []db.BurnClaim{
		pendingBurn(kOverdue, commitment("aa"), 1000),          // unclaimed
		pendingBurn(kOverdueUnchecked, commitment("bb"), 1000), // its lookup fails
		pendingBurn(kFresh, commitment("cc"), 99990),           // unclaimed
	}
	_, client := newWireIndexer(t, map[string]reply{
		tombstonePath(commitment("bb")): handlerError(http.StatusServiceUnavailable, "Indexer is still syncing. Please try again later."),
	})
	tr := New(holding(tipAt(100000), store.pending...), client, store, 100, 1000)

	if _, err := tr.Scan(context.Background(), 1, 0); err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if !store.stuck[kOverdue] {
		t.Error("the overdue burn the indexer found unclaimed was not marked stuck")
	}
	if store.stuck[kOverdueUnchecked] {
		t.Error("the overdue burn whose lookup failed was marked stuck")
	}
	if store.stuck[kFresh] {
		t.Error("a burn within its threshold was marked stuck")
	}
}
