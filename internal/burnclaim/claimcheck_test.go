package burnclaim

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle/indexer"

	"github.com/Jagtech-Services/go-tari-ootle-explorer/internal/db"
	"github.com/Jagtech-Services/go-tari-ootle-explorer/internal/netcheck"
)

// The tests in this file run CheckClaims against a fake of the indexer client's
// GetSubstate, answering as go-tari-grpc-lib's client does: library types, and
// errors wrapping *indexer.StatusError. claimcheck_wire_test.go runs the real client
// against an httptest server.

// commitment returns a 64-hex commitment made of b repeated.
func commitment(b string) string { return strings.Repeat(b, 32) }

// tombstoneOf returns the claim tombstone's substate id for a commitment made by
// commitment.
func tombstoneOf(c string) indexer.SubstateID { return indexer.SubstateID("tombstone_" + c) }

// answer is what fakeIndexer answers for one substate id.
type answer struct {
	resp *indexer.GetSubstateResponse
	err  error
}

// fakeIndexer answers GetSubstate from answers, and an id it holds no answer for as
// the indexer's substate handler answers a substate that does not exist. It records
// every id and request it is sent.
type fakeIndexer struct {
	answers map[indexer.SubstateID]answer
	calls   []indexer.SubstateID
	reqs    []indexer.GetSubstateRequest
}

func (f *fakeIndexer) GetSubstate(_ context.Context, id indexer.SubstateID, req indexer.GetSubstateRequest) (*indexer.GetSubstateResponse, error) {
	f.calls = append(f.calls, id)
	f.reqs = append(f.reqs, req)
	if a, ok := f.answers[id]; ok {
		return a.resp, a.err
	}
	return nil, handlerNotFound(id)
}

// called reports how many times id was looked up.
func (f *fakeIndexer) called(id indexer.SubstateID) int {
	n := 0
	for _, c := range f.calls {
		if c == id {
			n++
		}
	}
	return n
}

// statusErr wraps a StatusError as the indexer client does.
func statusErr(se *indexer.StatusError) error {
	return fmt.Errorf("indexer: GET /substates/{substate_id}: %w", se)
}

// handlerNotFound is the indexer's own 404 for a substate that does not exist
// (applications/tari_indexer/src/rest_api/handlers/substates.rs:161 at v0.57.0).
func handlerNotFound(id indexer.SubstateID) error {
	return statusErr(&indexer.StatusError{StatusCode: http.StatusNotFound, Message: fmt.Sprintf("Substate %s not found", id), FromIndexer: true})
}

// routeNotFound is a 404 without the indexer's error body: a server without the route.
var routeNotFound = statusErr(&indexer.StatusError{StatusCode: http.StatusNotFound, Message: "404 page not found"})

// unavailable is the indexer's 503 while it syncs.
var unavailable = statusErr(&indexer.StatusError{StatusCode: http.StatusServiceUnavailable, Message: "Indexer is still syncing. Please try again later.", FromIndexer: true})

// rateLimited is a 429 asking to retry after the given delay.
func rateLimited(after time.Duration) error {
	return statusErr(&indexer.StatusError{StatusCode: http.StatusTooManyRequests, RetryAfter: after})
}

// errDialRefused is a failure before the request was sent.
var errDialRefused = fmt.Errorf("indexer: GET /substates/{substate_id}: %w: dial tcp: connection refused", indexer.ErrNotSent)

func upResponse(verified bool) *indexer.GetSubstateResponse {
	return &indexer.GetSubstateResponse{
		Version:  0,
		State:    indexer.SubstateState{Up: &indexer.SubstateUp{Substate: []byte{0xa1, 0x00}}},
		Verified: verified,
	}
}

var (
	verifiedUp   = answer{resp: upResponse(true)}
	unverifiedUp = answer{resp: upResponse(false)}
)

func pendingBurn(hash, c string, height uint64) db.BurnClaim {
	return db.BurnClaim{L1BurnTxHash: hash, Commitment: c, BurnHeight: height, Status: "pending"}
}

// checkSums fails t unless the pass's counts add up.
func checkSums(t *testing.T, p ClaimPass) {
	t.Helper()
	if sum := p.Claimed + len(p.NotClaimed) + p.Unverified + p.Failed; sum != p.Checked {
		t.Errorf("counts do not add up: claimed %d + not claimed %d + unverified %d + failed %d = %d, checked %d",
			p.Claimed, len(p.NotClaimed), p.Unverified, p.Failed, sum, p.Checked)
	}
}

func TestCheckClaims_MarksVerifiedTombstoneClaimed(t *testing.T) {
	store := newFakeStore()
	store.pending = []db.BurnClaim{
		pendingBurn("tx1", commitment("aa"), 1),
		pendingBurn("tx2", commitment("bb"), 2),
	}
	idx := &fakeIndexer{answers: map[indexer.SubstateID]answer{tombstoneOf(commitment("aa")): verifiedUp}}
	tr := New(nil, idx, store, 100, 1000)

	pass, err := tr.CheckClaims(context.Background(), false)
	if err != nil {
		t.Fatalf("CheckClaims: %v", err)
	}
	checkSums(t, pass)
	if pass.Rows != 2 || pass.Checked != 2 || pass.Claimed != 1 || pass.Unverified != 0 || pass.Failed != 0 {
		t.Errorf("pass = %+v, want 2 rows, 2 checked, 1 claimed", pass)
	}
	if !store.claimed[commitment("aa")] {
		t.Error("the burn with a verified tombstone was not marked claimed")
	}
	if store.claimed[commitment("bb")] {
		t.Error("the burn without a tombstone was marked claimed")
	}
	if want := map[string]bool{"tx2": true}; !reflect.DeepEqual(pass.NotClaimed, want) {
		t.Errorf("NotClaimed = %v, want %v", pass.NotClaimed, want)
	}
	if want := []indexer.SubstateID{tombstoneOf(commitment("aa")), tombstoneOf(commitment("bb"))}; !reflect.DeepEqual(idx.calls, want) {
		t.Errorf("looked up %v, want %v", idx.calls, want)
	}
}

// TestCheckClaims_SendsNoQuery: the lookup asks for the latest version with neither
// local_search_only (a cache miss says nothing about the claim) nor include_proof.
func TestCheckClaims_SendsNoQuery(t *testing.T) {
	store := newFakeStore()
	store.pending = []db.BurnClaim{pendingBurn("tx1", commitment("aa"), 1), pendingBurn("tx2", commitment("bb"), 2)}
	idx := &fakeIndexer{answers: map[indexer.SubstateID]answer{tombstoneOf(commitment("aa")): verifiedUp}}
	tr := New(nil, idx, store, 100, 1000)

	if _, err := tr.CheckClaims(context.Background(), false); err != nil {
		t.Fatalf("CheckClaims: %v", err)
	}
	if len(idx.reqs) != 2 {
		t.Fatalf("%d lookups, want 2", len(idx.reqs))
	}
	for i, req := range idx.reqs {
		if !reflect.DeepEqual(req, indexer.GetSubstateRequest{}) {
			t.Errorf("lookup %d sent %+v, want the zero GetSubstateRequest", i, req)
		}
	}
}

// TestCheckClaims_LooksUpTheCanonicalTombstoneID: an upper-case commitment is looked
// up by the id the indexer serves, but marked claimed by the commitment as stored.
func TestCheckClaims_LooksUpTheCanonicalTombstoneID(t *testing.T) {
	stored := strings.ToUpper(commitment("ab"))
	store := newFakeStore()
	store.pending = []db.BurnClaim{pendingBurn("tx1", stored, 1)}
	idx := &fakeIndexer{answers: map[indexer.SubstateID]answer{tombstoneOf(commitment("ab")): verifiedUp}}
	tr := New(nil, idx, store, 100, 1000)

	pass, err := tr.CheckClaims(context.Background(), false)
	if err != nil {
		t.Fatalf("CheckClaims: %v", err)
	}
	if pass.Claimed != 1 || !store.claimed[stored] {
		t.Errorf("pass = %+v, claimed = %v; want the stored commitment marked claimed", pass, store.claimed)
	}
}

func TestCheckClaims_HandlerNotFoundStaysPending(t *testing.T) {
	store := newFakeStore()
	store.pending = []db.BurnClaim{pendingBurn("tx1", commitment("aa"), 1)}
	tr := New(nil, &fakeIndexer{}, store, 100, 1000)

	pass, err := tr.CheckClaims(context.Background(), false)
	if err != nil {
		t.Fatalf("CheckClaims: %v (the indexer's own 404 is an answer, not an error)", err)
	}
	checkSums(t, pass)
	if pass.Checked != 1 || pass.Claimed != 0 || !pass.NotClaimed["tx1"] {
		t.Errorf("pass = %+v, want tx1 checked and not claimed", pass)
	}
	if len(store.claimed) != 0 || len(store.stuck) != 0 {
		t.Errorf("claimed = %v, stuck = %v; want no change", store.claimed, store.stuck)
	}
}

func TestCheckClaims_RouteNotFoundIsAConfigError(t *testing.T) {
	store := newFakeStore()
	store.pending = []db.BurnClaim{
		pendingBurn("tx1", commitment("aa"), 1),
		pendingBurn("tx2", commitment("bb"), 2),
	}
	idx := &fakeIndexer{answers: map[indexer.SubstateID]answer{
		tombstoneOf(commitment("aa")): {err: routeNotFound},
		tombstoneOf(commitment("bb")): {err: routeNotFound},
	}}
	tr := New(nil, idx, store, 100, 1000)

	pass, err := tr.CheckClaims(context.Background(), false)
	if err == nil || !strings.Contains(err.Error(), "no substate route") {
		t.Fatalf("CheckClaims error = %v, want the missing route named", err)
	}
	var se *indexer.StatusError
	if !errors.As(err, &se) || se.StatusCode != http.StatusNotFound {
		t.Errorf("error %v does not wrap the 404", err)
	}
	checkSums(t, pass)
	if len(pass.NotClaimed) != 0 || pass.Claimed != 0 {
		t.Errorf("pass = %+v; a 404 without the indexer's body must not read as not claimed", pass)
	}
	if len(idx.calls) != 1 {
		t.Errorf("%d lookups, want the pass to stop at the first", len(idx.calls))
	}
	if len(store.claimed) != 0 || len(store.stuck) != 0 {
		t.Errorf("claimed = %v, stuck = %v; want no change", store.claimed, store.stuck)
	}
}

func TestCheckClaims_RechecksStuckRows(t *testing.T) {
	store := newFakeStore()
	store.pending = []db.BurnClaim{
		pendingBurn("tx-pending", commitment("aa"), 5000),
		pendingBurn("tx-stuck", commitment("bb"), 1),
	}
	store.stuck["tx-stuck"] = true
	idx := &fakeIndexer{answers: map[indexer.SubstateID]answer{tombstoneOf(commitment("bb")): verifiedUp}}
	tr := New(nil, idx, store, 100, 1000)

	pass, err := tr.CheckClaims(context.Background(), false)
	if err != nil {
		t.Fatalf("CheckClaims(pending only): %v", err)
	}
	if pass.Rows != 1 || idx.called(tombstoneOf(commitment("bb"))) != 0 {
		t.Fatalf("pass = %+v, calls = %v; a pass without the stuck burns must not look them up", pass, idx.calls)
	}

	pass, err = tr.CheckClaims(context.Background(), true)
	if err != nil {
		t.Fatalf("CheckClaims(with stuck): %v", err)
	}
	checkSums(t, pass)
	if pass.Rows != 2 || pass.Claimed != 1 {
		t.Errorf("pass = %+v, want 2 rows and the stuck burn claimed", pass)
	}
	if !store.claimed[commitment("bb")] {
		t.Error("the stuck burn whose tombstone appeared was not marked claimed")
	}
	if want := []string{"pending", "pending", "stuck"}; !reflect.DeepEqual(store.listCalls, want) {
		t.Errorf("listed %v, want %v", store.listCalls, want)
	}
}

func TestCheckClaims_UnverifiedTombstoneStaysPending(t *testing.T) {
	newCase := func() (*fakeStore, *Tracker) {
		store := newFakeStore()
		store.pending = []db.BurnClaim{pendingBurn("tx1", commitment("aa"), 1)}
		idx := &fakeIndexer{answers: map[indexer.SubstateID]answer{tombstoneOf(commitment("aa")): unverifiedUp}}
		return store, New(nil, idx, store, 100, 1000)
	}

	store, tr := newCase()
	pass, err := tr.CheckClaims(context.Background(), false)
	if err != nil {
		t.Fatalf("CheckClaims: %v", err)
	}
	checkSums(t, pass)
	if pass.Unverified != 1 || pass.Claimed != 0 || len(pass.NotClaimed) != 0 {
		t.Errorf("pass = %+v, want 1 unverified, not claimed and not 'not claimed'", pass)
	}
	if store.claimed[commitment("aa")] {
		t.Error("a tombstone the indexer did not verify was taken as a claim")
	}

	store, tr = newCase()
	tr.AcceptUnverifiedClaims = true
	pass, err = tr.CheckClaims(context.Background(), false)
	if err != nil {
		t.Fatalf("CheckClaims (accepting unverified): %v", err)
	}
	checkSums(t, pass)
	if pass.Claimed != 1 || pass.Unverified != 0 || !store.claimed[commitment("aa")] {
		t.Errorf("pass = %+v, claimed = %v; with AcceptUnverifiedClaims the claim is recorded", pass, store.claimed)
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

// TestCheckClaims_UnverifiedClaimLeavesAStuckBurnStuck: when the indexer serves a
// stuck burn's claim tombstone unverified (as one that does not verify proofs always
// does) and unverified claims are not accepted, the burn stays stuck on every recheck,
// counts Unverified, and is logged for an operator, since it may well be claimed. A
// pending burn answered the same way is counted but not logged.
func TestCheckClaims_UnverifiedClaimLeavesAStuckBurnStuck(t *testing.T) {
	store := newFakeStore()
	store.pending = []db.BurnClaim{
		pendingBurn("tx-pending", commitment("aa"), 99990),
		pendingBurn("tx-stuck", commitment("bb"), 1),
	}
	store.stuck["tx-stuck"] = true
	idx := &fakeIndexer{answers: map[indexer.SubstateID]answer{
		tombstoneOf(commitment("aa")): unverifiedUp,
		tombstoneOf(commitment("bb")): unverifiedUp,
	}}
	tr := New(nil, idx, store, 100, 1000)
	logs := captureLog(t)

	for recheck := 1; recheck <= 3; recheck++ {
		pass, err := tr.CheckClaims(context.Background(), true)
		if err != nil {
			t.Fatalf("recheck %d: CheckClaims: %v", recheck, err)
		}
		checkSums(t, pass)
		if pass.Rows != 2 || pass.Unverified != 2 || pass.Claimed != 0 || len(pass.NotClaimed) != 0 {
			t.Errorf("recheck %d: pass = %+v, want both burns counted unverified", recheck, pass)
		}
	}
	if !store.stuck["tx-stuck"] || store.claimed[commitment("bb")] {
		t.Errorf("stuck = %v, claimed = %v; want the stuck burn left stuck", store.stuck, store.claimed)
	}
	if store.stuck["tx-pending"] || store.claimed[commitment("aa")] {
		t.Errorf("stuck = %v, claimed = %v; want the pending burn left pending", store.stuck, store.claimed)
	}
	got := logs.String()
	if n := strings.Count(got, "stuck burn tx-stuck: the indexer serves its claim tombstone unverified"); n != 3 {
		t.Errorf("the stuck burn's unverified claim was logged %d time(s) in %q, want once per recheck", n, got)
	}
	if strings.Contains(got, "tx-pending") {
		t.Errorf("logs %q name the pending burn, want only the stuck one", got)
	}
}

func TestCheckClaims_DownStateIsNotAClaim(t *testing.T) {
	store := newFakeStore()
	store.pending = []db.BurnClaim{pendingBurn("tx1", commitment("aa"), 1)}
	down := &indexer.GetSubstateResponse{Version: 4, State: indexer.SubstateState{Down: &indexer.SubstateDown{}}, Verified: true}
	idx := &fakeIndexer{answers: map[indexer.SubstateID]answer{tombstoneOf(commitment("aa")): {resp: down}}}
	tr := New(nil, idx, store, 100, 1000)
	tr.AcceptUnverifiedClaims = true // not a matter of verification

	pass, err := tr.CheckClaims(context.Background(), false)
	if err != nil {
		t.Fatalf("CheckClaims: %v", err)
	}
	checkSums(t, pass)
	if pass.Failed != 1 || pass.Claimed != 0 || len(pass.NotClaimed) != 0 {
		t.Errorf("pass = %+v, want the Down answer counted failed: neither claimed nor not claimed", pass)
	}
	if store.claimed[commitment("aa")] {
		t.Error("a Down tombstone was taken as a claim")
	}
}

func TestCheckClaims_OtherErrorsDontStopThePass(t *testing.T) {
	store := newFakeStore()
	store.pending = []db.BurnClaim{
		pendingBurn("tx1", commitment("aa"), 1),
		pendingBurn("tx2", commitment("bb"), 2),
		pendingBurn("tx3", commitment("cc"), 3),
	}
	idx := &fakeIndexer{answers: map[indexer.SubstateID]answer{
		tombstoneOf(commitment("aa")): {err: unavailable},
		tombstoneOf(commitment("bb")): {err: errDialRefused},
		tombstoneOf(commitment("cc")): verifiedUp,
	}}
	tr := New(nil, idx, store, 100, 1000)

	pass, err := tr.CheckClaims(context.Background(), false)
	if err != nil {
		t.Fatalf("CheckClaims: %v", err)
	}
	checkSums(t, pass)
	if pass.Checked != 3 || pass.Failed != 2 || pass.Claimed != 1 || len(pass.NotClaimed) != 0 {
		t.Errorf("pass = %+v, want 3 checked, 2 failed, 1 claimed and none read as not claimed", pass)
	}
	if !store.claimed[commitment("cc")] {
		t.Error("the third burn was not claimed after two failed lookups")
	}
}

func TestCheckClaims_StopsAfterFailuresInARow(t *testing.T) {
	store := newFakeStore()
	answers := map[indexer.SubstateID]answer{}
	var ids []indexer.SubstateID
	for i, b := range []string{"a1", "a2", "a3", "a4", "a5"} {
		store.pending = append(store.pending, pendingBurn(fmt.Sprintf("tx%d", i), commitment(b), uint64(i+1)))
		answers[tombstoneOf(commitment(b))] = answer{err: unavailable}
		ids = append(ids, tombstoneOf(commitment(b)))
	}
	idx := &fakeIndexer{answers: answers}
	tr := New(nil, idx, store, 100, 1000)

	pass, err := tr.CheckClaims(context.Background(), false)
	if err == nil || !strings.Contains(err.Error(), "failed lookups in a row") {
		t.Fatalf("CheckClaims error = %v, want the pass stopped", err)
	}
	if !indexer.IsUnavailable(err) {
		t.Errorf("error %v does not wrap the last failure", err)
	}
	checkSums(t, pass)
	if pass.Checked != MaxFailuresInARow || pass.Failed != MaxFailuresInARow {
		t.Errorf("pass = %+v, want %d checked and failed", pass, MaxFailuresInARow)
	}

	// The next pass starts after the last burn that failed.
	idx.calls = nil
	for _, id := range ids {
		delete(idx.answers, id) // the indexer recovered: every burn is unclaimed
	}
	pass, err = tr.CheckClaims(context.Background(), false)
	if err != nil {
		t.Fatalf("second CheckClaims: %v", err)
	}
	want := []indexer.SubstateID{ids[3], ids[4], ids[0], ids[1], ids[2]}
	if !reflect.DeepEqual(idx.calls, want) {
		t.Errorf("second pass looked up %v, want %v", idx.calls, want)
	}
	if len(pass.NotClaimed) != 5 {
		t.Errorf("second pass = %+v, want all 5 not claimed", pass)
	}
}

func TestCheckClaims_FailuresApartDoNotStopThePass(t *testing.T) {
	store := newFakeStore()
	answers := map[indexer.SubstateID]answer{}
	// fail, fail, answer, fail, fail, answer: never MaxFailuresInARow in a row.
	for i, b := range []string{"b1", "b2", "b3", "b4", "b5", "b6"} {
		store.pending = append(store.pending, pendingBurn(fmt.Sprintf("tx%d", i), commitment(b), uint64(i+1)))
		if i%3 != 2 {
			answers[tombstoneOf(commitment(b))] = answer{err: unavailable}
		}
	}
	tr := New(nil, &fakeIndexer{answers: answers}, store, 100, 1000)

	pass, err := tr.CheckClaims(context.Background(), false)
	if err != nil {
		t.Fatalf("CheckClaims: %v", err)
	}
	checkSums(t, pass)
	if pass.Checked != 6 || pass.Failed != 4 || len(pass.NotClaimed) != 2 {
		t.Errorf("pass = %+v, want 6 checked, 4 failed, 2 not claimed", pass)
	}
}

// TestCheckClaims_FailuresApartByAnswersDoNotStopThePass: an answer of any state the
// indexer serves (a verified or unverified claim tombstone, or a Down one) ends a run
// of failed lookups, as the indexer's own 404 does. Only MaxFailuresInARow failures
// in a row stop the pass.
func TestCheckClaims_FailuresApartByAnswersDoNotStopThePass(t *testing.T) {
	down := answer{resp: &indexer.GetSubstateResponse{Version: 4, State: indexer.SubstateState{Down: &indexer.SubstateDown{}}, Verified: true}}
	fail := answer{err: unavailable}
	store := newFakeStore()
	answers := map[indexer.SubstateID]answer{}
	for i, a := range []answer{fail, fail, verifiedUp, fail, fail, unverifiedUp, fail, fail, down, fail, fail} {
		c := commitment(fmt.Sprintf("%02x", 0xd0+i))
		store.pending = append(store.pending, pendingBurn(fmt.Sprintf("tx%d", i), c, uint64(i+1)))
		answers[tombstoneOf(c)] = a
	}
	tr := New(nil, &fakeIndexer{answers: answers}, store, 100, 1000)

	pass, err := tr.CheckClaims(context.Background(), false)
	if err != nil {
		t.Fatalf("CheckClaims: %v", err)
	}
	checkSums(t, pass)
	if pass.Checked != pass.Rows || pass.Rows != 11 {
		t.Fatalf("pass = %+v, want all 11 burns taken up", pass)
	}
	if pass.Claimed != 1 || pass.Unverified != 1 || pass.Failed != 9 || len(pass.NotClaimed) != 0 {
		t.Errorf("pass = %+v, want 1 claimed, 1 unverified, 9 failed (8 lookups and the Down answer)", pass)
	}
}

func TestCheckClaims_RateLimitStopsAndResumes(t *testing.T) {
	store := newFakeStore()
	var ids []indexer.SubstateID
	for i, b := range []string{"c1", "c2", "c3", "c4", "c5"} {
		store.pending = append(store.pending, pendingBurn(fmt.Sprintf("tx%d", i), commitment(b), uint64(i+1)))
		ids = append(ids, tombstoneOf(commitment(b)))
	}
	idx := &fakeIndexer{answers: map[indexer.SubstateID]answer{ids[2]: {err: rateLimited(30 * time.Second)}}}
	start := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	now := start
	tr := New(nil, idx, store, 100, 1000)
	tr.now = func() time.Time { return now }

	pass, err := tr.CheckClaims(context.Background(), false)
	if !errors.Is(err, errRateLimited) {
		t.Fatalf("CheckClaims error = %v, want a rate-limit stop", err)
	}
	if _, limited := indexer.IsRateLimited(err); !limited {
		t.Errorf("error %v does not wrap the 429", err)
	}
	checkSums(t, pass)
	if pass.Checked != 3 || len(pass.NotClaimed) != 2 || pass.Failed != 1 {
		t.Errorf("pass = %+v, want 3 taken up: 2 not claimed, the rate-limited one failed", pass)
	}
	if want := ids[:3]; !reflect.DeepEqual(idx.calls, want) {
		t.Errorf("looked up %v, want %v", idx.calls, want)
	}

	// Before the Retry-After has passed, a pass asks nothing.
	idx.calls = nil
	now = start.Add(29 * time.Second)
	pass, err = tr.CheckClaims(context.Background(), false)
	if !errors.Is(err, errRateLimited) || len(idx.calls) != 0 || pass.Checked != 0 {
		t.Fatalf("pass inside the Retry-After: err = %v, calls = %v, pass = %+v; want it skipped", err, idx.calls, pass)
	}
	if len(store.listCalls) != 1 {
		t.Errorf("a skipped pass listed burns: %v", store.listCalls)
	}

	// After it, the pass resumes at the burn that was rate limited.
	delete(idx.answers, ids[2])
	now = start.Add(30 * time.Second)
	pass, err = tr.CheckClaims(context.Background(), false)
	if err != nil {
		t.Fatalf("CheckClaims after the Retry-After: %v", err)
	}
	if want := []indexer.SubstateID{ids[2], ids[3], ids[4], ids[0], ids[1]}; !reflect.DeepEqual(idx.calls, want) {
		t.Errorf("resumed pass looked up %v, want %v", idx.calls, want)
	}
	if len(pass.NotClaimed) != 5 {
		t.Errorf("resumed pass = %+v, want all 5 not claimed", pass)
	}

	// A completed pass starts the next one from the beginning.
	idx.calls = nil
	if _, err := tr.CheckClaims(context.Background(), false); err != nil {
		t.Fatalf("CheckClaims: %v", err)
	}
	if !reflect.DeepEqual(idx.calls, ids) {
		t.Errorf("pass after a completed one looked up %v, want %v", idx.calls, ids)
	}
}

func TestCheckClaims_RateLimitWaitIsCapped(t *testing.T) {
	store := newFakeStore()
	store.pending = []db.BurnClaim{pendingBurn("tx1", commitment("aa"), 1)}
	idx := &fakeIndexer{answers: map[indexer.SubstateID]answer{tombstoneOf(commitment("aa")): {err: rateLimited(24 * time.Hour)}}}
	now := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	tr := New(nil, idx, store, 100, 1000)
	tr.now = func() time.Time { return now }

	if _, err := tr.CheckClaims(context.Background(), false); !errors.Is(err, errRateLimited) {
		t.Fatalf("CheckClaims error = %v, want a rate-limit stop", err)
	}
	if want := now.Add(netcheck.MaxRateLimitWait); !tr.claimsNotBefore.Equal(want) {
		t.Errorf("next pass not before %s, want %s (the cap)", tr.claimsNotBefore, want)
	}
}

func TestCheckClaims_MalformedCommitmentIsNeverLookedUp(t *testing.T) {
	store := newFakeStore()
	store.pending = []db.BurnClaim{
		pendingBurn("tx-short", "aabb", 1),
		pendingBurn("tx-ok", commitment("cc"), 2),
	}
	idx := &fakeIndexer{}
	tr := New(nil, idx, store, 100, 1000)

	pass, err := tr.CheckClaims(context.Background(), false)
	if err != nil {
		t.Fatalf("CheckClaims: %v", err)
	}
	checkSums(t, pass)
	if pass.Failed != 1 || pass.NotClaimed["tx-short"] || !pass.NotClaimed["tx-ok"] {
		t.Errorf("pass = %+v, want the malformed burn failed and the other not claimed", pass)
	}
	if want := []indexer.SubstateID{tombstoneOf(commitment("cc"))}; !reflect.DeepEqual(idx.calls, want) {
		t.Errorf("looked up %v, want %v", idx.calls, want)
	}
}

func TestCheckClaims_ContextCancelledStopsThePass(t *testing.T) {
	store := newFakeStore()
	store.pending = []db.BurnClaim{pendingBurn("tx1", commitment("aa"), 1), pendingBurn("tx2", commitment("bb"), 2)}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	idx := &fakeIndexer{answers: map[indexer.SubstateID]answer{
		tombstoneOf(commitment("aa")): {err: fmt.Errorf("indexer: GET /substates/{substate_id}: %w", context.Canceled)},
	}}
	tr := New(nil, idx, store, 100, 1000)

	pass, err := tr.CheckClaims(ctx, false)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("CheckClaims error = %v, want context.Canceled", err)
	}
	checkSums(t, pass)
	if len(idx.calls) != 1 || len(pass.NotClaimed) != 0 {
		t.Errorf("calls = %v, pass = %+v; want the pass stopped at the first", idx.calls, pass)
	}
}

func TestCheckClaims_ListErrors(t *testing.T) {
	for _, status := range []string{"pending", "stuck"} {
		t.Run(status, func(t *testing.T) {
			store := newFakeStore()
			store.pending = []db.BurnClaim{pendingBurn("tx1", commitment("aa"), 1)}
			store.listErr = map[string]error{status: errors.New("db down")}
			idx := &fakeIndexer{}
			tr := New(nil, idx, store, 100, 1000)

			pass, err := tr.CheckClaims(context.Background(), true)
			if err == nil || !strings.Contains(err.Error(), "list "+status) {
				t.Fatalf("CheckClaims error = %v, want the %s list named", err, status)
			}
			if pass.Checked != 0 || len(idx.calls) != 0 {
				t.Errorf("pass = %+v, calls = %v; want nothing looked up", pass, idx.calls)
			}
		})
	}
}

func TestCheckClaims_MarkClaimedFailureIsCounted(t *testing.T) {
	store := newFakeStore()
	store.pending = []db.BurnClaim{pendingBurn("tx1", commitment("aa"), 1)}
	store.markClaimedErr = errors.New("db down")
	idx := &fakeIndexer{answers: map[indexer.SubstateID]answer{tombstoneOf(commitment("aa")): verifiedUp}}
	tr := New(nil, idx, store, 100, 1000)

	pass, err := tr.CheckClaims(context.Background(), false)
	if err != nil {
		t.Fatalf("CheckClaims: %v", err)
	}
	checkSums(t, pass)
	if pass.Failed != 1 || pass.Claimed != 0 {
		t.Errorf("pass = %+v, want the failed write counted failed", pass)
	}
}

func TestCheckClaims_EmptyLists(t *testing.T) {
	store := newFakeStore()
	idx := &fakeIndexer{}
	tr := New(nil, idx, store, 100, 1000)

	pass, err := tr.CheckClaims(context.Background(), true)
	if err != nil {
		t.Fatalf("CheckClaims: %v", err)
	}
	if pass.Rows != 0 || pass.Checked != 0 || len(idx.calls) != 0 {
		t.Errorf("pass = %+v, calls = %v; want nothing", pass, idx.calls)
	}
}

func TestClaimPass_String(t *testing.T) {
	p := ClaimPass{Rows: 9, Checked: 7, Claimed: 1, Unverified: 2, Failed: 3, NotClaimed: map[string]bool{"tx": true}}
	got := p.String()
	if !strings.HasPrefix(got, "checked 7 of 9 burn(s): 1 newly claimed, 1 not claimed yet, 2 unverified, 3 failed") {
		t.Errorf("String() = %q", got)
	}
	if !strings.Contains(got, "-accept-unverified-claims") {
		t.Errorf("String() = %q, want the flag named when a claim is unverified", got)
	}
	p.Unverified = 0
	if got := p.String(); strings.Contains(got, "-accept-unverified-claims") {
		t.Errorf("String() = %q, want no hint without unverified claims", got)
	}
}
