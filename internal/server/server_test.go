package server

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Jagtech-Services/go-tari-ootle-explorer/internal/db"
)

// fakeStore is an in-memory Store double - no real Postgres involved, per
// DISPATCH_BRIEF.md's requirement that internal/server's HTTP handler tests use a
// mockable Store interface (mirroring internal/explorer/internal/vnhealth's own
// fake-dependency test convention), reserving real-Postgres coverage for
// internal/db's own read-method tests (see internal/db/reads_test.go).
type fakeStore struct {
	checkpoints    []db.EpochCheckpoint
	checkpointsErr error
	// lastAfterArg records the cursor ListEpochCheckpoints was last called with (nil
	// for the first page), and listCheckpointsCalls how often it was called.
	lastAfterArg         *db.CheckpointCursor
	listCheckpointsCalls int

	latest      []db.EpochCheckpoint
	latestErr   error
	latestCalls int

	validators    []db.ValidatorRow
	validatorsErr error

	summary    db.LiveValidatorEpochSummary
	summaryErr error

	burnClaims    []db.BurnClaim
	burnClaimsErr error
	// lastStatusArg records the status string ListBurnClaims was last called
	// with, so tests can assert the ?status= query param is threaded through
	// correctly.
	lastStatusArg string

	templates    []db.TemplateRegistryRow
	templatesErr error
	// lastBeforeTimeArg records the before cursor ListTemplateRegistry was last
	// called with.
	lastBeforeTimeArg time.Time
	// lastLimitArg/lastTemplatesLimitArg record the limit ListEpochCheckpoints/
	// ListTemplateRegistry were last called with - used to assert the routes' page
	// size and /api/checkpoints' and /api/templates' ?limit= param (default +
	// clamp) are threaded through correctly.
	lastLimitArg          int
	lastTemplatesLimitArg int
}

func (f *fakeStore) ListEpochCheckpoints(_ context.Context, after *db.CheckpointCursor, limit int) ([]db.EpochCheckpoint, error) {
	f.listCheckpointsCalls++
	f.lastAfterArg = after
	f.lastLimitArg = limit
	if f.checkpointsErr != nil {
		return nil, f.checkpointsErr
	}
	return f.checkpoints, nil
}

func (f *fakeStore) LatestEpochCheckpoints(context.Context) ([]db.EpochCheckpoint, error) {
	f.latestCalls++
	if f.latestErr != nil {
		return nil, f.latestErr
	}
	return f.latest, nil
}

// sha is a recognizable 64-hex-digit checkpoint hash: c repeated.
func sha(c string) string { return strings.Repeat(c, 64) }

// checkpointRow is an epoch_checkpoints row as the db package reads it.
func checkpointRow(epoch uint64, start, end uint32, hash string) db.EpochCheckpoint {
	return db.EpochCheckpoint{
		Epoch:                  epoch,
		ShardGroupStart:        start,
		ShardGroupEndInclusive: end,
		CheckpointSHA256:       hash,
		FirstSeenAt:            time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC),
	}
}

func (f *fakeStore) ListValidators(_ context.Context) ([]db.ValidatorRow, error) {
	if f.validatorsErr != nil {
		return nil, f.validatorsErr
	}
	return f.validators, nil
}

func (f *fakeStore) GetLiveValidatorEpochSummary(_ context.Context) (db.LiveValidatorEpochSummary, error) {
	if f.summaryErr != nil {
		return db.LiveValidatorEpochSummary{}, f.summaryErr
	}
	return f.summary, nil
}

func (f *fakeStore) ListBurnClaims(_ context.Context, status string) ([]db.BurnClaim, error) {
	f.lastStatusArg = status
	if f.burnClaimsErr != nil {
		return nil, f.burnClaimsErr
	}
	return f.burnClaims, nil
}

func (f *fakeStore) ListTemplateRegistry(_ context.Context, before time.Time, limit int) ([]db.TemplateRegistryRow, error) {
	f.lastBeforeTimeArg = before
	f.lastTemplatesLimitArg = limit
	if f.templatesErr != nil {
		return nil, f.templatesErr
	}
	return f.templates, nil
}

func newTestServer(t *testing.T, store *fakeStore) *Server {
	t.Helper()
	srv, err := New(store)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	return srv
}

func doRequest(t *testing.T, h http.Handler, method, target string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, target, nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

// TestHandleHome_HappyPath covers GET / rendering every panel successfully -
// including the "stuck burn claims surfaced on the calm default view" behavior
// DISPATCH_BRIEF.md explicitly calls out as the one comprehensive-data exception to
// progressive disclosure.
func TestHandleHome_HappyPath(t *testing.T) {
	store := &fakeStore{
		latest:     []db.EpochCheckpoint{checkpointRow(1092, 1, 128, sha("a")), checkpointRow(1090, 129, 256, sha("b"))},
		summary:    db.LiveValidatorEpochSummary{Epoch: 5, Count: 3},
		templates:  []db.TemplateRegistryRow{{TemplateAddress: "addr-1", TemplateName: "Tmpl", AuthorPublicKey: "author-1", AtEpoch: 5}},
		burnClaims: []db.BurnClaim{{L1BurnTxHash: "kernel-1", Commitment: "commit-1", BurnHeight: 100, Status: "stuck"}},
	}
	srv := newTestServer(t, store)

	rec := doRequest(t, srv.Handler(), "GET", "/")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	for _, want := range []string{sha("a"), sha("b"), "1-128", "129-256", "1092", "1090"} {
		if !strings.Contains(body, want) {
			t.Errorf("body missing the latest checkpoints' %q, got: %s", want, body)
		}
	}
	// Only the shard group that is behind is marked, with how far.
	if n := strings.Count(body, "epoch(s) behind"); n != 1 || !strings.Contains(body, "(2 epoch(s) behind)") {
		t.Errorf("body marks %d checkpoints as behind, want only 129-256, by 2 epochs: %s", n, body)
	}
	if strings.Contains(body, "/blocks") {
		t.Errorf("body still links /blocks: %s", body)
	}
	if !strings.Contains(body, "5") { // epoch
		t.Errorf("body missing validator summary epoch, got: %s", body)
	}
	if !strings.Contains(body, "Tmpl") {
		t.Errorf("body missing recent template, got: %s", body)
	}
	if !strings.Contains(body, "kernel-1") || !strings.Contains(body, "stuck burn claim") {
		t.Errorf("body missing stuck burn claim banner, got: %s", body)
	}
}

// TestHandleHome_DegradesPerPanelOnError covers home page's per-panel error
// isolation: one Store method failing must not 500 the whole page, and must not
// prevent the other, successfully-loaded panels from rendering.
func TestHandleHome_DegradesPerPanelOnError(t *testing.T) {
	store := &fakeStore{
		latestErr:  errors.New("boom"),
		summary:    db.LiveValidatorEpochSummary{Epoch: 9, Count: 1},
		templates:  []db.TemplateRegistryRow{{TemplateAddress: "addr-1", TemplateName: "Tmpl", AtEpoch: 9}},
		burnClaims: nil, // no stuck claims - the calm, no-banner default state
	}
	srv := newTestServer(t, store)

	rec := doRequest(t, srv.Handler(), "GET", "/")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (a single panel's error must not 500 the page); body=%s", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	if !strings.Contains(body, "unable to load the latest checkpoints") {
		t.Errorf("body missing checkpoints-panel error message, got: %s", body)
	}
	if strings.Contains(body, "No epoch checkpoints recorded yet") {
		t.Errorf("body reads a failed checkpoints query as none recorded: %s", body)
	}
	if !strings.Contains(body, "Tmpl") {
		t.Errorf("body missing recent template (should still render despite the checkpoints error), got: %s", body)
	}
	if strings.Contains(strings.ToLower(body), "stuck burn claim(s)") {
		t.Errorf("body should not show a stuck-claims banner when there are none, got: %s", body)
	}
}

// TestHandleHome_NoCheckpointsYet covers the checkpoints panel of a store that
// records none yet.
func TestHandleHome_NoCheckpointsYet(t *testing.T) {
	srv := newTestServer(t, &fakeStore{})
	rec := doRequest(t, srv.Handler(), "GET", "/")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	if body := rec.Body.String(); !strings.Contains(body, "No epoch checkpoints recorded yet") {
		t.Errorf("body missing the empty checkpoints note, got: %s", body)
	}
}

// TestHandleCheckpointsList covers GET /checkpoints: the first page, and a "load
// more" button whose cursor is the last row's.
func TestHandleCheckpointsList(t *testing.T) {
	hash := "c0ffee" + strings.Repeat("0", 58)
	set := strings.Repeat("d", 64)
	store := &fakeStore{checkpoints: []db.EpochCheckpoint{
		checkpointRow(1092, 1, 128, sha("a")),
		checkpointRow(1092, 129, 256, sha("b")),
		checkpointRow(1091, 129, 256, hash),
	}}
	store.checkpoints[2].NextEpochValidatorSetHash = &set
	srv := newTestServer(t, store)

	rec := doRequest(t, srv.Handler(), "GET", "/checkpoints")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	if store.lastAfterArg != nil || store.lastLimitArg != PageSize {
		t.Errorf("ListEpochCheckpoints(after %v, limit %d), want the first page of %d", store.lastAfterArg, store.lastLimitArg, PageSize)
	}
	body := rec.Body.String()
	for _, want := range []string{sha("a"), sha("b"), hash, set, "1-128", "129-256", "2026-12-01 10:00:00 UTC"} {
		if !strings.Contains(body, want) {
			t.Errorf("body missing %q, got: %s", want, body)
		}
	}
	if !strings.Contains(body, "/checkpoints/partial?after=1091%3A129-256") {
		t.Errorf("body missing the load-more cursor of the last row (1091:129-256), got: %s", body)
	}
}

// TestHandleCheckpointsList_Error covers GET /checkpoints' 500 path - the list IS the
// whole page's content, so a Store failure here is a real 500, not a degraded panel.
func TestHandleCheckpointsList_Error(t *testing.T) {
	srv := newTestServer(t, &fakeStore{checkpointsErr: errors.New("boom")})
	rec := doRequest(t, srv.Handler(), "GET", "/checkpoints")
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500; body=%s", rec.Code, rec.Body.String())
	}
}

// TestHandleCheckpointsPartial covers the HTMX "load more" endpoint: the cursor is
// parsed from ?after= and passed to the Store, and only rows (no layout) are
// rendered.
func TestHandleCheckpointsPartial(t *testing.T) {
	store := &fakeStore{checkpoints: []db.EpochCheckpoint{checkpointRow(1091, 1, 128, sha("e"))}}
	srv := newTestServer(t, store)

	for _, after := range []string{"1092:129-256", "1092%3A129-256"} {
		rec := doRequest(t, srv.Handler(), "GET", "/checkpoints/partial?after="+after)
		if rec.Code != http.StatusOK {
			t.Fatalf("after=%s: status = %d, want 200; body=%s", after, rec.Code, rec.Body.String())
		}
		want := db.CheckpointCursor{Epoch: 1092, ShardGroupStart: 129, ShardGroupEndInclusive: 256}
		if store.lastAfterArg == nil || *store.lastAfterArg != want || store.lastLimitArg != PageSize {
			t.Errorf("after=%s: ListEpochCheckpoints(after %v, limit %d), want after %v limit %d", after, store.lastAfterArg, store.lastLimitArg, want, PageSize)
		}
		body := rec.Body.String()
		if !strings.Contains(body, sha("e")) {
			t.Errorf("body missing expected row, got: %s", body)
		}
		if strings.Contains(body, "<html") || strings.Contains(body, "<nav") {
			t.Errorf("partial response should not include the surrounding layout, got: %s", body)
		}
	}
}

// TestHandleCheckpointsPartial_InvalidAfter covers the 400 path: a missing or
// malformed cursor is refused, never read as the first page.
func TestHandleCheckpointsPartial_InvalidAfter(t *testing.T) {
	for _, after := range invalidCursors {
		store := &fakeStore{}
		srv := newTestServer(t, store)
		rec := doRequest(t, srv.Handler(), "GET", "/checkpoints/partial?after="+after)
		if rec.Code != http.StatusBadRequest {
			t.Errorf("after=%q: status = %d, want 400; body=%s", after, rec.Code, rec.Body.String())
		}
		if store.listCheckpointsCalls != 0 {
			t.Errorf("after=%q: the store was asked for checkpoints", after)
		}
	}
}

// invalidCursors are ?after= values that are not "<epoch>:<start>-<end>", URL-encoded.
var invalidCursors = []string{
	"", "x", "1092", "1092:", "1092:1", "1092:1-", ":1-128", "1092:-128", "1092:a-128",
	"1092:1-b", "-1:1-128", "%2B1:1-128", "1092:129-1", "1092:1-4294967296",
	"18446744073709551616:1-128", "1092:1-128-256", "1092:1:128", "1092%3A+1-128",
	"1092:0-4294967296",
}

func TestCheckpointCursorRoundTrip(t *testing.T) {
	for _, c := range []db.EpochCheckpoint{
		checkpointRow(0, 0, 0, ""),
		checkpointRow(1092, 1, 128, ""),
		checkpointRow(1<<64-1, 0, 256, ""),
		checkpointRow(7, 4294967295, 4294967295, ""),
	} {
		got, err := parseCheckpointCursor(formatCheckpointCursor(c))
		want := db.CheckpointCursor{Epoch: c.Epoch, ShardGroupStart: c.ShardGroupStart, ShardGroupEndInclusive: c.ShardGroupEndInclusive}
		if err != nil || got != want {
			t.Errorf("parseCheckpointCursor(%q) = %v, %v; want %v", formatCheckpointCursor(c), got, err, want)
		}
	}
}

func TestEpochsBehind(t *testing.T) {
	rows := []db.EpochCheckpoint{
		checkpointRow(1092, 1, 64, ""),
		checkpointRow(1089, 65, 128, ""),
		checkpointRow(1092, 129, 256, ""),
	}
	if got := epochsBehind(rows); len(got) != 3 || got[0] != 0 || got[1] != 3 || got[2] != 0 {
		t.Errorf("epochsBehind() = %v, want [0 3 0]", got)
	}
	if got := epochsBehind(nil); len(got) != 0 {
		t.Errorf("epochsBehind(nil) = %v, want none", got)
	}
}

// TestHandleBlocks_MovedToCheckpoints covers GET /blocks, the page that listed
// synthetic blocks: a permanent redirect to /checkpoints.
func TestHandleBlocks_MovedToCheckpoints(t *testing.T) {
	store := &fakeStore{}
	srv := newTestServer(t, store)
	rec := doRequest(t, srv.Handler(), "GET", "/blocks")
	if rec.Code != http.StatusMovedPermanently || rec.Header().Get("Location") != "/checkpoints" {
		t.Fatalf("status = %d, Location = %q; want 301 to /checkpoints", rec.Code, rec.Header().Get("Location"))
	}
	if store.listCheckpointsCalls != 0 || store.latestCalls != 0 {
		t.Errorf("the redirect read the store")
	}
}

// TestHandleBlocksPartial_Gone covers the "load more" request of a /blocks page
// loaded before the change: 410 Gone, naming /checkpoints.
func TestHandleBlocksPartial_Gone(t *testing.T) {
	srv := newTestServer(t, &fakeStore{})
	rec := doRequest(t, srv.Handler(), "GET", "/blocks/partial?before=10")
	if rec.Code != http.StatusGone {
		t.Fatalf("status = %d, want 410; body=%s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "/checkpoints") {
		t.Errorf("body does not name /checkpoints: %s", rec.Body.String())
	}
}

// TestLayout_LinksCheckpoints covers the navigation bar of every page.
func TestLayout_LinksCheckpoints(t *testing.T) {
	srv := newTestServer(t, &fakeStore{})
	for _, path := range []string{"/", "/checkpoints", "/validators", "/burn-claims", "/templates"} {
		body := doRequest(t, srv.Handler(), "GET", path).Body.String()
		if !strings.Contains(body, `<a href="/checkpoints">Checkpoints</a>`) || strings.Contains(body, `href="/blocks"`) {
			t.Errorf("%s: navigation does not link /checkpoints in place of /blocks: %s", path, body)
		}
	}
}

// TestHandleValidators covers GET /validators: the full roster renders, including
// consensus_status/last_checked_at fields db.Validator's write-side struct doesn't
// even carry.
func TestHandleValidators(t *testing.T) {
	status := "Running"
	store := &fakeStore{validators: []db.ValidatorRow{
		{PublicKey: "pubkey-a", LastSeenEpoch: 10, ShardGroupStart: 1, ShardGroupEndInclusive: 128, ConsensusStatus: &status, LastCheckedAt: time.Now()},
	}}
	srv := newTestServer(t, store)

	rec := doRequest(t, srv.Handler(), "GET", "/validators")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	if !strings.Contains(body, "pubkey-a") || !strings.Contains(body, "Running") {
		t.Errorf("body missing expected validator row, got: %s", body)
	}
}

// TestHandleValidators_Error covers GET /validators' 500 path.
func TestHandleValidators_Error(t *testing.T) {
	srv := newTestServer(t, &fakeStore{validatorsErr: errors.New("boom")})
	rec := doRequest(t, srv.Handler(), "GET", "/validators")
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500; body=%s", rec.Code, rec.Body.String())
	}
}

// TestHandleBurnClaims_StatusFilter covers GET /burn-claims?status=... threading the
// query param through to the Store call, and defaulting to "" (all) when absent.
func TestHandleBurnClaims_StatusFilter(t *testing.T) {
	store := &fakeStore{burnClaims: []db.BurnClaim{{L1BurnTxHash: "kernel-1", Commitment: "commit-1", BurnHeight: 100, Status: "stuck"}}}
	srv := newTestServer(t, store)

	rec := doRequest(t, srv.Handler(), "GET", "/burn-claims?status=stuck")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	if store.lastStatusArg != "stuck" {
		t.Errorf("lastStatusArg = %q, want \"stuck\"", store.lastStatusArg)
	}
	if !strings.Contains(rec.Body.String(), "kernel-1") {
		t.Errorf("body missing expected claim row, got: %s", rec.Body.String())
	}

	rec2 := doRequest(t, srv.Handler(), "GET", "/burn-claims")
	if rec2.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec2.Code)
	}
	if store.lastStatusArg != "" {
		t.Errorf("lastStatusArg = %q, want \"\" (default: show all)", store.lastStatusArg)
	}
}

// TestHandleBurnClaims_Error covers GET /burn-claims' 500 path.
func TestHandleBurnClaims_Error(t *testing.T) {
	srv := newTestServer(t, &fakeStore{burnClaimsErr: errors.New("boom")})
	rec := doRequest(t, srv.Handler(), "GET", "/burn-claims")
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500; body=%s", rec.Code, rec.Body.String())
	}
}

// TestHandleTemplatesList covers GET /templates rendering rows and the load-more
// cursor (an RFC3339Nano-encoded first_seen_at, per templates_list.html's
// {{rfc3339nano $last.FirstSeenAt}}).
func TestHandleTemplatesList(t *testing.T) {
	seenAt := time.Date(2026, 9, 13, 12, 0, 0, 0, time.UTC)
	store := &fakeStore{templates: []db.TemplateRegistryRow{
		{TemplateAddress: "addr-1", TemplateName: "Tmpl", AuthorPublicKey: "author-1", AtEpoch: 5, FirstSeenAt: seenAt},
	}}
	srv := newTestServer(t, store)

	rec := doRequest(t, srv.Handler(), "GET", "/templates")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	if !strings.Contains(body, "Tmpl") || !strings.Contains(body, "addr-1") {
		t.Errorf("body missing expected template row, got: %s", body)
	}
	wantCursor := "/templates/partial?before=" + seenAt.Format(time.RFC3339Nano)
	if !strings.Contains(body, wantCursor) {
		t.Errorf("body missing correct load-more cursor %q, got: %s", wantCursor, body)
	}
}

// TestHandleTemplatesList_Error covers GET /templates' 500 path.
func TestHandleTemplatesList_Error(t *testing.T) {
	srv := newTestServer(t, &fakeStore{templatesErr: errors.New("boom")})
	rec := doRequest(t, srv.Handler(), "GET", "/templates")
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500; body=%s", rec.Code, rec.Body.String())
	}
}

// TestHandleTemplatesPartial covers the HTMX "load more" endpoint for /templates:
// the RFC3339Nano ?before= cursor round-trips correctly back into a time.Time.
func TestHandleTemplatesPartial(t *testing.T) {
	before := time.Date(2026, 9, 13, 12, 0, 0, 0, time.UTC)
	store := &fakeStore{templates: []db.TemplateRegistryRow{{TemplateAddress: "addr-0", TemplateName: "Older"}}}
	srv := newTestServer(t, store)

	rec := doRequest(t, srv.Handler(), "GET", "/templates/partial?before="+before.Format(time.RFC3339Nano))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	if !store.lastBeforeTimeArg.Equal(before) {
		t.Errorf("lastBeforeTimeArg = %v, want %v", store.lastBeforeTimeArg, before)
	}
	if !strings.Contains(rec.Body.String(), "Older") {
		t.Errorf("body missing expected row, got: %s", rec.Body.String())
	}
}

// TestHandleTemplatesPartial_InvalidBefore covers the 400 path for a malformed/
// missing ?before= param.
func TestHandleTemplatesPartial_InvalidBefore(t *testing.T) {
	srv := newTestServer(t, &fakeStore{})
	rec := doRequest(t, srv.Handler(), "GET", "/templates/partial?before=not-a-time")
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400; body=%s", rec.Code, rec.Body.String())
	}
}

// TestHandleHealth covers GET /health: always 200, reporting the database as
// reachable when the underlying (cheap) query succeeds.
func TestHandleHealth(t *testing.T) {
	srv := newTestServer(t, &fakeStore{summary: db.LiveValidatorEpochSummary{}})
	rec := doRequest(t, srv.Handler(), "GET", "/health")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	if rec.Body.String() != "ok (server process) - database: reachable\n" {
		t.Errorf("body = %q, want it to report the database as reachable", rec.Body.String())
	}
}

// TestHandleHealth_DegradedDatabase covers /health's "always 200, report degraded
// database in the body" behavior per this handler's own doc comment - a Postgres
// outage is not reason to fail this liveness probe for the HTTP process itself.
func TestHandleHealth_DegradedDatabase(t *testing.T) {
	srv := newTestServer(t, &fakeStore{summaryErr: errors.New("failed to connect to `user=explorer database=explorer`: db.internal:5432: connection refused")})
	rec := doRequest(t, srv.Handler(), "GET", "/health")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 even when the database is degraded; body=%s", rec.Code, rec.Body.String())
	}
	if rec.Body.String() != "ok (server process) - database: degraded\n" {
		t.Errorf("body = %q, want it to report the database as degraded and no more", rec.Body.String())
	}
}
