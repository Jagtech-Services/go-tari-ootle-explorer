// Package server implements the v1 read-only HTTP UI for this repo's four data
// surfaces (indexer-backed epoch checkpoints and validators, validator health,
// burn-claim tracking, and the community template registry mirror) - the last piece
// of AGENTS.md's v1 build order.
//
// IMPORTANT: cmd/server (the only binary that constructs a Server) is READ-ONLY over
// Postgres. It never polls tari_indexer, tari_validator_node, an L1 base node, or the
// community metadata server itself - internal/explorer, internal/vnhealth,
// internal/burnclaim, and internal/registry (run as separate cmd/explorer,
// cmd/vnhealth, cmd/burnclaim, cmd/registry processes) are the only writers. This
// package's Server only ever calls the Store interface's List*/Get* methods.
//
// Progressive disclosure (per AGENTS.md's durable UX convention, and
// DISPATCH_BRIEF.md's explicit requirement for this dispatch): the home page (/)
// stays calm and liveness-focused - the latest checkpoint of each shard group, a live
// validator/committee status SUMMARY (not a full roster dump), recent template
// publishes, and any currently-
// stuck burn claims (a stuck claim is itself a liveness-relevant signal, unlike
// routine pending/claimed ones, so it belongs on the calm default view even though
// the FULL burn-claims history does not). Comprehensive/noisy data - every burn claim
// regardless of status, every recorded checkpoint, the full validator roster, the
// full template catalogue - is collected in full (never filtered away) but lives in
// separate dedicated views (/checkpoints, /validators, /burn-claims, /templates),
// reachable via nav links.
//
// # Blocks
//
// The explorer used to record a synthetic "block" per poll in ootle_blocks, derived
// from a checkpoint header the v0.57 indexer no longer serves as JSON. It records
// epoch checkpoints instead (internal/db.EpochCheckpoint), so /blocks redirects to
// /checkpoints, and /blocks/partial and /api/blocks answer 410 Gone, naming the
// replacement. Nothing reads or writes ootle_blocks any more.
//
// Same net/http + html/template + HTMX-via-CDN-script conventions as
// go-tari-explorer's own internal/server (see that package's server.go/
// templates/layout.html/templates/blocks_list.html, fetched read-only as this
// dispatch's structural reference - not copied verbatim, since this repo has four
// data sources feeding one UI instead of one).
package server

import (
	"context"
	"embed"
	"fmt"
	"html/template"
	"io"
	"log"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/Jagtech-Services/go-tari-ootle-explorer/internal/db"
)

//go:embed templates/*.html
var templateFS embed.FS

// PageSize is the number of rows returned per page/HTMX "load more" request on the
// /checkpoints and /templates list views.
const PageSize = 25

// HomePageSampleSize is how many rows the home page's "recent template publishes"
// panel shows - deliberately small, per this package's own doc comment on
// progressive disclosure: the home page is a calm liveness snapshot, not a
// comprehensive list. Its checkpoints panel shows the latest checkpoint of every
// shard group, one row each.
const HomePageSampleSize = 10

// funcs is the html/template FuncMap shared by every parsed template.
var funcs = template.FuncMap{
	"sub": func(a, b int) int { return a - b },
	// rfc3339nano renders a time.Time in RFC3339Nano - used by templates_list.html's
	// "load more" button to build a ?before= cursor value handleTemplatesPartial
	// can parse back with time.Parse(time.RFC3339Nano, ...) without any precision
	// loss (first_seen_at is a TIMESTAMPTZ, sub-second precision matters for a
	// correct, non-duplicating/non-skipping cursor).
	"rfc3339nano": func(t time.Time) string { return t.Format(time.RFC3339Nano) },
}

// Store is the subset of *db.DB's read methods Server needs. *db.DB satisfies this
// interface as-is (see internal/db/reads.go); tests supply a fake, matching the
// mockable-interface convention internal/explorer/internal/vnhealth already use for
// their own dependencies.
type Store interface {
	ListEpochCheckpoints(ctx context.Context, after *db.CheckpointCursor, limit int) ([]db.EpochCheckpoint, error)
	LatestEpochCheckpoints(ctx context.Context) ([]db.EpochCheckpoint, error)
	ListValidators(ctx context.Context) ([]db.ValidatorRow, error)
	GetLiveValidatorEpochSummary(ctx context.Context) (db.LiveValidatorEpochSummary, error)
	ListBurnClaims(ctx context.Context, status string) ([]db.BurnClaim, error)
	ListTemplateRegistry(ctx context.Context, before time.Time, limit int) ([]db.TemplateRegistryRow, error)
}

var _ Store = (*db.DB)(nil)

// Server holds the dependencies needed to serve HTTP requests.
type Server struct {
	Store Store

	homeTmpl            *template.Template
	checkpointsListTmpl *template.Template
	checkpointsRowsTmpl *template.Template
	validatorsTmpl      *template.Template
	burnClaimsTmpl      *template.Template
	templatesListTmpl   *template.Template
	templatesRowsTmpl   *template.Template
	apiDocsTmpl         *template.Template
}

// New parses the embedded templates and constructs a Server. Returns an error if the
// templates fail to parse (a build-time programming error, not a runtime/request
// error).
func New(store Store) (*Server, error) {
	homeTmpl, err := template.New("layout.html").Funcs(funcs).ParseFS(templateFS, "templates/layout.html", "templates/home.html")
	if err != nil {
		return nil, fmt.Errorf("server: parse home templates: %w", err)
	}
	checkpointsListTmpl, err := template.New("layout.html").Funcs(funcs).ParseFS(templateFS, "templates/layout.html", "templates/checkpoints_list.html")
	if err != nil {
		return nil, fmt.Errorf("server: parse checkpoints list templates: %w", err)
	}
	checkpointsRowsTmpl, err := template.New("rows-only").Funcs(funcs).ParseFS(templateFS, "templates/checkpoints_list.html")
	if err != nil {
		return nil, fmt.Errorf("server: parse checkpoints rows template: %w", err)
	}
	validatorsTmpl, err := template.New("layout.html").Funcs(funcs).ParseFS(templateFS, "templates/layout.html", "templates/validators_list.html")
	if err != nil {
		return nil, fmt.Errorf("server: parse validators template: %w", err)
	}
	burnClaimsTmpl, err := template.New("layout.html").Funcs(funcs).ParseFS(templateFS, "templates/layout.html", "templates/burn_claims_list.html")
	if err != nil {
		return nil, fmt.Errorf("server: parse burn claims template: %w", err)
	}
	templatesListTmpl, err := template.New("layout.html").Funcs(funcs).ParseFS(templateFS, "templates/layout.html", "templates/templates_list.html")
	if err != nil {
		return nil, fmt.Errorf("server: parse templates list templates: %w", err)
	}
	templatesRowsTmpl, err := template.New("rows-only").Funcs(funcs).ParseFS(templateFS, "templates/templates_list.html")
	if err != nil {
		return nil, fmt.Errorf("server: parse templates rows template: %w", err)
	}
	// api_docs.html is a standalone page (Swagger UI's own layout would clash
	// with layout.html's nav-bar chrome - see that template's own comment), so
	// it's parsed on its own rather than alongside templates/layout.html like
	// every other *Tmpl above.
	apiDocsTmpl, err := template.New("api_docs.html").Funcs(funcs).ParseFS(templateFS, "templates/api_docs.html")
	if err != nil {
		return nil, fmt.Errorf("server: parse api docs template: %w", err)
	}

	return &Server{
		Store:               store,
		homeTmpl:            homeTmpl,
		checkpointsListTmpl: checkpointsListTmpl,
		checkpointsRowsTmpl: checkpointsRowsTmpl,
		validatorsTmpl:      validatorsTmpl,
		burnClaimsTmpl:      burnClaimsTmpl,
		templatesListTmpl:   templatesListTmpl,
		templatesRowsTmpl:   templatesRowsTmpl,
		apiDocsTmpl:         apiDocsTmpl,
	}, nil
}

// Handler builds the top-level http.Handler with every route registered - see this
// package's doc comment for the progressive-disclosure reasoning behind the route
// split, and DISPATCH_BRIEF.md for the exact route list this mirrors.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /", s.handleHome)
	mux.HandleFunc("GET /checkpoints", s.handleCheckpointsList)
	mux.HandleFunc("GET /checkpoints/partial", s.handleCheckpointsPartial)
	mux.HandleFunc("GET /blocks", s.handleBlocksMoved)
	mux.HandleFunc("GET /blocks/partial", s.handleBlocksPartialGone)
	mux.HandleFunc("GET /validators", s.handleValidators)
	mux.HandleFunc("GET /burn-claims", s.handleBurnClaims)
	mux.HandleFunc("GET /templates", s.handleTemplatesList)
	mux.HandleFunc("GET /templates/partial", s.handleTemplatesPartial)
	mux.HandleFunc("GET /health", s.handleHealth)

	// Dedicated JSON API namespace - see internal/server/api.go's own doc comment
	// for why this is a separate namespace rather than a ?json=1 alias on the
	// routes above (a user-clarified design decision, per
	// DISPATCH_BRIEF_JSON_API.md). None of the HTML routes registered above are
	// touched by this.
	mux.HandleFunc("GET /api/checkpoints", s.handleAPICheckpoints)
	mux.HandleFunc("GET /api/blocks", s.handleAPIBlocksGone)
	mux.HandleFunc("GET /api/validators", s.handleAPIValidators)
	mux.HandleFunc("GET /api/burn-claims", s.handleAPIBurnClaims)
	mux.HandleFunc("GET /api/templates", s.handleAPITemplates)
	mux.HandleFunc("GET /api/health", s.handleAPIHealth)
	mux.HandleFunc("GET /api/tip-info", s.handleAPITipInfo)

	// OpenAPI spec + served Swagger UI - per DISPATCH_BRIEF_OPENAPI.md. /api/spec
	// serves the checked-in docs/openapi.yaml (embedded via docs.OpenAPISpecYAML);
	// /api/docs serves a minimal Swagger UI page pointed at it.
	mux.HandleFunc("GET /api/spec", s.handleAPISpec)
	mux.HandleFunc("GET /api/docs", s.handleAPIDocs)

	return mux
}

// ---- view adapters (presentation-only, keep db package free of display concerns) ----

type checkpointView struct {
	db.EpochCheckpoint
	// EpochsBehind is set on the home page's latest checkpoints only: see
	// epochsBehind.
	EpochsBehind uint64
}

func (c checkpointView) ShardGroupDisplay() string {
	return fmt.Sprintf("%d-%d", c.ShardGroupStart, c.ShardGroupEndInclusive)
}

func (c checkpointView) NextEpochValidatorSetHashDisplay() string {
	if c.NextEpochValidatorSetHash == nil || *c.NextEpochValidatorSetHash == "" {
		return "-"
	}
	return *c.NextEpochValidatorSetHash
}

func (c checkpointView) FirstSeenAtDisplay() string {
	return c.FirstSeenAt.UTC().Format("2006-01-02 15:04:05 UTC")
}

// Cursor is the row's position as checkpoints_list.html's "load more" button and
// /api/checkpoints' ?after= take it: see formatCheckpointCursor.
func (c checkpointView) Cursor() string {
	return formatCheckpointCursor(c.EpochCheckpoint)
}

func toCheckpointViews(checkpoints []db.EpochCheckpoint) []checkpointView {
	out := make([]checkpointView, len(checkpoints))
	for i, c := range checkpoints {
		out[i] = checkpointView{EpochCheckpoint: c}
	}
	return out
}

// toLatestCheckpointViews is toCheckpointViews for db.LatestEpochCheckpoints' rows,
// each marked with how many epochs it is behind the newest of them.
func toLatestCheckpointViews(checkpoints []db.EpochCheckpoint) []checkpointView {
	out := toCheckpointViews(checkpoints)
	behind := epochsBehind(checkpoints)
	for i := range out {
		out[i].EpochsBehind = behind[i]
	}
	return out
}

// epochsBehind returns, for each of db.LatestEpochCheckpoints' rows, how many epochs
// it is behind the newest of them. Those rows can be of different epochs: a shard
// group whose latest recorded checkpoint is older than the others' keeps it, so a
// reader must not take it for the current epoch's.
func epochsBehind(latest []db.EpochCheckpoint) []uint64 {
	var newest uint64
	for _, c := range latest {
		newest = max(newest, c.Epoch)
	}
	out := make([]uint64, len(latest))
	for i, c := range latest {
		out[i] = newest - c.Epoch
	}
	return out
}

// formatCheckpointCursor is a checkpoint's position in db.ListEpochCheckpoints'
// order as a query parameter value: "<epoch>:<shard group start>-<shard group end
// inclusive>", e.g. "1092:1-128".
func formatCheckpointCursor(c db.EpochCheckpoint) string {
	return fmt.Sprintf("%d:%d-%d", c.Epoch, c.ShardGroupStart, c.ShardGroupEndInclusive)
}

// parseCheckpointCursor parses formatCheckpointCursor's form. It refuses anything
// else, including a shard group whose start is after its end.
func parseCheckpointCursor(s string) (db.CheckpointCursor, error) {
	epoch, group, ok := strings.Cut(s, ":")
	if !ok {
		return db.CheckpointCursor{}, fmt.Errorf("cursor %q is not <epoch>:<start>-<end>", s)
	}
	start, end, ok := strings.Cut(group, "-")
	if !ok {
		return db.CheckpointCursor{}, fmt.Errorf("cursor %q is not <epoch>:<start>-<end>", s)
	}
	e, err := strconv.ParseUint(epoch, 10, 64)
	if err != nil {
		return db.CheckpointCursor{}, fmt.Errorf("cursor %q: epoch: %w", s, err)
	}
	st, err := strconv.ParseUint(start, 10, 32)
	if err != nil {
		return db.CheckpointCursor{}, fmt.Errorf("cursor %q: shard group start: %w", s, err)
	}
	en, err := strconv.ParseUint(end, 10, 32)
	if err != nil {
		return db.CheckpointCursor{}, fmt.Errorf("cursor %q: shard group end: %w", s, err)
	}
	if st > en {
		return db.CheckpointCursor{}, fmt.Errorf("cursor %q: shard group start is after its end", s)
	}
	return db.CheckpointCursor{Epoch: e, ShardGroupStart: uint32(st), ShardGroupEndInclusive: uint32(en)}, nil
}

type validatorView struct {
	db.ValidatorRow
}

func (v validatorView) ConsensusStatusDisplay() string {
	if v.ConsensusStatus == nil || *v.ConsensusStatus == "" {
		return "unknown"
	}
	return *v.ConsensusStatus
}

func (v validatorView) LastCheckedAtDisplay() string {
	return v.LastCheckedAt.UTC().Format("2006-01-02 15:04:05 UTC")
}

func (v validatorView) ShardRangeDisplay() string {
	return fmt.Sprintf("[%d, %d]", v.ShardGroupStart, v.ShardGroupEndInclusive)
}

func toValidatorViews(validators []db.ValidatorRow) []validatorView {
	out := make([]validatorView, len(validators))
	for i, v := range validators {
		out[i] = validatorView{v}
	}
	return out
}

type burnClaimView struct {
	db.BurnClaim
}

func (b burnClaimView) ClaimPublicKeyDisplay() string {
	if b.ClaimPublicKey == nil || *b.ClaimPublicKey == "" {
		return "-"
	}
	return *b.ClaimPublicKey
}

func (b burnClaimView) ClaimTxIDDisplay() string {
	if b.ClaimTxID == nil || *b.ClaimTxID == "" {
		return "-"
	}
	return *b.ClaimTxID
}

func (b burnClaimView) ClaimedAtDisplay() string {
	if b.ClaimedAt == nil {
		return "-"
	}
	return b.ClaimedAt.UTC().Format("2006-01-02 15:04:05 UTC")
}

func toBurnClaimViews(claims []db.BurnClaim) []burnClaimView {
	out := make([]burnClaimView, len(claims))
	for i, c := range claims {
		out[i] = burnClaimView{c}
	}
	return out
}

type templateRegistryView struct {
	db.TemplateRegistryRow
}

// AuthorDisplay prefers the metadata server's human-friendly author name when known,
// falling back to the raw author_public_key (always present, from the indexer
// catalogue side) otherwise.
func (t templateRegistryView) AuthorDisplay() string {
	if t.AuthorFriendlyName != nil && *t.AuthorFriendlyName != "" {
		return *t.AuthorFriendlyName
	}
	return t.AuthorPublicKey
}

func (t templateRegistryView) CodeSizeDisplay() string {
	if t.CodeSize == nil {
		return "-"
	}
	return fmt.Sprintf("%d bytes", *t.CodeSize)
}

func (t templateRegistryView) FirstSeenAtDisplay() string {
	return t.FirstSeenAt.UTC().Format("2006-01-02 15:04:05 UTC")
}

func toTemplateRegistryViews(entries []db.TemplateRegistryRow) []templateRegistryView {
	out := make([]templateRegistryView, len(entries))
	for i, e := range entries {
		out[i] = templateRegistryView{e}
	}
	return out
}

// ---- handlers ----

// handleHome serves GET /: the calm, liveness-focused default view - see this
// package's doc comment. Every panel degrades to an inline error message on its own
// query failure rather than failing the whole page - one data source being
// temporarily unavailable/erroring isn't reason enough to 500 a page whose other
// three panels loaded fine.
func (s *Server) handleHome(w http.ResponseWriter, r *http.Request) {
	data := struct {
		Checkpoints          []checkpointView
		CheckpointsError     string
		ValidatorSummary     db.LiveValidatorEpochSummary
		ValidatorError       string
		Templates            []templateRegistryView
		TemplatesError       string
		StuckBurnClaims      []burnClaimView
		StuckBurnClaimsError string
	}{}

	checkpoints, err := s.Store.LatestEpochCheckpoints(r.Context())
	if err != nil {
		log.Printf("server: home: latest epoch checkpoints: %v", err)
		data.CheckpointsError = "unable to load the latest checkpoints"
	} else {
		data.Checkpoints = toLatestCheckpointViews(checkpoints)
	}

	summary, err := s.Store.GetLiveValidatorEpochSummary(r.Context())
	if err != nil {
		log.Printf("server: home: live validator epoch summary: %v", err)
		data.ValidatorError = "unable to load validator summary"
	} else {
		data.ValidatorSummary = summary
	}

	templates, err := s.Store.ListTemplateRegistry(r.Context(), time.Now(), HomePageSampleSize)
	if err != nil {
		log.Printf("server: home: list template registry: %v", err)
		data.TemplatesError = "unable to load recent templates"
	} else {
		data.Templates = toTemplateRegistryViews(templates)
	}

	stuck, err := s.Store.ListBurnClaims(r.Context(), "stuck")
	if err != nil {
		log.Printf("server: home: list stuck burn claims: %v", err)
		data.StuckBurnClaimsError = "unable to load stuck burn claims"
	} else {
		data.StuckBurnClaims = toBurnClaimViews(stuck)
	}

	if err := s.homeTmpl.Execute(w, data); err != nil {
		log.Printf("server: render home: %v", err)
	}
}

// handleCheckpointsList serves GET /checkpoints: every recorded epoch checkpoint,
// paginated (first page), newest epoch first and, within an epoch, in shard order.
func (s *Server) handleCheckpointsList(w http.ResponseWriter, r *http.Request) {
	checkpoints, err := s.Store.ListEpochCheckpoints(r.Context(), nil, PageSize)
	if err != nil {
		http.Error(w, "failed to load checkpoints", http.StatusInternalServerError)
		log.Printf("server: list epoch checkpoints: %v", err)
		return
	}
	data := struct{ Checkpoints []checkpointView }{Checkpoints: toCheckpointViews(checkpoints)}
	if err := s.checkpointsListTmpl.Execute(w, data); err != nil {
		log.Printf("server: render checkpoints list: %v", err)
	}
}

// handleCheckpointsPartial serves the HTMX "load more" request for /checkpoints: the
// next page of rows after ?after=<cursor> (see formatCheckpointCursor), rendered
// without the surrounding page layout.
func (s *Server) handleCheckpointsPartial(w http.ResponseWriter, r *http.Request) {
	after, err := parseCheckpointCursor(r.URL.Query().Get("after"))
	if err != nil {
		http.Error(w, "invalid after parameter", http.StatusBadRequest)
		return
	}
	checkpoints, err := s.Store.ListEpochCheckpoints(r.Context(), &after, PageSize)
	if err != nil {
		http.Error(w, "failed to load checkpoints", http.StatusInternalServerError)
		log.Printf("server: list epoch checkpoints partial: %v", err)
		return
	}
	if err := s.checkpointsRowsTmpl.ExecuteTemplate(w, "rows", toCheckpointViews(checkpoints)); err != nil {
		log.Printf("server: render checkpoints partial: %v", err)
	}
}

// handleBlocksMoved serves GET /blocks, the page that listed synthetic blocks: a
// permanent redirect to /checkpoints (see this package's doc comment).
func (s *Server) handleBlocksMoved(w http.ResponseWriter, r *http.Request) {
	http.Redirect(w, r, "/checkpoints", http.StatusMovedPermanently)
}

// handleBlocksPartialGone serves GET /blocks/partial, the "load more" request of a
// /blocks page loaded before the change: 410 Gone, since a redirect would put a whole
// page in the table.
func (s *Server) handleBlocksPartialGone(w http.ResponseWriter, r *http.Request) {
	http.Error(w, "gone: this explorer records epoch checkpoints instead of blocks; see /checkpoints", http.StatusGone)
}

// handleValidators serves GET /validators: the full validator roster, per
// DISPATCH_BRIEF.md's "full validator list/table (public_key, last_seen_epoch, shard
// range, consensus_status, last_checked_at)" requirement. Unpaginated - see
// db.ListValidators' own doc comment on why a real-world roster is small enough for
// v1's purposes.
func (s *Server) handleValidators(w http.ResponseWriter, r *http.Request) {
	validators, err := s.Store.ListValidators(r.Context())
	if err != nil {
		http.Error(w, "failed to load validators", http.StatusInternalServerError)
		log.Printf("server: list validators: %v", err)
		return
	}
	data := struct{ Validators []validatorView }{Validators: toValidatorViews(validators)}
	if err := s.validatorsTmpl.Execute(w, data); err != nil {
		log.Printf("server: render validators: %v", err)
	}
}

// handleBurnClaims serves GET /burn-claims: the full burn_claims list, filterable by
// ?status=pending|claimed|stuck, defaulting to showing all - per DISPATCH_BRIEF.md.
// An unrecognized status value is passed straight through to the DB query (which
// will simply match zero rows, given burn_claims' CHECK constraint already limits
// real rows to the three known values) rather than rejected with a 400 - a stray/
// misspelled query param degrading to an empty (but still 200) list is friendlier
// than a hard error for a read-only browsing view.
func (s *Server) handleBurnClaims(w http.ResponseWriter, r *http.Request) {
	status := strings.TrimSpace(r.URL.Query().Get("status"))
	claims, err := s.Store.ListBurnClaims(r.Context(), status)
	if err != nil {
		http.Error(w, "failed to load burn claims", http.StatusInternalServerError)
		log.Printf("server: list burn claims (status=%q): %v", status, err)
		return
	}
	data := struct {
		Claims       []burnClaimView
		StatusFilter string
	}{Claims: toBurnClaimViews(claims), StatusFilter: status}
	if err := s.burnClaimsTmpl.Execute(w, data); err != nil {
		log.Printf("server: render burn claims: %v", err)
	}
}

// handleTemplatesList serves GET /templates: the full, paginated template_registry
// catalogue (first page), per DISPATCH_BRIEF.md's "full template_registry list/table
// (template_address, template_name, author, at_epoch, is_featured, code_size)"
// requirement.
func (s *Server) handleTemplatesList(w http.ResponseWriter, r *http.Request) {
	entries, err := s.Store.ListTemplateRegistry(r.Context(), time.Now(), PageSize)
	if err != nil {
		http.Error(w, "failed to load templates", http.StatusInternalServerError)
		log.Printf("server: list template registry: %v", err)
		return
	}
	data := struct{ Templates []templateRegistryView }{Templates: toTemplateRegistryViews(entries)}
	if err := s.templatesListTmpl.Execute(w, data); err != nil {
		log.Printf("server: render templates list: %v", err)
	}
}

// handleTemplatesPartial serves the HTMX "load more" request for /templates: the
// next page of rows strictly before ?before=<RFC3339 first_seen_at>, rendered
// without the surrounding page layout.
func (s *Server) handleTemplatesPartial(w http.ResponseWriter, r *http.Request) {
	before, err := time.Parse(time.RFC3339Nano, r.URL.Query().Get("before"))
	if err != nil {
		http.Error(w, "invalid before parameter", http.StatusBadRequest)
		return
	}
	entries, err := s.Store.ListTemplateRegistry(r.Context(), before, PageSize)
	if err != nil {
		http.Error(w, "failed to load templates", http.StatusInternalServerError)
		log.Printf("server: list template registry partial: %v", err)
		return
	}
	if err := s.templatesRowsTmpl.ExecuteTemplate(w, "rows", toTemplateRegistryViews(entries)); err != nil {
		log.Printf("server: render templates partial: %v", err)
	}
}

// handleHealth serves GET /health: a plain liveness endpoint. Per DISPATCH_BRIEF.md
// this is deliberately NOT a poller-health check - cmd/server never runs any of the
// pollers itself (see this package's doc comment), so "healthy" here means only
// "this HTTP process is up and its Postgres connection is queryable", surfaced via a
// single cheap query (GetLiveValidatorEpochSummary) rather than a real per-subsystem
// last-poll timestamp (which would need each cmd/* poller to itself record a
// heartbeat row somewhere - out of scope for this dispatch, see the dispatch
// report). Always returns 200 - a degraded Postgres connection is reported in the
// body, not via a non-200 status, since this is a liveness probe for the HTTP
// process itself, not a readiness gate for the data behind it. The query's error goes
// to the log only: it can name the database's host, user and database.
func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(http.StatusOK)

	body := "ok (server process) - database: reachable\n"
	if _, err := s.Store.GetLiveValidatorEpochSummary(r.Context()); err != nil {
		log.Printf("server: health: database: %v", err)
		body = "ok (server process) - database: degraded\n"
	}
	_, _ = io.WriteString(w, body) // the client is gone if this fails
}
