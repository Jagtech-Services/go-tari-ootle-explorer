package registrymetaclient

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"unicode/utf8"
)

// readFixture returns the raw bytes of a real, live-captured response saved under
// testdata/ - see each test's originating curl command in its own comment. Fixtures
// are pasted, not invented, per DISPATCH_BRIEF.md's requirement.
func readFixture(t *testing.T, name string) []byte {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatalf("read fixture %s: %v", name, err)
	}
	return raw
}

// newFixtureServer returns an httptest.Server that serves fixture (a real captured
// response body) with the given status code for every request, plus a Client pointed
// at it.
func newFixtureServer(t *testing.T, status int, fixture []byte) (*Client, *httptest.Server) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write(fixture)
	}))
	t.Cleanup(srv.Close)
	return NewWithHTTPClient(srv.URL, srv.Client()), srv
}

// TestListFeatured_RealFixture was captured with:
//
//	curl -sS https://ootle-templates-esme.tari.com/community-templates/api/templates/featured
//
// against esmeralda on 2026-09-13. See testdata/featured.json for the raw body.
func TestListFeatured_RealFixture(t *testing.T) {
	client, _ := newFixtureServer(t, http.StatusOK, readFixture(t, "featured.json"))

	entries, err := client.ListFeatured(context.Background())
	if err != nil {
		t.Fatalf("ListFeatured() error = %v", err)
	}
	if len(entries) != 3 {
		t.Fatalf("len(entries) = %d, want 3", len(entries))
	}

	account := entries[0]
	if account.TemplateAddress != "0000000000000000000000000000000000000000000000000000000000000000" {
		t.Errorf("TemplateAddress = %q", account.TemplateAddress)
	}
	if account.TemplateName == nil || *account.TemplateName != "Account" {
		t.Errorf("TemplateName = %v, want Account", account.TemplateName)
	}
	if account.AuthorFriendlyName != nil {
		t.Errorf("AuthorFriendlyName = %v, want nil", account.AuthorFriendlyName)
	}
	if account.CodeSize == nil || *account.CodeSize != 510199 {
		t.Errorf("CodeSize = %v, want 510199", account.CodeSize)
	}
	if account.IsFeatured == nil || !*account.IsFeatured {
		t.Errorf("IsFeatured = %v, want true", account.IsFeatured)
	}
	if account.MetadataHash != nil {
		t.Errorf("MetadataHash = %v, want nil", account.MetadataHash)
	}
	if string(account.Metadata) != "null" {
		t.Errorf("Metadata = %q, want the literal JSON null", string(account.Metadata))
	}
	if string(account.Definition) != "null" {
		t.Errorf("Definition = %q, want the literal JSON null", string(account.Definition))
	}

	// The second entry (TariStableCoin) is the one live example with a non-null
	// metadata blob - confirms this genuinely decodes as opaque JSON rather than
	// erroring or losing data, per this package's doc comment on why Metadata is
	// json.RawMessage rather than a guessed Go struct.
	stableCoin := entries[1]
	if stableCoin.TemplateName == nil || *stableCoin.TemplateName != "TariStableCoin" {
		t.Errorf("TemplateName = %v, want TariStableCoin", stableCoin.TemplateName)
	}
	if stableCoin.AtEpoch == nil || *stableCoin.AtEpoch != 9013 {
		t.Errorf("AtEpoch = %v, want 9013", stableCoin.AtEpoch)
	}
	if len(stableCoin.Metadata) == 0 || string(stableCoin.Metadata) == "null" {
		t.Fatalf("Metadata = %q, want a real non-null JSON object", string(stableCoin.Metadata))
	}
	if !strings.Contains(string(stableCoin.Metadata), `"category":"token"`) {
		t.Errorf("Metadata = %q, want it to contain the real category field", string(stableCoin.Metadata))
	}
	if !strings.Contains(string(stableCoin.Metadata), `"tags":["token","fungible","defi","stablecoin"]`) {
		t.Errorf("Metadata = %q, want it to contain the real tags field", string(stableCoin.Metadata))
	}
}

// TestListFeatured_RequestsExactPath confirms the exact path requested (relative to
// the configured base URL, which already includes the "/community-templates"
// prefix per this package's doc comment) is "/api/templates/featured" - not, e.g., a
// duplicated or missing prefix.
func TestListFeatured_RequestsExactPath(t *testing.T) {
	var gotPath string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(readFixture(t, "featured.json"))
	}))
	defer srv.Close()
	// Simulate the real base URL shape: a "/community-templates" suffix already
	// baked into the configured base URL, exactly as tari-cli's own
	// DEFAULT_METADATA_SERVER_URL_ESMERALDA does.
	client := NewWithHTTPClient(srv.URL+"/community-templates", srv.Client())

	if _, err := client.ListFeatured(context.Background()); err != nil {
		t.Fatalf("ListFeatured() error = %v", err)
	}
	if gotPath != "/community-templates/api/templates/featured" {
		t.Errorf("Path = %q, want /community-templates/api/templates/featured", gotPath)
	}
}

// TestListFeatured_SPACatchAllShellSurfacesAsDecodeError confirms the real, live
// confirmed "wrong path returns the SPA's HTML shell with a 200 status" behavior
// (see this package's doc comment) surfaces as a *DecodeError, not a silently empty
// result or a panic - this is a genuine live-observed failure mode for this specific
// server, not a hypothetical one.
func TestListFeatured_SPACatchAllShellSurfacesAsDecodeError(t *testing.T) {
	const spaShell = `<!doctype html><html><head><title>Ootle Community Templates</title></head><body><div id="root"></div></body></html>`
	client, _ := newFixtureServer(t, http.StatusOK, []byte(spaShell))

	_, err := client.ListFeatured(context.Background())
	if err == nil {
		t.Fatal("expected an error, got nil")
	}
	var decodeErr *DecodeError
	if !errors.As(err, &decodeErr) {
		t.Fatalf("errors.As(%v, &DecodeError{}) = false, want true", err)
	}
}

// TestListFeatured_StatusError confirms a genuine non-2xx response (e.g. the real
// per-address route's confirmed 404 shape, {"error":"Template not found"}) surfaces
// as a *StatusError.
func TestListFeatured_StatusError(t *testing.T) {
	client, _ := newFixtureServer(t, http.StatusNotFound, []byte(`{"error":"Template not found"}`))

	_, err := client.ListFeatured(context.Background())
	if err == nil {
		t.Fatal("expected an error, got nil")
	}
	var statusErr *StatusError
	if !errors.As(err, &statusErr) {
		t.Fatalf("errors.As(%v, &StatusError{}) = false, want true", err)
	}
	if statusErr.StatusCode != http.StatusNotFound {
		t.Errorf("StatusCode = %d, want 404", statusErr.StatusCode)
	}
	if !strings.Contains(statusErr.Body, "Template not found") {
		t.Errorf("Body = %q, want it to contain the real error message", statusErr.Body)
	}
}

// TestListFeatured_NetworkError confirms an unreachable host surfaces as a
// *NetworkError.
func TestListFeatured_NetworkError(t *testing.T) {
	// Port 1 is a real-but-almost-always-unbound low port, so this connects to
	// nothing rather than a stale but real listener - no live network dependency
	// for this specific assertion.
	client := New("http://127.0.0.1:1")

	_, err := client.ListFeatured(context.Background())
	if err == nil {
		t.Fatal("expected an error, got nil")
	}
	var netErr *NetworkError
	if !errors.As(err, &netErr) {
		t.Fatalf("errors.As(%v, &NetworkError{}) = false, want true", err)
	}
}

// TestListFeatured_NetworkErrorHasNoURL confirms a failed request's error names no
// part of the base URL's credentials: net/http's errors start with the URL.
func TestListFeatured_NetworkErrorHasNoURL(t *testing.T) {
	client := New("http://alice:s3cret@127.0.0.1:1/community-templates")

	_, err := client.ListFeatured(context.Background())
	var netErr *NetworkError
	if !errors.As(err, &netErr) {
		t.Fatalf("ListFeatured() error = %v, want a *NetworkError", err)
	}
	for _, leak := range []string{"s3cret", "alice", "community-templates", "http://"} {
		if strings.Contains(err.Error(), leak) {
			t.Errorf("error %q contains %q", err, leak)
		}
	}

	// A base URL that does not parse: its error is the parse error alone.
	_, err = New("http://alice:s3cret@127.0.0.1:port/x").ListFeatured(context.Background())
	if !errors.As(err, &netErr) || strings.Contains(err.Error(), "s3cret") || strings.Contains(err.Error(), "alice") {
		t.Errorf("ListFeatured() with a bad base URL: error = %v, want a *NetworkError without its credentials", err)
	}
}

// TestListFeatured_StatusErrorRedactsAnEchoedRequest confirms a non-2xx answer that
// echoes the request (a proxy's error page) loses the base URL's credentials, and is
// cut short.
func TestListFeatured_StatusErrorRedactsAnEchoedRequest(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
		_, _ = w.Write([]byte("bad gateway for " + r.Header.Get("Authorization") + "\nfake log line " + r.URL.String() + " " + strings.Repeat("x", 2000)))
	}))
	t.Cleanup(srv.Close)
	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	u.User = url.UserPassword("alice", "s3cret")
	client := NewWithHTTPClient(u.String()+"/community-templates", srv.Client())

	_, err = client.ListFeatured(context.Background())
	var statusErr *StatusError
	if !errors.As(err, &statusErr) || statusErr.StatusCode != http.StatusBadGateway {
		t.Fatalf("ListFeatured() error = %v, want a 502 *StatusError", err)
	}
	for _, leak := range []string{"s3cret", "alice", "YWxpY2U6czNjcmV0"} {
		if strings.Contains(err.Error(), leak) {
			t.Errorf("error contains %q: %s", leak, err)
		}
	}
	if !strings.Contains(statusErr.Body, "bad gateway for Basic [redacted]") {
		t.Errorf("Body = %q, want the answer with the credentials replaced", statusErr.Body)
	}
	if strings.ContainsAny(statusErr.Body, "\r\n") || !strings.Contains(statusErr.Body, "[redacted] fake log line") {
		t.Errorf("Body = %q, want its line break made a space", statusErr.Body)
	}
	if len(statusErr.Body) > maxErrorBodyBytes+len(" ... (truncated)") || !strings.HasSuffix(statusErr.Body, "(truncated)") {
		t.Errorf("Body is %d bytes, want it cut to %d", len(statusErr.Body), maxErrorBodyBytes)
	}
}

// TestListFeatured_OversizeAnswerIsAnError confirms a 2xx answer larger than
// MaxResponseBytes is a DecodeError, not decoded from a truncated read.
func TestListFeatured_OversizeAnswerIsAnError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte("[" + strings.Repeat(" ", MaxResponseBytes) + "]"))
	}))
	t.Cleanup(srv.Close)

	_, err := NewWithHTTPClient(srv.URL, srv.Client()).ListFeatured(context.Background())
	var decodeErr *DecodeError
	if !errors.As(err, &decodeErr) || !strings.Contains(err.Error(), "larger than") {
		t.Fatalf("ListFeatured() error = %v, want a *DecodeError for the size", err)
	}
}

// TestURLSecrets confirms which parts of a base URL a StatusError's Body loses: the
// credentials wherever net/http or the configuration put them, and nothing shorter
// than the minimums.
func TestURLSecrets(t *testing.T) {
	got := map[string]bool{}
	for _, s := range urlSecrets("https://alice:s3cret@meta.example:8443/tok3n%20in%20the%20path/eightchr/sevench/api?key=k3y-value&x=ab&y=abc&z=sp%20ace") {
		got[s] = true
	}
	for _, want := range []string{
		"s3cret", "alice", "YWxpY2U6czNjcmV0", // userinfo and its Basic value
		"tok3n in the path", "tok3n%20in%20the%20path", "eightchr", // long path segments, as given and escaped
		"/tok3n%20in%20the%20path/eightchr/sevench/api", "/tok3n in the path/eightchr/sevench/api", // the path, escaped and not
		"k3y-value", "abc", "key%3Dk3y-value%26x%3Dab%26y%3Dabc%26z%3Dsp%2520ace", // query values, the query escaped
		"sp+ace", "sp%20ace", // a value query- and path-escaped
	} {
		if !got[want] {
			t.Errorf("urlSecrets() lacks %q", want)
		}
	}
	for _, short := range []string{"api", "ab", "x", "sevench"} {
		if got[short] {
			t.Errorf("urlSecrets() has %q, shorter than the minimum for its kind", short)
		}
	}
	list := urlSecrets("https://alice:s3cret@meta.example/tok3n-in-the-path")
	if len(list) == 0 {
		t.Fatal("urlSecrets() is empty")
	}
	for i := 1; i < len(list); i++ {
		if len(list[i]) > len(list[i-1]) {
			t.Fatalf("urlSecrets() is not longest first: %q before %q", list[i-1], list[i])
		}
	}
}

// TestErrorBody confirms where a StatusError's Body is cut: after maxErrorBodyBytes
// bytes, and never inside a UTF-8 character.
func TestErrorBody(t *testing.T) {
	c := New("http://127.0.0.1:1")
	if got := c.errorBody([]byte(" \n not found\n")); got != "not found" {
		t.Errorf("Body = %q, want the answer without the space around it", got)
	}
	if got := c.errorBody([]byte(strings.Repeat("x", maxErrorBodyBytes))); got != strings.Repeat("x", maxErrorBodyBytes) {
		t.Errorf("a %d-byte body: Body = %q, want it whole", maxErrorBodyBytes, got)
	}
	if got := c.errorBody([]byte(strings.Repeat("x", maxErrorBodyBytes+1))); got != strings.Repeat("x", maxErrorBodyBytes)+" ... (truncated)" {
		t.Errorf("a %d-byte body: Body = %q, want it cut", maxErrorBodyBytes+1, got)
	}
	// The cut falls inside "é": the half character is dropped.
	got := c.errorBody([]byte(strings.Repeat("x", maxErrorBodyBytes-1) + "éyyy"))
	if got != strings.Repeat("x", maxErrorBodyBytes-1)+" ... (truncated)" || !utf8.ValidString(got) {
		t.Errorf("Body = %q, want the cut before the split character", got)
	}
}

// TestListFeatured_AnswerOfExactlyTheCapDecodes confirms the size cap is not one byte
// short: an answer of exactly MaxResponseBytes is read and decoded.
func TestListFeatured_AnswerOfExactlyTheCapDecodes(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("[" + strings.Repeat(" ", MaxResponseBytes-2) + "]"))
	}))
	t.Cleanup(srv.Close)

	got, err := NewWithHTTPClient(srv.URL, srv.Client()).ListFeatured(context.Background())
	if err != nil || got == nil || len(got) != 0 {
		t.Fatalf("ListFeatured() = %v, %v, want an empty list", got, err)
	}
}

// TestListFeatured_NullIsAnError confirms a "null" answer, which decodes without
// error, is a DecodeError and not an empty list.
func TestListFeatured_NullIsAnError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("null"))
	}))
	t.Cleanup(srv.Close)

	got, err := NewWithHTTPClient(srv.URL, srv.Client()).ListFeatured(context.Background())
	var decodeErr *DecodeError
	if !errors.As(err, &decodeErr) || got != nil {
		t.Fatalf("ListFeatured() = %v, %v, want a *DecodeError", got, err)
	}
}

// countingBody is an answer body of n spaces that counts the bytes read from it.
type countingBody struct {
	n, read int
}

func (b *countingBody) Read(p []byte) (int, error) {
	if b.read >= b.n {
		return 0, io.EOF
	}
	k := min(len(p), b.n-b.read)
	for i := range p[:k] {
		p[i] = ' '
	}
	b.read += k
	return k, nil
}

func (b *countingBody) Close() error { return nil }

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// TestListFeatured_ReadsNoMoreThanTheCap confirms an oversize answer is not read
// whole: the client stops one byte past MaxResponseBytes, for a 2xx answer and for
// an error status.
func TestListFeatured_ReadsNoMoreThanTheCap(t *testing.T) {
	for _, status := range []int{http.StatusOK, http.StatusBadGateway} {
		body := &countingBody{n: 3 * MaxResponseBytes}
		client := NewWithHTTPClient("http://meta.invalid", &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: status, Body: body, Header: http.Header{}, Request: r}, nil
		})})
		if _, err := client.ListFeatured(context.Background()); err == nil {
			t.Fatalf("status %d: ListFeatured() error = nil, want an error", status)
		}
		if body.read > MaxResponseBytes+1 {
			t.Errorf("status %d: read %d bytes of the answer, want at most %d", status, body.read, MaxResponseBytes+1)
		}
	}
}

// TestListFeatured_AbsentOrNullMembersAreNil: a member the answer leaves out, or gives
// as null, decodes as nil, never as "", 0 or false; a member given as a zero value is
// that value.
func TestListFeatured_AbsentOrNullMembersAreNil(t *testing.T) {
	const answer = `[{"template_address":"0bd8d5844741b0a76fa113f6bcd63121150961ae13c61bc4b18d92a63b98d303",` +
		`"template_name":null,"author_public_key":null,"binary_hash":null,"at_epoch":null,"code_size":null,"is_featured":null}]`
	client, _ := newFixtureServer(t, http.StatusOK, []byte(answer))
	entries, err := client.ListFeatured(context.Background())
	if err != nil || len(entries) != 1 {
		t.Fatalf("ListFeatured() = %v, %v; want one entry", entries, err)
	}
	e := entries[0]
	if e.TemplateName != nil || e.AuthorPublicKey != nil || e.BinaryHash != nil || e.AtEpoch != nil ||
		e.CodeSize != nil || e.IsFeatured != nil || e.AuthorFriendlyName != nil || e.MetadataHash != nil {
		t.Errorf("entry = %+v, want every member but template_address nil", e)
	}

	client, _ = newFixtureServer(t, http.StatusOK, []byte(`[{"template_address":"0bd8d5844741b0a76fa113f6bcd63121150961ae13c61bc4b18d92a63b98d303"}]`))
	entries, err = client.ListFeatured(context.Background())
	if err != nil || len(entries) != 1 {
		t.Fatalf("ListFeatured() = %v, %v; want one entry", entries, err)
	}
	e = entries[0]
	if e.TemplateName != nil || e.AuthorPublicKey != nil || e.BinaryHash != nil || e.AtEpoch != nil ||
		e.CodeSize != nil || e.IsFeatured != nil {
		t.Errorf("entry = %+v, want every absent member nil", e)
	}

	client, _ = newFixtureServer(t, http.StatusOK, []byte(`[{"template_address":"0bd8d5844741b0a76fa113f6bcd63121150961ae13c61bc4b18d92a63b98d303",`+
		`"template_name":"","at_epoch":0,"code_size":0,"is_featured":false}]`))
	entries, err = client.ListFeatured(context.Background())
	if err != nil || len(entries) != 1 {
		t.Fatalf("ListFeatured() = %v, %v; want one entry", entries, err)
	}
	e = entries[0]
	if e.TemplateName == nil || *e.TemplateName != "" || e.AtEpoch == nil || *e.AtEpoch != 0 ||
		e.CodeSize == nil || *e.CodeSize != 0 || e.IsFeatured == nil || *e.IsFeatured {
		t.Errorf("entry = %+v, want the zero values as given", e)
	}
}

// TestListFeatured_AnEntryWithoutAValidAddressIsADecodeError: an entry whose
// template_address is missing, null or not 64 hex digits has no key to be recorded
// under, so the whole answer is a DecodeError, which names the entry but not the
// value the server sent.
func TestListFeatured_AnEntryWithoutAValidAddressIsADecodeError(t *testing.T) {
	const good = `{"template_address":"0bd8d5844741b0a76fa113f6bcd63121150961ae13c61bc4b18d92a63b98d303","template_name":"TariStableCoin"}`
	for name, bad := range map[string]string{
		"missing":   `{"template_name":"Faucet"}`,
		"null":      `{"template_address":null,"template_name":"Faucet"}`,
		"empty":     `{"template_address":"","template_name":"Faucet"}`,
		"short":     `{"template_address":"0bd8d5844741b0a76fa113f6","template_name":"Faucet"}`,
		"long":      `{"template_address":"0bd8d5844741b0a76fa113f6bcd63121150961ae13c61bc4b18d92a63b98d30300","template_name":"Faucet"}`,
		"not hex":   `{"template_address":"zzd8d5844741b0a76fa113f6bcd63121150961ae13c61bc4b18d92a63b98d303","template_name":"Faucet"}`,
		"0x prefix": `{"template_address":"0x0bd8d5844741b0a76fa113f6bcd63121150961ae13c61bc4b18d92a63b98d3","template_name":"Faucet"}`,
	} {
		t.Run(name, func(t *testing.T) {
			client, _ := newFixtureServer(t, http.StatusOK, []byte("["+good+","+bad+"]"))
			entries, err := client.ListFeatured(context.Background())
			var decodeErr *DecodeError
			if !errors.As(err, &decodeErr) || entries != nil {
				t.Fatalf("ListFeatured() = %v, %v; want a *DecodeError and no entries", entries, err)
			}
			if !strings.Contains(err.Error(), "entry 1") {
				t.Errorf("error %q does not name entry 1", err)
			}
			for _, leak := range []string{"zzd8", "0bd8d5844741b0a76fa113f6", "0x0b"} {
				if strings.Contains(err.Error(), leak) {
					t.Errorf("error %q quotes the address the server sent", err)
				}
			}
		})
	}
}

// TestListFeatured_AddressInLowerCase: an address in upper case is given in lower
// case, the form internal/explorer records the indexer catalogue's under.
func TestListFeatured_AddressInLowerCase(t *testing.T) {
	client, _ := newFixtureServer(t, http.StatusOK, []byte(`[{"template_address":"0BD8D5844741B0A76FA113F6BCD63121150961AE13C61BC4B18D92A63B98D303"}]`))
	entries, err := client.ListFeatured(context.Background())
	if err != nil || len(entries) != 1 {
		t.Fatalf("ListFeatured() = %v, %v; want one entry", entries, err)
	}
	if got := entries[0].TemplateAddress; got != "0bd8d5844741b0a76fa113f6bcd63121150961ae13c61bc4b18d92a63b98d303" {
		t.Errorf("TemplateAddress = %q, want it in lower case", got)
	}
}
