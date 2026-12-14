package registry

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Jagtech-Services/go-tari-ootle-explorer/internal/db"
	"github.com/Jagtech-Services/go-tari-ootle-explorer/internal/registrymetaclient"
)

// fakeMetadataClient is an in-memory MetadataClient double - no real network
// involved, consistent with this package's CI-safe unit coverage requirement (the
// real live-fetch verification lives in registry_live_test.go instead).
type fakeMetadataClient struct {
	entries []registrymetaclient.FeaturedTemplate
	err     error

	listFeaturedCalls int
}

func (f *fakeMetadataClient) ListFeatured(ctx context.Context) ([]registrymetaclient.FeaturedTemplate, error) {
	f.listFeaturedCalls++
	if f.err != nil {
		return nil, f.err
	}
	return f.entries, nil
}

// fakeStore is an in-memory Store double, recording every upsert for assertions.
type fakeStore struct {
	upserts          []db.TemplateRegistryMetadataEntry
	upsertErrFor     map[string]error // template_address -> error to return for that upsert
	defaultUpsertErr error
}

func newFakeStore() *fakeStore {
	return &fakeStore{upsertErrFor: make(map[string]error)}
}

func (f *fakeStore) UpsertTemplateRegistryMetadata(ctx context.Context, t db.TemplateRegistryMetadataEntry) error {
	if err, ok := f.upsertErrFor[t.TemplateAddress]; ok {
		return err
	}
	if f.defaultUpsertErr != nil {
		return f.defaultUpsertErr
	}
	f.upserts = append(f.upserts, t)
	return nil
}

func (f *fakeStore) find(templateAddress string) (db.TemplateRegistryMetadataEntry, bool) {
	for _, u := range f.upserts {
		if u.TemplateAddress == templateAddress {
			return u, true
		}
	}
	return db.TemplateRegistryMetadataEntry{}, false
}

func ptr[T any](v T) *T { return &v }

// Two template addresses in the form ListFeatured gives: 64 lower-case hex digits.
const (
	accountAddr    = "0000000000000000000000000000000000000000000000000000000000000000"
	stableCoinAddr = "0bd8d5844741b0a76fa113f6bcd63121150961ae13c61bc4b18d92a63b98d303"
)

// TestSync_UpsertsEveryFeaturedEntry covers the "everything succeeds" path against a
// realistic, live-shaped fixture: three entries, one with a real non-null metadata
// blob and the others with every optional field null - confirms every entry is
// upserted and the toRow conversion (in particular the json.RawMessage
// null-normalization - see toRow's doc comment) behaves correctly end to end.
func TestSync_UpsertsEveryFeaturedEntry(t *testing.T) {
	client := &fakeMetadataClient{
		entries: []registrymetaclient.FeaturedTemplate{
			{
				TemplateAddress: accountAddr,
				TemplateName:    ptr("Account"),
				AuthorPublicKey: ptr("00"),
				BinaryHash:      ptr("bh-aa"),
				AtEpoch:         ptr(uint64(0)),
				CodeSize:        ptr(int64(510199)),
				IsFeatured:      ptr(true),
				Metadata:        []byte("null"),
				Definition:      []byte("null"),
			},
			{
				TemplateAddress:    stableCoinAddr,
				TemplateName:       ptr("TariStableCoin"),
				AuthorPublicKey:    ptr("3c"),
				AuthorFriendlyName: ptr("Some Author"),
				BinaryHash:         ptr("bh-bb"),
				AtEpoch:            ptr(uint64(9013)),
				CodeSize:           ptr(int64(157535)),
				IsFeatured:         ptr(true),
				Metadata:           []byte(`{"category":"token","tags":["token","fungible"]}`),
				Definition:         []byte("null"),
			},
		},
	}
	store := newFakeStore()
	r := New(client, store)

	n, err := r.Sync(context.Background())
	if err != nil {
		t.Fatalf("Sync() error = %v", err)
	}
	if n != 2 {
		t.Errorf("Sync() = %d, want 2", n)
	}
	if len(store.upserts) != 2 {
		t.Fatalf("len(upserts) = %d, want 2", len(store.upserts))
	}

	account, ok := store.find(accountAddr)
	if !ok {
		t.Fatalf("expected an upsert for template_address=%s", accountAddr)
	}
	if account.AtEpoch == nil || *account.AtEpoch != 0 {
		t.Errorf("account.AtEpoch = %v, want the 0 the answer gave", account.AtEpoch)
	}
	if account.TemplateName == nil || *account.TemplateName != "Account" {
		t.Errorf("account.TemplateName = %v, want Account", account.TemplateName)
	}
	if account.CodeSize == nil || *account.CodeSize != 510199 {
		t.Errorf("account.CodeSize = %v, want 510199", account.CodeSize)
	}
	if account.IsFeatured == nil || !*account.IsFeatured {
		t.Errorf("account.IsFeatured = %v, want true", account.IsFeatured)
	}
	// The literal JSON "null" must be normalized to a genuine nil []byte, not stored
	// as the 4-byte string "null" - see toRow's doc comment.
	if account.Metadata != nil {
		t.Errorf("account.Metadata = %q, want nil (JSON null normalized)", account.Metadata)
	}
	if account.Definition != nil {
		t.Errorf("account.Definition = %q, want nil (JSON null normalized)", account.Definition)
	}
	if account.AuthorFriendlyName != nil {
		t.Errorf("account.AuthorFriendlyName = %v, want nil", account.AuthorFriendlyName)
	}

	stableCoin, ok := store.find(stableCoinAddr)
	if !ok {
		t.Fatalf("expected an upsert for template_address=%s", stableCoinAddr)
	}
	if stableCoin.AuthorFriendlyName == nil || *stableCoin.AuthorFriendlyName != "Some Author" {
		t.Errorf("stableCoin.AuthorFriendlyName = %v, want \"Some Author\"", stableCoin.AuthorFriendlyName)
	}
	if stableCoin.AtEpoch == nil || *stableCoin.AtEpoch != 9013 {
		t.Errorf("stableCoin.AtEpoch = %v, want 9013", stableCoin.AtEpoch)
	}
	if string(stableCoin.Metadata) != `{"category":"token","tags":["token","fungible"]}` {
		t.Errorf("stableCoin.Metadata = %q, want the real non-null JSON blob", stableCoin.Metadata)
	}
	if stableCoin.Definition != nil {
		t.Errorf("stableCoin.Definition = %q, want nil (JSON null normalized)", stableCoin.Definition)
	}
}

// metadataServer serves answer at the metadata server's featured route, and returns
// a real client for it.
func metadataServer(t *testing.T, answer string) *registrymetaclient.Client {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/templates/featured" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(answer))
	}))
	t.Cleanup(srv.Close)
	return registrymetaclient.NewWithHTTPClient(srv.URL, srv.Client())
}

// TestSync_AbsentMembersAreNotWritten: through the real client, members an entry
// leaves out or gives as null reach the store as nil, so they overwrite nothing
// stored (db.UpsertTemplateRegistryMetadata keeps a stored value for nil), and are
// never written as "", 0 or false.
func TestSync_AbsentMembersAreNotWritten(t *testing.T) {
	client := metadataServer(t, `[{"template_address":"`+stableCoinAddr+`",`+
		`"author_public_key":null,"binary_hash":"2baac65d72f75cf7e0de433c7cab1d14d162f3c7249795c0d9add0dde59c9ce2","metadata":null}]`)
	store := newFakeStore()

	n, err := New(client, store).Sync(context.Background())
	if err != nil || n != 1 {
		t.Fatalf("Sync() = %d, %v; want 1, nil", n, err)
	}
	row, ok := store.find(stableCoinAddr)
	if !ok {
		t.Fatalf("no upsert for %s", stableCoinAddr)
	}
	if row.TemplateName != nil || row.AuthorPublicKey != nil || row.AtEpoch != nil || row.CodeSize != nil ||
		row.IsFeatured != nil || row.AuthorFriendlyName != nil || row.MetadataHash != nil || row.Metadata != nil || row.Definition != nil {
		t.Errorf("row = %+v, want every member the answer left out or gave as null nil", row)
	}
	if row.BinaryHash == nil || *row.BinaryHash != "2baac65d72f75cf7e0de433c7cab1d14d162f3c7249795c0d9add0dde59c9ce2" {
		t.Errorf("row.BinaryHash = %v, want the one given", row.BinaryHash)
	}
}

// TestSync_AnEntryWithoutAnAddressWritesNothing: through the real client, an answer
// holding an entry without a template_address is an error naming that entry, and
// nothing of it is written - in particular no row keyed "".
func TestSync_AnEntryWithoutAnAddressWritesNothing(t *testing.T) {
	client := metadataServer(t, `[{"template_address":"`+stableCoinAddr+`","template_name":"TariStableCoin","at_epoch":9013},`+
		`{"template_name":"Faucet","at_epoch":12,"code_size":1,"is_featured":true}]`)
	store := newFakeStore()

	n, err := New(client, store).Sync(context.Background())
	var decodeErr *registrymetaclient.DecodeError
	if !errors.As(err, &decodeErr) {
		t.Fatalf("Sync() error = %v, want a *registrymetaclient.DecodeError", err)
	}
	if !strings.Contains(err.Error(), "entry 1") {
		t.Errorf("Sync() error = %q, want it to name entry 1", err)
	}
	if n != 0 || len(store.upserts) != 0 {
		t.Errorf("Sync() = %d with upserts %+v, want 0 and none", n, store.upserts)
	}
}

// TestSync_RefusesAnAddressItCannotKey: whatever client answers, Sync writes nothing
// of a list with an entry whose address is not 64 lower-case hex digits.
func TestSync_RefusesAnAddressItCannotKey(t *testing.T) {
	for _, addr := range []string{"", "aa", strings.ToUpper(stableCoinAddr), stableCoinAddr + "00"} {
		client := &fakeMetadataClient{entries: []registrymetaclient.FeaturedTemplate{
			{TemplateAddress: accountAddr, TemplateName: ptr("Account")},
			{TemplateAddress: addr, TemplateName: ptr("Faucet")},
		}}
		store := newFakeStore()

		n, err := New(client, store).Sync(context.Background())
		if err == nil {
			t.Fatalf("address %q: Sync() error = nil, want a refusal", addr)
		}
		if addr != "" && strings.Contains(err.Error(), addr) {
			t.Errorf("address %q: Sync() error %q quotes it", addr, err)
		}
		if n != 0 || len(store.upserts) != 0 {
			t.Errorf("address %q: Sync() = %d with upserts %+v, want 0 and none", addr, n, store.upserts)
		}
	}
}

// TestSync_ClientErrorPropagates confirms a MetadataClient failure surfaces via
// Sync's returned error, without a partial/silent upsert.
func TestSync_ClientErrorPropagates(t *testing.T) {
	wantErr := errors.New("dial tcp: connection refused")
	client := &fakeMetadataClient{err: wantErr}
	store := newFakeStore()
	r := New(client, store)

	n, err := r.Sync(context.Background())
	if err == nil || !errors.Is(err, wantErr) {
		t.Fatalf("Sync() error = %v, want wrapping %v", err, wantErr)
	}
	if n != 0 {
		t.Errorf("Sync() = %d, want 0", n)
	}
	if len(store.upserts) != 0 {
		t.Errorf("len(upserts) = %d, want 0", len(store.upserts))
	}
}

// TestSync_StoreErrorPropagates confirms a Store failure (e.g. a real DB error)
// surfaces via Sync's returned error rather than being silently swallowed, and stops
// processing further entries (matching internal/explorer's own "fail loud on a
// write error" convention).
func TestSync_StoreErrorPropagates(t *testing.T) {
	wantErr := errors.New("db boom")
	client := &fakeMetadataClient{
		entries: []registrymetaclient.FeaturedTemplate{
			{TemplateAddress: accountAddr, TemplateName: ptr("Account"), AuthorPublicKey: ptr("00"), BinaryHash: ptr("bh")},
		},
	}
	store := newFakeStore()
	store.defaultUpsertErr = wantErr
	r := New(client, store)

	_, err := r.Sync(context.Background())
	if err == nil || !errors.Is(err, wantErr) {
		t.Fatalf("Sync() error = %v, want wrapping %v", err, wantErr)
	}
}

// TestSync_EmptyList_NoOpNoError confirms an empty featured list (a valid response -
// no templates currently featured) is a clean no-op, not an error.
func TestSync_EmptyList_NoOpNoError(t *testing.T) {
	client := &fakeMetadataClient{entries: nil}
	store := newFakeStore()
	r := New(client, store)

	n, err := r.Sync(context.Background())
	if err != nil {
		t.Fatalf("Sync() error = %v, want nil", err)
	}
	if n != 0 {
		t.Errorf("Sync() = %d, want 0", n)
	}
	if len(store.upserts) != 0 {
		t.Errorf("len(upserts) = %d, want 0", len(store.upserts))
	}
}

// TestFollow_PollsUntilContextCancelled confirms Follow ticks at least twice within a
// bounded window and then returns cleanly once ctx is cancelled - same shape as
// internal/explorer/internal/vnhealth's own TestFollow_PollsUntilContextCancelled.
func TestFollow_PollsUntilContextCancelled(t *testing.T) {
	client := &fakeMetadataClient{entries: []registrymetaclient.FeaturedTemplate{
		{TemplateAddress: accountAddr, TemplateName: ptr("Account"), AuthorPublicKey: ptr("00"), BinaryHash: ptr("bh")},
	}}
	store := newFakeStore()
	r := New(client, store)

	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
	defer cancel()

	err := r.Follow(ctx, 5*time.Millisecond)
	if err == nil || ctx.Err() == nil {
		t.Fatalf("Follow() error = %v, ctx.Err() = %v, want a context-cancellation error", err, ctx.Err())
	}
	if client.listFeaturedCalls < 2 {
		t.Errorf("listFeaturedCalls = %d, want >= 2", client.listFeaturedCalls)
	}
}

// TestFollow_SyncErrorDoesNotAbortLoop confirms a single failed Sync (e.g. a
// transient metadata-server outage) is logged and retried on the next tick, rather
// than aborting Follow entirely - matching internal/explorer/internal/vnhealth's own
// Follow convention.
func TestFollow_SyncErrorDoesNotAbortLoop(t *testing.T) {
	client := &fakeMetadataClient{err: errors.New("boom")}
	store := newFakeStore()
	r := New(client, store)

	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
	defer cancel()

	err := r.Follow(ctx, 5*time.Millisecond)
	if err == nil || ctx.Err() == nil {
		t.Fatalf("Follow() error = %v, ctx.Err() = %v, want a context-cancellation error", err, ctx.Err())
	}
	if client.listFeaturedCalls < 2 {
		t.Errorf("listFeaturedCalls = %d, want >= 2 (a failed poll must not stop Follow from retrying)", client.listFeaturedCalls)
	}
}
