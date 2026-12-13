package netcheck

import (
	"context"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle"
	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle/indexer"

	"github.com/Jagtech-Services/go-tari-ootle-explorer/internal/libfixture"
)

// The tests in this file run Check against go-tari-grpc-lib's real indexer client and
// an httptest server that answers as a v0.57 tari_indexer does: GET /info with
// go-tari-grpc-lib's own fixtures (testdata/v057), and its error bodies
// ({"error": "..."}: applications/tari_indexer/src/rest_api/error.rs:121-125).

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

// newIndexer starts handler and returns a library client for it. The server's own
// log is discarded: a client that gives up mid-request makes it log.
func newIndexer(t *testing.T, handler http.HandlerFunc, opts ...indexer.Option) *indexer.Client {
	t.Helper()
	srv := httptest.NewUnstartedServer(handler)
	srv.Config.ErrorLog = log.New(io.Discard, "", 0)
	srv.Start()
	t.Cleanup(srv.Close)
	client, err := indexer.New(srv.URL, opts...)
	if err != nil {
		t.Fatal(err)
	}
	return client
}

// serveInfo answers GET /info with body, as the v0.57 indexer's get_info does
// (applications/tari_indexer/src/rest_api/handlers/misc.rs:55-79).
func serveInfo(t *testing.T, body []byte) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/info" {
			t.Errorf("request %s %s, want GET /info", r.Method, r.URL.Path)
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(body)
	}
}

// serveStatus answers every request with code and body; header holds extra headers.
func serveStatus(code int, contentType, body string, header ...string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		for i := 0; i+1 < len(header); i += 2 {
			w.Header().Set(header[i], header[i+1])
		}
		if contentType != "" {
			w.Header().Set("Content-Type", contentType)
		}
		w.WriteHeader(code)
		_, _ = io.WriteString(w, body)
	}
}

// closedAddr returns a loopback address nothing listens on.
func closedAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	if err := ln.Close(); err != nil {
		t.Fatal(err)
	}
	return addr
}

func TestOnceWire_V057IndexerPasses(t *testing.T) {
	logs := captureLog(t)
	c := &Check{Indexer: newIndexer(t, serveInfo(t, readFixture(t, "info.json"))), Network: ootle.Esmeralda, Name: "explorer"}
	info, err := c.Once(context.Background())
	if err != nil {
		t.Fatalf("Once() error = %v", err)
	}
	if info.Network != ootle.Esmeralda || info.NetworkByte != ootle.Esmeralda.Byte() || info.Version != "0.57.0" {
		t.Errorf("Once() = network %s, byte %d, version %q; want the fixture's", info.Network, info.NetworkByte, info.Version)
	}
	if !info.VerifySubstateProofs {
		t.Errorf("VerifySubstateProofs = false, want the fixture's true")
	}
	if got, want := logs.String(), "explorer: indexer serves esmeralda and reports version \"0.57.0\"\n"; got != want {
		t.Errorf("log = %q, want %q (and no version warning)", got, want)
	}
}

// TestOnceWire_OtherNetworkIsAMismatch: an indexer serving another network fails the
// check for good, whatever version it runs, because the library reads the network
// before anything else.
func TestOnceWire_OtherNetworkIsAMismatch(t *testing.T) {
	for _, fixture := range []string{"info.json", "old_info.json"} {
		logs := captureLog(t)
		c := &Check{Indexer: newIndexer(t, serveInfo(t, readFixture(t, fixture))), Network: ootle.Igor, Name: "explorer"}
		info, err := c.Once(context.Background())
		if !errors.Is(err, indexer.ErrNetworkMismatch) || info != nil {
			t.Fatalf("%s: Once() = %+v, %v; want ErrNetworkMismatch", fixture, info, err)
		}
		if !strings.Contains(err.Error(), "indexer serves esmeralda, want igor") {
			t.Errorf("%s: error %q does not name both networks", fixture, err)
		}
		if Retryable(err) {
			t.Errorf("%s: Retryable(%v) = true, want false", fixture, err)
		}
		if logs.Len() != 0 {
			t.Errorf("%s: a failed check logged %q", fixture, logs)
		}
	}
}

// TestOnceWire_OldIndexerIsIncompatible: an indexer on the right network whose /info
// lacks v0.57.0's members is refused, naming the version it reports.
func TestOnceWire_OldIndexerIsIncompatible(t *testing.T) {
	captureLog(t)
	c := &Check{Indexer: newIndexer(t, serveInfo(t, readFixture(t, "old_info.json"))), Network: ootle.Esmeralda, Name: "explorer"}
	_, err := c.Once(context.Background())
	if !errors.Is(err, indexer.ErrIncompatibleVersion) || !errors.Is(err, indexer.ErrInvalidResponse) {
		t.Fatalf("Once() error = %v, want ErrIncompatibleVersion and ErrInvalidResponse", err)
	}
	if !strings.Contains(err.Error(), `version "0.40.2"`) {
		t.Errorf("error %q does not name the version the indexer reports", err)
	}
	if Retryable(err) {
		t.Errorf("Retryable(%v) = true, want false", err)
	}
}

// TestRetryableWire classifies what the real client returns for each way a check can
// fail, which is what the startup retry loop (Wait) and the follow-mode re-check act
// on: a request that was never sent, the call's own timeout after it connected, 500,
// 502, 503 and 429 are retried; an answer that is not the indexer's /info, a 404, other
// 4xx, a redirect and an oversize answer are not.
func TestRetryableWire(t *testing.T) {
	info := readFixture(t, "info.json")
	for _, tc := range []struct {
		name    string
		client  func(t *testing.T) *indexer.Client
		want    bool
		check   func(error) bool
		checkIs string
	}{
		{
			name: "not sent: nothing listens",
			client: func(t *testing.T) *indexer.Client {
				client, err := indexer.New("http://" + closedAddr(t))
				if err != nil {
					t.Fatal(err)
				}
				return client
			},
			want:    true,
			check:   func(err error) bool { return errors.Is(err, indexer.ErrNotSent) },
			checkIs: "ErrNotSent",
		},
		{
			name: "the call's own timeout after connecting",
			client: func(t *testing.T) *indexer.Client {
				release := make(chan struct{})
				client := newIndexer(t, func(w http.ResponseWriter, r *http.Request) {
					select {
					case <-r.Context().Done():
					case <-release:
					}
				}, indexer.WithDefaultTimeout(200*time.Millisecond))
				t.Cleanup(func() { close(release) }) // runs before the server closes
				return client
			},
			want: true,
			check: func(err error) bool {
				return errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, indexer.ErrNotSent)
			},
			checkIs: "context.DeadlineExceeded and not ErrNotSent",
		},
		{
			name: "500: the indexer cannot read its store",
			client: func(t *testing.T) *indexer.Client {
				return newIndexer(t, serveStatus(500, "application/json", `{"error":"Internal server error"}`))
			},
			want:    true,
			check:   func(err error) bool { return statusOf(err) == 500 },
			checkIs: "a 500 StatusError",
		},
		{
			name: "502 from a proxy",
			client: func(t *testing.T) *indexer.Client {
				return newIndexer(t, serveStatus(502, "text/html", "<html><body>Bad Gateway</body></html>"))
			},
			want:    true,
			check:   func(err error) bool { return statusOf(err) == 502 },
			checkIs: "a 502 StatusError",
		},
		{
			name: "503 from a proxy",
			client: func(t *testing.T) *indexer.Client {
				return newIndexer(t, serveStatus(503, "text/plain", "indexer restarting"))
			},
			want:    true,
			check:   func(err error) bool { return statusOf(err) == 503 },
			checkIs: "a 503 StatusError",
		},
		{
			name: "429 with Retry-After",
			client: func(t *testing.T) *indexer.Client {
				return newIndexer(t, serveStatus(429, "text/plain", "slow down", "Retry-After", "7"))
			},
			want: true,
			check: func(err error) bool {
				after, ok := indexer.IsRateLimited(err)
				return ok && after == 7*time.Second
			},
			checkIs: "rate limited for 7s",
		},
		{
			name: "200 with a web page",
			client: func(t *testing.T) *indexer.Client {
				return newIndexer(t, serveStatus(200, "text/html", "<!doctype html><title>It works</title>"))
			},
			check:   func(err error) bool { return errors.Is(err, indexer.ErrInvalidResponse) },
			checkIs: "ErrInvalidResponse",
		},
		{
			name: "200 with an empty object",
			client: func(t *testing.T) *indexer.Client {
				return newIndexer(t, serveStatus(200, "application/json", "{}"))
			},
			check:   func(err error) bool { return errors.Is(err, indexer.ErrInvalidResponse) },
			checkIs: "ErrInvalidResponse",
		},
		{
			name: "404 without the indexer's body: no such route",
			client: func(t *testing.T) *indexer.Client {
				return newIndexer(t, serveStatus(404, "", ""))
			},
			check:   indexer.IsRouteNotFound,
			checkIs: "IsRouteNotFound",
		},
		{
			name: "404 with the indexer's body",
			client: func(t *testing.T) *indexer.Client {
				return newIndexer(t, serveStatus(404, "application/json", `{"error":"Not found"}`))
			},
			check:   indexer.IsNotFound,
			checkIs: "IsNotFound",
		},
		{
			name: "401 from a proxy",
			client: func(t *testing.T) *indexer.Client {
				return newIndexer(t, serveStatus(401, "text/plain", "unauthorized", "WWW-Authenticate", `Basic realm="indexer"`))
			},
			check:   func(err error) bool { return statusOf(err) == 401 },
			checkIs: "a 401 StatusError",
		},
		{
			name: "302 redirect, not followed",
			client: func(t *testing.T) *indexer.Client {
				return newIndexer(t, serveStatus(302, "", "", "Location", "http://127.0.0.1:1/info"))
			},
			check:   func(err error) bool { return statusOf(err) == 302 },
			checkIs: "a 302 StatusError",
		},
		{
			name: "an answer over the client's limit",
			client: func(t *testing.T) *indexer.Client {
				return newIndexer(t, serveInfo(t, info), indexer.WithMaxResponseBytes(64))
			},
			check:   func(err error) bool { return errors.Is(err, indexer.ErrResponseTooLarge) },
			checkIs: "ErrResponseTooLarge",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			captureLog(t)
			c := &Check{Indexer: tc.client(t), Network: ootle.Esmeralda, Name: "explorer"}
			_, err := c.Once(context.Background())
			if err == nil {
				t.Fatal("Once() error = nil, want a failed check")
			}
			if !tc.check(err) {
				t.Errorf("Once() error = %v, want %s", err, tc.checkIs)
			}
			if got := Retryable(err); got != tc.want {
				t.Errorf("Retryable(%v) = %v, want %v", err, got, tc.want)
			}
		})
	}
}

func statusOf(err error) int {
	var se *indexer.StatusError
	if errors.As(err, &se) {
		return se.StatusCode
	}
	return 0
}

// TestWaitWire_RetriesUntilTheIndexerAnswers: a follow-mode start while a proxy answers
// 503 for a restarting indexer waits and asks again until the indexer answers.
func TestWaitWire_RetriesUntilTheIndexerAnswers(t *testing.T) {
	logs := captureLog(t)
	body := readFixture(t, "info.json")
	var requests atomic.Int32
	client := newIndexer(t, func(w http.ResponseWriter, r *http.Request) {
		if requests.Add(1) <= 2 {
			serveStatus(503, "text/plain", "indexer restarting")(w, r)
			return
		}
		serveInfo(t, body)(w, r)
	})
	c := &Check{Indexer: client, Network: ootle.Esmeralda, Name: "explorer"}
	waits := recordWaits(c)
	info, err := c.Wait(context.Background(), 5*time.Second)
	if err != nil {
		t.Fatalf("Wait() error = %v", err)
	}
	if info.Network != ootle.Esmeralda {
		t.Errorf("Wait() network = %s, want esmeralda", info.Network)
	}
	if requests.Load() != 3 || len(*waits) != 2 {
		t.Errorf("requests = %d, waits = %v; want 3 requests and 2 waits", requests.Load(), *waits)
	}
	out := logs.String()
	want := "explorer: network check: indexer: GET /info: HTTP 503 Service Unavailable: indexer restarting (retrying in 5s)\n"
	if strings.Count(out, want) != 2 {
		t.Errorf("log does not show the two retried 503s as %q:\n%s", want, out)
	}
	if !strings.HasSuffix(out, "explorer: indexer serves esmeralda and reports version \"0.57.0\"\n") {
		t.Errorf("log does not end with the passed check:\n%s", out)
	}
}

// TestWaitWire_ReturnsMismatchAtOnce: Wait never retries an indexer that answers for
// another network.
func TestWaitWire_ReturnsMismatchAtOnce(t *testing.T) {
	logs := captureLog(t)
	var requests atomic.Int32
	body := readFixture(t, "info.json")
	client := newIndexer(t, func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		serveInfo(t, body)(w, r)
	})
	c := &Check{Indexer: client, Network: ootle.NextNet, Name: "explorer"}
	waits := recordWaits(c)
	if _, err := c.Wait(context.Background(), 5*time.Second); !errors.Is(err, indexer.ErrNetworkMismatch) {
		t.Fatalf("Wait() error = %v, want ErrNetworkMismatch", err)
	}
	if requests.Load() != 1 || len(*waits) != 0 || logs.Len() != 0 {
		t.Errorf("requests = %d, waits = %v, log %q; want 1 request, no wait and no log", requests.Load(), *waits, logs)
	}
}

// TestCheckWire_NoURLSecretsInErrorsOrLogs: with credentials in the indexer URL's
// userinfo, path and query, no error or log line of a check shows them, even when
// a proxy echoes the request back in its error page. A transport error may name the
// host and port dialled, which is not a secret.
func TestCheckWire_NoURLSecretsInErrorsOrLogs(t *testing.T) {
	secrets := []string{"alice", "s3cret", "t0k3n", "idx-s3cretpath", "YWxpY2U6czNjcmV0"} // the last: base64 of alice:s3cret
	echo := func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = io.WriteString(w, "upstream down for "+r.RequestURI+" auth="+r.Header.Get("Authorization"))
	}
	for _, tc := range []struct {
		name    string
		network ootle.Network
		handler http.HandlerFunc // nil: nothing listens
		retried bool             // Wait logs a retry
	}{
		{"another network", ootle.Igor, serveInfo(t, readFixture(t, "info.json")), false},
		{"another version", ootle.Esmeralda, serveInfo(t, readFixture(t, "old_info.json")), false},
		{"a proxy echoing the request", ootle.Esmeralda, echo, true},
		{"nothing listens", ootle.Esmeralda, nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logs := captureLog(t)
			host := closedAddr(t)
			if tc.handler != nil {
				handler := tc.handler
				srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					user, pass, ok := r.BasicAuth()
					if !ok || user != "alice" || pass != "s3cret" || r.URL.Path != "/idx-s3cretpath/info" ||
						r.URL.Query().Get("token") != "t0k3n" {
						t.Error("the request did not use the configured URL")
					}
					r.URL.Path = "/info" // the indexer behind the proxy's base path
					handler(w, r)
				}))
				srv.Config.ErrorLog = log.New(io.Discard, "", 0)
				srv.Start()
				t.Cleanup(srv.Close)
				host = srv.Listener.Addr().String()
			}
			client, err := indexer.New("http://alice:s3cret@" + host + "/idx-s3cretpath?token=t0k3n")
			if err != nil {
				t.Fatal(err)
			}
			c := &Check{Indexer: client, Network: tc.network, Name: "explorer"}
			_, onceErr := c.Once(context.Background())
			if onceErr == nil {
				t.Fatal("Once() error = nil, want the check to fail")
			}
			retries := 0
			c.sleep = func(context.Context, time.Duration) error {
				retries++
				return errors.New("stop after the first retry") // the retry is logged before the wait
			}
			_, waitErr := c.Wait(context.Background(), time.Second)
			if waitErr == nil {
				t.Fatal("Wait() error = nil, want the check to fail")
			}
			if got := retries == 1; got != tc.retried {
				t.Errorf("Wait retried %d times, want a retry: %v", retries, tc.retried)
			}
			if tc.retried && !strings.Contains(logs.String(), "(retrying in 1s)") {
				t.Errorf("log does not show the retry:\n%s", logs)
			}
			if tc.name == "a proxy echoing the request" && !strings.Contains(onceErr.Error(), "upstream down for [redacted]") {
				t.Errorf("error %q does not show the echo with the URL redacted", onceErr)
			}
			for _, text := range []string{onceErr.Error(), waitErr.Error(), logs.String()} {
				for _, s := range secrets {
					if strings.Contains(text, s) {
						t.Errorf("%q shows the URL secret %q", text, s)
					}
				}
			}
		})
	}
}
