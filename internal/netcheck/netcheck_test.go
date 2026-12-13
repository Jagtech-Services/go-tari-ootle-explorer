package netcheck

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle"
	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle/indexer"
)

// fakeVerifier answers VerifyNetwork from a script; its last answer repeats.
type fakeVerifier struct {
	answers []answer
	wants   []ootle.Network
}

type answer struct {
	info *indexer.GetIndexerInfoResponse
	err  error
}

func (f *fakeVerifier) VerifyNetwork(_ context.Context, want ootle.Network) (*indexer.GetIndexerInfoResponse, error) {
	i := min(len(f.wants), len(f.answers)-1)
	f.wants = append(f.wants, want)
	return f.answers[i].info, f.answers[i].err
}

func (f *fakeVerifier) calls() int { return len(f.wants) }

// The errors the indexer client returns, built as it builds them: "indexer: GET
// /info: " and the cause, which wraps the client's sentinel or *StatusError.
var (
	errNotSent  = fmt.Errorf("indexer: GET /info: %w: dial tcp 127.0.0.1:1: connect: connection refused", indexer.ErrNotSent)
	errReset    = errors.New("indexer: GET /info: read tcp 127.0.0.1:2->127.0.0.1:1: read: connection reset by peer")
	errTimeout  = fmt.Errorf("indexer: GET /info: %w", context.DeadlineExceeded)
	errCanceled = fmt.Errorf("indexer: GET /info: %w", context.Canceled)
	errMismatch = fmt.Errorf("indexer: GET /info: %w: indexer serves igor, want esmeralda", indexer.ErrNetworkMismatch)
	errOldIndex = fmt.Errorf("indexer: GET /info: %w (indexer reports version \"0.40.2\"): %w: field utxo_tombstone_horizons is missing",
		indexer.ErrIncompatibleVersion, indexer.ErrInvalidResponse)
	errInvalid  = fmt.Errorf("indexer: GET /info: %w: not JSON", indexer.ErrInvalidResponse)
	errTooLarge = fmt.Errorf("indexer: GET /info: %w", indexer.ErrResponseTooLarge)
)

func statusErr(code int, retryAfter time.Duration, fromIndexer bool) error {
	return fmt.Errorf("indexer: GET /info: %w", &indexer.StatusError{StatusCode: code, RetryAfter: retryAfter, FromIndexer: fromIndexer})
}

func infoOf(network ootle.Network, version string) *indexer.GetIndexerInfoResponse {
	return &indexer.GetIndexerInfoResponse{Version: version, Network: network, NetworkByte: network.Byte(), VerifySubstateProofs: true}
}

// captureLog sends the standard logger to a buffer for the rest of the test. Tests
// in this package do not run in parallel, so the swap is safe.
func captureLog(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	flags := log.Flags()
	log.SetOutput(&buf)
	log.SetFlags(0)
	t.Cleanup(func() {
		log.SetOutput(os.Stderr)
		log.SetFlags(flags)
	})
	return &buf
}

// recordWaits makes c record the waits it asks for instead of waiting.
func recordWaits(c *Check) *[]time.Duration {
	var waits []time.Duration
	c.sleep = func(_ context.Context, d time.Duration) error {
		waits = append(waits, d)
		return nil
	}
	return &waits
}

func TestRetryable(t *testing.T) {
	notConfigured := func() error {
		_, err := (&Check{Network: ootle.Esmeralda}).Once(context.Background())
		return err
	}()
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"not sent (connection refused)", errNotSent, true},
		{"reset after sending", errReset, true},
		{"the call's own timeout", errTimeout, true},
		{"408", statusErr(408, 0, false), true},
		{"429", statusErr(429, 7*time.Second, true), true},
		{"500 store error", statusErr(500, 0, true), true},
		{"502 proxy", statusErr(502, 0, false), true},
		{"503", statusErr(503, 0, true), true},
		{"504 proxy", statusErr(504, 0, false), true},
		{"301 redirect", statusErr(301, 0, false), false},
		{"400", statusErr(400, 0, true), false},
		{"401 proxy auth", statusErr(401, 0, false), false},
		{"403", statusErr(403, 0, false), false},
		{"404 route not found", statusErr(404, 0, false), false},
		{"404 with the indexer's body", statusErr(404, 0, true), false},
		{"410", statusErr(410, 0, true), false},
		{"another network", errMismatch, false},
		{"another version", errOldIndex, false},
		{"invalid response", errInvalid, false},
		{"oversize response", errTooLarge, false},
		{"cancelled", errCanceled, false},
		{"cancelled while dialling", fmt.Errorf("indexer: GET /info: %w: %w", indexer.ErrNotSent, context.Canceled), false},
		{"check not configured", notConfigured, false},
	} {
		if got := Retryable(tc.err); got != tc.want {
			t.Errorf("%s: Retryable(%v) = %v, want %v", tc.name, tc.err, got, tc.want)
		}
	}
}

// TestWait_RetriesUntilTheCheckPasses walks Wait through every retried class, in a
// follow-mode start: a request that was never sent, the call's own timeout, 500, 503
// and a 429 whose Retry-After is longer than the interval. Each is logged with the
// wait, and the check that finally passes is returned.
func TestWait_RetriesUntilTheCheckPasses(t *testing.T) {
	logs := captureLog(t)
	fake := &fakeVerifier{answers: []answer{
		{err: errNotSent},
		{err: errTimeout},
		{err: statusErr(500, 0, true)},
		{err: statusErr(503, 0, true)},
		{err: statusErr(429, 2*time.Minute, true)},
		{info: infoOf(ootle.Esmeralda, "0.57.0")},
	}}
	c := &Check{Indexer: fake, Network: ootle.Esmeralda, Name: "explorer"}
	waits := recordWaits(c)

	info, err := c.Wait(context.Background(), 30*time.Second)
	if err != nil {
		t.Fatalf("Wait() error = %v, want the check to pass on the 6th call", err)
	}
	if info == nil || info.Network != ootle.Esmeralda {
		t.Fatalf("Wait() = %+v, want the passing /info", info)
	}
	if fake.calls() != 6 {
		t.Errorf("VerifyNetwork calls = %d, want 6", fake.calls())
	}
	for i, w := range fake.wants {
		if w != ootle.Esmeralda {
			t.Errorf("call %d asked for %s, want esmeralda", i, w)
		}
	}
	wantWaits := []time.Duration{30 * time.Second, 30 * time.Second, 30 * time.Second, 30 * time.Second, 2 * time.Minute}
	if fmt.Sprint(*waits) != fmt.Sprint(wantWaits) {
		t.Errorf("waits = %v, want %v", *waits, wantWaits)
	}
	out := logs.String()
	if n := strings.Count(out, "(retrying in 30s)"); n != 4 {
		t.Errorf("log has %d \"(retrying in 30s)\" lines, want 4:\n%s", n, out)
	}
	if !strings.Contains(out, "HTTP 429") || !strings.Contains(out, "(retrying in 2m0s)") {
		t.Errorf("log does not show the 429 retried after its Retry-After:\n%s", out)
	}
	for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
		if strings.Contains(line, "retrying") && !strings.HasPrefix(line, "explorer: network check: indexer: GET /info: ") {
			t.Errorf("retry line %q does not start with the command's prefix and the client's error", line)
		}
	}
}

// TestWait_StopsAtOnceOnPermanentFailures: another network, another version, an
// answer this library cannot read, an oversize answer, a redirect, a 404 and other
// 4xx end Wait on the first call, without waiting or logging a retry.
func TestWait_StopsAtOnceOnPermanentFailures(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"another network", errMismatch},
		{"another version", errOldIndex},
		{"invalid response", errInvalid},
		{"oversize response", errTooLarge},
		{"redirect", statusErr(302, 0, false)},
		{"404 route not found", statusErr(404, 0, false)},
		{"404 with the indexer's body", statusErr(404, 0, true)},
		{"401", statusErr(401, 0, false)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logs := captureLog(t)
			fake := &fakeVerifier{answers: []answer{{err: tc.err}, {info: infoOf(ootle.Esmeralda, "0.57.0")}}}
			c := &Check{Indexer: fake, Network: ootle.Esmeralda, Name: "explorer"}
			waits := recordWaits(c)

			info, err := c.Wait(context.Background(), 30*time.Second)
			if err == nil || info != nil {
				t.Fatalf("Wait() = %+v, %v; want the error", info, err)
			}
			if !errors.Is(err, tc.err) {
				t.Errorf("Wait() error = %v, want it to wrap %v", err, tc.err)
			}
			if fake.calls() != 1 || len(*waits) != 0 {
				t.Errorf("calls = %d, waits = %v; want 1 call and no wait", fake.calls(), *waits)
			}
			if strings.Contains(logs.String(), "retrying") {
				t.Errorf("log shows a retry:\n%s", logs)
			}
		})
	}
}

// TestWait_RateLimitWait: a 429 waits the longer of the interval and its Retry-After,
// but no longer than MaxRateLimitWait unless the interval itself is longer.
func TestWait_RateLimitWait(t *testing.T) {
	for _, tc := range []struct {
		interval, retryAfter, want time.Duration
	}{
		{30 * time.Second, 0, 30 * time.Second},
		{30 * time.Second, time.Second, 30 * time.Second},
		{30 * time.Second, 2 * time.Minute, 2 * time.Minute},
		{30 * time.Second, 3 * time.Hour, MaxRateLimitWait},
		{time.Hour, 2 * time.Hour, time.Hour},
	} {
		captureLog(t)
		fake := &fakeVerifier{answers: []answer{{err: statusErr(429, tc.retryAfter, true)}, {info: infoOf(ootle.Igor, "0.57.0")}}}
		c := &Check{Indexer: fake, Network: ootle.Igor, Name: "explorer"}
		waits := recordWaits(c)
		if _, err := c.Wait(context.Background(), tc.interval); err != nil {
			t.Fatalf("interval %s, Retry-After %s: Wait() error = %v", tc.interval, tc.retryAfter, err)
		}
		if len(*waits) != 1 || (*waits)[0] != tc.want {
			t.Errorf("interval %s, Retry-After %s: waits = %v, want [%s]", tc.interval, tc.retryAfter, *waits, tc.want)
		}
	}
}

// TestWait_ClampsTheInterval: a zero interval (-poll-interval=0) still waits
// MinRetryInterval between checks.
func TestWait_ClampsTheInterval(t *testing.T) {
	captureLog(t)
	fake := &fakeVerifier{answers: []answer{{err: errNotSent}, {info: infoOf(ootle.Esmeralda, "0.57.0")}}}
	c := &Check{Indexer: fake, Network: ootle.Esmeralda, Name: "explorer"}
	waits := recordWaits(c)
	if _, err := c.Wait(context.Background(), 0); err != nil {
		t.Fatalf("Wait() error = %v", err)
	}
	if len(*waits) != 1 || (*waits)[0] != MinRetryInterval {
		t.Errorf("waits = %v, want [%s]", *waits, MinRetryInterval)
	}
}

// TestWait_StopsWhenTheContextEnds: a shutdown during a wait, or before the first
// check, ends Wait with the context's error and no further check.
func TestWait_StopsWhenTheContextEnds(t *testing.T) {
	captureLog(t)
	ctx, cancel := context.WithCancel(context.Background())
	fake := &fakeVerifier{answers: []answer{{err: statusErr(503, 0, true)}}}
	c := &Check{Indexer: fake, Network: ootle.Esmeralda, Name: "explorer"}
	c.sleep = func(ctx context.Context, _ time.Duration) error {
		cancel()
		return fmt.Errorf("network check: %w", ctx.Err())
	}
	if _, err := c.Wait(ctx, time.Minute); !errors.Is(err, context.Canceled) {
		t.Errorf("Wait() error = %v, want it to wrap context.Canceled", err)
	}
	if fake.calls() != 1 {
		t.Errorf("calls = %d, want 1", fake.calls())
	}

	// Cancelled before the first check: the client answers with the context's
	// error, which Wait returns rather than retrying.
	fake = &fakeVerifier{answers: []answer{{err: errCanceled}}}
	c = &Check{Indexer: fake, Network: ootle.Esmeralda, Name: "explorer"}
	waits := recordWaits(c)
	if _, err := c.Wait(ctx, time.Minute); !errors.Is(err, context.Canceled) {
		t.Errorf("Wait() on a cancelled context: error = %v, want it to wrap context.Canceled", err)
	}
	if fake.calls() != 1 || len(*waits) != 0 {
		t.Errorf("calls = %d, waits = %v; want 1 call and no wait", fake.calls(), *waits)
	}
}

// TestWait_RealTimer covers the wait Check uses outside tests.
func TestWait_RealTimer(t *testing.T) {
	c := &Check{}
	if err := c.wait(context.Background(), time.Millisecond); err != nil {
		t.Errorf("wait(1ms) = %v, want nil", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := c.wait(ctx, time.Hour); !errors.Is(err, context.Canceled) {
		t.Errorf("wait on a cancelled context = %v, want it to wrap context.Canceled", err)
	}
}

// TestRecheck_EveryNthCallAfterAPass: with RecheckEvery = 3, a passed check covers the
// next two ticks and the third checks again.
func TestRecheck_EveryNthCallAfterAPass(t *testing.T) {
	captureLog(t)
	fake := &fakeVerifier{answers: []answer{{info: infoOf(ootle.Esmeralda, "0.57.0")}}}
	c := &Check{Indexer: fake, Network: ootle.Esmeralda, Name: "explorer", RecheckEvery: 3}
	recordWaits(c)
	if _, err := c.Wait(context.Background(), time.Minute); err != nil {
		t.Fatalf("Wait() error = %v", err)
	}
	var checkedAt []int
	for tick := 1; tick <= 7; tick++ {
		before := fake.calls()
		if err := c.Recheck(context.Background()); err != nil {
			t.Fatalf("tick %d: Recheck() error = %v", tick, err)
		}
		if fake.calls() > before {
			checkedAt = append(checkedAt, tick)
		}
	}
	if fmt.Sprint(checkedAt) != "[3 6]" {
		t.Errorf("checked at ticks %v, want [3 6]", checkedAt)
	}
}

// TestRecheck_ChecksEveryTickWhileFailing: a failed re-check is returned (the tick
// writes nothing) and the next tick checks again instead of waiting RecheckEvery.
func TestRecheck_ChecksEveryTickWhileFailing(t *testing.T) {
	captureLog(t)
	ok := answer{info: infoOf(ootle.Esmeralda, "0.57.0")}
	fake := &fakeVerifier{answers: []answer{ok, {err: statusErr(503, 0, true)}, {err: errNotSent}, ok}}
	c := &Check{Indexer: fake, Network: ootle.Esmeralda, Name: "explorer", RecheckEvery: 2}

	steps := []struct {
		why       string
		check     func(error) bool
		wantCalls int
	}{
		{"no check has passed yet: checks, passes", func(err error) bool { return err == nil }, 1},
		{"covered by the pass", func(err error) bool { return err == nil }, 1},
		{"due: checks, a retryable 503", func(err error) bool { return Retryable(err) && strings.Contains(fmt.Sprint(err), "HTTP 503") }, 2},
		{"the last check failed: checks, not sent", func(err error) bool { return errors.Is(err, indexer.ErrNotSent) }, 3},
		{"the last check failed: checks, passes", func(err error) bool { return err == nil }, 4},
		{"covered by the pass", func(err error) bool { return err == nil }, 4},
		{"due: checks, passes", func(err error) bool { return err == nil }, 5},
	}
	for i, step := range steps {
		err := c.Recheck(context.Background())
		if !step.check(err) {
			t.Errorf("tick %d (%s): Recheck() = %v", i+1, step.why, err)
		}
		if fake.calls() != step.wantCalls {
			t.Errorf("tick %d (%s): calls = %d, want %d", i+1, step.why, fake.calls(), step.wantCalls)
		}
	}
}

// TestRecheck_ReturnsAPermanentFailure: an indexer that now serves another network
// fails the tick with an error Retryable rejects, so the follow loop stops.
func TestRecheck_ReturnsAPermanentFailure(t *testing.T) {
	captureLog(t)
	fake := &fakeVerifier{answers: []answer{{info: infoOf(ootle.Esmeralda, "0.57.0")}, {err: errMismatch}}}
	c := &Check{Indexer: fake, Network: ootle.Esmeralda, Name: "explorer"}
	if err := c.Recheck(context.Background()); err != nil {
		t.Fatalf("tick 1: %v", err)
	}
	err := c.Recheck(context.Background())
	if !errors.Is(err, indexer.ErrNetworkMismatch) || Retryable(err) {
		t.Errorf("tick 2: Recheck() = %v, want a permanent network mismatch", err)
	}
}

// TestRecheck_ZeroMeansEveryCall: RecheckEvery 0 or 1 checks on every call.
func TestRecheck_ZeroMeansEveryCall(t *testing.T) {
	captureLog(t)
	for _, every := range []int{0, 1} {
		fake := &fakeVerifier{answers: []answer{{info: infoOf(ootle.Esmeralda, "0.57.0")}}}
		c := &Check{Indexer: fake, Network: ootle.Esmeralda, Name: "explorer", RecheckEvery: every}
		for i := 0; i < 3; i++ {
			if err := c.Recheck(context.Background()); err != nil {
				t.Fatalf("RecheckEvery %d: %v", every, err)
			}
		}
		if fake.calls() != 3 {
			t.Errorf("RecheckEvery %d: calls = %d, want 3", every, fake.calls())
		}
	}
}

// TestOnce_LogsTheVersionAndWarnsWhenItDiffers is minor 2: the version the indexer
// reports is logged, the first time and when it changes, with a warning whenever it
// is not the release go-tari-grpc-lib reads; nothing claims a version check.
func TestOnce_LogsTheVersionAndWarnsWhenItDiffers(t *testing.T) {
	logs := captureLog(t)
	fake := &fakeVerifier{answers: []answer{
		{info: infoOf(ootle.Esmeralda, "0.57.0")},
		{info: infoOf(ootle.Esmeralda, "0.57.0")},
		{info: infoOf(ootle.Esmeralda, "0.58.1")},
	}}
	c := &Check{Indexer: fake, Network: ootle.Esmeralda, Name: "burnclaim"}

	if _, err := c.Once(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got, want := logs.String(), "burnclaim: indexer serves esmeralda and reports version \"0.57.0\"\n"; got != want {
		t.Errorf("first check logged %q, want %q", got, want)
	}
	logs.Reset()
	if _, err := c.Once(context.Background()); err != nil {
		t.Fatal(err)
	}
	if logs.Len() != 0 {
		t.Errorf("same version logged again: %q", logs)
	}
	if _, err := c.Once(context.Background()); err != nil {
		t.Fatal(err)
	}
	out := logs.String()
	for _, want := range []string{
		"burnclaim: indexer now reports version \"0.58.1\" (was \"0.57.0\")",
		"burnclaim: warning: indexer reports version \"0.58.1\", but go-tari-grpc-lib reads tari-ootle " + ootle.UpstreamVersion,
		"does not compare versions",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("log %q does not contain %q", out, want)
		}
	}
	for _, claim := range []string{"compatible", "version check passed", "version ok"} {
		if strings.Contains(strings.ToLower(out), claim) {
			t.Errorf("log %q claims a version check (%q)", out, claim)
		}
	}
}

// TestOnce_WarnsOnTheFirstCheck: an indexer that reports another version from the
// start gets the warning with its first line, and a long version string is cut.
func TestOnce_WarnsOnTheFirstCheck(t *testing.T) {
	logs := captureLog(t)
	long := strings.Repeat("9", 200)
	fake := &fakeVerifier{answers: []answer{{info: infoOf(ootle.Igor, long)}}}
	c := &Check{Indexer: fake, Network: ootle.Igor, Name: "explorer"}
	if _, err := c.Once(context.Background()); err != nil {
		t.Fatal(err)
	}
	out := logs.String()
	if !strings.Contains(out, "explorer: warning: indexer reports version") {
		t.Errorf("no warning for version %q:\n%s", long, out)
	}
	if strings.Contains(out, long) || !strings.Contains(out, `"`+strings.Repeat("9", 64)+`"...`) {
		t.Errorf("version not cut to 64 bytes:\n%s", out)
	}
}

func TestSameVersion(t *testing.T) {
	for v, want := range map[string]bool{
		"0.57.0":      true, // what the indexer reports (CARGO_PKG_VERSION)
		"v0.57.0":     true,
		"0.57.1":      false,
		"0.58.0":      false,
		"0.57":        false,
		"0.57.0-rc.1": false,
		"":            false,
	} {
		if got := SameVersion(v); got != want {
			t.Errorf("SameVersion(%q) = %v, want %v (library reads %s)", v, got, want, ootle.UpstreamVersion)
		}
	}
}

// TestOnce_RefusesAnUnconfiguredCheck: no indexer client, or no valid network, is
// an error that Wait does not retry.
func TestOnce_RefusesAnUnconfiguredCheck(t *testing.T) {
	captureLog(t)
	for _, c := range []*Check{
		{Network: ootle.Esmeralda, Name: "explorer"},
		{Indexer: &fakeVerifier{answers: []answer{{info: infoOf(ootle.Esmeralda, "0.57.0")}}}, Network: ootle.Network(0x99), Name: "explorer"},
	} {
		waits := recordWaits(c)
		if _, err := c.Wait(context.Background(), time.Minute); err == nil || Retryable(err) {
			t.Errorf("Wait() = %v, want a permanent error", err)
		}
		if len(*waits) != 0 {
			t.Errorf("waits = %v, want none", *waits)
		}
	}
}
