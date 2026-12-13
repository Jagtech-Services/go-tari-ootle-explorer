// Package netcheck checks that a tari_indexer serves the Ootle network this repo is
// configured for (config.Config.ResolveOotleNetwork), before cmd/explorer and
// cmd/burnclaim write anything the indexer says, and again from time to time while
// they follow it.
//
// The check is go-tari-grpc-lib's indexer.Client.VerifyNetwork: GET /info must name
// the network, with the network byte that goes with it, in the /info shape of the
// tari-ootle release the library mirrors (ootle.UpstreamVersion, v0.57.0). It does not
// compare versions: an indexer of a later version whose /info keeps v0.57.0's members
// passes, and a route whose answer changed then fails on its own as an invalid
// response. So Check logs the version the indexer reports, and warns when it is not
// the one the library reads, but never calls that a version check.
//
// Errors and log lines never contain the indexer's URL: the library leaves the URL
// out of every error, and a transport error names at most the host and port dialled
// or the host name looked up, which go-tari-grpc-lib documents. Check's own lines name
// the indexer only as "indexer".
package netcheck

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle"
	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle/indexer"
)

// Verifier is the part of go-tari-grpc-lib's indexer client that a Check calls.
type Verifier interface {
	VerifyNetwork(ctx context.Context, want ootle.Network) (*indexer.GetIndexerInfoResponse, error)
}

var _ Verifier = (*indexer.Client)(nil)

const (
	// MinRetryInterval is the shortest wait between two checks of Wait, whatever
	// interval it is given, so that a zero poll interval cannot hammer the indexer.
	MinRetryInterval = time.Second

	// MaxRateLimitWait caps how long Wait honours a 429's Retry-After.
	MaxRateLimitWait = 10 * time.Minute
)

// errNotConfigured marks a Check that cannot run at all; it is not Retryable.
var errNotConfigured = errors.New("network check: not configured")

// Check checks that one indexer serves one Ootle network. A Check is not safe for
// concurrent use.
type Check struct {
	// Indexer is the indexer to check.
	Indexer Verifier
	// Network is the Ootle network the indexer must serve.
	Network ootle.Network
	// Name starts every line Check logs: the logging command's own prefix, such as
	// "explorer" or "burnclaim".
	Name string
	// RecheckEvery is how many calls of Recheck one passed check covers: Recheck
	// checks again on the RecheckEvery-th call after a check passed. 0 or 1 checks
	// on every call.
	RecheckEvery int

	passed  bool   // the last check passed
	covered int    // Recheck calls the last passed check has covered
	seen    bool   // a check has passed, so version holds what the indexer reported
	version string // the version the indexer reported at the last passed check

	// sleep waits d or until ctx ends; nil means a real timer. Tests replace it.
	sleep func(ctx context.Context, d time.Duration) error
}

// Once checks the indexer once and returns its /info. When the check passes it logs
// the version the indexer reports, the first time and whenever it changes, and warns
// when that is not the version go-tari-grpc-lib reads. An error reads "network check:
// " and then the indexer client's error, which never contains the indexer's URL.
func (c *Check) Once(ctx context.Context) (*indexer.GetIndexerInfoResponse, error) {
	if c.Indexer == nil {
		c.passed = false
		return nil, fmt.Errorf("%w: no indexer client", errNotConfigured)
	}
	if !c.Network.Valid() {
		c.passed = false
		return nil, fmt.Errorf("%w: %s is not an Ootle network", errNotConfigured, c.Network)
	}
	info, err := c.Indexer.VerifyNetwork(ctx, c.Network)
	if err != nil {
		c.passed = false
		return nil, fmt.Errorf("network check: %w", err)
	}
	c.passed = true
	c.covered = 0
	c.noteVersion(info.Version)
	return info, nil
}

// Wait checks the indexer until a check passes, for a command starting in follow
// mode: a one-shot run calls Once and stops on any error instead. Between checks it
// waits interval (at least MinRetryInterval), or a 429's Retry-After when that is
// longer (at most MaxRateLimitWait), and logs each failure it retries. It returns at
// once with an error that Retryable says will not pass by itself, and with an error
// wrapping ctx's own when ctx ends.
//
// What it retries, and what ends it, is Retryable's list. In short: a request that was
// never sent, any other transport failure, the call's own timeout after it connected,
// 408, 429, 500 and every other 5xx are retried; another network, an /info this
// library cannot read (another version, or not an indexer), an oversize answer, a
// redirect, a 404 and every other 4xx end it.
func (c *Check) Wait(ctx context.Context, interval time.Duration) (*indexer.GetIndexerInfoResponse, error) {
	if interval < MinRetryInterval {
		interval = MinRetryInterval
	}
	for {
		info, err := c.Once(ctx)
		if err == nil {
			return info, nil
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, fmt.Errorf("network check: %w", ctxErr)
		}
		if !Retryable(err) {
			return nil, err
		}
		delay := interval
		if after, ok := indexer.IsRateLimited(err); ok {
			delay = max(interval, min(after, MaxRateLimitWait))
		}
		log.Printf("%s: %v (retrying in %s)", c.Name, err, delay)
		if err := c.wait(ctx, delay); err != nil {
			return nil, err
		}
	}
}

// Recheck is for the ticks of a follow loop: call it before each tick writes
// anything. It checks again (Once) on every RecheckEvery-th call after a passed check,
// and on every call while no check has passed or the last one failed; otherwise it
// returns nil without asking the indexer.
//
// A non-nil error means the tick must write nothing. When Retryable(err), log it and
// let the next tick check again; otherwise stop following, because the indexer is no
// longer one this process may write from: it serves another network, answers /info in
// a shape this library does not read, or is not an indexer.
func (c *Check) Recheck(ctx context.Context) error {
	every := max(c.RecheckEvery, 1)
	if c.passed && c.covered+1 < every {
		c.covered++
		return nil
	}
	_, err := c.Once(ctx)
	return err
}

// Retryable reports whether a failed check may pass by itself, without a change of
// configuration, so that a command following the indexer may ask again:
//
//   - the request was never sent (ErrNotSent: no such host, connection refused, a
//     failed TLS handshake), or another transport failure (a reset, an early EOF);
//   - the call's own timeout ran out after it connected (context.DeadlineExceeded);
//   - HTTP 408, 429 or any 5xx. The v0.57 indexer answers /info with 500 and
//     {"error":"Internal server error"} when it cannot read its own store
//     (applications/tari_indexer/src/rest_api/handlers/misc.rs:55-62, error.rs:44-63
//     and 121-125), and serves /info outside its rate limits (server.rs:208-213), so
//     a 429, 502, 503 or 504 comes from something in front of it, such as a proxy
//     while the indexer restarts.
//
// Every other failure is permanent, because asking again gets the same answer until
// the configuration changes: ErrNetworkMismatch (another network), ErrIncompatibleVersion
// and ErrInvalidResponse (an /info this library does not read: another version, or not
// an indexer), ErrResponseTooLarge, a redirect, a 404 (with or without the indexer's
// error body: every v0.57 indexer serves /info, so the URL is wrong), every other 4xx,
// a cancelled context, and a Check that is not configured.
func Retryable(err error) bool {
	switch {
	case err == nil,
		errors.Is(err, errNotConfigured),
		errors.Is(err, context.Canceled),
		errors.Is(err, indexer.ErrNetworkMismatch),
		errors.Is(err, indexer.ErrIncompatibleVersion),
		errors.Is(err, indexer.ErrInvalidResponse),
		errors.Is(err, indexer.ErrResponseTooLarge),
		errors.Is(err, indexer.ErrInvalidRequest):
		return false
	}
	var status *indexer.StatusError
	if errors.As(err, &status) {
		return status.StatusCode == http.StatusRequestTimeout ||
			status.StatusCode == http.StatusTooManyRequests ||
			status.StatusCode >= 500
	}
	// A transport failure, before the request was sent (ErrNotSent) or after, or the
	// call's own timeout: the library's last class of error.
	return true
}

// SameVersion reports whether the version an indexer reports is the tari-ootle
// release go-tari-grpc-lib reads (ootle.UpstreamVersion). The indexer reports its
// crate version without a "v" ("0.57.0": env!("CARGO_PKG_VERSION") in
// applications/tari_indexer/src/rest_api/handlers/misc.rs:65), the library names the
// release tag ("v0.57.0"), so a leading "v" is ignored on both sides.
func SameVersion(reported string) bool {
	return strings.TrimPrefix(reported, "v") == strings.TrimPrefix(ootle.UpstreamVersion, "v")
}

// noteVersion logs the version the indexer reports when it is the first or a new one,
// with a warning when it is not the version the library reads.
func (c *Check) noteVersion(version string) {
	if c.seen && version == c.version {
		return
	}
	if !c.seen {
		log.Printf("%s: indexer serves %s and reports version %s", c.Name, c.Network, quoteVersion(version))
	} else {
		log.Printf("%s: indexer now reports version %s (was %s)", c.Name, quoteVersion(version), quoteVersion(c.version))
	}
	c.seen, c.version = true, version
	if !SameVersion(version) {
		log.Printf("%s: warning: indexer reports version %s, but go-tari-grpc-lib reads tari-ootle %s; "+
			"the network check does not compare versions, so an answer whose shape changed fails later "+
			"as an invalid response", c.Name, quoteVersion(version), ootle.UpstreamVersion)
	}
}

// quoteVersion quotes a version the indexer reported for a log line, cut to 64 bytes:
// it is the indexer's text, not ours.
func quoteVersion(v string) string {
	const limit = 64
	if len(v) > limit {
		return strconv.Quote(v[:limit]) + "..."
	}
	return strconv.Quote(v)
}

// wait waits d, or until ctx ends.
func (c *Check) wait(ctx context.Context, d time.Duration) error {
	if c.sleep != nil {
		return c.sleep(ctx, d)
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return fmt.Errorf("network check: %w", ctx.Err())
	case <-timer.C:
		return nil
	}
}
