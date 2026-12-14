package main

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle"
	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle/indexer"

	"github.com/Jagtech-Services/go-tari-ootle-explorer/internal/burnclaim"
	"github.com/Jagtech-Services/go-tari-ootle-explorer/internal/config"
)

// secretConfig is a configuration whose URLs, hosts and DSN all carry secrets.
func secretConfig() *config.Config {
	return &config.Config{
		ActiveNetwork: "esmeralda",
		PostgresDSN:   "postgres://pguser:pgs3cret@db.internal.example:5432/explorer?sslmode=disable",
		Network: config.NetworkConfig{
			IndexerRESTBaseURL:  "https://alice:s3cret@indexer.internal.example:8443/api?token=t0k",
			L1BaseNodeGRPCHosts: []string{"l1-a.internal.example:18142", "l1-b.internal.example:18142"},
		},
	}
}

func TestBanner_HasNoURL(t *testing.T) {
	base := settings{
		ootleNetwork:     ootle.Esmeralda,
		confirmationLag:  100,
		extraStuckBlocks: 1000,
		fromHeight:       10,
		toHeight:         20,
		pollInterval:     30 * time.Second,
	}
	cases := map[string]settings{}
	for _, mode := range []string{"scan", "follow"} {
		for _, dry := range []bool{false, true} {
			s := base
			s.mode, s.dryRun, s.acceptUnverifiedClaims = mode, dry, dry
			cases[mode+map[bool]string{false: "", true: " dry run"}[dry]] = s
		}
	}
	forbidden := []string{"s3cret", "t0k", "alice", "pguser", "pgs3cret", "internal.example", "8443", "18142", "5432", "://"}
	for name, s := range cases {
		t.Run(name, func(t *testing.T) {
			got := banner(secretConfig(), s)
			for _, f := range forbidden {
				if strings.Contains(got, f) {
					t.Errorf("banner %q contains %q", got, f)
				}
			}
			for _, want := range []string{`network "esmeralda"`, "Ootle network esmeralda", "2 L1 base node host(s)", "= 1100 blocks"} {
				if !strings.Contains(got, want) {
					t.Errorf("banner %q lacks %q", got, want)
				}
			}
			if s.dryRun != strings.Contains(got, "dry run") {
				t.Errorf("banner %q: dry run named = %v, want %v", got, !s.dryRun, s.dryRun)
			}
			if s.acceptUnverifiedClaims != strings.Contains(got, "did not verify") {
				t.Errorf("banner %q: unverified claims named = %v, want %v", got, !s.acceptUnverifiedClaims, s.acceptUnverifiedClaims)
			}
		})
	}
}

func TestBanner_Modes(t *testing.T) {
	cfg := secretConfig()
	if got := banner(cfg, settings{mode: "scan", fromHeight: 10, toHeight: 20}); !strings.Contains(got, "scanning L1 heights [10,20] once") {
		t.Errorf("scan banner = %q", got)
	}
	if got := banner(cfg, settings{mode: "follow", pollInterval: time.Minute}); !strings.Contains(got, "following from near the current tip every 1m0s") {
		t.Errorf("follow banner = %q", got)
	}
	if got := banner(cfg, settings{mode: "follow", startHeight: 42, pollInterval: time.Minute}); !strings.Contains(got, "following from at L1 height 42 every 1m0s") {
		t.Errorf("follow banner with a start height = %q", got)
	}
	if got := banner(cfg, settings{mode: "follow", pollInterval: time.Minute, reorgWindow: 20}); !strings.Contains(got, "every 1m0s, scanning the last 20 L1 height(s) again each time for reorgs") {
		t.Errorf("follow banner with a reorg window = %q", got)
	}
	if got := banner(cfg, settings{mode: "follow", pollInterval: time.Minute}); !strings.Contains(got, "every 1m0s, without scanning any height again for reorgs (-reorg-window 0)") {
		t.Errorf("follow banner without a reorg window = %q", got)
	}
}

func TestResolveConfirmationLag(t *testing.T) {
	for _, n := range ootle.Networks() {
		got, err := resolveConfirmationLag(n, 0)
		if err != nil || got != burnclaim.KnownBaseLayerConfirmations[n] {
			t.Errorf("resolveConfirmationLag(%s, 0) = %d, %v; want %d", n, got, err, burnclaim.KnownBaseLayerConfirmations[n])
		}
	}
	if got, err := resolveConfirmationLag(ootle.MainNet, 5); err != nil || got != 5 {
		t.Errorf("resolveConfirmationLag(mainnet, 5) = %d, %v; want the override", got, err)
	}
	unknown := ootle.Network(0x7f)
	if got, err := resolveConfirmationLag(unknown, 0); !errors.Is(err, errNoKnownLag) || got != 0 {
		t.Errorf("resolveConfirmationLag(unknown, 0) = %d, %v; want errNoKnownLag", got, err)
	}
	if got, err := resolveConfirmationLag(unknown, 9); err != nil || got != 9 {
		t.Errorf("resolveConfirmationLag(unknown, 9) = %d, %v; want the override", got, err)
	}
}

func TestCheckL1Timeouts(t *testing.T) {
	if err := checkL1Timeouts(burnclaim.DefaultL1CallTimeout, burnclaim.DefaultL1BlocksTimeout); err != nil {
		t.Errorf("the defaults: %v", err)
	}
	for _, c := range []struct {
		call, blocks time.Duration
		flag         string
	}{
		{0, time.Minute, "-l1-call-timeout"},
		{-time.Second, time.Minute, "-l1-call-timeout"},
		{time.Second, 0, "-l1-blocks-timeout"},
		{time.Second, -time.Minute, "-l1-blocks-timeout"},
	} {
		err := checkL1Timeouts(c.call, c.blocks)
		if err == nil || !strings.Contains(err.Error(), c.flag) {
			t.Errorf("checkL1Timeouts(%s, %s) = %v, want an error naming %s", c.call, c.blocks, err, c.flag)
		}
	}
}

func TestProofWarning(t *testing.T) {
	verifying := &indexer.GetIndexerInfoResponse{VerifySubstateProofs: true}
	notVerifying := &indexer.GetIndexerInfoResponse{VerifySubstateProofs: false}

	if got := proofWarning(verifying, false); got != "" {
		t.Errorf("proofWarning(verifying) = %q, want none", got)
	}
	if got := proofWarning(nil, false); got != "" {
		t.Errorf("proofWarning(nil) = %q, want none", got)
	}
	got := proofWarning(notVerifying, false)
	for _, want := range []string{"-accept-unverified-claims", "no burn will be marked claimed", "stays stuck once it is claimed", "still marked stuck"} {
		if !strings.Contains(got, want) {
			t.Errorf("proofWarning(not verifying) = %q, want %q", got, want)
		}
	}
	// Burns are still marked stuck behind such an indexer: its "absent" answer needs
	// the committee's agreement, verifying or not.
	if strings.Contains(got, "claimed or stuck") || strings.Contains(got, "not be marked stuck") {
		t.Errorf("proofWarning(not verifying) = %q says burns are not marked stuck", got)
	}
	if got := proofWarning(notVerifying, true); !strings.Contains(got, "on its word alone") {
		t.Errorf("proofWarning(not verifying, accepting) = %q", got)
	}
}

func TestL1CheckLine(t *testing.T) {
	wrong := fmt.Errorf("%w: h1 reports igor (0x24), and burnclaim runs on esmeralda (0x26)", burnclaim.ErrWrongNetwork)
	line, fatal := l1CheckLine(1, 2, ootle.Esmeralda, wrong)
	if !fatal || line != wrong.Error() {
		t.Errorf("wrong network: %q, fatal %v; want the error, fatal", line, fatal)
	}

	line, fatal = l1CheckLine(1, 2, ootle.Esmeralda, errors.New("h0: network check: connection refused"))
	if fatal {
		t.Error("an unreachable host stopped burnclaim")
	}
	for _, want := range []string{"1 of 2 L1 host(s) confirmed on network esmeralda", "asked again before their first use", "connection refused"} {
		if !strings.Contains(line, want) {
			t.Errorf("unreachable host: %q does not contain %q", line, want)
		}
	}

	line, fatal = l1CheckLine(2, 2, ootle.Esmeralda, nil)
	if fatal || line != "burnclaim: 2 L1 host(s) confirmed on network esmeralda" {
		t.Errorf("all confirmed: %q, fatal %v", line, fatal)
	}
}
