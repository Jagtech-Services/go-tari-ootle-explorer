// Command burnclaim tracks L1 Minotari burns and their L2 Ootle claims: an L1
// base-node GRPC scan for burn kernels, an L2 indexer substate lookup for claims
// through go-tari-grpc-lib's indexer client, and stuck-detection against the network's
// real base_layer_confirmations lag. See internal/burnclaim's package doc for the full
// real-source citations and verification status.
//
// Before it writes anything the indexer says, burnclaim checks that the indexer serves
// the configured Ootle network (-ootle-network, else the -network name): once in scan
// mode, where any failure is fatal, and until it passes in follow mode, which then
// checks again every 10 ticks and stops for good on a mismatch (internal/netcheck).
// A burn is marked claimed only when the indexer verified its claim tombstone, unless
// -accept-unverified-claims is set.
//
// Two modes, matching internal/burnclaim's Scan/Follow split:
//   - "scan": one-shot. Requires -from-height/-to-height, walks exactly that L1
//     height range once, then runs a single claim-check + stuck-detection pass.
//   - "follow": keeps polling - see internal/burnclaim.Tracker.Follow's doc comment
//     for why a fresh Follow starts near the current tip rather than backfilling
//     history (use "scan" first for that).
//
// Log lines never quote the indexer's URL, a configured L1 host target or the
// Postgres DSN: L1 hosts are named by label (l1[0], ...). An L1 gRPC error that is
// logged can still name the address gRPC dialled (a host and port) or the host name it
// looked up, as AGENTS.md allows.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle"
	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle/indexer"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"

	"github.com/Jagtech-Services/go-tari-ootle-explorer/internal/burnclaim"
	"github.com/Jagtech-Services/go-tari-ootle-explorer/internal/config"
	"github.com/Jagtech-Services/go-tari-ootle-explorer/internal/db"
	"github.com/Jagtech-Services/go-tari-ootle-explorer/internal/netcheck"
)

func main() {
	configFile := flag.String("config", "", "Path to a TOML config file (env: TARI_OOTLE_EXPLORER_CONFIG_FILE)")
	network := flag.String("network", "", "Network name to run against, e.g. esmeralda (env: TARI_OOTLE_EXPLORER_NETWORK; default: localnet)")
	ootleNetwork := flag.String("ootle-network", "", "Ootle network the indexer must serve, e.g. esmeralda (env: TARI_OOTLE_EXPLORER_OOTLE_NETWORK; default: the -network name, which must then be an Ootle network name)")
	postgresDSN := flag.String("postgres-dsn", "", "Postgres connection string (env: TARI_OOTLE_EXPLORER_POSTGRES_DSN)")
	indexerURL := flag.String("indexer-rest-base-url", "", "tari_indexer REST base URL for the active network (env: TARI_OOTLE_EXPLORER_INDEXER_REST_BASE_URL)")
	l1Hosts := flag.String("l1-base-node-grpc-hosts", "", "Comma-separated L1 base-node GRPC host:port(s) for the active network (env: TARI_OOTLE_EXPLORER_L1_BASE_NODE_GRPC_HOSTS)")
	l1TLS := flag.Bool("l1-tls", false, "Dial the L1 base-node GRPC host(s) over TLS - required for public TLS-terminated endpoints (e.g. grpc.esmeralda.tari.com:443, confirmed live during this dispatch), NOT for a typical local-dev base node's plaintext GRPC")
	confirmationLag := flag.Uint64("confirmation-lag", 0, "Override the Ootle network's base_layer_confirmations consensus constant (0 = look it up for the Ootle network in internal/burnclaim.KnownBaseLayerConfirmations)")
	extraStuckBlocks := flag.Uint64("extra-stuck-blocks", burnclaim.DefaultExtraStuckBlocks, "L1 blocks a pending burn may sit past the real confirmation lag before it's flagged 'stuck'")
	acceptUnverified := flag.Bool("accept-unverified-claims", false, "Mark a burn claimed when the indexer serves its claim tombstone without having verified it against the committee (an indexer with verify_substate_proofs off never verifies); by default such a burn stays as it is")
	mode := flag.String("mode", "follow", `Mode: "scan" (one-shot walk of -from-height..-to-height) or "follow" (keeps polling)`)
	fromHeight := flag.Uint64("from-height", 0, `-mode=scan: first L1 height to scan (inclusive, required)`)
	toHeight := flag.Uint64("to-height", 0, `-mode=scan: last L1 height to scan (inclusive, required)`)
	startHeight := flag.Uint64("start-height", 0, `-mode=follow: first L1 height to scan (inclusive; 0 = start near the current tip - see internal/burnclaim.Tracker.Follow's doc comment)`)
	pollInterval := flag.Duration("poll-interval", 30*time.Second, "Follow mode: how often to re-scan/re-check/re-detect-stuck")
	reorgWindow := flag.Uint64("reorg-window", burnclaim.DefaultReorgWindow, "Follow mode: L1 heights below the highest scanned that every tick scans again, so a burn in a block a reorg replaced is recorded (0 = only new heights; a deeper reorg needs -mode=scan over its range)")
	l1CallTimeout := flag.Duration("l1-call-timeout", burnclaim.DefaultL1CallTimeout, "How long one L1 host gets to answer GetTipInfo, or the GetVersion of its network check, before it counts as failed and the next host is asked")
	l1BlocksTimeout := flag.Duration("l1-blocks-timeout", burnclaim.DefaultL1BlocksTimeout, fmt.Sprintf("How long one L1 host gets to send one GetBlocks batch of up to %d blocks before it counts as failed and the next host is asked", burnclaim.ScanBatchSize))
	dryRun := flag.Bool("dry-run", false, "Scan/check/detect against the real L1+indexer but log what would be upserted, without connecting to or writing into Postgres")
	flag.Parse()

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	cfg, err := config.Load(config.Flags{
		ConfigFile:          *configFile,
		Network:             *network,
		PostgresDSN:         *postgresDSN,
		IndexerRESTBaseURL:  *indexerURL,
		L1BaseNodeGRPCHosts: *l1Hosts,
		OotleNetwork:        *ootleNetwork,
	})
	if err != nil {
		log.Fatalf("burnclaim: %v", err)
	}
	ootleNet, err := cfg.ResolveOotleNetwork()
	if err != nil {
		log.Fatalf("burnclaim: %v", err)
	}

	switch *mode {
	case "scan":
		if *fromHeight == 0 || *toHeight == 0 {
			log.Fatalf("burnclaim: -mode=scan requires both -from-height and -to-height")
		}
	case "follow":
	default:
		log.Fatalf("burnclaim: unknown -mode %q (want \"scan\" or \"follow\")", *mode)
	}

	if err := checkL1Timeouts(*l1CallTimeout, *l1BlocksTimeout); err != nil {
		log.Fatalf("burnclaim: %v", err)
	}

	// The lag is the Ootle network's: the network check below verifies that the
	// indexer serves that network before anything uses the lag.
	lag, err := resolveConfirmationLag(ootleNet, *confirmationLag)
	if err != nil {
		log.Fatalf("burnclaim: %v", err)
	}

	idx, err := indexer.New(cfg.Network.IndexerRESTBaseURL, indexer.WithDefaultTimeout(burnclaim.IndexerTimeout))
	if err != nil {
		log.Fatalf("burnclaim: indexer: %v", err) // the library's errors never carry the URL
	}
	check := &netcheck.Check{Indexer: idx, Network: ootleNet, Name: "burnclaim", RecheckEvery: 10}

	run := settings{
		mode:                   *mode,
		ootleNetwork:           ootleNet,
		confirmationLag:        lag,
		extraStuckBlocks:       *extraStuckBlocks,
		fromHeight:             *fromHeight,
		toHeight:               *toHeight,
		startHeight:            *startHeight,
		pollInterval:           *pollInterval,
		reorgWindow:            *reorgWindow,
		dryRun:                 *dryRun,
		acceptUnverifiedClaims: *acceptUnverified,
	}
	log.Print(banner(cfg, run))

	var info *indexer.GetIndexerInfoResponse
	if *mode == "scan" {
		info, err = check.Once(ctx)
	} else {
		info, err = check.Wait(ctx, *pollInterval)
	}
	if err != nil {
		if ctx.Err() != nil {
			log.Printf("burnclaim: shutting down")
			return
		}
		log.Fatalf("burnclaim: %v", err)
	}
	if line := proofWarning(info, *acceptUnverified); line != "" {
		log.Print(line)
	}

	var dialOpts []grpc.DialOption
	if *l1TLS {
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(credentials.NewTLS(nil)))
	}
	l1, err := burnclaim.NewGRPCClient(cfg.Network.L1BaseNodeGRPCHosts, ootleNet, dialOpts...)
	if err != nil {
		log.Fatalf("burnclaim: %v", err)
	}
	defer func() { _ = l1.Close() }()
	l1.CallTimeout = *l1CallTimeout
	l1.BlocksTimeout = *l1BlocksTimeout
	confirmed, err := l1.CheckNetwork(ctx)
	if ctx.Err() != nil {
		log.Printf("burnclaim: shutting down")
		return
	}
	if line, fatal := l1CheckLine(confirmed, len(cfg.Network.L1BaseNodeGRPCHosts), ootleNet, err); fatal {
		log.Fatal(line)
	} else {
		log.Print(line)
	}

	var store burnclaim.Store
	if *dryRun {
		store = dryRunStore{}
	} else {
		database, err := db.Connect(ctx, cfg.PostgresDSN)
		if err != nil {
			log.Fatalf("burnclaim: %v", err)
		}
		defer database.Close()

		if err := database.Migrate(ctx); err != nil {
			log.Fatalf("burnclaim: migrate: %v", err)
		}
		store = database
	}

	tracker := burnclaim.New(l1, idx, store, lag, *extraStuckBlocks)
	tracker.AcceptUnverifiedClaims = *acceptUnverified
	tracker.ReorgWindow = *reorgWindow

	switch *mode {
	case "scan":
		found, err := tracker.Scan(ctx, *fromHeight, *toHeight)
		if err != nil {
			log.Fatalf("burnclaim: scan found %d burn(s), then failed: %v", found, err)
		}
		log.Printf("burnclaim: scan complete: %d burn(s) found in range", found)
	case "follow":
		tracker.Gate = check
		if err := tracker.Follow(ctx, *pollInterval, *startHeight); err != nil && ctx.Err() == nil {
			log.Fatalf("burnclaim: follow stopped: %v", err)
		}
		log.Printf("burnclaim: shutting down")
	}
}

// l1CheckLine describes the result of GRPCClient.CheckNetwork over hosts L1 hosts,
// and reports whether it must stop burnclaim: a host of another network does; a host
// that could not be asked does not, since the client asks it again before using it.
func l1CheckLine(confirmed, hosts int, network ootle.Network, err error) (string, bool) {
	switch {
	case errors.Is(err, burnclaim.ErrWrongNetwork):
		return err.Error(), true
	case err != nil:
		return fmt.Sprintf("burnclaim: %d of %d L1 host(s) confirmed on network %s; the others "+
			"are asked again before their first use: %v", confirmed, hosts, network, err), false
	default:
		return fmt.Sprintf("burnclaim: %d L1 host(s) confirmed on network %s", confirmed, network), false
	}
}

// checkL1Timeouts rejects an -l1-call-timeout or -l1-blocks-timeout that is not
// positive, which the L1 client would otherwise read as "use the default".
func checkL1Timeouts(call, blocks time.Duration) error {
	if call <= 0 {
		return fmt.Errorf("-l1-call-timeout must be positive, not %s", call)
	}
	if blocks <= 0 {
		return fmt.Errorf("-l1-blocks-timeout must be positive, not %s", blocks)
	}
	return nil
}

// errNoKnownLag is resolveConfirmationLag's error for a network without a known lag.
var errNoKnownLag = errors.New("no known base_layer_confirmations constant")

// resolveConfirmationLag returns override when it is set, else the network's
// base_layer_confirmations constant from burnclaim.KnownBaseLayerConfirmations. It
// never guesses one.
func resolveConfirmationLag(network ootle.Network, override uint64) (uint64, error) {
	if override != 0 {
		return override, nil
	}
	lag, ok := burnclaim.KnownBaseLayerConfirmations[network]
	if !ok {
		return 0, fmt.Errorf("%w for Ootle network %s; set -confirmation-lag", errNoKnownLag, network)
	}
	return lag, nil
}

// settings are the values burnclaim runs with that its banner reports.
type settings struct {
	mode                   string
	ootleNetwork           ootle.Network
	confirmationLag        uint64
	extraStuckBlocks       uint64
	fromHeight, toHeight   uint64
	startHeight            uint64
	pollInterval           time.Duration
	reorgWindow            uint64
	dryRun                 bool
	acceptUnverifiedClaims bool
}

// banner is the line burnclaim logs when it starts. It names the configured network
// and counts the L1 hosts, but never quotes the indexer URL, an L1 host or the DSN.
func banner(cfg *config.Config, s settings) string {
	var b strings.Builder
	fmt.Fprintf(&b, "burnclaim: network %q, Ootle network %s, %d L1 base node host(s)",
		cfg.ActiveNetwork, s.ootleNetwork, len(cfg.Network.L1BaseNodeGRPCHosts))
	switch s.mode {
	case "scan":
		fmt.Fprintf(&b, "; scanning L1 heights [%d,%d] once", s.fromHeight, s.toHeight)
	default:
		start := "near the current tip"
		if s.startHeight != 0 {
			start = fmt.Sprintf("at L1 height %d", s.startHeight)
		}
		fmt.Fprintf(&b, "; following from %s every %s", start, s.pollInterval)
		if s.reorgWindow > 0 {
			fmt.Fprintf(&b, ", scanning the last %d L1 height(s) again each time for reorgs", s.reorgWindow)
		} else {
			b.WriteString(", without scanning any height again for reorgs (-reorg-window 0)")
		}
	}
	fmt.Fprintf(&b, "; stuck after confirmation lag %d + extra %d = %d blocks",
		s.confirmationLag, s.extraStuckBlocks, burnclaim.StuckThreshold(s.confirmationLag, s.extraStuckBlocks))
	if s.acceptUnverifiedClaims {
		b.WriteString("; accepting claims the indexer did not verify")
	}
	if s.dryRun {
		b.WriteString("; dry run: Postgres is not used")
	}
	return b.String()
}

// proofWarning returns the warning to log when the indexer does not verify substate
// proofs, or "" when it does. Such an indexer serves every claim tombstone it finds
// unverified, so without -accept-unverified-claims no burn is marked claimed, and a
// burn already marked stuck stays stuck once it is claimed. Burns are still marked
// stuck: the indexer reports a claim tombstone absent only when more than f members of
// the committee agree, whether or not it verifies proofs.
func proofWarning(info *indexer.GetIndexerInfoResponse, acceptUnverified bool) string {
	if info == nil || info.VerifySubstateProofs {
		return ""
	}
	if acceptUnverified {
		return "burnclaim: warning: the indexer does not verify substate proofs (verify_substate_proofs is off); " +
			"claims are recorded on its word alone (-accept-unverified-claims)"
	}
	return "burnclaim: warning: the indexer does not verify substate proofs (verify_substate_proofs is off), " +
		"so it serves every claim tombstone it finds unverified: no burn will be marked claimed, and a burn " +
		"already marked stuck stays stuck once it is claimed. Burns whose claim tombstone the indexer reports " +
		"absent are still marked stuck once overdue, since it reports that only when more than f committee " +
		"members agree. Point burnclaim at an indexer that verifies proofs, or run with -accept-unverified-claims"
}

// dryRunStore is a burnclaim.Store that logs what it would have upserted instead of
// actually writing anywhere - backs the -dry-run flag, for live-fetch verification
// against real L1/indexer endpoints when no Postgres connection is available/desired,
// matching cmd/explorer and cmd/vnhealth's own -dry-run convention. ListBurnClaimsByStatus
// always returns empty here - dry-run mode never has any real 'pending' rows to check
// claims/stuck-detect against, since nothing was ever actually inserted; a dry run
// therefore only exercises the L1 scan itself, not CheckClaims/DetectStuck.
type dryRunStore struct{}

func (dryRunStore) InsertPendingBurnClaim(_ context.Context, b db.BurnClaim) error {
	log.Printf("burnclaim: dry-run: would insert pending burn %s (commitment=%s burn_height=%d)",
		b.L1BurnTxHash, b.Commitment, b.BurnHeight)
	return nil
}

// MovePendingBurnClaim moves nothing: a dry run records no burn, so it has no
// conflicting row to move.
func (dryRunStore) MovePendingBurnClaim(_ context.Context, from, to db.BurnClaim) (bool, error) {
	log.Printf("burnclaim: dry-run: would move pending burn %s at L1 height %d to burn kernel %s at height %d",
		from.L1BurnTxHash, from.BurnHeight, to.L1BurnTxHash, to.BurnHeight)
	return false, nil
}

func (dryRunStore) ListBurnClaimsByStatus(_ context.Context, _ string) ([]db.BurnClaim, error) {
	return nil, nil
}

func (dryRunStore) MarkBurnClaimed(_ context.Context, commitment string, claimedAt time.Time) error {
	log.Printf("burnclaim: dry-run: would mark claimed commitment=%s claimed_at=%s", commitment, claimedAt)
	return nil
}

func (dryRunStore) MarkBurnStuck(_ context.Context, l1BurnTxHash string) error {
	log.Printf("burnclaim: dry-run: would mark stuck %s", l1BurnTxHash)
	return nil
}
