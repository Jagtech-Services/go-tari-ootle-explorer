// Command explorer walks tari_indexer's REST API (the validator roster, the latest
// epoch checkpoint of each shard group, and the template catalogue) through
// go-tari-grpc-lib's indexer client and persists the result into Postgres. Supports
// both a one-shot backfill and a "keep polling" follow mode - see internal/explorer's
// package doc for the Backfill/Follow split.
//
// Before it writes anything the indexer says, explorer checks that the indexer serves
// the configured Ootle network (-ootle-network, else the -network name): once in
// backfill mode, where any failure is fatal, and until it passes in follow mode, which
// then checks again every 10 passes and stops for good on a mismatch
// (internal/netcheck).
//
// Log lines never contain the indexer's URL or the Postgres DSN.
package main

import (
	"context"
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

	"github.com/Jagtech-Services/go-tari-ootle-explorer/internal/config"
	"github.com/Jagtech-Services/go-tari-ootle-explorer/internal/db"
	"github.com/Jagtech-Services/go-tari-ootle-explorer/internal/explorer"
	"github.com/Jagtech-Services/go-tari-ootle-explorer/internal/netcheck"
)

func main() {
	configFile := flag.String("config", "", "Path to a TOML config file (env: TARI_OOTLE_EXPLORER_CONFIG_FILE)")
	network := flag.String("network", "", "Network name to run against, e.g. esmeralda (env: TARI_OOTLE_EXPLORER_NETWORK; default: localnet)")
	ootleNetwork := flag.String("ootle-network", "", "Ootle network the indexer must serve, e.g. esmeralda (env: TARI_OOTLE_EXPLORER_OOTLE_NETWORK; default: the -network name, which must then be an Ootle network name)")
	postgresDSN := flag.String("postgres-dsn", "", "Postgres connection string (env: TARI_OOTLE_EXPLORER_POSTGRES_DSN)")
	indexerURL := flag.String("indexer-rest-base-url", "", "tari_indexer REST base URL for the active network (env: TARI_OOTLE_EXPLORER_INDEXER_REST_BASE_URL)")
	mode := flag.String("mode", "backfill", `Mode: "backfill" (one-shot full sync) or "follow" (keeps polling for new data)`)
	pollInterval := flag.Duration("poll-interval", 30*time.Second, "Follow mode: how often to re-poll validators/checkpoints/catalogue")
	dryRun := flag.Bool("dry-run", false, "Fetch from the indexer and log what would be upserted, without connecting to or writing into Postgres - useful for live-fetch verification when no Postgres is reachable")
	flag.Parse()

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	cfg, err := config.Load(config.Flags{
		ConfigFile:         *configFile,
		Network:            *network,
		PostgresDSN:        *postgresDSN,
		IndexerRESTBaseURL: *indexerURL,
		OotleNetwork:       *ootleNetwork,
	})
	if err != nil {
		log.Fatalf("explorer: %v", err)
	}
	ootleNet, err := cfg.ResolveOotleNetwork()
	if err != nil {
		log.Fatalf("explorer: %v", err)
	}
	switch *mode {
	case "backfill", "follow":
	default:
		log.Fatalf("explorer: unknown -mode %q (want \"backfill\" or \"follow\")", *mode)
	}

	idx, err := indexer.New(cfg.Network.IndexerRESTBaseURL, indexer.WithDefaultTimeout(explorer.IndexerTimeout))
	if err != nil {
		log.Fatalf("explorer: indexer: %v", err) // the library's errors never carry the URL
	}
	check := &netcheck.Check{Indexer: idx, Network: ootleNet, Name: "explorer", RecheckEvery: 10}

	log.Print(banner(cfg, settings{mode: *mode, ootleNetwork: ootleNet, pollInterval: *pollInterval, dryRun: *dryRun}))

	if *mode == "backfill" {
		_, err = check.Once(ctx)
	} else {
		_, err = check.Wait(ctx, *pollInterval)
	}
	if err != nil {
		if ctx.Err() != nil {
			log.Printf("explorer: shutting down")
			return
		}
		log.Fatalf("explorer: %v", err)
	}

	var store explorer.Store
	if *dryRun {
		store = dryRunStore{}
	} else {
		database, err := db.Connect(ctx, cfg.PostgresDSN)
		if err != nil {
			log.Fatalf("explorer: %v", err)
		}
		defer database.Close()

		if err := database.Migrate(ctx); err != nil {
			log.Fatalf("explorer: migrate: %v", err)
		}
		store = database
	}

	ex := explorer.New(idx, store)

	switch *mode {
	case "backfill":
		if err := ex.Backfill(ctx); err != nil {
			log.Fatalf("explorer: backfill incomplete: %v", err)
		}
		log.Printf("explorer: backfill complete")
	case "follow":
		ex.Gate = check
		if err := ex.Follow(ctx, *pollInterval); err != nil && ctx.Err() == nil {
			log.Fatalf("explorer: follow stopped: %v", err)
		}
		log.Printf("explorer: shutting down")
	}
}

// settings are the values explorer runs with that its banner reports.
type settings struct {
	mode         string
	ootleNetwork ootle.Network
	pollInterval time.Duration
	dryRun       bool
}

// banner is the line explorer logs when it starts. It names the configured network
// but never quotes the indexer URL or the DSN.
func banner(cfg *config.Config, s settings) string {
	var b strings.Builder
	fmt.Fprintf(&b, "explorer: network %q, Ootle network %s", cfg.ActiveNetwork, s.ootleNetwork)
	switch s.mode {
	case "backfill":
		b.WriteString("; backfilling once")
	default:
		fmt.Fprintf(&b, "; following every %s", s.pollInterval)
	}
	if s.dryRun {
		b.WriteString("; dry run: Postgres is not used")
	}
	return b.String()
}

// dryRunStore is an explorer.Store that logs what it would have upserted instead of
// actually writing anywhere - backs the -dry-run flag, for live-fetch verification
// against a real indexer when no Postgres connection is available/desired (see
// DISPATCH_BRIEF.md's verification bar). It holds nothing, so it reports no recorded
// validator or checkpoint: a dry run records each shard group's latest checkpoint
// alone, without the history since an earlier one.
type dryRunStore struct{}

func (dryRunStore) UpsertValidator(_ context.Context, v db.Validator) error {
	log.Printf("explorer: dry-run: would upsert validator %s (last_seen_epoch=%d shard=[%d,%d])",
		v.PublicKey, v.LastSeenEpoch, v.ShardGroupStart, v.ShardGroupEndInclusive)
	return nil
}

func (dryRunStore) MaxValidatorEpoch(context.Context) (uint64, bool, error) {
	return 0, false, nil
}

func (dryRunStore) InsertEpochCheckpoint(_ context.Context, c db.EpochCheckpoint) (bool, string, error) {
	setHash := "none"
	if c.NextEpochValidatorSetHash != nil {
		setHash = *c.NextEpochValidatorSetHash
	}
	log.Printf("explorer: dry-run: would record epoch checkpoint epoch=%d shard_group=%d-%d sha256=%s next_epoch_validator_set_hash=%s",
		c.Epoch, c.ShardGroupStart, c.ShardGroupEndInclusive, c.CheckpointSHA256, setHash)
	return true, c.CheckpointSHA256, nil
}

func (dryRunStore) LatestCheckpointEpochsOfShards(context.Context, uint32, uint32) (uint64, uint64, bool, error) {
	return 0, 0, false, nil
}

func (dryRunStore) UpsertTemplateRegistryEntry(_ context.Context, t db.TemplateRegistryEntry) error {
	log.Printf("explorer: dry-run: would upsert template_registry entry %s (%q at_epoch=%d)",
		t.TemplateAddress, t.TemplateName, t.AtEpoch)
	return nil
}
