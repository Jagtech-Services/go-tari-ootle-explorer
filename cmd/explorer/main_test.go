package main

import (
	"bytes"
	"context"
	"log"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle"

	"github.com/Jagtech-Services/go-tari-ootle-explorer/internal/config"
	"github.com/Jagtech-Services/go-tari-ootle-explorer/internal/db"
	"github.com/Jagtech-Services/go-tari-ootle-explorer/internal/explorer"
)

var _ explorer.Store = dryRunStore{}

// secretConfig is a configuration whose URL and DSN carry secrets.
func secretConfig() *config.Config {
	return &config.Config{
		ActiveNetwork: "esmeralda",
		PostgresDSN:   "postgres://pguser:pgs3cret@db.internal.example:5432/explorer?sslmode=disable",
		Network: config.NetworkConfig{
			IndexerRESTBaseURL: "https://alice:s3cret@indexer.internal.example:8443/api?token=t0k",
		},
	}
}

func TestBanner_HasNoURL(t *testing.T) {
	forbidden := []string{"s3cret", "t0k", "alice", "pguser", "pgs3cret", "internal.example", "8443", "5432", "://"}
	for _, mode := range []string{"backfill", "follow"} {
		for _, dry := range []bool{false, true} {
			s := settings{mode: mode, ootleNetwork: ootle.Esmeralda, pollInterval: 30 * time.Second, dryRun: dry}
			got := banner(secretConfig(), s)
			for _, f := range forbidden {
				if strings.Contains(got, f) {
					t.Errorf("banner %q contains %q", got, f)
				}
			}
			for _, want := range []string{`explorer: network "esmeralda"`, "Ootle network esmeralda"} {
				if !strings.Contains(got, want) {
					t.Errorf("banner %q lacks %q", got, want)
				}
			}
			if dry != strings.Contains(got, "dry run") {
				t.Errorf("banner %q: dry run named = %v, want %v", got, !dry, dry)
			}
		}
	}
}

func TestBanner_Modes(t *testing.T) {
	cfg := secretConfig()
	if got := banner(cfg, settings{mode: "backfill"}); !strings.HasSuffix(got, "; backfilling once") {
		t.Errorf("backfill banner = %q", got)
	}
	if got := banner(cfg, settings{mode: "follow", pollInterval: time.Minute}); !strings.HasSuffix(got, "; following every 1m0s") {
		t.Errorf("follow banner = %q", got)
	}
}

// TestDryRunStore_RecordsNothing: the dry-run store reports nothing recorded, so a dry
// run never reads history or refuses an indexer as behind, and logs each checkpoint
// it would record.
func TestDryRunStore_RecordsNothing(t *testing.T) {
	var buf bytes.Buffer
	log.SetOutput(&buf)
	t.Cleanup(func() { log.SetOutput(os.Stderr) })

	s := dryRunStore{}
	ctx := context.Background()
	if _, ok, err := s.MaxValidatorEpoch(ctx); ok || err != nil {
		t.Errorf("MaxValidatorEpoch() = %v, %v; want none", ok, err)
	}
	if _, _, ok, err := s.LatestCheckpointEpochsOfShards(ctx, 1, 256); ok || err != nil {
		t.Errorf("LatestCheckpointEpochsOfShards() = %v, %v; want none", ok, err)
	}
	sha := strings.Repeat("ab", 32)
	inserted, recorded, err := s.InsertEpochCheckpoint(ctx, db.EpochCheckpoint{Epoch: 1092, ShardGroupStart: 1, ShardGroupEndInclusive: 128, CheckpointSHA256: sha})
	if !inserted || recorded != sha || err != nil {
		t.Errorf("InsertEpochCheckpoint() = %v, %q, %v; want inserted with its own hash", inserted, recorded, err)
	}
	if want := "would record epoch checkpoint epoch=1092 shard_group=1-128 sha256=" + sha; !strings.Contains(buf.String(), want) {
		t.Errorf("log %q lacks %q", buf.String(), want)
	}
}
