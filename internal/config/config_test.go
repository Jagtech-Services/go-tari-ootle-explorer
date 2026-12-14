package config

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle"
)

// TestLoad_DefaultsToLocalDevLocalnet covers the "no flag, no env, no config file"
// path: everything falls back to this package's documented local-dev defaults.
func TestLoad_DefaultsToLocalDevLocalnet(t *testing.T) {
	cfg, err := Load(Flags{})
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}

	if cfg.ActiveNetwork != DefaultNetworkName {
		t.Errorf("ActiveNetwork = %q, want %q", cfg.ActiveNetwork, DefaultNetworkName)
	}
	if cfg.PostgresDSN != DefaultPostgresDSN {
		t.Errorf("PostgresDSN = %q, want %q", cfg.PostgresDSN, DefaultPostgresDSN)
	}
	if cfg.HTTPListenAddr != DefaultHTTPListenAddr {
		t.Errorf("HTTPListenAddr = %q, want %q", cfg.HTTPListenAddr, DefaultHTTPListenAddr)
	}
	if cfg.Network.IndexerRESTBaseURL != DefaultLocalnetIndexerRESTBaseURL {
		t.Errorf("IndexerRESTBaseURL = %q, want %q", cfg.Network.IndexerRESTBaseURL, DefaultLocalnetIndexerRESTBaseURL)
	}
	if want := []string{DefaultLocalnetValidatorJSONRPCURL}; !reflect.DeepEqual(cfg.Network.ValidatorJSONRPCURLs, want) {
		t.Errorf("ValidatorJSONRPCURLs = %v, want %v", cfg.Network.ValidatorJSONRPCURLs, want)
	}
	if want := []string{DefaultLocalnetL1BaseNodeGRPCHost}; !reflect.DeepEqual(cfg.Network.L1BaseNodeGRPCHosts, want) {
		t.Errorf("L1BaseNodeGRPCHosts = %v, want %v", cfg.Network.L1BaseNodeGRPCHosts, want)
	}
	if cfg.Network.MetadataServerURL != "" {
		t.Errorf("MetadataServerURL = %q, want \"\" (no hardcoded local-dev default - see AGENTS.md's standing rule)", cfg.Network.MetadataServerURL)
	}
}

// TestLoad_PrecedenceFlagOverEnvOverFileOverDefault is requirement (a): for a single
// field (PostgresDSN), verify each precedence step in isolation by adding one more
// override source at a time and checking the winner shifts each time.
func TestLoad_PrecedenceFlagOverEnvOverFileOverDefault(t *testing.T) {
	fileDSN := "postgres://file-user:file-pass@file-host:5432/file_db?sslmode=disable"
	envDSN := "postgres://env-user:env-pass@env-host:5432/env_db?sslmode=disable"
	flagDSN := "postgres://flag-user:flag-pass@flag-host:5432/flag_db?sslmode=disable"

	configFile := writeTempConfig(t, `
active_network = "localnet"
postgres_dsn = "`+fileDSN+`"

[networks.localnet]
indexer_rest_base_url = "http://127.0.0.1:18300"
`)

	// Step 1: nothing but the config file set -> file value wins over the default.
	cfg, err := Load(Flags{ConfigFile: configFile})
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.PostgresDSN != fileDSN {
		t.Fatalf("step 1: PostgresDSN = %q, want file value %q", cfg.PostgresDSN, fileDSN)
	}

	// Step 2: env var set alongside the file -> env wins over file.
	t.Setenv(envPostgresDSN, envDSN)
	cfg, err = Load(Flags{ConfigFile: configFile})
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.PostgresDSN != envDSN {
		t.Fatalf("step 2: PostgresDSN = %q, want env value %q", cfg.PostgresDSN, envDSN)
	}

	// Step 3: flag set alongside both -> flag wins over env (and file).
	cfg, err = Load(Flags{ConfigFile: configFile, PostgresDSN: flagDSN})
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.PostgresDSN != flagDSN {
		t.Fatalf("step 3: PostgresDSN = %q, want flag value %q", cfg.PostgresDSN, flagDSN)
	}
}

// TestLoad_MultiNetworkFixtureResolvesRequestedNetwork is requirement (b): loading a
// real multi-network TOML fixture resolves the right network's fields when
// -network=<name> is set, for each of the fixture's networks in turn.
func TestLoad_MultiNetworkFixtureResolvesRequestedNetwork(t *testing.T) {
	fixture := filepath.Join("testdata", "multi_network.toml")

	t.Run("esmeralda", func(t *testing.T) {
		cfg, err := Load(Flags{ConfigFile: fixture, Network: "esmeralda"})
		if err != nil {
			t.Fatalf("Load() error = %v", err)
		}
		if cfg.ActiveNetwork != "esmeralda" {
			t.Errorf("ActiveNetwork = %q, want %q", cfg.ActiveNetwork, "esmeralda")
		}
		if want := "https://esmeralda.indexer.example:18300"; cfg.Network.IndexerRESTBaseURL != want {
			t.Errorf("IndexerRESTBaseURL = %q, want %q", cfg.Network.IndexerRESTBaseURL, want)
		}
		wantVNs := []string{"https://esmeralda.vn1.example:18200/json_rpc", "https://esmeralda.vn2.example:18200/json_rpc"}
		if !reflect.DeepEqual(cfg.Network.ValidatorJSONRPCURLs, wantVNs) {
			t.Errorf("ValidatorJSONRPCURLs = %v, want %v", cfg.Network.ValidatorJSONRPCURLs, wantVNs)
		}
		wantHosts := []string{"esmeralda.basenode1.example:18142", "esmeralda.basenode2.example:18142"}
		if !reflect.DeepEqual(cfg.Network.L1BaseNodeGRPCHosts, wantHosts) {
			t.Errorf("L1BaseNodeGRPCHosts = %v, want %v", cfg.Network.L1BaseNodeGRPCHosts, wantHosts)
		}
		if want := "https://esmeralda.metadata.example/community-templates"; cfg.Network.MetadataServerURL != want {
			t.Errorf("MetadataServerURL = %q, want %q", cfg.Network.MetadataServerURL, want)
		}
		// Global fields still come from the file's top level, unaffected by which
		// network was requested.
		if want := ":9090"; cfg.HTTPListenAddr != want {
			t.Errorf("HTTPListenAddr = %q, want %q", cfg.HTTPListenAddr, want)
		}
	})

	t.Run("localnet", func(t *testing.T) {
		cfg, err := Load(Flags{ConfigFile: fixture, Network: "localnet"})
		if err != nil {
			t.Fatalf("Load() error = %v", err)
		}
		if cfg.ActiveNetwork != "localnet" {
			t.Errorf("ActiveNetwork = %q, want %q", cfg.ActiveNetwork, "localnet")
		}
		if want := "http://127.0.0.1:18300"; cfg.Network.IndexerRESTBaseURL != want {
			t.Errorf("IndexerRESTBaseURL = %q, want %q", cfg.Network.IndexerRESTBaseURL, want)
		}
		wantVNs := []string{"http://127.0.0.1:18200/json_rpc"}
		if !reflect.DeepEqual(cfg.Network.ValidatorJSONRPCURLs, wantVNs) {
			t.Errorf("ValidatorJSONRPCURLs = %v, want %v", cfg.Network.ValidatorJSONRPCURLs, wantVNs)
		}
		if want := "http://127.0.0.1:18500/community-templates"; cfg.Network.MetadataServerURL != want {
			t.Errorf("MetadataServerURL = %q, want %q", cfg.Network.MetadataServerURL, want)
		}
	})

	t.Run("file active_network used when no -network flag given", func(t *testing.T) {
		// The fixture's own active_network is "esmeralda" - confirm that's honored
		// absent an explicit override.
		cfg, err := Load(Flags{ConfigFile: fixture})
		if err != nil {
			t.Fatalf("Load() error = %v", err)
		}
		if cfg.ActiveNetwork != "esmeralda" {
			t.Errorf("ActiveNetwork = %q, want %q (from file's active_network)", cfg.ActiveNetwork, "esmeralda")
		}
	})
}

// TestLoad_UnknownNetworkFailsLoudly is requirement (c): a config file with an unknown
// network name referenced by -network fails loudly, not silently defaulting to
// localnet or to whatever the file's active_network says.
func TestLoad_UnknownNetworkFailsLoudly(t *testing.T) {
	fixture := filepath.Join("testdata", "multi_network.toml")

	_, err := Load(Flags{ConfigFile: fixture, Network: "does-not-exist"})
	if err == nil {
		t.Fatal("Load() error = nil, want an error for an unknown network name")
	}

	const wantSubstr = `network "does-not-exist" not found in config file`
	if got := err.Error(); !strings.Contains(got, wantSubstr) {
		t.Errorf("Load() error = %q, want it to contain %q", got, wantSubstr)
	}
}

// TestLoad_PerFieldOverridesOnTopOfFileNetwork checks that a single field override
// (flag or env) layers on top of an otherwise file-resolved NetworkConfig, rather than
// requiring every field to come from the same source.
func TestLoad_PerFieldOverridesOnTopOfFileNetwork(t *testing.T) {
	fixture := filepath.Join("testdata", "multi_network.toml")

	cfg, err := Load(Flags{
		ConfigFile:         fixture,
		Network:            "localnet",
		IndexerRESTBaseURL: "http://overridden.example:18300",
	})
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if want := "http://overridden.example:18300"; cfg.Network.IndexerRESTBaseURL != want {
		t.Errorf("IndexerRESTBaseURL = %q, want %q", cfg.Network.IndexerRESTBaseURL, want)
	}
	// The rest of localnet's NetworkConfig should be untouched by the override.
	wantVNs := []string{"http://127.0.0.1:18200/json_rpc"}
	if !reflect.DeepEqual(cfg.Network.ValidatorJSONRPCURLs, wantVNs) {
		t.Errorf("ValidatorJSONRPCURLs = %v, want %v", cfg.Network.ValidatorJSONRPCURLs, wantVNs)
	}
}

// clearEnv blanks every env var Load reads, so a test sees only the sources it sets
// itself (an empty env var counts as unset).
func clearEnv(t *testing.T) {
	t.Helper()
	for _, name := range []string{
		envConfigFile, envNetwork, envPostgresDSN, envHTTPListenAddr, envIndexerRESTBaseURL,
		envValidatorJSONRPCURLs, envL1BaseNodeGRPCHosts, envMetadataServerURL, envOotleNetwork,
	} {
		t.Setenv(name, "")
	}
}

// TestLoad_OotleNetworkPrecedence checks the Ootle network's precedence one source at a
// time: the network's own name, then the file's ootle_network key, then the env var,
// then the flag, each added on top of the ones below it.
func TestLoad_OotleNetworkPrecedence(t *testing.T) {
	clearEnv(t)
	configFile := writeTempConfig(t, `
active_network = "testnet"

[networks.esmeralda]
indexer_rest_base_url = "http://127.0.0.1:18300"

[networks.testnet]
indexer_rest_base_url = "http://127.0.0.1:18300"
ootle_network = "igor"
`)

	// Step 1: no setting anywhere -> the network's own name.
	cfg, err := Load(Flags{ConfigFile: configFile, Network: "esmeralda"})
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.Network.OotleNetwork != "" {
		t.Fatalf("step 1: OotleNetwork = %q, want \"\" (nothing set)", cfg.Network.OotleNetwork)
	}
	assertOotleNetwork(t, "step 1 (network name)", cfg, ootle.Esmeralda)

	// Step 2: the file's ootle_network key.
	cfg, err = Load(Flags{ConfigFile: configFile})
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.Network.OotleNetwork != "igor" {
		t.Fatalf("step 2: OotleNetwork = %q, want the file's \"igor\"", cfg.Network.OotleNetwork)
	}
	assertOotleNetwork(t, "step 2 (file)", cfg, ootle.Igor)

	// Step 3: the env var wins over the file.
	t.Setenv(envOotleNetwork, "nextnet")
	cfg, err = Load(Flags{ConfigFile: configFile})
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.Network.OotleNetwork != "nextnet" {
		t.Fatalf("step 3: OotleNetwork = %q, want the env var's \"nextnet\"", cfg.Network.OotleNetwork)
	}
	assertOotleNetwork(t, "step 3 (env)", cfg, ootle.NextNet)

	// Step 4: the flag wins over the env var (and the file).
	cfg, err = Load(Flags{ConfigFile: configFile, OotleNetwork: "stagenet"})
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.Network.OotleNetwork != "stagenet" {
		t.Fatalf("step 4: OotleNetwork = %q, want the flag's \"stagenet\"", cfg.Network.OotleNetwork)
	}
	assertOotleNetwork(t, "step 4 (flag)", cfg, ootle.StageNet)
}

// TestLoad_OotleNetworkKeptThroughRebuild sets every NetworkConfig field in a config
// file and checks that Load returns all of them. Load rebuilds NetworkConfig field by
// field, so a field it does not copy (ootle_network, or any field added later) would
// otherwise be dropped without a word.
func TestLoad_OotleNetworkKeptThroughRebuild(t *testing.T) {
	clearEnv(t)
	var want NetworkConfig
	var file strings.Builder
	file.WriteString("active_network = \"rebuild\"\n\n[networks.rebuild]\n")
	wantValue := reflect.ValueOf(&want).Elem()
	for i := 0; i < wantValue.NumField(); i++ {
		field := wantValue.Type().Field(i)
		key := field.Tag.Get("toml")
		if key == "" {
			t.Fatalf("NetworkConfig.%s has no toml key", field.Name)
		}
		switch {
		case field.Type.Kind() == reflect.String:
			v := "value-of-" + key
			wantValue.Field(i).SetString(v)
			fmt.Fprintf(&file, "%s = %q\n", key, v)
		case field.Type == reflect.TypeOf([]string(nil)):
			v := []string{"first-" + key, "second-" + key}
			wantValue.Field(i).Set(reflect.ValueOf(v))
			fmt.Fprintf(&file, "%s = [%q, %q]\n", key, v[0], v[1])
		default:
			t.Fatalf("NetworkConfig.%s is a %s, which this test cannot set yet: extend it", field.Name, field.Type)
		}
	}

	cfg, err := Load(Flags{ConfigFile: writeTempConfig(t, file.String())})
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if !reflect.DeepEqual(cfg.Network, want) {
		t.Errorf("Load() dropped or changed a NetworkConfig field:\n got  %+v\n want %+v", cfg.Network, want)
	}
	if cfg.Network.OotleNetwork != "value-of-ootle_network" {
		t.Errorf("OotleNetwork = %q, want the file's value", cfg.Network.OotleNetwork)
	}
}

// TestLoad_OotleNetworkKey reads the testdata fixture's per-network ootle_network key:
// the "testnet" table sets it, the "esmeralda" table relies on its own name.
func TestLoad_OotleNetworkKey(t *testing.T) {
	clearEnv(t)
	fixture := filepath.Join("testdata", "multi_network.toml")

	cfg, err := Load(Flags{ConfigFile: fixture, Network: "testnet"})
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.Network.OotleNetwork != "igor" {
		t.Errorf("testnet: OotleNetwork = %q, want \"igor\"", cfg.Network.OotleNetwork)
	}
	if want := "https://testnet.indexer.example:18300"; cfg.Network.IndexerRESTBaseURL != want {
		t.Errorf("testnet: IndexerRESTBaseURL = %q, want %q", cfg.Network.IndexerRESTBaseURL, want)
	}
	assertOotleNetwork(t, "testnet", cfg, ootle.Igor)

	cfg, err = Load(Flags{ConfigFile: fixture, Network: "esmeralda"})
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.Network.OotleNetwork != "" {
		t.Errorf("esmeralda: OotleNetwork = %q, want \"\" (its table has no ootle_network)", cfg.Network.OotleNetwork)
	}
	assertOotleNetwork(t, "esmeralda", cfg, ootle.Esmeralda)
}

// TestResolveOotleNetwork_FromNetworkName covers the fallback to the active network's
// own name, parsed as upstream's Network::from_str does (any case, "esme" alias), and
// the local-dev default.
func TestResolveOotleNetwork_FromNetworkName(t *testing.T) {
	for _, tc := range []struct {
		name string
		want ootle.Network
	}{
		{"mainnet", ootle.MainNet},
		{"stagenet", ootle.StageNet},
		{"nextnet", ootle.NextNet},
		{"localnet", ootle.LocalNet},
		{"igor", ootle.Igor},
		{"esmeralda", ootle.Esmeralda},
		{"esme", ootle.Esmeralda},
		{"Esmeralda", ootle.Esmeralda},
	} {
		assertOotleNetwork(t, tc.name, &Config{ActiveNetwork: tc.name}, tc.want)
	}

	clearEnv(t)
	cfg, err := Load(Flags{})
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	assertOotleNetwork(t, "local-dev default", cfg, ootle.LocalNet)
}

// TestResolveOotleNetwork_UnknownNameWithoutSettingFails is D5's fail-closed rule: a
// network named something ootle.ParseNetwork does not know, with no Ootle network set,
// is refused. The error names the three ways to set it, and none of the configured
// URLs, hosts or the DSN (flags-only deployments have no file to point at).
func TestResolveOotleNetwork_UnknownNameWithoutSettingFails(t *testing.T) {
	clearEnv(t)
	cfg, err := Load(Flags{
		Network:              "testnet",
		PostgresDSN:          "postgres://dbuser:dbs3cret@db.example:5432/explorer",
		IndexerRESTBaseURL:   "https://alice:s3cret@indexer.example:18300/base?token=t0k",
		ValidatorJSONRPCURLs: "https://bob:hunter2@vn.example:18200/json_rpc",
		L1BaseNodeGRPCHosts:  "basenode.example:18142",
	})
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}

	got, err := cfg.ResolveOotleNetwork()
	if err == nil {
		t.Fatalf("ResolveOotleNetwork() = %v, nil; want an error for network \"testnet\" with no Ootle network set", got)
	}
	msg := err.Error()
	for _, want := range []string{`network "testnet"`, "-ootle-network", envOotleNetwork, "ootle_network", "esmeralda"} {
		if !strings.Contains(msg, want) {
			t.Errorf("error %q does not contain %q", msg, want)
		}
	}
	for _, secret := range []string{"alice", "s3cret", "t0k", "indexer.example", "bob", "hunter2", "vn.example", "basenode.example", "dbuser", "dbs3cret", "db.example", "://"} {
		if strings.Contains(msg, secret) {
			t.Errorf("error %q contains %q", msg, secret)
		}
	}
}

// TestResolveOotleNetwork_SettingForUnknownName is what the setting is for: a network
// called "testnet" (no Ootle network name) whose Ootle network is igor, set by flag
// alone, as a flags-only deployment would.
func TestResolveOotleNetwork_SettingForUnknownName(t *testing.T) {
	clearEnv(t)
	cfg, err := Load(Flags{Network: "testnet", OotleNetwork: "IGOR"})
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	assertOotleNetwork(t, "testnet with -ootle-network=IGOR", cfg, ootle.Igor)
}

// TestResolveOotleNetwork_InvalidSettingFails refuses a setting that is not a network
// name, and quotes it only when it reads as a plain name: a URL pasted into the
// setting must not reach the error.
func TestResolveOotleNetwork_InvalidSettingFails(t *testing.T) {
	for _, tc := range []struct {
		setting   string
		wantQuote bool
	}{
		{"esmerald", true},
		{"testnet", true},
		{"https://alice:s3cret@indexer.example/?token=t0k", false},
		{" esmeralda", false},
	} {
		cfg := &Config{ActiveNetwork: "testnet", Network: NetworkConfig{OotleNetwork: tc.setting}}
		got, err := cfg.ResolveOotleNetwork()
		if err == nil {
			t.Errorf("setting %q: ResolveOotleNetwork() = %v, nil; want an error", tc.setting, got)
			continue
		}
		msg := err.Error()
		for _, want := range []string{"-ootle-network", envOotleNetwork, "ootle_network", "mainnet, stagenet, nextnet, localnet, igor, esmeralda"} {
			if !strings.Contains(msg, want) {
				t.Errorf("setting %q: error %q does not contain %q", tc.setting, msg, want)
			}
		}
		if quoted := strings.Contains(msg, fmt.Sprintf("%q", tc.setting)); quoted != tc.wantQuote {
			t.Errorf("setting %q: error %q quotes it = %v, want %v", tc.setting, msg, quoted, tc.wantQuote)
		}
		for _, secret := range []string{"alice", "s3cret", "t0k", "indexer.example"} {
			if strings.Contains(msg, secret) {
				t.Errorf("setting %q: error %q contains %q", tc.setting, msg, secret)
			}
		}
	}
}

// TestResolveOotleNetwork_SettingContradictingNetworkNameFails refuses a setting that
// names another network than the active network's own (Ootle) name, so that one
// network's data is never filed under another's name. A setting that agrees with it
// (in another spelling) is fine.
func TestResolveOotleNetwork_SettingContradictingNetworkNameFails(t *testing.T) {
	cfg := &Config{ActiveNetwork: "esmeralda", Network: NetworkConfig{OotleNetwork: "igor"}}
	got, err := cfg.ResolveOotleNetwork()
	if err == nil {
		t.Fatalf("ResolveOotleNetwork() = %v, nil; want an error (network esmeralda, setting igor)", got)
	}
	for _, want := range []string{`network "esmeralda"`, "says igor", "-ootle-network"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not contain %q", err, want)
		}
	}

	agree := &Config{ActiveNetwork: "esme", Network: NetworkConfig{OotleNetwork: "Esmeralda"}}
	assertOotleNetwork(t, "esme with setting Esmeralda", agree, ootle.Esmeralda)
}

// assertOotleNetwork fails t unless cfg resolves to want.
func assertOotleNetwork(t *testing.T, what string, cfg *Config, want ootle.Network) {
	t.Helper()
	got, err := cfg.ResolveOotleNetwork()
	if err != nil {
		t.Errorf("%s: ResolveOotleNetwork() error = %v, want %s", what, err, want)
		return
	}
	if got != want {
		t.Errorf("%s: ResolveOotleNetwork() = %s, want %s", what, got, want)
	}
}

// writeTempConfig writes contents to a temp TOML file and returns its path.
func writeTempConfig(t *testing.T, contents string) string {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "config.toml")
	if err := os.WriteFile(path, []byte(contents), 0o600); err != nil {
		t.Fatalf("writeTempConfig: %v", err)
	}
	return path
}
