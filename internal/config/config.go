// Package config resolves this repo's process-wide configuration: the active network
// name, the Postgres DSN, the HTTP listen address, and — per active network — the
// tari_indexer REST base URL, the tari_validator_node JSON-RPC URL(s), and the L1
// base-node GRPC host(s).
//
// This is deliberately network-agnostic (see AGENTS.md's standing rule against
// hardcoded network/endpoint assumptions): every network-specific value is either read
// from a TOML config file's `[networks.<name>]` table (modeled on tari-cli's
// `tari.config.toml` shape, see crates/cli/src/cli/config.rs in tari-project/tari-cli)
// or, for the one documented local-dev fallback network ("localnet"), a default that
// points at the same 127.0.0.1 ports tari_indexer/tari_validator_node/minotari_node
// already bind by default (see the DefaultLocalnet* constants below for exact
// upstream-source citations) — never a real/public network endpoint.
//
// Resolution order for every field is CLI flag > env var > config file > default,
// following go-tari-explorer's internal/config env-var-with-sane-default pattern
// (TARI_EXPLORER_* there, TARI_OOTLE_EXPLORER_* here).
//
// Each network also has an Ootle network (go-tari-grpc-lib's ootle.Network): the
// network its indexer and validator nodes must serve, and whose network byte its L1
// base nodes must report, before anything they say is written.
// Config.ResolveOotleNetwork resolves it, from the same sources in the same order,
// falling back to the active network's own name.
package config

import (
	"fmt"
	"os"
	"sort"
	"strings"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle"
	"github.com/pelletier/go-toml/v2"
)

// DefaultNetworkName is the network selected when nothing else (flag, env var, config
// file) specifies one. It is the only network this package will ever configure without
// an explicit config file, and it always resolves to the local-dev defaults below.
const DefaultNetworkName = "localnet"

// DefaultPostgresDSN points at a local-dev Postgres instance. Override with
// TARI_OOTLE_EXPLORER_POSTGRES_DSN, the -postgres-dsn flag, or a config file's
// top-level postgres_dsn key in production.
const DefaultPostgresDSN = "postgres://tari_ootle_explorer:tari_ootle_explorer@localhost:5432/tari_ootle_explorer?sslmode=disable"

// DefaultHTTPListenAddr is the address cmd/server listens on absent an override.
const DefaultHTTPListenAddr = ":8080"

// DefaultLocalnetIndexerRESTBaseURL matches tari_indexer's own default
// api_listen_address ("127.0.0.1:18300", see IndexerConfig::default in
// applications/tari_indexer/src/config.rs, tari-project/tari-ootle commit d89dc92,
// 2026-09-11) — i.e. this is "point at a tari_indexer started with no config
// overrides on this machine", not an arbitrary made-up port.
const DefaultLocalnetIndexerRESTBaseURL = "http://127.0.0.1:18300"

// DefaultLocalnetValidatorJSONRPCURL matches tari_validator_node's own default
// json_rpc_listener_address ("127.0.0.1:18200", see ApplicationConfig::default in
// applications/tari_validator_node/src/config.rs, same tari-ootle commit as above)
// with the /json_rpc path appended.
const DefaultLocalnetValidatorJSONRPCURL = "http://127.0.0.1:18200/json_rpc"

// DefaultLocalnetL1BaseNodeGRPCHost matches minotari_node's documented default
// base_node_grpc_address ("127.0.0.1:18142" — see e.g.
// common/config/presets/i_indexer.toml and applications/minotari_mcp_common's
// health_monitor.rs test fixtures, tari-project/tari repo) — the same default port
// every other tari-ootle preset config assumes a local L1 base node is reachable on.
const DefaultLocalnetL1BaseNodeGRPCHost = "127.0.0.1:18142"

// Env var names, following go-tari-explorer's TARI_EXPLORER_* convention with this
// repo's own TARI_OOTLE_EXPLORER_ prefix.
const (
	envConfigFile           = "TARI_OOTLE_EXPLORER_CONFIG_FILE"
	envNetwork              = "TARI_OOTLE_EXPLORER_NETWORK"
	envPostgresDSN          = "TARI_OOTLE_EXPLORER_POSTGRES_DSN"
	envHTTPListenAddr       = "TARI_OOTLE_EXPLORER_HTTP_ADDR"
	envIndexerRESTBaseURL   = "TARI_OOTLE_EXPLORER_INDEXER_REST_BASE_URL"
	envValidatorJSONRPCURLs = "TARI_OOTLE_EXPLORER_VALIDATOR_JSONRPC_URLS"
	envL1BaseNodeGRPCHosts  = "TARI_OOTLE_EXPLORER_L1_BASE_NODE_GRPC_HOSTS"
	envMetadataServerURL    = "TARI_OOTLE_EXPLORER_METADATA_SERVER_URL"
	envOotleNetwork         = "TARI_OOTLE_EXPLORER_OOTLE_NETWORK"
)

// NetworkConfig is the set of fields a single network needs: where to reach that
// network's tari_indexer REST API, its tari_validator_node JSON-RPC endpoint(s), and
// its L1 base-node GRPC host(s), and the Ootle network they serve.
type NetworkConfig struct {
	IndexerRESTBaseURL   string   `toml:"indexer_rest_base_url"`
	ValidatorJSONRPCURLs []string `toml:"validator_jsonrpc_urls"`
	L1BaseNodeGRPCHosts  []string `toml:"l1_base_node_grpc_hosts"`

	// MetadataServerURL is the community template-metadata server's base URL for
	// this network (e.g. "https://ootle-templates-esme.tari.com" for esmeralda,
	// confirmed live/reachable this session - see DISPATCH_BRIEF.md). Per that
	// brief and tari-cli's own config (crates/cli/src/project/config.rs's
	// DEFAULT_METADATA_SERVER_URL_ESMERALDA), the configured value already
	// includes the server's own "/community-templates" path prefix -
	// internal/registrymetaclient appends only the "/api/templates/..." route
	// suffix on top of exactly this value, never assumes or re-adds the prefix
	// itself. Empty means "no metadata server configured for this network" - this
	// repo's standing rule is no hardcoded non-local-dev endpoint default, so
	// cmd/registry (the only consumer of this field) fails loudly at startup
	// rather than silently defaulting to a real public endpoint.
	MetadataServerURL string `toml:"metadata_server_url"`

	// OotleNetwork is the Ootle network this network's sources must serve, as
	// configured (-ootle-network, TARI_OOTLE_EXPLORER_OOTLE_NETWORK or this table's
	// ootle_network key): a name ootle.ParseNetwork accepts, or empty to use the
	// network's own name. Read it through Config.ResolveOotleNetwork, which checks it.
	// It is needed only when the network's name is not an Ootle network name, such as
	// a table called "testnet" or "devnet".
	OotleNetwork string `toml:"ootle_network"`
}

// Config is the fully-resolved, ready-to-use configuration: the active network's
// NetworkConfig plus the global (not per-network) fields.
type Config struct {
	ActiveNetwork  string
	PostgresDSN    string
	HTTPListenAddr string
	Network        NetworkConfig
}

// Flags holds every CLI-flag-shaped override this package accepts. Callers (cmd/*
// binaries) populate this from their own flag.FlagSet after parsing; this package
// deliberately doesn't own flag registration, so it stays testable without any actual
// command-line plumbing. ValidatorJSONRPCURLs/L1BaseNodeGRPCHosts are comma-separated
// strings (mirroring go-tari-explorer's ParseHostList convention for the same kind of
// field) rather than []string, since that's the natural shape for a single CLI flag
// value or env var.
type Flags struct {
	ConfigFile           string
	Network              string
	PostgresDSN          string
	HTTPListenAddr       string
	IndexerRESTBaseURL   string
	ValidatorJSONRPCURLs string
	L1BaseNodeGRPCHosts  string
	MetadataServerURL    string
	OotleNetwork         string
}

// fileConfig is the raw shape decoded from a TOML config file, modeled on tari-cli's
// tari.config.toml ([networks.<name>] blocks, see crates/cli/src/cli/config.rs in
// tari-project/tari-cli) — global fields at the top level, per-network fields nested
// under a `networks` table keyed by network name.
type fileConfig struct {
	ActiveNetwork  string                   `toml:"active_network"`
	PostgresDSN    string                   `toml:"postgres_dsn"`
	HTTPListenAddr string                   `toml:"http_listen_addr"`
	Networks       map[string]NetworkConfig `toml:"networks"`
}

// Load resolves a Config from flags, env vars, an optional TOML config file, and this
// package's local-dev defaults, in that precedence order for every field.
//
// A config file is only read if flags.ConfigFile or TARI_OOTLE_EXPLORER_CONFIG_FILE is
// set — there is no implicit default config file path to look up, per AGENTS.md's rule
// against hardcoded/implicit infra assumptions. If a config file IS loaded and defines
// a non-empty `networks` table, the resolved active network must be one of its keys —
// referencing an unknown network (e.g. via -network) fails loudly rather than silently
// falling back to a default, except that DefaultNetworkName ("localnet") always
// resolves via the hardcoded local-dev defaults above when no config file is loaded at
// all.
func Load(flags Flags) (*Config, error) {
	var file fileConfig
	fileLoaded := false

	configPath := firstNonEmpty(flags.ConfigFile, os.Getenv(envConfigFile))
	if configPath != "" {
		raw, err := os.ReadFile(configPath)
		if err != nil {
			return nil, fmt.Errorf("config: read %s: %w", configPath, err)
		}
		if err := toml.Unmarshal(raw, &file); err != nil {
			return nil, fmt.Errorf("config: parse %s: %w", configPath, err)
		}
		fileLoaded = true
	}

	activeNetwork := firstNonEmpty(flags.Network, os.Getenv(envNetwork), file.ActiveNetwork, DefaultNetworkName)
	postgresDSN := firstNonEmpty(flags.PostgresDSN, os.Getenv(envPostgresDSN), file.PostgresDSN, DefaultPostgresDSN)
	httpAddr := firstNonEmpty(flags.HTTPListenAddr, os.Getenv(envHTTPListenAddr), file.HTTPListenAddr, DefaultHTTPListenAddr)

	var base NetworkConfig
	switch {
	case fileLoaded && len(file.Networks) > 0:
		nc, ok := file.Networks[activeNetwork]
		if !ok {
			return nil, fmt.Errorf(
				"config: network %q not found in config file %s (known networks: %s)",
				activeNetwork, configPath, strings.Join(sortedKeys(file.Networks), ", "),
			)
		}
		base = nc
	case activeNetwork == DefaultNetworkName:
		base = NetworkConfig{
			IndexerRESTBaseURL:   DefaultLocalnetIndexerRESTBaseURL,
			ValidatorJSONRPCURLs: []string{DefaultLocalnetValidatorJSONRPCURL},
			L1BaseNodeGRPCHosts:  []string{DefaultLocalnetL1BaseNodeGRPCHost},
		}
	default:
		// No config file was loaded at all, and the active network isn't the
		// local-dev default: leave base zero-valued. This isn't an error (there is
		// nothing to "not find" without a config file), but the resulting
		// NetworkConfig will be empty unless flags/env fill it in below — that's
		// the caller's responsibility, consistent with never hardcoding a
		// non-local-dev endpoint here.
	}

	indexerURL := firstNonEmpty(flags.IndexerRESTBaseURL, os.Getenv(envIndexerRESTBaseURL), base.IndexerRESTBaseURL)
	validatorURLs := firstNonEmptyList(parseList(flags.ValidatorJSONRPCURLs), parseList(os.Getenv(envValidatorJSONRPCURLs)), base.ValidatorJSONRPCURLs)
	l1Hosts := firstNonEmptyList(parseList(flags.L1BaseNodeGRPCHosts), parseList(os.Getenv(envL1BaseNodeGRPCHosts)), base.L1BaseNodeGRPCHosts)
	metadataServerURL := firstNonEmpty(flags.MetadataServerURL, os.Getenv(envMetadataServerURL), base.MetadataServerURL)
	ootleNetwork := firstNonEmpty(flags.OotleNetwork, os.Getenv(envOotleNetwork), base.OotleNetwork)

	// Every NetworkConfig field must be copied here: a field left out is silently
	// dropped from the file (TestLoad_OotleNetworkKeptThroughRebuild checks them all).
	return &Config{
		ActiveNetwork:  activeNetwork,
		PostgresDSN:    postgresDSN,
		HTTPListenAddr: httpAddr,
		Network: NetworkConfig{
			IndexerRESTBaseURL:   indexerURL,
			ValidatorJSONRPCURLs: validatorURLs,
			L1BaseNodeGRPCHosts:  l1Hosts,
			MetadataServerURL:    metadataServerURL,
			OotleNetwork:         ootleNetwork,
		},
	}, nil
}

// ResolveOotleNetwork returns the Ootle network the active network's sources must
// serve: the configured Ootle network (the -ootle-network flag, else
// TARI_OOTLE_EXPLORER_OOTLE_NETWORK, else the network table's ootle_network key), else
// the active network's own name. Either is parsed as upstream Network::from_str does
// (crates/ootle_network/src/lib.rs:85-101 at tari-ootle v0.57.0): mainnet, stagenet,
// nextnet, localnet, igor or esmeralda (or esme), in any letter case.
//
// It fails closed. A network whose name is not an Ootle network name (say "testnet")
// needs the setting: nothing else stands in for it, cmd/burnclaim's -confirmation-lag
// included. A setting that is not a network name is an error, and so is one that
// contradicts a network name that is itself an Ootle network (a table called
// "esmeralda" whose setting says "igor"), so that data is never filed under the wrong
// network's name. Errors name the settings, never a URL, and quote a configured value
// only when it reads as a plain name.
func (c *Config) ResolveOotleNetwork() (ootle.Network, error) {
	fromName, nameErr := ootle.ParseNetwork(c.ActiveNetwork)
	setting := c.Network.OotleNetwork
	if setting == "" {
		if nameErr != nil {
			return 0, fmt.Errorf(
				"config: network %s is not an Ootle network name and no Ootle network is set: set "+
					"-ootle-network, %s or ootle_network in the network's table to one of %s",
				quoteName(c.ActiveNetwork), envOotleNetwork, ootleNetworkNames())
		}
		return fromName, nil
	}
	set, err := ootle.ParseNetwork(setting)
	if err != nil {
		return 0, fmt.Errorf(
			"config: the Ootle network setting %s (-ootle-network, %s or ootle_network) is not "+
				"one of %s",
			quoteName(setting), envOotleNetwork, ootleNetworkNames())
	}
	if nameErr == nil && set != fromName {
		return 0, fmt.Errorf(
			"config: network %s is the Ootle network %s, but the Ootle network setting "+
				"(-ootle-network, %s or ootle_network) says %s",
			quoteName(c.ActiveNetwork), fromName, envOotleNetwork, set)
	}
	return set, nil
}

// ootleNetworkNames lists the Ootle network names, ordered by network byte.
func ootleNetworkNames() string {
	networks := ootle.Networks()
	names := make([]string, 0, len(networks))
	for _, n := range networks {
		names = append(names, n.String())
	}
	return strings.Join(names, ", ")
}

// quoteName quotes s for an error when it reads as a plain name (at most 64 ASCII
// letters, digits, '-', '_' or '.'), and otherwise only says it is not one: a value
// pasted into the wrong setting, a URL with its password say, must not reach a log.
func quoteName(s string) string {
	if s == "" {
		return `""`
	}
	if len(s) > 64 {
		return "(a value that is not a plain name)"
	}
	for _, r := range s {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '-', r == '_', r == '.':
		default:
			return "(a value that is not a plain name)"
		}
	}
	return `"` + s + `"`
}

// firstNonEmpty returns the first non-empty string in vals, or "" if all are empty.
func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if v != "" {
			return v
		}
	}
	return ""
}

// firstNonEmptyList returns the first non-empty (non-nil, len > 0) slice in vals, or
// nil if all are empty.
func firstNonEmptyList(vals ...[]string) []string {
	for _, v := range vals {
		if len(v) > 0 {
			return v
		}
	}
	return nil
}

// parseList splits a comma-separated list, trimming whitespace and dropping empty
// entries — same convention as go-tari-explorer's internal/config.ParseHostList.
// Returns nil for an empty input, so it composes with firstNonEmptyList above.
func parseList(raw string) []string {
	if raw == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// sortedKeys returns the sorted keys of a networks map, for a deterministic and
// readable "known networks: ..." error message.
func sortedKeys(m map[string]NetworkConfig) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
