---
description: go-tari-* ecosystem repo — Tari Ootle (L2) explorer/health/registry tooling
---

# AGENTS.md

Instructions for AI coding agents (OpenCode, Claude Code, or any `agents.md`-compatible tool)
working in this repository. Read this before making changes.

## Project

- **What this repo is:** v1 of a Tari **Ootle** (L2 smart-contract layer) explorer platform —
  the L2 analog of `go-tari-explorer` (which covers L1). One service, one Postgres store,
  covering four surfaces: (1) indexer-backed block/substate/transaction explorer, (2)
  validator/committee health, (3) L1→L2 burn-claim tracking, (4) community template registry
  mirror. Foundational/v1 scope — a working skeleton with real (not stub) core pieces for each
  surface, not the full eventual feature set.
- **Module path:** `github.com/Jagtech-Services/go-tari-ootle-explorer`
- **Primary real upstream sources this repo talks to** (verify method names/shapes against
  these, don't guess — see "Primary source" below). The routes and methods below are the ones
  this repo reads, checked against tari-ootle **v0.57.0**
  (`015986c1e60e7303747b9ddf514d6f5de365bf3e`, 2026-11-27), the release go-tari-grpc-lib's
  `ootle` packages mirror:
  - `tari_indexer`'s REST API (upstream default `127.0.0.1:18300`) — the PRIMARY data source.
    `GET /info` (the network check, before anything is written), `GET /validators`,
    `GET /epoch-checkpoints/latest/shard-groups` and `GET /epoch-checkpoints` (per-shard
    checkpoint history), `GET /templates/catalogue`, and `GET /substates/{substate_id}` (the
    burn-claim tombstone lookup). No v0.57 indexer route serves blocks: the end-of-epoch
    header inside a checkpoint is CBOR, which this repo does not decode. Router:
    `applications/tari_indexer/src/rest_api/server.rs`.
  - `tari_validator_node`'s JSON-RPC (`POST /json_rpc`, upstream default `127.0.0.1:18200`) —
    SECONDARY source, for committee/consensus health the indexer doesn't serve:
    `get_identity`, `get_consensus_status`, `get_epoch_manager_stats`, `get_all_vns`,
    `get_comms_stats`, `get_connections`. Dispatcher:
    `applications/tari_validator_node/src/json_rpc/server.rs`.
  - L1 base node gRPC (via `go-tari-grpc-lib`'s `tari_generated`, generated from Tari
    `v6.3.0`, same as `go-tari-explorer`) — only needed for the burn-claim tracker's L1 side
    (watching burn kernels). Reuse `go-tari-grpc-lib`, don't re-implement a GRPC client.
- **Depends on:** `github.com/Jagtech-Services/go-tari-grpc-lib/v3`, pinned to an exact
  version in `go.mod` (a pseudo-version until the release that carries the Ootle clients is
  tagged): its `tari_generated` L1 gRPC types for burn-claim's L1 side, and its
  `ootle/indexer` and `ootle/validatornode` clients for every Ootle call. Those clients track
  one tari-ootle release (`ootle.UpstreamVersion`), checked against the Rust source by the
  library's drift checks.
- **Versioning note:** single-module repo — release-please `release-type: simple` (matches
  `go-tari-explorer`'s convention, not `go-tari-tools`' per-path monorepo mode). Before 1.0 a
  breaking change bumps the minor version (`bump-minor-pre-major`, as in `taripay-gateway`).

## Primary source — read this before writing any indexer/validator client code

**Tari's Ootle codebase moves fast and doc comments can be stale.** Before implementing any
client call against the indexer REST API or validator JSON-RPC:

1. Clone fresh, shallow: `git clone --depth 1 https://github.com/tari-project/tari-ootle.git`
2. Confirm the route/method still exists and its exact request/response shape by reading
   `applications/tari_indexer/src/rest_api/handlers/*.rs` (REST) or
   `applications/tari_validator_node/src/json_rpc/handlers.rs` (JSON-RPC) directly — never
   infer a shape from a README example or this file's route list above, which will go stale.
3. Note the commit hash + date in any commit/PR touching this, so reviewers know how current
   the implementation is against a fast-moving upstream.
4. `tari-cli`'s `tari --skill` output (run `tari --skill` if the binary is available, or read
   `crates/*/README` in `tari-project/tari-cli`) documents the wallet-daemon JSON-RPC auth
   model (`Authorization: Bearer <api-key>`, minted with specific permission scopes) — reuse
   this exact auth pattern for anything in this repo that needs to talk to a wallet daemon
   (none of v1 does yet; the MCP gateway follow-up project will).

## Ootle safety rules

People read this explorer as the truth about the network and about their burns, so a wrong
answer is worse than none. These follow go-tari-grpc-lib's own rules for its Ootle clients
(its `AGENTS.md`, and its `README.md`'s "Ootle clients" section):

- Never read an error, a non-2xx answer, a timeout, or a truncated, oversize or malformed
  answer as "not found", "empty", "claimed", "unclaimed" or any other final status. Such a
  failure leaves every stored row as it was. Only `indexer.IsNotFound` (a 404 an indexer
  handler answered) means "not found"; `indexer.IsRouteNotFound` (a 404 without the
  indexer's error body) is a configuration error.
- Never zero-fill a missing field: store NULL, or write nothing, never a placeholder 0 or "".
- Never put a URL (or its userinfo, path or query), a token, a key, or a DSN with its password
  in a log line, an error, an HTTP answer or test output. Identify endpoints by label
  (`indexer`, `vn[0]`, ...). A bare `host:port` may appear: the library's transport errors
  keep Go's own text, which can name the host and port dialled or the host name looked up
  (the library documents this, and never adds userinfo, path or query), and an L1 gRPC error
  can name the `host:port` dialled.
- Only `jsonrpc.ErrNotSent` (`indexer.ErrNotSent` is the same error) proves a request was
  never sent; its absence proves nothing.
- Check that a source serves the configured Ootle network before writing anything it says,
  and refuse one that serves another.
- This repo submits no transaction. If it ever shows a transaction's outcome: only a
  Finalized Commit settles it (and a fee-intent commit may or may not hold what the
  transaction was built to do), an indexer's Rejected is only that indexer's own record, and
  an indexer or validator-node Abort is not final until the network's epoch is more than 3
  epochs past the transaction's `max_epoch`.

## Layout (target — build incrementally, don't front-load stub packages)

- `internal/config` — env var / CLI flag resolution, **network-agnostic by design**: network
  name (e.g. `esmeralda`, `localnet`) plus per-network indexer REST base URL, validator JSON-RPC
  URL(s), and L1 base-node GRPC host(s) are all config-driven, never hardcoded to one network.
  Follow `go-tari-explorer/internal/config`'s pattern (flag > env var > default) and
  `tari-cli`'s `tari.config.toml` network-table shape (`[networks.<name>]`) as prior art for
  the multi-network config shape — a TOML file with per-network sections beats one flat env
  var per field once more than one network is configured. Each network also has the Ootle
  network its sources must serve (`-ootle-network`, `TARI_OOTLE_EXPLORER_OOTLE_NETWORK` or
  `ootle_network`, else the network's own name when it is an Ootle network name):
  `Config.ResolveOotleNetwork`, which fails rather than guess.
- `internal/netcheck` — checks that the indexer serves that Ootle network (go-tari-grpc-lib's
  `VerifyNetwork`) before anything it says is written, and again every few ticks while
  following; retries only failures that can pass by themselves; logs the indexer's version,
  and warns when it is not the release the library reads, without calling that a check.
- `internal/libfixture` — test helper: a package's `testdata/v057` copies of go-tari-grpc-lib's
  fixtures must match the pinned library byte for byte.
- `internal/dbtest` — test helper: `Reset` drops every table the migrations create, so a
  Postgres test starts from an empty database. It refuses a database whose name does not
  contain `test`. A migration that adds a table must add it to `dbtest.Tables`;
  `internal/db`'s tests fail until it does.
- `internal/db` — Postgres access + embedded-SQL migration runner, same hand-rolled pattern as
  `go-tari-explorer/internal/db` (don't pull in golang-migrate for v1; the migration files are
  already named in its convention so it's a drop-in swap later if ever needed). Every binary
  calls `Migrate` at startup; it holds a Postgres advisory lock while it migrates, so binaries
  may start at once. Never change its lock key.
- `internal/explorer` — polls the indexer through go-tari-grpc-lib's `ootle/indexer` client
  for the validator roster, the latest epoch checkpoint of each shard group (after the
  checkpoints that held its shards since the oldest of their last recorded ones, across
  splits and merges, read per shard), and the template catalogue; upserts into Postgres.
  One-shot backfill + polling follow modes,
  same shape as `go-tari-explorer/internal/indexer`. The three steps of a pass run
  independently. A checkpoint is recorded as the SHA-256 of its served CBOR, first seen wins;
  the same checkpoint served with other bytes (`ErrCheckpointChanged`), or an indexer more
  than one epoch behind what is recorded (`ErrIndexerBehind`), writes nothing for that step.
  The catalogue cursor resets after any error, and the whole catalogue is read again every
  60 passes.
- `internal/vnhealth` — polls validator-node JSON-RPC (go-tari-grpc-lib's `ootle/validatornode`
  client) for committee membership, consensus status, connection counts; upserts into Postgres,
  keyed by validator identity + epoch. Skips, writing nothing, a node whose `get_identity` names
  another Ootle network than `Config.ResolveOotleNetwork`'s. Names endpoints `vn[i]`, never by URL.
- `internal/burnclaim` — L1 side: scans L1 base-node blocks for burn kernels via
  `go-tari-grpc-lib`'s gRPC bindings. Every L1 host must report the Ootle network's byte
  in `GetVersion` (the L1 and Ootle network bytes are the same values) before it is used:
  checked at startup, before a host's first use and every 10 minutes; a host of another
  network stops burnclaim. Each attempt at a host has its own deadline (`-l1-call-timeout`,
  default 30s, for `GetTipInfo` and the network check; `-l1-blocks-timeout`, default 2m, for
  each `GetBlocks` batch), and a host that misses it has failed like any other.
  An answer to `GetBlocks` that is not exactly the blocks asked for
  is that host's failure (a node behind the tip leaves out what it lacks, without an error):
  the next host is asked, and the follow cursor never moves past a height whose block was not
  read. A block read once can still be replaced by a reorg, so each follow tick also reads
  again the `-reorg-window` heights (default 20) below the newest it has read; a deeper reorg
  needs `-mode=scan` over its range. One valid
  chain never holds a burn commitment twice (consensus rejects it), so a burn that conflicts
  with a recorded one (its commitment under another kernel, its kernel with another
  commitment, or the same burn at another height) means a reorg, L1 hosts on different forks
  or a faulty host. The scan goes on past it. A pending row with the same commitment is moved
  to the burn just seen only once the block at its recorded height has been read and no
  longer holds its kernel; otherwise the row is kept and the conflict is logged once as a
  warning for an operator.
  L2 side: asks the indexer, through go-tari-grpc-lib's
  `ootle/indexer` client, whether each burn's claim tombstone (`tombstone_<commitment>`, which
  only a claim creates) exists. A burn is marked claimed only when the indexer serves the
  tombstone verified (or `-accept-unverified-claims` is set), and "stuck" only when it is older
  than its network's `base_layer_confirmations` plus a configurable margin AND the indexer's
  own 404 says no tombstone exists AND the L1 block at its height, read again, still holds its
  kernel (a burn a reorg dropped stays pending, logged); an error, a timeout or an unreadable
  answer, from the indexer or an L1 host, changes nothing. Stuck burns are rechecked, and
  become claimed once the claim appears on those same
  terms. Behind an indexer that does not verify proofs, without `-accept-unverified-claims`,
  no burn is marked claimed and a stuck burn stays stuck once claimed (logged); burns are
  still marked stuck, since the indexer settles "no tombstone" on its committee's agreement
  either way.
- `internal/registry` — mirrors the community template-metadata server's catalogue (see
  `tari-cli`'s `--metadata-server-url` config and `tari metadata publish`) into Postgres —
  name, tags, category, metadata hash, publish history. Confirm the metadata server's own API
  shape from `tari-project/tari-cli` source before implementing the client; it's a separate
  service from the indexer.
- `internal/server` — `net/http` + `html/template`, HTMX (CDN script, no build step), same
  convention as `go-tari-explorer/internal/server`. **Progressive disclosure**: default views
  (the latest checkpoint of each shard group, live validator/shard status, recent template
  publishes) stay calm and liveness-focused; comprehensive/noisy data (every recorded
  checkpoint, all-time totals, unconfirmed/failed probes, stuck-claim history) goes in
  separate dedicated views or extra columns, never filtered away entirely — it's still fully
  collected, just not in the default view. Epoch checkpoints are served at `/checkpoints` and
  `/api/checkpoints`; `/api/tip-info`'s `latest_checkpoints` gives each shard group's latest
  with how many epochs it is behind the newest. `/blocks` redirects to `/checkpoints`, and
  `/blocks/partial` and `/api/blocks` answer 410 Gone.
- `cmd/explorer` — CLI entrypoint for the indexer-polling subsystem (`-mode=backfill|follow`).
  Checks the indexer's network (`internal/netcheck`) before it writes: once for a backfill,
  until it passes and then every 10 passes when following.
- `cmd/vnhealth` — CLI entrypoint for validator health polling.
- `cmd/burnclaim` — CLI entrypoint for burn-claim tracking.
- `cmd/registry` — CLI entrypoint for template registry mirroring.
- `cmd/server` — CLI entrypoint for the HTTP UI (reads from all of the above via `internal/db`).

## v1 scope — build these first, in this order

1. `internal/config` with real multi-network TOML support (config loader + tests, no
   hardcoded network assumptions per Alex's standing rule against static infra assumptions).
2. `internal/db` — Postgres + migration runner, minimal-viable schema for exactly what v1
   needs (blocks/transactions summary table, validator/committee table, burn/claim table,
   template registry table). Don't front-load speculative columns.
3. `internal/explorer` — the indexer-polling subsystem, on go-tari-grpc-lib's `ootle/indexer`
   client, since everything else in this repo either depends on it or is independent of it.
   Get this real and working against a live testnet indexer before building the others.
4. `internal/vnhealth` — validator health, independent subsystem.
5. `internal/burnclaim` — depends on both L1 GRPC and the indexer client, both from
   `go-tari-grpc-lib`.
6. `internal/registry` — independent subsystem, template metadata server client.
7. `internal/server` — ties all four data sources together into one HTMX UI with progressive
   disclosure.

Each subsystem should be independently buildable/testable — don't couple `internal/explorer`
to `internal/vnhealth` just because they'll eventually share a DB connection pool.

## Commands

- **Build:** `go build ./...`
- **Test:** `go test ./... -count=1`. The Postgres tests skip unless `TEST_POSTGRES_DSN` is
  set; it must name a database used for nothing else, whose name contains `test`, since they
  drop every table in it. Run them with `-p 1`: the packages share that database.
- **Vet:** `go vet ./...`
- **Format:** `gofmt -l .` (should return nothing; `gofmt -w .` to fix)
- **Tidy:** `go mod tidy`

Run build + vet + gofmt + test before considering any change complete. CI will re-check all
four; catch failures locally first.

## Conventions

- **Conventional Commits** required — commit type (`feat`/`fix`/`chore`/etc.) drives automated
  SemVer via release-please. Don't guess the type; pick the one that matches the actual change.
- **Rebase, never merge.** No merge commits in PR branches. Rebase onto `main` before pushing
  updates.
- **No direct commits/pushes to `main`.** Always via PR — exception: this repo's own initial
  scaffold commit (this file + LICENSE + CONTRIBUTING + go.mod + empty package skeletons) may
  land directly on `main` under admin-bypass since the repo is brand new; branch protection is
  applied immediately after. Everything after that scaffold commit goes through PR review.
- Follow existing package structure and naming — don't introduce a new pattern without
  checking how `go-tari-explorer` (the L1 sibling) does the equivalent thing first.
- Pin dependency versions explicitly in `go.mod` — this ecosystem has a known history of
  version skew across repos on `go-tari-grpc-lib`; don't make it worse.
- **No static/hardcoded assumptions** — network names, RPC endpoints, indexer/validator host
  lists, ports: all config-driven, never a hardcoded default beyond a documented local-dev
  fallback. This is a hard standing rule for this ecosystem, not a style preference.
- Schema in `internal/db/migrations` is intentionally minimal-viable (v1) — extend it
  incrementally as real features need new columns/tables, don't front-load speculative schema.
  `epoch_checkpoints` (0005) keeps what the indexer's JSON serves for each shard group's
  checkpoint, plus the explorer's SHA-256 of the served CBOR; the CBOR itself is not decoded,
  and a recorded checkpoint is never overwritten. `ootle_blocks` (0001) is no longer read or
  written; dropping it, and the synthetic rows an older explorer wrote there, is an operator's
  decision for a later migration.

## Don't

- Don't push directly to `main` (except the one scaffold-commit exception above) or
  force-push shared branches.
- Don't add merge commits — rebase instead.
- Don't touch generated/vendored code by hand.
- Don't silently change the licensing header or LICENSE file — that's a human decision, flag
  it instead.
- Don't skip tests because "there weren't any before" — add coverage for what you touch.
- Don't infer indexer REST or validator JSON-RPC request/response shapes from this file's route
  list or from web search — Tari's own docs are frequently absent/stale for these; always read
  the real `tari-project/tari-ootle` source (see "Primary source" above) before implementing a
  client call.
- Don't build the MCP gateway in this repo — it's a separate, later project that will read
  from this repo's Postgres store but isn't part of v1 scope here.

## Disclosure

If you (the agent) are making a substantial autonomous contribution, make sure the human
operator adds a disclosure note to the PR per `CONTRIBUTING.md`. Don't assume this happens
automatically — mention it if it's about to be skipped.
