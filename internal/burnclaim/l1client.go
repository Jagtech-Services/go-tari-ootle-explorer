package burnclaim

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle"
	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"
)

// ErrWrongNetwork marks an L1 base node that reports another network than the one
// burnclaim runs on. Once a GRPCClient has seen one, it fails every call with it: a
// host of another network in the configuration is a configuration error, and that
// host's blocks must never be recorded as this network's burns.
var ErrWrongNetwork = errors.New("burnclaim: L1 base node on another network")

// NetworkRecheckAfter is how long a host's network check holds. After it, the host
// is asked again before its next use, so a base node of another network that takes
// over a configured address is found out.
const NetworkRecheckAfter = 10 * time.Minute

// DefaultL1CallTimeout is how long one L1 host gets, by default, to answer a unary
// call (GetTipInfo, and GetVersion for its network check) before the call counts as
// that host's failure and the next host is asked. A base node answers both without
// reading blocks, so this is far more than a working node needs; it only has to end
// the wait on a host that took the connection and never answers (a node wedged on its
// database lock, a proxy holding the stream open), which grpc-go would otherwise wait
// on for good: it sets no deadline of its own.
const DefaultL1CallTimeout = 30 * time.Second

// DefaultL1BlocksTimeout is how long one L1 host gets, by default, to send one
// GetBlocks batch of at most ScanBatchSize blocks, its network check included, before
// the batch counts as that host's failure. Longer than DefaultL1CallTimeout: the node
// reads every block of the batch from its database, and a block can be large.
const DefaultL1BlocksTimeout = 2 * time.Minute

// l1Keepalive has gRPC ping a host while a call to it is in flight but silent for 30
// seconds, and drop the connection when the ping has no answer 10 seconds later, so a
// dead TCP peer fails a GetBlocks batch well before DefaultL1BlocksTimeout. A live
// host's HTTP/2 layer answers a ping even while the node is busy. Pings are sent only
// during a call (no PermitWithoutStream); should a server object to them (grpc-go's
// servers allow one every 5 minutes by default), gRPC doubles the interval.
var l1Keepalive = keepalive.ClientParameters{Time: 30 * time.Second, Timeout: 10 * time.Second}

// GRPCClient talks to one or more L1 (Minotari base-node) GRPC endpoints
// (config.NetworkConfig.L1BaseNodeGRPCHosts), with the SAME multi-host,
// dial-per-host, advance-on-failure failover strategy as go-tari-explorer's own
// internal/nodeclient.Client
// (https://github.com/Snipa22/go-tari-explorer/blob/main/internal/nodeclient/nodeclient.go)
// - that package is this repo's own sibling and the pattern AGENTS.md/
// DISPATCH_BRIEF.md explicitly point at, but it lives in a different Go module this
// repo doesn't (and per AGENTS.md, shouldn't) depend on, so the same ~100 lines of
// failover plumbing is reimplemented here rather than imported.
//
// Per go-tari-grpc-lib's own nodeGRPC package doc comment (nodeGRPC/client.go): that
// package is intentionally a thin, single-connection, PACKAGE-LEVEL-GLOBAL wrapper -
// InitNodeGRPC(addr) dials into an unexported global, unsafe for polling multiple
// hosts concurrently. GRPCClient here does NOT call into nodeGRPC at all; instead, it
// dials its own *grpc.ClientConn per configured host and calls the generated
// tari_generated.NewBaseNodeClient(conn) directly - the exact same generated
// protobuf/gRPC stub nodeGRPC itself uses internally (confirmed by reading
// nodeGRPC/client.go and tari_generated/base_node_grpc.pb.go before writing this -
// see AGENTS.md's "check what's actually already available/wrapped in
// go-tari-grpc-lib before writing new GRPC call code" instruction). This keeps
// go-tari-grpc-lib as the single source of truth for the generated stubs while making
// multi-host polling safe, matching go-tari-explorer's own nodeclient rationale
// exactly.
//
// Only the two BaseNode RPCs internal/burnclaim actually needs are wrapped:
// GetTipInfo (current L1 chain tip, for stuck-detection's "how far behind is this
// burn" math) and GetBlockByHeight (the burn-scanner's block source). Live-verified
// against a real public L1 GRPC endpoint - see this package's doc comment and the
// dispatch report for the exact command/output.
//
// # Network check
//
// A host is used only after its GetVersion answer names the client's network, the
// check upstream's tari_indexer makes of its own base node
// (applications/tari_indexer/src/base_layer.rs, tari-ootle v0.57.0). The L1 network
// byte (BaseNodeGetVersionResponse.network, Tari v6.3.0) and the Ootle network byte
// are the same values (crates/ootle_network/src/lib.rs: "The variants and assigned
// byte needs to match the L1 network enum"), so an ootle.Network names both. A host
// whose check fails (unreachable, GetVersion not allowed) is skipped like a failed
// call and asked again next time; a host of another network fails the call, and
// every later one, with ErrWrongNetwork. Each check holds for NetworkRecheckAfter.
// GetVersion is in a base node's default grpc_server_allow_methods and in its
// second-layer method set.
//
// # Deadlines
//
// Each attempt at a host, its network check included, has its own deadline:
// CallTimeout for GetTipInfo, BlocksTimeout for one GetBlocks batch, and CallTimeout
// for each host CheckNetwork asks. A host that does not answer in time is a failed
// host, like any other, and the next host is asked; the caller's own context still
// bounds the whole call. Connections are dialled with keepalive pings (l1Keepalive).
type GRPCClient struct {
	// CallTimeout bounds each host's attempt at a unary call; zero means
	// DefaultL1CallTimeout. BlocksTimeout bounds each host's attempt at one GetBlocks
	// batch; zero means DefaultL1BlocksTimeout. Set them before the first call.
	CallTimeout   time.Duration
	BlocksTimeout time.Duration

	mu        sync.Mutex
	hosts     []string
	conns     []*grpc.ClientConn // lazily dialed, index-aligned with hosts
	current   int                // index into hosts/conns to try first on the next call
	opts      []grpc.DialOption  // extra dial options applied to every dial, appended after the default transport credentials
	network   ootle.Network      // the network every host must report
	checkedAt []time.Time        // when each host last reported network; zero: never
	wrong     error              // the first ErrWrongNetwork seen; every later call fails with it
	now       func() time.Time   // nil: time.Now; tests replace it
}

// hostLabel names the idx-th configured host in errors: "l1[idx]", as vnhealth names
// its validator endpoints. The configured target itself stays out of errors and logs,
// since it can name more than a host and port (connAt drops it from gRPC's errors
// too); gRPC's errors can still name the address it dialled.
func hostLabel(idx int) string { return fmt.Sprintf("l1[%d]", idx) }

// NewGRPCClient constructs a GRPCClient for the given list of "host:port" L1
// base-node GRPC targets (config.NetworkConfig.L1BaseNodeGRPCHosts - never a
// hardcoded default beyond this package's local-dev fallback, per AGENTS.md's
// standing rule), every one of which must be a base node of network (see the
// GRPCClient doc's "Network check"). Connections are dialed lazily (on first use
// per host), so constructing a GRPCClient never blocks or fails even if a host is
// currently unreachable; CheckNetwork asks every host up front.
//
// opts is an optional set of extra grpc.DialOption values appended to every dial,
// after the default insecure transport credentials - production callers reaching a
// TLS-terminated public endpoint (e.g. grpc.esmeralda.tari.com:443, fronted by
// Cloudflare - confirmed live during this dispatch, see the dispatch report) MUST
// pass grpc.WithTransportCredentials(credentials.NewTLS(...)) here to override the
// default, since a plaintext dial to a TLS-only host fails. Tests use this same seam
// to point a real GRPCClient at an in-process bufconn-backed fake server.
func NewGRPCClient(hosts []string, network ootle.Network, opts ...grpc.DialOption) (*GRPCClient, error) {
	if len(hosts) == 0 {
		return nil, fmt.Errorf("burnclaim: at least one L1 base-node GRPC host is required")
	}
	if !network.Valid() {
		return nil, fmt.Errorf("burnclaim: L1 client: %s is not a known network", network)
	}
	return &GRPCClient{
		hosts:     hosts,
		conns:     make([]*grpc.ClientConn, len(hosts)),
		opts:      opts,
		network:   network,
		checkedAt: make([]time.Time, len(hosts)),
	}, nil
}

// CheckNetwork asks every configured host whose check is not current for its
// network, and returns how many hosts are confirmed on the client's network. A host
// of another network ends it with an ErrWrongNetwork error, and fails every later
// call. A host it could not ask is reported in the returned error (one entry per
// host) but does not stop it: that host is asked again before its first use, and is
// not used until it answers with the right network.
func (c *GRPCClient) CheckNetwork(ctx context.Context) (int, error) {
	confirmed := 0
	var errs []error
	timeout := c.callTimeout()
	for idx := range c.hosts {
		conn, err := c.connAt(idx)
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: dial: %w", hostLabel(idx), err))
			continue
		}
		attemptCtx, cancel := context.WithTimeout(ctx, timeout)
		err = c.checkHost(attemptCtx, idx, tari_generated.NewBaseNodeClient(conn))
		err = noteTimeout(ctx, attemptCtx, timeout, err)
		cancel()
		if err != nil {
			if errors.Is(err, ErrWrongNetwork) {
				return confirmed, err
			}
			errs = append(errs, err)
			continue
		}
		confirmed++
	}
	return confirmed, errors.Join(errs...)
}

// callTimeout is CallTimeout, or DefaultL1CallTimeout when it is not set.
func (c *GRPCClient) callTimeout() time.Duration {
	if c.CallTimeout > 0 {
		return c.CallTimeout
	}
	return DefaultL1CallTimeout
}

// blocksTimeout is BlocksTimeout, or DefaultL1BlocksTimeout when it is not set.
func (c *GRPCClient) blocksTimeout() time.Duration {
	if c.BlocksTimeout > 0 {
		return c.BlocksTimeout
	}
	return DefaultL1BlocksTimeout
}

// noteTimeout returns err, one host's failure of an attempt that had timeout, saying
// so when the attempt ran out of that time while the caller's ctx had not ended. It
// reads the clock rather than attemptCtx.Err(): gRPC can return the host's
// DeadlineExceeded before the context's own timer has fired.
func noteTimeout(ctx, attemptCtx context.Context, timeout time.Duration, err error) error {
	if err == nil || ctx.Err() != nil {
		return err
	}
	deadline, ok := attemptCtx.Deadline()
	if !ok || time.Now().Before(deadline) {
		return err // the attempt still had time, so its deadline did not end it
	}
	if callerDeadline, ok := ctx.Deadline(); ok && !callerDeadline.After(deadline) {
		return err // the caller's deadline, which bounds the whole call
	}
	return fmt.Errorf("%w (no answer within %s)", err, timeout)
}

// checkHost returns nil when host idx has reported the client's network within
// NetworkRecheckAfter, asking it again otherwise. Once any host has reported another
// network, it returns that ErrWrongNetwork error for every host without asking. Its
// errors name the host by its label (hostLabel).
func (c *GRPCClient) checkHost(ctx context.Context, idx int, client tari_generated.BaseNodeClient) error {
	c.mu.Lock()
	if c.wrong != nil {
		err := c.wrong
		c.mu.Unlock()
		return err
	}
	now := c.clock()
	last := c.checkedAt[idx]
	c.mu.Unlock()
	if !last.IsZero() && now.Sub(last) < NetworkRecheckAfter {
		return nil
	}

	resp, err := client.GetVersion(ctx, &tari_generated.Empty{})
	if err != nil {
		if status.Code(err) == codes.PermissionDenied {
			return fmt.Errorf("%s: network check: the base node does not allow GetVersion, which "+
				"burnclaim needs to check its network (grpc_server_allow_methods has it by default): %w",
				hostLabel(idx), err)
		}
		return fmt.Errorf("%s: network check: %w", hostLabel(idx), err)
	}
	if got := resp.GetNetwork(); got != uint32(c.network.Byte()) {
		wrong := fmt.Errorf("%w: %s reports %s, and burnclaim runs on %s",
			ErrWrongNetwork, hostLabel(idx), describeNetworkValue(got), describeNetwork(c.network))
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.wrong == nil {
			c.wrong = wrong
		}
		return c.wrong
	}

	c.mu.Lock()
	c.checkedAt[idx] = now
	c.mu.Unlock()
	return nil
}

func (c *GRPCClient) clock() time.Time {
	if c.now != nil {
		return c.now()
	}
	return time.Now()
}

// describeNetwork names n with its network byte, e.g. "esmeralda (0x26)".
func describeNetwork(n ootle.Network) string {
	return fmt.Sprintf("%s (0x%02x)", n, n.Byte())
}

// describeNetworkValue names a BaseNodeGetVersionResponse.network value, which need
// not be a known network byte.
func describeNetworkValue(v uint32) string {
	if v > 0xff {
		return fmt.Sprintf("network value %d", v)
	}
	n, err := ootle.NetworkFromByte(byte(v))
	if err != nil {
		return fmt.Sprintf("unknown network byte 0x%02x", v)
	}
	return describeNetwork(n)
}

// Close tears down every dialed connection. Safe to call even if some hosts were
// never dialed.
func (c *GRPCClient) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	var firstErr error
	for i, conn := range c.conns {
		if conn == nil {
			continue
		}
		if err := conn.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		c.conns[i] = nil
	}
	return firstErr
}

func (c *GRPCClient) connAt(i int) (*grpc.ClientConn, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.conns[i] != nil {
		return c.conns[i], nil
	}
	dialOpts := append([]grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithKeepaliveParams(l1Keepalive),
	}, c.opts...)
	conn, err := grpc.NewClient(c.hosts[i], dialOpts...)
	if err != nil {
		// gRPC's message for a target that does not parse quotes the whole target.
		var urlErr *url.Error
		if errors.As(err, &urlErr) {
			return nil, urlErr.Err
		}
		return nil, err
	}
	c.conns[i] = conn
	return conn, nil
}

func (c *GRPCClient) nextIndex(from int) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.current = (from + 1) % len(c.hosts)
	return c.current
}

func (c *GRPCClient) startIndex() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.current
}

// withFailover runs fn against each configured host in turn, starting from the
// current failover cursor and wrapping around, until one succeeds or every host has
// been tried - identical strategy to go-tari-explorer/internal/nodeclient's own
// withFailover (see this file's package doc comment for why it's reimplemented here
// rather than imported). A host is used only once its network check passes (see
// checkHost); a host of another network fails the call with ErrWrongNetwork rather
// than failing over, so the configuration error is not hidden by a working host. Each
// host's attempt, its network check included, must end within timeout: a host that
// does not answer by then has failed, and the next one is asked.
func withFailover[T any](c *GRPCClient, ctx context.Context, timeout time.Duration, fn func(ctx context.Context, client tari_generated.BaseNodeClient) (T, error)) (T, error) {
	var zero T
	start := c.startIndex()
	var errs []error
	for attempt := 0; attempt < len(c.hosts); attempt++ {
		idx := (start + attempt) % len(c.hosts)
		conn, err := c.connAt(idx)
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: dial: %w", hostLabel(idx), err))
			c.nextIndex(idx)
			continue
		}
		client := tari_generated.NewBaseNodeClient(conn)
		attemptCtx, cancel := context.WithTimeout(ctx, timeout)
		if err := c.checkHost(attemptCtx, idx, client); err != nil {
			err = noteTimeout(ctx, attemptCtx, timeout, err)
			cancel()
			if errors.Is(err, ErrWrongNetwork) {
				return zero, err
			}
			errs = append(errs, err)
			c.nextIndex(idx)
			continue
		}
		result, err := fn(attemptCtx, client)
		err = noteTimeout(ctx, attemptCtx, timeout, err)
		cancel()
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", hostLabel(idx), err))
			c.nextIndex(idx)
			continue
		}
		c.mu.Lock()
		c.current = idx
		c.mu.Unlock()
		return result, nil
	}
	return zero, fmt.Errorf("burnclaim: all %d L1 host(s) failed: %w", len(c.hosts), hostErrors(errs))
}

// hostErrors is each host's failure of one call, on one line. errors.Is and
// errors.As see each of them.
type hostErrors []error

func (e hostErrors) Error() string {
	msgs := make([]string, len(e))
	for i, err := range e {
		msgs[i] = err.Error()
	}
	return strings.Join(msgs, "; ")
}

func (e hostErrors) Unwrap() []error { return e }

// GetTipInfo wraps the GetTipInfo GRPC call with failover across configured hosts -
// used by stuck-detection to learn the current L1 chain tip height. An answer without
// chain metadata is that host's failure, and the next host is asked: it says nothing
// about the tip, and must not be read as height 0.
func (c *GRPCClient) GetTipInfo(ctx context.Context) (*tari_generated.TipInfoResponse, error) {
	return withFailover(c, ctx, c.callTimeout(), func(ctx context.Context, client tari_generated.BaseNodeClient) (*tari_generated.TipInfoResponse, error) {
		resp, err := client.GetTipInfo(ctx, &tari_generated.Empty{})
		if err != nil {
			return nil, err
		}
		if resp.GetMetadata() == nil {
			return nil, errNoChainMetadata
		}
		return resp, nil
	})
}

// errNoChainMetadata is the error for a GetTipInfo answer without chain metadata. A
// base node always sets it (get_tip_info,
// applications/minotari_node/src/grpc/base_node_grpc_server.rs).
var errNoChainMetadata = errors.New("burnclaim: the L1 tip info has no chain metadata")

// GetBlocksMaxHeights is the most heights a base node serves in one GetBlocks call:
// it drops the rest without an error (GET_BLOCKS_MAX_HEIGHTS,
// applications/minotari_node/src/grpc/blocks.rs). GetBlockByHeight refuses more.
const GetBlocksMaxHeights = 1000

// GetBlockByHeight retrieves the blocks at heights, draining the streaming response
// into a slice, with failover across configured hosts - the burn-scanner's sole block
// source. heights must be strictly ascending, and at most GetBlocksMaxHeights; none
// asks for nothing (a node answers an empty request with its tip block). An answer
// that is not exactly those blocks, in order (checkBlockBatch), is that host's
// failure, so the next host is tried: a host behind the tip answers with fewer
// blocks and no error.
func (c *GRPCClient) GetBlockByHeight(ctx context.Context, heights []uint64) ([]*tari_generated.Block, error) {
	if len(heights) == 0 {
		return []*tari_generated.Block{}, nil
	}
	if len(heights) > GetBlocksMaxHeights {
		return nil, fmt.Errorf("burnclaim: get blocks: %d heights, more than the %d a base node serves in one call", len(heights), GetBlocksMaxHeights)
	}
	for i := 1; i < len(heights); i++ {
		if heights[i] <= heights[i-1] {
			return nil, fmt.Errorf("burnclaim: get blocks: heights are not strictly ascending (%d after %d)", heights[i], heights[i-1])
		}
	}
	return withFailover(c, ctx, c.blocksTimeout(), func(ctx context.Context, client tari_generated.BaseNodeClient) ([]*tari_generated.Block, error) {
		// Ends the stream when the answer is refused before its end.
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		stream, err := client.GetBlocks(ctx, &tari_generated.GetBlocksRequest{Heights: heights}, grpc.MaxCallRecvMsgSize(32*1024*1024))
		if err != nil {
			return nil, err
		}
		resp := make([]*tari_generated.Block, 0, len(heights))
		for {
			blockResp, err := stream.Recv()
			if err == io.EOF {
				break
			}
			if err != nil {
				return nil, err
			}
			if len(resp) == len(heights) {
				return nil, fmt.Errorf("%w: more blocks than the %d height(s) asked for", errBadBlockBatch, len(heights))
			}
			resp = append(resp, blockResp.GetBlock())
		}
		if err := checkBlockBatch(heights, resp); err != nil {
			return nil, err
		}
		return resp, nil
	})
}
