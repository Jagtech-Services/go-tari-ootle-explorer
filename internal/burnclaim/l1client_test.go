package burnclaim

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle"
	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

// testL1Network is the network the clients under test expect, and the one the fake
// base nodes report unless a test says otherwise.
const testL1Network = ootle.Esmeralda

// fakeBaseNodeServer is a real in-process GRPC BaseNode server (bufconn), so these
// tests exercise the actual wire calls through a real *GRPCClient (dial/
// withFailover/stream-draining), not a hand-rolled interface stub - same rationale
// and pattern as go-tari-explorer/internal/nodeclient's own fakeBaseNodeServer (see
// l1client.go's doc comment for why that package's ~100 lines of failover logic is
// reimplemented here rather than imported).
type fakeBaseNodeServer struct {
	tari_generated.UnimplementedBaseNodeServer

	// tip is GetTipInfo's answer; nil answers height 0, with chain metadata as a base
	// node always sends. Set before the server starts.
	tip    *tari_generated.TipInfoResponse
	blocks map[uint64]*tari_generated.Block // keyed by height; GetBlocks leaves out the rest, as a node does
	extra  []*tari_generated.Block          // GetBlocks sends these after the blocks asked for
	fail   bool                             // GetTipInfo and GetBlocks fail; GetVersion still answers. Change it while serving with setFail
	// hangs names the methods that never answer, as a wedged node's: they wait until
	// the call's context ends. GetBlocks sends the first block asked for before it
	// stalls. Set before the server starts.
	hangs map[string]bool

	mu         sync.Mutex
	network    *uint32 // GetVersion's network value; nil: testL1Network's byte
	versionErr error   // GetVersion fails with it when set
	calls      map[string]int
}

func (f *fakeBaseNodeServer) count(method string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.calls == nil {
		f.calls = map[string]int{}
	}
	f.calls[method]++
}

// called returns how many times method was served.
func (f *fakeBaseNodeServer) called(method string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[method]
}

func (f *fakeBaseNodeServer) reportNetwork(v uint32) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.network = &v
}

func (f *fakeBaseNodeServer) setFail(fail bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.fail = fail
}

// state returns tip and fail.
func (f *fakeBaseNodeServer) state() (*tari_generated.TipInfoResponse, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.tip, f.fail
}

func (f *fakeBaseNodeServer) failVersion(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.versionErr = err
}

// hang waits until ctx ends when method is one the fake never answers, and returns
// ctx's error then; otherwise it returns nil at once.
func (f *fakeBaseNodeServer) hang(ctx context.Context, method string) error {
	if !f.hangs[method] {
		return nil
	}
	<-ctx.Done()
	return ctx.Err()
}

func (f *fakeBaseNodeServer) GetVersion(ctx context.Context, _ *tari_generated.Empty) (*tari_generated.BaseNodeGetVersionResponse, error) {
	f.count("GetVersion")
	if err := f.hang(ctx, "GetVersion"); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.versionErr != nil {
		return nil, f.versionErr
	}
	network := uint32(testL1Network.Byte())
	if f.network != nil {
		network = *f.network
	}
	return &tari_generated.BaseNodeGetVersionResponse{Version: "6.3.0", Network: network}, nil
}

func (f *fakeBaseNodeServer) GetTipInfo(ctx context.Context, _ *tari_generated.Empty) (*tari_generated.TipInfoResponse, error) {
	f.count("GetTipInfo")
	if err := f.hang(ctx, "GetTipInfo"); err != nil {
		return nil, err
	}
	tip, fail := f.state()
	if fail {
		return nil, context.DeadlineExceeded
	}
	if tip != nil {
		return tip, nil
	}
	return &tari_generated.TipInfoResponse{Metadata: &tari_generated.MetaData{}}, nil
}

func (f *fakeBaseNodeServer) GetBlocks(req *tari_generated.GetBlocksRequest, stream tari_generated.BaseNode_GetBlocksServer) error {
	f.count("GetBlocks")
	if _, fail := f.state(); fail {
		return context.DeadlineExceeded
	}
	if f.hangs["GetBlocks"] {
		if len(req.Heights) > 0 {
			if blk, ok := f.blocks[req.Heights[0]]; ok {
				if err := stream.Send(&tari_generated.HistoricalBlock{Block: blk}); err != nil {
					return err
				}
			}
		}
		return f.hang(stream.Context(), "GetBlocks")
	}
	for _, h := range req.Heights {
		if blk, ok := f.blocks[h]; ok {
			if err := stream.Send(&tari_generated.HistoricalBlock{Block: blk}); err != nil {
				return err
			}
		}
	}
	for _, blk := range f.extra {
		if err := stream.Send(&tari_generated.HistoricalBlock{Block: blk}); err != nil {
			return err
		}
	}
	return nil
}

// blocksAt returns empty blocks at heights, keyed by height.
func blocksAt(heights ...uint64) map[uint64]*tari_generated.Block {
	out := map[uint64]*tari_generated.Block{}
	for _, h := range heights {
		out[h] = &tari_generated.Block{Header: &tari_generated.BlockHeader{Height: h}, Body: &tari_generated.AggregateBody{}}
	}
	return out
}

// startFakeServers boots each fake on its own bufconn listener and returns a real
// *GRPCClient expecting testL1Network, whose hosts are "passthrough:///h<i>" in the
// fakes' order (via NewGRPCClient's opts... seam). Everything is torn down when the
// test ends.
func startFakeServers(t *testing.T, fakes ...*fakeBaseNodeServer) *GRPCClient {
	t.Helper()

	listeners := map[string]*bufconn.Listener{}
	hosts := make([]string, len(fakes))
	for i, fake := range fakes {
		name := fmt.Sprintf("h%d", i)
		lis := bufconn.Listen(1024 * 1024)
		server := grpc.NewServer()
		tari_generated.RegisterBaseNodeServer(server, fake)
		go func() { _ = server.Serve(lis) }()
		t.Cleanup(func() {
			server.Stop()
			_ = lis.Close()
		})
		listeners[name] = lis
		hosts[i] = "passthrough:///" + name
	}
	dialer := grpc.WithContextDialer(func(ctx context.Context, addr string) (net.Conn, error) {
		lis, ok := listeners[addr]
		if !ok {
			return nil, fmt.Errorf("no fake base node %q", addr)
		}
		return lis.DialContext(ctx)
	})

	client, err := NewGRPCClient(hosts, testL1Network, dialer, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("NewGRPCClient: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client
}

func TestGetTipInfo(t *testing.T) {
	fake := &fakeBaseNodeServer{
		tip: &tari_generated.TipInfoResponse{
			Metadata: &tari_generated.MetaData{BestBlockHeight: 12345},
		},
	}
	client := startFakeServers(t, fake)

	got, err := client.GetTipInfo(context.Background())
	if err != nil {
		t.Fatalf("GetTipInfo: %v", err)
	}
	if got.GetMetadata().GetBestBlockHeight() != 12345 {
		t.Fatalf("BestBlockHeight = %d, want 12345", got.GetMetadata().GetBestBlockHeight())
	}
}

func TestGetBlockByHeight_DrainsStream(t *testing.T) {
	fake := &fakeBaseNodeServer{blocks: blocksAt(10, 11, 12)}
	client := startFakeServers(t, fake)

	got, err := client.GetBlockByHeight(context.Background(), []uint64{10, 11, 12})
	if err != nil {
		t.Fatalf("GetBlockByHeight: %v", err)
	}
	if len(got) != 3 || got[0].Header.Height != 10 || got[2].Header.Height != 12 {
		t.Fatalf("GetBlockByHeight() = %v, want the blocks at 10, 11 and 12", got)
	}
}

// TestGetBlockByHeight_MissingHeightIsAnError: a node leaves out a block it does
// not have, without an error. That answer is the host's failure, not an empty one.
func TestGetBlockByHeight_MissingHeightIsAnError(t *testing.T) {
	fake := &fakeBaseNodeServer{blocks: blocksAt(998)}
	client := startFakeServers(t, fake)

	got, err := client.GetBlockByHeight(context.Background(), []uint64{998, 999})
	if !errors.Is(err, errBadBlockBatch) || !strings.Contains(err.Error(), "l1[0]") || got != nil {
		t.Fatalf("GetBlockByHeight() = %v, %v, want l1[0]'s bad batch", got, err)
	}
}

// TestGetBlockByHeight_ShortAnswerFailsOver: a host behind the tip answers without
// the newest block, and the next host, which has it, is asked.
func TestGetBlockByHeight_ShortAnswerFailsOver(t *testing.T) {
	lagging := &fakeBaseNodeServer{blocks: blocksAt(10, 11)}
	current := &fakeBaseNodeServer{blocks: blocksAt(10, 11, 12)}
	client := startFakeServers(t, lagging, current)

	got, err := client.GetBlockByHeight(context.Background(), []uint64{10, 11, 12})
	if err != nil || len(got) != 3 {
		t.Fatalf("GetBlockByHeight() = %v, %v, want the three blocks from l1[1]", got, err)
	}
	if lagging.called("GetBlocks") != 1 || current.called("GetBlocks") != 1 {
		t.Errorf("GetBlocks calls: l1[0] %d, l1[1] %d, want one each", lagging.called("GetBlocks"), current.called("GetBlocks"))
	}
}

// TestGetBlockByHeight_MoreBlocksThanAskedIsAnError: an answer with a block past
// the ones asked for is refused without reading the rest of it.
func TestGetBlockByHeight_MoreBlocksThanAskedIsAnError(t *testing.T) {
	fake := &fakeBaseNodeServer{blocks: blocksAt(5), extra: []*tari_generated.Block{blocksAt(6)[6], blocksAt(7)[7]}}
	client := startFakeServers(t, fake)

	if got, err := client.GetBlockByHeight(context.Background(), []uint64{5}); !errors.Is(err, errBadBlockBatch) || !strings.Contains(err.Error(), "more blocks") {
		t.Fatalf("GetBlockByHeight() = %v, %v, want a bad batch for the extra block", got, err)
	}
}

// TestGetBlockByHeight_RefusesHeightsANodeWouldNotServeAsAsked: more heights than a
// node serves, heights out of order or repeated are refused before any host is
// asked; no heights asks for nothing (a node would answer with its tip block).
func TestGetBlockByHeight_RefusesHeightsANodeWouldNotServeAsAsked(t *testing.T) {
	fake := &fakeBaseNodeServer{blocks: blocksAt(1, 2, 3)}
	client := startFakeServers(t, fake)

	tooMany := make([]uint64, GetBlocksMaxHeights+1)
	for i := range tooMany {
		tooMany[i] = uint64(i + 1)
	}
	for name, heights := range map[string][]uint64{
		"too many":     tooMany,
		"out of order": {1, 3, 2},
		"repeated":     {1, 2, 2},
	} {
		if got, err := client.GetBlockByHeight(context.Background(), heights); err == nil {
			t.Errorf("%s: GetBlockByHeight() = %v, nil, want an error", name, got)
		}
	}
	got, err := client.GetBlockByHeight(context.Background(), nil)
	if err != nil || got == nil || len(got) != 0 {
		t.Errorf("GetBlockByHeight(nil) = %v, %v, want an empty list", got, err)
	}
	if n := fake.called("GetBlocks"); n != 0 {
		t.Errorf("GetBlocks called %d time(s), want none", n)
	}

	// Exactly GetBlocksMaxHeights heights is allowed through to the node.
	exact := tooMany[:GetBlocksMaxHeights]
	if _, err := client.GetBlockByHeight(context.Background(), exact); errors.Is(err, errBadBlockBatch) && fake.called("GetBlocks") == 1 {
		// The fake holds three of them, so the batch is short: the request was sent.
	} else {
		t.Errorf("GetBlockByHeight(%d heights) = %v, want it sent and the short answer refused", GetBlocksMaxHeights, err)
	}
}

// TestGetTipInfo_FailoverAcrossHosts confirms a failing first host doesn't fail the
// whole call when a second, working host is configured - same multi-host contract
// go-tari-explorer/internal/nodeclient guarantees.
func TestGetTipInfo_FailoverAcrossHosts(t *testing.T) {
	failing := &fakeBaseNodeServer{fail: true}
	working := &fakeBaseNodeServer{tip: &tari_generated.TipInfoResponse{
		Metadata: &tari_generated.MetaData{BestBlockHeight: 777},
	}}
	client := startFakeServers(t, failing, working)

	got, err := client.GetTipInfo(context.Background())
	if err != nil {
		t.Fatalf("GetTipInfo: %v (want failover to the second, working host to succeed)", err)
	}
	if got.GetMetadata().GetBestBlockHeight() != 777 {
		t.Fatalf("BestBlockHeight = %d, want 777", got.GetMetadata().GetBestBlockHeight())
	}

	// The cursor now prefers the working host: a second call does not fail over.
	if _, err := client.GetTipInfo(context.Background()); err != nil {
		t.Fatalf("second GetTipInfo: %v", err)
	}
	if n := failing.called("GetTipInfo"); n != 1 {
		t.Errorf("failing host asked %d time(s), want once", n)
	}
}

// TestGetTipInfo_AllHostsFail confirms every configured host failing surfaces a
// single wrapped error mentioning every host, not a silent zero-value success.
func TestGetTipInfo_AllHostsFail(t *testing.T) {
	client := startFakeServers(t, &fakeBaseNodeServer{fail: true}, &fakeBaseNodeServer{fail: true})

	_, err := client.GetTipInfo(context.Background())
	if err == nil {
		t.Fatal("expected an error when every configured host fails, got nil")
	}
	for _, label := range []string{"l1[0]", "l1[1]"} {
		if !strings.Contains(err.Error(), label) {
			t.Errorf("error %q does not name %s", err, label)
		}
	}
	if !strings.Contains(err.Error(), "; l1[1]: ") || strings.Contains(err.Error(), "\n") {
		t.Errorf("error %q, want each host's failure on one line", err)
	}
	var grpcErr interface{ GRPCStatus() *status.Status }
	if !errors.As(err, &grpcErr) || grpcErr.GRPCStatus().Code() != codes.DeadlineExceeded {
		t.Errorf("error %q does not wrap the hosts' errors", err)
	}
	if strings.Contains(err.Error(), "passthrough:") {
		t.Errorf("error %q names a configured target, want only labels", err)
	}
}

// TestL1Hosts_DialErrorQuotesNoTarget confirms a host gRPC refuses to dial is named
// by its label alone, on both paths that dial: gRPC's message quotes the whole
// target, which here carries a user name and password.
func TestL1Hosts_DialErrorQuotesNoTarget(t *testing.T) {
	client, err := NewGRPCClient([]string{"unix://alice:s3cret@x\x7fy"}, testL1Network)
	if err != nil {
		t.Fatal(err)
	}
	_, checkErr := client.CheckNetwork(context.Background())
	_, callErr := client.GetTipInfo(context.Background())
	for name, err := range map[string]error{"CheckNetwork": checkErr, "GetTipInfo": callErr} {
		if err == nil || !strings.Contains(err.Error(), "l1[0]: dial: ") {
			t.Errorf("%s() error = %v, want a dial error naming l1[0]", name, err)
			continue
		}
		for _, leak := range []string{"alice", "s3cret", "unix:"} {
			if strings.Contains(err.Error(), leak) {
				t.Errorf("%s() error %q contains %q", name, err, leak)
			}
		}
	}
}

func TestNewGRPCClient_RefusesBadArguments(t *testing.T) {
	if _, err := NewGRPCClient(nil, testL1Network); err == nil {
		t.Error("NewGRPCClient with no hosts: want an error")
	}
	if _, err := NewGRPCClient([]string{"127.0.0.1:18142"}, ootle.Network(0x7f)); err == nil {
		t.Error("NewGRPCClient with an unknown network: want an error")
	}
	for _, n := range ootle.Networks() {
		if _, err := NewGRPCClient([]string{"127.0.0.1:18142"}, n); err != nil {
			t.Errorf("NewGRPCClient(%s): %v", n, err)
		}
	}
}

// TestGRPCClient_ChecksTheNetworkOnceBeforeFirstUse: a host is asked for its
// network before its first call, and the answer holds for later calls.
func TestGRPCClient_ChecksTheNetworkOnceBeforeFirstUse(t *testing.T) {
	fake := &fakeBaseNodeServer{blocks: blocksAt(1)}
	client := startFakeServers(t, fake)

	for i := 0; i < 3; i++ {
		if _, err := client.GetTipInfo(context.Background()); err != nil {
			t.Fatalf("GetTipInfo #%d: %v", i+1, err)
		}
	}
	if _, err := client.GetBlockByHeight(context.Background(), []uint64{1}); err != nil {
		t.Fatalf("GetBlockByHeight: %v", err)
	}
	if n := fake.called("GetVersion"); n != 1 {
		t.Errorf("GetVersion asked %d time(s), want once", n)
	}
}

// TestL1Hosts_WrongNetworkRefused: a base node of another network fails the check
// with ErrWrongNetwork, and is never asked for a tip or blocks.
func TestL1Hosts_WrongNetworkRefused(t *testing.T) {
	cases := []struct {
		name   string
		report uint32
		want   string
	}{
		{"another network", uint32(ootle.Igor.Byte()), "reports igor (0x24)"},
		{"mainnet, the zero value", uint32(ootle.MainNet.Byte()), "reports mainnet (0x00)"},
		{"unknown byte", 0x7f, "reports unknown network byte 0x7f"},
		{"not a byte", 0x126, "reports network value 294"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fake := &fakeBaseNodeServer{}
			fake.reportNetwork(tc.report)
			client := startFakeServers(t, fake)

			confirmed, err := client.CheckNetwork(context.Background())
			if !errors.Is(err, ErrWrongNetwork) {
				t.Fatalf("CheckNetwork = %d, %v; want ErrWrongNetwork", confirmed, err)
			}
			if confirmed != 0 {
				t.Errorf("confirmed = %d, want 0", confirmed)
			}
			for _, want := range []string{tc.want, "burnclaim runs on esmeralda (0x26)", "l1[0] reports"} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error %q does not contain %q", err, want)
				}
			}

			if _, err := client.GetTipInfo(context.Background()); !errors.Is(err, ErrWrongNetwork) {
				t.Errorf("GetTipInfo after the check: %v, want ErrWrongNetwork", err)
			}
			if _, err := client.GetBlockByHeight(context.Background(), []uint64{1}); !errors.Is(err, ErrWrongNetwork) {
				t.Errorf("GetBlockByHeight after the check: %v, want ErrWrongNetwork", err)
			}
			if _, err := client.CheckNetwork(context.Background()); !errors.Is(err, ErrWrongNetwork) {
				t.Errorf("CheckNetwork again: %v, want ErrWrongNetwork", err)
			}
			if n := fake.called("GetTipInfo") + fake.called("GetBlocks"); n != 0 {
				t.Errorf("the wrong-network host was asked for data %d time(s)", n)
			}
			if n := fake.called("GetVersion"); n != 1 {
				t.Errorf("GetVersion asked %d time(s), want once", n)
			}
		})
	}
}

// TestL1Hosts_WrongNetworkIsNotHiddenByAWorkingHost: one host of another network
// stops every call, even with a host of the right network configured: it is a
// configuration error, not a failed host. CheckNetwork stops at that host and
// reports it once.
func TestL1Hosts_WrongNetworkIsNotHiddenByAWorkingHost(t *testing.T) {
	for _, wrongFirst := range []bool{false, true} {
		t.Run(fmt.Sprintf("wrong host first %v", wrongFirst), func(t *testing.T) {
			right := &fakeBaseNodeServer{}
			wrong := &fakeBaseNodeServer{}
			wrong.reportNetwork(uint32(ootle.Igor.Byte()))
			fakes, wantConfirmed := []*fakeBaseNodeServer{right, wrong}, 1
			if wrongFirst {
				fakes, wantConfirmed = []*fakeBaseNodeServer{wrong, right}, 0
			}
			client := startFakeServers(t, fakes...)

			confirmed, err := client.CheckNetwork(context.Background())
			if !errors.Is(err, ErrWrongNetwork) || confirmed != wantConfirmed {
				t.Fatalf("CheckNetwork = %d, %v; want %d confirmed, then ErrWrongNetwork", confirmed, err, wantConfirmed)
			}
			if n := strings.Count(err.Error(), "reports"); n != 1 {
				t.Errorf("CheckNetwork error %q reports %d host(s), want the wrong one once", err, n)
			}
			if wrongFirst && right.called("GetVersion") != 0 {
				t.Error("CheckNetwork asked a host after finding one of another network")
			}
			if _, err := client.GetTipInfo(context.Background()); !errors.Is(err, ErrWrongNetwork) {
				t.Errorf("GetTipInfo: %v, want ErrWrongNetwork", err)
			}
			if n := right.called("GetTipInfo") + wrong.called("GetTipInfo"); n != 0 {
				t.Errorf("hosts asked for a tip %d time(s) after a wrong-network host was found", n)
			}
		})
	}
}

// TestL1Hosts_UncheckedHostIsCheckedBeforeFirstUse: a host that could not be asked at
// startup is asked before it is first used, and refused then if it is on another
// network.
func TestL1Hosts_UncheckedHostIsCheckedBeforeFirstUse(t *testing.T) {
	late := &fakeBaseNodeServer{}
	late.failVersion(status.Error(codes.Unavailable, "connection refused"))
	right := &fakeBaseNodeServer{}
	client := startFakeServers(t, late, right)

	confirmed, err := client.CheckNetwork(context.Background())
	if confirmed != 1 || err == nil || errors.Is(err, ErrWrongNetwork) {
		t.Fatalf("CheckNetwork = %d, %v; want 1 confirmed and the unreachable host's error", confirmed, err)
	}
	if !strings.Contains(err.Error(), "l1[0]: network check:") || strings.Contains(err.Error(), "l1[1]") {
		t.Errorf("CheckNetwork error %q, want only the first host's failed check", err)
	}

	// The first host comes up on another network. The failover cursor is still on
	// it, so the next call asks it first.
	late.failVersion(nil)
	late.reportNetwork(uint32(ootle.StageNet.Byte()))
	if _, err := client.GetTipInfo(context.Background()); !errors.Is(err, ErrWrongNetwork) {
		t.Fatalf("GetTipInfo: %v, want ErrWrongNetwork", err)
	}
	if n := late.called("GetTipInfo") + right.called("GetTipInfo"); n != 0 {
		t.Errorf("hosts asked for a tip %d time(s), want none", n)
	}
}

// TestL1Hosts_HostWhoseCheckFailsIsNotUsed: a host whose check fails is skipped like
// a failed call, asked again on the next call, and used once it passes.
func TestL1Hosts_HostWhoseCheckFailsIsNotUsed(t *testing.T) {
	denied := &fakeBaseNodeServer{tip: &tari_generated.TipInfoResponse{
		Metadata: &tari_generated.MetaData{BestBlockHeight: 1},
	}}
	denied.failVersion(status.Error(codes.PermissionDenied, "`GetVersion` method not made available"))
	right := &fakeBaseNodeServer{tip: &tari_generated.TipInfoResponse{
		Metadata: &tari_generated.MetaData{BestBlockHeight: 2},
	}}
	client := startFakeServers(t, denied, right)

	tip, err := client.GetTipInfo(context.Background())
	if err != nil {
		t.Fatalf("GetTipInfo: %v", err)
	}
	if tip.GetMetadata().GetBestBlockHeight() != 2 {
		t.Errorf("tip from height %d, want the checked host's 2", tip.GetMetadata().GetBestBlockHeight())
	}
	if n := denied.called("GetTipInfo"); n != 0 {
		t.Errorf("the unchecked host was asked for a tip %d time(s)", n)
	}

	// With only the unchecked host, the call fails and says why.
	alone := startFakeServers(t, denied)
	_, err = alone.GetTipInfo(context.Background())
	if err == nil || errors.Is(err, ErrWrongNetwork) {
		t.Fatalf("GetTipInfo through the unchecked host alone: %v, want a failed check", err)
	}
	if !strings.Contains(err.Error(), "does not allow GetVersion") {
		t.Errorf("error %q does not say GetVersion is not allowed", err)
	}

	// Once the host answers, it is checked and used.
	denied.failVersion(nil)
	tip, err = alone.GetTipInfo(context.Background())
	if err != nil {
		t.Fatalf("GetTipInfo after the host allowed GetVersion: %v", err)
	}
	if tip.GetMetadata().GetBestBlockHeight() != 1 {
		t.Errorf("tip from height %d, want 1", tip.GetMetadata().GetBestBlockHeight())
	}
}

// TestL1Hosts_NetworkRecheckedAfterInterval: a host's check holds for
// NetworkRecheckAfter; after that it is asked again, and refused if its network
// changed.
func TestL1Hosts_NetworkRecheckedAfterInterval(t *testing.T) {
	fake := &fakeBaseNodeServer{}
	client := startFakeServers(t, fake)
	now := time.Date(2026, 12, 13, 0, 0, 0, 0, time.UTC)
	client.now = func() time.Time { return now }

	tipCall := func() error {
		_, err := client.GetTipInfo(context.Background())
		return err
	}
	if err := tipCall(); err != nil {
		t.Fatalf("first call: %v", err)
	}
	now = now.Add(NetworkRecheckAfter - time.Second)
	if err := tipCall(); err != nil {
		t.Fatalf("call within the interval: %v", err)
	}
	if n := fake.called("GetVersion"); n != 1 {
		t.Fatalf("GetVersion asked %d time(s) within the interval, want once", n)
	}

	now = now.Add(2 * time.Second)
	if err := tipCall(); err != nil {
		t.Fatalf("call after the interval: %v", err)
	}
	if n := fake.called("GetVersion"); n != 2 {
		t.Fatalf("GetVersion asked %d time(s) after the interval, want twice", n)
	}

	fake.reportNetwork(uint32(ootle.NextNet.Byte()))
	now = now.Add(NetworkRecheckAfter)
	if err := tipCall(); !errors.Is(err, ErrWrongNetwork) {
		t.Fatalf("call after the host changed network: %v, want ErrWrongNetwork", err)
	}
	if n := fake.called("GetTipInfo"); n != 3 {
		t.Errorf("GetTipInfo served %d time(s), want 3 (none after the change)", n)
	}
}

func TestCheckNetwork_CountsConfirmedHosts(t *testing.T) {
	down := &fakeBaseNodeServer{}
	down.failVersion(status.Error(codes.Unavailable, "connection refused"))
	client := startFakeServers(t, &fakeBaseNodeServer{}, down, &fakeBaseNodeServer{})

	confirmed, err := client.CheckNetwork(context.Background())
	if confirmed != 2 {
		t.Errorf("confirmed = %d, want 2", confirmed)
	}
	if err == nil || errors.Is(err, ErrWrongNetwork) || !strings.Contains(err.Error(), "l1[1]: network check:") {
		t.Errorf("CheckNetwork error = %v, want the second host's failed check", err)
	}
	if status.Code(err) != codes.Unavailable {
		t.Errorf("status code of %v = %s, want Unavailable kept for callers", err, status.Code(err))
	}

	all := startFakeServers(t, &fakeBaseNodeServer{}, &fakeBaseNodeServer{})
	if confirmed, err := all.CheckNetwork(context.Background()); confirmed != 2 || err != nil {
		t.Errorf("CheckNetwork over two right hosts = %d, %v; want 2, nil", confirmed, err)
	}
}

// returnsWithin runs call and fails t unless it returns within limit. A call still
// blocked then is ended by the test's cleanup, which stops the fake servers.
func returnsWithin(t *testing.T, limit time.Duration, call func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		call()
	}()
	select {
	case <-done:
	case <-time.After(limit):
		t.Fatalf("the call did not return within %s: a host that never answers held it", limit)
	}
}

// TestGetTipInfo_HungHostFailsOverAtItsDeadline: a host that never answers, either
// its network check or the call itself, is a failed host once CallTimeout has
// passed, though the caller's context has no deadline, and the next host is asked.
func TestGetTipInfo_HungHostFailsOverAtItsDeadline(t *testing.T) {
	for _, method := range []string{"GetTipInfo", "GetVersion"} {
		t.Run(method, func(t *testing.T) {
			hung := &fakeBaseNodeServer{hangs: map[string]bool{method: true}}
			working := &fakeBaseNodeServer{tip: &tari_generated.TipInfoResponse{
				Metadata: &tari_generated.MetaData{BestBlockHeight: 777},
			}}
			client := startFakeServers(t, hung, working)
			client.CallTimeout = 200 * time.Millisecond

			var tip *tari_generated.TipInfoResponse
			var err error
			returnsWithin(t, 10*time.Second, func() { tip, err = client.GetTipInfo(context.Background()) })
			if err != nil {
				t.Fatalf("GetTipInfo: %v, want l1[1]'s tip", err)
			}
			if got := tip.GetMetadata().GetBestBlockHeight(); got != 777 {
				t.Errorf("BestBlockHeight = %d, want l1[1]'s 777", got)
			}
			if n := hung.called(method); n != 1 {
				t.Errorf("the hung host was asked %d time(s), want once", n)
			}
		})
	}
}

// TestGetTipInfo_HungHostAloneFailsTheCall: with no other host to ask, the call
// fails once the host's deadline has passed, and says which host and which deadline.
func TestGetTipInfo_HungHostAloneFailsTheCall(t *testing.T) {
	client := startFakeServers(t, &fakeBaseNodeServer{hangs: map[string]bool{"GetTipInfo": true}})
	client.CallTimeout = 200 * time.Millisecond

	var err error
	returnsWithin(t, 10*time.Second, func() { _, err = client.GetTipInfo(context.Background()) })
	if err == nil || !strings.Contains(err.Error(), "l1[0]: ") || !strings.Contains(err.Error(), "no answer within 200ms") {
		t.Fatalf("GetTipInfo error = %v, want l1[0]'s missed deadline", err)
	}
	if status.Code(err) != codes.DeadlineExceeded {
		t.Errorf("status code of %v = %s, want DeadlineExceeded", err, status.Code(err))
	}
}

// TestGetBlockByHeight_StalledStreamFailsOverAtItsDeadline: a host that sends part
// of a batch and then stalls is a failed host once BlocksTimeout has passed (not
// CallTimeout, which bounds unary calls), and the next host's blocks are used.
func TestGetBlockByHeight_StalledStreamFailsOverAtItsDeadline(t *testing.T) {
	stalled := &fakeBaseNodeServer{blocks: blocksAt(10, 11, 12), hangs: map[string]bool{"GetBlocks": true}}
	working := &fakeBaseNodeServer{blocks: blocksAt(10, 11, 12)}
	client := startFakeServers(t, stalled, working)
	client.CallTimeout = time.Hour
	client.BlocksTimeout = 200 * time.Millisecond

	var got []*tari_generated.Block
	var err error
	returnsWithin(t, 10*time.Second, func() { got, err = client.GetBlockByHeight(context.Background(), []uint64{10, 11, 12}) })
	if err != nil || len(got) != 3 {
		t.Fatalf("GetBlockByHeight() = %v, %v, want l1[1]'s three blocks", got, err)
	}
	if stalled.called("GetBlocks") != 1 || working.called("GetBlocks") != 1 {
		t.Errorf("GetBlocks calls: l1[0] %d, l1[1] %d, want one each", stalled.called("GetBlocks"), working.called("GetBlocks"))
	}
}

// TestCheckNetwork_HungHostIsAFailedCheck: at startup, a host whose GetVersion never
// answers is reported unchecked once CallTimeout has passed, and the others are
// still asked.
func TestCheckNetwork_HungHostIsAFailedCheck(t *testing.T) {
	hung := &fakeBaseNodeServer{hangs: map[string]bool{"GetVersion": true}}
	client := startFakeServers(t, hung, &fakeBaseNodeServer{})
	client.CallTimeout = 200 * time.Millisecond

	var confirmed int
	var err error
	returnsWithin(t, 10*time.Second, func() { confirmed, err = client.CheckNetwork(context.Background()) })
	if confirmed != 1 || err == nil || errors.Is(err, ErrWrongNetwork) {
		t.Fatalf("CheckNetwork = %d, %v; want 1 confirmed and l1[0]'s missed deadline", confirmed, err)
	}
	if !strings.Contains(err.Error(), "l1[0]: network check:") || !strings.Contains(err.Error(), "no answer within 200ms") {
		t.Errorf("CheckNetwork error %q, want l1[0]'s network check and its deadline named", err)
	}
}

func TestGRPCClient_TimeoutsDefault(t *testing.T) {
	client, err := NewGRPCClient([]string{"127.0.0.1:18142"}, testL1Network)
	if err != nil {
		t.Fatal(err)
	}
	if client.callTimeout() != DefaultL1CallTimeout || client.blocksTimeout() != DefaultL1BlocksTimeout {
		t.Errorf("unset timeouts = %s, %s; want the defaults", client.callTimeout(), client.blocksTimeout())
	}
	client.CallTimeout, client.BlocksTimeout = time.Second, 2*time.Second
	if client.callTimeout() != time.Second || client.blocksTimeout() != 2*time.Second {
		t.Errorf("set timeouts = %s, %s; want 1s, 2s", client.callTimeout(), client.blocksTimeout())
	}
}

// pastDeadline is a context whose deadline has passed but whose timer has not yet
// fired, as gRPC can see it when a host's DeadlineExceeded arrives first.
type pastDeadline struct {
	context.Context
	deadline time.Time
}

func (c pastDeadline) Deadline() (time.Time, bool) { return c.deadline, true }

func TestNoteTimeout(t *testing.T) {
	failed := errors.New("rpc error")
	past := time.Now().Add(-time.Millisecond)
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	for _, c := range []struct {
		name            string
		ctx, attemptCtx context.Context
		err             error
		noted           bool
	}{
		{"no error", context.Background(), pastDeadline{context.Background(), past}, nil, false},
		{"deadline passed, timer not yet fired", context.Background(), pastDeadline{context.Background(), past}, failed, true},
		{"deadline not reached", context.Background(), pastDeadline{context.Background(), time.Now().Add(time.Hour)}, failed, false},
		{"no deadline", context.Background(), context.Background(), failed, false},
		{"caller cancelled", cancelled, pastDeadline{context.Background(), past}, failed, false},
		{"the caller's deadline", pastDeadline{context.Background(), past}, pastDeadline{context.Background(), past}, failed, false},
	} {
		got := noteTimeout(c.ctx, c.attemptCtx, 5*time.Second, c.err)
		if !errors.Is(got, c.err) {
			t.Errorf("%s: noteTimeout = %v, want it to wrap %v", c.name, got, c.err)
		}
		if noted := got != nil && strings.Contains(got.Error(), "no answer within 5s"); noted != c.noted {
			t.Errorf("%s: noteTimeout = %v, noted %t, want %t", c.name, got, noted, c.noted)
		}
	}
}

// TestGetTipInfo_AnswerWithoutMetadataFailsOver: a tip answer without chain metadata
// is that host's failure, never height 0, and the next host is asked.
func TestGetTipInfo_AnswerWithoutMetadataFailsOver(t *testing.T) {
	empty := &fakeBaseNodeServer{tip: &tari_generated.TipInfoResponse{}}
	working := &fakeBaseNodeServer{tip: &tari_generated.TipInfoResponse{
		Metadata: &tari_generated.MetaData{BestBlockHeight: 777},
	}}
	client := startFakeServers(t, empty, working)

	tip, err := client.GetTipInfo(context.Background())
	if err != nil || tip.GetMetadata().GetBestBlockHeight() != 777 {
		t.Fatalf("GetTipInfo = %v, %v; want l1[1]'s tip 777", tip, err)
	}
	if n := empty.called("GetTipInfo"); n != 1 {
		t.Errorf("l1[0] asked %d time(s), want once", n)
	}

	alone := startFakeServers(t, empty)
	if tip, err := alone.GetTipInfo(context.Background()); !errors.Is(err, errNoChainMetadata) || !strings.Contains(err.Error(), "l1[0]: ") || tip != nil {
		t.Fatalf("GetTipInfo through l1[0] alone = %v, %v; want l1[0]'s answer without metadata refused", tip, err)
	}
}
