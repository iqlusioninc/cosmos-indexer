package relaysim

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	streaming "cosmossdk.io/store/streaming/abci"
	store "cosmossdk.io/store/types"
	abci "github.com/cometbft/cometbft/abci/types"
	"github.com/cosmos/cosmos-sdk/codec"
	sdk "github.com/cosmos/cosmos-sdk/types"
	banktypes "github.com/cosmos/cosmos-sdk/x/bank/types"
	ibctesting "github.com/cosmos/ibc-go/v8/testing"
	"github.com/hashicorp/go-plugin"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

// Unlike a full node, SimApp does not run consensus to produce a block hash.
// Fill only the test transport's missing hash before forwarding the SDK event.
type simListener struct{ store.ABCIListener }

func (l simListener) ListenFinalizeBlock(ctx context.Context, req abci.RequestFinalizeBlock, res abci.ResponseFinalizeBlock) error {
	if len(req.Hash) == 0 {
		body, err := req.Marshal()
		if err != nil {
			return err
		}
		hash := sha256.Sum256(body)
		req.Hash = hash[:]
	}
	return l.ABCIListener.ListenFinalizeBlock(ctx, req, res)
}

func listen(t *testing.T, root string, chain *ibctesting.TestChain, id int) {
	t.Helper()
	app := chain.GetSimApp()
	cmd := exec.Command(filepath.Join(os.Getenv("INDEXER_ROOT"), "target", "relay", "cosmos-adr038"))
	cmd.Env = append(os.Environ(), fmt.Sprintf("INDEXER_CHAIN_ID=%d", id), "INDEXER_NETWORK="+chain.ChainID,
		"INDEXER_SPOOL="+filepath.Join(root, fmt.Sprint(id)))
	client := plugin.NewClient(&plugin.ClientConfig{
		HandshakeConfig:  streaming.Handshake,
		Plugins:          map[string]plugin.Plugin{"abci": &streaming.ListenerGRPCPlugin{}},
		AllowedProtocols: []plugin.Protocol{plugin.ProtocolGRPC},
		Cmd:              cmd,
		StartTimeout:     15 * time.Second,
	})
	t.Cleanup(client.Kill)
	conn, err := client.Client()
	require.NoError(t, err)
	instance, err := conn.Dispense("abci")
	require.NoError(t, err)
	pluginListener := simListener{instance.(store.ABCIListener)}
	keys := []store.StoreKey{app.GetKey("bank"), app.GetKey("ibc")}
	app.CommitMultiStore().AddListeners(keys)
	app.SetStreamingManager(store.StreamingManager{ABCIListeners: []store.ABCIListener{pluginListener}, StopNodeOnErr: true})
}

func verifyIndexer(t *testing.T, dir string, path *ibctesting.Path, from, to sdk.AccAddress, remaining, voucher sdk.Coin) {
	t.Helper()
	root := os.Getenv("INDEXER_ROOT")
	expected := []object{}
	for i, ep := range []*ibctesting.Endpoint{path.EndpointA, path.EndpointB} {
		account := []sdk.AccAddress{from, to}[i]
		coin := []sdk.Coin{remaining, voucher}[i]
		expected = append(expected, object{
			"id": i + 1, "network": ep.Chain.ChainID, "channel": ep.ChannelID,
			"user": hex.EncodeToString(account), "denom": coin.Denom, "balance": coin.Amount.String(),
			"last": ep.Chain.App.LastBlockHeight(),
		})
	}
	data, err := json.Marshal(expected)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "expected.json"), data, 0600))
	cmd := exec.Command("python3", "-BEs", filepath.Join(root, "tools", "sim_parity.py"), dir)
	cmd.Dir = root
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "reader comparison: %s", out)
	t.Logf("%s", out)
}

// Exercise the SDK's actual bank gRPC implementation on a reproducible
// population larger than the auditor's sample. The local chain commits no
// additional block while queries target the last committed height.
func TestBankParity(t *testing.T) {
	coord := ibctesting.NewCoordinator(t, 1)
	chain := coord.GetChain(ibctesting.GetChainID(1))
	dir := t.TempDir()
	listen(t, dir, chain, 1)
	const batch = 100
	for start := 0; start < 11000; start += batch {
		outputs := make([]banktypes.Output, batch)
		total := int64(0)
		for j := range outputs {
			seed := sha256.Sum256([]byte(fmt.Sprintf("cosmos-indexer-test-owner-%d", start+j)))
			raw := sdk.AccAddress(seed[:20])
			units := int64(start + j + 1)
			total += units
			outputs[j] = banktypes.Output{Address: raw.String(), Coins: sdk.NewCoins(sdk.NewInt64Coin(sdk.DefaultBondDenom, units))}
		}
		in := banktypes.Input{Address: chain.SenderAccount.GetAddress().String(), Coins: sdk.NewCoins(sdk.NewInt64Coin(sdk.DefaultBondDenom, total))}
		_, err := chain.SendMsgs(banktypes.NewMsgMultiSend(in, outputs))
		require.NoError(t, err)
	}
	app := chain.GetSimApp()
	server := grpc.NewServer(grpc.ForceServerCodec(codec.NewProtoCodec(app.InterfaceRegistry()).GRPCCodec()))
	app.RegisterGRPCServer(server)
	socket, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(server.Stop)
	go func() {
		if err := server.Serve(socket); err != nil {
			t.Errorf("grpc: %v", err)
		}
	}()
	root := os.Getenv("INDEXER_ROOT")
	cmd := exec.Command("python3", "-BEs", filepath.Join(root, "tools", "sim_parity.py"), dir,
		chain.ChainID, "http://"+socket.Addr().String(), fmt.Sprint(chain.App.LastBlockHeight()))
	cmd.Dir = root
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "bank parity: %s", out)
	t.Logf("%s", out)
}
