package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"cosmossdk.io/log"
	streaming "cosmossdk.io/store/streaming/abci"
	store "cosmossdk.io/store/types"
	abci "github.com/cometbft/cometbft/abci/types"
	"github.com/hashicorp/go-plugin"
)

type blockContext struct {
	context.Context
	height int64
}

var _ store.Context = (*blockContext)(nil)

func (c *blockContext) BlockHeight() int64                     { return c.height }
func (*blockContext) Logger() log.Logger                       { return log.NewNopLogger() }
func (*blockContext) StreamingManager() store.StreamingManager { return store.StreamingManager{} }

// Run the real Serve path under the SDK's gRPC handshake in an isolated child.
func TestPluginProcess(t *testing.T) {
	if os.Getenv("INDEXER_ADR038_TEST_HELPER") == "1" {
		main()
	}
}

func TestEVMResultCapture(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		sink := &listener{evm: enabled}
		req := abci.RequestFinalizeBlock{Height: 11, Txs: [][]byte{{1}, {2}, {3}}}
		response := abci.ResponseFinalizeBlock{TxResults: []*abci.ExecTxResult{
			{}, {Data: []byte{42}}, {Data: []byte{43}, Code: 1},
		}}
		if err := sink.ListenFinalizeBlock(context.Background(), req, response); err != nil {
			t.Fatal(err)
		}
		response.TxResults[1].Data[0] = 99
		captured := sink.pending.SDKResults
		if enabled {
			if len(captured) != 1 || captured[0].Index != 1 || !bytes.Equal(captured[0].Data, []byte{42}) {
				t.Fatal("expected one successful SDK result and stable index")
			}
		} else if len(captured) != 0 {
			t.Fatal("unexpected response capture")
		}
	}
}

func TestPluginRoundTrip(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("INDEXER_ADR038_TEST_HELPER", "1")
	t.Setenv("INDEXER_CHAIN_ID", "1")
	t.Setenv("INDEXER_NETWORK", "hub-demo")
	t.Setenv("INDEXER_SPOOL", dir)
	client := plugin.NewClient(&plugin.ClientConfig{
		HandshakeConfig:  streaming.Handshake,
		Plugins:          map[string]plugin.Plugin{"abci": &streaming.ListenerGRPCPlugin{}},
		AllowedProtocols: []plugin.Protocol{plugin.ProtocolGRPC},
		Cmd:              exec.Command(os.Args[0], "-test.run=^TestPluginProcess$"),
		StartTimeout:     15 * time.Second,
	})
	defer client.Kill()
	rpc, err := client.Client()
	if err != nil {
		t.Fatal(err)
	}
	instance, err := rpc.Dispense("abci")
	if err != nil {
		t.Fatal(err)
	}
	listener := instance.(store.ABCIListener)
	parent, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	ctx := &blockContext{Context: parent, height: 100}
	defer cancel()
	if listener.ListenCommit(ctx, abci.ResponseCommit{}, nil) == nil {
		t.Fatal("commit without FinalizeBlock")
	}
	key := append([]byte{2, 20}, bytes.Repeat([]byte{17}, 20)...)
	key = append(key, []byte("uatom")...)
	var records bytes.Buffer
	for i := 1; i <= 3; i++ {
		ctx.height = int64(100 + i)
		req := abci.RequestFinalizeBlock{Height: int64(100 + i), Hash: bytes.Repeat([]byte{byte(i)}, 32),
			Time: time.UnixMilli(1800000000000 + int64(i)*6000)}
		res := abci.ResponseFinalizeBlock{}
		if i == 2 {
			req.Txs = [][]byte{[]byte("synthetic transfer")}
			res.TxResults = []*abci.ExecTxResult{{Events: []abci.Event{{Type: "transfer", Attributes: []abci.EventAttribute{
				{Key: "recipient", Value: "cosmos1zyg3zyg3zyg3zyg3zyg3zyg3zyg3zyg3pahzj0"},
			}}}}}
		}
		if err = listener.ListenFinalizeBlock(ctx, req, res); err != nil {
			t.Fatal(err)
		}
		name := filepath.Join(dir, fmt.Sprintf("%020d.json", req.Height))
		if _, err = os.Stat(name); !os.IsNotExist(err) {
			t.Fatal("published before commit")
		}
		kv := &store.StoreKVPair{StoreKey: "bank", Key: key, Value: []byte(fmt.Sprint((40 + i) * 1000000))}
		if i == 3 {
			kv.Value = nil
			kv.Delete = true
		}
		if err = listener.ListenCommit(ctx, abci.ResponseCommit{}, []*store.StoreKVPair{kv, {StoreKey: "unrelated", Key: []byte{1}}}); err != nil {
			t.Fatal(err)
		}
		raw, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		var b Block
		if err = json.Unmarshal(raw, &b); err != nil {
			t.Fatal(err)
		}
		if b.Chain != 1 || b.Network != "hub-demo" || b.Height != req.Height || b.Observed == 0 || b.Hash != hex.EncodeToString(req.Hash) ||
			len(b.Changes) != 1 || b.Changes[0].Key != hex.EncodeToString(key) || b.Changes[0].Delete != kv.Delete {
			t.Fatal("invalid committed changes")
		}
		if i == 2 {
			h := sha256.Sum256(req.Txs[0])
			if len(b.Executions) != 1 || b.Executions[0].Hash != hex.EncodeToString(h[:]) ||
				b.Executions[0].Events[0].Attributes[0].Key != "recipient" {
				t.Fatal("invalid transaction result")
			}
		}
		records.Write(raw)
		records.WriteByte('\n')
	}
	// Optional fixture for the TLS JetStream integration test in the same job.
	if path := os.Getenv("ADR038_TEST_OUTPUT"); path != "" {
		file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = file.Write(records.Bytes()); err != nil {
			t.Fatal(err)
		}
		if err = file.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestAuthorityEnvelopeIndicesAndOwnership(t *testing.T) {
	l := &listener{authority: []string{"authz"}}
	request := abci.RequestFinalizeBlock{Height: 11, Txs: [][]byte{
		[]byte("/cosmos.bank.v1beta1.MsgSend"), []byte("/cosmos.authz.v1beta1.MsgGrant"), []byte("/cosmos.authz.v1beta1.MsgExec"),
	}}
	response := abci.ResponseFinalizeBlock{TxResults: []*abci.ExecTxResult{{}, {}, {Code: 1}}}
	if err := l.ListenFinalizeBlock(context.Background(), request, response); err != nil {
		t.Fatal(err)
	}
	request.Txs[1][0] = 'x'
	txs := l.pending.AuthorityTxs
	if len(txs) != 1 || txs[0].Index != 1 || string(txs[0].Data) != "/cosmos.authz.v1beta1.MsgGrant" ||
		len(l.pending.AuthorityModules) != 1 || l.pending.AuthorityModules[0] != "authz" {
		t.Fatal("incorrect authority capture")
	}
}
