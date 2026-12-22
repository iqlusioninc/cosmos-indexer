package relaysim

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sync/atomic"
	"testing"

	abci "github.com/cometbft/cometbft/abci/types"
	clienttx "github.com/cosmos/cosmos-sdk/client/tx"
	"github.com/cosmos/cosmos-sdk/codec"
	sdk "github.com/cosmos/cosmos-sdk/types"
	txtypes "github.com/cosmos/cosmos-sdk/types/tx"
	"github.com/cosmos/cosmos-sdk/types/tx/signing"
	authsigning "github.com/cosmos/cosmos-sdk/x/auth/signing"
	ibctesting "github.com/cosmos/ibc-go/v8/testing"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

// This sentry has no consensus network. It accepts one exact, locally
// generated test transaction and dispatches it to SimApp's SDK handlers.
type sentry struct {
	txtypes.UnimplementedServiceServer
	chain               *ibctesting.TestChain
	signed, masked      []byte
	simulations, checks atomic.Int32
}

func (s *sentry) Simulate(_ context.Context, r *txtypes.SimulateRequest) (*txtypes.SimulateResponse, error) {
	if !bytes.Equal(r.TxBytes, s.masked) || r.Tx != nil || s.simulations.Add(1) != 1 {
		return nil, errors.New("expected only the masked transaction")
	}
	info, result, err := s.chain.App.GetBaseApp().Simulate(r.TxBytes)
	if err != nil {
		return nil, err
	}
	return &txtypes.SimulateResponse{GasInfo: &info, Result: result}, nil
}

func (s *sentry) BroadcastTx(_ context.Context, r *txtypes.BroadcastTxRequest) (*txtypes.BroadcastTxResponse, error) {
	if !bytes.Equal(r.TxBytes, s.signed) || r.Mode != txtypes.BroadcastMode_BROADCAST_MODE_SYNC ||
		s.simulations.Load() != 1 || s.checks.Add(1) != 1 {
		return nil, errors.New("unexpected transaction or broadcast mode")
	}
	result, err := s.chain.App.GetBaseApp().CheckTx(&abci.RequestCheckTx{Tx: r.TxBytes})
	if err != nil {
		return nil, err
	}
	digest := sha256.Sum256(r.TxBytes)
	return &txtypes.BroadcastTxResponse{TxResponse: &sdk.TxResponse{Code: result.Code, TxHash: hex.EncodeToString(digest[:])}}, nil
}

func checkSubmission(t *testing.T, c *ibctesting.TestChain, plan []byte, unsigned sdk.Tx) {
	t.Helper()
	builder, err := c.TxConfig.WrapTxBuilder(unsigned)
	require.NoError(t, err)
	signer := c.SenderAccount
	sequence := signer.GetSequence()
	key := c.SenderPrivKey
	mode := signing.SignMode_SIGN_MODE_DIRECT
	require.NoError(t, builder.SetSignatures(signing.SignatureV2{PubKey: key.PubKey(),
		Data: &signing.SingleSignatureData{SignMode: mode}, Sequence: sequence}))
	signerInfo := authsigning.SignerData{Address: signer.GetAddress().String(), ChainID: c.ChainID, AccountNumber: signer.GetAccountNumber(), Sequence: sequence, PubKey: key.PubKey()}
	sig, err := clienttx.SignWithPrivKey(context.Background(), mode, signerInfo, builder, key, c.TxConfig, sequence)
	require.NoError(t, err)
	require.NoError(t, builder.SetSignatures(sig))
	raw, err := c.TxConfig.TxEncoder()(builder.GetTx())
	require.NoError(t, err)
	var tx txtypes.TxRaw
	require.NoError(t, tx.Unmarshal(raw))
	require.Len(t, tx.Signatures, 1)
	tx.Signatures[0] = make([]byte, len(tx.Signatures[0]))
	masked, err := tx.Marshal()
	require.NoError(t, err)
	require.False(t, bytes.Equal(masked, raw))

	socket, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer(grpc.ForceServerCodec(codec.NewProtoCodec(c.GetSimApp().InterfaceRegistry()).GRPCCodec()))
	defer server.Stop()
	service := &sentry{chain: c, signed: raw, masked: masked}
	txtypes.RegisterServiceServer(server, service)
	go func() {
		if err := server.Serve(socket); err != nil {
			t.Errorf("sentry: %v", err)
		}
	}()

	// No private material leaves the SimApp process. The SDK reviews the
	// encoded transaction and sends it to the Rust API on loopback.
	payload, err := json.Marshal(object{"plan": json.RawMessage(plan), "signed": raw, "node": "http://" + socket.Addr().String()})
	require.NoError(t, err)
	root := os.Getenv("INDEXER_ROOT")
	cmd := exec.Command("node", "extension/tests/relay-edge.mjs")
	cmd.Dir = root
	cmd.Stdin = bytes.NewReader(payload)
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "wallet to edge: %s", out)
	require.EqualValues(t, 1, service.simulations.Load())
	require.EqualValues(t, 1, service.checks.Load())
	t.Logf("%s", out)
}
