// Go-plugin shim for Cosmos SDK 0.50. Keep the node callback independent of WAN I/O.
package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log"
	"os"
	"strconv"
	"sync"
	"time"

	streaming "cosmossdk.io/store/streaming/abci"
	store "cosmossdk.io/store/types"
	abci "github.com/cometbft/cometbft/abci/types"
	"github.com/hashicorp/go-plugin"
)

type listener struct {
	mu        sync.Mutex
	dir       string
	network   string
	id        uint16
	pending   *Block
	evm       bool
	authority []string
}

var _ store.ABCIListener = (*listener)(nil)

func events(input []abci.Event) []Event {
	out := make([]Event, 0, len(input))
	for _, e := range input {
		event := Event{Kind: e.Type}
		for _, a := range e.Attributes {
			event.Attributes = append(event.Attributes, Attribute{Key: a.Key, Value: a.Value})
		}
		out = append(out, event)
	}
	return out
}

func (l *listener) ListenFinalizeBlock(_ context.Context, req abci.RequestFinalizeBlock, res abci.ResponseFinalizeBlock) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.pending != nil {
		return fmt.Errorf("missing commit for %d", l.pending.Height)
	}
	if len(req.Txs) != len(res.TxResults) {
		return fmt.Errorf("wrong transaction result count at height %d", req.Height)
	}
	b := &Block{Type: "block", Chain: l.id, Network: l.network, Height: req.Height,
		AuthorityModules: l.authority,
		Time:             req.Time.UnixMilli(), Hash: hex.EncodeToString(req.Hash), Events: events(res.Events)}
	for i, result := range res.TxResults {
		if result == nil {
			return fmt.Errorf("missing result for transaction %d", i)
		}
		hash := sha256.Sum256(req.Txs[i])
		if result.Code == 0 && selectAuthority(l.authority, req.Txs[i]) {
			b.AuthorityTxs = append(b.AuthorityTxs, SDKResult{Index: uint32(i), Data: append([]byte(nil), req.Txs[i]...)})
		}
		if l.evm && result.Code == 0 && len(result.Data) > 0 {
			b.SDKResults = append(b.SDKResults, SDKResult{Index: uint32(i), Data: append([]byte(nil), result.Data...)})
		}
		b.Executions = append(b.Executions, Execution{Hash: hex.EncodeToString(hash[:]), Code: result.Code, Events: events(result.Events)})
	}
	l.pending = b
	return nil
}

func (l *listener) ListenCommit(_ context.Context, _ abci.ResponseCommit, changes []*store.StoreKVPair) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.pending == nil {
		return fmt.Errorf("commit without finalized block")
	}
	block := *l.pending
	block.Observed = time.Now().UnixMilli()
	for _, kv := range changes {
		if kv == nil || len(kv.Key) == 0 {
			return fmt.Errorf("invalid change set")
		}
		switch kv.StoreKey {
		case "bank", "staking", "distribution", "exchange", "subaccounts", "ibc", "wasm", "evm":
		default:
			if !authorityStore(l.authority, kv.StoreKey, kv.Key[0]) {
				continue
			}
		}
		block.Changes = append(block.Changes, KV{Store: kv.StoreKey, Key: hex.EncodeToString(kv.Key), Value: hex.EncodeToString(kv.Value), Delete: kv.Delete})
	}
	if err := persist(l.dir, block); err != nil {
		return err
	}
	l.pending = nil
	return nil
}

func main() {
	id, err := strconv.ParseUint(os.Getenv("INDEXER_CHAIN_ID"), 10, 16)
	dir, network := os.Getenv("INDEXER_SPOOL"), os.Getenv("INDEXER_NETWORK")
	if err != nil || id == 0 || dir == "" || network == "" {
		log.Fatal("set INDEXER_CHAIN_ID, INDEXER_NETWORK and INDEXER_SPOOL")
	}
	modules, err := authorityModules(os.Getenv("INDEXER_AUTHORITY"))
	if err != nil {
		log.Fatal(err)
	}
	l := &listener{dir: dir, network: network, id: uint16(id), evm: os.Getenv("INDEXER_EVM_RESULTS") == "1", authority: modules}
	plugin.Serve(&plugin.ServeConfig{HandshakeConfig: streaming.Handshake,
		Plugins:    map[string]plugin.Plugin{"abci": &streaming.ListenerGRPCPlugin{Impl: l}},
		GRPCServer: plugin.DefaultGRPCServer})
}
