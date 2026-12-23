package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

type KV struct {
	Store  string `json:"store"`
	Key    string `json:"key"`
	Value  string `json:"value"`
	Delete bool   `json:"delete"`
}
type Attribute struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}
type Event struct {
	Kind       string      `json:"type"`
	Attributes []Attribute `json:"attributes,omitempty"`
}
type Execution struct {
	Hash   string  `json:"hash"`
	Code   uint32  `json:"code"`
	Events []Event `json:"events,omitempty"`
}
type SDKResult struct {
	Index uint32 `json:"index"`
	Data  []byte `json:"data"`
}
type Block struct {
	Observed         int64       `json:"observed_ms,omitempty"`
	Type             string      `json:"type"`
	Chain            uint16      `json:"chain_id"`
	Network          string      `json:"network"`
	Height           int64       `json:"height"`
	Time             int64       `json:"time_ms"`
	Hash             string      `json:"hash"`
	Events           []Event     `json:"events,omitempty"`
	Executions       []Execution `json:"executions,omitempty"`
	SDKResults       []SDKResult `json:"sdk_results,omitempty"`
	AuthorityModules []string    `json:"authority_modules,omitempty"`
	AuthorityTxs     []SDKResult `json:"authority_txs,omitempty"`
	Changes          []KV        `json:"changes,omitempty"`
}

func authorityModules(value string) ([]string, error) {
	if value == "" {
		return nil, nil
	}
	modules := strings.Split(value, ",")
	for i, name := range modules {
		switch name {
		case "auth", "authz", "feegrant", "withdraw":
		default:
			return nil, fmt.Errorf("invalid authority module %q", name)
		}
		if i > 0 && name <= modules[i-1] {
			return nil, fmt.Errorf("authority modules must be unique and sorted")
		}
	}
	return modules, nil
}

// Cheap prefilter in the synchronous node callback. The origin checks the
// transaction hash, protobuf envelopes and committed events before attribution.
func selectAuthority(modules []string, tx []byte) bool {
	for _, name := range modules {
		switch name {
		case "auth":
			if bytes.Contains(tx, []byte("/cosmos.auth.v1beta1.MsgRotatePubKey")) ||
				bytes.Contains(tx, []byte("/cosmos.auth.v1beta1.MsgChangePubKey")) {
				return true
			}
		case "authz":
			if bytes.Contains(tx, []byte("/cosmos.authz.v1beta1.Msg")) {
				return true
			}
		case "feegrant":
			if bytes.Contains(tx, []byte("/cosmos.feegrant.v1beta1.Msg")) {
				return true
			}
		case "withdraw":
			if bytes.Contains(tx, []byte("/cosmos.distribution.v1beta1.MsgSetWithdrawAddress")) {
				return true
			}
		}
	}
	return false
}

func authorityStore(modules []string, store string, prefix byte) bool {
	for _, name := range modules {
		if name == "auth" && store == "acc" && prefix == 1 ||
			name == "authz" && store == name && prefix == 1 ||
			name == "feegrant" && store == name && prefix == 0 {
			return true
		}
	}
	return false
}

// Each node writes its own local spool. The forwarder unlinks a block only
// after receiving a JetStream PubAck. Hidden scratch files never reach readers.
func persist(dir string, block Block) error {
	if block.Height <= 0 || block.Time <= 0 || len(block.Hash) != 64 || block.Chain == 0 || block.Network == "" || block.Type != "block" {
		return fmt.Errorf("incomplete finalized block")
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	data, err := json.Marshal(block)
	if err != nil {
		return err
	}
	temp, err := os.CreateTemp(dir, ".block-")
	if err != nil {
		return err
	}
	defer os.Remove(temp.Name())
	if _, err = temp.Write(data); err == nil {
		err = temp.Sync()
	}
	closeErr := temp.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	dest := filepath.Join(dir, fmt.Sprintf("%020d.json", block.Height))
	if err = os.Link(temp.Name(), dest); err != nil {
		if !os.IsExist(err) {
			return err
		}
		old, readErr := os.ReadFile(dest)
		if readErr != nil {
			return readErr
		}
		if !bytes.Equal(old, data) {
			// Preserve the first observation timestamp on an otherwise identical replay.
			var previous Block
			if json.Unmarshal(old, &previous) == nil {
				block.Observed = previous.Observed
				if restored, err := json.Marshal(block); err == nil && bytes.Equal(old, restored) {
					return nil
				}
			}
			return fmt.Errorf("conflicting replay at height %d", block.Height)
		}
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
