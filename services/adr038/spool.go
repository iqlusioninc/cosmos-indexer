package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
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
	Observed   int64       `json:"observed_ms,omitempty"`
	Type       string      `json:"type"`
	Chain      uint16      `json:"chain_id"`
	Network    string      `json:"network"`
	Height     int64       `json:"height"`
	Time       int64       `json:"time_ms"`
	Hash       string      `json:"hash"`
	Events     []Event     `json:"events,omitempty"`
	Executions []Execution `json:"executions,omitempty"`
	SDKResults []SDKResult `json:"sdk_results,omitempty"`
	Changes    []KV        `json:"changes,omitempty"`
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
