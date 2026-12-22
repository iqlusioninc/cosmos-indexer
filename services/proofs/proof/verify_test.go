package proof

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"os"
	"testing"

	ics23 "github.com/cosmos/ics23/go"
	"google.golang.org/protobuf/encoding/protowire"
)

type example struct {
	Request Request  `json:"request"`
	Ops     [][]byte `json:"ops"`
}

// Build a one-leaf IAVL tree and wrap its root in a one-store simple tree.
// For a missing key, the only leaf is the rightmost predecessor.
func fixture(t *testing.T, store string, key, value []byte) example {
	t.Helper()
	req := Request{Store: store, Key: key, Value: value, Absent: len(value) == 0}
	var ops [][]byte
	for i, spec := range []*ics23.ProofSpec{ics23.IavlSpec, ics23.TendermintSpec} {
		op := *spec.LeafSpec
		if i == 0 {
			op.Prefix = []byte{0, 2, 2}
		}
		leaf := &ics23.ExistenceProof{Key: key, Value: value, Leaf: &op}
		p := &ics23.CommitmentProof{Proof: &ics23.CommitmentProof_Exist{Exist: leaf}}
		if i == 0 && req.Absent {
			leaf.Key, leaf.Value = []byte{1}, []byte{42}
			p.Proof = &ics23.CommitmentProof_Nonexist{Nonexist: &ics23.NonExistenceProof{Key: key, Left: leaf}}
		}
		root, err := p.Calculate()
		if err != nil {
			t.Fatal(err)
		}
		data, err := p.Marshal()
		if err != nil {
			t.Fatal(err)
		}
		ops = append(ops, data)
		req.Proof = protowire.AppendBytes(protowire.AppendTag(req.Proof, 1, protowire.BytesType), data)
		key = []byte(store)
		value = root
	}
	req.Root = value
	return example{Request: req, Ops: ops}
}

func TestTwoLevels(t *testing.T) {
	data := []byte(`{"denom":"uatom","amount":"1700000","sender":"cosmos1zyg3zyg3zyg3zyg3zyg3zyg3zyg3zyg3pahzj0","receiver":"osmo1yysjzgfpyysjzgfpyysjzgfpyysjzgfphl838u"}`)
	ack := []byte(`{"result":"AQ=="}`)
	body := sha256.Sum256(data)
	var commitmentInput [56]byte
	binary.BigEndian.PutUint64(commitmentInput[8:16], 1)
	binary.BigEndian.PutUint64(commitmentInput[16:24], 999)
	copy(commitmentInput[24:], body[:])
	commitment := sha256.Sum256(commitmentInput[:])
	ackHash := sha256.Sum256(ack)
	account := append([]byte{2, 20}, bytes.Repeat([]byte{17}, 20)...)
	bankKey := append(account, []byte("uatom")...)
	cases := map[string]example{
		"recv":    fixture(t, "ibc", []byte("commitments/ports/transfer/channels/channel-141/sequences/17"), commitment[:]),
		"ack":     fixture(t, "ibc", []byte("acks/ports/transfer/channels/channel-0/sequences/17"), ackHash[:]),
		"timeout": fixture(t, "ibc", []byte("receipts/ports/transfer/channels/channel-0/sequences/17"), []byte{}),
		"bank":    fixture(t, "bank", bankKey, []byte("42000000")),
		"empty":   fixture(t, "bank", bankKey, []byte{}),
	}
	for name, ex := range cases {
		t.Run(name, func(t *testing.T) {
			check := func(req Request, ok bool) {
				t.Helper()
				encoded, err := json.Marshal(req)
				if err != nil {
					t.Fatal(err)
				}
				err = Verify(encoded)
				if (err == nil) != ok {
					t.Fatalf("want accepted=%v, got %v", ok, err)
				}
			}
			check(ex.Request, true)
			changed := ex.Request
			changed.Root = make([]byte, 32)
			check(changed, false)
			changed = ex.Request
			changed.Value = []byte("43")
			changed.Absent = false
			check(changed, false)
			changed = ex.Request
			changed.Proof = changed.Proof[:len(changed.Proof)-1]
			check(changed, false)
		})
	}
	if path := os.Getenv("RELAY_PROOF_FIXTURES"); path != "" {
		examples, err := json.Marshal(map[string]any{"cases": cases, "packet": data, "ack": ack})
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(path, examples, 0600); err != nil {
			t.Fatal(err)
		}
	}
}
