package proof

import (
	"encoding/json"
	ics23 "github.com/cosmos/ics23/go"
	"google.golang.org/protobuf/encoding/protowire"
	"testing"
)

func TestTwoLevels(t *testing.T) {
	req := Request{Store: "bank", Key: []byte("account"), Value: []byte("42")}
	key, value := req.Key, req.Value
	for i, spec := range []*ics23.ProofSpec{ics23.IavlSpec, ics23.TendermintSpec} {
		op := *spec.LeafSpec
		if i == 0 {
			op.Prefix = []byte{0, 2, 2}
		}
		p := &ics23.CommitmentProof{Proof: &ics23.CommitmentProof_Exist{Exist: &ics23.ExistenceProof{Key: key, Value: value, Leaf: &op}}}
		root, err := p.Calculate()
		if err != nil {
			t.Fatal(err)
		}
		data, err := p.Marshal()
		if err != nil {
			t.Fatal(err)
		}
		req.Proof = protowire.AppendBytes(protowire.AppendTag(req.Proof, 1, protowire.BytesType), data)
		key = []byte("bank")
		value = root
	}
	req.Root = value
	bytes, _ := json.Marshal(req)
	if err := Verify(bytes); err != nil {
		t.Fatal(err)
	}
	req.Value = []byte("43")
	bytes, _ = json.Marshal(req)
	if Verify(bytes) == nil {
		t.Fatal("wrong value accepted")
	}
}
