// Package proof checks a two-level ibc-go MerkleProof against an independently
// supplied CometBFT AppHash. It intentionally accepts only IAVL + simple trees.
package proof

import (
	"encoding/json"
	"errors"
	ics23 "github.com/cosmos/ics23/go"
	"google.golang.org/protobuf/encoding/protowire"
)

type Request struct {
	Root   []byte `json:"root"`
	Store  string `json:"store"`
	Key    []byte `json:"key"`
	Value  []byte `json:"value"`
	Absent bool   `json:"absent"`
	Proof  []byte `json:"proof"`
}

func Verify(data []byte) (err error) {
	defer func() {
		if recover() != nil {
			err = errors.New("invalid ICS-23 proof")
		}
	}()
	var req Request
	if len(data) > 2<<20 || json.Unmarshal(data, &req) != nil || len(req.Root) != 32 || len(req.Key) == 0 ||
		(req.Store != "bank" && req.Store != "ibc") || req.Absent != (len(req.Value) == 0) {
		return errors.New("invalid proof request")
	}
	raw := req.Proof
	var proofs [2]ics23.CommitmentProof
	for i := range proofs {
		tag, kind, n := protowire.ConsumeTag(raw)
		if n < 0 || tag != 1 || kind != protowire.BytesType {
			return errors.New("expected two commitment proofs")
		}
		value, m := protowire.ConsumeBytes(raw[n:])
		if m < 0 || proofs[i].Unmarshal(value) != nil {
			return errors.New("invalid commitment proof")
		}
		raw = raw[n+m:]
	}
	if len(raw) != 0 || proofs[1].GetExist() == nil {
		return errors.New("unexpected proof shape")
	}
	if (req.Absent && proofs[0].GetNonexist() == nil) || (!req.Absent && proofs[0].GetExist() == nil) {
		return errors.New("wrong proof type")
	}
	inner, err := proofs[0].Calculate()
	if err != nil || !ics23.VerifyMembership(ics23.TendermintSpec, req.Root, &proofs[1], []byte(req.Store), inner) {
		return errors.New("multistore proof rejected")
	}
	if req.Absent {
		if !ics23.VerifyNonMembership(ics23.IavlSpec, inner, &proofs[0], req.Key) {
			// Classify rejections without exposing keys, values or proof
			// bytes. This diagnostic path can never accept a proof.
			neighbors := proofs[0].GetNonexist()
			for _, leaf := range []*ics23.ExistenceProof{neighbors.Left, neighbors.Right} {
				if leaf == nil {
					continue
				}
				if len(leaf.Value) == 0 {
					return errors.New("absence proof rejected (empty neighboring value)")
				}
				if leaf.Verify(ics23.IavlSpec, inner, leaf.Key, leaf.Value) != nil {
					return errors.New("absence proof rejected (neighbor failed verification)")
				}
			}
			return errors.New("absence proof rejected (unproven gap)")
		}
	} else if !ics23.VerifyMembership(ics23.IavlSpec, inner, &proofs[0], req.Key, req.Value) {
		return errors.New("membership proof rejected")
	}
	return nil
}
