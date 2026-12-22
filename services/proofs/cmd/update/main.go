// Build a classic IBC Tendermint header from the signing chain's on-chain
// consensus state. The caller separately reviews and signs MsgUpdateClient.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/url"
	"os"
	"time"

	cmtmath "github.com/cometbft/cometbft/libs/math"
	"github.com/cometbft/cometbft/light"
	"github.com/cometbft/cometbft/light/provider"
	rpc "github.com/cometbft/cometbft/light/provider/http"
	"github.com/cometbft/cometbft/types"
	"github.com/cosmos/gogoproto/jsonpb"
	"github.com/cosmos/gogoproto/proto"
)

type request struct {
	Chain       string    `json:"chain"`
	Primary     string    `json:"primary"`
	Witness     string    `json:"witness"`
	Trusted     int64     `json:"trusted_height"`
	Revision    uint64    `json:"revision_number"`
	Target      int64     `json:"target_height"`
	Time        time.Time `json:"timestamp"`
	Next        []byte    `json:"next_validators_hash"`
	Numerator   uint64    `json:"numerator"`
	Denominator uint64    `json:"denominator"`
	Trusting    string    `json:"trusting_period"`
	Drift       string    `json:"max_clock_drift"`
}

func client(chain, endpoint string) (provider.Provider, string) {
	u, err := url.Parse(endpoint)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" ||
		(u.Scheme != "https" && !(u.Scheme == "http" && (u.Hostname() == "127.0.0.1" || u.Hostname() == "::1"))) {
		log.Fatal("expected TLS or loopback RPC")
	}
	p, err := rpc.New(chain, endpoint)
	if err != nil {
		log.Fatal(err)
	}
	return p, u.Host
}

func message(m proto.Message) json.RawMessage {
	var buf bytes.Buffer
	enc := jsonpb.Marshaler{OrigName: true}
	if err := enc.Marshal(&buf, m); err != nil {
		log.Fatal(err)
	}
	return buf.Bytes()
}

func main() {
	var r request
	input := json.NewDecoder(io.LimitReader(os.Stdin, 16384))
	input.DisallowUnknownFields()
	if err := input.Decode(&r); err != nil {
		log.Fatal(err)
	}
	period, err := time.ParseDuration(r.Trusting)
	if err != nil || period <= 0 {
		log.Fatal("invalid trusting period")
	}
	drift, err := time.ParseDuration(r.Drift)
	if err != nil || drift <= 0 {
		log.Fatal("invalid clock drift")
	}
	trust := cmtmath.Fraction{Numerator: r.Numerator, Denominator: r.Denominator}
	if light.ValidateTrustLevel(trust) != nil || r.Chain == "" || r.Trusted < 1 || r.Target <= r.Trusted || len(r.Next) != 32 || r.Time.IsZero() {
		log.Fatal("invalid IBC trust parameters")
	}
	primary, a := client(r.Chain, r.Primary)
	witness, b := client(r.Chain, r.Witness)
	if a == b {
		log.Fatal("select an independent witness")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	block := func(p provider.Provider, height int64) *types.LightBlock {
		v, err := p.LightBlock(ctx, height)
		if err != nil || v == nil || v.ValidateBasic(r.Chain) != nil || v.Height != height {
			log.Fatal("invalid or unavailable light block at height ", height)
		}
		return v
	}
	// The stored consensus state commits to the next validator set.
	next := block(primary, r.Trusted+1)
	if !bytes.Equal(next.ValidatorSet.Hash(), r.Next) {
		log.Fatal("trusted validator set mismatch")
	}
	target := next
	if r.Target != r.Trusted+1 {
		target = block(primary, r.Target)
	}
	cross := block(witness, r.Target)
	if !bytes.Equal(target.Hash(), cross.Hash()) {
		log.Fatal("witness disagrees")
	}
	trusted := types.SignedHeader{Header: &types.Header{
		ChainID: r.Chain, Height: r.Trusted, Time: r.Time, NextValidatorsHash: r.Next,
	}}
	if err := light.Verify(&trusted, next.ValidatorSet, target.SignedHeader, target.ValidatorSet,
		period, time.Now(), drift, trust); err != nil {
		log.Fatal(err)
	}
	h, err := target.ToProto()
	if err != nil {
		log.Fatal(err)
	}
	vals, err := next.ValidatorSet.ToProto()
	if err != nil {
		log.Fatal(err)
	}
	out := map[string]any{"@type": "/ibc.lightclients.tendermint.v1.Header",
		"signed_header": message(h.SignedHeader), "validator_set": message(h.ValidatorSet),
		"trusted_height":     map[string]string{"revision_number": fmt.Sprint(r.Revision), "revision_height": fmt.Sprint(r.Trusted)},
		"trusted_validators": message(vals)}
	if err := json.NewEncoder(os.Stdout).Encode(out); err != nil {
		log.Fatal(err)
	}
}
