package main

import (
	"os"
	"strings"
	"testing"
)

func TestReplayAndConflict(t *testing.T) {
	dir := t.TempDir()
	b := Block{Type: "block", Chain: 1, Network: "demo", Height: 12, Time: 1000, Hash: strings.Repeat("01", 32)}
	for i := 0; i < 2; i++ {
		b.Observed = int64(i + 1)
		if err := persist(dir, b); err != nil {
			t.Fatal(err)
		}
	}
	files, err := os.ReadDir(dir)
	if err != nil || len(files) != 1 || files[0].Name() != "00000000000000000012.json" {
		t.Fatal(files, err)
	}
	b.Hash = strings.Repeat("ff", 32)
	if err := persist(dir, b); err == nil {
		t.Fatal("accepted conflicting block")
	}
	b.Height = 0
	if err := persist(dir, b); err == nil {
		t.Fatal("accepted height zero")
	}
}

func TestAuthorityOptIn(t *testing.T) {
	modules, err := authorityModules("auth,authz,feegrant,withdraw")
	if err != nil || len(modules) != 4 {
		t.Fatal(modules, err)
	}
	for _, bad := range []string{"unknown", "authz,auth", "auth,auth", ",auth"} {
		if _, err := authorityModules(bad); err == nil {
			t.Fatal("accepted invalid scope", bad)
		}
	}
	for _, msg := range []string{"/cosmos.authz.v1beta1.MsgExec", "/cosmos.auth.v1beta1.MsgRotatePubKey",
		"/cosmos.auth.v1beta1.MsgChangePubKey", "/cosmos.feegrant.v1beta1.MsgGrantAllowance",
		"/cosmos.distribution.v1beta1.MsgSetWithdrawAddress"} {
		if !selectAuthority(modules, []byte(msg)) || selectAuthority(nil, []byte(msg)) {
			t.Fatal(msg)
		}
	}
	if selectAuthority(modules, []byte("/cosmos.bank.v1beta1.MsgSend")) {
		t.Fatal("unrelated tx")
	}
	for name, prefix := range map[string]byte{"acc": 1, "authz": 1, "feegrant": 0} {
		if !authorityStore(modules, name, prefix) || authorityStore(modules, name, prefix+1) || authorityStore(nil, name, prefix) {
			t.Fatal(name)
		}
	}
}
