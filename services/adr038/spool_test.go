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
