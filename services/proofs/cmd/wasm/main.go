//go:build js && wasm

package main

import (
	"github.com/iqlusioninc/cosmos-indexer/services/proofs/proof"
	"syscall/js"
)

func main() {
	js.Global().Set("verifyCosmosProof", js.FuncOf(func(_ js.Value, args []js.Value) any {
		return len(args) == 1 && proof.Verify([]byte(args[0].String())) == nil
	}))
	select {}
}
