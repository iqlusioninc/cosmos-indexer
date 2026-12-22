package main

import (
	"github.com/iqlusioninc/cosmos-indexer/services/proofs/proof"
	"io"
	"log"
	"os"
)

func main() {
	data, err := io.ReadAll(io.LimitReader(os.Stdin, (2<<20)+1))
	if err != nil {
		log.Fatal(err)
	}
	if err = proof.Verify(data); err != nil {
		log.Fatal(err)
	}
}
