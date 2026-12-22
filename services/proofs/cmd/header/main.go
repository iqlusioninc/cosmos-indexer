// Verify a header with a trusted checkpoint and an independent witness.
// Run on a trusted device, independently of the edge and CDN.
package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/url"
	"os"
	"time"

	dbm "github.com/cometbft/cometbft-db"
	"github.com/cometbft/cometbft/light"
	"github.com/cometbft/cometbft/light/provider"
	rpc "github.com/cometbft/cometbft/light/provider/http"
	store "github.com/cometbft/cometbft/light/store/db"
)

func endpoint(chain, raw string) provider.Provider {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" || u.User != nil || (u.Scheme != "https" && !(u.Scheme == "http" && (u.Hostname() == "127.0.0.1" || u.Hostname() == "::1"))) {
		log.Fatal("use TLS or a loopback provider")
	}
	p, err := rpc.New(chain, raw)
	if err != nil {
		log.Fatal(err)
	}
	return p
}
func main() {
	chain := flag.String("chain", "", "full chain ID")
	primary := flag.String("primary", "", "primary RPC")
	witness := flag.String("witness", "", "independent witness RPC")
	period := flag.Duration("trust-period", 0, "trusting period shorter than chain unbonding")
	trusted := flag.Int64("trust-height", 0, "independent trusted height")
	hash := flag.String("trust-hash", "", "hex trusted block hash")
	height := flag.Int64("height", 0, "header height to verify")
	flag.Parse()
	raw, err := hex.DecodeString(*hash)
	if err != nil || len(raw) != 32 || *chain == "" || *trusted < 1 || *height < *trusted || *period <= 0 || *witness == *primary {
		log.Fatal("invalid trust inputs")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	client, err := light.NewClient(ctx, *chain, light.TrustOptions{Period: *period, Height: *trusted, Hash: raw},
		endpoint(*chain, *primary), []provider.Provider{endpoint(*chain, *witness)}, store.New(dbm.NewMemDB(), "edge"))
	if err != nil {
		log.Fatal(err)
	}
	block, err := client.VerifyLightBlockAtHeight(ctx, *height, time.Now())
	if err != nil {
		log.Fatal(err)
	}
	if block.ChainID != *chain || block.Height != *height || len(block.AppHash) != 32 || time.Now().After(block.Time.Add(*period)) {
		log.Fatal("header expired or unexpected")
	}
	if err = json.NewEncoder(os.Stdout).Encode(map[string]any{"network": *chain, "height": fmt.Sprint(block.Height),
		"app_hash": hex.EncodeToString(block.AppHash), "time_ns": fmt.Sprint(block.Time.UnixNano())}); err != nil {
		log.Fatal(err)
	}
}
