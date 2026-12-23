// Added by tools/build_daemon.py to the pinned dYdX CLI with go build -overlay.
// The daemon has no SDK genesis export. This separate command reads only the
// latest committed state of a stopped, disposable non-validator snapshot.
package cmd

import (
	"bufio"
	"bytes"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	dbm "github.com/cosmos/cosmos-db"
	"github.com/cosmos/cosmos-sdk/client/flags"
	"github.com/cosmos/cosmos-sdk/server"
	dydxapp "github.com/dydxprotocol/v4-chain/protocol/app"
	"github.com/spf13/cobra"
)

func indexerDumpCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "indexer-dump HEIGHT APP_HASH_HEX FILE",
		Short: "Read bank, staking, distribution and subaccount KV from a stopped snapshot",
		Args:  cobra.ExactArgs(3),
		RunE: func(cmd *cobra.Command, args []string) error {
			expected, err := strconv.ParseInt(args[0], 10, 64)
			if err != nil || expected <= 0 {
				return fmt.Errorf("expected a positive committed height")
			}
			hash, err := hex.DecodeString(args[1])
			if err != nil || len(hash) != 32 {
				return fmt.Errorf("expected 32-byte application hash in hex")
			}
			ctx := server.GetServerContextFromCmd(cmd)
			home := ctx.Viper.GetString(flags.FlagHome)
			if home == "" {
				return fmt.Errorf("missing application home")
			}
			data := filepath.Join(home, "data")
			if _, err := os.Stat(filepath.Join(data, "application.db")); err != nil {
				return err
			}
			db, err := dbm.NewDB("application", server.GetAppDBBackend(ctx.Viper), data)
			if err != nil {
				return err
			}
			app := dydxapp.New(ctx.Logger, db, nil, true, ctx.Viper)
			defer app.Close()
			id := app.LastCommitID()
			if id.Version != expected || !bytes.Equal(id.Hash, hash) {
				return fmt.Errorf("latest committed height or application hash differs from requested snapshot")
			}
			return dumpIndexerKV(app, args[2])
		},
	}
}

func dumpIndexerKV(app *dydxapp.App, dest string) error {
	file, err := os.CreateTemp(filepath.Dir(dest), ".kv-*.part")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	defer file.Close()
	writer := bufio.NewWriterSize(file, 1<<20)
	stores := []string{"bank", "distribution", "staking", "subaccounts"}
	var modules []string
	if env := os.Getenv("INDEXER_AUTHORITY"); env != "" {
		modules = strings.Split(env, ",")
		for i, module := range modules {
			if i > 0 && module <= modules[i-1] {
				return fmt.Errorf("expected unique sorted authority modules")
			}
			switch module {
			case "auth":
				stores = append(stores, "acc")
			case "authz", "feegrant":
				stores = append(stores, module)
			case "withdraw":
				// distribution is already included.
			default:
				return fmt.Errorf("unknown authority module")
			}
		}
	}
	for _, name := range stores {
		key := app.GetKVStoreKey()[name]
		if key == nil {
			return fmt.Errorf("missing store %s", name)
		}
		if err := func() error {
			it := app.CommitMultiStore().GetKVStore(key).Iterator(nil, nil)
			defer it.Close()
			for ; it.Valid(); it.Next() {
				if _, err := fmt.Fprintf(writer, "{\"store\":%q,\"key\":\"%x\",\"value\":\"%x\"}\n",
					name, it.Key(), it.Value()); err != nil {
					return err
				}
			}
			return it.Error()
		}(); err != nil {
			return err
		}
	}
	if len(modules) > 0 {
		if err := json.NewEncoder(writer).Encode(map[string][]string{"authority_modules": modules}); err != nil {
			return err
		}
	}
	if err := writer.Flush(); err != nil {
		return err
	}
	if err := file.Sync(); err != nil {
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	// Refuse an existing file or symlink and never expose a partial dump.
	return os.Link(file.Name(), dest)
}
