# Cosmos Indexer for Linux x86-64

This experimental build contains the edge API, origin, source adapters, broker bridge, SDK plugin, auditor and three proof tools. The GitHub Actions bundle includes a loopback Chrome wallet under `wallet/`. `BUILD.json` records the source revision. Keep the build and its configuration together. Use Linux x86-64 compatible with Ubuntu 24.04 and install `liblmdb0`.

For optional [proposer routing](routing.md), run `bin/cosmos-tx-gateway --help`. A validator operator can preflight the gateway with `--check` before allowing a replica to submit transactions. The demo needs no gateway or credentials.

## Try the API

From the extracted directory, run the following commands.

```sh
sha256sum --quiet -c SHA256SUMS
./demo
```

The synthetic demo listens on `127.0.0.1:8080`. In a fresh Chrome profile, open `chrome://extensions`, enable Developer mode and load the printed `wallet` directory as an unpacked extension. Open the popup and select **Try demo accounts**. You can also watch these public test addresses manually.

```text
cosmos1zyg3zyg3zyg3zyg3zyg3zyg3zyg3zyg3pahzj0
0x1111111111111111111111111111111111111111
```

If you prefer a terminal, keep the demo running and use `node examples/portfolio.mjs --watch` in a second terminal with Node.js 26. This uses the [wallet SDK reader](sdk.md) on the same accounts. Omit `--watch` for one snapshot.

Stop with Ctrl-C. Forget the test wallet before starting another lab. Each new database has its own sequence and asset IDs.

Run `./cosmos-self-relay --help` to prepare a packet from a wallet export or packet ID using Python 3.11 or newer. It uses the bundled verifier and writes unsigned files for review. Follow the [self-relay guide](relay.md) for trusted endpoints, client updates and signing. The included demo does not submit transactions.

When building from source, install the wallet dependencies with `(cd extension && npm ci --ignore-scripts)` and put Node.js 26 and Zig 0.15.2 on PATH. Run `WITH_DEMO_WALLET=1 bash tools/build_linux.sh` for a combined archive. The default script builds just the operators' tools and launchers.

## Try the full pipeline

This test creates an isolated validator, a local three-server TLS JetStream cluster, an origin and a reader. It generates temporary accounts and uses only private test coins. Start with a fresh shell and a free loopback interface. It needs Python 3.11+, Jinja2, Node.js 26, OpenSSL 3, NATS server 2.15.4 and an independently verified [Gaia v29.2.1](https://github.com/cosmos/gaia/releases/tag/v29.2.1) Linux AMD64 binary. Keep `nats-server` on PATH. No cloud credentials, production home, validator keys or upstream data are needed.

```sh
./lab gaia /absolute/path/to/gaiad --serve
```

Paste the printed recipient into the demo extension. The lab transfers, delegates and unbonds, then replaces the reader using the pre-transfer checkpoint. After comparing the recovered balances to node gRPC, it issues a new test payment every few blocks. Ctrl-C stops the processes and removes temporary state. The demo configuration uses local network labels. Do not send actual funds to these addresses.

Omit `--serve` for a bounded test on port 18080. Add `--full-sample` to generate 10,500 recipients and check 10,000 sampled balances plus all of the sender's history. Use `--fallback` with Gaia or Osmosis to run without the plugin and exercise CometBFT and gRPC. The CLI also supports `osmosis` and `dydx` with the pinned instrumented builds, and `injective` with the matching node and Wasm library. For dYdX, set `DYDX_ROOT` to the upstream `protocol` directory and install its genesis tooling.

## Test packet delivery and timeout

With the same dependencies and a verified [Hermes v1.13.3](https://github.com/informalsystems/hermes/releases/tag/v1.13.3) binary, run

```sh
export INDEXER_BIN_DIR="$PWD/bin"
export PATH="$INDEXER_BIN_DIR:$PATH"
python3 tools/ibc_lab.py /absolute/path/to/gaiad /absolute/path/to/hermes
```

Hermes opens a channel and exits. The wallet and self-relay tools then send, receive and acknowledge a test transfer and recover an expired transfer. The lab uses two additional nodes as witnesses. Allow a few minutes on a free loopback interface and stop any earlier lab before starting it.

The default uses Gaia on both sides. Pass `--osmosis /absolute/path/to/osmosisd` to run an Osmosis receiver and witness. Use the [instrumented build](operations.md#node-setup) on that side. The lab pays the receiver's fees in `uosmo` from a separate local account.

## Run your own infrastructure

To check a real delivery using read-only RPCs and the packaged wallet SDK, use [the IBC sample command](relay.md) with `--state --wallet`. No node binary, keys or funds are needed for this test. It starts the TLS brokers, origin and reader locally and uses the two RPCs only to collect and reconcile the observed transfer.

Review the source revision linked in `BUILD.json`, the operator guide in `docs/operations.md` and the deployment templates before enabling chains. Add the executables from `bin` to your deployment build's `target/fleet` directory. Supply your own approved node binaries, NATS server, cloudflared, storage credentials and pinned R2 dependencies. The package contains no cloud credentials, live registry, production endpoint or default signing key.

`python3 tools/self_relay.py --help` describes the local relay planner. Add `bin` to PATH to make verification tools available. Signing stays with the user's wallet. The included local IBC lab also needs a verified Hermes executable for its channel handshake.
