# Cosmos Indexer

Open source portfolio sync and self-service IBC relaying for Cosmos wallets. The edge API reads a regional LMDB replica. A Chrome MV3 client opens its last portfolio from IndexedDB, requests changes in a single Protobuf POST and subscribes to updates while visible.

**Experimental · Apache-2.0.** The local demo uses synthetic accounts. Production chain profiles start disabled. There is no hosted service, signing key store or independently audited release in this repository.

## Try the wallet

**Prebuilt Linux x86-64** · Choose a trusted [Verify run](https://github.com/iqlusioninc/cosmos-indexer/actions/workflows/check.yml) that includes `indexer-linux-amd64`. The bundle contains the API, Chrome extension and self-relay tools. Use a new directory on a host compatible with Ubuntu 24.04 with `liblmdb0` installed. Set `RUN_ID` to the numeric run ID and use an authenticated GitHub CLI.

```sh
gh run download "$RUN_ID" --repo iqlusioninc/cosmos-indexer --name indexer-linux-amd64
sha256sum -c cosmos-indexer-linux-amd64.tar.gz.sha256
tar -xzf cosmos-indexer-linux-amd64.tar.gz
./cosmos-indexer/demo
```

**From source** · Use 64-bit Linux with a current stable Rust toolchain, a C compiler, the LMDB runtime, Node.js 26 and Zig 0.15.2.

```sh
cargo build --locked
(cd extension && npm ci --ignore-scripts)
node extension/build.mjs
target/debug/cosmos-edge demo
```

1. Open `chrome://extensions` in a test profile. Enable Developer mode and load `cosmos-indexer/wallet` from the bundle or `extension/dist` from a source build as an unpacked extension.
2. Open Cosmos Indexer and choose **Try demo accounts**. This shortcut is available only for the local demo configuration with an empty profile. To try manual entry, paste these two public addresses, one per line, and leave prefix mode off.

```text
cosmos1zyg3zyg3zyg3zyg3zyg3zyg3zyg3zyg3pahzj0
0x1111111111111111111111111111111111111111
```

3. Watch the Hub balance change every two seconds. Use **Open in side panel** to keep it visible. The popup and panel share one live stream per profile. Inspect exchange collateral and Transfers, then load an older 50-transaction page in History.
4. Open **Access** to see a delegated transfer between two key rotations. Inspect the remaining send limit, fee allowance and reward destination. Learn how to enable [account permissions, ADR-034 and ADR-036](docs/authority.md) on a reviewed chain.
5. Stop the demo and reopen the popup. It retains the cached portfolio and marks it as cached. Forget the profile before restarting the demo, which starts a fresh sequence.

The demo binds only to `127.0.0.1:8080` and never broadcasts. For a socket-free run, project three recorded observations, replay them and inspect the resulting sequence.

```sh
work=$(mktemp -d)
target/debug/cosmos-origin examples/registry.json "$work/origin" "$work/objects" \
  < examples/blocks.jsonl > "$work/frames.jsonl"
EDGE_DB="$work/replica" target/debug/cosmos-edge replay "$work/frames.jsonl"
EDGE_DB="$work/replica" target/debug/cosmos-edge inspect
```

## Read a portfolio from your own wallet

The [wallet SDK](docs/sdk.md) works in Node and browser applications. It includes Protobuf, the WebAssembly address hasher, IndexedDB caching, live updates, history, IBC packet references and optional permission reads. It can verify ADR-036 signatures locally and delegate signing to a caller-selected wallet. It has no runtime npm dependencies. With the demo running, try `node extension/examples/portfolio.mjs --watch` from a built checkout. The `wallet-sdk` artifact contains an installable tarball for other projects.

## Run against a local chain

Use the [Linux operator bundle](docs/linux.md) from a Verify run with the `indexer-linux-amd64` artifact, or build it with `bash tools/build_linux.sh`. It includes the six server executables and three proof helpers. In the extracted directory, `./lab gaia /absolute/path/to/gaiad --serve` runs a disposable local validator through the plugin, three TLS brokers, ordered reducer, signed checkpoint, recovered reader and wallet. The API and history objects are on loopback port 8080. Paste the printed recipient into the demo extension to watch the account.

For the source checkout, `python3 tools/chain_lab.py --help` lists the four node profiles. The [operator guide](docs/operations.md#node-setup) covers the pinned Osmosis and dYdX builds and Injective's CometBFT capture mode. The lab always creates fresh accounts in a temporary directory.

## Relay a packet yourself

With the Linux bundle and your [trusted endpoint file](docs/relay.md#optional-linux-helper-for-chrome), run `./cosmos-self-relay status --journey packet.json --endpoints my-endpoints.local.json` from the extracted directory. It gives the current action and signing network before you enter a signer or a fee.

Save packet references in Transfers or use the [source chain, channel and sequence](docs/relay.md#from-a-packet-id) for a recent send. A known transaction hash and block height also work. The local tools recover the original packet, inspect both channels and verify an ICS-23 proof against the on-chain IBC client. Review the resulting single-message transaction and fee, sign with your own wallet and explicitly choose whether to broadcast.

[Follow the self-relay guide](docs/relay.md) to prepare a receive, acknowledgement or unordered timeout with [one local command](tools/self_relay.py). The guide also covers updating a client. No server needs your seed phrase. The operator can disable transaction submission entirely.

With the [optional Linux helper](docs/relay.md#optional-linux-helper-for-chrome), **Transfers → Prepare relay** checks a proof and creates an unsigned signing file locally. To see an already completed packet without sending funds, [replay a real delivery](docs/relay.md#check-a-completed-delivery) through three disposable brokers and the wallet SDK with `--state --wallet`.

## Data flow

```mermaid
flowchart LR
    Nodes["SDK streaming or CometBFT + gRPC"] --> Spool["Local durable spool"]
    Logs["Finalized EVM / Solana and Iris"] --> Spool
    Spool --> Raw["Private JetStream observations"]
    Raw --> Origin["Ordered reducer and transfer correlation"]
    Origin --> Frames["Private JetStream frames"]
    Frames --> Edge["Regional LMDB + axum"]
    Origin --> Checkpoint["Signed private checkpoints"]
    Checkpoint --> Edge
    Origin --> Archive["Immutable history and metadata"]
    Archive --> CDN["Public object CDN"]
    Edge --> LB["Tunnel and geo load balancer"]
    LB <-->|"Protobuf + SSE"| Wallet["MV3 and IndexedDB"]
    CDN --> Wallet
```

| Area | Code and verification |
| --- | --- |
| Protocol and edge | [Wire schema](edge.proto), [storage](src/state.rs), [HTTP API](src/main.rs), [stream adapter](services/jetstream), [checkpoints](tools/storage.py) |
| State collection | [SDK plugin](services/adr038), [fallback and log listeners](src/source), [seed importer](tools/seed.py), [parity auditor](src/audit.rs) |
| Cross-chain tracking | [Injective and dYdX](src/origin/project.rs), [IBC and CCTP reducer](src/origin/correlation.rs), [scenario tests](tests/origin.rs) |
| Deployment | [Brokers and services](deploy/ansible), [Cloudflare](deploy/cloudflare), [access issuer](deploy/issuer), [monitoring](deploy/monitoring) |
| Wallet | [TypeScript SDK and MV3 popup](extension), [side panel and shared stream](extension/src/views.ts), [relay planner](tools/packet.py), [browser test](extension/tests/browser.mjs) |
| Expansion and verification | [28 candidate networks](config/chains.json), [46 ICS-20 channel pairs](config/routes.json), [proof engines](services/proofs), [soak monitor](tools/soak.py) |

[Protocol and privacy](docs/protocol.md) · [Operator guide](docs/operations.md) · [Benchmarks and launch gates](docs/benchmarks.md) · [Security](SECURITY.md) · [Contributing](CONTRIBUTING.md)

## Estimate operating costs

Budget about **$3,320/month** for 25 chains across four regions, or **$760/month** incremental if compatible pruned nodes are already running. A four-chain pilot is about **$1,540/month**. The five-million-wallet workload with recent history increases the estimate to **$3,650/month** with larger readers and a larger writer. These hardware and service estimates exclude labor and setup.

Open [the calculator](docs/costs.html) locally, run `node tools/cost.mjs` to compare scenarios, or export a portable HTML file with `node tools/cost.mjs --html target/cosmos-indexer-costs.html` after building. [Rates and assumptions](docs/costs.md) include wallet traffic through 10 million monthly users, history growth, RPC usage and optional relay fee sponsorship. [Calibrate a quote](docs/costs.md#calibrate-from-a-running-replica) with aggregate counters from a running replica.

## Check a change

```sh
bash tools/check.sh
python3 tools/smoke.py
```

The first command also needs Go, Python 3.11+, OpenSSL 3, `protoc`, Clippy and rustfmt. Append `--offline` when the locked Rust dependencies are already cached. The second command opens a disposable loopback server. [CI](.github/workflows/check.yml) separates the core suites from checks requiring external modules, a TLS broker cluster, Chromium and infrastructure tooling.

Local latency results apply to the [recorded workload](docs/benchmarks.md). A live rollout, global latency measurements, cross-wallet comparisons, mainnet parity and the seven-day soak are release gates. A registry entry alone does not establish chain compatibility.
