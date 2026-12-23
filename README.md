# Cosmos Indexer

Open source portfolio sync, account-permission reads, self-service IBC relaying and optional [direct transaction delivery to validators](docs/routing.md) for Cosmos wallets. The edge API reads a regional LMDB replica. A Chrome MV3 client opens its last portfolio from IndexedDB, requests changes in a single Protobuf POST and subscribes to updates while visible.

**Experimental · [Apache-2.0 OR MIT](LICENSE).** The local demo uses synthetic accounts. Production chain profiles start disabled. There is no hosted service, signing key store or independently audited release in this repository.

## Current status

Core replication, storage, local chain labs, self-service IBC relaying, account permissions and packaging are implemented and exercised locally and in [CI](.github/workflows/check.yml). No live production fleet has been deployed yet; all 30 chain entries in [the registry](config/chains.json) start disabled (28 active candidates plus 2 historical-only entries for Stride and Sei).

| Area | Implemented and locally / CI verified | Still open (release gates) |
| --- | --- | --- |
| Transaction delivery | The [proposer router](docs/routing.md) supports sentry, Fast, Reliable and proposer-only delivery. Two disposable Gaia validators with mempool gossip disabled included four direct transactions at the predicted heights with the expected proposers. | Enroll consenting validators, validate each chain's proposer rules and measure inclusion with production traffic and normal gossip. |
| Edge replica & recovery | [LMDB layout 4](docs/protocol.md#lmdb-and-immutable-objects) (64–512 GiB map, backward-compatible with layouts 2–3), single-request metadata (`include_denoms`), signed seekable checkpoints with parallel/direct restore, [grouped startup replay](docs/operations.md#startup-replay) (up to 128 frames/tx), optional [tmpfs readers](docs/operations.md#optional-memory-backed-readers) and private writer backups. On 5M varied accounts (125M balances, no history): 2.32 GB LMDB, 6.04 / 12.74 µs local p50/p99 reads, 50,000 loopback SSE streams held at 1,000 mutations/s (0.92 / 3.75 ms independent loopback HTTP POSTs), and [cold recovery](docs/benchmarks.md#checkpoint-plus-fifteen-minutes-of-replay) of a 1.13 GB checkpoint plus 5,100 frames in **7.00 s on tmpfs** (**37.80 s on disk**). With [recent history](docs/benchmarks.md#effect-of-recent-history) (122.5M summaries): 14.56 GB LMDB, 7.65 GB checkpoint, 12.57 / 21.03 µs reads and 7.64 s local file restore. [Seven-day accelerated synthetic replay](docs/benchmarks.md#replay-seven-days-of-synthetic-blocks) (3.43M frames, 604.8M balance mutations, 7 restores across 10,000 wallets) passed. | `< 15 s` R2-to-ready cold start over WAN + R2 (including disk and recent-history workloads); production 4 vCPU / 16 GiB sizing with history and live traffic. |
| Chain ingestion & parity | End-to-end local validator labs with 10,000/10,000 gRPC bank parity, recovery and wallet sync on **Gaia v29.2.1** (plugin, CometBFT/gRPC fallback with downtime slash, and `--authority`), **Osmosis v33.0.0** (overlay), **dYdX v9.11.1** (overlay + `indexer-dump`), and **Injective v1.21.1** (height-pinned CometBFT KV, exchange deposits and ERC-20 lab). Read-only public block samples matched **112/112** bank checks across all [28 active candidate networks](docs/benchmarks.md#node-and-recovery-tests). | Mainnet ingestion on Hub, Osmosis and dYdX (`< 200 ms` consensus finality to commit), 10,000+ active-account mainnet parity per chain, and `< 0.001%` discrepancy bound across 25+ networks. |
| Cross-chain & self-relay | Local Gaia↔Gaia and Gaia↔Osmosis labs (tx indexing off) verified packet discovery, ICS-23 proofs, witness client updates, local signing, signature-masked simulation, broadcast, receive/ack/timeout, browser WASM historical bank proofs and the optional Linux Chrome helper. Read-only mainnet replays checked Hub → Osmosis deliveries through JetStream + SDK and Base → Injective CCTP v2 mints across receipts, Iris V2 and bank heights. | Controlled live end-to-end Base → Injective → Osmosis/dYdX multi-hop transfer with real logs, Iris, IBC and bank state. |
| Account keys & permissions | Opt-in `auth`, `authz`, `feegrant` and `withdraw` indexing ([docs/authority.md](docs/authority.md)), `POST /v1/authority` detail and historical `before`/`after` `tx_index` key lookups, `known_authority_seq` summary caching, MV3 **Access** tab, local Keplr-compatible ADR-036 verification/delegated signing with optional local receipts, and local Gaia `--authority` lab (plugin and fallback). | Draft ADR-034 key rotation is tested only on synthetic SDK-shaped fixtures; authority tables are not yet included in 5M-account benchmarks or cost estimates. |
| Wallet, SDK & ingress | Zero-runtime-dependency ESM/TS SDK (`@iqlusion/cosmos-edge`), MV3 popup + shared side-panel stream, IndexedDB cache, prefix-bucket mode, regional read failover (~6.7 s loopback backup switch), and single-connection [HTTP/3 loopback lab](docs/benchmarks.md#tcp-and-browser-measurements) (1.66 / 3.17 ms warm sync p50/p99). Offline Chromium opens measured **36 ms p50 / 40 ms p95** to first holding paint (~299 ms from `chrome.action.openPopup()`). | `< 10 ms` cached holding paint and paired cross-wallet speedup benchmarks; multi-region latency (`< 35 / 60 ms` p50/p99 launch sync, `< 25 ms` history) and `< 10 s` regional drain (default 60 s Cloudflare monitor does not guarantee 10 s drain). |
| Packaging & operations | Reproducible Linux x86-64 bundle (`indexer-linux-amd64`), standalone `self-relay-linux-amd64`, `wallet-sdk` tarball, MV3 zip, cost calculator, plus CI-validated Ansible playbooks, Cloudflare Terraform, Turnstile/HMAC issuer Worker and Prometheus/Grafana configs. | Wall-clock seven-day zero-gap soak on live infrastructure and independent security review. |

See [benchmarks and launch gates](docs/benchmarks.md#release-criteria) for methodology, raw JSONL runs and full acceptance criteria.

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

Use the [Linux operator bundle](docs/linux.md) from a Verify run with the `indexer-linux-amd64` artifact, or build it locally with `bash tools/build_linux.sh` (set `WITH_DEMO_WALLET=1` to include the demo Chrome wallet and SDK example). It includes the six server executables and three proof helpers. In the extracted directory, `./lab gaia /absolute/path/to/gaiad --serve` runs a disposable local validator through the plugin, three TLS brokers, ordered reducer, signed checkpoint, recovered reader and wallet. The API and history objects are on loopback port 8080. Paste the printed recipient into the demo extension to watch the account.

For the source checkout, `python3 tools/chain_lab.py --help` lists the four node profiles and modes (`--full-sample`, `--authority`, `--fallback`, `--downtime`, `--evm-lab`). The [operator guide](docs/operations.md#node-setup) covers the pinned Osmosis and dYdX builds and Injective's CometBFT capture mode, and [the authority guide](docs/authority.md) covers local permissions testing. The lab always creates fresh accounts in a temporary directory.

## Relay a packet yourself

With the Linux bundle and your [trusted endpoint file](docs/relay.md#optional-linux-helper-for-chrome), run `./cosmos-self-relay status --journey packet.json --endpoints my-endpoints.local.json` from the extracted directory. It gives the current action and signing network before you enter a signer or a fee.

Save packet references in Transfers or use the [source chain, channel and sequence](docs/relay.md#from-a-packet-id) for a recent send. A known transaction hash and block height also work. The local tools recover the original packet, inspect both channels and verify an ICS-23 proof against the on-chain IBC client. Review the resulting single-message transaction and fee, sign with your own wallet and explicitly choose whether to broadcast.

[Follow the self-relay guide](docs/relay.md) to prepare a receive, acknowledgement or unordered timeout with [one local command](tools/self_relay.py). The guide also covers updating a client. No server needs your seed phrase. The operator can disable transaction submission entirely.

With the [optional Linux helper](docs/relay.md#optional-linux-helper-for-chrome), **Transfers → Prepare relay** checks a proof and creates an unsigned signing file locally. To see an already completed packet without sending funds, [replay a real delivery](docs/relay.md#check-a-completed-delivery) through three disposable brokers and the wallet SDK with `--state --wallet`.

## Send to a validator

The [wallet SDK](docs/sdk.md#route-a-signed-transaction) and IBC relay view can send signed bytes through a primary sentry, directly to a predicted proposer, or both. The edge returns a CheckTx receipt, then reports block inclusion separately. Proposer-only delivery never falls back to a sentry. Validators may still gossip the transaction.

Operators can [enroll a validator](docs/routing.md#enroll-a-validator) using the bundled `cosmos-tx-gateway` and a private, mutually authenticated connection. Routing starts disabled. The demo accepts no submissions.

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
| Protocol and edge | [Wire schema](edge.proto), [storage](src/state.rs), [layout 4 balances](src/state/balances.rs), [HTTP API](src/main.rs), [stream adapter](services/jetstream), [startup replay](src/replication/startup.rs), [seekable checkpoints](src/checkpoint.rs), [storage tools](tools/storage.py) |
| State collection | [SDK plugin](services/adr038), [fallback and log listeners](src/source), [seed importer](tools/seed.py), [parity auditor](src/audit.rs) |
| Cross-chain tracking | [Injective and dYdX](src/origin/project.rs), [IBC and CCTP reducer](src/origin/correlation.rs), [scenario tests](tests/origin.rs) |
| Account keys and permissions | [ADR-034, authz, feegrant and ADR-036](docs/authority.md), [origin projection](src/origin/authority), [edge queries](src/state/authority), [local verifier](extension/src/adr36.ts), [tests](tests/authority.rs) |
| Deployment | [Brokers and services](deploy/ansible), [Cloudflare](deploy/cloudflare), [access issuer](deploy/issuer), [monitoring](deploy/monitoring) |
| Wallet | [TypeScript SDK and MV3 popup](extension), [side panel and shared stream](extension/src/views.ts), [relay planner](tools/packet.py), [browser test](extension/tests/browser.mjs) |
| Expansion and verification | [28 active candidate networks](config/chains.json) (30 entries; Stride and Sei historical), [46 ICS-20 channel pairs](config/routes.json), [proof engines](services/proofs), [cold recovery](tools/cold_recovery.py), [HTTP/3 lab](tools/http3lab), [soak monitor](tools/soak.py) |

[Protocol and privacy](docs/protocol.md) · [Account permissions](docs/authority.md) · [Operator guide](docs/operations.md) · [Benchmarks and launch gates](docs/benchmarks.md) · [Security](SECURITY.md) · [Contributing](CONTRIBUTING.md)

## Estimate operating costs

Budget about **$3,320/month** for 25 chains across four regions, or **$760/month** incremental if compatible pruned nodes are already running. A four-chain pilot is about **$1,540/month**. The five-million-wallet workload with recent history increases the estimate to **$3,650/month** with larger readers and a larger writer. These hardware and service estimates exclude labor, setup and optional account-permission tables.

Open [the calculator](docs/costs.html) locally, run `node tools/cost.mjs` to compare scenarios, or export a portable HTML file with `node tools/cost.mjs --html target/cosmos-indexer-costs.html` after building. [Rates and assumptions](docs/costs.md) include wallet traffic through 10 million monthly users, history growth, RPC usage and optional relay fee sponsorship. [Calibrate a quote](docs/costs.md#calibrate-from-a-running-replica) with aggregate counters from a running replica.

## Check a change

```sh
bash tools/check.sh
python3 tools/smoke.py
```

The first command also needs Go, Python 3.11+, OpenSSL 3, `protoc`, Clippy and rustfmt. Append `--offline` when the locked Rust dependencies are already cached. The second command opens a disposable loopback server. [CI](.github/workflows/check.yml) separates the core checks from jobs requiring external Go modules, a TLS broker cluster, Chromium, infrastructure validators and opt-in commit-marker suites (`[capacity]`, `[recovery]`, `[h3]`, `[chains]`, `[ibc]`, `[ibc-osmo]`, `[package]`, etc.).

Local latency and recovery numbers apply to the [recorded workloads](docs/benchmarks.md). A registry entry alone does not establish chain compatibility; see [release criteria](docs/benchmarks.md#release-criteria) for remaining launch gates.

## License

You may use Cosmos Indexer under the [Apache License, Version 2.0](LICENSE-APACHE) or the [MIT License](LICENSE-MIT), at your option. Third-party components retain their own licenses.
