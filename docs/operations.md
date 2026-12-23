# Operating an indexer

The local demo is the shortest test. These instructions cover a new isolated deployment with dedicated non-signing full nodes, three private JetStream members, one active origin and independent read replicas. The examples use test hostnames. Prepare compute, network isolation, credentials, node releases and reviewed chain data in your own account before enabling any public route. Do not put a validator signing key on a source machine.

## Build and stage

Use Linux x86-64 with LMDB 0.9, a current stable Rust toolchain, Go, Python 3.11+, OpenSSL 3, `protoc`, Node 26 and Zig 0.15.2. For manual imports, install [requirements.txt](../tools/requirements.txt) in an isolated environment. For deployment, stage the [pinned R2 wheels](../tools/r2-requirements.txt) on the trusted build host. The playbook installs them offline in a root-owned virtual environment for the archive, checkpoint and replica services.

```sh
(cd extension && npm ci --ignore-scripts)
bash tools/check.sh
cargo build --locked --release
cargo build --locked --release --manifest-path services/jetstream/Cargo.toml
mkdir -p target/fleet
python3 -m pip download --only-binary=:all: --require-hashes \
  -r tools/r2-requirements.txt -d target/fleet/r2-wheels
cp target/release/cosmos-{edge,origin,source,audit} target/fleet/
cp services/jetstream/target/release/cosmos-stream target/fleet/
(cd services/adr038 && go mod verify && go test ./... && \
  go build -trimpath -o ../../target/fleet/cosmos-adr038 .)
export PATH="$PWD/target/fleet:$PATH"
```

Build the [proof helpers](relay.md#1-obtain-the-proof-tools) separately. Verify and pin release artifacts, Go module sums, the stream adapter's lockfile, NATS server and cloudflared versions before production use. Add `nats-server` and `cloudflared` to `target/fleet` for the relevant hosts. The SDK plugin targets the [SDK 0.50 streaming interface](https://github.com/cosmos/cosmos-sdk/blob/v0.50.13/store/streaming/streaming.go). Compile against the exact store/CometBFT versions used by each fork and test callback fixtures before promotion.

## Establish an epoch

If the deployment includes [account keys, authz, feegrant or withdrawal addresses](authority.md#turn-on-a-chain), configure the same capture scope in the registry, node, seed and writer before starting the epoch. Include the extra stores in disk and checkpoint estimates.

1. Copy [the chain candidates](../config/chains.json) to a private `registry.local.json`. Enable only chains with trusted nodes and complete initial state. Numeric chain IDs are independent from ICS-20 channel IDs and denomination IDs. ID 21 is reserved. Leave 8 and 23 disabled for historical interpretation because of the [Stride wind-down](https://github.com/Stride-Labs/stride/releases/tag/v35.0.0) and [Sei IBC closure](https://docs.sei.io/learn/sip-03-migration). Both are excluded from the default audit and route catalog. Check [registry provenance](../config/provenance.json) and [channel pairs](../config/routes.json) against the [Cosmos Chain Registry](https://github.com/cosmos/chain-registry) and both on-chain ends. Revalidate network IDs, coin types, raw units, module keys, IBC trace hashes and all custom mappings at each upgrade.
2. Use a new private broker account, deployment identity (`EDGE_STREAM`, e.g. `mainnet-v2-epoch-1`), bucket namespace and wallet endpoint for a fresh epoch. `EDGE_STREAM` names the signed manifest identity. The stream adapter uses fixed broker names `OBSERVATIONS` and `BLOCKS`. Never reuse those logs for an unrelated genesis or reset a cursor under the same public endpoint.
3. Choose a finalized height H **per chain**. Obtain the matching block hash, UTC time and verified state export, including every required module. Stage all observations beginning at H+1, continuously, while building the initial state. Check the first captured height. A pruned node cannot recover an arbitrary missing prefix. Keep backfill or a new matched seed available.
4. Allocate private storage for the database, spools, signed checkpoints and scratch copies. The indexer maps 64 GiB per environment by default. Plan for worst-case growth including staking history, tombstones and private aliases. Reserve additional scratch space for sorting, compacting the origin twice, compression and rollback. Use local filesystems with reliable fsync, file locking and atomic rename semantics.

### Database capacity

`EDGE_MAP_GIB` sets the virtual address range and checkpoint size limit. Choose a whole number from 64 through 512. LMDB allocates disk pages as data grows. Increasing this setting reserves no extra RAM for the working set. Compare `lmdb_file_bytes` with `lmdb_map_bytes` in `cosmos-edge inspect`, and track filesystem space separately. The 80% warning uses file size, which can include reusable pages.

When increasing capacity, first verify disk space on every host and back up the origin. Set `edge_map_gib` in the Ansible inventory. Update and restart readers one region at a time before increasing the publisher limit. Stop all processes sharing an environment together before changing their limits. Include the writer, checkpoint job and auditor. Use the same `EDGE_MAP_GIB` for manual seed, restore, backup and sampling commands. Confirm the new size and readiness before returning each reader to service. A file above the configured limit fails to open.

### Startup replay

Install matching `cosmos-stream` and `cosmos-edge` builds. The [bridge protocol](protocol.md#replication) can group up to 128 consecutive frames per durable LMDB transaction before a replica admits traffic. Set `EDGE_STARTUP_BATCH_FRAMES=1` for a previous reader binary or to compare single-frame recovery. Values from 1 through 128 are supported. A reader with `EDGE_ARCHIVE` configured always commits individually because object publication cannot roll back with LMDB. Live commits remain individual. Readers preserve LMDB's default durable writes in both modes.

Watch `cosmos_edge_startup_frames_total`, `cosmos_edge_startup_batches_total` and `cosmos_edge_startup_microseconds_total` alongside readiness and the applied sequence. The existing `cosmos_edge_commits_total` counts committed frames, including those in batches. Commit and source latency histograms exclude startup batches.

### Optional memory-backed readers

Disk is the default. The [recovery measurements](benchmarks.md#checkpoint-plus-fifteen-minutes-of-replay) show how the storage device affects replay. On a dedicated reader, set `replica_tmpfs_gib` in the Ansible inventory to a positive whole number. Keep `EDGE_DB` in the disk configuration and leave `EDGE_REPLICA_TMPFS_GIB` out of environment files. The [unit](../deploy/ansible/templates/service.j2) sets it only for the selected service. Zero switches back to the disk directory, subject to the ordinary signed identity and sequence checks.

**Every service stop discards the memory-backed replica.** The [private systemd mount](https://man7.org/linux/man-pages/man5/systemd.exec.5.html) exists only for its service instance. A restart requires the signed indexed checkpoint, object store, replay log and verification key. Keep the origin, brokers and backups durable. Stagger reader restarts and maintain a healthy spare while testing them. Check systemd namespace support, memory limits and swap accounting before rollout.

The playbook caps the tmpfs at 75% of host RAM and the configured map size. Allow for LMDB growth, history, new dirty pages, decoder buffers, connections, the OS and any stricter container limit. A 4 GiB allocation on a 16 GiB host could fit the 5M balance-only test. It cannot fit the history-heavy test. The supervisor checks the mount type, capacity, permissions and owner, uses buffered checkpoint writes and requires at least 20% of the volume to remain free after restore. This is a preflight check, with no protection against subsequent exhaustion. On persistent readers, set `EDGE_RESTORE_RESERVE_MIB` to request a specific minimum amount of free space after an indexed restore. Older checkpoints without a signed frame index cannot use this option.

Linux readers expose `cosmos_edge_volume_bytes` and `cosmos_edge_volume_available_bytes` on the private metrics endpoint. These include the reader's mount namespace. The volume alert fires below 20% free for one minute. Check both values alongside the map size, service memory and process restart count. If space is running low, drain the host and increase capacity or return to a suitably sized disk.

### Node setup

[The inventory](../deploy/ansible/hosts.example.yml) groups brokers, the origin, sources and readers. Copy it to an ignored `*.local.yml` file and supply SSH hosts, explicit variables and separate host credentials under `.deploy-secrets/HOST` or an equivalent private directory. The [environment templates](../deploy/ansible/env) document each service. Store secrets and bcrypt password hashes in a vault. Keep the release build tree free of production data.

For the dedicated chain node playbook, install the source host's service account and forwarder first. Prepare a verified, initialized snapshot under `/var/lib/cosmos-indexer/node` owned by `cosmos-indexer`. It needs the chain's original TOML files, trusted genesis and configured outbound peers. Supply the reviewed daemon as `target/fleet/chain-N`, `node_sha256`, `genesis_sha256`, `chain_name`, `chain_number` and `node_role: non-signing-indexer` in private inventory. Use an isolated data directory and a fresh non-validator identity. One daemon per host avoids port and spool conflicts.

Preview staging separately with

```sh
python3 tools/node.py registry.local.json 1 "$NODE_HOME/config" "$NEW_STAGE" --keep-recent 10000
```

Review `app.toml`, `config.toml` and `node.env`. The stager checks chain identity, keeps SDK endpoints on loopback, enables custom pruning and disables tx indexing. A remote signer configuration is rejected. The plugin command comes from `COSMOS_SDK_ABCI`. For Injective the example keeps 100 heights. Verify retention exceeds the maximum enrichment and audit delay. Active-active sources require independent spools. Validate the [exchange prefix](https://github.com/InjectiveLabs/sdk-go/blob/753a6aee5be6644e495a374ce2e5e6bdc943d84a/chain/exchange/types/key.go), MTS list, actual key suffixes and LegacyDec encoding on a canary. Verify dYdX asset IDs and quantums for each chain release.

The pinned Osmosis and dYdX builds use [a Go overlay](../tools/build_daemon.py) to register the SDK listener. Prepare a clean checkout of the revision in `PROFILES`. Run `python3 tools/build_daemon.py osmosis "$OSMO_CHECKOUT" target/fleet/chain-2` or `python3 tools/build_daemon.py dydx "$DYDX_CHECKOUT" target/fleet/chain-3`. Check the resulting executable against a local lab and record the digest of the exact artifact installed. For Osmosis set `reject_config_defaults: true` so a start does not silently rewrite the reviewed settings. Use builds like these only for dedicated index nodes.

For a released Injective binary without an SDK listener, use `--capture comet` and the `injective` registry adapter. Install the matching verified Wasm library from the [same release](https://github.com/InjectiveFoundation/injective-core/releases/tag/v1.21.1-1796733962). Set `INDEXER_CHAIN_ID=4` and the correct first unseeded height on both independent source hosts. The stager disables the ABCI plugin for this mode. The adapter selects keys from bank, distribution, staking and exchange events, then requests actual KV values with `abci_query` at H. It rejects changed heights and keys. Only bank state supplies MTS balances. An eventless write or an unknown event schema can still escape detection. Keep this path on a canary until parity checks cover the release's event variants, slashes, transfers, rewards and exchange trades. Prefer full KV streaming when available.

For the standard `comet` adapter the default coverage is bank state. Optionally enable `"comet_staking": true` on a chain whose staking and distribution modules use the supported SDK store layout. Start with a fresh SDK export containing those modules. The importer emits complete bank maps and separate staking and distribution records. For each live block the sidecar follows the affected validator, delegation, unbonding and reward keys at the same height as the gRPC bank read. It rejects any simultaneous raw bank input. This is event-directed coverage. Check each release against a streaming node before enabling it. A storage change that has no supported event can be missed. Test this path locally with `python3 tools/chain_lab.py gaia /path/to/gaiad --fallback --full-sample`.

#### Injective transaction results

For an Injective SDK plugin, `tools/node.py` sets `INDEXER_EVM_RESULTS=1`. The Comet source reads transaction results directly. Both decode [MsgEthereumTxResponse](https://github.com/InjectiveFoundation/injective-core/blob/v1.20.1/proto/injective/evm/v1/tx.proto) before selecting affected owners. Failed EVM executions produce no token credit. A typed result takes precedence when the same logs also appear as ABCI attributes.

Keep MTS addresses in `mts` using the bank denom's exact case. Include only approved non-MTS contracts in `contracts`. Use lowercase 0x lookup keys for ERC-20, map each to a distinct `erc20:` denomination and set `EVM_RPC` on the local forwarder. Restrict the EVM RPC to loopback. In the isolated lab the flags are `--json-rpc.enable=true --json-rpc.api=eth --json-rpc.address=127.0.0.1:8545 --json-rpc.ws-address=127.0.0.1:8546`. A transfer log can add a transaction to an owner's history. Its value never increments the account balance. Contract reads call `balanceOf` at the block's height. An ERC-20 transfer without that event or a rebase still needs a reconciliation job.

To exercise the [local EVM case](https://github.com/iqlusioninc/cosmos-indexer/actions/runs/51207200282/job/158164571160), supply the [ethers 6.16.0 ESM bundle](https://raw.githubusercontent.com/ethers-io/ethers.js/v6.16.0/dist/ethers.min.js) to `python3 tools/chain_lab.py injective /absolute/path/to/injectived --evm-lab /absolute/path/to/ethers.mjs`. The fixture checks its SHA-256 before import, creates a disposable signer on chain ID 31337 and deploys a minimal contract that emits two mint logs. The SDK must see a balance of 417 and one corresponding history entry both live and after recovery. This checks the node, EVM logs and non-MTS contract path. It does not validate Circle contracts.

### Bootstrap state

On a stopped, isolated dYdX copy, the upstream `export` command [explicitly disables SDK genesis export](https://github.com/dydxprotocol/v4-chain/blob/7497f56326d809d89e03de3489859dd6e74bfc23/protocol/app/export.go). Use the separate CLI built with the overlay. Pass the committed application hash for H from the trusted header **H+1**. The block ID in the tip file identifies the block at H and is a different field.

```sh
target/fleet/chain-3 indexer-dump "$HEIGHT" "$APP_HASH_HEX" "$DYDX_KV" --home "$NODE_COPY"
sha256sum "$DYDX_KV"
```

The command checks the latest committed height and root before iterating four stores. It creates a new, private JSONL file and refuses to replace existing output. Generate the dump on a snapshot copy and keep the live node capturing H+1 onward.

A tip JSON contains numeric `chain_id`, string `network`, integer `height` and `time_ms` and a 64-digit hex `hash`. For an SDK export require the same chain and `initial_height=H+1`. Large exports use `ijson`. The dYdX and Injective SDK importers also require the `subaccounts.subaccounts` and `exchange.balances` arrays respectively. For raw module dumps at H provide one JSON object per live key with hex `key` and `value` fields plus `store`. Include all relevant bank, staking, distribution and custom records. Dumping only keys updated by the next block will miss dormant accounts. A separate `--contracts` JSONL file supplies contract, owner, decimal amount and height for allowlisted non-bank balances.

```sh
set -eo pipefail
umask 077
python3 tools/seed.py registry.local.json "$HUB_TIP" "$HUB_EXPORT" --format sdk \
  --sha256 "$HUB_EXPORT_HASH" > "$STAGE/hub.seed"
python3 tools/seed.py registry.local.json "$OSMO_TIP" "$OSMO_EXPORT" --format sdk \
  --sha256 "$OSMO_EXPORT_HASH" > "$STAGE/osmo.seed"
python3 tools/seed.py registry.local.json "$DYDX_TIP" "$DYDX_KV" --format kv \
  --sha256 "$DYDX_EXPORT_HASH" > "$STAGE/dydx.seed"
cat "$STAGE/hub.seed" "$STAGE/osmo.seed" "$STAGE/dydx.seed" | \
  cosmos-origin seed registry.local.json "$ORIGIN_DB" "$EDGE_ARCHIVE"
EDGE_DB="$ORIGIN_DB" cosmos-edge inspect
```

This example enables exactly the first three networks. Use fresh target directories with existing parents. Each chain's chunks end with a count and SHA-256 seal. A mixed height, missing chain or truncated export fails import. The seals cover the exported stream. They cannot establish that the upstream export included every account. Compare it independently. State begins at sequence 1, without historical transactions or pre-seed in-flight transfers. Use an earlier matched seed plus retained blocks when history or existing journeys are required.

## Private distribution

Configure three brokers on a private network with encrypted routes, verified DNS/IP SANs and separate admin, forward, aggregate and replica credentials. Use [the broker template](../deploy/ansible/templates/nats.conf.j2). Each client needs comma-separated `NATS_URL` entries, `NATS_CA` and `NATS_USER` with `NATS_PASSWORD_FILE`, or compatible `NATS_CREDS`. The Rust adapter requires TLS. Disable unsolicited network access to the broker ports and keep monitoring on loopback.

```sh
ansible-playbook -i "$INVENTORY" deploy/ansible/site.yml --limit brokers -e bootstrap_brokers=true
# With administrator credentials, once per fresh broker account
STREAM_BOOTSTRAP=seeded cosmos-stream provision
```

Use `STREAM_BOOTSTRAP=empty` only for isolated unseeded fixtures. Both streams are replicated three ways with a four-hour limit and a ten-minute deduplication window. Provisioned limits are 32 MiB for observations and 16 MiB for frames. Account for subject headers and actual broker capacity. Alert on rejected publications and unblock a stalled writer before the retention window closes. Reduce source volume or change the protocol deliberately if a single finalized block exceeds the limit. Never split a finalized block into unrelated public frames.
### Start the sources and origin

Deploy sources against the private log. A live writer requires an initial state import covering the enabled registry. Only isolated fixtures may explicitly set `STREAM_BOOTSTRAP=empty`.

```sh
ansible-playbook -i "$INVENTORY" deploy/ansible/site.yml --limit sources
ansible-playbook -i "$INVENTORY" deploy/ansible/nodes.yml
```

For manual operation, load the matching [service environment](../deploy/ansible/env). Run each long-lived command in its own supervised process. All spools are private. Give each independent source its own directory and forwarder.

| Process | Required configuration and checks |
| --- | --- |
| `cosmos-stream forward` | Local `INDEXER_SPOOL`, `INDEXER_REGISTRY`, forward credentials and local `SOURCE_GRPC` or `EVM_RPC` for allowlisted contract queries. Avoid overlap with the MTS bank registry. |
| SDK node plus `cosmos-adr038` | The daemon starts its plugin. Check finalize/commit pairing and a writable fsynced spool. Use one independent pair per redundant source. |
| `cosmos-source comet` | `INDEXER_CHAIN_ID`, registry, RPC, WS, gRPC and `START_HEIGHT=H+1`. Generic `comet` profiles fetch whole bank snapshots. The `injective` adapter fetches selected store values at H. Set `COMET_BASE64_EVENTS=1` for legacy attributes. |
| `cosmos-source evm` | One listener per source. Set `CCTP_DOMAIN` to 0 for Ethereum, 3 for Arbitrum or 6 for Base. Use a matching `SOURCE_RPC`, optional `SOURCE_WS` and a deliberate finalized start height. |
| `cosmos-source solana` | Finalized slot in `START_HEIGHT` and corresponding RPC with optional WS. The source checks the [genesis hash](https://solana.com/docs/rpc/http/getgenesishash) and the node's retention floor. Confirm transaction history retention and paging limits separately. |
| `cosmos-source iris` | Run alongside each external listener with its matching spool. It retains unresolved burns for polling. Monitor the age and count of pending entries. |
| `cosmos-stream aggregate` | Single writer, `ORIGIN_DB`, `INDEXER_REGISTRY`, `EDGE_ARCHIVE`, `AUDIT_ACTIVE_DIR`, `ARCHIVE_DESTINATION` and aggregate credentials. |

Check addresses and networks against [Circle's USDC registry](https://developers.circle.com/stablecoins/usdc-contract-addresses) and [CCTP deployments](https://developers.circle.com/cctp/references/contract-addresses). Finalized external scans use WS to wake the poller at most once per second. Omit `SOURCE_WS` on metered external endpoints to poll every four seconds on EVM or three on Solana. Their latency includes the source's finality and Iris availability. They cannot be covered by a subsecond Cosmos-only target.

Use one dedicated spool per source, shared only with its matching forwarder and Iris process where applicable. Each polling cursor is bound to the network via `.source`. An unidentified `.next` fails startup. When upgrading a legacy spool, stop and drain the old source, verify the network and first unsent height from retained logs and start a new directory at that height. Never copy a cursor between chains.

The supplied Noble badges use UTC calendar boundaries for the [January 12, 2027 pause and January 13 manual redemption start](https://www.circle.com/fr/blog/circle-is-discontinuing-support-for-usdc-and-cctp-v1-on-noble). These are operator policy dates, with no guaranteed exact pause time. Eligibility depends on the issuer, account and custody state. IBC vouchers cannot establish eligibility. Recheck the policy before publishing or revising the dictionary.

On Linux the forwarder registers an inotify watch before its first scan. Hard links and renames wake it immediately. The sorted directory remains authoritative and is checked every 100 ms even if no event arrives. When the watcher is unavailable it polls every 20 ms. Keep producers and consumers on a local filesystem with atomic hard-link and rename support.

The local Gaia lab also accepts `--fallback --downtime`. The test adds a second validator to its temporary genesis and deliberately leaves that validator offline. It checks both the on-chain penalty and the recovered reward data. Never reproduce this with a funded validator.

### Replay a pair of committed blocks

Choose a trusted CometBFT endpoint to check a candidate network. Supply a height below its current tip or omit the height to use tip minus two. This command works without a spool, a running indexer or an enabled production profile.

```sh
SOURCE_RPC=http://127.0.0.1:26657 SOURCE_GRPC=http://127.0.0.1:9090 \
  cosmos-source audit-block config/chains.json 1
```

The check verifies the chain ID, parent link and both result heights, then decodes the blocks and attributes transactions. It selects up to two distinct owner and denomination pairs from the second block using its hash. For each pair it queries committed `x/bank` KV state at both heights. A temporary reducer and reader apply the frames, including any deletion. The wallet query must return the expected height, denomination metadata and amount. The report excludes addresses. Blocks without bank events yield zero comparisons.

With `SOURCE_GRPC` the reference is `AllBalances` at the same height. Without it the check calls [the SDK Balance query](https://github.com/cosmos/cosmos-sdk/blob/v0.50.13/proto/cosmos/bank/v1beta1/query.proto) over ABCI on the selected RPC. Responses from one provider test decoding and consistency only. For old Comet forks, set `COMET_BASE64_EVENTS=1` to force base64 attributes or `0` to disable detection. This isolated run samples native bank keys even for fallback profiles. It skips contract reads and live subscriptions. It cannot replace a complete seed, the daily auditor or a light client.

For a fleet, run `python3 tools/audit_networks.py --endpoints targets.local.json`. The private file maps numeric IDs to objects such as `{"1":{"rpc":"http://127.0.0.1:26657","grpc":"http://127.0.0.1:9090"}}`. Optional `height` and `legacy` fields pin a block and encoding. Use `--bin bin/cosmos-source` with the Linux package. The default exit status requires at least one sampled balance per selected network.

For a small public sample, `python3 tools/audit_networks.py --directory 1 2` selects the Hub and Osmosis through [Cosmos Directory](https://github.com/eco-stake/cosmos-directory). Omitting the IDs requests each candidate sequentially. The proxy may select different nodes for different calls. Use `--report-only` to collect partial coverage. Balance, parent and height mismatches still fail, as does a run with no matched balances. Check the per-chain status and repeat failed probes on trusted infrastructure before enabling a profile.

Use `--active` on the fleet command or `active` in place of the height on `audit-block` to prefer the busiest of 20 confirmed blocks. This uses a single [CometBFT header page](https://github.com/cometbft/cometbft/blob/v0.38.19/rpc/core/blocks.go) and works without a transaction index. When metadata is unavailable, it keeps the normal confirmed tip sample. An explicit height in an endpoint file takes precedence. The [public sample file](../examples/public-sample.json) lists alternative RPCs from the [Chain Registry](https://github.com/cosmos/chain-registry). Check endpoint availability and usage policies before running it. Do not rely on these nodes for a production seed.

For a quiet network use `--with-holders` or `holders`. If that block contains no bank keys, the checker asks the [SDK bank service](https://github.com/cosmos/cosmos-sdk/blob/v0.50.13/proto/cosmos/bank/v1beta1/query.proto) for up to two holders of the configured bond denom at the same height. Each must have a positive balance matching the reference query. Both heights still go through the raw KV, reducer and wallet checks. The report distinguishes `matched_holders` from event-selected `matched` samples. The first page is biased by address order. Holders may include modules, and no balance change is required.

```sh
python3 tools/audit_networks.py --endpoints examples/holder-sample.json --with-holders --report-only
```

### Audit a historical CCTP transfer

Pick a completed Injective EVM transaction with a single USDC mint from Ethereum, Arbitrum, Base or Solana. Use the [EVM transaction hash](https://docs.injective.network/developers-evm/network-information) on chain 1776. A Cosmos transaction hash identifies a different envelope. The command accepts no signing material. It makes read requests and leaves the queue and databases untouched.

```sh
EVM_RPC=https://sentry.evm-rpc.injective.network/ \
  cosmos-source audit-cctp "$INJECTIVE_EVM_TX"
```

The command verifies receipt success and membership in the block reported by the provider. It checks the source token, destination USDC contract, recipient, fee and net amount across `MessageReceived` and `MintAndWithdraw`. It queries [Iris V2 by nonce](https://developers.circle.com/api-reference/cctp/all/get-messages-v2) and compares the executed finality and entire burn body. The report omits addresses, hashes and amounts. Your providers still see the lookup.

For a second observation, set `SOURCE_RPC` to an archival RPC for the returned source domain and run the command again. A successful report must now include `"source_receipt_checked":true`. On EVM it checks chain ID, block membership and finality. On Solana it checks the genesis hash and uses a finalized transaction. Either path requires one matching burn with the same token, participants, amount, fee cap, hook, caller and requested finality. Duplicate indistinguishable deposits are ambiguous. Use a different sample.

With both receipts the auditor also reports `"wallet_replays_checked":6`. It tries every arrival order of the burn, Iris message and mint in isolated temporary databases, passes the changes through the frame encoder, then reopens the reader. Both participants must see one completed journey with the same ID in a delta and a fresh sync. The exercise makes no balance or onward IBC assumptions. With no `SOURCE_RPC` this count is zero because the burn log position is unknown.

This consistency check trusts the selected providers and the HTTPS response from Circle. It does not verify the attestation signature independently, prove a bank balance or establish that the mint continued through IBC. A new attestation with a different expiration can also cause a historical mismatch.

#### Reconcile a direct mint with the Injective bank

For a recent, direct Base transfer, use the [Injective public endpoints](https://docs.injective.network/infra/public-endpoints) for a single read-only sample.

```sh
EVM_RPC=https://sentry.evm-rpc.injective.network/ SOURCE_RPC=https://mainnet.base.org \
  DESTINATION_RPC=https://sentry.tm.injective.network CCTP_DOMAIN=6 AUDIT_RPC_DELAY_MS=1000 \
  EVM_WS=wss://sentry.evm-ws.injective.network \
  cosmos-source audit-cctp watch --bank config/chains.json
```

To follow the same observations through the broker and the TypeScript client, use `python3 tools/cctp_sample.py` in place of the final command. Keep the environment assignments. The [wallet check](../extension/tests/cctp-sample.mjs) requires one subscription, a single net bank credit at mint, the same journey through burn and attestation, and a matching cold reopen. It uses the [local broker prerequisites](relay.md#check-a-completed-delivery). From a source checkout, `python3 tools/cctp_sample.py --synthetic` exercises the same path with a generated transfer and no public RPC.

For a second pass the tools briefly store the normalized blocks, public transaction identifiers and expected amounts in a private temporary directory. The isolated replay clears the provider and transaction submission settings. Do not use these partial observations to seed a serving replica.

Use `watch` with a pruned node. The command starts within 24 blocks of the EVM tip and follows confirmed logs for at most 20 minutes or 120 checks. A [WebSocket notification](https://docs.injective.network/developers-evm/network-information) wakes the scanner. Without one it polls every 12 seconds. It captures the bank state while waiting up to 20 more minutes for EVM source finality. If the receipt had to wait, the auditor reads it again and verifies its canonical block. A reorganization, missing data or a timeout fails the audit.

`recent` searches at most four 1,000-block windows ending five blocks below the EVM tip. The source domain must be 0, 3, 5 or 6. Supply the matching source provider. With a known transaction, replace `recent` with its EVM hash and use nodes retaining both Injective heights. This is an opt-in diagnostic. An empty window, pruned state, a provider error or an unrelated change to the same balance can prevent a result.

The [bank check](../src/source/audit_block/mint.rs) links the receipt to a successful Cosmos execution by nonce and message body. It reads the bank key and bank query independently at H−1 and H. A result of `"verified_bank_heights":2` requires the exact net credit, unchanged holdings after the burn and attestation, and a single completed journey in the delta and full read. It excludes immediate onward IBC transfers and trusts the RPCs for state. No wallet address or amount is printed.

### Archives and signed checkpoints

Keep `cosmos-edge` on the archive service's `PATH`, or set `EDGE_BINARY` to its absolute path. History names hash the decoded Protobuf. If a retry encounters a different Zstandard encoding, the publisher checks both decoded payloads against that name and accepts only equal bytes. The originally published object remains in place. Dictionary and checkpoint comparisons remain byte-exact. Only a local test server should set `EDGE_LOCAL_OBJECTS=1` to serve the public dictionary and sealed history from `EDGE_ARCHIVE`.

Use separate R2 buckets and credentials. Only the public archive can have a CDN domain. Keep the checkpoint signing key private on the publisher and pin its public key on each replica. The boto3 backend uses [R2's HTTPS S3 endpoint](https://developers.cloudflare.com/r2/examples/aws/boto3/), `R2_ENDPOINT`, `R2_BUCKET` and standard AWS credential discovery.

The replica fetches indexed checkpoints using [conditional R2 range reads](https://developers.cloudflare.com/r2/api/s3/api/). It pins the object version from HEAD, verifies each range and keeps up to eight 8 MiB parts in flight or waiting for the decoder. Size and ETag checks protect the transfer. The signed manifest, frame digests and whole-object digest authenticate the checkpoint before installation.

```sh
umask 077
openssl genpkey -algorithm ed25519 -out "$PRIVATE/checkpoint.key"
openssl pkey -in "$PRIVATE/checkpoint.key" -pubout -out "$PRIVATE/checkpoint.pem"
```

Run the following roles with separate environments. For a local test substitute `--directory "$OBJECTS"` for R2 on each storage command, with separate stores per role.

```sh
# Public archive writer, continuously
python3 tools/storage.py archive --root "$EDGE_ARCHIVE" --spool --follow
# Private checkpoint publisher, immediately after seeding and every 15 minutes
EDGE_DB="$ORIGIN_DB" python3 tools/storage.py publish --key "$PRIVATE/checkpoint.key"
# Private checkpoint reader, to a fresh test path
EDGE_DB="$NEW_REPLICA" python3 tools/storage.py restore --key "$PRIVATE/checkpoint.pem"
```

Only allowlisted file patterns under `history`, `denoms` and `proofs` are published by the archive process. The continuous uploader watches each directory independently. A stalled history PUT leaves dictionary publication available. Set `ARCHIVE_WORKERS` or `--workers` from 1 to 16, default 8, for parallel history uploads. It queues at most twice that many pages per batch and removes each page only after acknowledgement. Use one uploader per spool. Dictionaries and proofs retain local digest receipts and are checked again after either file changes. Restarting the watcher rebuilds its in-memory receipt cache.

The origin's `ARCHIVE_DESTINATION` must exactly equal the endpoint without a trailing slash, followed by a slash and the public bucket name. For a directory use its absolute `file:///` URI. This gate waits for the correct dictionary receipt before publishing a frame. An archive outage can stall a new dictionary version. Alert on the outbox before the retained input window expires. Disable negative caching for newly sealed history because upload is asynchronous.

The private publisher exports reader rows from one LMDB read transaction into a fresh directory. It skips the entire origin table and its raw observation cursor. Destination commits are batched to limit dirty pages. Keep enough free space on the writer for pages pinned while this transaction is open. The publisher checks the copied sequence and waits up to five seconds for confirmation of any pending frame. An unconfirmed outbox prevents publication. The publisher uploads the digest-named compressed file and a small frame index, then updates `v2/latest.json` with an Ed25519 signature over the stream identity, schema, sequence, time, size and both SHA-256 digests. Check publisher status and retry before the maximum accepted age of three hours.

For a new checkpoint the reader verifies the manifest and index, then pipes ordered range downloads to `cosmos-edge restore-stream`. It authenticates each compressed frame against the index before decoding into private staging. A single writer stores the verified blocks by offset. The reader verifies the complete object's SHA-256, trailer, length, database schema, sequence and absence of private records before installation. A missing or corrupt index fails closed. A signed legacy manifest without `index_sha256` uses the whole-file download and verify path. Deploy compatible Python and Rust binaries together.

The optional `.idx` object contains one 32-byte BLAKE3 digest per compressed frame in order followed by the exact Zstandard seek table. The default 64 GiB map permits 8,192 entries or 327,697 bytes. At 512 GiB the limit is 65,536 entries or 2,621,457 bytes. Its SHA-256 is both its object name and the signed `index_sha256` value. The standard `.lmdb.zst` object stays compatible with older readers within their size limits. Use `EDGE_CHECKPOINT_WORKERS` from 1 to 8 to tune decompression. Reserve memory for up to three pairs of compressed and raw buffers per worker plus two pairs in transit, codec state, the SDK transfer queue and the OS page cache.

On Linux, `EDGE_CHECKPOINT_DIRECT=1` enables preallocation and parallel `O_DIRECT` writes to the private staging file during indexed restores. The default is buffered I/O. This option requires a filesystem supporting `fallocate` and 4 KiB aligned direct writes. Test the target volume with `TMPDIR=/path/on/volume cargo test --locked --release --bin cosmos-edge direct_restore_checks -- --ignored`. Unsupported operations stop the restore. Set the variable to `0` to retry with buffered writes. Legacy restores and files whose sizes are not multiples of 4 KiB use the buffered path. Both paths verify the authenticated data and sync the file before opening the database.

In the aggregator inventory, `checkpoint_minutes` selects a 5, 10, 15, 20, 30 or 60 minute period. The default is 15 minutes. Set the same interval in the [cost calculator](costs.html). A longer period reduces writer uploads and increases the log needed on recovery. Measure the full job duration under load and choose a period longer than that duration. Verify that at least two successful checkpoints and their replay tails fit inside the four-hour log.

The example Terraform inputs set `checkpoint_retention_days = 2` to bound private storage costs. [The rule](../deploy/cloudflare/retention.tf) owns the complete lifecycle policy of that dedicated private bucket. Review existing rules before enabling it. It expires only objects under `v2/checkpoints/` and aborts incomplete uploads in that prefix after one day. The public archive and latest pointer are outside the prefix. A stopped publisher eventually leaves a dangling pointer, so alert well before the three-hour recovery limit and test a new restore regularly. Omitting the variable leaves a new bucket unmanaged. [Budget assumptions](costs.md) explain the retention tradeoff.

### Private writer backup

Keep a separate encrypted, private backup location with enough space for a compact copy and a restored writer. Use a different Ed25519 key pair from the edge snapshot publisher. Keep its public key and the expected epoch outside the backup. The helper signs a file inventory and does **not** encrypt the files. Never publish them to the edge, a public bucket or a support issue.

```sh
umask 077
python3 tools/writer_backup.py --epoch "$EDGE_STREAM" save \
  --db "$ORIGIN_DB" --archive "$EDGE_ARCHIVE" --registry "$INDEXER_REGISTRY" \
  --audit "$AUDIT_ACTIVE_DIR" --key "$PRIVATE/writer.key" --target "$BACKUP"
python3 tools/writer_backup.py --epoch "$EDGE_STREAM" recover \
  --backup "$BACKUP" --key "$PRIVATE/writer.pem" --target "$RESTORED"
```

Both targets must be new directories with existing parents. Omit `--audit` when sampling is disabled. Save uses a consistent compact LMDB copy, including the raw cursor, aliases and any pending outbox. It copies immutable dictionaries, queued history, proof objects and optional audit samples. Already uploaded pages stay in the public archive. The backup excludes credentials, archive receipts, broker data and source spools. Back up those dependencies separately. Audit samples can be newer than the database copy.

Recover verifies the signature, epoch and file digests before installing the tree. Fence the former writer. Confirm the retained observation window covers `raw_seq + 1`, and that the frame log still contains every sequence that must be reconciled, including a pending publication. Check the signed creation time and expected cursors independently. A signature alone cannot detect an old valid backup. Point the new writer at `origin`, `archive`, `registry.json` and `active` below the restored directory. Start the archive publisher first to rebuild receipts. Compare replay with retained broker frames and check chain parity before readmission. If the window is exhausted, seed a new epoch.

### Readers, backups and rollback

`tools/replica.py` asks `cosmos-stream bounds` for the frame window, checks the existing LMDB, and restores a signed checkpoint when necessary. It rejects a snapshot older than the replay window or ahead of the stream. On a warm boot it checks the original signed `.edge-checkpoint.json` against the pinned key, deployment epoch and local sequence. Use a new path and a verified restore for an unmarked database, key rotation or epoch change. Old or recognized corrupt directories move aside only after verification. Inspect and remove obsolete copies explicitly after recovery. Unexpected paths, incompatible schemas and permission failures need operator attention. The supervisor retains an exclusive lock across exec and starts `cosmos-stream replica`, which owns the child HTTP process.

Set `EDGE_REQUIRED_CHAINS` and an explicit maximum age for launch chains. A required chain stall drains the whole replica, including otherwise healthy chains. Use a sequenced health observation to flag an optional chain as degraded when the operator detects a problem. E.g. `{"type":"health","time_ms":1800000000000,"degraded":[7],"recovered":[]}` in a private forwarder spool, with a current timestamp. Reverse the lists after verification. Monitor readiness, broker retention, disk headroom and per-chain tips with [Prometheus and Grafana](../deploy/monitoring).

* **Data gap** — Stop promotion. Preserve the input and inspect the last durable height and hashes. Recover exact missing finalized data or build a new matched epoch. Never force advance `applied_seq`.
* **Reader failure** — Withdraw the unhealthy host, recover from checkpoint plus tail, confirm parity and then let the monitor return it to service. An ahead-of-log condition requires checking account and epoch identity.
* **Writer failure** — Fence the former writer before starting another. Recover the complete private origin database, dictionary files, spool and private audit data from a consistent protected backup. Reconcile pending publications and compare the source cursor to retained observations. The redacted edge checkpoint cannot replace private origin state. Rebootstrap if the gap cannot be replayed.
* **Upgrade** — Test new module prefixes against a canary, replay a recorded window and compare to height-matched node queries. Roll back a binary only when the storage schema and chain version allow it. A new genesis, scale correction or incompatible schema needs new state and a fresh client cache namespace.
## Regional ingress and wallet

Review [the Terraform configuration](../deploy/cloudflare) and set `CLOUDFLARE_API_TOKEN` through a protected environment. The launch example covers Ashburn, San Jose, Frankfurt and Tokyo. The larger example adds Seoul, Singapore, São Paulo and London with two readers per metro. Compute hosts, private routes, independent sentries and node data are external inputs. Plan against a test zone first.

```sh
terraform -chdir=deploy/cloudflare init
terraform -chdir=deploy/cloudflare validate
terraform -chdir=deploy/cloudflare plan -var-file=launch.local.tfvars.json
```

Create `launch.local.tfvars.json` from the example. Review a private plan before applying. Publication is off by default. Zone-wide HTTP/3, WAF, rate and cache rules are opt-in because zone entry points can already exist. Reconcile existing rules, check feature availability and keep the API and session issuer outside the object cache. Public ingress uses a unique [tunnel per reader](https://developers.cloudflare.com/cloudflare-one/networks/connectors/cloudflare-tunnel/routing-to-tunnel/public-load-balancers/). Securely install each tunnel token on its own machine. The tunnel denies `/metrics`. The default 60-second monitor cannot guarantee ten-second regional drain. Check the actual detection and propagation times and plan entitlements.

For optional faster read failover, set `read_backup = true` and build with `EDGE_BACKUP_URL=https://backup.example.org`. This puts the second pool first for each geographic route. Both hostnames must lead to trusted readers in the same deployment epoch and share token validation. The policy groups both hosts under the same IP budget, bypasses caches and denies both transaction paths on the backup. With an external zone policy, implement these rules before publishing either hostname. Verify provider limits and pricing for the extra load balancer.

The SDK permits one alternate attempt for sync, stream setup or the same prefix bucket on a transport failure, timeout, 502–504, 521–526 or a lagging cursor. A read with an alternate gets an initial 1.8 s budget followed by 3.5 s for the other route. It prefers a working backup for 30 s. Streams emit comments every two idle seconds while healthy. The SDK reconnects after six seconds without data. It retains an observed sequence floor across reconnects. An authorization error or rate limit stops that attempt without switching hosts. Neither simulation nor submission has an automatic retry. [Cloudflare adaptive routing](https://developers.cloudflare.com/load-balancing/understand-basics/adaptive-routing/) alone does not cover a reader's 503. The SDK can recover individual sessions before complete fleet drain, which still depends on the load balancer.

Configure [the challenge Worker](../deploy/issuer) using `wrangler.example.toml`, an extension ID controlled by the operator, a [Turnstile site and secret](https://developers.cloudflare.com/turnstile/get-started/server-side-validation/) and a random 32-byte HMAC key encoded as 64 hex digits. Provision the latter using `wrangler secret put TOKEN_KEY` and the same material as `EDGE_TOKEN_KEY_FILE` on authorized readers. Do not distribute the shared key to the extension. Sessions expire after five minutes, with per-reader budgets of 300 reads and 20 relay requests per session per minute. Configure IP limits separately.

Use `ALLOW_RELAY=false` and omit `EDGE_SENTRIES` until transaction handling has passed review. To opt in, supply a local file mapping numeric IDs to pinned gRPC origins such as `{"1":"http://127.0.0.1:9090"}`, permit relay tokens at the issuer and install protected private tunnels to the right sentries. A relay token enables generic signed transaction forwarding for configured networks. Keep independent admission controls at sentries.

For [direct delivery to enrolled validators](routing.md), set `EDGE_TX_ROUTES` to a separate private router config after verifying the sentry mapping. Keep both transaction POST paths, simulation and the receipt stream out of caches and access-body logs. Disable automatic POST retries. Keep receipt streams on the admitting replica when possible. The portfolio remains readable without the router or gateways.

```sh
ansible-playbook -i "$INVENTORY" deploy/ansible/site.yml --limit aggregators
ansible-playbook -i "$INVENTORY" deploy/ansible/site.yml --limit replicas
EDGE_URL=https://edge.example.org CDN_URL=https://assets.example.org \
  AUTH_URL=https://access.example.org CHAIN_REGISTRY="$PWD/registry.local.json" \
  node extension/build.mjs
python3 tools/package.py
```

For optional verification add `WITH_PROOFS=1` and `GOROOT="$(go env GOROOT)"` to the build environment after preparing the Go proof module. Load `extension/dist` into a test profile. Inspect the generated manifest, permitted origins and `target/cosmos-indexer-mv3.zip` before distribution. Endpoint names and public chain identifiers are compiled into the extension. Dictionary revisions remain server-side.

For the daily auditor set `AUDIT_NODES` to a private JSON file mapping **every** enabled chain ID to a trusted gRPC endpoint. `cosmos-audit` reads the previous UTC day's sampled active owners and checks each local bank view against the node at the same height. It emits counts, ranges and status, never the sampled addresses. It fails for insufficient samples, differences or query failures. Protect and expire sample files on the origin. See [benchmarks and gates](benchmarks.md) before enabling traffic.
