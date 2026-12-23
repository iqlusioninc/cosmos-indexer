# Send a transaction to the next proposer

A wallet can send an already signed Cosmos SDK transaction to an enrolled validator through a regional edge. The operator runs a small gateway next to that validator. The edge predicts which validator can still include the transaction and opens the connection ahead of time. A separate [wallet receipt](sdk.md#route-a-signed-transaction) reports what the indexer actually saw in a block.

**Experimental and disabled by default.** This requires a cooperating validator. A public consensus address alone provides no submission endpoint. The gateway needs no validator signing key, node key, wallet keys or access to node files. Only install it with the validator operator's approval.

## Choose delivery

| SDK choice | What the edge sends in parallel | When the first proposer is unavailable |
| --- | --- | --- |
| `fast` (wallet default) | Primary gRPC sentry and predicted proposer | Primary sentry |
| `reliable` | Fast paths, a distinct following proposer when eligible and up to two backup sentries | Remaining eligible paths |
| `proposer` | One predicted proposer through its authenticated gateway | Reject before sending, with no sentry fallback |
| `sentry` (wire default) | Primary gRPC sentry | No direct route requested |

The gateway submits the same signed bytes to its local CometBFT `broadcast_tx_sync`. Any recipient can publish the transaction. [Mempool gossip is normally enabled](https://github.com/cometbft/cometbft/blob/v0.38.27/config/config.go#L691-L696), including for proposer-only submissions. This provides no confidentiality against the operator, ordering guarantee, censorship protection or priority over other users. Independent fee, gas, sequence and [proposal selection](https://github.com/cometbft/cometbft/blob/v0.38.27/state/execution.go#L126-L143) rules still apply.

## Enroll a validator

Start with one test network. The [Linux archive](linux.md) includes `bin/cosmos-tx-gateway`. A source checkout can build it with `cargo build --locked --release --bin cosmos-tx-gateway`. The example paths below are relative to the extracted archive.

1. At the validator, read `curl --fail --silent http://127.0.0.1:26657/status`. Check `node_info.network`, `sync_info.catching_up`, `validator_info.address` and positive `validator_info.voting_power`. Confirm the 40-digit hex **consensus address** with the operator over an independent channel. A staking operator address, peer ID or public key will not work.
2. Exchange dedicated TLS trust roots. Issue a server certificate with `serverAuth` and the SAN of the edge's tunnel endpoint (`IP:127.0.0.1` in the example). Issue a separate router certificate with `clientAuth`. Each identity PEM contains the leaf, any intermediates and its matching private key. Keep each private key readable only by its own service. Exchange public CA certificates only. Use a distinct server trust root for each operator and a restricted client CA for authorized routers. Anyone with a client certificate under that CA can submit signed transactions.
3. Copy [gateway.json.example](../deploy/routing/gateway.json.example) to `/etc/cosmos-tx/gateway.json`. Replace the network and placeholder address. Set `client_ca_pem` to the router CA and `server_pem` to this gateway's identity. Both the listener and validator RPC must use loopback. Keep CometBFT RPC, gRPC, the node home and signing services off the public network.
4. Run the read-only preflight as the dedicated gateway user. It checks configuration, the local TLS files, network, freshness, consensus address and voting power. It sends no transaction. Start the service only after it passes.

```sh
bin/cosmos-tx-gateway --check /etc/cosmos-tx/gateway.json
bin/cosmos-tx-gateway /etc/cosmos-tx/gateway.json
```

For systemd, the [sample unit](../deploy/routing/cosmos-tx-gateway.service) expects the binary at `/opt/cosmos-indexer/cosmos-tx-gateway` and a dedicated `cosmos-tx` user with no node-home permissions. It permits loopback traffic only. Run a separately managed private TCP tunnel from `127.0.0.1:19443` at the edge to `127.0.0.1:9443` at the validator. Preserve TLS end to end. Repeat on a separate local port for each validator. Avoid logging payloads, credentials or transaction hashes at either end.

## Configure a replica

First enable [authenticated relay access](operations.md#regional-ingress-and-wallet) for a healthy replica. Use the same numeric chain ID, network and epoch as the ingestion profile. Verify the network on every sentry independently. The router uses the observer and validator node to check network identity. A gRPC sentry remains an operator trust decision.

* Stage a primary sentry file such as `{"1":"http://127.0.0.1:9090"}`. Set `EDGE_SENTRIES` to its **path**.
* Copy [routes.json.example](../deploy/routing/routes.json.example) to a private path. This file is separate from the ingestion registry. Point `comet` and optional `websocket` at a trusted, synchronized full node for the same chain. Allow `status`, `consensus_state`, `validators` and `block_results`. The WebSocket provides wakeups only.
* Set `client_pem` to the router identity. Enter each enrolled consensus address, HTTPS tunnel origin and server `ca_pem`. Remove unused `backup_sentries`. Supply distinct gRPC endpoints if used. No wallet or on-chain event can add an endpoint.
* Set the following environment variables in the replica's private service configuration and restart it. Keep relay token issuance off until the routes and ingress rules have been reviewed.

```sh
EDGE_TOKEN_KEY_FILE=/etc/cosmos-indexer/access.key
EDGE_SENTRIES=/etc/cosmos-indexer/sentries.json
EDGE_TX_ROUTES=/etc/cosmos-indexer/routes.json
```

The gateway requires TLS 1.3 client authentication. The edge probes `GET /v1/ready`, checks the network, validator and height, then reuses the connection for `POST /v1/tx`. The gateway checks its own node again before forwarding and accepts targets only one to three heights ahead of its local committed tip. An authenticated receipt establishes what that operator reported. It is not a consensus proof.

To disable direct routing, unset `EDGE_TX_ROUTES` and restart the replica. Fast and Reliable then use only the primary sentry and report `not_configured`. Proposer-only submissions fail closed. To disable all submission, stop relay token issuance and unset `EDGE_SENTRIES` as well. Restart services after changing endpoints or rotating certificates.

## How a target is chosen

Let `H` be the height CometBFT is currently deciding, one past the committed tip.

1. The observer polls independently of the block indexer. It checks the network, sync status, block age and height/round/step. Each new height triggers a complete, height-pinned validator set read. A stale, regressed or inconsistent observation disables the route.
2. During round-zero `NewHeight`, the observer uses the node's reported proposer for `H` until `start_time - cutoff_margin_ms`. It stops earlier if a proposal or valid block already exists. [CometBFT can prepare a proposal immediately after entering a round](https://github.com/cometbft/cometbft/blob/v0.38.27/consensus/state.go#L975-L1029) and [reuse a valid block](https://github.com/cometbft/cometbft/blob/v0.38.27/consensus/state.go#L1115-L1124). A round change therefore never reopens a missed window.
3. After the cutoff the first target is `H+1`. The observer applies [validator updates from H−1](https://github.com/cometbft/cometbft/blob/v0.38.27/state/execution.go#L585-L630) to the set at `H` and advances [weighted proposer priority](https://github.com/cometbft/cometbft/blob/v0.38.27/types/validator_set.go#L117-L185). The following target for Reliable is speculative beyond the next height. Unknown later power changes can alter it. Unavailable results or unsupported update keys suppress forecasts. The current proposer can still be used before its cutoff.
4. Only enrolled targets with recent successful health probes qualify. The edge starts all eligible attempts together. It returns the first matching, successful CheckTx receipt and lets remaining attempts finish under their deadlines. A fast sentry response cannot cancel a slower validator submission.

The reference behavior is CometBFT 0.38 with Ed25519 validator updates. Validate other releases, custom proposer selection and app-side mempools on a disposable network first. Synchronize clocks. Tune the example `125 ms` cutoff for the measured edge-to-validator delay, local CheckTx time and clock skew. A chain with little time between commit and proposal may need the forecast almost every time.

## Interpret receipts and failures

The [wire protocol](protocol.md#wallet-reads) carries the transaction only in the POST body. Simulation always uses the primary gRPC sentry. All four transaction routes require a relay token. Keep these endpoints out of caches and disable proxy retries of POST requests.

* `TxResult.code == 0` means a node accepted CheckTx. `accepted_by` names the first successful path. Only gateway receipts carry a consensus address and target height/round. `attempts` counts scheduled sends. `elapsed_ms` measures the edge race. `fallback` describes a missing first route at planning time (`no_schedule`, `not_enrolled`, `not_ready` or `not_configured`). A sentry winning the race does not imply a gateway failure.
* An edge coalesces identical in-flight submissions by chain, mode and transaction hash. A gateway coalesces by hash. Both reuse successful receipts for 15 seconds. `reused` marks a shared result. This cache is local to each process. Disconnecting cannot recall a submitted transaction.
* A nonzero CheckTx code means every attempted path answered with a rejection. `400` indicates a bad request or mode/path mismatch. `401` requires relay access. `429` indicates admission limits. `503` indicates an unhealthy edge or no eligible strict route. `502` or a dropped connection can mean a node accepted the transaction before its reply was lost. Check the hash before retrying or signing anything else.
* The admitting replica tracks up to 8,192 hashes per configured chain for 120 seconds. `POST /v1/tx/stream` returns one `included` event after the matching transaction summary commits to LMDB, including a nonzero execution code on failure. A reconnected client can read it during that window. Prefer affinity to the same replica. Failover, expiration, capacity, missing summaries or unconfigured routing can produce `404` or a closed stream. Reconcile through indexed history or an independent node. A missing receipt never proves rejection.

## Verify and measure

From the repository root on Linux with Rust, the project build dependencies, Node.js 26, OpenSSL, `nats-server` 2.15.4 and Python 3.11+, run these commands with unused loopback ports and the pinned Gaia v29.2.1 binary.

```sh
cargo build --locked --bins
node extension/tests/routing-lab.mjs
cargo build --locked --manifest-path services/jetstream/Cargo.toml
python3 tools/routing_gaia.py /path/to/gaiad
```

The synthetic lab checks authentication, duplicate suppression, failure paths and post-commit SSE. The Gaia lab creates two disposable equal-power validators, disables mempool gossip and uses six independent test accounts. It compares the four strict receipts to the actual block height, proposer and execution result, including two submissions after cutoff. It also checks sentry-only and Fast admission. The Comet source, three TLS brokers, writer, replica and SDK independently deliver and check each indexed receipt.

In [one hosted run](https://github.com/iqlusioninc/cosmos-indexer/actions/runs/51387418846/job/158772803696), all four direct sends matched and all six transactions succeeded. The isolated network intentionally prevents normal gossip from masking a missed route. It cannot establish a production latency gain.

Inspect `cosmos_edge_route_*` on the replica's private `/metrics` endpoint. Compare `predictions_matched_total` with `predictions_checked_total`, `gateway_ready` with `observer_ready`, and failures and acceptance by path. For a rollout, compare `observed_total`, `executed_total`, `target_hits_total` and inclusion times across modes under comparable fees and load. The observed counters use the first recorded submission per hash. Target hits record a height match even if another path delivered the bytes. Use independent block checks to attribute a winning proposer. The [dashboard](../deploy/monitoring/dashboard.json) and [alerts](../deploy/monitoring/rules.yml) use aggregate labels only.
