# Relay your own classic ICS-20 packet

You can recover a stalled transfer from the two chains without granting the indexer a key. The planner reads public data, checks a proof and emits an **unsigned** transaction. The relayer pays the signing chain's transaction fee. Another relayer may complete the same work while you prepare a transaction. Recheck before signing.

This path supports unordered, open `transfer` channels with one zero-delay connection hop and active Tendermint clients. It excludes ordered channels, timeout-on-close, IBC v2, fee sponsorship, multisig and client recovery. Try it first on a local pair of test chains. Live transfers and proof interoperability require independent validation.

## 1. Obtain the proof tools

The combined [Linux bundle](linux.md) includes `./cosmos-self-relay` and the proof binaries in `bin/`. If you already have it, run `export PATH="$PWD/bin:$PATH"` from the extracted directory, then `umask 077` and `work=$(mktemp -d)`. Continue with [packet recovery](#2-recover-the-packet).

Use Python 3.11 or later. On Linux AMD64, a successful [Verify run](https://github.com/iqlusioninc/cosmos-indexer/actions/workflows/check.yml) publishes a short-lived `self-relay-linux-amd64` artifact. Choose a commit you trust. The checksum bundled with the archive detects download corruption. It cannot authenticate the publisher. After extracting the artifact ZIP, run

```sh
sha256sum -c cosmos-indexer-self-relay-linux-amd64.tar.gz.sha256
tar -xzf cosmos-indexer-self-relay-linux-amd64.tar.gz
cd cosmos-indexer-self-relay
export PATH="$PWD/target/relay:$PATH"
umask 077
work=$(mktemp -d)
./cosmos-self-relay --help
```

Alternatively, build from a reviewed checkout.

```sh
mkdir -p target/relay
export PATH="$PWD/target/relay:$PATH"
(
  cd services/proofs
  go mod verify
  go test ./...
  for cmd in verify header update
  do
    go build -trimpath -o "../../target/relay/cosmos-$cmd" "./cmd/$cmd"
  done
)
umask 077
work=$(mktemp -d)
```

Use your own synchronized nodes or explicitly trusted gateways. The signing chain's REST response supplies the root from its on-chain client. A dishonest endpoint can give you a false view of the route, client and proof root. Use independently checked endpoints, verify the transaction in a trusted signer and protect the local work directory.

### Optional Linux helper for Chrome

Build an extension with `WITH_RELAY_HOST=1` using the [deployment instructions](operations.md#regional-ingress-and-wallet) and your reviewed chain registry. This adds the [Chrome native messaging permission](https://developer.chrome.com/docs/extensions/develop/concepts/native-messaging). Other builds use the file workflow below. Check the extension ID on `chrome://extensions` after loading the unpacked build. Only grant access to an extension you trust.

The helper uses `/usr/bin/python3` 3.11+ and the local `cosmos-verify`. Put both networks in a private endpoint file, for example a Hub and an Osmosis node on separate loopback ports.

```json
{
  "cosmoshub-4": {"rpc":"http://127.0.0.1:26657","rest":"http://127.0.0.1:1317"},
  "osmosis-1": {"rpc":"http://127.0.0.1:27657","rest":"http://127.0.0.1:2317"}
}
```

Set `EXTENSION_ID` to that ID. The following builds a private copy in a new directory, then registers its manifest only for your Chrome user. Set `hosts` to `"$HOME/.config/chromium/NativeMessagingHosts"` for Chromium or the matching subdirectory of a custom user data directory. Use the same route catalog as your extension. Pass `--config DIRECTORY` to select your own `chains.json` and `routes.json`.

```sh
umask 077
mkdir -p "$HOME/.local/share"
helper="$HOME/.local/share/cosmos-indexer-relay"
manifest=$(python3 tools/relay_host.py --out "$helper" --extension-id "$EXTENSION_ID" \
  --endpoints my-endpoints.local.json --verifier "$(command -v cosmos-verify)") || exit 1
hosts="$HOME/.config/google-chrome/NativeMessagingHosts"
mkdir -p "$hosts"
cp --no-clobber "$manifest" "$hosts/"
```

Open **Transfers → Prepare relay**. Pick receive or timeout for an in-flight packet. A recorded acknowledgement selects the return operation. Enter the relayer's **public address**, a fee in base units such as `2500uatom` and an explicit gas limit for the indicated chain. Check fees with that network first. Choose **Check proof and prepare**. The helper reads the configured nodes and checks the proof. It has no signing or broadcast operation. A node can observe the packet queries.

Save `unsigned.json` and `plan.json`. Compare the message, route, fee, gas limit and signer before [signing locally](#4-sign-locally-and-review). The popup retains the plan while open. Load the signed file for separate review, simulation and broadcast. Recheck if another relayer acts first. If the client is behind, follow the [client update procedure](#if-the-counterparty-client-is-behind).

To unregister, remove only `org.iqlusion.cosmos_indexer_relay.json` from that browser's `NativeMessagingHosts` directory. The helper is a copy. Rebuild in a fresh directory and review the new manifest before replacing a registration when updating binaries, endpoints, routes or extension ID.

## 2. Recover the packet

Open **Transfers → Save packet references**. The action appears for sends in flight and destination acknowledgements that have not reached the source. Timed-out, refunded and already acknowledged packets have no export action. A cached status can be stale. Always confirm current eligibility with the planner. Keep the resulting file private. Set `JOURNEY` to its local path. The default generated route assumes local source RPC and REST ports 26657 and 1317 and destination ports 36657 and 11317. Override them with `--endpoints my-endpoints.local.json`, keyed by the full network names, each with `rpc` and `rest` fields. Use HTTPS or loopback.

### Check what the packet needs

Use `Check packet status` in the optional Chrome helper or run either of these read-only commands. The CLI accepts a wallet export or a source chain ID, channel and sequence. No signer, fee or output directory is required.

```sh
./cosmos-self-relay status --journey "$JOURNEY" --endpoints my-endpoints.local.json
./cosmos-self-relay status --packet 1 channel-141 "$SEQUENCE" --endpoints my-endpoints.local.json
```

The result names both observed heights and the suggested action. With a live source commitment, the helper checks the matching send, the configured channel pair and the [destination receipt and acknowledgement](https://ibcprotocol.dev/docs/ibc/spec/core/ics-004-channel-and-packet-semantics/README). A receipt takes precedence over a passed deadline. A missing commitment by itself cannot distinguish delivery from refund.

These observations use the configured nodes. They can change before signing, so status always returns `proof_verified: false`. Preparing a relay repeats the checks and verifies a proof against the on-chain client. If the packet changed since your export, refresh Transfers or supply the packet ID.

### From a wallet export in one command

Use the [action table](#3-select-one-action) to set `ACTION`, `SIGNER`, `FEE` and `GAS`. For an acknowledgement, save a fresh export after the destination writes the acknowledgement. Set `ACTION=recv` to receive a packet before its deadline.

```sh
python3 tools/self_relay.py "$ACTION" --journey "$JOURNEY" \
  --signer "$SIGNER" --fee "$FEE" --gas-limit "$GAS" --out "$work/ready"
work="$work/ready"
```

In the packaged version, `./cosmos-self-relay` also works in place of `python3 tools/self_relay.py`. Continue with [local review and signing](#4-sign-locally-and-review) only after the command succeeds. It creates a new private directory with `plan.json` and `unsigned.json` together after verifying the proof. Wallet exports supply only references. Network endpoints must come from the local configuration. The command never signs or submits a transaction.

### From a packet ID

If you have the source channel and sequence but no wallet export, use the numeric source ID from the [registry](../config/chains.json). For a Hub to Osmosis transfer set `SEQUENCE` to the packet sequence on Hub transfer channel 141. Set the action and relayer address as above.

```sh
python3 tools/self_relay.py "$ACTION" --packet 1 channel-141 "$SEQUENCE" \
  --signer "$SIGNER" --fee "$FEE" --gas-limit "$GAS" \
  --endpoints my-endpoints.local.json --out "$work/prepared"
```

This queries the [IBC channel store](https://github.com/cosmos/ibc-go/blob/v10.4.0/modules/core/24-host/packet_keys.go) up to 2,000 confirmed heights back. It looks for the block where the send sequence advanced and, for an acknowledgement, the first block with that acknowledgement. It reads the actual transaction bytes and successful events at those heights. Endpoints can observe the channel and packet queries. The command requires no transaction index or indexer account. It still requires the packet commitment on the source and the same verified proofs as the wallet export path.

An older transfer may need an archive node. If state was pruned and a trusted source provides the exact transaction height and hash, use the method below. A missing commitment alone does not establish delivery or a refund.

### Inspect each step separately

To save the route for a client update or examine the recovered packet before choosing an action, run the following instead.

```sh
python3 tools/route.py --journey "$JOURNEY" > "$work/route.json"
python3 tools/events.py packet "$work/route.json" --journey "$JOURNEY" > "$work/packet.json"
```

Without a wallet export, select a source ID and its **source** channel. Here is the Cosmos Hub to Osmosis route. Supply the send height, transaction hash and sequence from your own transfer.

```sh
python3 tools/route.py --source-id 1 --channel channel-141 > "$work/route.json"
python3 tools/events.py packet "$work/route.json" "$SEND_HEIGHT" "$SEND_HASH" \
  --channel channel-141 --sequence "$SEQUENCE" > "$work/packet.json"
```

The tool retrieves the block and results, checks the transaction hash, success and unique packet event, and preserves the packet bytes. This also works with tx indexing disabled. It requires retained block results. Use `--legacy` only for base64-encoded Comet attributes. For testnets or unlisted channels supply a reviewed route JSON using [the example format](../examples/route.json).

## 3. Select one action

Choose the fee and gas limit on the signing chain. `FEE` must be one positive integer coin in base units. Set `SIGNER` to the relayer's address on that chain.

| Action | Signing chain | Required evidence |
| --- | --- | --- |
| `recv` | Destination | Source commitment still exists, no destination receipt and the packet has time left |
| `ack` | Source | Destination acknowledgement bytes match the proved acknowledgement commitment |
| `timeout` | Source | Deadline reached in the trusted destination state, receipt absent and original commitment still present |

For a receive or timeout, set `ACTION` to `recv` or `timeout` and run

```sh
python3 tools/packet.py "$ACTION" "$work/route.json" "$work/packet.json" "$SIGNER" \
  --fee "$FEE" --gas-limit "$GAS" --write-unsigned "$work/unsigned.json" > "$work/plan.json"
```

For acknowledgement, use a new work directory or a fresh output filename. Save updated packet references **after** the destination writes its acknowledgement. You can also give `events.py ack` the destination block height and transaction hash with the source channel and sequence.

```sh
ACK=$(python3 tools/events.py ack "$work/route.json" --journey "$UPDATED_JOURNEY")
python3 tools/packet.py ack "$work/route.json" "$work/packet.json" "$SIGNER" \
  --ack "$ACK" --fee "$FEE" --gas-limit "$GAS" \
  --write-unsigned "$work/ack-unsigned.json" > "$work/ack-plan.json"
```

Both channel ends, versions, client and connection IDs are checked against live state. For a trusted consensus header H the planner requests application state at H−1, verifies the IAVL and multistore proofs using [ICS-23](https://github.com/cosmos/ics23), then checks the packet or acknowledgement commitment. Unordered timeout supplies a nonzero next sequence for [ibc-go message validation](https://github.com/cosmos/ibc-go/blob/main/modules/core/04-channel/types/msgs.go). Timeout eligibility alone does not prove a refund.

`tools/relay.py` is a low-level encoder for already trusted gateway responses. Use `packet.py` for the complete checks. Do not fall back to the encoder when verification fails.

## 4. Sign locally and review

Review the message, packet sender and receiver, amount, raw denom, memo, proof height, chain ID, signer, timeout, fee and gas limit. Never paste private keys, seed phrases, keyring files or API credentials into this tool, the popup or an issue.

Use a compatible DIRECT signer. For a chain CLI exposing the [SDK signing flags](https://github.com/cosmos/cosmos-sdk/blob/v0.50.13/x/auth/client/cli/tx_sign.go), set `DAEMON`, `LOCAL_KEY_NAME`, `NETWORK`, `ACCOUNT_NUMBER` and `ACCOUNT_SEQUENCE` from a trusted local setup. Use the matching unsigned file for the action. Offline signing requires the current account number and sequence.

```sh
"$DAEMON" tx sign "$work/unsigned.json" --offline --sign-mode direct \
  --chain-id "$NETWORK" --from "$LOCAL_KEY_NAME" --account-number "$ACCOUNT_NUMBER" \
  --sequence "$ACCOUNT_SEQUENCE" --output-document "$work/signed.json"
"$DAEMON" tx encode "$work/signed.json" > "$work/signed.b64"
```

Wallet integrators can use [signRelay](../extension/src/relay.ts) with a user-controlled signer callback. The included popup imports a plan and signed TxRaw. It reconstructs the precise single-message body, rejects extra messages and unsupported auth fields, and displays the actual fee. TxRaw does not itself carry the signer's chain ID or account number. The popup cannot independently authenticate the signature or the proof's root from those bytes.

1. In the popup select **Relay**. Choose **Open in a tab** to keep the page around while using other tools. Request relay access before simulation if the deployment uses access tokens.
2. Load `plan.json` and `signed.b64` or paste their contents. Choose **Review locally**. Check the signing chain, channel pair, packet, transfer, memo, proof and timeout heights, relayer, fee, gas limit and transaction hash. The planner records the expected fee and gas limit when supplied. The popup checks those against the signed transaction. No transaction bytes leave the extension at this step.
3. Choose **Simulate without signature**. It sends a copy with a zero-filled signature of the same length for gas estimation. This shares the message, packet data, proof, public key and fee. The [standard SDK simulation path](https://github.com/cosmos/cosmos-sdk/blob/v0.50.13/x/auth/ante/sigverify.go) skips signature verification. An estimate cannot establish that a signature is valid. Some custom chains may reject placeholders. If so, verify locally with the chain CLI. Editing either input invalidates the simulation.

**Broadcast signed transaction** sends the original signed bytes to the configured indexer. A party holding them may submit the transaction. Use a trusted service and check all details before choosing Broadcast. The demo and default read-only service cannot submit transactions.

After simulation choose a [delivery mode](routing.md#choose-delivery). Fast sends to the primary sentry and an eligible proposer. Reliable adds redundancy. Proposer only stops if no eligible gateway is available, and Sentry uses the primary sentry alone. Even a direct recipient can share the transaction publicly.

A successful CheckTx means inclusion is pending. The popup watches for a committed result when the replica supports it. Wait for successful block execution and check the packet receipt, acknowledgement or source commitment before declaring success. Re-query after a network error. Avoid blindly signing a second transaction.

## If the counterparty client is behind

An active client may lack a sufficiently recent consensus state. Choose a later finalized header on the proving chain and an independently operated witness. The target is the chain on which the update must be submitted. For example, before receipt the destination's client tracks the source.

```sh
python3 tools/update_client.py "$work/route.json" destination "$CLIENT_ID" "$PROVING_HEIGHT" \
  "$SIGNER" --witness "$WITNESS_RPC" --fee "$FEE" --gas-limit "$GAS" > "$work/update.json"
```

The helper checks the trusted next validator hash and the later signed header with the witness. Review, sign and submit this separate [client update](https://github.com/cosmos/ibc-go/blob/main/modules/light-clients/07-tendermint/update.go) with the chain CLI. The popup deliberately accepts only packet operations. After inclusion, rebuild the packet proof, refresh account sequence and sign again. Expired or frozen clients need chain-specific recovery procedures.

## Check a completed delivery

For a read-only check from the source tree, build `cosmos-source` and set `SOURCE_RPC` and `DESTINATION_RPC` to trusted CometBFT endpoints. The [Linux indexer bundle](linux.md) also includes the checker. Use `bin/cosmos-source` for the executable or pass `--bin bin/cosmos-source` to the search tool in that bundle.

```sh
python3 tools/ibc_sample.py 1 channel-141 --state
```

This example selects a recent plain Hub to Osmosis delivery. The [route catalog](../config/routes.json) supplies the channels. The state search checks up to three recent sequences for a successful acknowledgement, locates its write and validates that the original packet commitment was cleared within 64 blocks of sending. It skips transfers with memos. Add `--sequence NUMBER` to select a particular recent packet. Omit `--state` to search indexed events over the latest 2,000 heights instead.

Add `--wallet` to replay the checked observation window through a fresh three-broker TLS cluster, the aggregator, a regional replica and the TypeScript SDK. This requires the [local lab prerequisites](linux.md), including Node 26 and `nats-server`. From the operator package set `INDEXER_BIN_DIR="$PWD/bin"`. A source checkout uses the two debug builds. The SDK connects to loopback and makes one subscription. It checks the transfer at send, receipt and acknowledgement and then opens a fresh portfolio. This exercise intentionally samples one bank key. It cannot serve as a live portfolio or a production seed.

The helper creates temporary private files containing normalized public transactions and the two address keys. It removes them when the test exits. To keep a sample for local diagnosis, the Rust command below also accepts `--record NEW_DIRECTORY` immediately after the registry. Treat the files as private, including failed runs. Only the final `expected.json` marks a successful capture. Never copy those files to a production source spool.

Both discovery and replay can require dozens of requests. With shared providers, follow their usage limits and set `AUDIT_RPC_DELAY_MS` to add a pause before every RPC in both steps. For example, `AUDIT_RPC_DELAY_MS=1500` allows less than one call per second. An HTTP 429 stops the check.

If you already know the heights, skip the search. The following command also works when transaction indexing is disabled. The heights refer to the send on the Hub, receipt on Osmosis and acknowledgement on the Hub, in that order.

```sh
target/debug/cosmos-source audit-ibc config/chains.json 1 channel-141 channel-0 \
  "$SEQUENCE" "$SEND_HEIGHT" "$RECEIVE_HEIGHT" "$ACK_HEIGHT"
```

The checker decodes the actual committed blocks and transaction results, replaying the complete source interval and two destination blocks in a temporary reader. It checks the packet bytes, sender and recipient wallet views, receipt reference and final acknowledgement. It compares the bank KV values before and after the receipt with SDK Balance queries at the same heights. A plain success must credit exactly the packet amount. A transaction that spends that credit immediately or another transfer to the same recipient in the same block may fail this test. Use a packet acknowledged within 64 source blocks with a synchronous successful acknowledgement. These checks rely on trusted RPC responses and do not sign or relay anything.

## Relay between running Gaia networks

Use the extracted Linux operator package, [Gaia v29.2.1](https://github.com/cosmos/gaia/releases/tag/v29.2.1), [Hermes v1.13.3](https://github.com/informalsystems/hermes/releases/tag/v1.13.3) and the local pipeline dependencies listed in the package README. Keep the node and relayer outside any production home. From the extracted directory run

```sh
export INDEXER_BIN_DIR="$PWD/bin"
export PATH="$INDEXER_BIN_DIR:$PATH"
python3 tools/ibc_lab.py /absolute/path/to/gaiad /absolute/path/to/hermes
```

The [lab](../tools/ibc_lab.py) creates two private test networks with disposable keys and witnesses. Hermes opens one channel and exits. After both nodes restart with transaction indexing disabled, the wallet syncs the sending and receiving accounts. Its packet reference drives the same proof checks as the manual flow above. Each required client update uses a second peer. The test signs with ephemeral accounts, simulates and broadcasts through the edge, checks inclusion, verifies exactly one credit and relays the acknowledgement. A second packet is deliberately left undelivered until its refund is available. No key, node configuration or relayer service from your own networks is used.

When running from source instead, leave `INDEXER_BIN_DIR` unset. Build the debug server, plugin and broker bridge, place `cosmos-verify` and `cosmos-update` on PATH, and run the same Python command.

Add `--osmosis /absolute/path/to/osmosisd` for a Gaia sender and an Osmosis receiver. The [pinned Osmosis build](operations.md#node-setup) is required for the receiver's streaming plugin. Both its validator and witness use fresh homes. The relayer on that side pays fees in `uosmo` while the recipient account starts with no funds. The voucher represents the sender's `stake`.

To check the real popup in a source checkout with Zig 0.15.2 and Node.js 26, place `cosmos-header` on PATH and run `(cd extension && npm ci --ignore-scripts && ./node_modules/.bin/playwright install chromium --with-deps)`. Add `--browser` to the Python command. This compiles the proof engine for WebAssembly and installs an unpacked build in a temporary browser profile. The test supplies a local session for the two test chains. It clicks through packet downloads, imports the locally signed files, checks transaction details, simulates and broadcasts. The public identity service is outside this test.

The browser exercise pins an early block hash from the lab's own node. It checks the later application header with a second node, then verifies the received voucher and the absence of a native balance at that same historical height. Finally the browser intercepts the downloaded proof, changes the claimed balance and requires the wallet to reject it. This test's witness runs on the same machine. Production deployments need independently trusted infrastructure.

Use `--native` to enable the local helper in the disposable browser profile. The lab compares each browser plan and unsigned download to the CLI output, signs only the matching download with a disposable account and then follows the normal simulation and broadcast steps. Your browser profile is untouched.

The small receiving network also funds a separate account at the end of the bank key range. This keeps the missing native balance between ordinary balances. In a sparse bank store the next key can have an empty value, which the standard ICS-23 verifier rejects. Such a rejection leaves the balance unverified. The planner must never treat it as proof of absence.

## Test against two local chains

After building `target/relay/cosmos-verify` from a Linux checkout, install the LMDB runtime and run

```sh
cargo build --locked --bin cosmos-edge --bin cosmos-origin --bin cosmos-audit
bash tools/ibc_sim.sh
```

The first build downloads ibc-go v8.8.0 and its test dependencies through Go's module system. Install Node 26 for the wallet check. The [simulation](../services/relay-sim/relay_test.go) creates two ephemeral Cosmos SDK apps and a transfer channel. It uses real events, IAVL proofs, consensus roots and the keeper state of those apps behind local HTTP test adapters. It checks SDK transaction decoding, destination voucher credit, acknowledgement cleanup and timeout refund. Only the in-memory test accounts sign messages.

For each plan the [wallet test](../extension/tests/relay-edge.mjs) receives a DIRECT transaction signed by the test account. It checks the body and fee before requesting gas estimation and submission. A [local gRPC sentry](../services/relay-sim/submit_test.go) checks the exact signature placeholder and passes the signed bytes to SDK CheckTx. The test framework then commits the same message with its own fee and signing context. CheckTx never means inclusion.

The [streaming test](../services/relay-sim/index_test.go) attaches the ADR-038 plugin to the SDK stores and compares the Rust reader with both chains. SimApp lacks a consensus block hash, so the test adapter fills that missing field with a digest of its finalize request. A separate bank run samples 10,000 distinct owners and performs height-pinned gRPC comparisons twice. The second pass changes one balance on a disposable replica to make sure the audit fails.

The [packaged CLI test](../tools/relay_integration.py) separately covers the wallet reference file, packet retrieval, configured route IDs, native verifier and failures on inconsistent roots. Neither test spends real gas. Test each fork and route on its own testnet before offering self-relay.

## Optional historical bank proof

Start from a trusted block hash, height and appropriate trust period obtained independently of the indexer. Use a primary and an independent witness. Set `PROOF_ADDRESS_HEX` locally to the raw account bytes in hex. A proof contains account information. Use only test addresses for public fixtures.

```sh
cosmos-header -chain "$NETWORK" -primary "$RPC" -witness "$WITNESS_RPC" \
  -trust-height "$TRUST_HEIGHT" -trust-hash "$TRUST_HASH" -trust-period "$TRUST_PERIOD" \
  -height "$HEADER_HEIGHT" > "$work/header.json"
python3 tools/proofs.py "$work/header.json" "$RAW_DENOM" --rpc "$RPC" --root "$work/archive"
```

Use `--absent` only for a non-membership proof. A proof-enabled build accepts a verified header file, public address and raw denomination in **Assets → Verify a historical balance**. The operator needs to publish the corresponding proof object. The result refers to the proved height and SDK encoding. It cannot certify the entire current portfolio.
