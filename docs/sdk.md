# Cosmos Indexer wallet SDK

Use `openPortfolio` to read balances, margin positions, staking data, transaction history and cross-chain transfers. The same client powers the Chrome popup. The SDK uses ESM, WebAssembly and standard web APIs. It has no runtime npm dependencies.

## Try a local portfolio

Start `./demo` from the Linux bundle, or `target/debug/cosmos-edge demo` in a built checkout. Keep the server running. In another terminal, use Node.js 26 to run one of these commands.

| Where you are | Command |
| --- | --- |
| Repository root after `node extension/build.mjs` | `node extension/examples/portfolio.mjs --watch` |
| Extracted Linux build with the wallet | `node examples/portfolio.mjs --watch` |
| Extracted SDK tarball | `node package/examples/portfolio.mjs --watch` |

Omit `--watch` for a single snapshot. The sample uses two synthetic addresses on loopback and prints five wallet balances, separate margin positions and active transfers. Ctrl-C closes the stream.

## Install in a wallet project

Choose a trusted [Verify build](https://github.com/iqlusioninc/cosmos-indexer/actions/workflows/check.yml) and download the `wallet-sdk` artifact. Extract the outer ZIP. From your project, with both downloaded files in the current directory, run

```sh
sha256sum -c cosmos-indexer-sdk.tgz.sha256
npm install --ignore-scripts ./cosmos-indexer-sdk.tgz
```

You can also produce this tarball from a reviewed checkout with `node extension/build.mjs` and `python3 tools/package_sdk.py`. The output goes to `target/`. The package name `@iqlusion/cosmos-edge` is local to the tarball. The checksum helps detect file corruption. Check the source revision independently.

## Load once

This Node example reads both demo accounts with one Protobuf request. Web applications can omit `wasm` when the bundler preserves `dist/key.wasm` next to `dist/key.js`. Otherwise pass the bytes of the packaged WASM file. Serve these files from a trusted origin. TypeScript consumers can use the bundled sources with TypeScript 5.9+, DOM types, `allowImportingTsExtensions` and `noEmit`.

```js
import {readFile} from "node:fs/promises"
import {openPortfolio, formatUnits, unsigned} from "@iqlusion/cosmos-edge"

const reader = await openPortfolio({
  api: "http://127.0.0.1:8080",
  accounts: [
    {coinType: 118, address: "cosmos1zyg3zyg3zyg3zyg3zyg3zyg3zyg3zyg3pahzj0"},
    {coinType: 60, address: "0x1111111111111111111111111111111111111111"}
  ],
  wasm: await readFile(new URL(import.meta.resolve("@iqlusion/cosmos-edge/key.wasm")))
})

const snapshot = await reader.sync(AbortSignal.timeout(5000))
for (const {chain, value} of snapshot.balances.values()) {
  const meta = snapshot.metadata.get(value.denom_id)
  if (meta) console.log(chain, formatUnits(unsigned(value.amount), meta.decimals), meta.symbol)
}
```

Choose the coin type used to derive each key. The HRP alone cannot tell you which derivation path a wallet used. One to three Bech32 or hex addresses are accepted. Equivalent addresses using the same coin type share a key. You can instead provide `keys` as one to three distinct 16-byte `Uint8Array` values from the wallet. This avoids WASM initialization at popup open. Keep raw addresses, address keys, transfer references and auth headers out of logs. A hashed address is still linkable.

## Render cached state and share live updates

In a browser, supply a named IndexedDB cache to reuse a portfolio after the view closes. Use a separate opaque name for each profile. The default cache is in memory. This example assumes the application supplies `api`, `cdn`, previously derived `keys`, and two rendering callbacks.

```js
import {openPortfolio, openWalletCache} from "@iqlusion/cosmos-edge"

const cache = await openWalletCache("primary")
const reader = await openPortfolio({api, cdn, keys, cache, epoch: "mainnet-v2-epoch-1"})
const cached = await reader.cached()
if (cached) render(cached, "cached")

const stop = new AbortController()
const watching = reader.watch(stop.signal, p => render(p, "synced"), showOffline)
// On hide or unmount, call stop.abort(). Await watching before closing the cache.
```

`watch` runs its own initial sync, subscribes to watermarks and requests deltas. Start it only while visible. Call `stop.abort()` and `await watching` on teardown. For a reopened view, create another abort controller. Browsers with Web Locks and BroadcastChannel share a live connection across views of the same cached profile. An offline callback should mark previously displayed balances as cached. Check `degraded` for delayed chains even after a successful request.

Open a new cache slot after a network reset. Account order, key set, API origin, privacy mode and epoch must match the stored profile. A mismatch fails before sending any account request. To forget an account, stop its active readers in every view, run `await cache.reset()` and call `cache.close()`. Closing alone retains local data. Memory sessions disappear when discarded.

For a production build use HTTPS for `api` and `cdn`. The default CDN is the API origin. An optional `backup` can point to a second configured reader in the same zone. Use `authorize: async () => ({Authorization: "Bearer " + await getReadToken()})` for a protected API. The client sends read headers to the configured reader pair. History and dictionary requests use separate fetches without those headers. Grant only required browser host permissions. A normal web page needs a suitable same-origin proxy or an explicit CORS policy at your ingress.

## Inspect account permissions

Opt in at profile creation. Use a fresh slot when changing `includeAuthority`. Prefix mode cannot request permissions. This example continues the Node demo with the first account's address key.

```js
const owner = snapshot.profile.keys[0]
const account = {owner, chainId: 1, network: "hub-demo",
  signer: "cosmos1zyg3zyg3zyg3zyg3zyg3zyg3zyg3zyg3pahzj0"}
const access = await openPortfolio({
  api: "http://127.0.0.1:8080", keys: [owner], includeAuthority: true
})
const {authority} = await access.sync()
console.log(authority?.chains, authority?.granted, authority?.received)
const previous = await access.signingKey({
  ...account, height: 100n, position: "before", txIndex: 2
})
console.log(previous.key.natural_address)
const query = {owner, chainId: 1, view: "actions"}
let page = await access.authority(query)
console.log(page.actions)
while (page.truncated) {
  page = await access.authority({...query, cursor: page.next_cursor, revision: page.revision})
  console.log(page.actions)
}
```

The reader reuses the cached summary until permissions change. Check `authority?.chains` for module scope, baseline and partial flags before displaying an empty list. An absent summary means unknown coverage. Use detail pages for truncated data. The available views are `key`, `controlled`, `granted`, `received`, `withdrawals`, `actions` and `rotations`. Key positions use a block height and zero-based transaction index. The default is the latest indexed end-of-block state. The server rejects requests before the baseline. A changed list requires restarting pagination.

## Check off-chain signatures

Given a watched `account` as above, `message` as a string or bytes, and a Keplr-compatible `signature`, call `await access.verifyAdr36(account, message, signature)`. For historical checks pass the same position fields as `signingKey`. An invalid signature returns false. Missing, degraded or incomplete key coverage and unsupported signing algorithms throw. The standalone `verifyAdr36(binding, message, signature)` helper accepts a previously resolved `SigningKey`. Its answer applies only to that binding.

Only in response to a user's signing request, `access.signAdr36(account, message, signerCallback)` can delegate to an external wallet. The callback receives network, stable Bech32 signer and bytes. It returns a promise for a standard `{pub_key: {type, value}, signature}` object. The SDK reads the current key before and after approval and verifies the signature locally. The SDK never requests private keys.

Pass `{remember: true}` as the last argument of the reader's signature methods to retain a receipt only for that successful check. The receipt contains the signer, network, lookup position, local time and SHA-256 digest of canonical sign bytes. An optional `origin` must be an HTTPS origin. It is a caller-provided label. List receipts with `await access.adr36Receipts()` and remove them with `await access.clearAdr36Receipts()`. Use `openWalletCache` for persistent, profile-scoped storage. The default in-memory cache loses receipts on close. Neither receipt type records the message or signature.

ADR-036 supports Cosmos secp256k1 and `sign/MsgSignData` here. The signature itself contains no trusted network, origin or timestamp. Independently validate the challenge, expiry and expected application. Key bindings rely on the indexer's account state. The verifier never sends a signature or message to the indexer.

## Route a signed transaction

Use `openBroadcaster` separately from the reader. Supply the trusted API origin and a short-lived relay token. The caller signs locally, reviews the exact bytes and approves each broadcast. This example assumes a single 64- or 65-byte signature. Simulation replaces it with zeros before contacting the primary sentry. The transaction contents, public key and fee are still visible.

```js
import {openBroadcaster, hex} from "@iqlusion/cosmos-edge"

const tx = openBroadcaster({
  api,
  authorize: async () => ({Authorization: "Bearer " + await getRelayToken()})
})

async function send(chainId, signedBytes, approve, signal) {
  const raw = Uint8Array.from(signedBytes)
  const estimate = await tx.simulate(chainId, raw, signal)
  const hash = hex(new Uint8Array(await crypto.subtle.digest("SHA-256", raw)))
  if (!await approve({chainId, hash, estimate, delivery: "fast"})) return
  // Keep the hash available to the user even if a network request fails.
  const receipt = await tx.broadcast(chainId, raw, "fast", signal)
  if (receipt.code !== 0) throw new Error("CheckTx rejected with code " + receipt.code)
  const result = await tx.inclusion(chainId, receipt.tx_hash, signal)
  return {hash, receipt, height: result.height, executionCode: result.code}
}
```

`fast` sends to the primary sentry and an eligible proposer. `reliable` can also send to a following validator and backup sentries. `sentry` uses only the primary. `proposer` requires direct delivery to one enrolled validator and fails without a sentry fallback. Any recipient can gossip signed bytes. The SDK never automatically retries a submission or sends it to the read backup.

The receipt identifies the first accepting path. Wait for `executionCode === 0` before reporting successful execution. The inclusion stream depends on the admitting replica tracking and indexing the transaction. An unavailable stream, timeout or disconnect leaves the result unknown. Look up the original hash in history or at an independent node before considering a retry. Aborting a request cannot recall a signed transaction.

## Interpret the data

* Preserve cursors, heights and monetary values as integers. `unsigned` converts the unsigned amount bytes to a `bigint`. `formatUnits` is for display. Keep bank assets and exchange collateral separate.
* Use `rateId`, `bonded` and `reward` with a matching validator rate. Treat a `null` result as unavailable. `lifecycle` interprets versioned asset status.
* For an owner with sealed history, pass `head.latest_bucket` and `head.sealed - 1n` to `reader.history`. Follow `previous_bucket` and decrement the bucket number until zero. Each page is digest checked. The unsealed head is part of the sync.
* Inspect both `active` and `recent`. `packetReference(journey)` returns an exportable locator for a pending classic packet or acknowledgement. It can become stale. The [self-relay planner](https://github.com/iqlusioninc/cosmos-indexer/blob/feature/global-edge-wallet/docs/relay.md) checks the current packet and proof before preparing an unsigned transaction. The reader exposes no signing or broadcast method.
* `privateMode: true` requests prefix groups for balances only. It disables history and journey reads and uses periodic refresh. Small or missing groups fail closed. Prefix requests reveal part of each key and do not guarantee anonymity.
