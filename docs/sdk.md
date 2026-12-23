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

## Interpret the data

* Preserve cursors, heights and monetary values as integers. `unsigned` converts the unsigned amount bytes to a `bigint`. `formatUnits` is for display. Keep bank assets and exchange collateral separate.
* Use `rateId`, `bonded` and `reward` with a matching validator rate. Treat a `null` result as unavailable. `lifecycle` interprets versioned asset status.
* For an owner with sealed history, pass `head.latest_bucket` and `head.sealed - 1n` to `reader.history`. Follow `previous_bucket` and decrement the bucket number until zero. Each page is digest checked. The unsealed head is part of the sync.
* Inspect both `active` and `recent`. `packetReference(journey)` returns an exportable locator for a pending classic packet or acknowledgement. It can become stale. The [self-relay planner](https://github.com/iqlusioninc/cosmos-indexer/blob/feature/global-edge-wallet/docs/relay.md) checks the current packet and proof before preparing an unsigned transaction. The reader exposes no signing or broadcast method.
* `privateMode: true` requests prefix groups for balances only. It disables history and journey reads and uses periodic refresh. Small or missing groups fail closed. Prefix requests reveal part of each key and do not guarantee anonymity.
