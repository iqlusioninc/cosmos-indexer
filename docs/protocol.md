# Protocol, storage and trust boundaries

[The schema](../edge.proto) is the source of truth. Run `python3 tools/generate.py` after a change and commit both generated bindings. The generator supports only the field types used here. Preserve existing field numbers and add golden vectors when changing cross-language encoding.

## Wallet reads

Each address key is the first 16 bytes of BLAKE3 over the literal UTF-8 bytes `cosmos-edge:v1`, a four-byte unsigned coin type in big-endian order, and 20 or 32 raw address bytes. There is no separator or encoded Bech32 prefix. See [vectors](../tests/address.json). Equal raw bytes and coin types intentionally group across networks. Supply each independently derived address. Changing a prefix cannot recover a different key derivation.

| Request | Response and caching |
| --- | --- |
| `POST /v1/sync`, serialized `SyncRequest` | Protobuf `SyncResponse`, private and uncacheable |
| `POST /v1/authority`, serialized `AuthorityRequest` | [Account keys and permissions](authority.md#read-semantics), Protobuf `Authority`, private and uncacheable |
| `POST /v1/stream`, same body | SSE event `sync` with decimal sequence in `data`, private and uncacheable |
| `GET /v1/bucket/{prefix}` | Optional `BucketResponse` for five lowercase hex digits. Only balances. Missing groups return 404. |
| `POST /v1/simulate` | Relay token, signature-masked `TxRequest` with delivery 0 to the primary gRPC sentry, `TxResult` gas estimate |
| `POST /v1/broadcast` | Relay token, signed `TxRequest`, delivery 0 sentry, 1 Fast or 2 Reliable. Returns a `TxResult` CheckTx receipt. |
| `POST /v1/broadcast/direct` | Relay token, signed `TxRequest` with delivery 3 only. One predicted proposer, no sentry fallback. |
| `POST /v1/tx/stream` | Relay token, `TxWatchRequest` with numeric chain ID and 32-byte transaction hash. One SSE `included` event carries a base64 Protobuf `TxSummary` after commit. |
| `GET /healthz` | 200 when ready, otherwise 503 |
| `GET /metrics` | Prometheus text for a private collector on loopback |

All transaction requests and responses are private and uncacheable. `tx_bytes` is limited to 250,000 bytes. The separate direct path prevents a legacy server from ignoring the new field and silently submitting to a sentry. See [target selection, failures and receipt lifetime](routing.md#interpret-receipts-and-failures).

Send `application/x-protobuf`. Sync and stream bodies have a 1 KiB limit and require one to three distinct 16-byte keys. Transaction bodies have a 256 KiB limit. The extension uses streaming `fetch` because native EventSource cannot send the binary request body. HTTP/3 terminates at the proxy and depends on the client, edge configuration and network. Metadata and history can require separate object requests, particularly on a cold visit.

1. Start with a zero cursor for a new profile, network epoch or change in keys or inclusion flags. Save the entire portfolio, dictionary version and cursor atomically. Parse uint64 as integers, including on the web.
2. `FULL_SNAPSHOT` replaces local state for all requested keys. `DELTA` upserts absolute values. A zero balance or margin total, empty stake shares or removed rate deletes the corresponding record. Bank and collateral coefficients use 16 big-endian bytes up to 2^128−1 and 32 bytes above that, up to 2^256−1. Apply collateral sign and scale separately. Never add margin to spendable balance.
3. On either populated status replace requested history heads, active journeys and recent journeys as complete lists. Each key retains up to eight settled journeys. A successful destination credit awaiting its source acknowledgement stays available in `recent_journeys` in addition to those eight. A participant list in a response only exposes requested keys. Replace degraded chains on every response. A changed validator rate can produce a delta on its own.
4. `UNCHANGED` preserves holdings. Advance the persisted cursor even when other accounts generated those frames. A client ahead of the replica receives an error and keeps its state. Never silently rewind a wallet to make a retry succeed.
5. Subscribe with the last committed request. The edge registers interests in accounts and their validators, checking the watermark across registration. A notification means that a sync may be necessary. Use the persisted cursor, never the event sequence, for the next POST. Intermediate notifications may coalesce. Cancel on hide, retry after expiry or disconnect, and show the cached timestamp until revalidated.

The feed remembers the latest staking change for each subscription even when a balance or rate notification arrives before the subscriber wakes up. It only rescans the subscriber's staking rows when those interests might have changed. `cosmos_edge_stream_rescans_total` counts registration refreshes after the initial lookup.

### Portfolio metadata in one sync

Set `include_denoms` for the standard POST. Supply up to 128 distinct, ascending `known_denom_ids` from the portfolio cache with its exact `known_denom_dict_ver`. A first read sends none. When `denoms_current` is true, merge `denoms` by ID into the local view. The response includes any missing assets referenced by the returned balances, staking and collateral, plus changes since the requested version for the cached IDs. This also handles a lifecycle change with no account mutations. Do not save a subset as a full dictionary. An unchanged response needs no extra rows.

The first frame or the seed carries the public dictionary, and later versions carry changed entries and the new total. The edge stores those rows and their last revision with the balance updates in LMDB. A malformed scale, index gap or truncated patch to an initialized index aborts the transaction. This data survives redaction of the private origin.

Existing clients ignore the added Protobuf fields. A reader restored from an older checkpoint can serve without the index. If `denoms_current` is absent or false and the cache cannot interpret the response, use the full immutable CDN object. Prefix reads and clients with more than 128 distinct cached assets use that path as well. The server limits extra rows to 2,048 assets and a 1 MiB metadata budget per reply. The request body can reveal which numeric token IDs the caller holds to the service. Keep access logs free of request bodies.

## Replication

`OBSERVATIONS` is private, containing block observations and external events. Sources persist data before handoff. The forwarder enriches allowlisted contracts at the exact height and removes a file after a JetStream acknowledgement. A block message ID is scoped to chain and height. Node pairs need matching binaries, decoder settings and source state. JetStream deduplication cannot detect disagreeing data suppressed inside its window. Compare redundant sources separately.

The single active aggregator consumes observations in stream order. It checks network identity, block hash length and consecutive heights for each chain. Exact delayed replays are recognized using 65,536 slots per chain with both height and hash. An unrecognized rewind, conflict or skipped height stops that writer. Input cursor, projected tables, correlation state and the pending frame commit in one transaction. A duplicate can advance the input cursor without advancing portfolio state.

During cluster startup or a route change, publication can fail before a stream is reachable. Both producers retry transient publication errors with the same IDs, headers and bytes. Backoff starts at 100 ms and caps at two seconds. They stop starting retries after 20 seconds, preserving the source file or outbox for the supervisor. A duplicate acknowledgement or previous-sequence conflict on the frame stream requires an exact byte match at the reserved sequence.

`BLOCKS` is a dedicated, unfiltered sequence of finalized block and control frames. The writer reserves its expected next sequence in the outbox. Publication uses expected stream and previous sequence headers. The payload carries a zero global sequence on the broker. The consumer stamps it using the broker's stream sequence. Recovery compares stored bytes if a publication may already have succeeded. A seeded stream starts at 2 because the seed checkpoint occupies sequence 1. An empty development log starts at 1.

The regional adapter starts `cosmos-edge serve`. The child prints its current sequence and the last sequence of each durable transaction as decimal lines. On stdin use a four-byte big-endian byte count and a serialized frame of at most 16 MiB. A zero length introduces an eight-byte big-endian broker tip. The reserved length `0xffffffff` withdraws readiness while the bridge recreates a lost consumer. The bridge also recreates a consumer after three consecutive tip checks with a backlog and no progress. It resumes at the last LMDB acknowledgement plus one. A retention gap requires checkpoint recovery.

Before the first heartbeat, a reader with a backlog of at least 15 frames can [group commits](../src/replication/startup.rs) through the tip observed on subscription. The adapter sends `0xfffffffe` followed by a four-byte big-endian length and that many bytes of ordinary length-prefixed frames. It closes the batch at 128 frames or after crossing 8 MiB, allowing the last frame and its four-byte prefix. The reader decodes each frame in order and checks its sequence, heights and mutations in a single write transaction. It acknowledges only the final sequence after commit. A malformed suffix rolls back the entire batch. A restart after a lost acknowledgement reads the durable watermark. No reads or subscriptions are admitted during this phase. Once a heartbeat or ordinary frame arrives, the reader rejects all further batches, including after consumer suspension.

Normal operation sends a tip every second. Stream closure, protocol errors, missing heartbeats for five seconds, a lag of at least 15 frames, or stale required chain tips invalidate readiness. A live broker heartbeat alone cannot establish freshness of a chain. Set the required chain list in production.

## LMDB and immutable objects

A single writer commits one frame and its sequence atomically before waking subscribers. Each read sees one LMDB transaction. [The binding](../src/db.rs) targets 64-bit Linux and the system LMDB 0.9 ABI. It uses a [configurable virtual map](operations.md#database-capacity) of 64–512 GiB and 1,024 reader slots. Read transactions close before waiting on SSE. Do not open multiple handles to the same environment in one process.

| Tables | Keys or contents |
| --- | --- |
| `addr_meta`, `balances` | A compact balance list and last account sequence per owner, with individual rows for large accounts |
| `subaccounts`, `staking` | Nonce distinguishes margin accounts. Stake kind, validator and position ID distinguish concurrent entries. |
| `val_rates` | Chain, validator and reward denom. Validator updates invalidate subscribers without rewriting delegators. |
| `journeys`, `recent` | Active records and pending acknowledgements by key and journey ID, bounded recent completions |
| `tx_head` | Append in frame order then transaction index. Keep 0–49 entries, count of sealed pages and latest page digest. |
| `sys_meta`, `tips`, `degraded` | Database schema, sequence, dictionary and rate watermarks, per-chain heights, hashes and timestamps |
| `origin` | Private state including outbox, raw module inputs, aliases and replay history. Excluded from edge checkpoints. |

New databases use [layout 4](../src/state/balances.rs). A 16-byte owner key in `addr_meta` points to sorted entries containing chain ID, denomination ID and update sequence as unsigned varints, followed by a byte count and a big-endian amount with leading zero bytes omitted. Zero length represents a deletion. Each amount expands to the canonical 16 or 32 bytes on the wire. The final eight bytes are the big-endian account watermark. An update to staking, a subaccount, history or a transfer can advance this watermark without changing any balance sequence. A wallet with no balances still has a watermark.

If the list would exceed 1,900 bytes, the same transaction replaces the list with a single zero byte, keeps the watermark and moves the owner's assets to individual rows in `balances`. Each 22-byte key combines the owner with a u16 chain and u32 denomination. Its value is the full amount and a u64 sequence. This limits the cost of subsequent updates on large accounts.

Layout 3 stores the same list or marker in `balances`, separate from the watermark. Layout 2 uses individual rows for every balance. Readers and writers preserve both older formats across opens, restores, exports and subsequent writes. To adopt layout 4, seed a fresh writer and bootstrap its readers from the new snapshot. Upgrade the readers first, since old binaries reject a new layout. The signed checkpoint envelope remains version 2.

Keys sort by big-endian numeric fields. After an owner accumulates more than 64 balance, margin or staking deletion markers, the same transaction keeps the newest 32 and records the highest discarded sequence for that owner in `sys_meta`. If any requested key predates this floor, the server returns one full snapshot for every key in that request. Never downgrade a reader to a version that ignores floors. Monitor disk and map growth, including private correlation history.

The snapshot publisher holds a single read transaction while it copies live reader rows in key order into a new LMDB. The private origin table and its raw cursor never enter that file. Sorted appends reduce unused space in leaf pages. Checkpoints use [seekable Zstandard](https://github.com/facebook/zstd/blob/dev/contrib/seekable_format/zstd_seekable_compression_format.md) with 8 MiB raw frames. The signed manifest authenticates the SHA-256 of the complete compressed file and a [frame index](operations.md#archives-and-signed-checkpoints). The reader verifies each compressed frame before decoding it and checks the whole-file digest before opening LMDB. Legacy manifests without an index require full verification before decoding. Both paths bound total output, check the sequence and refuse private origin data. The parallel path uses up to four workers by default. Set `EDGE_CHECKPOINT_WORKERS` to 1–8 on the publisher or reader to control CPU and memory usage.

A dictionary version at `denoms/vN.pb` is immutable. Integer IDs start at one and are never reused. Chain, raw denomination and exponent cannot change for an existing ID. Register known scales before ingesting a new asset. Unknown raw units default to exponent zero. A history page contains 50 entries and its predecessor's digest. The key `history/<sha256>.pb.zst` hashes the **uncompressed** Protobuf. R2 stores Zstandard bytes with `Content-Encoding: zstd`. The client checks decoded bytes before rendering. This makes pages immutable and traversable without an address in the URL.

## Portfolio semantics

For a bank denomination like `ibc/27394FB0…` the origin checks the SHA-256 of the exact, case-sensitive trace. It prepares possible hashes from approved base assets and explicitly registered traces one hop across reciprocal enabled ICS-20 routes. For example, `transfer/channel-0/uatom` on Osmosis matches the Hub ATOM voucher. A match can supply the base symbol and decimal scale on first sight, including during seed import. The popup distinguishes a voucher by its local channel and exposes the full trace and hash. An unregistered asset or unknown path keeps its raw denomination and base units. An explicit dictionary entry takes precedence. Newly inferred vouchers never inherit a canonical designation.

Verify both channel ends before enabling a route. Inferred rows take their lifecycle from the approved metadata at creation. Include affected vouchers in subsequent lifecycle changes. Decimal scales become fixed as soon as a denomination is assigned an ID, so supply the registry before seeding.

* SDK bank state comes from committed absolute KV values. The fallback reads all balances for observed owners at a pinned height and clears missing denominations. A change without a recognizable event can evade this fallback. Validate every binary against the deployed SDK version.
* Injective MultiVM assets including USDC use the bank view. The exchange [deposit key](https://github.com/InjectiveLabs/sdk-go/blob/753a6aee5be6644e495a374ce2e5e6bdc943d84a/chain/exchange/types/key.go) contains the owner and 12-byte nonce. LegacyDec coefficients add 18 places beyond the token exponent. dYdX net collateral can be negative. Neither view is a buying-power calculation.
* Validator rates and starting stake implement a local bond-denom reward estimate, with historical ratios, slash periods and integer truncation. Consult the chain for withdrawable amounts and other reward denominations. See the [SDK calculation](https://github.com/cosmos/cosmos-sdk/blob/v0.50.13/x/distribution/keeper/delegation.go).
* IBC aliases use source chain, source port, source channel and sequence. A receive, acknowledgement or timeout may arrive before its send. An application error acknowledgement and the later source refund are distinct. Transferred amounts never produce synthetic credits.
* CCTP v2 burns into Injective use source domain, transaction ID and event index. The [v2 message layout](https://developers.circle.com/cctp/references/technical-guide) assigns a nonce off-chain. The Iris listener matches immutable message fields and leaves ambiguous burns pending. It records attestation availability only. A finalized MessageReceived log supplies mint evidence. One unambiguous same-transaction IBC send by the recipient for the exact net amount can continue the journey. Other sends stay separate. The correlator cannot infer arbitrary later forwarding or the intent of a hook. Check [contract deployments](https://developers.circle.com/cctp/references/contract-addresses) before enabling a source.

### Correlation retention

Finalized blocks drain at most 128 eligible records per block, using block time and a 24-hour grace period. The private writer schedules an IBC path after observing its send and either a timeout or both sides of the acknowledgement. Pending receipts and unconfirmed refunds remain available. On a CCTP path all of the burn, attestation and mint must be linked as well. The writer stores compact burn and nonce receipts so a repeated external log cannot create a second journey. Changed identifiers or participants are rejected. A later join reschedules cleanup in the same LMDB transaction.

Cleanup applies to newly settled or updated records. A writer upgraded with older, untouched records keeps those records. Permanent CCTP receipts, unresolved transfers and private module state still need capacity monitoring. Replica history and wallet relay references are independent of writer cleanup.

## Privacy

Keys are linkable pseudonyms. Known public chain addresses can be tested against them. POST limits proxy URL leakage, while IP addresses, request bodies, timing and repeated profile combinations remain sensitive. Suppress request and response capture, including at TLS terminators. Signed transactions, proof requests and public history may reveal participants.

Prefix mode is opt-in at both ends. A group must contain 5–64 indexed keys, including the requested key. If unavailable, the client stops without sending the exact key. It uses separate cursors, polls every ten seconds, and omits history, staking, margin, proofs, relay and SSE. Group membership, repeated requests and external data can identify users. This feature offers no anonymity guarantee. Keep the endpoint disabled if exposing neighboring balances or cacheable group responses is unacceptable.
