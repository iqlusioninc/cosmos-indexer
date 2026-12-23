# Account keys, permissions and local signatures

A wallet needs two different answers after recovery. Which public key can sign for this account now? Which permissions are still in force? The indexer keeps the stable account address, signing key, delegated permissions and reward destination separate. Key rotation never moves assets into another portfolio.

## Try the demo

Run `target/debug/cosmos-edge demo` or `./demo` from the Linux package. Open the MV3 extension, choose **Try demo accounts** and select **Access**. The Hub account has a send authorization, a restricted fee allowance and a separate reward destination. Two synthetic rotations surround a delegated send at block 100. The send consumes 250,000 of the 1,000,000 uatom allowance. The final key still controls the same account. The [input](../examples/authority.jsonl) is a synthetic SDK-shaped fixture with no valid network signatures.

Open **Verify an ADR-036 signature**, select **Fill demo signature** and click **Verify locally**. The sample matches the key immediately before transaction 2 in block 100. Switch to **After transaction** and run the check again. The same message and signature now fail because transaction 2 replaced that key.

In a regular profile turn on **Include account keys and permissions** during setup or choose **Enable** under **Access**. Changing the setting starts a fresh wallet snapshot and clears local receipts. Prefix mode provides balances only. Missing coverage, partial coverage, a delayed chain or a truncated summary can hide records. Check the affected network directly before concluding that a permission is absent.

## Turn on a chain

1. Verify the node version, exported account types and module stores against that network. The adapters target the classic Cosmos SDK encodings. Add `"authority": ["auth", "authz", "feegrant", "withdraw"]` to its local registry entry. Use a sorted subset for a chain with fewer modules. Existing production profiles stay disabled by default.
2. Build and stage the node and plugin together as described in [operations](operations.md). `tools/node.py` subscribes to the selected stores and sets `INDEXER_AUTHORITY`. Load the generated environment when starting the node. The origin requires the exact module marker on every block including empty blocks. Mark Injective event-directed collection with `"comet_authority": true`. The `comet` adapter always reports partial coverage.
3. Start a fresh [epoch](operations.md#establish-an-epoch) with matching writer, replicas, client cache and broker streams. Use `tools/seed.py` with a complete height-pinned export. Every configured array must be present, including empty lists. Unknown custom protobuf JSON structures require the raw KV path. For KV dumps, export every selected store and finish with exactly one JSON line such as `{"authority_modules":["auth","authz","feegrant","withdraw"]}`. The dYdX export helper reads `INDEXER_AUTHORITY` and emits that record after a successful dump. This marker is a statement by the trusted exporter. Independently compare the seed with the node.
4. Publish the private reader checkpoint, tail finalized blocks, verify a sample in both directions and test a recovery before enabling wallet access. Never mix old consumers that ignore the new frame field into the serving fleet. Changing the captured modules or adapter requires a new seed. The index cannot reconstruct rotations or execution history from before its baseline.

For a local integration run use `python3 tools/chain_lab.py gaia /absolute/path/to/gaiad --authority`, or `./lab gaia /absolute/path/to/gaiad --authority` from a Linux package. Add `--fallback` to exercise event-directed store queries. These commands create a fresh loopback network and disposable accounts. The released Gaia exercise covers keys, grants, execution, revocation and withdrawals. The separate rotation fixture targets a proposed SDK feature.

| Module | SDK export under `app_state` | Final KV state |
| --- | --- | --- |
| `auth` | `auth.accounts` | `acc` prefix 01, raw account key and account Any |
| `authz` | `authz.authorization` | `authz` prefix 01, length-prefixed granter, grantee and raw message type URL |
| `feegrant` | `feegrant.allowances` | `feegrant` prefix 00, length-prefixed grantee then granter |
| `withdraw` | `distribution.delegator_withdraw_infos` | `distribution` prefix 03, length-prefixed delegator and raw withdrawal address |

Store and signer layouts can vary. Compare the [SDK authz keys](https://github.com/cosmos/cosmos-sdk/blob/v0.53.9/x/authz/keeper/keys.go), [feegrant keys](https://github.com/cosmos/cosmos-sdk/blob/v0.53.9/x/feegrant/key.go) and [distribution keys](https://github.com/cosmos/cosmos-sdk/blob/v0.53.9/x/distribution/types/keys.go) with the deployed source. Comet reads touched keys at the committed height. They can miss state changes without a recognizable event or message. The wallet requires a full, seeded key index for ADR-036 checks.

## Read semantics

Use `include_authority` on `SyncRequest`, or `includeAuthority: true` in the [SDK](sdk.md#inspect-account-permissions). Supply the cached summary's `global_seq` as `known_authority_seq` for those exact owners. Retain it on `UNCHANGED` or on a delta marked `authority_unchanged`. Otherwise replace the entire summary, including deletions. Its coverage height is the height at which that summary was built. A current signing-key check always uses a new exact read. Older servers can omit the field. Never interpret an omitted module as an empty permissions list.

`POST /v1/authority` accepts a Protobuf `AuthorityRequest` with one 16-byte `addr_key`, a numeric `chain_id`, `view` and optional `minimum_seq`. It returns an uncacheable `Authority`. Use the same read authorization and regional failover as sync. No public object or prefix endpoint serves these records.

| View | Meaning |
| --- | --- |
| `key` | Current key, or the end of `height`. For a position within a block send `before` or `after` and the zero-based `tx_index`. |
| `controlled` | Other stable accounts currently controlled by a key whose natural address matches this lookup. Watch their stable addresses separately. |
| `granted` and `received` | Remaining authorizations and fee allowances for each direction, including type, limits, restrictions and expiry if known. |
| `withdrawals` | Non-default distribution destination. Resetting to the delegator removes this override. |
| `rotations` | Newest first, both key records, transaction hash and chain time. |
| `actions` | Successful top-level permission operations and each immediate submessage of a delegated execution. An unsupported signer layout leaves the granter blank. |

Detail pages return up to 64 rows and approximately 1 MiB. Use the returned `next_cursor` and `revision` together with the same owner, chain and view. Restart on 409. Bad requests return 400. Unsupported chain, module or history returns 404. A delayed or behind reader returns 503. A successful empty `key` result means there is no usable binding at this position. When a key is first revealed in a transaction that also rotates it, `witnessed_before` identifies the old key immediately before that transaction. It establishes no earlier activation date. The summary caps rotations and actions at 16 each per watched address and other sections at 64 each, with a shared byte limit. Follow detail pages if `truncated` is set.

## Authority and history

* **ADR-034** follows the [account rekeying draft](https://github.com/cosmos/cosmos-sdk/blob/164a33b9545d667e3d2cfe17b3baa0292a89de85/docs/architecture/adr-034-account-rekeying.md) and [typed rotation event](https://github.com/cosmos/cosmos-sdk/blob/976c2cbaf97f1d4cd925d33aedf5719a147cacac/proto/cosmos/auth/v1beta1/events.proto). A successful sole `MsgRotatePubKey` must agree with its event, previous binding if known, and end-of-block account state. The earlier `MsgChangePubKey` form requires a known old key or the transaction signer key. A first published key is not counted as a rotation. Sequence-only writes create no key history. An unordered end-of-block change leaves its transaction position unknown. SDK secp256k1, ed25519 and standard legacy multisig layouts support natural-address lookup. Fork-specific keys may lack an address until a typed event supplies it.
* **Authz and feegrant** use committed values including partial spends, removal, ante-handler changes and replacement. An expiration index tracks block time in milliseconds. An execution by itself never proves that an allowance still exists. The decoder exposes generic, send, staking and ICS-20 transfer authorizations, and basic, periodic and message-restricted fee allowances. Period balances are the stored amounts at the indicated reset. Unknown types retain opaque bytes. Check the chain before acting on custom rules. A recorded grant for a rotation message does not imply the chain accepts delegated rotation. The [draft handler](https://github.com/cosmos/cosmos-sdk/blob/1ec7f794a3a275342f4e93809c17bc20c6770412/x/auth/keeper/msg_server.go) checks separate authorization.
* **ADR-036** signs off-chain data. A block indexer cannot enumerate private wallet signatures. The verifier accepts [Keplr-style arbitrary signatures](https://docs.keplr.app/api/guide/sign-arbitrary) over `sign/MsgSignData`, Cosmos secp256k1 and compact low-S signatures. It compares the supplied key to the indexed key for the stable account. The verifier never guesses a binding from the address. The wallet loads its bundled verifier only on demand. No signature, message or receipt is sent to the indexer.

An indexer response is a trusted assertion. The existing balance proof path does not prove account keys or grants. For high-value decisions independently verify account state at the chosen height. A matching signature alone cannot establish the origin, signing time or network, prevent replay, or authorize transactions. Applications should bind a one-time challenge to the intended domain, action and expiry and enforce that context independently.

## Privacy and operations

Authority responses can reveal public account relationships and raw public keys. Exact hashed keys are linkable. Keep bodies, response samples and bearer tokens out of logs. Selected signed transactions can appear on the private listener spool and observation stream. The public history path receives ordinary transaction summaries. Keep frame storage and snapshots private. Local receipts contain a digest of canonical sign bytes, the account, network, lookup position, local observation time and optionally an application-supplied origin. Even a digest can identify a guessable message. Enable receipts individually, clear them under **Access**, or remove the wallet.

Plan disk capacity for both grant directions, expiration entries, key changes and activity since the seed. Activity and rotation history currently grow with usage. Monitor LMDB and checkpoint sizes. The portfolio-only benchmarks and budget estimates do not measure these optional tables.
