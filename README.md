# Cosmos Indexer

An experimental regional portfolio replica and self-service IBC toolkit for Cosmos wallets. Apache-2.0.

## Run locally

Use 64-bit x86 Linux, Rust with edition 2024 support, a C compiler, the LMDB runtime (Debian package `liblmdb0`) and Python 3.11+. The Rust binary links the system LMDB library through a small unsafe binding in src/db.rs. Review that boundary before deployment.

```sh
cargo build --locked
cargo test --locked
cargo clippy --locked --all-targets -- -D warnings
python3 -m unittest discover -s tools
python3 tools/smoke.py
ACCOUNTS=10000 cargo test --release lookup_benchmark -- --ignored --nocapture
```

The smoke test needs a free 127.0.0.1:8080. The benchmark creates a temporary database with one asset per account per chain across 25 chains. It times 10,000 single-key full lookups including decoding and grouping. HTTP, serialization, contention and cold restore are outside this measurement. For the planned scale test set ACCOUNTS=5000000 and provision sufficient temporary storage on NVMe.

## Feed and read protocol

Run `target/debug/cosmos-edge serve` with a trusted feed on stdin. EDGE_DB defaults to ./data. Use one feed writer per database. The service prints the durable sequence at startup and each committed sequence on stdout. All integers in framing and keys use big-endian order.

* Write a four-byte length and a serialized BlockFrame (up to 16 MiB). The adapter must stamp global_seq from a dedicated stream's sequence. Resume at the printed sequence plus one. Each chain accepts any positive initial height followed by consecutive heights. Supply a complete initial state before routing real traffic.
* Write four zero bytes followed by an eight-byte stream tip every second. GET /healthz requires a heartbeat younger than five seconds and lag below 15 frames. Invalid input, a gap or EOF stops ingestion and fails readiness. Restart from the committed sequence after correcting the feed.
* POST a binary SyncRequest from [edge.proto](edge.proto) to /v1/sync. Generate each key with `cosmos-edge key 118 RAW_ADDRESS_HEX`. Use 20 or 32 raw bytes. The domain is cosmos-edge:v1 followed by the four-byte coin type and raw bytes, hashed with BLAKE3 and truncated to 16 bytes. Keys are linkable pseudonyms. Keep request bodies out of logs.
* Start with sequence zero. Reset it whenever keys or journey preferences change. FULL_SNAPSHOT replaces the portfolio. DELTA upserts absolute amounts and removes zero amounts. Amounts are 16-byte unsigned integers. For both statuses replace requested active journeys wholesale. UNCHANGED preserves cached data. Persist the returned watermark with the data atomically. Each journey update must include all participants, including on termination.
* POST the same request to /v1/stream using streaming fetch. SSE sync events carry an invalidation sequence. Fetch from the last **persisted** watermark after notification or reconnect. Slow clients may see coalesced events. No keys appear in URLs.

The prototype keeps one Protobuf record per account, including zero tombstones. This simplifies atomic updates at the cost of rewriting a whole account. Large portfolios and tombstone growth need measurement. The wire bindings in src/wire.rs are maintained alongside edge.proto.

## Checkpoints

```sh
EDGE_DB=./data target/debug/cosmos-edge snapshot ./checkpoint.zst
# Use the sequence and SHA-256 printed by snapshot.
EDGE_DB=./recovered target/debug/cosmos-edge restore ./checkpoint.zst "$SHA256" "$SEQ"
```

Use fresh output paths. Snapshot reads the watermark from the compact copy itself. Restore verifies the compressed file digest and copied sequence before making the directory visible. Only restore trusted, platform-compatible snapshots. Obtain the digest through an authenticated manifest. A checksum alone cannot authenticate a publisher.

## Self-service IBC

The first tool prepares unsigned classic IBC channel v1 messages using [ibc-go message definitions](https://github.com/cosmos/ibc-go/blob/main/proto/ibc/core/channel/v1/tx.proto). No keys are required. Use snake_case gateway JSON, base64 bytes, decimal uint64 strings and explicit timeout_height fields, including zeros.

1. Reconstruct the original Packet from send_packet. Query PacketCommitment on the source at a height known to the destination client. Save its response including proof and proof_height.
2. Run `python3 tools/relay.py packet.json commitment.json DEST_SIGNER` to construct MsgRecvPacket for the destination.
3. After receipt, obtain the raw acknowledgement from write_acknowledgement and query PacketAcknowledgement on the destination. Run `python3 tools/relay.py packet.json acknowledgement.json SOURCE_SIGNER --ack BASE64_RAW_ACK` to construct MsgAcknowledgement for the source.

The helper checks commitment bytes. It does not verify membership proofs, routes, client freshness, delay periods, receipt status or timeouts. Treat the output as untrusted until checked. A wallet must validate the packet and chain, simulate, display fees, obtain consent, sign locally and broadcast. Live relay, timeout refunds and client updates remain untested and unimplemented.

## Roadmap

1. Integrate TLS JetStream replay and authenticated R2 manifests. Test five million accounts, cold recovery and 50,000 open streams.
2. Add ADR-038 ingestion, initial state export, parity auditing, staking, versioned denomination dictionaries and sealed history.
3. Add Injective subaccounts, CCTP and IBC correlation, proof retrieval and wallet-driven packet relay.
4. Validate regional failover, abuse controls, metrics and HTTP/3 delivery before exposing public traffic.
5. Build the MV3 cache, signing flow and popup subscriptions. Measure end-to-end latency across regions.
6. Expand chain coverage after proof validation and sustained parity tests.

Contributions should include regression tests and synthetic fixtures. Keep credentials, private keys and real wallet data out of issues and commits.
