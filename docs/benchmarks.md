# Performance evidence and launch gates

## Local measurements

On the same four logical CPUs, [layout 4](protocol.md#lmdb-and-immutable-objects) kept the portfolio and watermark together for small accounts. The 5 million-account varied workload took 210.14 s to load and occupied 2,315,468,800 B. Full lookups measured 6.04 µs p50 and 12.74 µs p99. Unchanged replies measured 0.95 µs and 1.21 µs. The full response was still 1,106 B. Export took 7.42 s, the compressed object was 1,127,410,762 B and local direct restore took 1.23 s. This workload omits history, staking and live traffic.

The current reader export appends sorted rows from one consistent LMDB read transaction to a clean database. It leaves the writer's private tables behind. This [implementation](../src/db.rs) reduced a 5 million-account checkpoint with 125 million varied balances to **1,204,922,066 bytes**. On four logical CPUs (4–7) of the development host below, the live database occupied 3,520,012,288 bytes. Loading took 215.4 s and lookups took 6.50 µs p50 and 16.63 µs p99. Export took 8.11 s. Local direct I/O restore took 1.34 s and signed directory restore took 1.54 s. The restored database occupied 2,109,370,368 bytes. The host also ran a replay on separate cores. The smaller [hosted runner](#tcp-and-browser-measurements) had slower storage.

On December 23 the [packed balance format](protocol.md#lmdb-and-immutable-objects) reduced the varied 5 million-account, 125 million-balance database from 10,425,212,928 to 3,520,012,288 bytes. Loading took 217.23 s on four logical CPUs of the same development host. Local lookups measured 6.46 µs p50 and 16.32 µs p99. A full response was 1,106 bytes. The 2,124,772,091-byte checkpoint took 9.14 s to create and 2.27 s to restore from a local file with direct I/O. This run omitted recent history, network transport and tail replay. The new reader also restored the earlier signed 22.65 GB wallet database in 11.22 s from a local directory and kept its original layout and sequence 25,000.

These are two development runs on 2026-12-22. Both used an Intel Xeon Gold 6334 Linux x86-64 host with about 125 GiB of RAM, CPU affinity restricted to logical CPUs 0–3 and the release profile. The second run followed changes to integer encoding. Filesystem caching, background load and build revisions can change tails. Neither run imposed a 16 GiB memory limit.

| Workload | First run | Second run |
| --- | ---: | ---: |
| Build 5 million accounts × 25 chains | 363.03 s | 362.34 s |
| LMDB data file | 10,425,212,928 B | 10,425,212,928 B |
| Full portfolio read p50 | 9.438 µs | 8.203 µs |
| Full portfolio read p99 | 785.837 µs | 15.368 µs |
| Unchanged read p50 | 0.961 µs | 0.940 µs |
| Unchanged read p99 | 5.584 µs | 1.192 µs |
| Compact and compress | 30.92 s | 30.57 s |
| Compressed file | 542,292,080 B | 542,293,918 B |
| Verify and restore local file | 9.99 s | 10.15 s |
| Open 50,000 in-process SSE response bodies | 565 ms | 618 ms |
| Notify one subscriber | 806 µs | 861 µs |

[The benchmark](../src/tests.rs) writes one identical nonzero balance per account per chain in batches of 5,000. Each of 10,000 deterministic keys gets a full read followed by an unchanged read. Timings include the read transaction and portfolio construction. They exclude network, encoding, authentication and simultaneous writes. Highly repetitive values compress especially well. The synthetic population has no staking, transaction history or transfers. Real account skew and entropy matter. A fast local restore leaves little margin for downloading a checkpoint and applying a tail within 15 seconds.

```sh
mkdir -p target/bench-tmp
export TMPDIR="$PWD/target/bench-tmp"
ACCOUNTS=5000000 BENCH_CHECKPOINT=1 taskset -c 0-3 cargo test --locked --release \
  lookup_benchmark -- --ignored --nocapture
STREAMS=50000 taskset -c 0-3 cargo test --locked --release \
  streams_benchmark -- --ignored --nocapture
```

Choose CPUs in your allowed set. Reserve at least 40 GiB of temporary storage. For a smoke run use `ACCOUNTS=10000` and omit `BENCH_CHECKPOINT`. Measure a real checkpoint from request start until `/healthz` becomes ready. Retain download, verification, decompression, tail size, replay time and total wall time separately.

## Checkpoint plus fifteen minutes of replay

The [grouped recovery run](https://github.com/iqlusioninc/cosmos-indexer/actions/runs/51258899957/job/158335985904) applied the same 5,100 frames in 40 transactions, using the same range watchdog and signed TLS fixture. Both reads were gated while stale, then returned all 25 expected balances at sequence 30,100. A checked wallet took **6.995 s on tmpfs** and **37.801 s on disk**. Installation accounted for 2.394 s and 7.930 s respectively. The remainder was 4.601 s and 29.871 s for replay and admission. Disk missed both thresholds. The [raw results](results/recovery-51258899957.jsonl) cover five million synthetic accounts and 125 million balances with no history. The same job retained 50,000 streams for one minute and measured 24.719 µs local p99 during writes.

The [startup replay path](operations.md#startup-replay) applied the same 5,100 frames in 40 durable LMDB transactions on the shared development machine. With `EDGE_STARTUP_BATCH_FRAMES=128`, layout 4 and five million varied accounts, the local disk test took 1.20 s to install, 22.94 s for the tail and **24.48 s** through the wallet check. The tmpfs test took 1.14 s, 5.06 s and **6.42 s** respectively. Both used CPUs 4–7. The benchmark includes framing and sequence validation, and excludes the broker, supervisor and network. The `local_recovery` benchmark defaults to single-frame transactions to reproduce the earlier numbers. Set the batch size explicitly for comparisons.

The [five-million-account rerun](https://github.com/iqlusioninc/cosmos-indexer/actions/runs/51254897057/job/158322833471) completed both phases on a four-vCPU Linux runner with 16 GB RAM. The supervisor fetched 135 TLS ranges from a loopback fixture, checked the signed 1,127,410,762-byte object and installed a 1,940,840,448-byte layout 4 database. Three TLS JetStream servers supplied the tail. Both readers refused a stale sync and then returned all 25 expected balances at sequence 30,100 after applying 5,100 frames from sequence 25,000. See the [recorded results](results/recovery-51254897057.jsonl).

| Reader storage | Last range sent | Installed | Tail duration | Healthy | Checked wallet |
| --- | ---: | ---: | ---: | ---: | ---: |
| tmpfs | 2.272 s | 2.389 s | 4.854 s | 7.243 s | **7.243 s** |
| Disk | 9.035 s | 9.961 s | 99.885 s | 109.643 s | **109.846 s** |

Times except tail duration start at supervisor launch. The harness waited 50 ms for the listener port to become reusable after each stop. Only the tmpfs run met the 15 s threshold. This workload omits history, remote R2 and WAN transit. A [separate deployment test](https://github.com/iqlusioninc/cosmos-indexer/actions/runs/51255733989/job/158325576432) restored and replayed a smaller snapshot on a 1 GiB memory-backed filesystem. Disk remains the default.

The same reader binary restored two retained checkpoints and checked all 25 balances after 900,000 changes. The local test used CPUs 4–7, direct writes for the disk restore and buffered writes for tmpfs. Both layouts committed each of 5,100 frames separately. The old checkpoint stayed on layout 3 through all writes. Total time includes input generation and a final wallet check.

| Storage and layout | Restore | Apply tail | Total |
| --- | ---: | ---: | ---: |
| tmpfs, 3 | 1.22 s | 10.36 s | 11.83 s |
| tmpfs, 4 | 1.24 s | 5.52 s | 7.00 s |
| Encrypted disk, 3 | 1.40 s | 61.15 s | 62.88 s |
| Encrypted disk, 4 | 1.14 s | 37.07 s | 38.54 s |

These timings omit network I/O and the broker. Separate cores ran a synthetic workload during part of the disk test. The disk runs missed both cold boot targets. To repeat, set `BENCH_PROFILE=varied BENCH_KEEP=1` for `lookup_benchmark` above. Use the printed digest and directory containing `copy.zst` for `CHECKPOINT_DIGEST` and `CHECKPOINT_DIR`. Keep `ACCOUNTS=5000000` and use `cargo test --release --locked --bin cosmos-edge local_recovery -- --ignored --nocapture` with `TMPDIR` on the desired filesystem.

The [first five-million-account run with the range watchdog](https://github.com/iqlusioninc/cosmos-indexer/actions/runs/51251409976/job/158311454444) delivered all 144 TLS ranges for layout 3, installed in 2.64 s and returned a checked wallet in 13.62 s on tmpfs. A stale read was refused. The disk phase failed at its first health probe with a connection reset, as in the [preceding run](https://github.com/iqlusioninc/cosmos-indexer/actions/runs/51249977532/job/158306716189). A [separate process test](../tools/test_broker_smoke.py) reproduced premature handoff between the supervisors. Neither result identifies the cause of the [earlier 450-second timeout](https://github.com/iqlusioninc/cosmos-indexer/actions/runs/51226968159/job/158230656324). The watchdog credits a range only once before installation. It then observes sequence advances, retaining the 90-second idle and 450-second overall limits.

For the 5 million-account varied checkpoint above, a direct local restore took 1.37 s and the **5,100 subsequent frames took 60.24 s** to commit on the development host's encrypted disk. A RAM-backed scratch directory on the same host took 1.33 s to restore and 10.29 s for those same commits. Wall times including workload generation and verification were 61.94 s and 11.86 s. Both used one write transaction per frame and four logical CPUs. This comparison measures local storage. A RAM-backed replica needs replacement on reboot and must fit alongside the OS, broker buffers, incoming snapshot and possible replacement directory. Keep the authoritative origin and private broker logs on durable storage.

The [workload generator](../src/tests/recovery.rs) uses 150 intervals of six seconds, with 24 chains producing one block each and the faster chain producing ten. It applies 900,000 changes. One account is touched in every block, and the other writes visit the original hashed accounts. The test reads the final 25 balances with the extension decoder. This profile has no history or staking.

Use the [capacity job](../.github/workflows/check.yml) for exact dependencies. The `[capacity]` commit marker exercises five million accounts with a mixed workload, then runs the cold test. `[recovery]` uses 50,000 accounts and skips the stream load. To repeat just the cold test locally on an isolated Linux workstation, install the pinned NATS server, Jinja2, the [storage dependencies](../tools/r2-requirements.txt), Node.js 26, OpenSSL and LMDB. Set `SCRATCH` to a local disk directory with at least 40 GiB free. The optional `--memory` argument takes a tmpfs directory with sufficient space.

```sh
export TMPDIR="$SCRATCH"
work=$(mktemp -d)
cargo build --release --locked --bin cosmos-edge
cargo build --release --locked --manifest-path services/jetstream/Cargo.toml \
  --bin cosmos-stream --example seed_recovery
ACCOUNTS=5000000 BENCH_PROFILE=varied BENCH_CHECKPOINT=1 BENCH_RECOVERY_DIR="$work/sample" \
  cargo test --release --locked --bin cosmos-edge lookup_benchmark -- --ignored --nocapture
python3 tools/cold_recovery.py "$work/sample" --disk "$SCRATCH" --memory /dev/shm
```

[The harness](../tools/cold_recovery.py) prepares three fresh loopback TLS brokers and serves a signed checkpoint through an S3-compatible TLS fixture before starting the clock. A new supervisor must check stream bounds, verify the signed identity, fetch and restore the checkpoint, follow JetStream from the next sequence and reach HTTP readiness. It then requires the exact terminal sequence and one successful sync. The timer stops on receipt of the complete Protobuf response. The wallet decoder runs immediately after. Cloudflare R2, WAN links, user TLS and load balancer admission are outside this test.

## Effect of recent history

Repeating the local recovery test with `BENCH_PROFILE=wallet` at both generation and replay reconstructed expected histories for 50 accounts from the generator's sorted addresses. This included the account touched in every block and every head length from 0 to 49. All 1,225 summaries matched before and after the tail on both filesystems. The final 25 balances and sequence also matched.

| Storage and transaction count | Local restore | Apply 5,100 frames | Total including checks |
| --- | ---: | ---: | ---: |
| tmpfs, 5,100 | 7.297 s | 6.287 s | 13.843 s |
| tmpfs, 40 | 7.874 s | 4.888 s | 12.982 s |
| Encrypted disk, 5,100 | 7.523 s | 36.574 s | 44.658 s |
| Encrypted disk, 40 | 7.651 s | 23.832 s | 31.992 s |

This 5 million-wallet test used a shared host with 125 GiB of memory and a local compressed file. Expected histories were computed before the timer started. The run excludes any object transfer, supervisor and broker costs.

The layout 4 repeat on CPUs 4–7 with 122,499,136 summaries took 254.22 s to load a 14,562,689,024-byte LMDB. Full lookup p50/p99 measured 12.570/21.032 µs with 2,652/4,165 encoded bytes. Unchanged reads measured 0.976/1.148 µs. Export took 39.82 s and produced a **7,647,594,585-byte** checkpoint. Decoding and installing that local file took 7.64 s, excluding transfer and replay. A separate synthetic workload ran on CPUs 0–3 of the shared development host.

Using the same 122,499,136 summaries as the layout 3 test below, the sorted reader export produced a 13,239,713,792-byte database and a **7,725,107,385-byte** compressed checkpoint. Publication to a local directory with an Ed25519 signature took 76.12 s. Verified restore to sequence 25,000 took 9.29 s. That leaves little time for a download and tail replay on a 15 s budget. Transferring those compressed bytes alone within 15 s requires over 4.1 Gbit/s before protocol overhead. Allow space for staging and the previous checkpoint during replacement.

The layout 3 repeat with 122,499,136 unsealed summaries occupied 15,767,232,512 bytes. A full portfolio read with history took 13.71 µs p50 and 27.76 µs p99. The local checkpoint was 8,665,630,318 bytes and took 38.62 s to create. Restore took 8.58 s from the compressed file and 11.14 s through the signed directory-store path. The smaller database still needs more memory headroom than the balance-only run, and its compressed size remains dominated by transaction history.

On the same host and CPU affinity, `BENCH_PROFILE=wallet` at 5 million accounts generated 125 million varying balances, sorted hashed address keys and 0–49 unsealed transaction summaries per wallet. The 122,499,136 summaries have pseudorandom 32-byte transaction hashes. This is a synthetic high-occupancy workload. It does not estimate how many actual users transact on every chain.

| Metric | Varied balances | Same balances with recent history |
| --- | ---: | ---: |
| Build time | 392.51 s | 373.10 s |
| LMDB file | 10,425,212,928 B | 22,672,433,152 B |
| Full read p50 / p99 | 8.476 / 18.091 µs | 17.888 / 31.378 µs |
| Unchanged read p50 / p99 | 0.935 / 1.154 µs | 1.031 / 1.297 µs |
| Full encoded response p50 / p99 | 1,106 / 1,106 B | 2,652 / 4,165 B |
| Compact and compress | 55.29 s | 138.54 s |
| Checkpoint size | 2,482,241,171 B | 8,599,403,377 B |
| Verify and restore local file | 15.40 s | 32.34 s |

Add `BENCH_PROFILE=varied` or `BENCH_PROFILE=wallet` to the command above and reserve at least 80 GiB on disk. Set `BENCH_KEEP=1` to retain the synthetic checkpoint for repeated restores. These timings used the original streaming compressor. The test starts with a replica database and omits any extra pass to redact an origin. Shared-host load varies between runs. The lookup target held with warm pages. With history the file exceeds a 16 GiB machine's RAM and recovery missed both the 15 s and 30 s targets even before remote transfer. See the [dense budget](costs.md#check-upload-and-recovery-capacity).

A repeat with the [seekable codec](../src/checkpoint.rs) and `EDGE_CHECKPOINT_WORKERS=4` used the same wallet inputs and produced the same database size and response lengths. Compacting and compressing took **52.69 s**. The checkpoint was **8,588,944,276 B** and local verification and restore took **21.61 s**. Full reads measured 17.790 µs p50 and 31.260 µs p99. Unchanged reads measured 1.044 µs and 1.324 µs. The 15 s target remains open. The calculator rounds the object size to 8.6 GB.

I also replayed the 8,588,944,276-byte object above with a 108,057-byte authenticated frame index and four decoder workers. The release binary with a regular file redirected to stdin took 14.38 s and 15.90 s on two attempts. A separate `cat` process piping the same bytes took 19.65 s. The [supervisor's restore function](../tools/storage.py) verified an Ed25519-signed manifest, streamed the same object from the local directory store and installed the database in **15.89 s**. It read back sequence 25,000 and a 22,652,039,168-byte compact file. The compressed input may have been cached. These runs exclude R2 transport, queue replay, service startup and health probes. **The cold start SLO is unproven**.

A clean five-million-wallet rebuild using the new index took 365.96 s. Full lookup p50/p99 was 13.528/22.016 µs, unchanged lookup 0.991/1.169 µs, compact checkpoint generation 52.09 s and the local streaming decode and install 14.96 s. This benchmark supplies the index digest directly and excludes the supervisor.

On a repeat Linux build with the same 8,588,944,276-byte object, I pinned the signed restore and decoder together to four logical CPUs on the shared host. Buffered output took **14.89 s**. With [direct I/O](operations.md#archives-and-signed-checkpoints) and four workers it took **11.37 s** and **11.27 s**. Six and eight workers took 11.55 s and 11.61 s. Each run used a new staging directory on ext4, a local object directory and an Ed25519-signed manifest. Each recovered sequence 25,000 and the same compact file length. The input could be in the page cache. The machine had more than 16 GiB of RAM. The times include signature verification and durable installation, and exclude the network and broker tail.

To time the authenticated streaming decoder on files retained by the current benchmark, substitute the saved `seq`, `digest` and `file` values. Keep the generated index next to the file. This measures the decoder and installation only. Use the operator's [signed restore](operations.md#archives-and-signed-checkpoints) for an actual deployment.

```sh
index=${file%.zst}.idx
index_sha=$(sha256sum "$index" | cut -d' ' -f1)
work=$(mktemp -d)
time EDGE_DB="$work/cold" EDGE_CHECKPOINT_WORKERS=4 \
  taskset -c 0-3 target/release/cosmos-edge restore-stream \
    "$digest" "$seq" "$index" "$index_sha" < "$file"
```

## TCP and browser measurements

The [offline toolbar run](https://github.com/iqlusioninc/cosmos-indexer/actions/runs/51262949189/job/158349156581) opened the extension action 25 times in headed Chromium under Xvfb with the demo server stopped. In the popup document, the cache read began at 12.8 ms p50, data arrived at 15.3 ms, and the portfolio DOM was ready at 16.6 ms. The first holding painted at **36 ms p50 and 40 ms p95**. From the call to `chrome.action.openPopup()` the same paint took **298.7 ms p50 and 305.3 ms p95**, including 262.4 ms median delay before navigation. This uses programmatic activation on a hosted runner. A physical click on a user's computer can have a different cost. The sub-10 ms target remains open.

The [HTTP/3 lab](https://github.com/iqlusioninc/cosmos-indexer/actions/runs/51259485640/job/158337885901) used one certificate-verified QUIC connection for 203 syncs, one SSE subscription and 100 history requests. The first cold read took 42.30 ms. The 200 warm full reads measured 1.66/3.17 ms p50/p99 and 100 digest-checked 50-transaction pages measured 1.58/2.81 ms. A live change reached the wallet. These measurements include the Node SDK, local HTTP-to-QUIC adapter, HTTP/3 proxy and Rust demo on the same runner. There is no WAN or CDN in this path. To reproduce, build the Rust debug binaries, then run `(cd tools/http3lab && go test -mod=readonly -count=1 -v .)` with Go 1.26+ and Node.js 26.

The [layout 4 run](https://github.com/iqlusioninc/cosmos-indexer/actions/runs/51254897057/job/158322833471) loaded 125 million varied balances in 162.65 s using 2,315,468,800 bytes of LMDB. Idle full reads took 4.427/9.584 µs p50/p99 and unchanged reads took 0.571/0.681 µs. All **50,000** streams remained connected for 60 s after the 42.93 s ramp, with 564,978 events and all 500 shared-account subscribers notified. At 1,000 mutations/s the 28,303 in-process full reads measured 6.700/17.887 µs. The independent HTTP client measured 0.916/3.745 ms over 1,200 POSTs. The client sharing the subscriber event loop measured 4.797/25.823 ms over 100 POSTs. These are loopback results without recent history or public TLS.

In the [unpacked Chromium extension](https://github.com/iqlusioninc/cosmos-indexer/actions/runs/51223386680/job/158218679097), two visible documents shared a single network subscription. The side panel took over when the popup entered settings and removing accounts cleared both views. The test pinned popup visibility while Chrome switched tabs. Across 25 offline popup reloads, medians from navigation were 12.1 ms to the start of the cache read, 15.5 ms to read completion, 16.7 ms to populated DOM and **36 ms to first holding paint** (40 ms p95). This misses the 10 ms goal. Five demo changes reached a painted holding in 18.7–140.7 ms on loopback.

The [sorted export run on four vCPUs and 16 GB RAM](https://github.com/iqlusioninc/cosmos-indexer/actions/runs/51222135681/job/158214517155) loaded five million accounts across 25 chains, with varied balances and no history. It exported the 1.20 GB checkpoint in 20.65 s and restored it from **local disk in 10.08 s**. An [earlier run with the same balance layout](https://github.com/iqlusioninc/cosmos-indexer/actions/runs/51220051834/job/158207575600) took 16.91 s to restore the 2.12 GB checkpoint. Both exclude object storage, broker replay and health admission.

All **50,000** loopback streams stayed up for the minute after the 40.93 s ramp. All 500 subscribers following a shared balance got updates. At 999.8 mutations/s, 28,356 complete local reads took **8.12 µs p50 and 18.85 µs p99**. The independent HTTP client measured 0.76 ms p50 and 5.27 ms p99 across 1,200 requests. The client sharing the subscriber event loop measured 8.20 ms p50 and 21.99 ms p99 across 100 requests. Peak resident memory reported by the timing utility was 4,488,712 KiB.

Use the [mixed benchmark](../src/tests/mixed.rs) to run the HTTP server, a 1,000-balance-updates-per-second writer and an independent LMDB reader on one machine. The client uses Node 26 and shares that machine. All subscriptions select actual synthetic accounts. The writer updates a shared account observed by 1% of streams and 99 additional accounts every 100 ms, rotating through 25 chains. A separate sampler times random complete reads only when every subscription is open. The Node load process issues 100 full HTTP requests and validates all 25 chains. Those HTTP times include client scheduling. New runs add a concurrent worker issuing 20 requests per second with its own event loop. Compare the `independent` sample against the subscriber loop and the server's `cosmos_edge_sync_seconds` histogram. The test also requires zero staking rescans for this balance-only workload.

```sh
ulimit -Sn 65536
ACCOUNTS=5000000 BENCH_PROFILE=varied BENCH_LIVE=1 CONNECTIONS=50000 HOLD_SECONDS=60 \
  cargo test --locked --release --bin cosmos-edge lookup_benchmark -- --ignored --nocapture
```

Use `ACCOUNTS=10000 CONNECTIONS=500 HOLD_SECONDS=8` for a short run. The uniform and varied profiles contain no history. Select `BENCH_PROFILE=wallet` to include recent summaries. The TCP test needs one Linux loopback interface with the 127.0.0.0/8 range, file descriptor capacity in both processes and at least 14 GiB free disk after compilation for the varied profile alone. Reserve 40 GiB for that profile with `BENCH_CHECKPOINT=1`.

The [combined test on four vCPUs and 16 GB RAM](https://github.com/iqlusioninc/cosmos-indexer/actions/runs/51209055569/job/158170792017) loaded five million varied accounts and 125 million balances into a 10,425,212,928-byte database. It opened 50,000 TCP subscriptions in 26.34 s, held them for a minute and saw no unexpected closes. All 500 subscribers following the shared account received updates. During that minute the writer committed 600 frames of 100 balance changes each. The 28,377 complete local reads measured **13.656 µs p50 and 34.504 µs p99**. The 100 loopback HTTP syncs measured **3.91 ms p50 and 15.83 ms p99**. This test omits history, TLS and external transport.

A [repeat on a hosted runner](https://github.com/iqlusioninc/cosmos-indexer/actions/runs/51212526700/job/158182482197) added a direct I/O restore before opening streams. The checkpoint was 2,469,514,411 bytes. Restoring it locally took **26.99 s**, missing the 15-second target. All 50,000 connections survived and all 500 shared subscriptions received updates. With 1,000 balance changes per second, 27,744 full local reads took 16.27 µs p50 and 38.95 µs p99. The 100 loopback sync requests measured 10.59 ms p50 and **156.86 ms p99**. The HTTP tail varied substantially between the runs. The subscriber process and HTTP load generator shared a Node event loop.

The [repeat with an independent HTTP client](https://github.com/iqlusioninc/cosmos-indexer/actions/runs/51215404287/job/158192067160) retained all 50,000 streams through the 60 s hold and notified all 500 shared subscribers. The 28,405 local reads measured 14.25 µs p50 and 35.28 µs p99 under 1,000 mutations per second. The independent client measured 0.98 ms p50 and 2.44 ms p99 on 1,200 loopback requests. The client sharing the subscription loop measured 2.86 ms p50 and 14.52 ms p99 on 100 requests. The server completed all 1,300 sync handlers within 2 ms. Local restore of the same 2.47 GB checkpoint took **46.41 s**. Neither restore includes R2 or replay.

The [mixed load run](https://github.com/iqlusioninc/cosmos-indexer/actions/runs/51188682212/job/158101813135) opened 50,000 real TCP streams in 60.36 s. All were still open after a 30 s hold. Five hundred subscribed to the same changing demo account and all 500 saw a notification. During the hold the client timed 100 full portfolio POSTs at intervals of roughly 300 ms. Their round trips measured **3.53 ms p50** and **17.32 ms p99** on loopback. This exercises a shared hot account and mostly idle subscriptions. It excludes TLS, Cloudflare, intercontinental links and a large resident portfolio dataset.

After that load stopped, the same job measured five successive changes from the demo source timestamp to Chromium painting the new holding. Those took 21, 19, 17, 15 and 14 ms. This covers the synthetic producer, LMDB, SSE, a delta sync and the browser. It excludes consensus, an SDK sidecar and JetStream. In 25 offline reloads the cached portfolio reached the DOM in 19.5 ms p50 and 22.3 ms p95. First holding paint was **36 ms p50** and **44 ms p95**.

The [December 22 hosted core job](https://github.com/iqlusioninc/cosmos-indexer/actions/runs/51173200909/job/158048172223) ran the debug demo on a four-CPU Linux runner with 16,367,488 KiB of memory. It admitted 50,000 separate loopback TCP streams in 40.03 seconds. All stayed open through a further 30 seconds, with zero unexpected closes and a server peak RSS of 1,092,304 KiB. Each stream used a random synthetic key. This tests mostly idle connections. The five-million-account test ran separately.

In the same job one cached Chromium navigation populated the DOM in 25 ms and recorded first contentful paint at 40 ms. This missed the 10 ms goal. A [second run](https://github.com/iqlusioninc/cosmos-indexer/actions/runs/51174762702/job/158053577631) recorded 25 cached opens, with median DOM time of 20.4 ms and median FCP of 20 ms. At p95 these were 23 and 36 ms respectively. Chromium did not report an Element Timing entry for the holding. FCP can reflect page chrome. Neither metric proves that a populated holding was painted at that time.

A [third run](https://github.com/iqlusioninc/cosmos-indexer/actions/runs/51176534096/job/158059684105) instrumented the first nonempty asset row with Element Timing. All 25 offline Chromium reloads reported a paint. Navigation to IndexedDB open started at a median of 15 ms. Median cache read completion was 19.4 ms, populated DOM 20.7 ms, FCP 32 ms and first holding paint **40 ms**. P95 holding paint was 44 ms. This misses the target even on cache hits. These are headless page reloads on a shared host, separate from a user clicking the toolbar action. The 30.60 second connection ramp in the same job again retained all 50,000 streams for 30 seconds.

Run `target/release/cosmos-edge demo` with a sufficiently high file descriptor limit in an isolated environment. Build the extension first. Run the load client on loopback with its own matching descriptor limit.

```sh
ulimit -Sn 65536
CONNECTIONS=50000 HOLD_SECONDS=120 HOT_STREAMS=500 node tools/sse-load.mjs
```

The load tool distributes connections across local loopback addresses. When `HOT_STREAMS` is nonzero, that many subscriptions watch the demo's changing account. Each must receive an update during the hold. The tool also makes 100 full reads through the same client event loop. Check admission, unplanned closes, CPU, RSS, open descriptors and reactor latency during ramp and hold. This measures TCP without a public TLS proxy. Repeat behind the actual ingress under controlled load.

The [browser smoke test](../extension/tests/browser.mjs) starts a disposable demo and profile on port 8080. On a desktop or CI runner with Playwright and Chromium installed, run `cd extension && node tests/browser.mjs`. Record both the DOM marker and browser-reported first contentful paint. Paint of a logo or empty shell is insufficient evidence for a cached portfolio.

For a paired comparison, use [the sample configuration](../examples/compare.json) and two dedicated Chromium test profiles with identical public test accounts and chains. Use a locally installed, versioned reference build you are authorized to benchmark. Never copy personal profiles or funded keys. Configure CSS selectors that match the first **populated holding** in each extension. Confirm the selection visually for each version. The runner opens the given profiles, so keep both browsers closed before starting.

```sh
node extension/tests/compare.mjs target/compare.local.json > target/results.jsonl
```

Runs alternate browser order and include a newly started browser with a persisted account and a warm popup reopen. They do not measure onboarding or clearing a wallet. The runner records versions, region, first populated DOM time and FCP separately. A timeout invalidates the batch. Use at least 100 paired rounds per region for exploratory p99 and more for tail decisions. Repeat in the US, EU and APAC, documenting hardware, network, cache state, authentication and wallet versions. No reference-wallet speedup has been measured here.

## External transfer exercise

The [fresh Base → Injective sample](https://github.com/iqlusioninc/cosmos-indexer/actions/runs/51257302930/job/158330732874) matched a finalized Base burn, an Iris V2 message and a successful Injective transaction at height **197,227,370**. The monitor located the mint seven blocks behind the tip. Both bank store values and independent SDK query results at 197,227,369 and 197,227,370 agreed. Only the bank update changed the wallet balance, by exactly the mint net of fees. The reader showed one completed journey, and the separate receipt replay passed all six orders. Earlier attempts to query older heights hit pruned state. See [how to sample before pruning](operations.md#reconcile-a-direct-mint-with-the-injective-bank).

The [broker and client exercise](https://github.com/iqlusioninc/cosmos-indexer/actions/runs/51258069932/job/158333246125) first delivered a synthetic CCTP mint through four frames, one live stream and five syncs. Next it replayed a separate live Hub → Osmosis delivery for packet 5,049,162 through five blocks, one stream and four syncs. Both cold reopens matched the final balances. These examples do not establish a single live CCTP transfer with an onward IBC leg.

A [second run with both mainnet receipts](https://github.com/iqlusioninc/cosmos-indexer/actions/runs/51217566494/job/158199250478) replayed all six arrival orders of the finalized Base burn, Iris message and Injective mint. Each time, after closing and reopening the temporary LMDB reader, the depositor and recipient queries returned one completed transfer with the same ID. The audit checks both cold reads and incremental sync. Balance state is out of scope for this receipt-only check.

The [mainnet audit](https://github.com/iqlusioninc/cosmos-indexer/actions/runs/51214919033/job/158190435926) matched a finalized Base USDC burn, the V2 message from Iris and an [Injective mint at height 192,555,465](https://blockscout.injective.network/tx/0x7c4fcfa775779551731ddfc339aed5de995904daced4041f5e6b5c6318f65cb1). The source was domain 6, destination 29 and executed finality 2,000. The source receipt contained one matching burn. The message body, recipient, net amount and fee matched the destination logs. The [read-only auditor](operations.md#audit-a-historical-cctp-transfer) relied on public RPCs and Circle's API. The sample does not demonstrate an onward IBC hop.

The [loopback CCTP run](https://github.com/iqlusioninc/cosmos-indexer/actions/runs/51192039817/job/158113316301) checked the Base chain ID, decoded a finalized `DepositForBurn` log, restarted the listener and resumed from the next block. A synthetic Iris endpoint returned 404 and then a V2 message. A 101-unit burn with a one-unit fee matched a 100-unit Injective send and Osmosis credit. The reducer preserved the same journey ID through source acknowledgement. The test also exercised a MultiVM transfer log alongside a bank update. It used no funded account or real attestation. Reproduce it with `cargo test --locked --test origin finalized_source_to_cosmos -- --ignored` on a loopback-capable host.

## Replay seven days of synthetic blocks

Both seven-round runs committed 3,427,200 frames covering 604,800,000 balance mutations, 60,480,000 summaries and 10,080 IBC outcomes. All 3,500,000 chain-balance checks and 1,209,180 page checks passed in each run. The seven reader replacements each replayed 5,100 frames. The development host used four logical CPUs and temporary storage in memory. These recovery times apply only to the 10,000 synthetic wallets in this test.

| Layout | Elapsed | Final reader | Local restore and replay |
| --- | ---: | ---: | ---: |
| [Packed balances, layout 3](results/replay-v3.jsonl) | 8,121 s | 53.90 MB | 3.64–4.45 s |
| [Layout 2](results/replay-v2.jsonl) | 8,400 s | 99.65 MB | 3.75–4.51 s |

The packed run restarted from zero after the development session was interrupted. The linked file contains all seven consecutive rounds from the new run. Simulated block time does not measure seven days of service availability.

[The workload](../src/tests/accelerated.rs) advances chain timestamps in 600 ms steps. One synthetic chain produces a block every step and 24 others every ten steps. Each simulated second represents 1,000 bank mutations and 100 account summaries on average. IBC success, refund and timeout rotate once a minute. Balances, unsealed history and compressed page contents are checked against independently tracked expectations.

```sh
SIM_ROUNDS=7 SIM_SECONDS=86400 SIM_ACCOUNTS=10000 EDGE_CHECKPOINT_WORKERS=2 \
  taskset -c 0-3 cargo test --locked --release --bin cosmos-edge \
  accelerated_chain_time -- --ignored --nocapture
```

Each round reopens the origin with an unconfirmed frame, checks replay of the durable outbox, rejects duplicate input and tests reader refusal of gaps and duplicates. A second reader restores a compact checkpoint and replays the last 15 minutes of frames, or half of the round for short runs. The test checks every generated wallet on both readers, keeps the restored reader for the next round and removes verified archive pages. The JSON output reports cumulative counts and per-round recovery time. Select a scratch filesystem with `TMPDIR`. Storage speed strongly affects the time to complete millions of commits.

CI runs `SIM_ROUNDS=2 SIM_SECONDS=180 SIM_ACCOUNTS=500`. That covers 360,000 mutations, 36,000 summaries, 500 sealed pages, six IBC outcomes and two recovery cycles. The long run uses the same reducer, Protobuf encoding, LMDB transactions and checkpoint decoder. It omits consensus, sockets, JetStream and object storage. Use the separate wall-clock monitor below to measure an actual deployment.

## Network probes and fault injection

The [two-reader run](https://github.com/iqlusioninc/cosmos-indexer/actions/runs/51184717335/job/158088080485) saw a newer backup balance 6,686 ms after the primary heartbeat stopped. The next update arrived via the backup stream. Separately, all 50,000 TCP streams remained connected for a 30 s hold following a 61.70 s ramp, with a server peak RSS of 1,083,428 KiB. Median first holding paint on 25 offline Chromium reloads was 36 ms and p95 was 44 ms.

* With the debug binaries and extension built, run `node extension/tests/regions.mjs` from the repository root. It removes a reader's private heartbeats while keeping its HTTP socket up. It checks refusal of stale reads, measures when the SDK displays a newer backup balance and requires a further update through the backup SSE stream. This is a local client test. Repeat it with real geographic routing, TLS, a stalled connection and an ingress outage.
* Use a curl build with HTTP/3 and Zstandard support. Run `PROBE_REGION=fra PROBE_ORIGIN=https://edge.example.org PROBE_TOKEN_FILE=/run/secrets/probe node tools/probe.mjs` from each controlled probe location. Provide a **synthetic** `PROBE_KEY` and set `PROBE_SEQ` and `PROBE_DICT` for a warm-cursor trial. Omit the bearer and use `PROBE_ORIGIN=https://assets.example.org PROBE_HISTORY=$DIGEST` for a sealed page. The probe requires genuine HTTP/3, verifies responses and separates the first request.
* Run `python3 tools/broker_smoke.py` with the two debug builds, Jinja2, OpenSSL and `nats-server` on PATH. This uses a disposable three-member TLS cluster, simulates a stalled feed, stops the writer and the frame stream leader, then recovers a replica from an earlier signed checkpoint. [One hosted run](https://github.com/iqlusioninc/cosmos-indexer/actions/runs/51174762702/job/158053576909) returned to readiness at the next sequence in 115 ms after leader removal. This measures a local election. A public load balancer has separate detection and drain delays.
* Run `python3 tools/soak.py --chains 1,2,3` on a replica under controlled synthetic load. Specify **every** enabled chain for launch. The default duration is seven days. It checks availability, height progression, lag, heartbeat and agreement between counter deltas and sequence changes. Retain the daily audit results too. An interrupted or stale sample fails the run.

## Node and recovery tests

The [third public pass](https://github.com/iqlusioninc/cosmos-indexer/actions/runs/51224030782/job/158220773013) selected the busiest of 20 recent confirmed headers. It added event-selected checks on Osmosis, dYdX and Kava, plus funded holders on Noble and Axelar where those blocks were quiet. Combining [these results](results/networks-51224030782.jsonl) with the first two samples, **112 comparisons on 28 networks** agreed. Each network contributed two keys at two adjacent heights. The keys came from bank events on 26 networks and the first page of SDK denomination holders on two. The samples used a common RPC for the raw store read and SDK reference on each network.

The original 30 included two unsuccessful cases. Stride was unreachable in the last pass and the Sei block did not decode. In light of the [Stride shutdown plan](https://github.com/Stride-Labs/stride/releases/tag/v35.0.0) and [Sei IBC closure](https://docs.sei.io/learn/sip-03-migration), IDs 8 and 23 are now historical only. Their channels were removed. The reports preserve the original failures. Neither protocol change establishes the cause of the RPC failures.

The [second public sample](results/networks-51222135681.jsonl) retried 13 networks with [individual public RPC endpoints](../examples/public-sample.json). Six supplied 24 more matching bank comparisons. Across the two samples, **92 comparisons matched across 23 networks**. The second pass also had three blocks without bank activity, two HTTP errors, one invalid response and one unsuccessful replay. The [job log](https://github.com/iqlusioninc/cosmos-indexer/actions/runs/51222135681/job/158214517662) includes a separate unsuccessful packet search. These are small compatibility checks. They do not qualify an adapter for production.

A [public Hub sample](https://github.com/iqlusioninc/cosmos-indexer/actions/runs/51218750485/job/158203251276) covered four transactions in blocks 34,457,080 and 34,457,081. The [two-block audit](operations.md#replay-a-pair-of-committed-blocks) selected two of seven affected bank keys. All four height-matched wallet amounts agreed with SDK Balance queries over ABCI. This sample shares an RPC provider across both query paths.

A [public directory run](https://github.com/iqlusioninc/cosmos-indexer/actions/runs/51220051834/job/158207575332) replayed two blocks on 23 of 30 candidate networks. All 68 balance comparisons on 17 networks matched. Six had no bank events in the selected block, five returned HTTP errors and two failed at the transport layer. The [per-network results](results/networks-51220051834.jsonl) distinguish those outcomes. Event-selected keys may belong to modules. This checks wire and state compatibility on a tiny sample.

These results used disposable, one-validator networks on loopback. The [lab](../tools/chain_lab.py) exports state at height 4, takes a signed checkpoint, starts three TLS brokers, opens the wallet stream and transfers, delegates and unbonds. The larger test sends 105 bank multisends to 10,500 distinct recipients. It replaces the entire reader from the original checkpoint and replays the broker tail while blocks continue. The SDK then compares all 106 sender transaction hashes with the two sealed pages and the six-entry head. The restored reader's bank balances are compared to `AllBalances` at matching heights.

| Daemon and job | Bank matches | Heights sampled | Live commits ≤200 ms | Mean commit | SDK credit / delegate / unbond | Restore to ready |
| --- | ---: | --- | ---: | ---: | --- | ---: |
| [Gaia v29.2.1](https://github.com/iqlusioninc/cosmos-indexer/actions/runs/51204193072/job/158154459839) | 10,000 / 10,000 | 130–135 | 120 / 120 | 49 ms | 18 / 26 / 28 ms | 1.144 s |
| [Osmosis v33.0.0](https://github.com/iqlusioninc/cosmos-indexer/actions/runs/51204193072/job/158154460277) | 10,000 / 10,000 | 130–133 | 120 / 120 | 32 ms | 12 / 11 / 12 ms | 1.133 s |
| [dYdX v9.11.1](https://github.com/iqlusioninc/cosmos-indexer/actions/runs/51204193072/job/158154460413) | 10,000 / 10,000 | 129–133 | 120 / 120 | 31 ms | 31 / 17 / 17 ms | 1.131 s |
| [Injective v1.21.1](https://github.com/iqlusioninc/cosmos-indexer/actions/runs/51206339312/job/158161632639) | 10,000 / 10,000 | 131–135 | 118 / 118 | 64 ms | 16 / 19 / 22 ms | 1.134 s |

Gaia, Osmosis and dYdX used the streaming plugin. Injective used CometBFT with height-pinned KV reads and the upstream local network gas limit. Its one-token exchange deposit and withdrawal reached the SDK in 20 ms and 15 ms. The separate native and exchange holdings reconciled after the withdrawal. The Injective figures come from the linked rerun after the first attempt hit the default local per-transaction gas ceiling.

In the [single-request repeat](https://github.com/iqlusioninc/cosmos-indexer/actions/runs/51212526700), the wallet checks disallowed a separate dictionary request. All 40,000 sampled balances matched after recovery. Gaia, Osmosis and Injective stayed under 200 ms from observation to commit for 357 of 357 live frames. [dYdX](https://github.com/iqlusioninc/cosmos-indexer/actions/runs/51212526700/job/158182482136) met that threshold for 114 of 119 frames. Four took 200–300 ms and one took 300–500 ms. The earlier perfect sample did not repeat. The [Injective exercise](https://github.com/iqlusioninc/cosmos-indexer/actions/runs/51212526700/job/158182481622) also deployed a local ERC-20 contract, reconciled two mint logs against `balanceOf` and recovered one transaction for the two logs.

Commit timings cover live blocks after the initial three transactions, including empty blocks. Both clocks start when the source first observes a block. SDK timings end at the validated JavaScript update. The initial transfers and multisends are different workloads. These timings omit consensus, painting, WAN and R2. No sample encountered a query error. The audit covers active bank accounts, with separate assertions for staking, margin and history. The [unpacked Linux package](https://github.com/iqlusioninc/cosmos-indexer/actions/runs/51204682154/job/158156080305) independently passed the Gaia check with all 10,000 matches and a 1.13 s restore.

To reproduce, run `./lab gaia /absolute/path/to/gaiad --full-sample` from the Linux package or `python3 tools/chain_lab.py gaia /absolute/path/to/gaiad --full-sample` from a checkout with debug builds of the server, plugin and broker bridge. Use the [operator instructions](operations.md#node-setup) for the Osmosis and dYdX overlays. The workflow pins the versions and dependencies. The registry's mainnet profiles remain disabled.

## Cosmos SDK and IBC integration

In the [native messaging run](https://github.com/iqlusioninc/cosmos-indexer/actions/runs/51252330743/job/158314448344), Chromium called the optional local proof helper on two isolated Gaia networks. Each returned plan and unsigned transaction matched the independent CLI output. Disposable accounts signed the files saved by the extension. Receive, acknowledgement and timeout committed at heights 69, 84 and 103 on their respective chains. The wallet also rejected a modified amount and displayed the delivery and refund offline. This test used one browser profile on Linux.

The [local Gaia to Osmosis run](https://github.com/iqlusioninc/cosmos-indexer/actions/runs/51251129973/job/158310537454) used two distinct chain binaries with transaction indexing disabled. The wallet delivered seven test tokens once, acknowledged the delivery and recovered three tokens for a separate timeout. Independent replay found the send at Gaia height 58, receipt at Osmosis height 55 and acknowledgement at Gaia height 69. All six wallet checks passed across 14 blocks. The refund committed at Gaia height 87. Chromium verified the credited voucher and absence of a native balance, rejected a changed amount and reopened both outcomes offline.

The [mainnet packet replay through JetStream](https://github.com/iqlusioninc/cosmos-indexer/actions/runs/51250797413/job/158309442625) selected Cosmos Hub packet 5,049,152 on `channel-141`. It checked send height 34,459,222, Osmosis receipt 78,820,414 and Hub acknowledgement 34,459,225. After the six initial wallet checks, all six recorded blocks passed through three TLS brokers, a new origin and a new replica. One TypeScript wallet stream and four sync requests covered send, delivery, acknowledgement and a fresh reopen. Both final reads showed exactly one credit. This sampled the recipient's transferred denom. There was no live submission.

The [read-only Cosmos Hub to Osmosis audit](https://github.com/iqlusioninc/cosmos-indexer/actions/runs/51226273703/job/158228333868) located packet 5,048,984 on Hub `channel-141` from channel state. It replayed Hub heights 34,457,449–34,457,451 and Osmosis heights 78,809,152–78,809,153. All six wallet checks passed, including the exact recipient credit on Osmosis `channel-0`. This is one historical transfer sampled through public RPCs. No transaction was submitted. The [paired local test](https://github.com/iqlusioninc/cosmos-indexer/actions/runs/51226273703/job/158228333727) also found all three packet heights with transaction indexing disabled.

The [independent packet replay](https://github.com/iqlusioninc/cosmos-indexer/actions/runs/51221169138/job/158211314365) used two local Gaia networks. It read 13 committed blocks from the nodes, including send at source height 66, receipt at destination height 63 and acknowledgement at source height 76. The reader passed six sender and receiver checks and the recipient balance rose by exactly seven base units. The same browser test relayed a separate three-unit timeout and checked the refund. The replay accepts explicit heights even with transaction indexing disabled.

The [four-node run after enabling spool notifications](https://github.com/iqlusioninc/cosmos-indexer/actions/runs/51214919033) matched another 40,000 balances. From first observation to commit, 120/120 Gaia, 120/120 Osmosis, 119/120 dYdX and 115/117 Injective blocks landed within 200 ms. Average times were 25, 23, 35 and 59 ms respectively. These were independent local test networks.

In a [second Gaia test without the plugin](https://github.com/iqlusioninc/cosmos-indexer/actions/runs/51216035911/job/158194158805) the CometBFT and gRPC fallback recovered in 1.13 s. Its 10,000 checks against the node at heights 130–133 all matched. In a [separate downtime test](https://github.com/iqlusioninc/cosmos-indexer/actions/runs/51217096679/job/158197672829) a second validator missed blocks on purpose. Gaia slashed it at height 31. The recovered wallet decoded the 1% slash and agreed with the node on the remaining 990 STAKE. Only a disposable lab genesis uses this short downtime window.

The [browser proof run](https://github.com/iqlusioninc/cosmos-indexer/actions/runs/51214174911/job/158187956307) used the regular self-relay sequence and a second Gaia node as a light-client witness. A proof-enabled extension verified the credited voucher and the absence of a native balance at state height 65. It rejected a changed value under the original proof and restored the two transfers offline.

The [Chromium self-relay run](https://github.com/iqlusioninc/cosmos-indexer/actions/runs/51209859222/job/158173514989) used the MV3 popup with local test credentials and the two-network setup below. The browser exported packet references and reviewed three signed files from a disposable CLI signer. It simulated, broadcast and confirmed the receive, acknowledgement and timeout. The last step reloaded the wallet offline and checked the seven-token credit, three-token refund and both terminal transfer states.

The [two-network test](https://github.com/iqlusioninc/cosmos-indexer/actions/runs/51204193072/job/158154459839) ran Gaia v29.2.1 on four local nodes, including one peer witness for each chain. Hermes exited after setting up the channel. The wallet identified both ICS-20 packets through the indexer. The relay tool prepared proofs, and the test reviewed, simulated and broadcast the same signed transactions via the edge. The receive committed at destination height 50 and the acknowledgement at source height 63. Delivery credited the recipient exactly once with seven test tokens. A second packet expired. Its proof of non-receipt produced a refund of three test tokens at source height 80. [Run this test](relay.md#relay-between-running-gaia-networks).

The [December 22 SimApp run](https://github.com/iqlusioninc/cosmos-indexer/actions/runs/51181506256/job/158076932595) used ibc-go v8.8.0 with two local SDK apps. The self-relay planner recovered packet data from a send event, verified IAVL and multistore proofs and produced messages accepted by the SDK decoder. The apps committed a receive and acknowledgement for sequence 1, and a timeout for sequence 2. The test checked voucher credit, commitment removal and the sender's refund. Two ADR-038 plugins delivered 11 committed blocks. A separate LMDB reader matched both balances and packet outcomes.

A [follow-up test](https://github.com/iqlusioninc/cosmos-indexer/actions/runs/51183443017/job/158083614791) signed the three transactions using the SimApp accounts. The TypeScript SDK reviewed each signed body and fee, masked the signature during simulation and submitted through a loopback Rust edge. The local sentry required an exact match to the signed transaction and called the SDK's `CheckTx`. Every check passed. The ibc-go harness then committed each message using its own transaction builder. This separates admission from inclusion.

In the same job, 110 SDK bank multisends created 11,000 recipients. The auditor compared 10,000 distinct active addresses against the SDK's own gRPC bank service at height 111. All matched. A second replica with one deliberately modified amount reported 9,999 matches and one difference. Neither pass reported query errors. The two passes plus local setup took 8.23 seconds. The sample is synthetic, and the bank run covers a single SDK version. Reproduce both checks with [the simulation instructions](relay.md#test-against-two-local-chains).

## Release criteria

| Phase | Evidence still required for launch |
| --- | --- |
| 1. Replica | Repeat p99 below 1 ms, R2-to-ready below 15 s and 50,000 live connections on the intended 4 vCPU / 16 GiB machine |
| 2. Collection | Repeat the local node results on Hub, Osmosis and dYdX mainnet workloads. Measure consensus finality to commit below 200 ms and check 10,000 active accounts per chain at matched heights. |
| 3. Journeys | Observe a controlled Base → Injective → Osmosis or dYdX transfer with actual logs, Iris, IBC and bank state. Check deduplication and late events. |
| 4. Regions | Verify launch sync below 35 ms p50 and 60 ms p99, historical pages below 25 ms and end-to-end drain below 10 s with no stale reads. Target steady state of 20/50 ms. |
| 5. Wallet | Measure cached portfolio paint below 10 ms and finality to visible update within 150–300 ms. Establish any claimed 10–30× advantage with paired results. |
| 6. Expansion | Verify each adapter and upgrade, deploy 25+ networks, run a seven-day zero-gap soak and establish discrepancies below 0.001% with enough distinct observations. |

The edge source-to-commit histogram starts at an observed callback. It omits the upstream consensus path and browser rendering. A 10,000-account sample with zero mismatches cannot establish a population discrepancy rate below 0.001%. Report counts, failures, sampling method and confidence interval. Reprice the actual fleet using measured storage, retention, connection counts, egress, R2 operations and contracted Cloudflare features before scaling.
