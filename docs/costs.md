# Operating budget

For a 25-chain launch, allow **$3,320 a month**, or about **$39,900 a year** at that run rate. Reusing compatible, already-funded nodes cuts the incremental bill to about **$760 a month**. Start with the Hub, Osmosis, dYdX and Injective to measure the most expensive workloads before buying the rest of the fleet.

These are monthly USD planning estimates using public rates checked on December 22, 2026 and a forward R2 storage rate. They are sensitive to node sizing, location, traffic and contract terms. The low and high columns represent different usage and hardware assumptions.

| Scenario | Lean | Base | High |
| --- | ---: | ---: | ---: |
| Four chains, four regions | $1,074 | $1,537 | $3,767 |
| 25 chains, four regions | $2,544 | $3,322 | $6,917 |
| 25 chains, six regions, 250K monthly users | $2,669 | $3,426 | $7,061 |
| 25 chains, 5M wallets with recent history | $2,834 | $3,652 | $7,316 |
| Same launch using existing nodes | $510 | $762 | $2,621 |
| 25 chains with redundant hosts in four regions | $4,482 | $5,753 | $11,143 |
| All 30 candidates, four regions | $2,894 | $3,747 | $7,667 |
| 30 chains, eight regions, two readers each | $3,675 | $4,523 | $8,509 |
| 30 chains, ten regions, larger hosts and a spare writer | $5,920 | $8,121 | $12,665 |

The fleet scenario includes a Business plan and higher request volumes. It still has a single writer. The profiles in [cost-model.js](cost-model.js) keep assumptions for chain traffic and wallet traffic separate. The pilot deliberately keeps the four-region public infrastructure and the same traffic budget as launch.

The redundant scenario budgets **50 chain hosts, eight readers, three brokers and two origin hosts**. Only one writer runs at any time. The spare requires fencing, restoration and replay. These prices cover the hardware, with the same RPC and operations allowances as launch. A second active writer would require changes to sequencing and recovery. The base launch annualizes to **$39,864** and the redundant option to **$69,036**. The optional setup field is a one-time multiple of the monthly cost of new chain, broker and origin hosts.

## How usage affects the bill

The default is 30 opens per monthly active user. Each open lasts 30 seconds with an initial sync and two subsequent refreshes. The reader sends an estimated 2 decimal kB per sync including overhead, 1 kB for opening the stream and 100 bytes for each notification or two-second keepalive. This budgets 8.7 kB per open, conservatively counting a keepalive even when data could replace it. Traffic is averaged over 30 days.

| Scenario | Monthly users | Readers | Average open streams | Average syncs/s | Reader GB/month | Monthly USD per 1,000 users |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `launch` | 50,000 | 4 | 17 | 1.74 | 13.05 | $66.44 |
| `growth` | 250,000 | 6 | 87 | 8.68 | 65.25 | $13.70 |
| `fleet` | 2,000,000 | 16 | 694 | 69.44 | 522 | $2.26 |
| `large` | 10,000,000 | 20 | 3,472 | 347.22 | 2,610 | $0.81 |

At the same wallet traffic, archive growth depends on chain activity and how many accounts a transaction touches. Indexing costs continue even when the wallet has no users. Server count, RPC load, DNS queries and R2 Class B requests are explicit inputs. Adjust those along with user counts. The calculator estimates reader overage under even load. For uneven regions, check billed transfer per machine and add uncovered amounts to extra transit. Long-lived side panels and exchange activity can materially increase usage. At 50,000 continuously idle streams, 100-byte messages every two seconds alone would send 6.48 TB per month.

The `large` scenario is a sensitivity test. It uses 20 readers at $147 each, two origin hosts at $300 each and a 17.2 GB checkpoint, twice the dense workload by assumption. It allows for 150 million DNS queries and 100 million R2 Class B requests. It consumes the [20-endpoint non-Enterprise limit](https://developers.cloudflare.com/load-balancing/reference/limitations/) and uploads about 49.55 TB per month before off-site backups. A $5/TB writer overage rate beyond 20 TB would add about $148 per month. Benchmark actual disk growth and working sets, especially the [64 GiB default LMDB map](operations.md#database-capacity) and private writer state, before treating it as a deployment size. Neither the 10M-user workload nor these host sizes have been load tested together.

## Adjust the estimate

Open [costs.html](costs.html) from the checkout. The browser calculator makes no network calls. You can also print the scenarios, get the detailed launch budget, use a local JSON file for overrides, or export an all-in-one file.

```sh
node tools/cost.mjs
node tools/cost.mjs launch base
node tools/cost.mjs dense base
node tools/cost.mjs growth base
node tools/cost.mjs large base
printf '%s\n' '{"reuseStandard":10,"reuseBusy":1,"reuseInjective":1,"setupMonths":0.5}' > rates.local.json
node tools/cost.mjs launch base rates.local.json
node tools/cost.mjs --html /tmp/cosmos-indexer-costs.html
```

The example credits 10 standard nodes, one Osmosis or dYdX node and one Injective node. It leaves 14 new chain hosts, taking the base launch to $2,127 per month plus $861 in setup. Credit only nodes with sufficient spare capacity. If adding indexing to an existing fleet increases bandwidth or disks, include that incremental cost.

## Calibrate from a running replica

Collect a representative window from **one** caught-up reader on its loopback interface. Every replica receives the same block stream. Adding counters across the fleet would multiply chain activity by the reader count. Replace the example chain IDs with the complete enabled set. Use a new output file.

```sh
python3 tools/sample_budget.py --chains 1,2,3,4 --duration 900 > observed.local.json
node tools/cost.mjs pilot base observed.local.json
# Apply private provider quotes first, then the measured values
node tools/cost.mjs pilot base rates.local.json observed.local.json
```

The [sampler](../tools/sample_budget.py) checks readiness every five seconds. A counter reset, restart, discontinuity, stale block or a selected chain failing to advance rejects the window. It records aggregate Protobuf frame kB/s and the number of indexed account summaries per second. It reports observation counts, local file size and average sync body bytes on stderr. The JSON on stdout contains only calculator inputs. No wallet profile or request body is needed.

* Below 50 summaries, the program preserves your previous summary rate. Use `--min-summaries` to adjust the minimum. Exclude historical replays and initial imports.
* Use `--sync-overhead-bytes N` to add an observed transport allowance to average body size. Only windows with at least 100 successful syncs override `syncKB` by default. Vary `--min-syncs` if needed. Use a reader representative of production traffic.
* Pass `--history DIR` with an offline sample of sealed pages for compressed bytes per summary. The tool inspects file sizes of up to 1,000 pages. A live upload spool can contain only the slowest pages.
* Pass `--manifest FILE --key PUBLIC_PEM --stream EPOCH` with the latest signed private checkpoint manifest. The tool checks its Ed25519 signature, epoch, age and sequence before using its size. No R2 credentials or signing key are needed.

Review several windows, including busy hours and quiet periods. Monthly user counts, sessions, regional distribution, RPC metering and provider invoices still need independent inputs. The file-to-map ratio on the [Grafana dashboard](../deploy/monitoring/dashboard.json) includes reusable pages. Investigate an 80% warning with LMDB free-page and filesystem checks before changing capacity.

## What the $3,322 buys

| Line | Monthly | Base assumption |
| --- | ---: | --- |
| Pruned node hosts | $2,560 | 22 standard at $85, Osmosis and dYdX at $147 each, two Injective at $198 each |
| Broker cluster and origin | $357 | Three $70 JetStream servers and one $147 writer, also running the archive and snapshot jobs |
| Regional readers | $100 | Four $25 VPS instances with local NVMe and included transit |
| External listeners and RPC | $158 | Four $8.50 hosts, 150 million EVM compute units and a $49 Solana plan |
| Public ingress and access tokens | $56.50 | $25 Pro, $26.50 load balancing with geographic steering and DNS, $5 Workers |
| R2 | $30.53 | $8.03 storage at month 12 and $22.50 in Class A operations |
| Operations allowance | $60 | Metrics, logs and off-host backups |
| Operator-paid transaction fees | $0 | Users sign and pay gas on the chain where each message executes |

**Node sizing drives the bill.** Each $25 change in the standard host rate changes the total by $550. Adding a second reader in each of the four regions costs about $120 including load balancing. A second set of the 24 non-Injective nodes would add $2,164. A standby writer adds at least $147 before storage, replication and fencing. Existing-node savings assume sufficient memory, disk, network, historical state and permission to run the required ingestion adapter. Use separate non-signing hosts for workloads that could interfere with validators.

**Self-relay has two cost owners.** The service pays for RPC and proof queries. Users normally pay their own transaction fees. Client updates, receives, acknowledgements and timeouts can require separate transactions on different chains. Sponsoring 20,000 transactions at an illustrative $0.05 per transaction adds $1,000 per month. This is a sensitivity input only. The software does not keep a funded operator wallet.

## Usage assumptions and checks

* **Storage.** With 100 account summaries per second and 50 compressed bytes each, history grows by 12.96 GB every 30 days. A transaction affecting multiple accounts creates multiple summaries. Pages of 50 produce 5.184 million immutable PUTs per month at steady state. After 12 months, 155.52 GB of history and 192 compressed checkpoints at 1.5 GB each total 443.52 GB. The model prices that end-of-year footprint for a full month.
* **Retention.** Publishing every 15 minutes writes 4.32 TB of checkpoints per month. The estimate assumes two days retained. Without expiration, the monthly storage bill grows by roughly $80 every 30 days. Apply the [private checkpoint rule](../deploy/cloudflare/retention.tf) on a dedicated bucket and allow for delayed deletion. Checkpoint uploads start with 8 MiB parts plus start, completion, the frame index and the latest pointer. For larger files the [transfer library](https://github.com/boto/s3transfer/blob/0.19.5/s3transfer/utils.py) doubles part size to stay within the [10,000-part limit](https://developers.cloudflare.com/r2/platform/limits/). Including 3,000 metadata writes gives 5.71 million Class A operations. One million Class B operations fit inside the free tier. The model assumes the account's free allowances are available.
* **Networking.** A 100 kB/s frame feed copied to four readers sends 1,037 GB per month before TLS overhead. Each reader adds 259 GB. The estimate assumes bundled bandwidth and excludes separate inter-zone charges. Measure the raw observation stream, quorum replication, peer traffic, uploads, recovery, SSE keepalives and HTTP responses independently. Enter uncovered charges as extra transit.
* **Demand.** Launch uses 1.5 million wallet sessions, two Worker calls per session at 3 CPU-ms each and 2 million metered DNS queries. The eight-region fleet uses 60 million sessions, 30 million DNS queries and 20 million Class B operations. Sync and SSE bypass the issuer Worker. Size RPC from actual log volume, polling, retry and backfill rates. Solana transaction lookups can exhaust a small plan.
* **Excluded.** Engineering and on-call time, tax, setup fees, dedicated validator sentries, archive nodes, enterprise support, failover contracts, additional RPC throughput and premium analytics are outside the estimate. If all dedicated hosts charged a month's setup fee, budget another $2,917 upfront. The default 60-second health monitor cannot establish a ten-second regional failover SLO. Faster monitoring may require add-ons or an enterprise quote.

## Check upload and recovery capacity

The [five-million-wallet benchmark](benchmarks.md) with recent activity measured a **22.67 GB** replica file and **8.60 GB** compressed checkpoint. For that synthetic workload use `dense`. It assumes the same session traffic as launch, $85 per reader with at least 32 GB RAM, and $198 for a larger writer. Allow more memory for active compaction, staking data, margin accounts, operating system caches and traffic. The hardware amounts are planning allowances. Reprice them in the target regions and test the selected instance sizes.

| 5M wallets | 15-minute checkpoints | 30-minute checkpoints |
| --- | ---: | ---: |
| Monthly checkpoint uploads | 24.77 TB | 12.38 TB |
| Two days of checkpoint storage | 1,651 GB | 826 GB |
| R2 total including history | $69.24 | $44.98 |
| Total monthly cost before any upload overage | $3,651.74 | $3,627.48 |

Reusing the chain hosts drops the 15-minute case to **$1,092 per month**. Using the redundant host counts raises it to **$6,374 per month**. A single checkpoint download takes at least 68.8 s at 1 Gbit/s or 22.9 s at 3 Gbit/s. Local restore alone took 32.34 s with the original streaming format and 21.61 s with four workers and a seekable file. The signed streaming restore took 15.89 s using a local object store. It can overlap decompression with downloads. Remote transfer and replay still need testing. Carry spare serving capacity for failover and price full rebuilds separately from rerouting.

Use `checkpointMinutes` to match the publisher timer. At 15 minutes a 1.5 GB checkpoint costs 4.32 TB of writer uploads every 30 days plus 12.96 GB of new history. The calculator estimates this traffic separately from broker fan-out. Its illustrative 20 TB included allowance applies only to the publisher. Set `writerIncludedTB` and `overagePerTB` from the host contract. A zero overage rate excludes those charges. Include other metered traffic, such as cross-region replication or off-site backups, in `extraTransit`.

At 1 Gbit/s the 1.5 GB download needs at least 12 seconds. This leaves only three seconds for verification, disk writes and replay to meet a 15-second target. A 30-minute timer halves uploads and retained checkpoint bytes but adds about 90 MB to a full interval of replay at 100 kB/s. An outage or slow publication can add more. Measure complete cold starts on the chosen links. Keep a warm regional spare for short failover deadlines.

## Check the RPC allowance

The EVM budget covers 150 million compute units. Without WebSockets, the three listeners can make about 1.944 million finalized-head calls every 30 days at four-second intervals. At [20 units per head and 60 per log query](https://www.alchemy.com/docs/reference/compute-unit-costs), that is 38.88 million units for heads and up to 116.64 million for one log request after every head. A smaller fraction of polls usually finds new finalized heights. Backfills, retries and WebSocket wake-ups add calls. At the listed $0.50 per million, 155.52 million costs $77.76.

Metered WebSocket events can be a bigger variable. At 0.04 units per byte, 10 GB of events adds 400 million units, taking a 150 million unit month from $75 to $262.50. Use the actual total in `alchemyMillions`. The provider may send logs for every destination before the listener filters to Injective. Omit `SOURCE_WS` for polling-only operation on external chains with expensive subscriptions. The Solana poller checks the finalized slot and signature list about 864,000 times each per month at three-second intervals, plus additional pages and a transaction fetch per relevant successful signature. Check credits before enabling long backfills.

## Public rates behind the inputs

* [OVHcloud US VPS](https://us.ovhcloud.com/vps/), [Rise](https://eco.us.ovhcloud.com/rise/) and [Advance](https://us.ovhcloud.com/bare-metal/advance/) anchor the hardware allowances. The standard $85 rate is a blend. Availability, RAID capacity, location and installation fees vary. Check [Osmosis node requirements](https://docs.osmosis.zone/overview/validate/joining-mainnet/) and benchmark each chain on its intended hardware.
* [Cloudflare plans](https://www.cloudflare.com/plans/) and [application services](https://www.cloudflare.com/plans/application-services/) give monthly plan and load balancer rates. The model allows $5 for two origins, $5 per additional origin, $10 for geographic steering and $0.50 per additional half million DNS requests after the first 500,000. Check the billed origin count and monitor options for the deployed tunnels.
* [Workers Paid](https://developers.cloudflare.com/workers/platform/pricing/) starts at $5 including 10 million requests and 30 million CPU-ms. [R2 Standard](https://developers.cloudflare.com/r2/pricing/) uses the announced $0.0185/GB-month for new subscriptions from January 1, 2027. If eligible for $0.015, set `r2GB` accordingly. The model rounds billed R2 units up after free allowances and uses $4.50 and $0.36 per million Class A and B operations respectively. [Lifecycle expiration](https://developers.cloudflare.com/r2/buckets/object-lifecycles/) runs asynchronously.
* [Alchemy PAYG](https://support.alchemy.com/articles/2300474614-understanding-alchemy-s-pay-as-you-go-billing-model) uses $0.50 per million compute units through 300 million and $0.45 thereafter. [Helius](https://www.helius.dev/pricing) supplies the $49 and $499 Solana reference tiers. Neither quota has been validated against a live listener here.
