//! Accelerated, deterministic chain time. Uses the real origin, private
//! outbox, wire format, replica, archive and checkpoints. Does not exercise
//! consensus, network transport, real token balances or wall-clock uptime.
use super::*;
use cosmos_edge::{
    origin::{
        Attr, Block, Event as ChainEvent, Execution, Input, Kv, Origin,
        registry::{Chain, Registry},
    },
    replication,
};
use sha2::{Digest, Sha256};
use std::{fs, path::PathBuf};

const NETWORKS: usize = 25;
const FAST: usize = NETWORKS - 1;
const TICK_MS: u64 = 600;
const EPOCH: u64 = 1_700_000_000_000;

fn registry() -> Registry {
    let mut chains = Vec::new();
    let mut entries = Vec::new();
    for i in 0..NETWORKS {
        let id = 1001 + i as u32;
        let mut chain = Chain {
            id,
            network: format!("synthetic-{id}"),
            hrp: "simulation".into(),
            coin_type: 118,
            bond: "utest".into(),
            adapter: "adr038".into(),
            enabled: true,
            ..Default::default()
        };
        if i < 2 {
            chain
                .channels
                .insert(format!("transfer/channel-{}", i + 1), 2003 - id);
        }
        chains.push(chain);
        entries.push(DenomMeta {
            chain_id: id,
            denom_id: i as u32 + 1,
            raw_denom: "utest".into(),
            symbol: "TEST".into(),
            decimals: 6,
            lifecycle: "ACTIVE".into(),
            ..Default::default()
        });
    }
    Registry {
        chains,
        dictionary: DenomDictionary {
            version: 1,
            entries,
        },
    }
}

struct Wallet {
    label: String,
    bank_key: String,
    amounts: [u128; NETWORKS],
    history: HistoryHead,
}
impl Wallet {
    fn new(i: u64, chain: &Chain) -> Result<Self> {
        let raw = Sha256::digest(i.to_be_bytes());
        let raw = &raw[..20];
        Ok(Self {
            label: chain.label(raw)?,
            bank_key: hex::encode([&[2u8, 20][..], raw, b"utest"].concat()),
            amounts: [0; NETWORKS],
            history: HistoryHead {
                addr_key: state::address(118, raw)?,
                ..Default::default()
            },
        })
    }
    fn check(&self, db: &Db, seq: u64) -> Result<()> {
        let q = SyncRequest {
            addr_keys: vec![self.history.addr_key.clone()],
            include_history: true,
            include_journeys: true,
            ..Default::default()
        };
        let view = state::sync(db, &q)?;
        ensure!(
            view.global_seq == seq && view.active_journeys.is_empty(),
            "unexpected cursor or outstanding journey"
        );
        ensure!(
            view.history.len() == 1 && view.history[0] == self.history,
            "history mismatch at {seq}"
        );
        let mut actual = [0u128; NETWORKS];
        for c in view.chains {
            let i = (c.chain_id - 1001) as usize;
            ensure!(i < NETWORKS && c.addr_key == self.history.addr_key && c.balances.len() == 1);
            ensure!(c.balances[0].denom_id == i as u32 + 1 && actual[i] == 0);
            actual[i] = u128::from_be_bytes(c.balances[0].amount[..].try_into()?);
        }
        ensure!(actual == self.amounts, "balance mismatch at {seq}");
        Ok(())
    }
}

#[derive(Default)]
struct Work {
    mutations: u64,
    summaries: u64,
    frame_bytes: u64,
    pages: u64,
    page_bytes: u64,
    journeys: u64,
    expected_pages: Vec<(String, Vec<u8>)>,
}

fn attribute(k: &str, v: &str) -> Attr {
    Attr {
        key: k.into(),
        value: v.into(),
    }
}

// One packet per simulated minute, alternating success, refund and timeout.
// The source and recipient share one canonical key.
fn packet(i: usize, h: u64, label: &str) -> (Vec<ChainEvent>, Option<&'static str>) {
    let sequence = (h - 1) / 10 + 1;
    let transfer =
        serde_json::json!({"sender":label,"receiver":label,"denom":"utest","amount":"7"})
            .to_string();
    let ack = if sequence % 3 == 2 {
        r#"{"error":"synthetic rejection"}"#
    } else {
        r#"{"result":"AQ=="}"#
    };
    let event = |kind: &str| ChainEvent {
        kind: kind.into(),
        attributes: vec![
            attribute("packet_src_port", "transfer"),
            attribute("packet_src_channel", "channel-1"),
            attribute("packet_dst_channel", "channel-2"),
            attribute("packet_sequence", &sequence.to_string()),
            attribute("packet_data", &transfer),
            attribute("packet_ack", ack),
        ],
    };
    match (i, h % 10, sequence % 3) {
        (0, 1, _) => (vec![event("send_packet")], Some("IBC_IN_FLIGHT")),
        (1, 1, 1) => (
            vec![event("recv_packet"), event("write_acknowledgement")],
            Some("COMPLETED"),
        ),
        (1, 1, 2) => (
            vec![event("recv_packet"), event("write_acknowledgement")],
            Some("AWAITING_REFUND"),
        ),
        (0, 2, 0) => (vec![event("timeout_packet")], Some("TIMED_OUT")),
        (0, 2, 1) => (vec![event("acknowledge_packet")], Some("COMPLETED")),
        (0, 2, 2) => (vec![event("acknowledge_packet")], Some("REFUNDED")),
        _ => (vec![], None),
    }
}

impl Work {
    fn block(
        &mut self,
        wallets: &mut [Wallet],
        i: usize,
        tick: u64,
        chain: &Chain,
    ) -> (Block, Option<&'static str>) {
        let height = if i == FAST { tick } else { tick / 10 };
        let count = if i == FAST { 24 } else { 240 };
        let time_ms = EPOCH + tick * TICK_MS;
        let hash =
            Sha256::digest([chain.id.to_be_bytes().as_slice(), &height.to_be_bytes()].concat());
        let mut b = Block {
            chain_id: chain.id,
            network: chain.network.clone(),
            height,
            time_ms,
            hash: hex::encode(hash),
            ..Default::default()
        };
        let mut stage = None;
        for j in 0..count {
            let index = ((height as usize - 1) * count + 37 * i + j) % wallets.len();
            let wallet = &mut wallets[index];
            let amount = if (height + index as u64 + chain.id as u64).is_multiple_of(113) {
                0
            } else {
                (u128::from(height) << 64) + ((i as u128) << 40) + (index as u128 + 1)
            };
            wallet.amounts[i] = amount;
            b.changes.push(Kv {
                store: "bank".into(),
                key: wallet.bank_key.clone(),
                delete: amount == 0,
                value: if amount == 0 {
                    String::new()
                } else {
                    hex::encode(amount.to_string())
                },
            });
            self.mutations += 1;
        }
        // Precisely 100 account summaries per simulated second. The fast
        // network alternates two and three per block to cover the remainder.
        let tx_count = if i == FAST {
            if tick % 10 < 4 { 3 } else { 2 }
        } else {
            24
        };
        for n in 0..tx_count {
            let ibc_slot = n == 0 && i < 2 && matches!(height % 10, 1 | 2);
            let idx = if ibc_slot {
                (height - 1) / 10
            } else {
                self.summaries
            };
            let wallet = &mut wallets[idx as usize % wallets.len()];
            let mut events = vec![ChainEvent {
                kind: "transfer".into(),
                attributes: vec![attribute("recipient", &wallet.label)],
            }];
            if ibc_slot {
                let (more, status) = packet(i, height, &wallet.label);
                events.extend(more);
                stage = status;
                if i == 0 && height % 10 == 2 {
                    self.journeys += 1;
                }
            }
            let tx_hash = Sha256::digest([hash.as_slice(), &[n]].concat());
            b.executions.push(Execution {
                hash: hex::encode(tx_hash),
                events,
                code: 0,
            });
            // Build expected balances and history directly from inputs. No
            // projected data or database reads are used to derive either.
            let head = &mut wallet.history;
            head.entries.push(TxSummary {
                chain_id: chain.id,
                height,
                index: n.into(),
                tx_hash: tx_hash.to_vec(),
                time_ms,
                kind: "transaction".into(),
                code: 0,
            });
            if head.entries.len() == 50 {
                let raw = HistoryBucket {
                    number: head.sealed,
                    entries: std::mem::take(&mut head.entries),
                    previous_bucket: std::mem::take(&mut head.latest_bucket),
                }
                .encode_to_vec();
                head.sealed += 1;
                head.latest_bucket = Sha256::digest(&raw).to_vec();
                self.expected_pages
                    .push((format!("{}.pb.zst", hex::encode(&head.latest_bucket)), raw));
            }
            self.summaries += 1;
        }
        (b, stage)
    }

    fn drain(&mut self, path: &Path) -> Result<()> {
        for (name, raw) in self.expected_pages.drain(..) {
            let page = path.join("history").join(name);
            let packed = fs::read(&page)?;
            ensure!(
                zstd::decode_all(&packed[..])? == raw,
                "history data or predecessor mismatch"
            );
            self.pages += 1;
            self.page_bytes += packed.len() as u64;
            // Remove only the test's own verified output in its private TempDir.
            fs::remove_file(page)?;
        }
        Ok(())
    }
}
struct Cut {
    path: PathBuf,
    digest: String,
    seq: u64,
    index: Vec<u8>,
    tail: Vec<Vec<u8>>,
}

impl Cut {
    fn take(root: &Path, db: &Db) -> Result<Self> {
        let path = root.join("restore.zst");
        let (seq, digest, index) = checkpoint_file(db, &path)?;
        Ok(Self {
            path,
            digest,
            seq,
            index,
            tail: Vec::new(),
        })
    }
    fn recover(self, root: &Path, last: u64) -> Result<Db> {
        let dest = root.join(format!("recovered-{last}"));
        let idx = hex::encode(Sha256::digest(&self.index));
        install_replica(&dest, self.seq, |target| {
            checkpoint::stream(
                fs::File::open(&self.path)?,
                &self.digest,
                &self.index[..],
                &idx,
                target,
            )
        })?;
        let recovered = Db::open(&dest)?;
        let start = replication::resume(self.seq, self.seq + 1, last)?;
        ensure!(
            start + self.tail.len() as u64 == last + 1,
            "lost replay records"
        );
        for raw in self.tail {
            state::apply(&recovered, BlockFrame::decode(&raw[..])?)?;
        }
        fs::remove_file(self.path)?;
        Ok(recovered)
    }
}

fn exercise(rounds: u64, seconds: u64, accounts: usize) -> Result<()> {
    ensure!(
        (1..=7).contains(&rounds) && seconds.is_multiple_of(60) && (60..=86400).contains(&seconds)
    );
    ensure!((240..=100_000).contains(&accounts));
    let start = Instant::now();
    let workspace = tempfile::tempdir()?;
    let root = workspace.path();
    let registry = registry();
    let mut wallets = (0..accounts)
        .map(|i| Wallet::new(i as u64, &registry.chains[0]))
        .collect::<Result<Vec<_>>>()?;
    let writer_path = root.join("origin");
    let archive = root.join("archive");
    let open = || Origin::open(&writer_path, registry.clone(), archive.clone());
    let mut writer = open()?;
    let mut reader_path = root.join("edge");
    let mut db = Db::open(&reader_path)?;
    let mut workload = Work::default();
    let mut cursor = 0;
    let mut seq = 0;
    let ticks = seconds * 1000 / TICK_MS;
    let mut checked = 0;
    let mut last_report = Instant::now();
    for round in 0..rounds {
        let mut cut = None;
        for k in 1..=ticks {
            let tick = ticks * round + k;
            for (i, chain) in registry.chains.iter().enumerate() {
                if i != FAST && !tick.is_multiple_of(10) {
                    continue;
                }
                let (block, stage) = workload.block(&mut wallets, i, tick, chain);
                let crash = k == ticks && i == FAST;
                let duplicate = crash.then(|| block.clone());
                cursor += 1;
                let mut frame = writer
                    .prepare(cursor, Input::Block(block))?
                    .ok_or_else(|| anyhow::anyhow!("skipped input"))?;
                seq += 1;
                ensure!(frame.global_seq == seq, "output gap");
                ensure!(
                    frame.journeys.len() == usize::from(stage.is_some())
                        && frame.journeys.first().map(|j| j.stage.as_str()) == stage,
                    "unexpected journey at {seq}"
                );
                if crash {
                    drop(writer);
                    writer = open()?;
                    let pending = writer
                        .pending()?
                        .ok_or_else(|| anyhow::anyhow!("lost outbox"))?;
                    ensure!(pending == frame && writer.source_seq()? == cursor);
                    frame = pending;
                }
                let bytes = replication::stamp(seq, &frame.encode_to_vec())?;
                workload.frame_bytes += bytes.len() as u64;
                if crash {
                    let mut gap = frame.clone();
                    gap.global_seq += 1;
                    ensure!(state::apply(&db, gap).is_err(), "accepted a sequence gap");
                }
                state::apply(&db, BlockFrame::decode(&bytes[..])?)?;
                if let Some(Cut { tail, .. }) = &mut cut {
                    tail.push(bytes);
                }
                writer.confirm(seq)?;
                if let Some(again) = duplicate {
                    cursor += 1;
                    ensure!(
                        writer.prepare(cursor, Input::Block(again))?.is_none(),
                        "duplicate input produced a frame"
                    );
                    ensure!(
                        state::apply(&db, frame).is_err(),
                        "reader accepted duplicate"
                    );
                }
                workload.drain(&archive)?;
            }
            // At most 15 minutes of simulated tail in memory. On short
            // smoke runs use a checkpoint half way through the round.
            if k == ticks - (ticks / 2).min(1500) {
                cut = Some(Cut::take(root, &db)?);
            }
            if tick.is_multiple_of(100) && last_report.elapsed().as_secs() >= 60 {
                println!(
                    "simulated_s={} frames={} pages={} elapsed_s={:.1}",
                    tick * TICK_MS / 1000,
                    seq,
                    workload.pages,
                    start.elapsed().as_secs_f64()
                );
                last_report = Instant::now();
            }
        }
        let recover = Instant::now();
        let cut = cut.unwrap();
        let tail_len = cut.tail.len();
        let next = cut.recover(root, seq)?;
        let recovery_s = recover.elapsed().as_secs_f64();
        for reader in [&db, &next] {
            for wallet in &wallets {
                wallet.check(reader, seq)?;
                checked += 1;
            }
            let tx = reader.begin(false)?;
            let tips = state::tips(&tx)?;
            ensure!(
                tips.len() == NETWORKS
                    && tips.iter().all(|t| t.height
                        == (round + 1) * ticks / if t.chain_id == 1025 { 1 } else { 10 }),
                "tip mismatch"
            );
        }
        drop(db);
        fs::remove_dir_all(&reader_path)?;
        reader_path = root.join(format!("recovered-{seq}"));
        db = next;
        let represented = (round + 1) * seconds;
        ensure!(
            workload.mutations == represented * 1000 && workload.summaries == represented * 100
        );
        ensure!(workload.journeys == represented / 60 && writer.source_seq()? == cursor);
        ensure!(
            workload.pages * 50
                + wallets
                    .iter()
                    .map(|w| w.history.entries.len() as u64)
                    .sum::<u64>()
                == workload.summaries
        );
        ensure!(seq == represented / 6 * 34 && seq == db.begin(false)?.number(b"seq")?);
        println!(
            "{}",
            serde_json::json!({
                "simulated_seconds":represented,"round":round+1,"elapsed_seconds":start.elapsed().as_secs_f64(),"frames":seq,
                "bank_mutations":workload.mutations,"summaries":workload.summaries,"ibc_outcomes":workload.journeys,
                "account_checks":checked,"chain_balance_checks":checked*NETWORKS,"verified_pages":workload.pages,
                "tail_frames":tail_len,"restore_and_replay_seconds":recovery_s,
                "mean_page_bytes_per_tx":workload.page_bytes as f64/(workload.pages.max(1)*50) as f64,
                "frame_kB_per_simulated_second":workload.frame_bytes as f64/(represented*1000) as f64,
                "origin_bytes":fs::metadata(writer_path.join("data.mdb"))?.len(),"edge_bytes":db.file_bytes()?
            })
        );
    }
    Ok(())
}

#[test]
#[ignore = "accelerated workload, set SIM_ROUNDS=1 SIM_SECONDS=180 for a smoke run"]
fn accelerated_chain_time() -> Result<()> {
    let param = |name: &str, default: u64| -> Result<u64> {
        Ok(match std::env::var(name) {
            Ok(v) => v.parse()?,
            Err(std::env::VarError::NotPresent) => default,
            Err(e) => return Err(e.into()),
        })
    };
    exercise(
        param("SIM_ROUNDS", 7)?,
        param("SIM_SECONDS", 86400)?,
        param("SIM_ACCOUNTS", 10000)?.try_into()?,
    )
}
