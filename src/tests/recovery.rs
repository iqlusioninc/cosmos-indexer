//! Generate a reproducible fifteen-minute tail for varied and wallet checkpoints.
use super::*;
use std::fs::{File, create_dir};
use std::io::BufWriter;

const STEP: [u32; 34] = [
    4, 1, 2, 4, 3, 5, 6, 4, 7, 8, 4, 9, 10, 4, 11, 12, 13, 4, 14, 15, 4, 16, 17, 18, 4, 19, 20, 4,
    21, 22, 4, 23, 24, 25,
];
const FRAMES: u64 = 34 * 150;
const CHANGES: u64 = 900_000;

fn key(index: u128) -> Vec<u8> {
    blake3::hash(&index.to_be_bytes()).as_bytes()[..16].to_vec()
}

fn tail(count: u128, mut submit: impl FnMut(BlockFrame) -> Result<()>) -> Result<[u64; 25]> {
    ensure!((5000..=5_000_000).contains(&count));
    let initial = count.div_ceil(5000) as u64;
    let mut tips = [initial; 25];
    let mut expected = [0; 25];
    let mut position = 0_u128;
    for i in 0..FRAMES {
        let chain = STEP[i as usize % STEP.len()];
        let index = (chain - 1) as usize;
        tips[index] += 1;
        let seq = initial * 25 + i + 1;
        expected[index] = seq;
        let n = (i + 1) * CHANGES / FRAMES - i * CHANGES / FRAMES;
        let changes = (0..n)
            .map(|j| {
                // Account 0 is a witness for every block. Spread other writes
                // across the original hash keys, including cold addresses.
                let id = if j == 0 {
                    0
                } else {
                    let v = 1 + position % (count - 1);
                    position += 1;
                    v
                };
                ChainDelta {
                    addr_key: key(id),
                    chain_id: chain,
                    balances: vec![Balance {
                        denom_id: chain,
                        amount: u128::from(seq).to_be_bytes().to_vec(),
                    }],
                    ..Default::default()
                }
            })
            .collect();
        submit(BlockFrame {
            global_seq: seq,
            chain_id: chain,
            height: tips[index],
            time_ms: 1_800_000_000_000 + i * 900_000 / FRAMES,
            changes,
            ..Default::default()
        })?;
    }
    ensure!(position == u128::from(CHANGES - FRAMES));
    for (i, h) in tips.iter().enumerate() {
        ensure!(*h == initial + if i == 3 { 1500 } else { 150 });
    }
    Ok(expected)
}

pub(super) fn write(
    path: &Path,
    count: u128,
    file: &Path,
    index: &[u8],
    digest: &str,
) -> Result<()> {
    create_dir(path)?;
    std::fs::hard_link(file, path.join("copy.zst"))?;
    std::fs::write(path.join("copy.idx"), index)?;
    let mut out = BufWriter::new(File::create_new(path.join("tail.bin"))?);
    let expected = tail(count, |frame| {
        let payload = frame.encode_to_vec();
        out.write_all(&(payload.len() as u32).to_be_bytes())?;
        out.write_all(&payload)?;
        Ok(())
    })?;
    out.flush()?;
    let initial = count.div_ceil(5000) as u64 * 25;
    let description = serde_json::json!({
        "accounts":count,"snapshot_seq":initial,"sha256":digest,"frames":FRAMES,"mutations":CHANGES,
        "key":key(0),"amounts":expected
    });
    std::fs::write(
        path.join("recovery.json"),
        serde_json::to_vec_pretty(&description)?,
    )?;
    Ok(())
}

// Reconstruct the sorted account positions independently of the installed DB.
// Cover every head length, including empty and one transaction short of a seal.
fn history_sample(count: u128) -> Result<Vec<HistoryHead>> {
    ensure!((5000..=5_000_000).contains(&count));
    let mut keys: Vec<[u8; 16]> = (0..count)
        .map(|id| {
            blake3::hash(&id.to_be_bytes()).as_bytes()[..16]
                .try_into()
                .unwrap()
        })
        .collect();
    keys.sort_unstable();
    let mut seen = [false; 50];
    let mut sample = vec![];
    // Start with the wallet updated in every frame, then sample in hash
    // input order so the checks reach pages throughout the restored tree.
    for id in 0..5000_u128 {
        let raw = key(id);
        let rank = keys.binary_search_by(|k| k.as_slice().cmp(&raw)).unwrap();
        let address = &keys[rank];
        let n = usize::from(u16::from_be_bytes([address[14], address[15]])) % 50;
        if std::mem::replace(&mut seen[n], true) {
            continue;
        }
        let height = (rank / 5000 + 1) as u64;
        let mut expected = HistoryHead {
            addr_key: address.to_vec(),
            ..Default::default()
        };
        for i in 0..n {
            let mut hash = blake3::Hasher::new();
            hash.update(address).update(&(100 + i as u32).to_be_bytes());
            expected.entries.push(TxSummary {
                chain_id: 1,
                height,
                index: (rank % 5000 * 50 + i) as u32,
                tx_hash: hash.finalize().as_bytes().to_vec(),
                time_ms: 1_800_000_000_000 + height * 6000,
                kind: "transfer".into(),
                code: 0,
            });
        }
        sample.push(expected);
        if sample.len() == seen.len() {
            break;
        }
    }
    ensure!(sample.len() == seen.len(), "incomplete wallet fixture");
    Ok(sample)
}

fn check_heads(db: &Db, sample: &[HistoryHead], seq: u64) -> Result<()> {
    for expected in sample {
        let result = state::sync(
            db,
            &SyncRequest {
                addr_keys: vec![expected.addr_key.clone()],
                include_history: true,
                ..Default::default()
            },
        )?;
        ensure!(result.global_seq == seq);
        ensure!(
            result.history.as_slice() == std::slice::from_ref(expected),
            "history mismatch at {seq}"
        );
    }
    Ok(())
}

#[test]
#[ignore = "uses a retained benchmark checkpoint and writes 900,000 changes"]
fn local_recovery() -> Result<()> {
    use sha2::{Digest, Sha256};
    let dir = std::path::PathBuf::from(std::env::var("CHECKPOINT_DIR")?);
    let file = dir.join("copy.zst");
    let index = std::fs::read(dir.join("copy.idx"))?;
    let digest = std::env::var("CHECKPOINT_DIGEST")?;
    let count = std::env::var("ACCOUNTS")?.parse::<u128>()?;
    let seq = count.div_ceil(5000) as u64 * 25;
    let limit = std::env::var("EDGE_STARTUP_BATCH_FRAMES")
        .unwrap_or_else(|_| "1".into())
        .parse::<usize>()?;
    ensure!((1..=startup::FRAME_LIMIT).contains(&limit));
    let sample = match std::env::var("BENCH_PROFILE").as_deref() {
        Ok("wallet") => history_sample(count)?,
        Ok("varied") | Err(std::env::VarError::NotPresent) => vec![],
        _ => anyhow::bail!("use a wallet or varied checkpoint"),
    };
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("reader");
    let start = Instant::now();
    install_replica(&path, seq, |out| {
        checkpoint::stream(
            File::open(&file)?,
            &digest,
            &index[..],
            &hex::encode(Sha256::digest(&index)),
            out,
        )
    })?;
    let restore = start.elapsed();
    let db = Db::open(&path)?;
    check_heads(&db, &sample, seq)?;
    let mut apply = Duration::ZERO;
    let mut commits = 0_u64;
    let mut transactions = 0_u64;
    let mut batch = startup::Batch::new(seq);
    let expected = tail(count, |frame| {
        let data = frame.encode_to_vec();
        let time = Instant::now();
        if limit == 1 {
            state::apply(&db, BlockFrame::decode(&data[..])?)?;
            transactions += 1;
        } else {
            batch.push(frame.global_seq, &data)?;
            if batch.full() || batch.count() == limit || frame.global_seq == seq + FRAMES {
                let outcome = startup::install(&db, batch.bytes())?;
                ensure!(outcome.seq == frame.global_seq && outcome.frames == batch.count());
                batch = startup::Batch::new(outcome.seq);
                transactions += 1;
            }
        }
        apply += time.elapsed();
        commits += 1;
        if commits.is_multiple_of(500) {
            eprintln!("tail {commits}/{FRAMES} apply={apply:?}");
        }
        Ok(())
    })?;
    let result = state::sync(
        &db,
        &SyncRequest {
            addr_keys: vec![key(0)],
            ..Default::default()
        },
    )?;
    ensure!(result.chains.len() == 25 && result.global_seq == seq + FRAMES);
    let mut seen = [false; 25];
    for chain in result.chains {
        ensure!((1..=25).contains(&chain.chain_id));
        let index = (chain.chain_id - 1) as usize;
        ensure!(!std::mem::replace(&mut seen[index], true));
        ensure!(chain.balances.len() == 1 && chain.balances[0].denom_id == chain.chain_id);
        let amount = expected[index];
        ensure!(chain.balances[0].amount == u128::from(amount).to_be_bytes());
    }
    check_heads(&db, &sample, seq + FRAMES)?;
    println!(
        "verified {} history heads before and after replay",
        sample.len()
    );
    println!(
        "restore={restore:?} frames={commits} transactions={transactions} apply={apply:?} total={:?} bytes={}",
        start.elapsed(),
        db.file_bytes()?
    );
    Ok(())
}
