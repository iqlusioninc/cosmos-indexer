//! Generate a reproducible fifteen-minute tail for the varied checkpoint.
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

#[test]
#[ignore = "uses a retained varied checkpoint and writes 900,000 changes"]
fn local_recovery() -> Result<()> {
    use sha2::{Digest, Sha256};
    let dir = std::path::PathBuf::from(std::env::var("CHECKPOINT_DIR")?);
    let file = dir.join("copy.zst");
    let index = std::fs::read(dir.join("copy.idx"))?;
    let digest = std::env::var("CHECKPOINT_DIGEST")?;
    let count = std::env::var("ACCOUNTS")?.parse::<u128>()?;
    let seq = count.div_ceil(5000) as u64 * 25;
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
    let mut apply = Duration::ZERO;
    let mut commits = 0_u64;
    let expected = tail(count, |frame| {
        let data = frame.encode_to_vec();
        let time = Instant::now();
        state::apply(&db, BlockFrame::decode(&data[..])?)?;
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
    for chain in result.chains {
        let amount = expected[(chain.chain_id - 1) as usize];
        ensure!(chain.balances[0].amount == u128::from(amount).to_be_bytes());
    }
    println!(
        "restore={restore:?} frames={commits} apply={apply:?} total={:?} bytes={}",
        start.elapsed(),
        db.file_bytes()?
    );
    Ok(())
}
