//! Read the previous UTC day's active-owner sample and compare distinct bank
//! balances at precisely the height observed in each local MVCC snapshot.
use anyhow::{Result, ensure};
use cosmos_edge::{
    audit::{self, Auditor, MAX_SAMPLE},
    db::Db,
    origin::registry::Registry,
    rpc::Node,
};
use futures_util::{StreamExt, stream};
use serde::Serialize;
use std::{collections::BTreeMap, env::var, path::PathBuf};

#[derive(Default, Serialize)]
struct Counts {
    chain_id: u32,
    day: u64,
    sampled: usize,
    matches: usize,
    differences: usize,
    errors: usize,
    first_height: Option<u64>,
    last_height: Option<u64>,
    passed: bool,
}

#[tokio::main]
async fn main() -> Result<()> {
    let registry = Registry::load(&PathBuf::from(var("INDEXER_REGISTRY")?))?;
    let nodes: BTreeMap<u32, String> =
        serde_json::from_slice(&std::fs::read(var("AUDIT_NODES")?)?)?;
    let dir = PathBuf::from(var("AUDIT_ACTIVE_DIR")?);
    let day = var("AUDIT_DAY").map_or_else(
        |_| Ok(chrono::Utc::now().timestamp_millis() as u64 / audit::DAY_MS - 1),
        |s| s.parse::<u64>(),
    )?;
    let min: usize = var("AUDIT_MINIMUM")
        .unwrap_or_else(|_| MAX_SAMPLE.to_string())
        .parse()?;
    let concurrency: usize = var("AUDIT_CONCURRENCY").unwrap_or("16".into()).parse()?;
    ensure!((1..=MAX_SAMPLE).contains(&min) && (1..=128).contains(&concurrency));
    let archive = PathBuf::from(var("EDGE_ARCHIVE")?);
    let path = PathBuf::from(var("EDGE_DB")?);
    ensure!(path.join("data.mdb").is_file() && !nodes.is_empty());
    let db = Db::open(&path)?;
    let mut auditor = Auditor {
        db: &db,
        archive: &archive,
        dictionary: None,
    };
    let mut success = true;
    for (id, url) in nodes {
        let chain = registry.chain(id)?;
        let node = Node::new(&url)?;
        let mut stats = Counts {
            chain_id: id,
            day,
            ..Default::default()
        };
        // Complete all chains even if one sampler was offline.
        let owners = match audit::load(&dir, chain, day) {
            Ok(owners) => owners,
            Err(_) => {
                stats.errors += 1;
                vec![]
            }
        };
        stats.sampled = owners.len();
        let mut queries = stream::iter(owners)
            .map(|owner| {
                // Release LMDB before beginning any network operation.
                let local = auditor.snapshot(chain, &owner);
                let node = &node;
                async move {
                    let (height, expected) = local?;
                    let bank = node.all_balances(owner, height).await?;
                    Ok::<_, anyhow::Error>((height, expected == bank))
                }
            })
            .buffer_unordered(concurrency);
        while let Some(result) = queries.next().await {
            match result {
                Err(_) => stats.errors += 1,
                Ok((h, equal)) => {
                    stats.first_height = Some(stats.first_height.unwrap_or(h).min(h));
                    stats.last_height = Some(stats.last_height.unwrap_or(h).max(h));
                    if equal {
                        stats.matches += 1
                    } else {
                        stats.differences += 1
                    }
                }
            }
        }
        stats.passed = stats.errors == 0 && stats.matches == stats.sampled && stats.matches >= min;
        println!("{}", serde_json::to_string(&stats)?);
        success &= stats.passed;
    }
    ensure!(success, "bank parity audit failed or incomplete");
    Ok(())
}
