//! Find one recent, committed USDC mint. Logs are only candidates. The
//! receipt, emitting contract, canonical block and Iris message are checked
//! separately by the same path as a user-supplied transaction hash.
use super::*;

pub(super) struct Candidate {
    pub tx: String,
    pub height: u64,
    pub domain: u32,
    pub nonce: String,
}

pub(super) fn select(rows: &Value, from: u64, to: u64, domain: u32) -> Result<Option<Candidate>> {
    let mut best = None;
    for row in rows.as_array().context("missing EVM log list")? {
        let event: Log = serde_json::from_value(row.clone())?;
        let Some(mint) = cctp::mint(&event)? else {
            continue;
        };
        if mint.domain != domain {
            continue;
        }
        let height = hex_u64(&row["blockNumber"])?;
        ensure!((from..=to).contains(&height), "log outside requested range");
        let index = hex_u64(&row["logIndex"])?;
        let key = (height, index);
        let item = Candidate {
            tx: hash(&event.transaction_hash)?,
            height,
            domain,
            nonce: mint.nonce,
        };
        if best.as_ref().is_none_or(|(previous, _)| *previous < key) {
            best = Some((key, item));
        }
    }
    Ok(best.map(|(_, candidate)| candidate))
}

pub(super) async fn find(http: &Client, evm: &str, domain: u32, watch: bool) -> Result<Candidate> {
    ensure!(matches!(domain, 0 | 3 | 5 | 6), "unsupported source domain");
    let network = json_rpc(http, evm, "eth_chainId", json!([])).await?;
    ensure!(hex_u64(&network)? == 1776, "expected Injective mainnet");
    let tip = hex_u64(&json_rpc(http, evm, "eth_blockNumber", json!([])).await?)?;
    if watch {
        return tokio::time::timeout(Duration::from_secs(1200), follow(http, evm, tip, domain))
            .await
            .context("no matching mint in 20 minutes")?;
    }
    let mut to = tip.checked_sub(5).context("no confirmed blocks")?;
    // Bound the cost of an opt-in audit on shared RPCs, even on quiet days.
    for page in 0..4 {
        let from = to.saturating_sub(999);
        if page > 0 {
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        let rows = query(http, evm, from, to).await?;
        if let Some(candidate) = select(&rows, from, to, domain)? {
            eprintln!(
                "Found domain {domain} mint at {} ({} blocks behind the EVM tip)",
                candidate.height,
                tip - candidate.height
            );
            return Ok(candidate);
        }
        if from == 0 {
            break;
        }
        to = from - 1;
    }
    anyhow::bail!("no recent USDC mint from domain {domain} in up to 4,000 blocks")
}

async fn query(http: &Client, evm: &str, from: u64, to: u64) -> Result<Value> {
    ensure!(from <= to && to - from < 1000, "invalid EVM log window");
    let rows = json_rpc(
        http,
        evm,
        "eth_getLogs",
        json!([{
            "fromBlock":format!("0x{from:x}"), "toBlock":format!("0x{to:x}"),
            "address":cctp::TRANSMITTER, "topics":[cctp::topic(cctp::RECEIVE_EVENT)]
        }]),
    )
    .await
    .with_context(|| format!("Injective logs from {from} to {to}"))?;

    Ok(rows)
}

// Capture a fresh observation while H-1 remains available at pruned
// providers. A notification only wakes the scanner. It cannot select a
// receipt or advance the checked block window on its own.
async fn follow(http: &Client, evm: &str, tip: u64, domain: u32) -> Result<Candidate> {
    let ws = std::env::var("EVM_WS").unwrap_or_default();
    let mut wake = Wake::new(
        &ws,
        json!({"id":1,"jsonrpc":"2.0","method":"eth_subscribe",
        "params":["logs",{"address":cctp::TRANSMITTER,"topics":[cctp::topic(cctp::RECEIVE_EVENT)]}]}),
        12,
    )?;
    let mut next = tip.saturating_sub(24);
    let mut head = tip;
    eprintln!("Watching Injective from {next} for one mint from domain {domain}");
    for _ in 0..120 {
        let to = head.saturating_sub(5);
        if next <= to {
            let rows = query(http, evm, next, to).await?;
            if let Some(found) = select(&rows, next, to, domain)? {
                eprintln!(
                    "Selected mint at {} ({} blocks behind tip)",
                    found.height,
                    head - found.height
                );
                return Ok(found);
            }
            next = to + 1;
        }
        wake.wait().await;
        head = hex_u64(&json_rpc(http, evm, "eth_blockNumber", json!([])).await?)?;
    }
    anyhow::bail!("no matching mint before the audit request limit")
}
