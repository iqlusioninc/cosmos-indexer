//! Durable private spool. WebSockets are latency hints. Recovery always polls
//! the authoritative finalized height and resumes after the last fsynced file.
pub mod comet;
pub mod external;
use crate::{
    archive,
    origin::{Block, ContractBalance, Input, events, registry::Chain},
    rpc::{self, Node},
};
use anyhow::{Context, Result, ensure};
use futures_util::{StreamExt, TryStreamExt};
use serde_json::{Value, json};
use std::{
    io::Write,
    path::{Path, PathBuf},
    time::Duration,
};

pub struct Spool {
    root: PathBuf,
}
impl Spool {
    pub fn open(root: &Path) -> Result<Self> {
        std::fs::create_dir_all(root)?;
        Ok(Self { root: root.into() })
    }
    pub fn cursor(&self, source: &str, default: u64) -> Result<u64> {
        ensure!(!source.is_empty() && default > 0, "invalid source cursor");
        let identity = self.root.join(".source");
        ensure!(
            identity.exists() || !self.root.join(".next").exists(),
            "unidentified source cursor, verify the spool before resuming"
        );
        archive::immutable(&identity, source.as_bytes()).context("spool source mismatch")?;
        match std::fs::read_to_string(self.root.join(".next")) {
            Ok(v) => {
                let next = v.parse()?;
                ensure!(next > 0, "invalid source height");
                Ok(next)
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(default),
            Err(e) => Err(e.into()),
        }
    }
    pub fn persist(&self, number: u64, items: &[Input]) -> Result<()> {
        for (i, input) in items.iter().enumerate() {
            let file = self.root.join(format!("{number:020}-{i:06}.json"));
            archive::immutable(&file, &serde_json::to_vec(input)?)?;
        }
        let mut tmp = tempfile::NamedTempFile::new_in(&self.root)?;
        write!(tmp, "{}", number.checked_add(1).context("height overflow")?)?;
        tmp.as_file().sync_all()?;
        tmp.persist(self.root.join(".next"))?;
        std::fs::File::open(&self.root)?.sync_all()?;
        Ok(())
    }
}

#[cfg(test)]
#[test]
fn cursor_cannot_move_between_networks() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let spool = Spool::open(dir.path())?;
    assert_eq!(spool.cursor("evm:8453", 317)?, 317);
    spool.persist(317, &[])?;
    assert_eq!(spool.cursor("evm:8453", 101)?, 318);
    assert!(spool.cursor("evm:1", 317).is_err());
    std::fs::remove_file(dir.path().join(".source"))?;
    assert!(spool.cursor("solana:mainnet", 1).is_err());
    Ok(())
}

pub async fn json_rpc(
    client: &reqwest::Client,
    url: &str,
    method: &str,
    params: Value,
) -> Result<Value> {
    rpc::checked_url(url)?;
    let response = client
        .post(url)
        .json(&json!({"jsonrpc":"2.0","id":1,"method":method,"params":params}))
        .send()
        .await
        .map_err(reqwest::Error::without_url)?
        .error_for_status()
        .map_err(reqwest::Error::without_url)?;
    let body: Value = response.json().await.map_err(reqwest::Error::without_url)?;
    ensure!(body.get("error").is_none(), "RPC {method} failed");
    body.get("result").cloned().context("RPC omitted result")
}

pub async fn enrich(
    chain: &Chain,
    b: &mut Block,
    grpc: Option<&Node>,
    evm: Option<&str>,
) -> Result<()> {
    let pending = events::contract_reads(chain, b)?;
    if pending.is_empty() {
        return Ok(());
    }
    let http = rpc::http()?;
    let height = b.height;
    let mut result: Vec<ContractBalance> = futures_util::stream::iter(pending)
        .map(|(contract, owner)| {
            let http = http.clone();
            async move {
                let denom = &chain.contracts[&contract];
                let amount = if denom.starts_with("erc20:") {
                    let address = hex::encode(chain.raw(&owner)?);
                    ensure!(address.len() == 40 && contract.len() == 42);
                    let data = format!("0x70a08231{address:0>64}");
                    let result = json_rpc(
                        &http,
                        evm.context("missing EVM endpoint")?,
                        "eth_call",
                        json!([{"to":contract,"data":data},format!("0x{height:x}")]),
                    )
                    .await?;
                    let hex = result
                        .as_str()
                        .context("eth_call result")?
                        .strip_prefix("0x")
                        .context("hex result")?;
                    ensure!(hex.len() == 64, "unexpected balanceOf result");
                    num_bigint::BigUint::from_bytes_be(&hex::decode(hex)?).to_string()
                } else {
                    grpc.context("missing Wasm endpoint")?
                        .cw20(contract.clone(), owner.clone(), height)
                        .await?
                };
                Ok::<_, anyhow::Error>(ContractBalance {
                    contract,
                    owner,
                    amount,
                    height,
                })
            }
        })
        .buffer_unordered(16)
        .try_collect()
        .await?;
    result.sort_by(|a, b| (&a.contract, &a.owner).cmp(&(&b.contract, &b.owner)));
    b.contracts = result;
    Ok(())
}

/// Signal each new head; the consumer uses a timer too, so a disconnected
/// WebSocket cannot permanently stall a chain. No addresses in subscriptions.
pub fn hints(url: String, params: Value) -> Result<tokio::sync::mpsc::Receiver<()>> {
    use futures_util::SinkExt;
    use tokio_tungstenite::{connect_async, tungstenite::Message};
    ensure!(matches!(rpc::checked_url(&url)?.scheme(), "ws" | "wss"));
    let (sender, receiver) = tokio::sync::mpsc::channel(1);
    tokio::spawn(async move {
        while !sender.is_closed() {
            if let Ok(Ok((mut ws, _))) =
                tokio::time::timeout(Duration::from_secs(8), connect_async(&url)).await
                && ws
                    .send(Message::Text(params.to_string().into()))
                    .await
                    .is_ok()
            {
                while let Ok(Some(Ok(msg))) =
                    tokio::time::timeout(Duration::from_secs(60), ws.next()).await
                {
                    if msg.is_close() || sender.is_closed() {
                        break;
                    }
                    if msg.is_text() {
                        let _ = sender.try_send(());
                    }
                }
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    });
    Ok(receiver)
}
