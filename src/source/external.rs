//! Finalized-log polling with WebSocket wake-ups. No transfer is emitted from
//! an unconfirmed subscription notification. Pending burns survive a restart.
use super::*;
use crate::origin::{
    cctp::{self, Burn, Log, SOL_MESSENGER},
    correlation::{BurnId, Signal},
};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

const SOL_USDC: &str = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v";
const SOL_GENESIS: &str = "5eykt4UsFv8P8NJdTREpY1vzqKqZKvdpKuc147dw2N9d";
const IRIS: &str = "https://iris-api.circle.com/v2/messages";

/// Connections to a metered provider can omit WS entirely. Notifications
/// accelerate polling but never replace a finalized scan or advance a cursor.
struct Wake {
    events: Option<tokio::sync::mpsc::Receiver<()>>,
    period: Duration,
}
impl Wake {
    fn new(ws: &str, subscription: Value, seconds: u64) -> Result<Self> {
        Ok(Self {
            events: if ws.is_empty() {
                None
            } else {
                Some(hints(ws.into(), subscription)?)
            },
            period: Duration::from_secs(seconds),
        })
    }
    async fn wait(&mut self) {
        if let Some(rx) = &mut self.events {
            let start = tokio::time::Instant::now();
            match tokio::time::timeout(self.period, rx.recv()).await {
                Ok(Some(())) => tokio::time::sleep_until(start + Duration::from_secs(1)).await,
                Ok(None) => {
                    self.events = None;
                    tokio::time::sleep(self.period).await;
                }
                Err(_) => {}
            }
        } else {
            tokio::time::sleep(self.period).await;
        }
    }
}

fn hex_u64(value: &Value) -> Result<u64> {
    Ok(u64::from_str_radix(
        value
            .as_str()
            .context("quantity")?
            .strip_prefix("0x")
            .context("hex quantity")?,
        16,
    )?)
}

fn enqueue(spool: &Spool, number: u64, burns: Vec<Burn>) -> Result<()> {
    let mut grouped = BTreeMap::<String, Vec<Burn>>::new();
    for b in burns {
        grouped.entry(b.id.tx.clone()).or_default().push(b);
    }
    let mut inputs = vec![];
    for (_, mut burns) in grouped {
        burns.sort_by_key(|b| b.id.index);
        let signals = burns.iter().map(Burn::signal).collect::<Result<Vec<_>>>()?;
        // This private retry file never goes to the CDN.
        let data = serde_json::to_vec(&burns)?;
        let pending = spool
            .root
            .join("pending")
            .join(format!("{}.json", blake3::hash(&data).to_hex()));
        archive::immutable(&pending, &data)?;
        inputs.push(Input::External {
            time_ms: chrono::Utc::now().timestamp_millis().try_into()?,
            signals,
        });
    }
    // Retrying after a crash must reuse the original timestamp and message.
    for (i, input) in inputs.iter_mut().enumerate() {
        let file = spool.root.join(format!("{number:020}-{i:06}.json"));
        if file.exists() {
            let old: Input = serde_json::from_slice(&std::fs::read(file)?)?;
            ensure!(
                old.message_id()? == input.message_id()?,
                "external source changed"
            );
            *input = old;
        }
    }
    spool.persist(number, &inputs)
}

fn finalized_burns(
    domain: u32,
    token: &str,
    from: u64,
    to: u64,
    result: Value,
) -> Result<Vec<Burn>> {
    #[derive(serde::Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Finalized {
        block_number: Value,
        #[serde(flatten)]
        log: Log,
    }
    let mut positions = std::collections::BTreeSet::new();
    let mut burns = Vec::new();
    for event in serde_json::from_value::<Vec<Finalized>>(result)? {
        let block = hex_u64(&event.block_number)?;
        ensure!(
            (from..=to).contains(&block) && !event.log.removed,
            "inconsistent finalized log range"
        );
        if let Some(b) = cctp::burn(domain, &event.log, token)? {
            ensure!(
                positions.insert((block, b.id.index)),
                "duplicate finalized log position"
            );
            burns.push(b);
        }
    }
    Ok(burns)
}

pub async fn evm(domain: u32, spool: &Spool, start: u64, url: &str, ws: &str) -> Result<()> {
    let (network, token) = match domain {
        0 => (1, "0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48"),
        3 => (42161, "0xaf88d065e77c8cC2239327C5EDb3A432268e5831"),
        6 => (8453, "0x833589fCD6eDb6E08f4c7C32D4f71b54bdA02913"),
        _ => anyhow::bail!("unsupported CCTP source"),
    };
    let http = rpc::http()?;
    ensure!(
        hex_u64(&json_rpc(&http, url, "eth_chainId", json!([])).await?)? == network,
        "wrong EVM chain"
    );
    let topic = cctp::topic(cctp::BURN_EVENT);
    let mut wake = Wake::new(
        ws,
        json!({"id":1,"jsonrpc":"2.0","method":"eth_subscribe",
        "params":["logs",{"address":cctp::MESSENGER,"topics":[topic]}]}),
        4,
    )?;
    let mut from = spool.cursor(&format!("evm:{network}"), start)?;
    loop {
        let head = json_rpc(
            &http,
            url,
            "eth_getBlockByNumber",
            json!(["finalized", false]),
        )
        .await?;
        let tip = hex_u64(&head["number"])?;
        while from <= tip {
            let to = from.saturating_add(99).min(tip);
            let result = json_rpc(
                &http,
                url,
                "eth_getLogs",
                json!([{"address":cctp::MESSENGER,"topics":[topic],
                "fromBlock":format!("0x{from:x}"),"toBlock":format!("0x{to:x}")}]),
            )
            .await?;
            let burns = finalized_burns(domain, token, from, to, result)?;
            enqueue(spool, to, burns)?;
            from = to + 1;
        }
        wake.wait().await;
    }
}

fn sol_burn(tx: &str, index: u32, event: &[u8]) -> Result<Option<Burn>> {
    // Anchor emit_cpi! prefixes an event discriminator with an instruction tag.
    if event.len() < 16
        || event[..8] != [0xe4, 0x45, 0xa5, 0x2e, 0x51, 0xcb, 0x9a, 0x1d]
        || event[8..16] != Sha256::digest(b"event:DepositForBurn")[..8]
    {
        return Ok(None);
    }
    let body = &event[16..];
    ensure!(body.len() >= 188, "truncated DepositForBurn");
    if body[..32] != bs58::decode(SOL_USDC).into_vec()? || body[104..108] != cctp::HUB.to_le_bytes()
    {
        return Ok(None);
    }
    ensure!(cctp::evm_address(&body[108..140])? == cctp::unhex(cctp::MESSENGER)?);
    let size = u32::from_le_bytes(body[184..188].try_into()?) as usize;
    ensure!(body.len() == 188 + size && size <= 65536);
    Ok(Some(Burn {
        id: BurnId {
            domain: 5,
            tx: tx.into(),
            index,
        },
        token: body[..32].to_vec(),
        amount: u64::from_le_bytes(body[32..40].try_into()?).to_string(),
        depositor: body[40..72].to_vec(),
        recipient: cctp::recipient_word(&body[72..104])?,
        caller: body[140..172].to_vec(),
        max_fee: u64::from_le_bytes(body[172..180].try_into()?).to_string(),
        finality: u32::from_le_bytes(body[180..184].try_into()?),
        hook: body[188..].to_vec(),
    }))
}

fn sol_transaction(tx: &str, receipt: &Value) -> Result<Vec<Burn>> {
    ensure!(
        receipt["transaction"]["signatures"][0] == tx && receipt["meta"]["err"].is_null(),
        "unexpected Solana transaction"
    );
    let mut keys = receipt["transaction"]["message"]["accountKeys"]
        .as_array()
        .context("Solana keys")?
        .clone();
    for k in ["writable", "readonly"] {
        if let Some(more) = receipt["meta"]["loadedAddresses"][k].as_array() {
            keys.extend(more.iter().cloned());
        }
    }
    let mut burns = vec![];
    let groups = receipt["meta"]["innerInstructions"]
        .as_array()
        .context("Solana provider omitted inner instructions")?;
    for (index, instruction) in groups
        .iter()
        .flat_map(|g| g["instructions"].as_array().into_iter().flatten())
        .enumerate()
    {
        let program = instruction["programIdIndex"]
            .as_u64()
            .context("missing program index")? as usize;
        if keys.get(program).and_then(Value::as_str) != Some(SOL_MESSENGER) {
            continue;
        }
        let bytes =
            bs58::decode(instruction["data"].as_str().context("missing CPI")?).into_vec()?;
        if let Some(b) = sol_burn(tx, index.try_into()?, &bytes)? {
            burns.push(b);
        }
    }
    Ok(burns)
}

pub async fn solana(spool: &Spool, start: u64, url: &str, ws: &str) -> Result<()> {
    let http = rpc::http()?;
    ensure!(
        json_rpc(&http, url, "getGenesisHash", json!([])).await? == SOL_GENESIS,
        "wrong Solana cluster"
    );
    let mut wake = Wake::new(
        ws,
        json!({"jsonrpc":"2.0","id":1,"method":"logsSubscribe",
        "params":[{"mentions":[SOL_MESSENGER]},{"commitment":"finalized"}]}),
        3,
    )?;
    let mut from = spool.cursor(&format!("solana:{SOL_GENESIS}"), start)?;
    let first = json_rpc(&http, url, "getFirstAvailableBlock", json!([]))
        .await?
        .as_u64()
        .context("missing Solana retention floor")?;
    ensure!(
        first <= from,
        "Solana provider pruned the requested start slot"
    );
    loop {
        let tip = json_rpc(&http, url, "getSlot", json!([{"commitment":"finalized"}]))
            .await?
            .as_u64()
            .context("slot")?;
        if tip >= from {
            let mut params = json!({"limit":1000,"commitment":"finalized","minContextSlot":tip});
            let mut burns = vec![];
            'pages: loop {
                let batch = json_rpc(
                    &http,
                    url,
                    "getSignaturesForAddress",
                    json!([SOL_MESSENGER, params]),
                )
                .await?;
                let batch = batch.as_array().context("invalid signatures")?;
                for row in batch {
                    let slot = row["slot"].as_u64().context("signature slot")?;
                    if slot < from {
                        break 'pages;
                    }
                    if slot > tip || !row["err"].is_null() {
                        continue;
                    }
                    let signature = row["signature"].as_str().context("missing signature")?;
                    let receipt=json_rpc(&http,url,"getTransaction",json!([signature,{"encoding":"json","commitment":"finalized","maxSupportedTransactionVersion":0}])).await?;
                    ensure!(
                        receipt["slot"].as_u64() == Some(slot),
                        "unexpected Solana transaction slot"
                    );
                    burns.extend(sol_transaction(signature, &receipt)?);
                }
                if batch.len() < 1000 {
                    break;
                }
                let last = &batch.last().unwrap()["signature"];
                ensure!(
                    last.is_string() && params["before"] != *last,
                    "signature pagination stalled"
                );
                params["before"] = last.clone();
            }
            enqueue(spool, tip, burns)?;
            from = tip + 1;
        }
        wake.wait().await;
    }
}

/// Repeated identical burns in one transaction cannot be uniquely matched by
/// content. Leave them pending rather than inventing an order for the nonces.
pub fn match_iris(burns: &[Burn], data: &Value) -> Result<Option<Vec<Signal>>> {
    let messages = data["messages"].as_array().context("missing messages")?;
    let mut signals = vec![];
    let mut seen = std::collections::BTreeSet::new();
    for burn in burns {
        let mut found = None;
        for row in messages {
            if row["status"] != "complete" {
                continue;
            }
            let Some(attestation) = row["attestation"].as_str() else {
                continue;
            };
            if !attestation.starts_with("0x") || cctp::unhex(attestation)?.is_empty() {
                continue;
            }
            let bytes = cctp::unhex(
                row["message"]
                    .as_str()
                    .context("missing attested message")?,
            )?;
            if let Ok(Some(Signal::Attestation { nonce, .. })) = burn.attested(&bytes) {
                if found.is_some() || !seen.insert(nonce.clone()) {
                    return Ok(None);
                }
                found = Some(Signal::Attestation {
                    burn: burn.id.clone(),
                    nonce,
                });
            }
        }
        let Some(s) = found else { return Ok(None) };
        signals.push(s);
    }
    Ok(Some(signals))
}

pub async fn iris(spool: &Spool) -> Result<()> {
    iris_at(spool, IRIS).await
}

/// Poll a trusted Iris v2 messages endpoint. The CLI uses Circle's endpoint.
pub async fn iris_at(spool: &Spool, endpoint: &str) -> Result<()> {
    let url = rpc::checked_url(endpoint)?;
    ensure!(matches!(url.scheme(), "http" | "https") && url.query().is_none());
    let base = endpoint.trim_end_matches('/');
    let http = rpc::http()?;
    let dir = spool.root.join("pending");
    std::fs::create_dir_all(&dir)?;
    loop {
        for entry in std::fs::read_dir(&dir)? {
            let path = entry?.path();
            if path.extension().is_none_or(|e| e != "json") {
                continue;
            }
            let burns: Vec<Burn> = serde_json::from_slice(&std::fs::read(&path)?)?;
            let burn = burns.first().context("empty burn group")?;
            burn.id.id()?;
            tokio::time::sleep(Duration::from_millis(100)).await;
            let result = http
                .get(format!("{base}/{}", burn.id.domain))
                .query(&[("transactionHash", &burn.id.tx)])
                .send()
                .await
                .map_err(reqwest::Error::without_url)?;
            match result.status().as_u16() {
                404 => continue,
                429 => {
                    tokio::time::sleep(Duration::from_secs(305)).await;
                    break;
                }
                200 => {}
                _ => anyhow::bail!("Iris HTTP {}", result.status()),
            }
            if let Some(signals) = match_iris(
                &burns,
                &result.json().await.map_err(reqwest::Error::without_url)?,
            )? {
                let pending = Input::External {
                    signals,
                    time_ms: chrono::Utc::now().timestamp_millis().try_into()?,
                };
                let target = spool
                    .root
                    .join(format!("iris-{}.json", pending.message_id()?));
                if !target.exists() {
                    archive::immutable(&target, &serde_json::to_vec(&pending)?)?;
                }
                std::fs::remove_file(path)?;
            }
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn word(raw: &[u8]) -> Vec<u8> {
        [vec![0; 32 - raw.len()], raw.to_vec()].concat()
    }
    fn hex0(b: &[u8]) -> String {
        format!("0x{}", hex::encode(b))
    }
    fn burn_log(owner: u8, index: u32) -> Result<(Burn, Vec<u8>)> {
        let token = word(&[3; 20]);
        let recipient = word(&[8; 20]);
        let messenger = word(&cctp::unhex(cctp::MESSENGER)?);
        let sender = word(&[owner; 20]);
        let data = [
            word(&[100]),
            recipient.clone(),
            word(&[29]),
            messenger.clone(),
            word(&[]),
            word(&[1]),
            word(&[224]),
            word(&[0]),
        ]
        .concat();
        let log = Log {
            topics: vec![
                cctp::topic(cctp::BURN_EVENT),
                hex0(&token),
                hex0(&sender),
                hex0(&word(&1000u32.to_be_bytes())),
            ],
            data: hex0(&data),
            address: cctp::MESSENGER.into(),
            transaction_hash: hex0(&[9; 32]),
            log_index: format!("0x{index:x}"),
            removed: false,
        };
        assert!(cctp::burn(6, &log, &hex0(&[4; 20]))?.is_none());
        let burn = cctp::burn(6, &log, &hex0(&[3; 20]))?.unwrap();
        let mut record = serde_json::to_value(&log)?;
        record["blockNumber"] = json!("0x64");
        let finalized = |logs| finalized_burns(6, &hex0(&[3; 20]), 100, 101, logs);
        assert_eq!(finalized(json!([record]))?, vec![burn.clone()]);
        assert!(finalized(json!([record, record])).is_err());
        record["removed"] = json!(true);
        assert!(finalized(json!([record])).is_err());
        record["removed"] = json!(false);
        record["blockNumber"] = json!("0x66");
        assert!(finalized(json!([record])).is_err());
        let mut unusual = data;
        unusual[32] = 1;
        let full = cctp::burn(
            6,
            &Log {
                data: hex0(&unusual),
                ..log
            },
            &hex0(&[3; 20]),
        )?
        .unwrap();
        assert_eq!(full.recipient.len(), 32);
        assert_eq!(full.signal()?, burn.signal()?);
        let mut msg = vec![0; 376];
        msg[3] = 1;
        msg[7] = 6;
        msg[11] = 29;
        msg[12..44].fill(index as u8);
        msg[44..76].copy_from_slice(&messenger);
        msg[76..108].copy_from_slice(&messenger);
        msg[140..144].copy_from_slice(&1000u32.to_be_bytes());
        msg[151] = 1;
        msg[152..184].copy_from_slice(&token);
        msg[184..216].copy_from_slice(&recipient);
        msg[247] = 100;
        msg[248..280].copy_from_slice(&sender);
        msg[311] = 1;
        assert!(full.attested(&msg)?.is_none());
        msg[184] = 1;
        assert!(burn.attested(&msg)?.is_none());
        assert!(full.attested(&msg)?.is_some());
        msg[184] = 0;
        Ok((burn, msg))
    }
    #[test]
    fn iris_unordered_and_indistinguishable_burns() -> Result<()> {
        let (a, x) = burn_log(1, 9)?;
        let (b, y) = burn_log(2, 12)?;
        let row = |payload: &[u8]| json!({"status":"complete","attestation":"0xab","message":hex0(payload)});
        let response = json!({"messages":[row(&y),row(&x)]});
        let matches = match_iris(&[a.clone(), b.clone()], &response)?.unwrap();
        assert!(
            matches!(matches.first(),Some(Signal::Attestation{burn,nonce}) if burn.index==9 && nonce==&hex::encode([9;32]))
        );
        assert!(match_iris(&[a.clone(), a], &response)?.is_none());
        assert!(match_iris(&[b], &json!({"messages":[row(&y),row(&y)]}))?.is_none());
        Ok(())
    }

    #[test]
    fn solana_decode_and_domain_filter() -> Result<()> {
        let mut raw = vec![0xe4, 0x45, 0xa5, 0x2e, 0x51, 0xcb, 0x9a, 0x1d];
        raw.extend(&Sha256::digest(b"event:DepositForBurn")[..8]);
        raw.extend(bs58::decode(SOL_USDC).into_vec()?);
        raw.extend(123u64.to_le_bytes());
        raw.extend([1; 32]);
        raw.extend(word(&[2; 20]));
        raw.extend(29u32.to_le_bytes());
        raw.extend(word(&cctp::unhex(cctp::MESSENGER)?));
        raw.extend([0; 32]);
        raw.extend(1u64.to_le_bytes());
        raw.extend(1000u32.to_le_bytes());
        raw.extend(0u32.to_le_bytes());
        let tx = bs58::encode([1; 64]).into_string();
        let b = sol_burn(&tx, 1, &raw)?.unwrap();
        assert_eq!(b.amount, "123");
        assert_eq!(b.recipient, [2; 20]);
        assert_eq!(b.depositor, [1; 32]);
        raw[88] = 1;
        let full = sol_burn(&tx, 1, &raw)?.unwrap();
        assert_eq!(full.recipient.len(), 32);
        assert_eq!(full.signal()?, b.signal()?);
        raw[120] = 28;
        assert!(sol_burn(&tx, 1, &raw)?.is_none());
        Ok(())
    }
}
