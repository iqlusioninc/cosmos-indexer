use super::*;
use crate::origin::{Event, Execution, SdkResult};
use base64::{Engine, engine::general_purpose::STANDARD};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;

fn parse_events(input: &Value, legacy: bool) -> Result<Vec<Event>> {
    if input.is_null() {
        return Ok(vec![]);
    }
    let mut events: Vec<Event> = serde_json::from_value(input.clone())?;
    if legacy {
        for e in &mut events {
            for a in &mut e.attributes {
                a.key = String::from_utf8(STANDARD.decode(&a.key)?)?;
                a.value = String::from_utf8(STANDARD.decode(&a.value)?)?;
            }
        }
    }
    Ok(events)
}

pub fn decode(
    chain: &Chain,
    height: u64,
    block: &Value,
    results: &Value,
    legacy: bool,
) -> Result<Block> {
    let data = &block["block"];
    let header = &data["header"];
    ensure!(header["chain_id"].as_str() == Some(chain.network.as_str()));
    for h in [&header["height"], &results["height"]] {
        ensure!(h.as_str().context("missing block height")?.parse::<u64>()? == height);
    }
    let time =
        chrono::DateTime::parse_from_rfc3339(header["time"].as_str().context("block time")?)?;
    let mut out = Block {
        authority_modules: chain.authority.clone().into(),
        chain_id: chain.id,
        network: chain.network.clone(),
        height,
        time_ms: time.timestamp_millis().try_into()?,
        hash: block["block_id"]["hash"]
            .as_str()
            .context("missing block hash")?
            .to_lowercase(),
        ..Default::default()
    };
    ensure!(hex::decode(&out.hash)?.len() == 32);
    for key in [
        "begin_block_events",
        "finalize_block_events",
        "end_block_events",
    ] {
        out.events.extend(parse_events(&results[key], legacy)?);
    }
    let txs = data["data"]["txs"]
        .as_array()
        .map_or(&[][..], Vec::as_slice);
    let receipts = results["txs_results"]
        .as_array()
        .map_or(&[][..], Vec::as_slice);
    ensure!(txs.len() == receipts.len(), "block/results size mismatch");
    let mut authority_txs = Vec::new();
    for (encoded, receipt) in txs.iter().zip(receipts) {
        let tx = STANDARD.decode(encoded.as_str().context("missing transaction")?)?;
        // CometBFT omits default-valued fields on some JSON-RPC paths.
        let fields = receipt.as_object().context("invalid transaction result")?;
        let code = match fields.get("code") {
            None => 0,
            Some(v) => u32::try_from(v.as_u64().context("invalid transaction status")?)?,
        };
        if code == 0 && crate::origin::authority::candidate(chain, &tx) {
            authority_txs.push(SdkResult {
                index: out.executions.len().try_into()?,
                data: STANDARD.encode(&tx),
            });
        }
        if chain.adapter == "injective"
            && code == 0
            && let Some(data) = fields.get("data").filter(|data| !data.is_null())
        {
            let data = data.as_str().context("invalid SDK result")?;
            if !data.is_empty() {
                out.sdk_results.push(SdkResult {
                    index: out.executions.len().try_into()?,
                    data: data.into(),
                });
            }
        }
        out.executions.push(Execution {
            hash: hex::encode(Sha256::digest(tx)),
            code,
            events: parse_events(&receipt["events"], legacy)?,
        });
    }
    out.authority_txs = authority_txs.into();
    crate::origin::injective::normalize(chain, &mut out)?;
    Ok(out)
}

/// The block store can advertise H before FinalizeBlock and Commit have
/// made the results and state at H queryable. Retry only the newest height,
/// never advance the durable cursor on error, and keep the first observation.
async fn at_tip<T>(latest: bool, mut fetch: impl AsyncFnMut() -> Result<T>) -> Result<T> {
    let mut delays = [5, 10, 20, 40, 80, 120].into_iter();
    let start = std::time::Instant::now();
    loop {
        match fetch().await {
            Ok(value) => return Ok(value),
            Err(error) if latest && start.elapsed() < Duration::from_millis(300) => {
                let Some(ms) = delays.next() else {
                    return Err(error);
                };
                tokio::time::sleep(Duration::from_millis(ms)).await;
            }
            Err(error) => return Err(error),
        }
    }
}

pub async fn poll(
    chain: &Chain,
    spool: &Spool,
    start: u64,
    rpc_url: &str,
    websocket: &str,
    grpc: &Node,
    legacy: bool,
) -> Result<()> {
    ensure!((chain.uses_bank_queries() || chain.adapter == "injective") && start > 0);
    ensure!(
        chain.authority.is_empty() || chain.partial_authority(),
        "Comet authority must be marked partial"
    );
    let client = rpc::http()?;
    let mut wake = hints(
        websocket.into(),
        json!({"jsonrpc":"2.0","id":1,"method":"subscribe","params":{"query":"tm.event='NewBlock'"}}),
    )?;
    let mut height = spool.cursor(&format!("comet:{}:{}", chain.id, chain.network), start)?;
    loop {
        let status = json_rpc(&client, rpc_url, "status", json!({})).await?;
        ensure!(
            status["node_info"]["network"] == chain.network,
            "unexpected RPC chain"
        );
        let tip = status["sync_info"]["latest_block_height"]
            .as_str()
            .context("missing tip")?
            .parse::<u64>()?;
        // Start at the first confirmed tip observation. Include block_results
        // and state queries, plus any time spent draining a discovered backlog.
        let observed_ms = chrono::Utc::now().timestamp_millis().try_into()?;
        while height <= tip {
            let params = json!({"height":height.to_string()});
            let (block, result) = at_tip(height == tip, async || {
                let (block, result, ()) = tokio::try_join!(
                    json_rpc(&client, rpc_url, "block", params.clone()),
                    json_rpc(&client, rpc_url, "block_results", params.clone()),
                    async {
                        if height == tip {
                            let app = json_rpc(&client, rpc_url, "abci_info", json!({})).await?;
                            let committed = app["response"]["last_block_height"]
                                .as_str()
                                .context("missing ABCI height")?
                                .parse::<u64>()?;
                            ensure!(
                                committed >= height,
                                "waiting for application commit at {height}"
                            );
                        }
                        Ok::<_, anyhow::Error>(())
                    }
                )?;
                Ok((block, result))
            })
            .await?;
            let mut b = decode(chain, height, &block, &result, legacy)?;
            b.observed_ms = observed_ms;
            if chain.adapter == "injective" || chain.comet_staking || !chain.authority.is_empty() {
                native::populate(chain, &client, rpc_url, &mut b).await?;
            }
            if chain.uses_bank_queries() {
                let mut owners: BTreeSet<_> = events::touched(chain, &b.events);
                for tx in &b.executions {
                    owners.extend(events::touched(chain, &tx.events));
                }
                b.bank = futures_util::stream::iter(owners)
                    .map(|address| async move {
                        let coins = grpc.all_balances(address.clone(), height).await?;
                        Ok::<_, anyhow::Error>((address, coins))
                    })
                    .buffer_unordered(32)
                    .try_collect()
                    .await?;
            }
            spool.persist(height, &[Input::Block(b)])?;
            height += 1;
        }
        let _ = tokio::time::timeout(Duration::from_secs(2), wake.recv()).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn only_retries_newly_advertised_heights() -> Result<()> {
        let mut n = 0;
        let value = at_tip(true, async || {
            n += 1;
            ensure!(n == 3, "application still committing");
            Ok(120_u64)
        })
        .await?;
        assert_eq!(value, 120);
        assert_eq!(n, 3);
        let failed: Result<()> = at_tip(false, async || {
            n += 1;
            anyhow::bail!("missing retained result")
        })
        .await;
        assert!(failed.is_err());
        assert_eq!(n, 4);
        Ok(())
    }
    #[test]
    fn height_and_event_compatibility() -> Result<()> {
        let c = Chain {
            id: 2,
            network: "demo".into(),
            ..Default::default()
        };
        let block = json!({"block":{"header":{"chain_id":"demo","height":"7","time":"2025-01-01T00:00:00Z"},"data":{"txs":["AQ=="]}},"block_id":{"hash":"ab".repeat(32)}});
        let results = json!({"height":"7","txs_results":[{"code":0,"events":[{"type":"transfer","attributes":[{"key":"c2VuZGVy","value":"YWJj"}]}]}]});
        let b = decode(&c, 7, &block, &results, true)?;
        assert_eq!(b.executions[0].events[0].attr("sender"), Some("abc"));
        assert!(decode(&c, 8, &block, &results, true).is_err());
        let mut compact = results;
        let tx = &mut compact["txs_results"][0];
        tx.as_object_mut().unwrap().remove("code");
        tx["events"][0]["attributes"][0]
            .as_object_mut()
            .unwrap()
            .remove("value");
        let b = decode(&c, 7, &block, &compact, true)?;
        assert_eq!(b.executions[0].code, 0);
        assert_eq!(b.executions[0].events[0].attr("sender"), Some(""));
        for bad in [json!(null), json!(false), json!("0"), json!(-1)] {
            compact["txs_results"][0]["code"] = bad;
            assert!(decode(&c, 7, &block, &compact, true).is_err());
        }
        Ok(())
    }
}
