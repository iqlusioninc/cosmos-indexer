//! Read-only cross-check of a completed CCTP transfer. The full source
//! receipt is optional. With both receipts, replay the observations in
//! temporary databases. Never write to the production spool or index.
use super::*;
use reqwest::Client;
use serde::Serialize;

mod recent;
mod replay;

#[derive(Serialize)]
pub struct Report {
    pub injective_height: u64,
    pub source_domain: u32,
    pub destination_domain: u32,
    pub finality: u32,
    pub matching_withdrawal: bool,
    pub iris_message_matches: bool,
    pub source_receipt_checked: bool,
    pub wallet_replays_checked: usize,
    pub verified_bank_heights: usize,
}

fn hash(s: &str) -> Result<String> {
    ensure!(
        s.len() == 66 && cctp::unhex(s)?.len() == 32,
        "invalid EVM transaction hash"
    );
    Ok(s.to_ascii_lowercase())
}

fn logs(receipt: &Value, tx: &str) -> Result<(u64, Vec<Log>)> {
    ensure!(
        receipt["transactionHash"]
            .as_str()
            .is_some_and(|x| x.eq_ignore_ascii_case(tx))
            && hex_u64(&receipt["status"])? == 1,
        "missing or unsuccessful receipt"
    );
    let height = hex_u64(&receipt["blockNumber"])?;
    ensure!(height > 0, "unmined transaction");
    let block = hash(
        receipt["blockHash"]
            .as_str()
            .context("missing block hash")?,
    )?;
    let mut items = vec![];
    let mut positions = std::collections::BTreeSet::new();
    for row in receipt["logs"].as_array().context("missing receipt logs")? {
        let log: Log = serde_json::from_value(row.clone())?;
        ensure!(
            !log.removed
                && log.transaction_hash.eq_ignore_ascii_case(tx)
                && hex_u64(&row["blockNumber"])? == height
                && row["blockHash"]
                    .as_str()
                    .is_some_and(|s| s.eq_ignore_ascii_case(&block))
                && positions.insert(hex_u64(&row["logIndex"])?),
            "inconsistent receipt logs"
        );
        items.push(log);
    }
    Ok((height, items))
}

async fn receipt(http: &Client, url: &str, network: u64, tx: &str) -> Result<(u64, Vec<Log>)> {
    let tx = hash(tx)?;
    let chain = json_rpc(http, url, "eth_chainId", json!([])).await?;
    ensure!(
        hex_u64(&chain)? == network,
        "unexpected EVM network, expected {network}"
    );
    let r = json_rpc(http, url, "eth_getTransactionReceipt", json!([tx])).await?;
    let (height, events) = logs(&r, &tx)?;
    let canonical = json_rpc(
        http,
        url,
        "eth_getBlockByNumber",
        json!([r["blockNumber"], false]),
    )
    .await?;
    ensure!(
        hex_u64(&canonical["number"])? == height
            && canonical["hash"] == r["blockHash"]
            && canonical["transactions"].as_array().is_some_and(|rows| rows
                .iter()
                .any(|t| t.as_str().is_some_and(|s| s.eq_ignore_ascii_case(&tx)))),
        "receipt does not belong to the canonical block"
    );
    Ok((height, events))
}

fn destination(logs: &[Log]) -> Result<cctp::Mint> {
    let mut mints = logs.iter().filter_map(|log| cctp::mint(log).transpose());
    let mint = mints
        .next()
        .context("no supported USDC mint at domain 29")??;
    ensure!(mints.next().is_none(), "expected a single USDC mint");
    let mut withdrawals = 0;
    for event in logs {
        withdrawals += usize::from(mint.matches_withdraw(event)?);
    }
    ensure!(
        withdrawals == 1,
        "expected exactly one matching USDC mint and fee"
    );
    Ok(mint)
}

fn attested(mint: &cctp::Mint, iris: &Value) -> Result<(Burn, Vec<u8>)> {
    let tx = iris["sourceTxHash"]
        .as_str()
        .context("Iris omitted source transaction")?;
    let tx = if mint.domain == 5 {
        tx.to_string()
    } else {
        hash(tx)?
    };
    let mut found = None;
    for row in iris["messages"]
        .as_array()
        .context("missing Iris messages")?
    {
        if row["status"] != "complete" {
            continue;
        }
        let data = cctp::unhex(row["message"].as_str().context("missing message")?)?;
        if !mint.matches_message(&data)? {
            continue;
        }
        ensure!(found.is_none(), "ambiguous Iris messages");
        let attestation = cctp::unhex(row["attestation"].as_str().context("missing attestation")?)?;
        ensure!(
            !attestation.is_empty() && attestation.len().is_multiple_of(65),
            "incomplete Iris attestation"
        );
        // Iris does not determine the source log position. The independently
        // fetched receipt supplies it, if requested. Never publish this ID.
        let id = BurnId {
            domain: mint.domain,
            tx: tx.clone(),
            index: 0,
        };
        id.id()?;
        found = Some((cctp::message_burn(id, &data)?, data));
    }
    found.context("no completed Iris message matches the destination")
}

async fn burns(http: &Client, url: &str, burn: &Burn, wait: bool) -> Result<Vec<Burn>> {
    let tx = &burn.id.tx;
    if burn.id.domain == 5 {
        ensure!(
            json_rpc(http, url, "getGenesisHash", json!([])).await? == SOL_GENESIS,
            "wrong Solana network"
        );
        let r = json_rpc(
            http,
            url,
            "getTransaction",
            json!([tx, {"encoding":"json",
            "commitment":"finalized","maxSupportedTransactionVersion":0}]),
        )
        .await?;
        ensure!(
            r["slot"].as_u64().is_some_and(|s| s > 0),
            "missing finalized slot"
        );
        return sol_transaction(tx, &r);
    }
    let (network, token) = cctp::evm_source(burn.id.domain)?;
    let (height, mut logs) = receipt(http, url, network, tx).await?;
    let mut attempts = 0;
    loop {
        let tip = json_rpc(
            http,
            url,
            "eth_getBlockByNumber",
            json!(["finalized", false]),
        )
        .await?;
        if hex_u64(&tip["number"])? >= height {
            if attempts != 0 {
                // Recheck membership in the canonical block after the
                // finality wait. Never accept the speculative receipt.
                let (confirmed, events) = receipt(http, url, network, tx).await?;
                ensure!(
                    confirmed == height,
                    "burn changed block during finalization"
                );
                logs = events;
            }
            break;
        }
        ensure!(wait && attempts < 40, "burn is not finalized");
        if attempts == 0 {
            eprintln!("Waiting for source finality at height {height}");
        }
        attempts += 1;
        tokio::time::sleep(Duration::from_secs(30)).await;
    }
    logs.iter()
        .filter_map(|l| cctp::burn(burn.id.domain, l, token).transpose())
        .collect()
}

fn verify_burn(mut expected: Burn, observed: &[Burn]) -> Result<&Burn> {
    let mut matches = observed.iter().filter(|item| {
        expected.id.index = item.id.index;
        &expected == *item
    });
    let selected = matches
        .next()
        .context("no matching finalized source burn")?;
    ensure!(
        matches.next().is_none(),
        "expected exactly one matching finalized source burn"
    );
    Ok(selected)
}

pub async fn check(evm: &str, tx: &str, source: Option<&str>) -> Result<Report> {
    audit(evm, tx, source, None, None, None).await
}

pub async fn audit(
    evm: &str,
    tx: &str,
    source: Option<&str>,
    domain: Option<u32>,
    bank: Option<(&str, &Path)>,
    record: Option<&Path>,
) -> Result<Report> {
    ensure!(
        record.is_none() || bank.is_some(),
        "recording requires a bank audit"
    );
    ensure!(
        bank.is_none() || source.is_some(),
        "bank audit requires SOURCE_RPC"
    );
    let http = rpc::http()?;
    let watch = tx == "watch";
    let selected = if tx == "recent" || watch {
        Some(recent::find(&http, evm, domain.context("select CCTP_DOMAIN")?, watch).await?)
    } else {
        None
    };
    let tx = selected
        .as_ref()
        .map_or(tx, |candidate| candidate.tx.as_str());
    let (height, events) = receipt(&http, evm, 1776, tx)
        .await
        .context("Injective receipt check")?;
    let mint = destination(&events)?;
    if let Some(candidate) = &selected {
        ensure!(
            candidate.height == height
                && candidate.domain == mint.domain
                && candidate.nonce == mint.nonce,
            "receipt disagrees with selected mint"
        );
    }
    let domain = mint.domain;
    let response = http
        .get(format!("{IRIS}/{domain}"))
        .query(&[("nonce", &mint.nonce)])
        .send()
        .await
        .map_err(reqwest::Error::without_url)?
        .error_for_status()
        .map_err(reqwest::Error::without_url)
        .with_context(|| format!("Iris nonce lookup for domain {domain}"))?;
    let iris: Value = response.json().await.map_err(reqwest::Error::without_url)?;
    let (expected, message) = attested(&mint, &iris)?;
    let wallet_replays_checked = if let Some(source) = source {
        // A fast mint can land well before source finality. Read both
        // destination heights now, while a pruned node still has them.
        let (observed, capture) = tokio::try_join!(
            async {
                burns(&http, source, &expected, watch)
                    .await
                    .with_context(|| format!("source receipt check for domain {domain}"))
            },
            async {
                match bank {
                    Some((node, registry)) => {
                        audit_block::mint::capture(node, registry, height, &mint)
                            .await
                            .map(Some)
                    }
                    None => Ok(None),
                }
            }
        )?;
        let selected = verify_burn(expected, &observed)?;
        let checked = replay::verify(selected, &message, &mint, tx)?;
        if let Some(capture) = capture {
            capture.check(selected, &message, &mint, record)?;
        }
        checked
    } else {
        0
    };
    Ok(Report {
        injective_height: height,
        source_domain: domain,
        destination_domain: cctp::HUB,
        finality: mint.finality,
        matching_withdrawal: true,
        iris_message_matches: true,
        source_receipt_checked: source.is_some(),
        wallet_replays_checked,
        verified_bank_heights: if bank.is_some() { 2 } else { 0 },
    })
}
#[cfg(test)]
mod tests {
    use super::*;

    fn hex0(bytes: &[u8]) -> String {
        format!("0x{}", hex::encode(bytes))
    }
    fn word(data: &[u8]) -> Vec<u8> {
        [vec![0; 32 - data.len()], data.to_vec()].concat()
    }

    #[test]
    fn receipt_requires_success_same_block_and_distinct_logs() -> Result<()> {
        let tx = hex0(&[4; 32]);
        let block = hex0(&[8; 32]);
        let mut row = json!({"address":cctp::TRANSMITTER,"topics":[],"data":"0x","logIndex":"0x4",
            "blockNumber":"0x27","blockHash":block,"transactionHash":tx});
        let mut r = json!({"status":"0x1","transactionHash":tx,"blockNumber":"0x27",
            "blockHash":block,"logs":[row]});
        assert_eq!(logs(&r, &tx)?.0, 39);
        assert!(logs(&r, &hex0(&[5; 32])).is_err());
        r["status"] = json!("0x0");
        assert!(logs(&r, &tx).is_err());
        r["status"] = json!("0x1");
        r["logs"] = json!([row, row]);
        assert!(logs(&r, &tx).is_err());
        row["blockHash"] = json!(hex0(&[3; 32]));
        r["logs"] = json!([row]);
        assert!(logs(&r, &tx).is_err());
        Ok(())
    }

    #[test]
    fn cross_checks_issuer_receipt_iris_and_burn() -> Result<()> {
        let (mut burn, mut msg) = super::super::tests::burn_log(7, 19)?;
        let finality = 1000u32.to_be_bytes();
        msg[144..148].copy_from_slice(&finality);
        msg[343] = 1;
        let receive = |m: &[u8]| Log {
            topics: vec![
                cctp::topic(cctp::RECEIVE_EVENT),
                hex0(&[0; 32]),
                hex0(&m[12..44]),
                hex0(&word(&finality)),
            ],
            data: hex0(
                &[
                    word(&[6]),
                    m[44..76].to_vec(),
                    word(&[96]),
                    word(&[228]),
                    m[148..].to_vec(),
                    vec![0; 28],
                ]
                .concat(),
            ),
            address: cctp::TRANSMITTER.into(),
            ..Default::default()
        };
        // Identical messenger and recipient with an unrelated asset.
        assert!(cctp::mint(&receive(&msg))?.is_none());
        burn.token = word(&cctp::unhex(cctp::evm_source(6)?.1)?);
        msg[152..184].copy_from_slice(&burn.token);
        let event = receive(&msg);
        let mut row = serde_json::to_value(&event)?;
        row["logIndex"] = json!("0x1");
        row["blockNumber"] = json!("0x55");
        row["transactionHash"] = json!(hex0(&[6; 32]));
        let mut older = row.clone();
        older["blockNumber"] = json!("0x54");
        let recent = json!([row, older]);
        assert_eq!(recent::select(&recent, 81, 88, 6)?.unwrap().height, 85);
        assert!(recent::select(&recent, 81, 88, 3)?.is_none());
        assert!(recent::select(&recent, 81, 84, 6).is_err());
        row["removed"] = json!(true);
        assert!(recent::select(&json!([row]), 81, 88, 6)?.is_none());
        let out = Log {
            topics: vec![
                cctp::topic(cctp::WITHDRAW_EVENT),
                hex0(&word(&[8; 20])),
                hex0(&word(&cctp::unhex(cctp::INJ_USDC)?)),
            ],
            data: hex0(&[word(&[99]), word(&[1])].concat()),
            address: cctp::MESSENGER.into(),
            ..Default::default()
        };
        let mint = destination(&[out.clone(), event.clone()])?;
        audit_block::mint::exercise(&burn, &msg, &mint, &event)?;
        assert_eq!((mint.net, mint.fee), (99, 1));
        assert!(destination(std::slice::from_ref(&event)).is_err());
        assert!(destination(&[out.clone(), out.clone(), event.clone()]).is_err());
        let wrong = Log {
            data: hex0(&[word(&[100]), word(&[0])].concat()),
            ..out
        };
        assert!(destination(&[wrong, event]).is_err());
        let mut iris = json!({"sourceTxHash":burn.id.tx,"messages":[{"status":"complete",
            "message":hex0(&msg),"attestation":hex0(&[7;130])}]});
        let (proof, message) = attested(&mint, &iris)?;
        let selected = verify_burn(proof.clone(), std::slice::from_ref(&burn))?;
        assert_eq!(
            replay::verify(selected, &message, &mint, &hex0(&[6; 32]))?,
            6
        );
        let mut bad = message.clone();
        bad[12] ^= 1;
        assert!(replay::verify(selected, &bad, &mint, &hex0(&[6; 32])).is_err());
        assert!(verify_burn(proof.clone(), &[burn.clone(), burn.clone()]).is_err());
        burn.amount = "103".into();
        assert!(verify_burn(proof, &[burn]).is_err());
        for i in [11, 12, 75, 144, 180, 343, 375] {
            msg[i] ^= 1;
            iris["messages"][0]["message"] = json!(hex0(&msg));
            assert!(attested(&mint, &iris).is_err());
            msg[i] ^= 1;
        }
        Ok(())
    }
}
