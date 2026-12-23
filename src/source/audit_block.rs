//! Replay two adjacent committed headers, transactions and sampled bank keys
//! through an isolated reducer. The sample cannot bootstrap a production node.
use super::*;
use crate::{
    db::Db,
    origin::{
        Kv, Origin,
        project::{self, Coin},
        registry::Registry,
    },
    replication, state,
    wire::{BlockFrame, SyncRequest},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use prost::Message;
use serde::Serialize;

const SAMPLE: usize = 2;

pub mod ibc;
pub(crate) mod mint;

#[derive(Serialize)]
pub struct Report {
    pub chain_id: u32,
    pub height: u64,
    pub transactions: usize,
    pub journey_updates: usize,
    pub block_events: usize,
    pub bank_keys_seen: usize,
    pub selection: &'static str,
    pub bank_keys_sampled: usize,
    pub balance_comparisons: usize,
    pub reference: &'static str,
    pub legacy_events: bool,
}

// cosmos.bank.v1beta1.Query/Balance over ABCI for providers without native
// gRPC. Candidates come from public events or a small page of bank holders.
#[derive(Message)]
struct BalanceQuery {
    #[prost(string, tag = "1")]
    address: String,
    #[prost(string, tag = "2")]
    denom: String,
}

#[derive(Message)]
struct BalanceResponse {
    #[prost(message, optional, tag = "1")]
    balance: Option<Coin>,
}

#[derive(Message)]
struct OwnersQuery {
    #[prost(string, tag = "1")]
    denom: String,
    #[prost(message, optional, tag = "2")]
    pagination: Option<Limit>,
}

#[derive(Message)]
struct Limit {
    #[prost(uint64, tag = "3")]
    limit: u64,
}

#[derive(Message)]
struct OwnersPage {
    #[prost(message, repeated, tag = "1")]
    entries: Vec<Owner>,
}

#[derive(Message, Clone)]
struct Owner {
    #[prost(string, tag = "1")]
    address: String,
    #[prost(message, optional, tag = "2")]
    balance: Option<Coin>,
}

fn bank_response(row: &Value, height: u64) -> Result<Vec<u8>> {
    // Public nodes can prune the selected height between calls. Report
    // counts and heights, without logging arbitrary log text or addresses.
    ensure!(row.is_object(), "missing bank query response");
    let code = row
        .get("code")
        .map_or(Some(0), Value::as_u64)
        .context("invalid bank status code")?;
    let actual = row["height"].as_str().and_then(|n| n.parse::<u64>().ok());
    let log = row["log"].as_str().unwrap_or("").to_ascii_lowercase();
    let reason = if log.contains("prun")
        || log.contains("version does not exist")
        || log.contains("failed to load state")
    {
        "historical state unavailable"
    } else if log.contains("invalid denom") {
        "invalid denomination"
    } else if log.contains("invalid address") {
        "invalid address"
    } else {
        "unclassified"
    };
    ensure!(
        code == 0 && actual == Some(height),
        "bank query failed or changed height (wanted {height}, received {actual:?}, code {code}, {reason})"
    );
    Ok(STANDARD.decode(
        row["value"]
            .as_str()
            .context("missing bank query response")?,
    )?)
}

fn amount(row: &Value, height: u64, denom: &str) -> Result<Vec<u8>> {
    let bytes = bank_response(row, height)?;
    let balance = BalanceResponse::decode(&bytes[..])?
        .balance
        .context("missing bank coin")?;
    ensure!(balance.denom == denom, "different bank denomination");
    project::parse_integer(&balance.amount)
}

fn holder_keys(
    chain: &Chain,
    row: &Value,
    height: u64,
) -> Result<std::collections::BTreeMap<Vec<u8>, Vec<u8>>> {
    let page = OwnersPage::decode(&bank_response(row, height)?[..])?;
    ensure!(page.entries.len() <= SAMPLE, "oversized holder page");
    let mut amounts = std::collections::BTreeMap::new();
    for owner in page.entries {
        let address = chain.raw(&owner.address)?;
        if chain.ignored(&address) {
            continue;
        }
        let key = native::balance_key(&address, &chain.bond);
        let coin = owner.balance.context("missing holder balance")?;
        let value = project::parse_integer(&coin.amount)?;
        ensure!(
            coin.denom == chain.bond && value.iter().any(|&x| x != 0),
            "invalid holder balance"
        );
        ensure!(amounts.insert(key, value).is_none(), "duplicate holder");
    }
    Ok(amounts)
}

struct Source<'a> {
    http: reqwest::Client,
    url: &'a str,
    grpc: Option<&'a Node>,
}

impl Source<'_> {
    // Optional courtesy pacing for one-off audits of shared public nodes.
    // Live ingestion keeps its own client and has no per-request delay.
    async fn pace(&self) -> Result<()> {
        let delay = std::env::var("AUDIT_RPC_DELAY_MS")
            .unwrap_or_else(|_| "0".into())
            .parse::<u64>()?;
        ensure!(delay <= 10_000, "invalid AUDIT_RPC_DELAY_MS");
        if delay != 0 {
            tokio::time::sleep(std::time::Duration::from_millis(delay)).await;
        }
        Ok(())
    }
    async fn rpc(&self, method: &str, params: Value) -> Result<Value> {
        self.pace().await?;
        json_rpc(&self.http, self.url, method, params).await
    }
    async fn holders(
        &self,
        chain: &Chain,
        height: u64,
    ) -> Result<std::collections::BTreeMap<Vec<u8>, Vec<u8>>> {
        let request = OwnersQuery {
            denom: chain.bond.clone(),
            pagination: Some(Limit {
                limit: SAMPLE as u64,
            }),
        };
        let params = json!({"path":"/cosmos.bank.v1beta1.Query/DenomOwners",
            "height":height.to_string(), "data":hex::encode_upper(request.encode_to_vec()), "prove":false});
        let response = self.rpc("abci_query", params).await?;
        holder_keys(chain, &response["response"], height)
    }
    async fn balance(&self, address: String, denom: &str, height: u64) -> Result<Vec<u8>> {
        if let Some(node) = self.grpc {
            let coins = node.all_balances(address, height).await?;
            return project::parse_integer(coins.get(denom).map_or("0", String::as_str));
        }
        let request = BalanceQuery {
            address,
            denom: denom.into(),
        };
        let params = json!({"path":"/cosmos.bank.v1beta1.Query/Balance",
            "height":height.to_string(), "data":hex::encode_upper(request.encode_to_vec()), "prove":false});
        let response = self.rpc("abci_query", params).await?;
        amount(&response["response"], height, denom)
    }

    async fn block(&self, chain: &Chain, height: u64, legacy: bool) -> Result<(Block, String)> {
        let params = json!({"height":height.to_string()});
        let data = self.rpc("block", params.clone()).await?;
        let results = self.rpc("block_results", params).await?;
        let parent = data["block"]["header"]["last_block_id"]["hash"]
            .as_str()
            .context("missing parent hash")?
            .to_ascii_lowercase();
        Ok((
            comet::decode(chain, height, &data, &results, legacy)
                .context("block decoding failed")?,
            parent,
        ))
    }
}

struct Observation {
    account: Vec<u8>,
    denom: String,
    expected: Vec<u8>,
    change: Kv,
}

impl Observation {
    async fn read(src: &Source<'_>, chain: &Chain, height: u64, key: &[u8]) -> Result<Self> {
        let (owner, denom) = project::bank_key(key)?;
        src.pace().await?;
        let (change, _) = native::query(&src.http, src.url, height, "bank", key.to_owned()).await?;
        let expected = src.balance(chain.label(owner)?, denom, height).await?;
        Ok(Self {
            account: state::address(chain.coin_type, owner)?,
            denom: denom.to_owned(),
            expected,
            change,
        })
    }

    fn verify(&self, db: &Db, chain_id: u32, height: u64) -> Result<()> {
        let view = state::sync(
            db,
            &SyncRequest {
                addr_keys: vec![self.account.clone()],
                include_denoms: true,
                include_tips: true,
                ..Default::default()
            },
        )?;
        ensure!(
            view.tips
                .iter()
                .any(|t| t.chain_id == chain_id && t.height == height),
            "reader returned a different block"
        );
        let mut value = None;
        for c in view.chains.iter().filter(|c| c.chain_id == chain_id) {
            ensure!(c.addr_key == self.account);
            for coin in &c.balances {
                let meta = view
                    .denoms
                    .iter()
                    .find(|d| d.denom_id == coin.denom_id)
                    .context("balance missing inline metadata")?;
                ensure!(meta.chain_id == chain_id);
                if meta.raw_denom == self.denom {
                    ensure!(value.replace(coin.amount.as_slice()).is_none());
                }
            }
        }
        ensure!(
            value.unwrap_or(&[0; 16]) == self.expected,
            "wallet and bank disagree at height {height}"
        );
        Ok(())
    }
}

fn select_height(
    status: &Value,
    chain: &Chain,
    requested: Option<u64>,
    encoding: Option<&str>,
) -> Result<(u64, bool)> {
    ensure!(
        status["node_info"]["network"] == chain.network,
        "unexpected RPC network"
    );
    ensure!(
        status["sync_info"]["catching_up"] == false,
        "node is catching up"
    );
    let tip = status["sync_info"]["latest_block_height"]
        .as_str()
        .context("missing tip")?
        .parse::<u64>()?;
    let height = requested.unwrap_or_else(|| tip.saturating_sub(2));
    ensure!(
        height >= 2 && height < tip,
        "select a committed height with a predecessor and successor"
    );
    let legacy = match encoding {
        Some("0") => false,
        Some("1") => true,
        Some(_) => anyhow::bail!("expected COMET_BASE64_EVENTS=0 or 1"),
        None => status["node_info"]["version"]
            .as_str()
            .is_some_and(|v| v.trim_start_matches('v').starts_with("0.34.")),
    };
    Ok((height, legacy))
}

fn for_sample(registry: &mut Registry, id: u32) -> Result<Chain> {
    let chain = registry
        .chains
        .iter_mut()
        .find(|c| c.id == id)
        .context("unknown chain")?;
    // Accept candidate profiles in this disposable reader only. Project raw
    // native keys on every network, independent of the live capture mode.
    chain.enabled = true;
    if chain.uses_bank_queries() {
        chain.adapter = "adr038".into();
        chain.comet_staking = false;
    }
    chain.contracts.clear();
    Ok(chain.clone())
}

struct Replay {
    writer: Origin,
    reader: Db,
    seq: u64,
    record: Option<PathBuf>,
    // Drop the databases before removing their private directory.
    _tmp: tempfile::TempDir,
}

impl Replay {
    // Record only normalized observations for the isolated broker exercise.
    // Never overwrite a spool or include provider URLs in the sample.
    fn sample(registry: Registry, record: Option<&Path>) -> Result<Self> {
        use std::os::unix::fs::DirBuilderExt;
        if let Some(dir) = record {
            std::fs::DirBuilder::new().mode(0o700).create(dir)?;
            serde_json::to_writer(
                std::fs::File::create_new(dir.join("registry.json"))?,
                &registry,
            )?;
        }
        let mut replay = Self::open(registry)?;
        replay.record = record.map(Path::to_owned);
        Ok(replay)
    }

    fn open(registry: Registry) -> Result<Self> {
        let tmp = tempfile::tempdir()?;
        Ok(Self {
            writer: Origin::open(
                &tmp.path().join("origin"),
                registry,
                tmp.path().join("archive"),
            )?,
            reader: Db::open(&tmp.path().join("reader"))?,
            seq: 0,
            record: None,
            _tmp: tmp,
        })
    }

    fn commit(&mut self, mut block: Block, samples: &[Observation]) -> Result<usize> {
        let (id, h) = (block.chain_id, block.height);
        block
            .changes
            .extend(samples.iter().map(|s| s.change.clone()));
        let updates = self.submit(Input::Block(block))?;
        for row in samples {
            row.verify(&self.reader, id, h)?;
        }
        Ok(updates)
    }

    fn submit(&mut self, input: Input) -> Result<usize> {
        let seq = self.seq + 1;
        if let Some(dir) = &self.record {
            let file = std::fs::File::create_new(dir.join(format!("{seq:020}.json")))?;
            let mut writer = std::io::BufWriter::new(file);
            serde_json::to_writer(&mut writer, &input)?;
            writer.flush()?;
        }
        let frame = self.writer.prepare(seq, input)?.context("missing frame")?;
        let payload = replication::stamp(seq, &frame.encode_to_vec())?;
        state::apply(&self.reader, BlockFrame::decode(&payload[..])?)?;
        self.writer.confirm(seq)?;
        self.seq = seq;
        Ok(frame.journeys.len())
    }
}

// Pick the busiest confirmed block from one page of 20 headers. A broad
// tx_search with EXISTS can scan the full event index even with a height
// constraint. Metadata supplies a height only. Always fetch the actual
// block and results and check the pair again with the normal decoder.
fn busiest(result: &Value, chain: &Chain, last: u64) -> Option<u64> {
    result["block_metas"]
        .as_array()?
        .iter()
        .filter_map(|item| {
            let header = &item["header"];
            let height = header["height"].as_str()?.parse::<u64>().ok()?;
            let n = &item["num_txs"];
            let count = n.as_u64().or_else(|| n.as_str()?.parse::<u64>().ok())?;
            (header["chain_id"] == chain.network
                && count > 0
                && height >= 2
                && height <= last
                && last - height < 20)
                .then_some((count, height))
        })
        .max()
        .map(|(_, h)| h)
}

async fn recent_block(source: &Source<'_>, chain: &Chain, tip: u64) -> u64 {
    let params =
        json!({"minHeight":tip.saturating_sub(19).max(2).to_string(), "maxHeight":tip.to_string()});
    source
        .rpc("blockchain", params)
        .await
        .ok()
        .and_then(|result| busiest(&result, chain, tip))
        .unwrap_or(tip)
}

pub async fn check(
    mut registry: Registry,
    id: u32,
    target: Option<&str>,
    url: &str,
    grpc: Option<&Node>,
    encoding: Option<&str>,
) -> Result<Report> {
    let chain = for_sample(&mut registry, id)?;
    let source = Source {
        http: rpc::http()?,
        url,
        grpc,
    };
    let status = source.rpc("status", json!({})).await?;
    let requested = match target {
        None | Some("active" | "holders") => None,
        Some(h) => Some(
            h.parse::<u64>()
                .context("expected a height, active or holders")?,
        ),
    };
    let (mut height, legacy) = select_height(&status, &chain, requested, encoding)?;
    if matches!(target, Some("active" | "holders")) {
        height = recent_block(&source, &chain, height).await;
    }
    let (latest, parent) = source.block(&chain, height, legacy).await?;
    let (previous, _) = source.block(&chain, height - 1, legacy).await?;
    ensure!(previous.hash == parent, "noncontiguous blocks from RPC");
    let mut keys = native::audit_keys(&chain, &latest).context("bank event decoding failed")?;
    let use_holders = keys.is_empty() && target == Some("holders");
    let mut holders = Default::default();
    if use_holders {
        holders = source
            .holders(&chain, height)
            .await
            .context("holder query failed")?;
        keys.extend(holders.keys().cloned());
    }
    let mut report = Report {
        chain_id: id,
        height,
        transactions: latest.executions.len() + previous.executions.len(),
        block_events: latest.events.len() + previous.events.len(),
        bank_keys_seen: keys.len(),
        selection: if use_holders { "holders" } else { "events" },
        bank_keys_sampled: 0,
        balance_comparisons: 0,
        journey_updates: 0,
        legacy_events: legacy,
        reference: if grpc.is_some() {
            "grpc_all_balances"
        } else {
            "abci_balance"
        },
    };
    // Avoid always selecting the smallest address on repeated runs.
    keys.sort_by_cached_key(|k| {
        blake3::hash(&[latest.hash.as_bytes(), k].concat())
            .as_bytes()
            .to_owned()
    });
    keys.truncate(SAMPLE);
    report.bank_keys_sampled = keys.len();
    let mut replay = Replay::open(registry)?;
    for block in [previous, latest] {
        let h = block.height;
        let mut samples = vec![];
        for key in &keys {
            let row = Observation::read(&source, &chain, h, key)
                .await
                .context("bank observation failed")?;
            if h == height
                && let Some(balance) = holders.get(key)
            {
                ensure!(
                    *balance == row.expected,
                    "holder and bank disagree at height {h}"
                );
            }
            samples.push(row);
        }
        report.journey_updates += replay
            .commit(block, &samples)
            .context("wallet replay failed")?;
        report.balance_comparisons += samples.len();
    }
    Ok(report)
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::origin::{Attr, Event, Execution};
    use crate::wire::DenomDictionary;

    fn profile() -> Chain {
        Chain {
            id: 1,
            coin_type: 118,
            network: "wallet-dev".into(),
            hrp: "cosmos".into(),
            bond: "stake".into(),
            adapter: "adr038".into(),
            enabled: true,
            ..Default::default()
        }
    }

    #[test]
    fn bounded_metadata_selection_rejects_wrong_chain_or_height() {
        let block = |h: u64, n: Value, chain: &str| json!({"header":{"chain_id":chain,"height":h.to_string()},"num_txs":n});
        let rows = json!({"block_metas":[block(2001,json!(10),"wallet-dev"),block(1980,json!("20"),"wallet-dev"),
            block(1990,json!(15),"other"),block(2000,json!(0),"wallet-dev")]});
        assert_eq!(busiest(&rows, &profile(), 2000), None);
        let rows = json!({"block_metas":[block(1981,json!(8),"wallet-dev"),block(1990,json!("8"),"wallet-dev"),
            block(2000,json!(1),"wallet-dev")]});
        assert_eq!(busiest(&rows, &profile(), 2000), Some(1990));
    }

    #[test]
    fn holder_queries_only_supply_unique_funded_candidates_at_the_same_height() -> Result<()> {
        let chain = profile();
        let make = |address: u8, denom: &str, amount: &str| Owner {
            address: chain.label(&[address; 20]).unwrap(),
            balance: Some(Coin {
                denom: denom.into(),
                amount: amount.into(),
            }),
        };
        let row = |entries| json!({"height":"15","value":STANDARD.encode(OwnersPage{entries}.encode_to_vec())});
        let valid = make(1, "stake", "7");
        let response = row(vec![valid.clone()]);
        let holders = holder_keys(&chain, &response, 15)?;
        assert_eq!(
            holders[&native::balance_key(&[1; 20], "stake")],
            7u128.to_be_bytes()
        );
        assert!(holder_keys(&chain, &response, 16).is_err());
        for entries in [
            vec![valid.clone(), valid.clone()],
            vec![make(1, "token", "4")],
            vec![make(1, "stake", "0")],
            vec![valid, make(2, "stake", "1"), make(3, "stake", "2")],
        ] {
            assert!(holder_keys(&chain, &row(entries), 15).is_err());
        }
        Ok(())
    }

    #[test]
    fn audit_checks_network_height_and_event_format() -> Result<()> {
        let mut status = json!({"node_info":{"network":"wallet-dev","version":"0.34.23"},
            "sync_info":{"latest_block_height":"100","catching_up":false}});
        let chain = profile();
        assert_eq!(select_height(&status, &chain, None, None)?, (98, true));
        assert_eq!(
            select_height(&status, &chain, Some(32), Some("0"))?,
            (32, false)
        );
        for h in [0, 1, 100, 101] {
            assert!(select_height(&status, &chain, Some(h), None).is_err());
        }
        status["node_info"]["network"] = json!("other");
        assert!(select_height(&status, &chain, None, None).is_err());
        status["node_info"]["network"] = json!("wallet-dev");
        status["sync_info"]["catching_up"] = json!(true);
        assert!(select_height(&status, &chain, None, None).is_err());
        Ok(())
    }

    #[test]
    fn bank_reference_rejects_pruned_or_wrong_key() -> Result<()> {
        let coin = Coin {
            denom: "stake".into(),
            amount: "42".into(),
        };
        let encoded = BalanceResponse {
            balance: Some(coin),
        }
        .encode_to_vec();
        let mut response = json!({"height":"15","value":STANDARD.encode(encoded)});
        assert_eq!(amount(&response, 15, "stake")?, 42u128.to_be_bytes());
        assert!(amount(&response, 15, "other").is_err());
        assert!(amount(&response, 14, "stake").is_err());
        response["code"] = json!(9);
        response["log"] = json!("failed to load state for private-key-here");
        let error = amount(&response, 15, "stake").unwrap_err().to_string();
        assert!(error.contains("code 9") && error.contains("historical state unavailable"));
        assert!(!error.contains("private-key-here"));
        Ok(())
    }

    #[test]
    fn recording_is_opt_in_and_keeps_existing_files_intact() -> Result<()> {
        let chain = profile();
        let temp = tempfile::tempdir()?;
        let mut replay = Replay::open(Registry {
            chains: vec![chain.clone()],
            dictionary: DenomDictionary {
                version: 1,
                entries: vec![crate::wire::DenomMeta {
                    chain_id: 1,
                    denom_id: 1,
                    raw_denom: "stake".into(),
                    lifecycle: "ACTIVE".into(),
                    ..Default::default()
                }],
            },
        })?;
        let block = |h| Block {
            chain_id: 1,
            network: chain.network.clone(),
            height: h,
            time_ms: 100 + h,
            hash: format!("{h:064x}"),
            ..Default::default()
        };
        replay.commit(block(9), &[])?;
        assert!(temp.path().read_dir()?.next().is_none());
        replay.record = Some(temp.path().to_owned());
        let change = Kv {
            store: "bank".into(),
            key: hex::encode(native::balance_key(&[2; 20], "stake")),
            value: hex::encode("12345"),
            delete: false,
        };
        replay.commit(
            block(10),
            &[Observation {
                account: state::address(118, &[2; 20])?,
                denom: "stake".into(),
                expected: 12345u128.to_be_bytes().to_vec(),
                change: change.clone(),
            }],
        )?;
        let bytes = std::fs::read(temp.path().join("00000000000000000002.json"))?;
        let Input::Block(recorded) = serde_json::from_slice::<Input>(&bytes)? else {
            anyhow::bail!("expected block")
        };
        assert_eq!(recorded.height, 10);
        assert_eq!(recorded.changes[0].value, change.value);
        let occupied = temp.path().join("00000000000000000003.json");
        std::fs::write(&occupied, b"occupied")?;
        assert!(replay.commit(block(11), &[]).is_err());
        assert_eq!(std::fs::read(occupied)?, b"occupied");
        assert_eq!(replay.seq, 2);
        Ok(())
    }

    #[test]
    fn isolated_projection_catches_divergence_and_accepts_deletion() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let chain = profile();
        let registry = Registry {
            chains: vec![chain.clone()],
            dictionary: DenomDictionary {
                version: 1,
                entries: vec![crate::wire::DenomMeta {
                    denom_id: 1,
                    chain_id: 1,
                    raw_denom: "stake".into(),
                    lifecycle: "ACTIVE".into(),
                    ..Default::default()
                }],
            },
        };
        let writer = Origin::open(
            &tmp.path().join("origin"),
            registry,
            tmp.path().join("archive"),
        )?;
        let reader = Db::open(&tmp.path().join("reader"))?;
        let owner = [17; 20];
        let received = Event {
            kind: "coin_received".into(),
            attributes: vec![
                Attr {
                    key: "receiver".into(),
                    value: chain.label(&owner)?,
                },
                Attr {
                    key: "amount".into(),
                    value: "1stake".into(),
                },
            ],
        };
        let mut b = Block {
            chain_id: 1,
            network: chain.network.clone(),
            hash: "11".repeat(32),
            time_ms: 100,
            height: 15,
            events: vec![received.clone()],
            executions: vec![Execution {
                hash: "ff".repeat(32),
                code: 0,
                events: vec![received],
            }],
            ..Default::default()
        };
        let keys = native::audit_keys(&chain, &b)?;
        assert_eq!(keys.len(), 1);
        let mut row = Observation {
            account: state::address(118, &owner)?,
            denom: "stake".into(),
            expected: 42u128.to_be_bytes().to_vec(),
            change: Kv {
                store: "bank".into(),
                key: hex::encode(&keys[0]),
                value: hex::encode("42"),
                delete: false,
            },
        };
        b.changes.push(row.change.clone());
        let f = writer.prepare(1, Input::Block(b.clone()))?.unwrap();
        state::apply(&reader, f)?;
        writer.confirm(1)?;
        row.verify(&reader, 1, 15)?;
        assert!(row.verify(&reader, 1, 16).is_err());
        row.expected.fill(0);
        assert!(row.verify(&reader, 1, 15).is_err());
        b.hash = "22".repeat(32);
        b.height += 1;
        b.time_ms += 1;
        b.executions.clear();
        b.changes[0].delete = true;
        b.changes[0].value.clear();
        let f = writer.prepare(2, Input::Block(b))?.unwrap();
        state::apply(&reader, f)?;
        writer.confirm(2)?;
        row.verify(&reader, 1, 16)
    }
}
