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

#[derive(Serialize)]
pub struct Report {
    pub chain_id: u32,
    pub height: u64,
    pub transactions: usize,
    pub journey_updates: usize,
    pub block_events: usize,
    pub bank_keys_seen: usize,
    pub bank_keys_sampled: usize,
    pub balance_comparisons: usize,
    pub reference: &'static str,
    pub legacy_events: bool,
}

// cosmos.bank.v1beta1.Query/Balance over ABCI for providers without native
// gRPC. Only addresses already present in public bank events are supplied.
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

fn amount(row: &Value, height: u64, denom: &str) -> Result<Vec<u8>> {
    ensure!(
        row.is_object()
            && row.get("code").is_none_or(|v| v.as_u64() == Some(0))
            && row["height"]
                .as_str()
                .context("missing bank query height")?
                .parse::<u64>()?
                == height,
        "bank query failed or changed height"
    );
    let bytes = STANDARD.decode(
        row["value"]
            .as_str()
            .context("missing bank query response")?,
    )?;
    let balance = BalanceResponse::decode(&bytes[..])?
        .balance
        .context("missing bank coin")?;
    ensure!(balance.denom == denom, "different bank denomination");
    project::parse_integer(&balance.amount)
}

struct Source<'a> {
    http: reqwest::Client,
    url: &'a str,
    grpc: Option<&'a Node>,
}

impl Source<'_> {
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
        let response = json_rpc(&self.http, self.url, "abci_query", params).await?;
        amount(&response["response"], height, denom)
    }

    async fn block(&self, chain: &Chain, height: u64, legacy: bool) -> Result<(Block, String)> {
        let params = json!({"height":height.to_string()});
        let data = json_rpc(&self.http, self.url, "block", params.clone()).await?;
        let results = json_rpc(&self.http, self.url, "block_results", params).await?;
        let parent = data["block"]["header"]["last_block_id"]["hash"]
            .as_str()
            .context("missing parent hash")?
            .to_ascii_lowercase();
        Ok((
            comet::decode(chain, height, &data, &results, legacy)?,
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
    // Drop the databases before removing their private directory.
    _tmp: tempfile::TempDir,
}

impl Replay {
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
            _tmp: tmp,
        })
    }

    fn commit(&mut self, mut block: Block, samples: &[Observation]) -> Result<usize> {
        let (id, h) = (block.chain_id, block.height);
        block
            .changes
            .extend(samples.iter().map(|s| s.change.clone()));
        let seq = self.seq + 1;
        let frame = self
            .writer
            .prepare(seq, Input::Block(block))?
            .context("missing frame")?;
        let payload = replication::stamp(seq, &frame.encode_to_vec())?;
        state::apply(&self.reader, BlockFrame::decode(&payload[..])?)?;
        self.writer.confirm(seq)?;
        for row in samples {
            row.verify(&self.reader, id, h)?;
        }
        self.seq = seq;
        Ok(frame.journeys.len())
    }
}

fn indexed_height(result: &Value, last: u64) -> Option<u64> {
    result["txs"]
        .as_array()?
        .iter()
        .filter_map(|t| {
            let h = t["height"].as_str()?.parse::<u64>().ok()?;
            let row = &t["tx_result"];
            let valid = h >= 2
                && h <= last
                && last - h < 1000
                && row.get("code").is_none_or(|v| v.as_u64() == Some(0))
                && row["events"]
                    .as_array()?
                    .iter()
                    .any(|e| matches!(e["type"].as_str(), Some("coin_received" | "coin_spent")));
            valid.then_some(h)
        })
        .max()
}

async fn recent_bank_block(source: &Source<'_>, tip: u64) -> u64 {
    // One optional lookup. An absent or disabled index leaves the normal
    // confirmed tip sample in place. Never trust indexed amount data.
    let query = format!(
        "tx.height > {} AND tx.height <= {tip} AND coin_received.receiver EXISTS",
        tip.saturating_sub(1000)
    );
    let params = json!({"query":query,"order_by":"desc","page":"1","per_page":"3","prove":false});
    json_rpc(&source.http, source.url, "tx_search", params)
        .await
        .ok()
        .and_then(|result| indexed_height(&result, tip))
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
    let status = json_rpc(&source.http, url, "status", json!({})).await?;
    let requested = match target {
        None | Some("active") => None,
        Some(h) => Some(h.parse::<u64>().context("expected a height or active")?),
    };
    let (mut height, legacy) = select_height(&status, &chain, requested, encoding)?;
    if target == Some("active") {
        height = recent_bank_block(&source, height).await;
    }
    let (latest, parent) = source.block(&chain, height, legacy).await?;
    let (previous, _) = source.block(&chain, height - 1, legacy).await?;
    ensure!(previous.hash == parent, "noncontiguous blocks from RPC");
    let mut keys = native::audit_keys(&chain, &latest)?;
    let mut report = Report {
        chain_id: id,
        height,
        transactions: latest.executions.len() + previous.executions.len(),
        block_events: latest.events.len() + previous.events.len(),
        bank_keys_seen: keys.len(),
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
            let row = Observation::read(&source, &chain, h, key).await?;
            samples.push(row);
        }
        report.journey_updates += replay.commit(block, &samples)?;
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
    fn index_only_selects_successful_bank_activity_in_the_requested_window() {
        let tx = |h: u64, code: u32, kind: &str| json!({"height":h.to_string(),"tx_result":{"code":code,"events":[{"type":kind}]}});
        let index = json!({"txs":[tx(2100,0,"coin_received"),tx(1000,0,"coin_spent"),
                        tx(1990,1,"coin_received"),tx(1950,0,"delegate")]});
        assert_eq!(indexed_height(&index, 2000), None);
        let index = json!({"txs":[tx(1950,0,"coin_received"),tx(1980,0,"coin_spent")]});
        assert_eq!(indexed_height(&index, 2000), Some(1980));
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
        assert!(amount(&response, 15, "stake").is_err());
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
