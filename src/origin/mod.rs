//! Durable single-writer origin. The same reducer drives recorded fixtures,
//! ADR-038 and CometBFT inputs. A pending publication survives process loss.
pub mod authority;
pub mod cctp;
pub mod correlation;
pub mod events;
pub(crate) mod injective;
pub mod project;
pub mod registry;
pub mod staking;
use crate::{
    archive,
    db::{Db, Table, Tx},
    state,
    wire::*,
};
use anyhow::{Context, Result, ensure};
use correlation::Signal;
use prost::Message;
use registry::{Denoms, Registry};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

#[derive(Serialize, Deserialize, Clone, Debug, Default)]
#[serde(deny_unknown_fields, default)]
pub struct Kv {
    pub store: String,
    pub key: String,
    pub value: String,
    pub delete: bool,
}
#[derive(Serialize, Deserialize, Clone, Debug, Default)]
pub struct Attr {
    pub key: String,
    #[serde(default)]
    pub value: String,
}
#[derive(Serialize, Deserialize, Clone, Debug, Default)]
pub struct Event {
    #[serde(rename = "type")]
    pub kind: String,
    #[serde(default)]
    pub attributes: Vec<Attr>,
}
impl Event {
    pub fn attr(&self, key: &str) -> Option<&str> {
        self.attributes
            .iter()
            .find(|a| a.key == key)
            .map(|a| a.value.as_str())
    }
}
#[derive(Serialize, Deserialize, Clone, Debug, Default)]
#[serde(deny_unknown_fields, default)]
pub struct Execution {
    pub hash: String,
    pub code: u32,
    pub events: Vec<Event>,
}

/// Locally spooled SDK TxMsgData, normalized before publication.
#[derive(Serialize, Deserialize, Clone, Debug)]
#[serde(deny_unknown_fields)]
pub struct SdkResult {
    pub index: u32,
    pub data: String,
}

#[derive(Serialize, Deserialize, Clone, Debug, Default)]
#[serde(deny_unknown_fields, default)]
pub struct ContractBalance {
    pub contract: String,
    pub owner: String,
    pub amount: String,
    pub height: u64,
}
#[derive(Serialize, Deserialize, Clone, Debug, Default)]
#[serde(deny_unknown_fields, default)]
pub struct Block {
    pub chain_id: u32,
    pub network: String,
    pub observed_ms: u64,
    pub height: u64,
    pub time_ms: u64,
    pub hash: String,
    pub changes: Vec<Kv>,
    pub executions: Vec<Execution>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub sdk_results: Vec<SdkResult>,
    /// Explicit marker, even when the listener saw no relevant mutations.
    #[serde(skip_serializing_if = "<[String]>::is_empty")]
    pub authority_modules: Box<[String]>,
    /// Selected TxRaw envelopes, private to the chain listener and origin.
    #[serde(skip_serializing_if = "<[SdkResult]>::is_empty")]
    pub authority_txs: Box<[SdkResult]>,
    pub events: Vec<Event>,
    /// Complete native balances, keyed by bech32 address. Only for fallback.
    pub bank: BTreeMap<String, BTreeMap<String, String>>,
    pub contracts: Vec<ContractBalance>,
}
#[derive(Serialize, Deserialize, Clone, Debug)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum Input {
    Block(Block),
    External {
        time_ms: u64,
        signals: Vec<Signal>,
    },
    Health {
        time_ms: u64,
        degraded: Vec<u32>,
        recovered: Vec<u32>,
    },
    Metadata {
        time_ms: u64,
        dictionary: DenomDictionary,
    },
}
impl Input {
    pub fn message_id(&self) -> Result<String> {
        Ok(match self {
            Self::Block(b) => format!("block-{}-{}", b.chain_id, b.height),
            Self::External { signals, .. } => blake3::hash(&serde_json::to_vec(signals)?)
                .to_hex()
                .to_string(),
            _ => blake3::hash(&serde_json::to_vec(self)?)
                .to_hex()
                .to_string(),
        })
    }
}

pub struct Origin {
    db: Db,
    registry: Registry,
    archive: PathBuf,
    // Take the cache out during a write. Failed writes discard tentative IDs.
    denoms: std::sync::Mutex<Option<Denoms>>,
}
impl Origin {
    pub fn open(path: &Path, registry: Registry, archive: PathBuf) -> Result<Self> {
        registry.validate()?;
        let db = Db::open(path)?;
        let mut tx = db.begin(true)?;
        let dictionary = if let Some(bytes) = tx.get(Table::Origin, b"dictionary")? {
            DenomDictionary::decode(bytes.as_slice())?
        } else {
            ensure!(
                tx.number(b"seq")? == 0,
                "cannot promote a read-only replica without origin state"
            );
            ensure!(registry.dictionary.version == 1);
            tx.put(
                Table::Origin,
                b"dictionary",
                &registry.dictionary.encode_to_vec(),
            )?;
            registry.dictionary.clone()
        };
        archive::validate_dictionary(&archive, &dictionary)?;
        for c in &registry.chains {
            let identity = format!("registry/{}", c.id);
            let info = serde_json::to_vec(&(&c.network, c.coin_type, &c.hrp))?;
            if let Some(v) = tx.get(Table::Origin, identity.as_bytes())? {
                ensure!(v == info, "chain identity changed");
            } else {
                tx.put(Table::Origin, identity.as_bytes(), &info)?;
            }
        }
        tx.commit()?;
        // Also repair an interrupted write between commit and materialization.
        archive::publish_dictionary(&archive, &dictionary)?;
        Ok(Self {
            denoms: std::sync::Mutex::new(Some(Denoms::routed(dictionary, &registry))),
            db,
            registry,
            archive,
        })
    }

    pub fn source_seq(&self) -> Result<u64> {
        self.db.begin(false)?.number(b"raw_seq")
    }
    pub fn require_seed(&self) -> Result<()> {
        let tx = self.db.begin(false)?;
        let chains: std::collections::BTreeSet<u32> = serde_json::from_slice(
            &tx.get(Table::Origin, b"seed_chains")?
                .context("an initial state import is required")?,
        )?;
        let enabled = self
            .registry
            .chains
            .iter()
            .filter(|c| c.enabled)
            .map(|c| c.id)
            .collect();
        ensure!(
            tx.number(b"seq")? > 0 && chains == enabled,
            "seeded chains differ from the enabled registry"
        );
        Ok(())
    }
    pub fn pending(&self) -> Result<Option<BlockFrame>> {
        self.db
            .begin(false)?
            .get(Table::Origin, b"outbox")?
            .map(|v| Ok(BlockFrame::decode(&v[..])?))
            .transpose()
    }
    pub fn confirm(&self, seq: u64) -> Result<()> {
        let mut tx = self.db.begin(true)?;
        ensure!(
            seq == tx.number(b"seq")? && tx.get(Table::Origin, b"outbox")?.is_some(),
            "wrong publication acknowledgement"
        );
        tx.delete(Table::Origin, b"outbox")?;
        tx.commit()
    }
    pub fn prepare(&self, source_seq: u64, input: Input) -> Result<Option<BlockFrame>> {
        let mut tx = self.db.begin(true)?;
        ensure!(
            tx.get(Table::Origin, b"outbox")?.is_none(),
            "publish pending frame first"
        );
        ensure!(
            Some(source_seq) == tx.number(b"raw_seq")?.checked_add(1),
            "input gap"
        );
        let mut cache = self
            .denoms
            .lock()
            .map_err(|_| anyhow::anyhow!("dictionary cache poisoned"))?;
        let version = tx.number(b"dict")?.max(1);
        let mut denoms = match cache.take() {
            Some(d) if u64::from(d.dict.version) == version => d,
            _ => {
                let bytes = tx
                    .get(Table::Origin, b"dictionary")?
                    .context("missing dictionary")?;
                Denoms::routed(DenomDictionary::decode(bytes.as_slice())?, &self.registry)
            }
        };
        let mut frame = self.reduce(&mut tx, input, &mut denoms)?;
        let changed = u64::from(denoms.dict.version) != version;
        if let Some(f) = &mut frame {
            f.global_seq = tx
                .number(b"seq")?
                .checked_add(1)
                .context("sequence overflow")?;
            crate::denoms::attach(&tx, f, &denoms.dict)?;
            let bytes = f.encode_to_vec();
            ensure!(bytes.len() <= 16 << 20, "frame too large");
            state::write_frame(&mut tx, f.clone(), Some(&self.archive))?;
            if changed {
                archive::validate_dictionary(&self.archive, &denoms.dict)?;
                tx.put(Table::Origin, b"dictionary", &denoms.dict.encode_to_vec())?;
            }
            tx.put(Table::Origin, b"outbox", &bytes)?;
        }
        tx.put(Table::Sys, b"raw_seq", &source_seq.to_be_bytes())?;
        tx.commit()?;
        if changed {
            archive::publish_dictionary(&self.archive, &denoms.dict)?;
            denoms.committed();
        }
        *cache = Some(denoms);
        Ok(frame)
    }

    fn reduce(
        &self,
        tx: &mut Tx<'_>,
        input: Input,
        denoms: &mut Denoms,
    ) -> Result<Option<BlockFrame>> {
        let mut frame = match input {
            Input::Block(b) => {
                let chain = self.registry.chain(b.chain_id)?;
                ensure!(
                    b.network == chain.network && b.time_ms > 0 && b.height > 0,
                    "block identity mismatch"
                );
                let hash = hex::decode(&b.hash)?;
                ensure!(hash.len() == 32, "block hash required");
                // Keep a bounded history beyond the broker's deduplication window.
                // Both height and hash must match, including after a ring wrap.
                let key = [
                    b"replay/".as_slice(),
                    &(chain.id as u16).to_be_bytes(),
                    &(b.height as u16).to_be_bytes(),
                ]
                .concat();
                let fingerprint = [b.height.to_be_bytes().as_slice(), &hash].concat();
                if let Some(v) = tx.get(Table::Tip, &(chain.id as u16).to_be_bytes())? {
                    let tip = ChainTip::decode(&v[..])?;
                    if (tip.height == b.height && tip.block_hash == hash)
                        || (b.height < tip.height
                            && tx.get(Table::Origin, &key)?.as_ref() == Some(&fingerprint))
                    {
                        return Ok(None);
                    }
                    ensure!(
                        tip.height.checked_add(1) == Some(b.height),
                        "missing or conflicting finalized block"
                    );
                }
                tx.put(Table::Origin, &key, &fingerprint)?;
                project::block(tx, &self.registry, chain, b, denoms)?
            }
            Input::External { time_ms, signals } => {
                ensure!(time_ms > 0 && !signals.is_empty());
                ensure!(
                    signals
                        .iter()
                        .all(|s| matches!(s, Signal::Burn { .. } | Signal::Attestation { .. })),
                    "unexpected external event"
                );
                let journeys = correlation::correlate(tx, signals, time_ms, 0)?;
                if journeys.is_empty() {
                    return Ok(None);
                }
                BlockFrame {
                    time_ms,
                    journeys,
                    ..Default::default()
                }
            }
            Input::Health {
                time_ms,
                degraded,
                recovered,
            } => {
                for id in degraded.iter().chain(&recovered) {
                    self.registry.chain(*id)?;
                }
                BlockFrame {
                    time_ms,
                    mark_degraded: degraded,
                    mark_healthy: recovered,
                    ..Default::default()
                }
            }
            Input::Metadata {
                time_ms,
                dictionary,
            } => {
                ensure!(
                    denoms.dict.version.checked_add(1) == Some(dictionary.version),
                    "dictionary gap"
                );
                ensure!(
                    time_ms > 0
                        && dictionary.entries.iter().all(|e| self
                            .registry
                            .chains
                            .iter()
                            .any(|c| c.id == e.chain_id)),
                    "unknown dictionary chain"
                );
                *denoms = Denoms::routed(dictionary, &self.registry);
                BlockFrame {
                    time_ms,
                    ..Default::default()
                }
            }
        };
        frame.denom_dict_ver = denoms.dict.version;
        Ok(Some(frame))
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Seal {
    complete_chain: u32,
    chunks: u64,
    sha256: String,
}

/// Import complete, height-pinned state in bounded chunks. The partially
/// constructed LMDB is never served; every enabled chain must have a tip.
pub fn seed(
    path: &Path,
    registry: Registry,
    archive: PathBuf,
    input: impl std::io::BufRead,
) -> Result<()> {
    ensure!(
        !path.exists() && !archive.exists(),
        "seed requires new DB and archive directories"
    );
    let dir = tempfile::tempdir_in(path.parent().context("database parent")?)?;
    let objects = tempfile::tempdir_in(archive.parent().context("archive parent")?)?;
    let origin = Origin::open(dir.path(), registry, objects.path().to_owned())?;
    let mut denoms = Denoms::routed(origin.registry.dictionary.clone(), &origin.registry);
    let mut seen = std::collections::BTreeSet::new();
    let mut pending: BTreeMap<u32, (u64, Sha256)> = BTreeMap::new();
    for line in input.lines() {
        let line = line?;
        let block = match serde_json::from_str::<Input>(&line) {
            Ok(Input::Block(block)) => block,
            Ok(_) => anyhow::bail!("expected a state chunk"),
            Err(e) => {
                let Ok(seal) = serde_json::from_str::<Seal>(&line) else {
                    return Err(e.into());
                };
                let (n, hasher) = pending
                    .remove(&seal.complete_chain)
                    .context("unexpected seal")?;
                ensure!(
                    n == seal.chunks && hex::encode(hasher.finalize()) == seal.sha256,
                    "inconsistent seed digest or chunk count"
                );
                seen.insert(seal.complete_chain);
                continue;
            }
        };
        ensure!(!seen.contains(&block.chain_id), "chunk after seal");
        let (count, digest) = pending.entry(block.chain_id).or_default();
        *count += 1;
        digest.update(line.as_bytes());
        digest.update(b"\n");
        let chain = origin.registry.chain(block.chain_id)?;
        ensure!(
            block.network == chain.network
                && block.height > 0
                && block.time_ms > 0
                && hex::decode(&block.hash)?.len() == 32
        );
        ensure!(
            block.executions.is_empty() && block.events.is_empty(),
            "historical events are not an initial state"
        );
        let mut tx = origin.db.begin(true)?;
        let mut frame = project::seed_block(&mut tx, &origin.registry, chain, block, &mut denoms)?;
        frame.denom_dict_ver = denoms.dict.version;
        frame.global_seq = 1;
        state::seed_chunk(&mut tx, frame)?;
        tx.commit()?;
    }
    ensure!(pending.is_empty(), "incomplete state export");
    ensure!(
        !seen.is_empty()
            && origin
                .registry
                .chains
                .iter()
                .filter(|c| c.enabled)
                .all(|c| seen.contains(&c.id)),
        "missing enabled chain"
    );
    let mut tx = origin.db.begin(true)?;
    tx.put(Table::Origin, b"seed_chains", &serde_json::to_vec(&seen)?)?;
    tx.put(Table::Origin, b"dictionary", &denoms.dict.encode_to_vec())?;
    crate::denoms::install(
        &mut tx,
        denoms.dict.version,
        denoms.dict.entries.len().try_into()?,
        &denoms.dict.entries,
    )?;
    tx.commit()?;
    archive::dictionary(objects.path(), denoms.dict)?;
    drop(origin);
    std::fs::rename(objects.path(), archive)?;
    std::fs::rename(dir.path(), path)?;
    Ok(())
}
