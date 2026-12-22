//! Daily bottom-k samples over distinct native bank owners. Private inputs and
//! candidate files stay at the origin. Reports contain only aggregate counts.
use crate::{
    db::Db,
    origin::{Block, project::bank_key, registry::Chain},
    state,
    wire::{DenomDictionary, SyncRequest},
};
use anyhow::{Context, Result, ensure};
use prost::Message;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    io::Write,
    path::{Path, PathBuf},
};

pub const DAY_MS: u64 = 86400000;
pub const MAX_SAMPLE: usize = 10000;
pub type Balances = BTreeMap<String, String>;

#[derive(Serialize, Deserialize)]
struct Saved {
    day: u64,
    chain: u32,
    owners: Vec<String>,
}
struct Sample {
    day: u64,
    height: u64,
    dirty: bool,
    owners: BTreeMap<[u8; 32], Vec<u8>>,
}
fn path(dir: &Path, id: u32, day: u64) -> PathBuf {
    dir.join(format!("chain-{id}-{}.json", day % 3))
}
pub fn load(dir: &Path, chain: &Chain, day: u64) -> Result<Vec<String>> {
    let data: Saved = serde_json::from_slice(&std::fs::read(path(dir, chain.id, day))?)?;
    ensure!(
        data.chain == chain.id && data.day == day,
        "wrong audit day or chain"
    );
    ensure!(data.owners.len() <= MAX_SAMPLE);
    let mut unique = BTreeSet::new();
    for owner in &data.owners {
        let raw = chain.raw(owner)?;
        ensure!(
            !chain.ignored(&raw) && unique.insert(raw),
            "excluded or duplicate account in audit sample"
        );
    }
    Ok(data.owners)
}
impl Sample {
    fn add(&mut self, chain: &Chain, raw: &[u8], limit: usize) {
        if chain.ignored(raw) {
            return;
        }
        let hash = *blake3::Hasher::new()
            .update(b"cosmos-indexer:sample:v1")
            .update(&self.day.to_be_bytes())
            .update(&chain.id.to_be_bytes())
            .update(raw)
            .finalize()
            .as_bytes();
        if self.owners.len() == limit
            && self
                .owners
                .last_key_value()
                .is_some_and(|(h, _)| *h <= hash)
        {
            return;
        }
        if self.owners.insert(hash, raw.to_vec()).is_none() {
            self.dirty = true;
            if self.owners.len() > limit {
                self.owners.pop_last();
            }
        }
    }
    fn save(&mut self, dir: &Path, chain: &Chain) -> Result<()> {
        if !self.dirty {
            return Ok(());
        }
        let saved = Saved {
            day: self.day,
            chain: chain.id,
            owners: self
                .owners
                .values()
                .map(|raw| chain.label(raw))
                .collect::<Result<_>>()?,
        };
        let mut tmp = tempfile::NamedTempFile::new_in(dir)?;
        tmp.write_all(&serde_json::to_vec(&saved)?)?;
        tmp.as_file().sync_all()?;
        tmp.persist(path(dir, chain.id, self.day))?;
        std::fs::File::open(dir)?.sync_all()?;
        self.dirty = false;
        Ok(())
    }
}

pub struct Sampler {
    dir: PathBuf,
    limit: usize,
    chains: BTreeMap<u32, Sample>,
}
impl Sampler {
    pub fn new(dir: PathBuf, limit: usize) -> Result<Self> {
        ensure!((1..=MAX_SAMPLE).contains(&limit));
        std::fs::create_dir_all(&dir)?;
        Ok(Self {
            dir,
            limit,
            chains: Default::default(),
        })
    }
    pub fn flush(&mut self, registry: &crate::origin::registry::Registry) -> Result<()> {
        for (id, sample) in &mut self.chains {
            sample.save(&self.dir, registry.chain(*id)?)?;
        }
        Ok(())
    }
    pub fn observe(&mut self, chain: &Chain, b: &Block) -> Result<()> {
        ensure!(chain.id == b.chain_id && chain.network == b.network);
        let day = b.time_ms / DAY_MS;
        if let Some(sample) = self.chains.get_mut(&chain.id) {
            if day < sample.day || (day == sample.day && b.height <= sample.height) {
                return Ok(());
            }
            if day != sample.day {
                sample.save(&self.dir, chain)?;
                self.chains.remove(&chain.id);
            }
        }
        if !self.chains.contains_key(&chain.id) {
            let mut sample = Sample {
                day,
                height: 0,
                dirty: false,
                owners: Default::default(),
            };
            let file = path(&self.dir, chain.id, day);
            if file.try_exists()? {
                let old: Saved = serde_json::from_slice(&std::fs::read(file)?)?;
                ensure!(old.chain == chain.id && old.day <= day);
                if old.day == day {
                    for owner in old.owners {
                        sample.add(chain, &chain.raw(&owner)?, self.limit);
                    }
                    sample.dirty = false;
                }
            }
            self.chains.insert(chain.id, sample);
        }
        let sample = self.chains.get_mut(&chain.id).unwrap();
        for change in &b.changes {
            if change.store == "bank" && change.key.starts_with("02") {
                sample.add(chain, bank_key(&hex::decode(&change.key)?)?.0, self.limit);
            }
        }
        for owner in b.bank.keys() {
            sample.add(chain, &chain.raw(owner)?, self.limit);
        }
        // No fsync per block. A crash can lose at most the last 63 blocks
        // of sampling activity. The indexing cursor is independent.
        if sample.height == 0 || b.height.is_multiple_of(64) {
            sample.save(&self.dir, chain)?;
        }
        sample.height = b.height;
        Ok(())
    }
}

pub struct Auditor<'a> {
    pub db: &'a Db,
    pub archive: &'a Path,
    pub dictionary: Option<DenomDictionary>,
}
impl Auditor<'_> {
    pub fn snapshot(&mut self, chain: &Chain, owner: &str) -> Result<(u64, Balances)> {
        let response = state::sync(
            self.db,
            &SyncRequest {
                addr_keys: vec![chain.key(owner)?],
                include_tips: true,
                ..Default::default()
            },
        )?;
        let tip = response
            .tips
            .into_iter()
            .find(|t| t.chain_id == chain.id)
            .context("chain not initialized")?;
        let version = response.denom_dict_ver;
        if self
            .dictionary
            .as_ref()
            .is_none_or(|d| d.version != version)
        {
            let file = self.archive.join(format!("denoms/v{version}.pb"));
            let dict = DenomDictionary::decode(std::fs::read(file)?.as_slice())?;
            ensure!(dict.version == version);
            self.dictionary = Some(dict);
        }
        let dict = self.dictionary.as_ref().unwrap();
        let mut result = Balances::new();
        for delta in response
            .chains
            .into_iter()
            .filter(|c| c.chain_id == chain.id)
        {
            for b in delta.balances {
                let id = b.denom_id.checked_sub(1).context("zero denom")?;
                let e = dict.entries.get(id as usize).context("missing denom")?;
                ensure!(e.denom_id == b.denom_id && e.chain_id == chain.id);
                // Exclude only allowlisted query-only assets. MTS remains in bank.
                if !chain.contracts.values().any(|v| v == &e.raw_denom) {
                    let amount = num_bigint::BigUint::from_bytes_be(&b.amount);
                    ensure!(
                        result
                            .insert(e.raw_denom.clone(), amount.to_string())
                            .is_none()
                    );
                }
            }
        }
        Ok((tip.height, result))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        origin::{Kv, registry::Registry},
        wire::*,
    };
    #[test]
    fn bounded_sample_is_stable_across_restarts_duplicates_and_days() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let registry = Registry::load(Path::new("examples/registry.json"))?;
        let chain = registry.chain(1)?;
        let mut block = Block {
            chain_id: 1,
            network: chain.network.clone(),
            time_ms: DAY_MS * 4,
            height: 1,
            ..Default::default()
        };
        for n in 0..50 {
            block.changes.push(Kv {
                store: "bank".into(),
                key: format!("0214{}61", hex::encode([n; 20])),
                ..Default::default()
            });
        }
        let mut sampler = Sampler::new(tmp.path().into(), 7)?;
        sampler.observe(chain, &block)?;
        let saved = load(tmp.path(), chain, 4)?;
        assert_eq!(saved.len(), 7);
        block.changes.reverse();
        block.height = 64;
        Sampler::new(tmp.path().into(), 7)?.observe(chain, &block)?;
        assert_eq!(load(tmp.path(), chain, 4)?, saved);
        assert!(load(tmp.path(), chain, 1).is_err());
        block.time_ms += DAY_MS;
        sampler.observe(chain, &block)?;
        assert_ne!(load(tmp.path(), chain, 5)?, saved);
        Ok(())
    }
    #[test]
    fn partial_day_can_be_flushed_and_duplicate_samples_are_rejected() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let registry = Registry::load(Path::new("examples/registry.json"))?;
        let chain = registry.chain(1)?;
        let mut s = Sampler::new(tmp.path().into(), 10)?;
        for i in [1, 2] {
            s.observe(
                chain,
                &Block {
                    chain_id: chain.id,
                    network: chain.network.clone(),
                    height: i,
                    time_ms: DAY_MS * 4,
                    changes: vec![Kv {
                        store: "bank".into(),
                        key: format!("0214{}61", hex::encode([i as u8; 20])),
                        ..Default::default()
                    }],
                    ..Default::default()
                },
            )?;
        }
        assert_eq!(load(tmp.path(), chain, 4)?.len(), 1);
        s.flush(&registry)?;
        let saved = load(tmp.path(), chain, 4)?;
        assert_eq!(saved.len(), 2);
        let forged = Saved {
            day: 4,
            chain: 1,
            owners: vec![saved[0].clone(), saved[0].clone()],
        };
        std::fs::write(path(tmp.path(), 1, 4), serde_json::to_vec(&forged)?)?;
        assert!(load(tmp.path(), chain, 4).is_err());
        Ok(())
    }
    #[test]
    fn exact_height_bank_snapshot_includes_mts_and_omits_contract_assets() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let registry = Registry::load(Path::new("examples/registry.json"))?;
        let mut chain = registry.chain(4)?.clone();
        chain
            .contracts
            .insert("example".into(), "erc20:custom".into());
        let mut dict = registry.dictionary;
        dict.entries.push(DenomMeta {
            chain_id: 4,
            denom_id: 8,
            raw_denom: "erc20:custom".into(),
            lifecycle: "ACTIVE".into(),
            ..Default::default()
        });
        crate::archive::dictionary(tmp.path(), dict)?;
        let db = Db::open(&tmp.path().join("db"))?;
        let owner = chain.label(&[1; 20])?;
        let delta = ChainDelta {
            addr_key: chain.key(&owner)?,
            chain_id: 4,
            balances: [5, 8]
                .into_iter()
                .map(|id| Balance {
                    denom_id: id,
                    amount: 99u128.to_be_bytes().to_vec(),
                })
                .collect(),
            ..Default::default()
        };
        state::apply(
            &db,
            BlockFrame {
                global_seq: 1,
                height: 12,
                chain_id: 4,
                changes: vec![delta],
                denom_dict_ver: 1,
                ..Default::default()
            },
        )?;
        let mut audit = Auditor {
            db: &db,
            archive: tmp.path(),
            dictionary: None,
        };
        assert_eq!(
            audit.snapshot(&chain, &owner)?,
            (12, BTreeMap::from([("erc20:demo".into(), "99".into())]))
        );
        Ok(())
    }
}
