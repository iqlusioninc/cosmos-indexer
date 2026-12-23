//! Stable numeric IDs are registry data, never derived from network names.
use crate::{state, wire::*};
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Debug, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields, default)]
pub struct Chain {
    pub id: u32,
    pub network: String,
    pub hrp: String,
    pub coin_type: u32,
    pub bond: String,
    pub adapter: String,
    /// Opt in only after verifying the classic SDK staking and distribution
    /// store layout. Comet balances always come from AllBalances.
    pub comet_staking: bool,
    /// Sorted, verified SDK store adapters. Disabled until explicitly enabled.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub authority: Vec<String>,
    /// Injective can use either the streaming plugin or event-directed reads.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub comet_authority: bool,
    pub enabled: bool,
    /// Map transfer/channel-N to a configured counterparty numeric id.
    pub channels: BTreeMap<String, u32>,
    /// Verified deployment-specific prefix for deposits, in hexadecimal.
    pub deposit_prefix: String,
    /// Assets mapped by dYdX asset ID.
    pub assets: BTreeMap<u32, String>,
    pub mts: Vec<String>,
    pub cctp_denom: String,
    /// Allowlisted CW20 and non-MTS ERC20 contracts mapped to distinct raw denoms.
    pub contracts: BTreeMap<String, String>,
    pub ignore: Vec<String>,
}

impl Chain {
    pub fn partial_authority(&self) -> bool {
        self.uses_bank_queries() || self.comet_authority
    }

    pub fn tracks(&self, module: &str) -> bool {
        self.authority.iter().any(|m| m == module)
    }

    pub fn uses_bank_queries(&self) -> bool {
        self.adapter == "comet"
    }

    pub fn raw(&self, address: &str) -> Result<Vec<u8>> {
        if self.coin_type == 60
            && let Some(raw) = address.strip_prefix("0x")
        {
            ensure!(raw.len() == 40);
            return Ok(hex::decode(raw)?);
        }
        let (hrp, raw) = bech32::decode(address)?;
        ensure!(
            hrp.as_str() == self.hrp && matches!(raw.len(), 20 | 32),
            "unexpected address"
        );
        ensure!(
            bech32::encode::<bech32::Bech32>(hrp, &raw)? == address,
            "invalid address encoding"
        );
        Ok(raw)
    }
    pub fn key(&self, address: &str) -> Result<Vec<u8>> {
        state::address(self.coin_type, &self.raw(address)?)
    }
    pub fn label(&self, raw: &[u8]) -> Result<String> {
        Ok(bech32::encode::<bech32::Bech32>(
            bech32::Hrp::parse(&self.hrp)?,
            raw,
        )?)
    }
    pub fn ignored(&self, raw: &[u8]) -> bool {
        !self.ignore.is_empty() && self.ignore.contains(&hex::encode(raw))
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Registry {
    pub chains: Vec<Chain>,
    pub dictionary: DenomDictionary,
}
impl Registry {
    pub fn load(path: &std::path::Path) -> Result<Self> {
        let config: Self = serde_json::from_slice(&std::fs::read(path)?)?;
        config.validate()?;
        Ok(config)
    }
    pub fn validate(&self) -> Result<()> {
        let mut ids = BTreeSet::new();
        let mut names = BTreeSet::new();
        for c in &self.chains {
            ensure!(
                (1..=65535).contains(&c.id)
                    && ids.insert(c.id)
                    && !c.network.is_empty()
                    && names.insert(&c.network)
            );
            ensure!(!c.bond.is_empty() && c.coin_type > 0);
            bech32::Hrp::parse(&c.hrp)?;
            ensure!(matches!(
                c.adapter.as_str(),
                "adr038" | "injective" | "dydx" | "comet"
            ));
            ensure!(
                !c.comet_staking || c.uses_bank_queries(),
                "comet_staking requires the comet adapter"
            );
            ensure!(
                !c.comet_authority || (c.adapter == "injective" && !c.authority.is_empty()),
                "comet_authority is only needed for Injective fallback"
            );
            ensure!(
                c.authority.windows(2).all(|pair| pair[0] < pair[1])
                    && c.authority
                        .iter()
                        .all(|m| matches!(m.as_str(), "auth" | "authz" | "feegrant" | "withdraw")),
                "authority must be a sorted subset of auth, authz, feegrant, withdraw"
            );
            if c.enabled && c.adapter == "injective" {
                ensure!(
                    c.coin_type == 60 && !hex::decode(&c.deposit_prefix)?.is_empty(),
                    "verify Injective deposit prefix"
                );
            }
            for (contract, denom) in &c.contracts {
                ensure!(
                    !c.mts.iter().any(|a| a.eq_ignore_ascii_case(contract)),
                    "MTS must be bank-only"
                );
                ensure!(
                    denom.starts_with("cw20:") || denom.starts_with("erc20:"),
                    "contract denom namespace"
                );
            }
            ensure!(
                c.ignore
                    .iter()
                    .all(|k| hex::decode(k).is_ok_and(|v| matches!(v.len(), 20 | 32)))
            );
        }
        for c in &self.chains {
            ensure!(
                c.channels
                    .values()
                    .all(|id| ids.contains(id) && *id != c.id)
            );
        }
        ensure!(
            self.dictionary
                .entries
                .iter()
                .all(|e| ids.contains(&e.chain_id))
        );
        Ok(())
    }
    pub fn chain(&self, id: u32) -> Result<&Chain> {
        self.chains
            .iter()
            .find(|c| c.id == id && c.enabled)
            .context("disabled or unknown chain")
    }
}

pub struct Denoms {
    pub dict: DenomDictionary,
    lookup: BTreeMap<(u32, String), u32>,
    vouchers: BTreeMap<(u32, String), DenomMeta>,
    dirty: bool,
}
impl Denoms {
    pub fn new(dict: DenomDictionary) -> Self {
        let lookup = dict
            .entries
            .iter()
            .map(|e| ((e.chain_id, e.raw_denom.clone()), e.denom_id))
            .collect();
        Self {
            dict,
            lookup,
            vouchers: BTreeMap::new(),
            dirty: false,
        }
    }
    /// Compute possible bank hashes once per registry load. No transfer event
    /// or unsolicited token metadata can introduce a display name or scale.
    /// Derive one hop from each explicitly configured origin, including any
    /// configured, hash-checked multi-hop trace. Never recurse over new rows.
    pub(super) fn routed(dict: DenomDictionary, registry: &Registry) -> Self {
        let mut result = Self::new(dict);
        for destination in registry.chains.iter().filter(|c| c.enabled) {
            for (prefix, &other) in &destination.channels {
                let Some(channel) = prefix.strip_prefix("transfer/channel-") else {
                    continue;
                };
                if !channel
                    .parse::<u64>()
                    .is_ok_and(|n| n.to_string() == channel)
                {
                    continue;
                }
                let Ok(source) = registry.chain(other) else {
                    continue;
                };
                if !source.channels.iter().any(|(route, id)| {
                    *id == destination.id && route.starts_with("transfer/channel-")
                }) {
                    continue;
                }
                for entry in registry
                    .dictionary
                    .entries
                    .iter()
                    .filter(|e| e.chain_id == other)
                {
                    let Some(&id) = result.lookup.get(&(other, entry.raw_denom.clone())) else {
                        continue;
                    };
                    // Use the current approved metadata including lifecycle
                    // changes, even if the registry still holds version one.
                    let Some(base) = result.dict.entries.get(id.saturating_sub(1) as usize) else {
                        continue;
                    };
                    let denom = &base.raw_denom;
                    if base.symbol.is_empty()
                        || denom.starts_with("dydx:")
                        || denom.starts_with("cw20:")
                        || source.contracts.values().any(|d| d == denom)
                    {
                        continue;
                    }
                    let path = if denom.starts_with("ibc/") {
                        if base.ibc_trace.is_empty() {
                            continue;
                        }
                        &base.ibc_trace
                    } else {
                        denom
                    };
                    let trace = format!("{prefix}/{path}");
                    let raw = format!(
                        "ibc/{}",
                        hex::encode_upper(Sha256::digest(trace.as_bytes()))
                    );
                    let key = (destination.id, raw.clone());
                    if result.lookup.contains_key(&key) {
                        continue;
                    }
                    let mut voucher = base.clone();
                    voucher.chain_id = destination.id;
                    voucher.raw_denom = raw;
                    voucher.ibc_trace = trace;
                    if voucher.lifecycle == "ACTIVE_CANONICAL" {
                        voucher.lifecycle = "ACTIVE".into();
                    }
                    result.vouchers.insert(key, voucher);
                }
            }
        }
        result
    }
    pub(super) fn committed(&mut self) {
        self.dirty = false;
    }
    pub fn id(&mut self, chain: u32, raw: &str) -> Result<u32> {
        ensure!(
            !raw.is_empty() && raw.len() <= 256 && raw.bytes().all(|b| b.is_ascii_graphic()),
            "invalid denomination"
        );
        let key = (chain, raw.to_owned());
        if let Some(id) = self.lookup.get(&key) {
            return Ok(*id);
        }
        if !self.dirty {
            self.dict.version = self
                .dict
                .version
                .checked_add(1)
                .context("dictionary exhausted")?;
            self.dirty = true;
        }
        let id = u32::try_from(self.dict.entries.len() + 1)?;
        let mut entry = self.vouchers.remove(&key).unwrap_or_else(|| DenomMeta {
            chain_id: chain,
            raw_denom: raw.into(),
            lifecycle: "ACTIVE".into(),
            ..Default::default()
        });
        entry.denom_id = id;
        self.dict.entries.push(entry);
        self.lookup.insert(key, id);
        Ok(id)
    }
    pub fn lookup(&self, id: u32) -> Result<&DenomMeta> {
        self.dict
            .entries
            .get(id.checked_sub(1).context("invalid denom")? as usize)
            .context("missing denom")
    }
}
