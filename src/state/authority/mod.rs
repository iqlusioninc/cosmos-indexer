//! Per-chain authority is independent of portfolio ownership. An indexed key
//! can control several stable accounts. Never merge their assets or grants.
use super::{Changes, chain_id};
use crate::{
    db::{Db, Table, Tx},
    wire::*,
};
use anyhow::{Context, Result, ensure};
use prost::Message;
use std::collections::BTreeSet;

mod read;
pub(super) use read::summary;
pub use read::{Lookup, query, valid};

const COVERAGE: &[u8] = b"authority/chain/";
const ENABLED: &[u8] = b"authority/since";
const MAX_ROW: usize = 256 * 1024;

fn watch(key: &[u8]) -> Vec<u8> {
    [b"authority/account/".as_slice(), key].concat()
}

pub fn subscribe(keys: &mut BTreeSet<Vec<u8>>, owners: &[Vec<u8>]) {
    keys.insert(ENABLED.to_vec());
    keys.extend(owners.iter().map(|k| watch(k)));
}
pub(super) fn changed(tx: &Tx<'_>, owners: &[Vec<u8>], since: u64) -> Result<bool> {
    if tx.number(ENABLED)? > since {
        return Ok(true);
    }
    for k in owners {
        if tx.number(&watch(k))? > since {
            return Ok(true);
        }
    }
    Ok(false)
}

fn owner_prefix(key: &[u8], id: u32) -> Result<Vec<u8>> {
    ensure!(key.len() == 16);
    Ok([key, &chain_id(id)?].concat())
}
pub(crate) fn current(tx: &Tx<'_>, owner: &[u8], chain: u32) -> Result<Option<AccountKey>> {
    tx.get(Table::AccountKeys, &owner_prefix(owner, chain)?)?
        .map(|b| AccountKey::decode(&b[..]).map_err(Into::into))
        .transpose()
}

fn key_for(c: &AuthorityCoverage, label: &str) -> Result<Vec<u8>> {
    let (hrp, raw) = bech32::decode(label)?;
    ensure!(
        hrp.as_str() == c.hrp && bech32::encode::<bech32::Bech32>(hrp, &raw)? == label,
        "wrong authority address"
    );
    super::address(c.coin_type, &raw)
}
fn index(c: &AuthorityCoverage, label: &str) -> Result<Vec<u8>> {
    owner_prefix(&key_for(c, label)?, c.chain_id)
}
fn activation(height: u64, slot: u64) -> [u8; 16] {
    // Descending order for a single SET_RANGE seek at an arbitrary point.
    let mut out = [0; 16];
    out[..8].copy_from_slice(&(!height).to_be_bytes());
    out[8..].copy_from_slice(&(!slot).to_be_bytes());
    out
}
fn same_binding(a: &AccountKey, b: &AccountKey) -> bool {
    a.addr_key == b.addr_key
        && a.address == b.address
        && a.chain_id == b.chain_id
        && a.key_type == b.key_type
        && a.key_bytes == b.key_bytes
        && a.natural_address == b.natural_address
        && a.removed == b.removed
}
fn validate_key(c: &AuthorityCoverage, k: &AccountKey) -> Result<()> {
    ensure!(
        c.modules.iter().any(|v| v == "auth")
            && k.chain_id == c.chain_id
            && k.addr_key == key_for(c, &k.address)?
            && k.height == c.height
            && k.encoded_len() <= MAX_ROW
            && !k.witnessed_before
            && (k.ordered || k.tx_index == 0)
            && (k.key_type.is_empty() == k.key_bytes.is_empty())
            && (!k.removed || k.key_type.is_empty())
            && (!k.key_type.is_empty() || k.natural_address.is_empty()),
        "invalid account key"
    );
    if !k.natural_address.is_empty() {
        key_for(c, &k.natural_address)?;
    }
    Ok(())
}
fn reverse(c: &AuthorityCoverage, k: &AccountKey) -> Result<Option<Vec<u8>>> {
    if k.natural_address.is_empty() || k.natural_address == k.address {
        return Ok(None);
    }
    let mut p = index(c, &k.natural_address)?;
    p.extend_from_slice(&k.addr_key);
    Ok(Some(p))
}

struct Writer<'a, 'db> {
    tx: &'a mut Tx<'db>,
    scope: AuthorityCoverage,
    touched: BTreeSet<Vec<u8>>,
}
impl Writer<'_, '_> {
    fn bind(&mut self, key: AccountKey) -> Result<()> {
        let c = &self.scope;
        validate_key(c, &key)?;
        let prefix = owner_prefix(&key.addr_key, key.chain_id)?;
        if let Some(old) = current(self.tx, &key.addr_key, key.chain_id)? {
            if same_binding(&old, &key) {
                return Ok(());
            }
            ensure!(
                key.ordered || key.removed || old.key_type.is_empty() || c.partial,
                "changed authentication key without an ordered rotation"
            );
            if let Some(ptr) = reverse(c, &old)? {
                self.tx.delete(Table::Controlled, &ptr)?;
                self.touched.insert(ptr[..16].to_vec());
            }
        } else if key.removed {
            return Ok(());
        }
        let bytes = key.encode_to_vec();
        if key.removed {
            self.tx.delete(Table::AccountKeys, &prefix)?;
        } else {
            self.tx.put(Table::AccountKeys, &prefix, &bytes)?;
            if let Some(ptr) = reverse(c, &key)? {
                self.tx.put(Table::Controlled, &ptr, &prefix)?;
                self.touched.insert(ptr[..16].to_vec());
            }
        }
        let slot = if key.ordered {
            u64::from(key.tx_index) + 1
        } else {
            u64::MAX
        };
        let history = [prefix.as_slice(), &activation(key.height, slot)].concat();
        self.tx.put(Table::KeyHistory, &history, &bytes)?;
        self.touched.insert(key.addr_key);
        Ok(())
    }
    fn rotate(&mut self, r: KeyRotation) -> Result<()> {
        let [old, new] = r.keys.as_slice() else {
            anyhow::bail!("rotation needs both keys")
        };
        let c = &self.scope;
        validate_key(c, old)?;
        validate_key(c, new)?;
        ensure!(
            old.ordered
                && new.ordered
                && old.tx_index == new.tx_index
                && old.addr_key == new.addr_key
                && old.address == new.address
                && !old.key_type.is_empty()
                && !new.key_type.is_empty()
                && !old.natural_address.is_empty()
                && !new.natural_address.is_empty()
                && r.tx_hash.len() == 32
                && r.time_ms == c.time_ms
                && r.encoded_len() <= MAX_ROW
                && (old.key_type != new.key_type || old.key_bytes != new.key_bytes),
            "invalid key rotation"
        );
        if let Some(prior) = current(self.tx, &old.addr_key, old.chain_id)? {
            ensure!(
                prior.key_type.is_empty() || same_binding(&prior, old),
                "rotation previous key mismatch"
            );
        }
        let prefix = owner_prefix(&old.addr_key, old.chain_id)?;
        let history = [
            prefix.as_slice(),
            &activation(c.height, u64::from(new.tx_index) + 1),
        ]
        .concat();
        self.tx
            .put(Table::Rotations, &history, &r.encode_to_vec())?;
        self.bind(new.clone())
    }
    fn permission(&mut self, p: Permission) -> Result<()> {
        let c = &self.scope;
        ensure!(
            p.chain_id == c.chain_id
                && p.height == c.height
                && c.modules.contains(&p.kind)
                && p.encoded_len() <= MAX_ROW
                && (p.removed || !p.authorization_type.is_empty())
                && match p.kind.as_str() {
                    "authz" => p.message_type.starts_with('/') && p.message_type.len() <= 512,
                    "feegrant" => p.message_type.is_empty(),
                    _ => false,
                },
            "invalid authority grant"
        );
        let a = index(c, &p.granter)?;
        let b = index(c, &p.grantee)?;
        let kind = blake3::hash(p.message_type.as_bytes());
        let id = [a.as_slice(), &b[..16], kind.as_bytes()].concat();
        let rev = [b.as_slice(), &a[..16], kind.as_bytes()].concat();
        let expiry = |ms: u64| [&a[16..], &ms.to_be_bytes(), id.as_slice()].concat();
        let previous = self.tx.get(Table::Granted, &id)?;
        if let Some(raw) = &previous {
            let old = Permission::decode(raw.as_slice())?;
            if old.expires_ms > 0 {
                self.tx.delete(Table::Expiry, &expiry(old.expires_ms))?;
            }
        }
        if p.removed || (p.expires_ms > 0 && p.expires_ms <= c.time_ms) {
            if previous.is_none() {
                return Ok(());
            }
            self.tx.delete(Table::Granted, &id)?;
            self.tx.delete(Table::Received, &rev)?;
        } else {
            self.tx.put(Table::Granted, &id, &p.encode_to_vec())?;
            self.tx.put(Table::Received, &rev, &id)?;
            if p.expires_ms > 0 {
                self.tx.put(Table::Expiry, &expiry(p.expires_ms), &[1])?;
            }
        }
        self.touched.insert(a[..16].to_vec());
        self.touched.insert(b[..16].to_vec());
        Ok(())
    }
    // Expiration is based on committed chain time. Do not wait for a chain's
    // periodic pruning queue. Replacements remove their old deadlines.
    fn expire(&mut self) -> Result<()> {
        let prefix = chain_id(self.scope.chain_id)?;
        loop {
            let mut due = Vec::new();
            self.tx.scan(Table::Expiry, &prefix, |k, _| {
                ensure!(k.len() == 76);
                if u64::from_be_bytes(k[2..10].try_into()?) > self.scope.time_ms {
                    return Ok(false);
                }
                due.push(k[10..].to_vec());
                Ok(due.len() < 128)
            })?;
            if due.is_empty() {
                break;
            }
            for id in due {
                let raw = self
                    .tx
                    .get(Table::Granted, &id)?
                    .context("missing expiring grant")?;
                let mut row = Permission::decode(raw.as_slice())?;
                ensure!(row.expires_ms > 0 && row.expires_ms <= self.scope.time_ms);
                row.height = self.scope.height;
                row.removed = true;
                self.permission(row)?;
            }
        }
        Ok(())
    }
    fn withdrawal(&mut self, w: Withdrawal) -> Result<()> {
        let c = &self.scope;
        ensure!(
            c.modules.iter().any(|s| s == "withdraw")
                && w.chain_id == c.chain_id
                && w.height == c.height
        );
        let a = index(c, &w.delegator)?;
        if w.recipient.is_empty() || w.delegator == w.recipient {
            self.tx.delete(Table::Withdrawal, &a)?;
        } else {
            key_for(c, &w.recipient)?;
            self.tx.put(Table::Withdrawal, &a, &w.encode_to_vec())?;
        }
        self.touched.insert(a[..16].to_vec());
        Ok(())
    }
    fn action(&mut self, m: AuthorityAction) -> Result<()> {
        let c = &self.scope;
        ensure!(
            m.chain_id == c.chain_id
                && m.height == c.height
                && m.time_ms == c.time_ms
                && m.tx_hash.len() == 32
                && m.encoded_len() < 4096
                && matches!(
                    m.action.as_str(),
                    "grant" | "revoke" | "execute" | "allow_fees" | "revoke_fees" | "set_withdraw"
                )
                && !(m.granter.is_empty() && m.grantee.is_empty()),
            "invalid authority activity"
        );
        let bytes = m.encode_to_vec();
        for who in [&m.granter, &m.grantee] {
            if who.is_empty() {
                continue;
            }
            let mut id = index(c, who)?;
            self.touched.insert(id[..16].to_vec());
            id.extend_from_slice(&activation(c.height, u64::from(m.tx_index)));
            id.extend_from_slice(&(!m.msg_index).to_be_bytes());
            id.extend_from_slice(&(!m.inner_index).to_be_bytes());
            self.tx.put(Table::AuthorityActions, &id, &bytes)?;
        }
        Ok(())
    }
}

pub(super) fn apply(
    tx: &mut Tx<'_>,
    tip: &ChainTip,
    mut updates: Vec<Authority>,
    seed: bool,
    seq: u64,
    changed: &mut Changes,
) -> Result<()> {
    let key = [COVERAGE, &chain_id(tip.chain_id)?].concat();
    let old = tx.get(Table::Sys, &key)?;
    if updates.is_empty() {
        ensure!(old.is_none(), "authority capture disappeared");
        return Ok(());
    }
    ensure!(updates.len() == 1);
    let mut input = updates.pop().unwrap();
    ensure!(
        input.chains.len() == 1
            && input.controlled.is_empty()
            && input.received.is_empty()
            && !input.truncated
            && input.global_seq == 0
            && input.next_cursor.is_empty()
            && input.revision == 0,
        "invalid authority update"
    );
    let mut c = input.chains.pop().unwrap();
    ensure!(
        c.chain_id == tip.chain_id
            && c.height == tip.height
            && c.time_ms == tip.time_ms
            && !c.network.is_empty()
            && c.network.len() <= 128
            && !c.hrp.is_empty()
            && c.coin_type > 0
            && !c.modules.is_empty()
            && c.modules.windows(2).all(|p| p[0] < p[1])
            && c.modules
                .iter()
                .all(|s| matches!(s.as_str(), "auth" | "authz" | "withdraw" | "feegrant"))
            && c.since_height == 0
            && !c.seeded,
        "invalid authority scope"
    );
    if let Some(raw) = old {
        let prior = AuthorityCoverage::decode(raw.as_slice())?;
        ensure!(
            prior.modules == c.modules
                && prior.network == c.network
                && prior.hrp == c.hrp
                && prior.coin_type == c.coin_type
                && prior.partial == c.partial,
            "authority coverage changed, reseed"
        );
        c.since_height = prior.since_height;
        c.seeded = prior.seeded;
    } else {
        c.since_height = c.height;
        c.seeded = seed;
        tx.put(Table::Sys, ENABLED, &seq.to_be_bytes())?;
        changed.keys.insert(ENABLED.to_vec());
    }
    tx.put(Table::Sys, &key, &c.encode_to_vec())?;
    let mut writer = Writer {
        tx,
        scope: c,
        touched: Default::default(),
    };
    ensure!(!seed || (input.actions.is_empty() && input.rotations.is_empty()));
    let mut previous = None;
    for r in input.rotations {
        let slot = r.keys.first().context("missing rotation key")?.tx_index;
        ensure!(
            previous.is_none_or(|index| index < slot),
            "unordered key rotation"
        );
        previous = Some(slot);
        writer.rotate(r)?;
    }
    for k in input.keys {
        ensure!(!k.ordered);
        writer.bind(k)?;
    }
    for g in input.granted {
        writer.permission(g)?;
    }
    for w in input.withdrawals {
        writer.withdrawal(w)?;
    }
    for a in input.actions {
        writer.action(a)?;
    }
    if !seed {
        writer.expire()?;
    }
    for owner in writer.touched {
        let k = watch(&owner);
        writer.tx.put(Table::Sys, &k, &seq.to_be_bytes())?;
        changed.keys.insert(k);
    }
    Ok(())
}
