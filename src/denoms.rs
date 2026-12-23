//! Small replicated index of public denomination rows. The version and all
//! changed rows share the LMDB transaction that changes the wallet cursor.
//! An older checkpoint can still use the complete dictionary on the CDN.
use crate::{
    archive,
    db::{Table, Tx},
    wire::*,
};
use anyhow::{Context, Result, ensure};
use prost::Message;
use std::collections::BTreeSet;

const VERSION: &[u8] = b"asset_version";
const COUNT: &[u8] = b"asset_count";
pub(crate) const MAX_KNOWN: usize = 128;
fn key(id: u32) -> [u8; 5] {
    let mut key = [0xe1; 5];
    key[1..].copy_from_slice(&id.to_be_bytes());
    key
}

pub(crate) fn attach(tx: &Tx<'_>, frame: &mut BlockFrame, dict: &DenomDictionary) -> Result<()> {
    let prior = tx.number(VERSION)?;
    ensure!(frame.denom_dict_ver == dict.version);
    if prior == u64::from(dict.version) {
        return Ok(());
    }
    frame.denom_count = dict.entries.len().try_into()?;
    if prior == 0 {
        frame.denom_changes = dict.entries.clone();
    } else {
        let raw = tx
            .get(Table::Origin, b"dictionary")?
            .context("missing previous dictionary")?;
        let old = DenomDictionary::decode(raw.as_slice())?;
        ensure!(
            u64::from(old.version) == prior,
            "inconsistent denomination version"
        );
        frame.denom_changes = dict
            .entries
            .iter()
            .enumerate()
            .filter(|(i, entry)| old.entries.get(*i) != Some(*entry))
            .map(|(_, entry)| entry.clone())
            .collect();
    }
    Ok(())
}

fn stored(tx: &Tx<'_>, id: u32) -> Result<(u32, DenomMeta)> {
    let bytes = tx
        .get(Table::Sys, &key(id))?
        .context("missing denomination row")?;
    ensure!(bytes.len() > 4);
    let version = u32::from_be_bytes(bytes[..4].try_into()?);
    let entry = DenomMeta::decode(&bytes[4..])?;
    ensure!(entry.denom_id == id);
    Ok((version, entry))
}

pub(crate) fn install(tx: &mut Tx<'_>, version: u32, total: u32, rows: &[DenomMeta]) -> Result<()> {
    ensure!(version > 0 && total > 0);
    let prior = tx.number(VERSION)?;
    let full = rows.len() == total as usize;
    if !full && prior == 0 {
        // Upgraded reader attached to an old checkpoint, with no base rows.
        // It must not advertise a partially populated dictionary.
        return Ok(());
    }
    ensure!(prior < u64::from(version), "duplicate dictionary update");
    let mut size = if prior == 0 {
        0
    } else {
        u32::try_from(tx.number(COUNT)?)?
    };
    let mut last = 0;
    for row in rows {
        let id = row.denom_id;
        ensure!(
            id > last && id <= total && id <= size.saturating_add(1),
            "invalid denomination order"
        );
        archive::validate_asset(row)?;
        if id <= size {
            let (_, old) = stored(tx, id)?;
            ensure!(
                (row.chain_id, &row.raw_denom, row.decimals)
                    == (old.chain_id, &old.raw_denom, old.decimals),
                "denom identity and scale are immutable"
            );
        }
        let mut value = version.to_be_bytes().to_vec();
        row.encode(&mut value)?;
        tx.put(Table::Sys, &key(id), &value)?;
        last = id;
        size = size.max(id);
    }
    ensure!(size == total, "incomplete dictionary patch");
    tx.put(Table::Sys, COUNT, &u64::from(size).to_be_bytes())?;
    tx.put(Table::Sys, VERSION, &u64::from(version).to_be_bytes())
}

pub(crate) fn apply(
    tx: &mut Tx<'_>,
    version: u32,
    previous: u64,
    total: u32,
    rows: &[DenomMeta],
) -> Result<()> {
    if total > 0 {
        install(tx, version, total, rows)?;
    } else {
        ensure!(rows.is_empty(), "missing dictionary row count");
        if previous != u64::from(version) && tx.number(VERSION)? != 0 {
            // Legacy frames can advance the dictionary through the CDN.
            tx.put(Table::Sys, VERSION, &0_u64.to_be_bytes())?;
        }
    }
    Ok(())
}

pub(crate) fn selected(tx: &Tx<'_>, q: &SyncRequest, reply: &mut SyncResponse) -> Result<()> {
    let v = reply.denom_dict_ver;
    if !q.include_denoms
        || v == 0
        || tx.number(VERSION)? != u64::from(v)
        || q.known_denom_dict_ver > v
    {
        return Ok(());
    }
    let current = q.known_denom_dict_ver == v;
    let known: BTreeSet<_> = q.known_denom_ids.iter().copied().collect();
    let mut wanted = if current {
        BTreeSet::new()
    } else {
        known.clone()
    };
    for c in &reply.chains {
        wanted.extend(c.balances.iter().map(|b| b.denom_id));
        wanted.extend(c.subaccounts.iter().map(|s| s.denom_id));
        wanted.extend(c.staking.iter().map(|s| s.denom_id));
    }
    let count = tx.number(COUNT)?;
    if wanted.len() > 2048 || wanted.last().is_some_and(|id| u64::from(*id) > count) {
        return Ok(());
    }
    let mut total = 0;
    for id in wanted {
        if current && known.contains(&id) {
            continue;
        }
        let (changed, entry) = stored(tx, id)?;
        if !known.contains(&id) || changed > q.known_denom_dict_ver {
            total += entry.encoded_len();
            if total > 1 << 20 {
                reply.denoms.clear();
                return Ok(());
            }
            reply.denoms.push(entry);
        }
    }
    reply.denoms_current = true;
    Ok(())
}
