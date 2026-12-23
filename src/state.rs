//! Deterministic BlockFrame application and MVCC reads. Only the transport
//! assigns sequence numbers. All tables, including the tip, commit together.
use crate::{
    archive,
    db::{Db, Table, Tx},
    wire::*,
};
use anyhow::{Result, ensure};
use prost::Message;
pub mod authority;
pub(crate) mod balances;
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
};

pub fn address(coin: u32, raw: &[u8]) -> Result<Vec<u8>> {
    ensure!(matches!(raw.len(), 20 | 32));
    let mut h = blake3::Hasher::new();
    h.update(b"cosmos-edge:v1")
        .update(&coin.to_be_bytes())
        .update(raw);
    Ok(h.finalize().as_bytes()[..16].to_vec())
}

fn chain_id(chain: u32) -> Result<[u8; 2]> {
    ensure!(chain > 0, "invalid chain id");
    Ok(u16::try_from(chain)?.to_be_bytes())
}

// Canonical unsigned encoding makes lexicographic (width, bytes) comparison
// exact while keeping common balances at 16 bytes.
fn amount(b: &[u8]) -> Result<(usize, &[u8])> {
    ensure!(
        b.len() == 16 || (b.len() == 32 && b[..16] != [0; 16]),
        "invalid amount width"
    );
    Ok((b.len(), b))
}

fn decimal(s: &str) -> bool {
    let (whole, fraction) = s.split_once('.').unwrap_or((s, ""));
    !whole.is_empty()
        && whole.len() <= 78
        && fraction.len() <= 36
        && !s.ends_with('.')
        && whole
            .bytes()
            .chain(fraction.bytes())
            .all(|b| b.is_ascii_digit())
}

fn stake_kind(s: &str) -> Result<u8> {
    match s {
        "DELEGATION" => Ok(1),
        "UNBONDING" => Ok(2),
        "REDELEGATION" => Ok(3),
        _ => anyhow::bail!("invalid stake kind"),
    }
}

pub fn valid(q: &SyncRequest) -> bool {
    (1..=3).contains(&q.addr_keys.len())
        && (q.known_authority_seq == 0
            || q.include_authority && q.known_authority_seq <= q.known_global_seq)
        && q.known_denom_ids.len() <= crate::denoms::MAX_KNOWN
        && (q.known_denom_ids.is_empty() || (q.include_denoms && q.known_denom_dict_ver > 0))
        && !q.known_denom_ids.contains(&0)
        && q.known_denom_ids.windows(2).all(|ids| ids[0] < ids[1])
        && q.addr_keys.iter().all(|k| k.len() == 16)
        && q.addr_keys.iter().collect::<BTreeSet<_>>().len() == q.addr_keys.len()
}

fn seq_of(v: &[u8]) -> Result<u64> {
    ensure!(v.len() >= 8, "invalid record");
    Ok(u64::from_be_bytes(v[v.len() - 8..].try_into()?))
}

fn tagged(mut value: Vec<u8>, seq: u64) -> Vec<u8> {
    value.extend_from_slice(&seq.to_be_bytes());
    value
}

fn rate_key(chain: &[u8], validator: &[u8], denom: u32) -> Vec<u8> {
    [chain, validator, &denom.to_be_bytes()].concat()
}

#[derive(Default)]
pub struct Changes {
    // Address keys have 16 bytes. Validator keys have 26 bytes.
    pub keys: BTreeSet<Vec<u8>>,
    // Only these owners may have changed their set of validator watches.
    pub staking: BTreeSet<Vec<u8>>,
    pub broadcast: bool,
}

pub fn apply(db: &Db, f: BlockFrame) -> Result<Changes> {
    apply_to(db, f, None)
}

pub fn apply_to(db: &Db, f: BlockFrame, archive_dir: Option<&Path>) -> Result<Changes> {
    let mut tx = db.begin(true)?;
    let changes = write_frame(&mut tx, f, archive_dir)?;
    tx.commit()?;
    Ok(changes)
}

pub(crate) fn write_frame(
    tx: &mut Tx<'_>,
    f: BlockFrame,
    archive_dir: Option<&Path>,
) -> Result<Changes> {
    ensure!(
        Some(f.global_seq) == tx.number(b"seq")?.checked_add(1),
        "sequence gap or replay"
    );
    write(tx, f, archive_dir, false)
}

// Seed chunks have one shared watermark. Only the offline importer can call
// this on its new staging directory, before publishing a signed checkpoint.
pub(crate) fn seed_chunk(tx: &mut Tx<'_>, f: BlockFrame) -> Result<()> {
    ensure!(f.global_seq == 1 && f.chain_id > 0 && tx.number(b"seq")? <= 1);
    write(tx, f, None, true)?;
    Ok(())
}
fn write(
    tx: &mut Tx<'_>,
    f: BlockFrame,
    archive_dir: Option<&Path>,
    seed: bool,
) -> Result<Changes> {
    let seq = f.global_seq;
    let mut changed = Changes::default();
    if f.chain_id == 0 {
        ensure!(
            f.height == 0
                && f.authority.is_empty()
                && f.changes.is_empty()
                && f.val_rates.is_empty()
                && f.block_hash.is_empty()
                && (f.denom_dict_ver != 0
                    || !f.journeys.is_empty()
                    || !f.mark_degraded.is_empty()
                    || !f.mark_healthy.is_empty()),
            "invalid control frame"
        );
    } else {
        let id = chain_id(f.chain_id)?;
        let prev = tx.get(Table::Tip, &id)?;
        ensure!(f.height > 0 && (f.block_hash.is_empty() || f.block_hash.len() == 32));
        if let Some(bytes) = prev {
            let last = ChainTip::decode(&bytes[..])?;
            if seed {
                ensure!(
                    f.height == last.height
                        && f.block_hash == last.block_hash
                        && f.time_ms == last.time_ms,
                    "mixed seed heights"
                );
            } else {
                ensure!(
                    Some(f.height) == last.height.checked_add(1),
                    "height gap or replay"
                );
            }
            ensure!(f.time_ms >= last.time_ms, "block time regressed");
        }
        let tip = ChainTip {
            chain_id: f.chain_id,
            height: f.height,
            time_ms: f.time_ms,
            block_hash: f.block_hash,
            observed_ms: f.observed_ms,
        };
        let mut addresses = BTreeSet::new();
        for c in f.changes {
            ensure!(
                c.chain_id == f.chain_id
                    && c.addr_key.len() == 16
                    && addresses.insert(c.addr_key.clone()),
                "invalid or repeated account"
            );
            if !c.staking.is_empty() {
                changed.staking.insert(c.addr_key.clone());
            }
            write_account(tx, c, &id, f.height, seq, archive_dir)?;
        }
        changed.keys = addresses;
        for rate in f.val_rates {
            ensure!(
                rate.chain_id == f.chain_id
                    && rate.commission_bps <= 10000
                    && rate.validator.len() == 20
                    && rate.denom_id > 0
            );
            ensure!(
                if rate.removed {
                    rate.reward_ratio.is_empty() && rate.slashes.is_empty()
                } else {
                    decimal(std::str::from_utf8(&rate.reward_ratio)?)
                },
                "invalid rate"
            );
            ensure!(
                (rate.tokens.is_empty() || rate.tokens.bytes().all(|b| b.is_ascii_digit()))
                    && (rate.total_shares.is_empty() || decimal(&rate.total_shares)),
                "invalid validator stake"
            );
            let mut previous = (0, 0);
            for slash in &rate.slashes {
                ensure!(
                    slash.height > 0
                        && (slash.height, slash.period) > previous
                        && slash.period < rate.period
                        && decimal(&slash.reward_ratio)
                        && decimal(&slash.fraction)
                        && (slash.fraction == "1"
                            || slash.fraction == "0"
                            || slash.fraction.starts_with("0.")),
                    "bad slash history"
                );
                previous = (slash.height, slash.period);
            }
            let key = rate_key(&id, &rate.validator, rate.denom_id);
            let value = rate.encode_to_vec();
            if let Some(old) = tx.get(Table::Rate, &key)? {
                ensure!(old.len() >= 8);
                if old[..old.len() - 8] == value {
                    continue;
                }
            }
            tx.put(Table::Rate, &key, &tagged(value, seq))?;
            tx.put(Table::Sys, b"rate_seq", &seq.to_be_bytes())?;
            changed.keys.insert(key);
        }
        authority::apply(tx, &tip, f.authority, seed, seq, &mut changed)?;
        tx.put(Table::Tip, &id, &tip.encode_to_vec())?;
    }

    for j in f.journeys {
        ensure!(
            j.uid.len() == 16
                && (1..=8).contains(&j.addr_keys.len())
                && (1..=64).contains(&j.stage.len())
        );
        ensure!(j.addr_keys.iter().all(|k| k.len() == 16));
        let bytes = j.encode_to_vec();
        ensure!(bytes.len() <= 4096);
        for k in &j.addr_keys {
            let key = [k.as_slice(), &j.uid].concat();
            if j.terminal {
                // A destination-side success is final for credit, but a wallet
                // may still need to relay the acknowledgement to the source.
                let needs_ack =
                    j.stage == "COMPLETED" && !j.ibc_id.is_empty() && !j.ibc_acknowledged;
                if needs_ack {
                    tx.put(Table::Journey, &key, &bytes)?;
                } else {
                    tx.delete(Table::Journey, &key)?;
                }
                // A late attestation can join a packet that already completed.
                // Remove retired aliases from both live and recent histories.
                let mut closed = RecentJourneys::decode(
                    tx.get(Table::Recent, k)?.unwrap_or_default().as_slice(),
                )?;
                closed.entries.retain(|old| old.uid != j.uid);
                if j.stage != "LINKED" && !needs_ack {
                    closed.entries.insert(0, j.clone());
                    closed.entries.truncate(8);
                }
                if closed.entries.is_empty() {
                    tx.delete(Table::Recent, k)?;
                } else {
                    tx.put(Table::Recent, k, &closed.encode_to_vec())?;
                }
            } else {
                tx.put(Table::Journey, &key, &bytes)?;
            }
            // A journey can be the only change for either participant.
            if changed.keys.insert(k.clone()) {
                balances::touch(tx, k, seq)?;
            }
        }
    }

    if f.denom_dict_ver != 0 {
        let ver = u64::from(f.denom_dict_ver);
        let last = tx.number(b"dict")?;
        ensure!(ver >= last, "dictionary regressed");
        crate::denoms::apply(tx, f.denom_dict_ver, last, f.denom_count, &f.denom_changes)?;
        if ver != last {
            changed.broadcast = true;
            tx.put(Table::Sys, b"dict", &ver.to_be_bytes())?;
        }
    } else {
        ensure!(
            f.denom_count == 0 && f.denom_changes.is_empty(),
            "unversioned metadata"
        );
    }

    for chain in f.mark_degraded {
        ensure!(!f.mark_healthy.contains(&chain));
        let id = chain_id(chain)?;
        if tx.get(Table::Degraded, &id)?.is_none() {
            tx.put(Table::Degraded, &id, &seq.to_be_bytes())?;
            changed.broadcast = true;
        }
    }
    for chain in f.mark_healthy {
        let id = chain_id(chain)?;
        if tx.get(Table::Degraded, &id)?.is_some() {
            tx.delete(Table::Degraded, &id)?;
            changed.broadcast = true;
        }
    }
    if changed.broadcast {
        tx.put(Table::Sys, b"control_seq", &seq.to_be_bytes())?;
    }
    tx.put(Table::Sys, b"seq", &seq.to_be_bytes())?;
    Ok(changed)
}

fn write_account(
    tx: &mut Tx<'_>,
    c: ChainDelta,
    chain: &[u8; 2],
    height: u64,
    seq: u64,
    archive_dir: Option<&Path>,
) -> Result<()> {
    let prefix = [c.addr_key.as_slice(), chain].concat();
    let mut deleted =
        balances::update(tx, &c.addr_key, u16::from_be_bytes(*chain), seq, c.balances)?;
    for s in c.subaccounts {
        ensure!(s.denom_id > 0 && s.nonce.len() == 12 && s.scale <= 36);
        ensure!(
            amount(&s.available)? <= amount(&s.total)? && (!s.negative || s.available == [0; 16]),
            "invalid margin amounts"
        );
        let key = [prefix.as_slice(), &s.denom_id.to_be_bytes(), &s.nonce].concat();
        deleted |= s.total == [0; 16];
        tx.put(Table::Subaccount, &key, &tagged(s.encode_to_vec(), seq))?;
    }
    for s in c.staking {
        ensure!(s.validator.len() == 20 && s.denom_id > 0 && s.position_id.len() <= 64);
        ensure!(
            (s.shares.is_empty() || decimal(&s.shares))
                && (s.start_ratio.is_empty() || decimal(&s.start_ratio))
                && (s.reward_stake.is_empty() || decimal(&s.reward_stake)),
            "invalid staking amount"
        );
        let key = [
            prefix.as_slice(),
            &[stake_kind(&s.kind)?],
            &s.validator,
            &s.denom_id.to_be_bytes(),
            &s.position_id,
        ]
        .concat();
        deleted |= s.shares.is_empty();
        tx.put(Table::Staking, &key, &tagged(s.encode_to_vec(), seq))?;
    }
    if deleted {
        trim_deletions(tx, &c.addr_key)?;
    }
    archive::append(
        tx,
        archive_dir,
        &c.addr_key,
        c.chain_id,
        height,
        c.transactions,
    )
}

fn floor_key(owner: &[u8]) -> Vec<u8> {
    [b"floor/".as_slice(), owner].concat()
}

// A dormant client must never miss a deletion. Reclaim old markers for
// high-churn accounts and force a full sync for cursors predating that cut.
fn trim_deletions(tx: &mut Tx<'_>, owner: &[u8]) -> Result<()> {
    const MAX: usize = 64;
    let mut deleted = Vec::new();
    balances::visit(tx, owner, None, |chain, denom, raw, seq| {
        if raw == [0; 16] {
            deleted.push((seq, Table::Balance, balances::key(owner, chain, denom)));
        }
        Ok(())
    })?;
    for table in [Table::Subaccount, Table::Staking] {
        tx.scan(table, owner, |k, v| {
            let seq = seq_of(v)?;
            let raw = &v[..v.len() - 8];
            let removed = match table {
                Table::Subaccount => Subaccount::decode(raw)?.total == [0; 16],
                Table::Staking => Stake::decode(raw)?.shares.is_empty(),
                _ => unreachable!(),
            };
            if removed {
                deleted.push((seq, table, k.to_vec()));
            }
            Ok(true)
        })?;
    }
    if deleted.len() <= MAX {
        return Ok(());
    }
    deleted.sort_by_key(|x| x.0);
    let cut = deleted.len() - MAX / 2;
    let key = floor_key(owner);
    let floor = tx.number(&key)?.max(deleted[cut - 1].0);
    let mut coins = BTreeSet::new();
    for (_, table, k) in &deleted[..cut] {
        if matches!(table, Table::Balance) {
            coins.insert(balances::parse(k)?);
        } else {
            tx.delete(*table, k)?;
        }
    }
    balances::remove(tx, owner, coins)?;
    tx.put(Table::Sys, &key, &floor.to_be_bytes())
}

pub fn tips(tx: &Tx<'_>) -> Result<Vec<ChainTip>> {
    let mut out = vec![];
    tx.scan(Table::Tip, &[], |_, v| {
        out.push(ChainTip::decode(v)?);
        Ok(true)
    })?;
    Ok(out)
}

fn rates(tx: &Tx<'_>, keys: &[Vec<u8>]) -> Result<BTreeSet<Vec<u8>>> {
    let mut out = BTreeSet::new();
    for owner in keys {
        tx.scan(Table::Staking, owner, |k, v| {
            ensure!(k.len() >= 43 && v.len() >= 8);
            if k[18] == 1 && !Stake::decode(&v[..v.len() - 8])?.shares.is_empty() {
                out.insert([&k[16..18], &k[19..43]].concat());
            }
            Ok(true)
        })?;
    }
    Ok(out)
}

pub fn watch_keys(db: &Db, keys: &[Vec<u8>]) -> Result<(u64, BTreeSet<Vec<u8>>)> {
    let tx = db.begin(false)?;
    let mut watches = rates(&tx, keys)?;
    watches.extend(keys.iter().cloned());
    Ok((tx.number(b"seq")?, watches))
}

fn read_account(
    tx: &Tx<'_>,
    key: &[u8],
    meta: &[u8],
    since: u64,
    out: &mut SyncResponse,
) -> Result<()> {
    let mut chains = BTreeMap::new();
    balances::visit_with_meta(tx, key, None, Some(meta), |chain, denom_id, raw, seq| {
        if seq > since && (since != 0 || raw != [0; 16]) {
            let id = u32::from(chain);
            let delta = chains.entry(id).or_insert_with(|| ChainDelta {
                addr_key: key.to_vec(),
                chain_id: id,
                ..Default::default()
            });
            delta.balances.push(Balance {
                denom_id,
                amount: raw.to_vec(),
            });
        }
        Ok(())
    })?;
    for table in [Table::Subaccount, Table::Staking] {
        tx.scan(table, key, |k, v| {
            if seq_of(v)? <= since {
                return Ok(true);
            }
            ensure!(k.len() >= 22);
            let id = u32::from(u16::from_be_bytes(k[16..18].try_into()?));
            let value = &v[..v.len() - 8];
            let delta = chains.entry(id).or_insert_with(|| ChainDelta {
                addr_key: key.to_vec(),
                chain_id: id,
                ..Default::default()
            });
            match table {
                Table::Subaccount => {
                    let s = Subaccount::decode(value)?;
                    if since != 0 || amount(&s.total)?.1 != [0; 16] {
                        delta.subaccounts.push(s)
                    }
                }
                Table::Staking => {
                    let s = Stake::decode(value)?;
                    if since != 0 || !s.shares.is_empty() {
                        delta.staking.push(s)
                    }
                }
                _ => unreachable!(),
            }
            Ok(true)
        })?;
    }
    out.chains.extend(
        chains.into_values().filter(|c| {
            !(c.balances.is_empty() && c.staking.is_empty() && c.subaccounts.is_empty())
        }),
    );
    Ok(())
}

pub fn sync(db: &Db, q: &SyncRequest) -> Result<SyncResponse> {
    sync_at(&db.begin(false)?, q)
}

fn sync_at(tx: &Tx<'_>, q: &SyncRequest) -> Result<SyncResponse> {
    ensure!(valid(q));
    let global_seq = tx.number(b"seq")?;
    let since = q.known_global_seq;
    ensure!(since <= global_seq, "replica behind client");
    let denom_dict_ver = tx.number(b"dict")?.try_into()?;
    let mut out = SyncResponse {
        global_seq,
        denom_dict_ver,
        ..Default::default()
    };
    if q.include_tips {
        out.tips = tips(tx)?;
    }
    tx.scan(Table::Degraded, &[], |k, _| {
        out.degraded_chains
            .push(u16::from_be_bytes(k.try_into()?) as u32);
        Ok(true)
    })?;
    let mut updated = since == 0
        || q.known_denom_dict_ver != denom_dict_ver
        || tx.number(b"control_seq")? > since;
    let mut owners = Vec::new();
    for key in &q.addr_keys {
        if let Some(meta) = tx.get(Table::Meta, key)?
            && seq_of(&meta)? > since
        {
            // Snapshot status applies to every key, including unchanged
            // sibling accounts. Reuse this read transaction for all of them.
            if since != 0 && tx.number(&floor_key(key))? > since {
                let mut full = q.clone();
                full.known_global_seq = 0;
                full.known_authority_seq = 0;
                return sync_at(tx, &full);
            }
            updated = true;
            owners.push((key, meta));
        }
    }
    let permission_cursor = if q.known_authority_seq == 0 {
        since
    } else {
        q.known_authority_seq
    };
    let refresh = q.include_authority
        && (since == 0 || authority::changed(tx, &q.addr_keys, permission_cursor)?);
    updated |= refresh;
    if !updated && tx.number(b"rate_seq")? <= since {
        return Ok(out);
    }
    // Include the matching rates whenever a delegation changes, even if the
    // validator last changed before the client's watermark.
    for key in rates(tx, &q.addr_keys)? {
        if let Some(v) = tx.get(Table::Rate, &key)?
            && (updated || seq_of(&v)? > since)
        {
            ensure!(v.len() >= 8);
            out.val_rates
                .push(ValRewardRate::decode(&v[..v.len() - 8])?);
        }
    }
    if !updated && out.val_rates.is_empty() {
        return Ok(out);
    }
    out.status = if since == 0 { 2 } else { 1 };
    if q.known_authority_seq != 0 && !refresh {
        out.authority_unchanged = true;
    } else if q.include_authority {
        out.authority
            .push(authority::summary(tx, &q.addr_keys, global_seq)?);
    }
    for (key, meta) in owners {
        read_account(tx, key, &meta, since, &mut out)?;
    }
    let mut seen = BTreeSet::new();
    for key in &q.addr_keys {
        if q.include_journeys {
            if let Some(raw) = tx.get(Table::Recent, key)? {
                for mut j in RecentJourneys::decode(&raw[..])?.entries {
                    j.addr_keys.retain(|k| q.addr_keys.contains(k));
                    if seen.insert(j.uid.clone()) {
                        out.recent_journeys.push(j);
                    }
                }
            }
            tx.scan(Table::Journey, key, |_, v| {
                let mut j = CrossChainJourney::decode(v)?;
                // Do not reveal the user's other address keys to a requester.
                j.addr_keys.retain(|k| q.addr_keys.contains(k));
                if seen.insert(j.uid.clone()) {
                    if j.terminal {
                        out.recent_journeys.push(j);
                    } else {
                        out.active_journeys.push(j);
                    }
                }
                Ok(true)
            })?;
        }
        if q.include_history {
            out.history.push(archive::head(tx, key)?);
        }
    }
    crate::denoms::selected(tx, q, &mut out)?;
    Ok(out)
}

// Prefix mode returns balances only and is served only with an explicit opt-in.
pub fn bucket(db: &Db, prefix: u32, min: usize, max: usize) -> Result<Option<BucketResponse>> {
    ensure!(prefix < 1 << 20 && min >= 2 && min <= max && max <= 256);
    let tx = db.begin(false)?;
    let mut out = BucketResponse {
        global_seq: tx.number(b"seq")?,
        ..Default::default()
    };
    let hi = ((prefix >> 4) as u16).to_be_bytes();
    tx.scan(Table::Meta, &hi, |key, _| {
        ensure!(key.len() == 16);
        if key[2] >> 4 == (prefix & 15) as u8 {
            out.addr_keys.push(key.to_vec());
        }
        Ok(out.addr_keys.len() <= max)
    })?;
    if !(min..=max).contains(&out.addr_keys.len()) {
        return Ok(None);
    }
    for key in &out.addr_keys {
        let mut account = sync_at(
            &tx,
            &SyncRequest {
                addr_keys: vec![key.clone()],
                ..Default::default()
            },
        )?;
        account.val_rates.clear();
        account.chains.retain_mut(|c| {
            c.subaccounts.clear();
            c.staking.clear();
            !c.balances.is_empty()
        });
        out.accounts.push(account);
    }
    Ok(Some(out))
}
