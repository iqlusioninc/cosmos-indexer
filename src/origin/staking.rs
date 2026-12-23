//! SDK 0.50 staking + distribution projection. LegacyDec is an integer scaled
//! by 10^18 on the wire. Only the bond-denom reward component is projected.
//! Slashes and period rounding require a node query for an exact claim.
use super::{
    project::{Coin, Portfolio, account, prefixed},
    registry::{Chain, Denoms},
};
use crate::{
    db::{Table, Tx},
    state,
    wire::{RewardSlash, Stake, ValRewardRate},
};
use anyhow::{Context, Result, ensure};
use num_bigint::BigUint;
use prost::Message;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, PartialEq, Message)]
struct Validator {
    #[prost(string, tag = "5")]
    tokens: String,
    #[prost(string, tag = "6")]
    shares: String,
    #[prost(message, optional, tag = "10")]
    commission: Option<Commission>,
}
#[derive(Clone, PartialEq, Message)]
struct Commission {
    #[prost(message, optional, tag = "1")]
    rates: Option<Rates>,
}
#[derive(Clone, PartialEq, Message)]
struct Rates {
    #[prost(string, tag = "1")]
    rate: String,
}
#[derive(Clone, PartialEq, Message)]
struct Delegation {
    #[prost(string, tag = "3")]
    shares: String,
}
#[derive(Clone, PartialEq, Message)]
struct Starting {
    #[prost(uint64, tag = "1")]
    period: u64,
    #[prost(string, tag = "2")]
    stake: String,
    #[prost(uint64, tag = "3")]
    height: u64,
}
#[derive(Clone, PartialEq, Message)]
struct Slash {
    #[prost(uint64, tag = "1")]
    period: u64,
    #[prost(string, tag = "2")]
    fraction: String,
}
#[derive(Clone, PartialEq, Message)]
struct Reward {
    #[prost(message, repeated, tag = "1")]
    coins: Vec<Coin>,
    // Only used for ValidatorCurrentRewards. Field 2 of a historical record
    // is instead the reference count.
    #[prost(uint64, tag = "2")]
    period: u64,
}

/// Which distribution history key is needed to interpret a queried
/// ValidatorCurrentRewards, DelegatorStartingInfo or ValidatorSlashEvent?
pub(crate) fn required_period(kind: u8, value: &[u8]) -> Result<Option<u64>> {
    match kind {
        4 => Ok(Some(Starting::decode(value)?.period)),
        6 => Ok(Reward::decode(value)?.period.checked_sub(1)),
        8 => Ok(Some(Slash::decode(value)?.period)),
        _ => Ok(None),
    }
}
#[derive(Clone, PartialEq, Message)]
struct Timestamp {
    #[prost(int64, tag = "1")]
    seconds: i64,
    #[prost(int32, tag = "2")]
    nanos: i32,
}
#[derive(Clone, PartialEq, Message)]
struct Entry {
    #[prost(uint64, tag = "1")]
    creation: u64,
    #[prost(message, optional, tag = "2")]
    completion: Option<Timestamp>,
    #[prost(string, tag = "4")]
    amount: String,
    #[prost(uint64, tag = "5")]
    id: u64,
}
#[derive(Clone, PartialEq, Message)]
struct Unbonding {
    #[prost(message, repeated, tag = "3")]
    entries: Vec<Entry>,
}
#[derive(Clone, PartialEq, Message)]
struct Redelegation {
    #[prost(message, repeated, tag = "4")]
    entries: Vec<Entry>,
}

fn units(value: &str) -> Result<BigUint> {
    ensure!(
        !value.is_empty() && value.len() <= 96 && value.bytes().all(|v| v.is_ascii_digit()),
        "invalid SDK integer"
    );
    Ok(value.parse()?)
}
fn decimal(amount: BigUint) -> String {
    let mut text = format!("{amount:019}");
    text.insert(text.len() - 18, '.');
    text.trim_end_matches('0').trim_end_matches('.').to_string()
}
fn reward(v: &Reward, denom: &str) -> Result<BigUint> {
    match v.coins.iter().find(|c| c.denom == denom) {
        Some(c) => units(&c.amount),
        None => Ok(BigUint::default()),
    }
}
fn record(chain: &Chain, kind: u8, validator: &[u8], suffix: &[u8]) -> Vec<u8> {
    [
        b"staking/".as_slice(),
        &chain.id.to_be_bytes(),
        &[kind],
        validator,
        suffix,
    ]
    .concat()
}
fn history(tx: &Tx<'_>, chain: &Chain, validator: &[u8], period: u64) -> Result<Option<BigUint>> {
    tx.get(
        Table::Origin,
        &record(chain, 5, validator, &period.to_le_bytes()),
    )?
    .map(|raw| reward(&Reward::decode(&raw[..])?, &chain.bond))
    .transpose()
}
fn ratio(tx: &Tx<'_>, chain: &Chain, val: &[u8], denom_id: u32) -> Result<Option<ValRewardRate>> {
    let Some(raw) = tx.get(Table::Origin, &record(chain, 6, val, &[]))? else {
        return Ok(None);
    };
    let current = Reward::decode(&raw[..])?;
    let Some(raw) = tx.get(Table::Origin, &record(chain, 0x21, val, &[]))? else {
        return Ok(None);
    };
    let validator = Validator::decode(&raw[..])?;
    let total = units(&validator.tokens)?;
    if total == BigUint::default() || current.period == 0 {
        return Ok(None);
    }
    let Some(base) = history(tx, chain, val, current.period - 1)? else {
        return Ok(None);
    };
    let combined = base + reward(&current, &chain.bond)? / &total;
    let mut slashes = vec![];
    let mut complete = true;
    let prefix = record(chain, 8, val, &[]);
    tx.scan(Table::Origin, &prefix, |k, v| {
        let suffix = &k[prefix.len()..];
        ensure!(suffix.len() == 16);
        let slash = Slash::decode(v)?;
        let height = u64::from_be_bytes(suffix[..8].try_into()?);
        ensure!(u64::from_be_bytes(suffix[8..].try_into()?) == slash.period);
        let Some(start) = history(tx, chain, val, slash.period)? else {
            complete = false;
            return Ok(false);
        };
        let fraction = units(&slash.fraction)?;
        ensure!(
            fraction <= BigUint::from(1_000_000_000_000_000_000u64),
            "slash exceeds one"
        );
        slashes.push(RewardSlash {
            height,
            period: slash.period,
            reward_ratio: decimal(start),
            fraction: decimal(fraction),
        });
        Ok(true)
    })?;
    if !complete {
        return Ok(None);
    }
    let total_shares = if validator.shares.is_empty() {
        String::new()
    } else {
        decimal(units(&validator.shares)?)
    };

    let commission_bps = match validator.commission.and_then(|c| c.rates) {
        None => 0,
        Some(r) => u32::try_from(units(&r.rate)? / 100_000_000_000_000u64)?,
    };
    Ok(Some(ValRewardRate {
        chain_id: chain.id,
        validator: val.to_vec(),
        denom_id,
        commission_bps,
        tokens: total.to_string(),
        total_shares,
        period: current.period,
        slashes,
        removed: false,
        reward_ratio: decimal(combined).into_bytes(),
    }))
}

type Changes<'a> = BTreeMap<(&'a str, Vec<u8>), Option<Vec<u8>>>;
type Pair = (Vec<u8>, Vec<u8>);

pub fn project(
    tx: &mut Tx<'_>,
    chain: &Chain,
    denoms: &mut Denoms,
    kv: &Changes<'_>,
    out: &mut Portfolio,
) -> Result<Vec<ValRewardRate>> {
    let mut validators = BTreeSet::new();
    let mut pairs = BTreeSet::<Pair>::new();
    let denom = denoms.id(chain.id, &chain.bond)?;
    for ((store, key), value) in kv {
        let kind = key[0];
        match (*store, kind) {
            ("staking", 0x21) | ("distribution", 4..=6 | 8) => {
                let (val, rest) = prefixed(&key[1..])?;
                ensure!(val.len() == 20, "validator length");
                if kind == 4 {
                    let (owner, tail) = prefixed(rest)?;
                    ensure!(tail.is_empty());
                    pairs.insert((owner.to_vec(), val.to_vec()));
                } else {
                    ensure!(
                        rest.len()
                            == match kind {
                                5 => 8,
                                8 => 16,
                                _ => 0,
                            }
                    );
                    validators.insert(val.to_vec());
                }
                let dbkey = record(chain, kind, val, rest);
                match value {
                    Some(v) if kind == 5 && v.is_empty() => {
                        tx.put(Table::Origin, &dbkey, &[0x10, 0])?
                    }
                    Some(v) => tx.put(Table::Origin, &dbkey, v)?,
                    None => tx.delete(Table::Origin, &dbkey)?,
                }
            }
            ("staking", 0x31 | 0x32 | 0x34) => {
                let (owner, rest) = prefixed(&key[1..])?;
                let (val, tail) = prefixed(rest)?;
                ensure!(val.len() == 20);
                if kind == 0x31 {
                    ensure!(tail.is_empty());
                    pairs.insert((owner.to_vec(), val.to_vec()));
                    let dbkey = record(chain, kind, val, owner);
                    match value {
                        Some(v) => tx.put(Table::Origin, &dbkey, v)?,
                        None => tx.delete(Table::Origin, &dbkey)?,
                    }
                } else {
                    if chain.ignored(owner) {
                        continue;
                    }
                    let owner = state::address(chain.coin_type, owner)?;
                    let pending = account(out, chain.id, owner);
                    entries(tx, pending, kind, val, tail, denom, value.as_deref())?;
                }
            }
            _ => {}
        }
    }
    for (raw, val) in pairs {
        if chain.ignored(&raw) {
            continue;
        }
        let mut stake = Stake {
            kind: "DELEGATION".into(),
            validator: val.clone(),
            denom_id: denom,
            estimate_only: true,
            ..Default::default()
        };
        if let Some(v) = tx.get(Table::Origin, &record(chain, 0x31, &val, &raw))? {
            stake.shares = decimal(units(&Delegation::decode(&v[..])?.shares)?);
            let suffix = [&[raw.len() as u8][..], &raw].concat();
            if let Some(v) = tx.get(Table::Origin, &record(chain, 4, &val, &suffix))? {
                let start = Starting::decode(&v[..])?;
                stake.start_period = start.period;
                stake.start_height = start.height;
                stake.reward_stake = decimal(units(&start.stake)?);
                if let Some(r) = history(tx, chain, &val, start.period)? {
                    stake.start_ratio = decimal(r);
                }
            }
        }
        account(out, chain.id, state::address(chain.coin_type, &raw)?)
            .staking
            .push(stake);
    }
    let mut rates = Vec::new();
    for val in validators {
        if let Some(rate) = ratio(tx, chain, &val, denom)? {
            rates.push(rate);
        } else {
            // Clear a previous ratio if a validator or required period disappeared.
            let key = [
                &(chain.id as u16).to_be_bytes()[..],
                &val,
                &denom.to_be_bytes(),
            ]
            .concat();
            if tx.get(Table::Rate, &key)?.is_some() {
                rates.push(ValRewardRate {
                    chain_id: chain.id,
                    validator: val,
                    denom_id: denom,
                    removed: true,
                    ..Default::default()
                });
            }
        }
    }
    Ok(rates)
}

fn entries(
    tx: &Tx<'_>,
    delta: &mut crate::wire::ChainDelta,
    kind: u8,
    val: &[u8],
    tail: &[u8],
    denom: u32,
    value: Option<&[u8]>,
) -> Result<()> {
    let (label, code, dest, items) = if kind == 0x32 {
        ensure!(tail.is_empty());
        (
            "UNBONDING",
            2,
            &[][..],
            Unbonding::decode(value.unwrap_or_default())?.entries,
        )
    } else {
        let (dest, rest) = prefixed(tail)?;
        ensure!(dest.len() == 20 && rest.is_empty());
        (
            "REDELEGATION",
            3,
            dest,
            Redelegation::decode(value.unwrap_or_default())?.entries,
        )
    };
    let prefix = [
        delta.addr_key.as_slice(),
        &(delta.chain_id as u16).to_be_bytes(),
        &[code],
        val,
        &denom.to_be_bytes(),
        dest,
    ]
    .concat();
    let mut removed = BTreeMap::new();
    tx.scan(Table::Staking, &prefix, |_, v| {
        ensure!(v.len() >= 8);
        let mut old = Stake::decode(&v[..v.len() - 8])?;
        if !old.shares.is_empty() {
            old.shares.clear();
            removed.insert(old.position_id.clone(), old);
        }
        Ok(true)
    })?;
    let mut unique = BTreeSet::new();
    for (index, e) in items.into_iter().enumerate() {
        let ts = e.completion.context("missing completion")?;
        ensure!((0..1_000_000_000).contains(&ts.nanos));
        let unlock_time_ms =
            u64::try_from(i128::from(ts.seconds) * 1000 + i128::from(ts.nanos) / 1_000_000)?;
        let mut position_id = dest.to_vec();
        position_id.extend(e.id.to_be_bytes());
        if e.id == 0 {
            position_id.extend(e.creation.to_be_bytes());
            position_id.extend((index as u64).to_be_bytes());
        }
        ensure!(unique.insert(position_id.clone()), "duplicate position");
        removed.remove(&position_id);
        let amount = units(&e.amount)?;
        let shares = if code == 2 {
            amount.to_string()
        } else {
            decimal(amount)
        };
        delta.staking.push(Stake {
            kind: label.into(),
            validator: val.to_vec(),
            denom_id: denom,
            position_id,
            unlock_time_ms,
            shares,
            ..Default::default()
        });
    }
    delta.staking.extend(removed.into_values());
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        db::Db,
        origin::{Block, Input, Kv, Origin, registry::Registry},
    };
    use std::path::Path;

    fn kv(store: &str, key: &[u8], message: impl Message) -> Kv {
        Kv {
            store: store.into(),
            key: hex::encode(key),
            value: hex::encode(message.encode_to_vec()),
            delete: false,
        }
    }
    fn reward_at(period: u64, amount: &str) -> Reward {
        Reward {
            coins: vec![Coin {
                denom: "uatom".into(),
                amount: amount.into(),
            }],
            period,
        }
    }
    fn bytes(n: u8) -> Vec<u8> {
        [&[20u8][..], &[n; 20]].concat()
    }

    #[test]
    fn sdk_stores_project_f1_and_release_removed_positions() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let config = Registry::load(Path::new("examples/registry.json"))?;
        let o = Origin::open(
            &tmp.path().join("origin"),
            config,
            tmp.path().join("archive"),
        )?;
        let edge = Db::open(&tmp.path().join("edge"))?;
        let val = bytes(2);
        let owner = bytes(1);
        let delegation = [&[0x31][..], &owner, &val].concat();
        let starting = [&[4][..], &val, &owner].concat();
        let history = |period: u64| [&[5][..], &val, &period.to_le_bytes()].concat();
        let current = [&[6][..], &val].concat();
        let validator = [&[0x21][..], &val].concat();
        let slash = [&[8][..], &val, &19u64.to_be_bytes(), &3u64.to_be_bytes()].concat();
        let unbond = [&[0x32][..], &owner, &val].concat();
        let redelegate = [&[0x34][..], &owner, &val, &bytes(3)].concat();
        let apply = |n, changes| -> Result<crate::wire::BlockFrame> {
            let block = Block {
                network: "hub-demo".into(),
                chain_id: 1,
                height: 19 + n,
                time_ms: 1000 * n,
                hash: hex::encode([n as u8; 32]),
                changes,
                ..Default::default()
            };
            let f = o.prepare(n, Input::Block(block))?.unwrap();
            state::apply(&edge, f.clone())?;
            o.confirm(n)?;
            Ok(f)
        };
        let pos = Entry {
            creation: 12,
            id: 7,
            completion: Some(Timestamp {
                seconds: 22,
                nanos: 4000000,
            }),
            amount: "102".into(),
        };
        let mut dest = pos.clone();
        dest.amount = "1280000000000000000".into();
        let first = apply(
            1,
            vec![
                kv(
                    "staking",
                    &delegation,
                    Delegation {
                        shares: "100000000000000000000".into(),
                    },
                ),
                kv(
                    "staking",
                    &validator,
                    Validator {
                        tokens: "800".into(),
                        shares: "1000000000000000000000".into(),
                        commission: Some(Commission {
                            rates: Some(Rates {
                                rate: "50000000000000000".into(),
                            }),
                        }),
                    },
                ),
                kv(
                    "distribution",
                    &starting,
                    Starting {
                        period: 1,
                        stake: "100000000000000000000".into(),
                        height: 15,
                    },
                ),
                kv(
                    "distribution",
                    &history(1),
                    reward_at(1, "1000000000000000000"),
                ),
                kv(
                    "distribution",
                    &history(3),
                    reward_at(1, "1500000000000000000"),
                ),
                kv(
                    "distribution",
                    &history(4),
                    reward_at(1, "2000000000000000000"),
                ),
                kv(
                    "distribution",
                    &current,
                    reward_at(5, "400000000000000000000"),
                ),
                kv(
                    "distribution",
                    &slash,
                    Slash {
                        period: 3,
                        fraction: "200000000000000000".into(),
                    },
                ),
                kv("staking", &unbond, Unbonding { entries: vec![pos] }),
                kv(
                    "staking",
                    &redelegate,
                    Redelegation {
                        entries: vec![dest],
                    },
                ),
            ],
        )?;
        assert_eq!(first.changes.len(), 1);
        let positions = &first.changes[0].staking;
        assert_eq!(positions.len(), 3);
        let position = |kind: &str| positions.iter().find(|s| s.kind == kind).unwrap();
        let delegation = position("DELEGATION");
        assert_eq!(delegation.start_ratio, "1");
        assert_eq!(delegation.reward_stake, "100");
        assert_eq!(delegation.start_period, 1);
        assert_eq!(position("UNBONDING").unlock_time_ms, 22004);
        assert_eq!(position("REDELEGATION").shares, "1.28");
        let rate = &first.val_rates[0];
        assert_eq!(rate.reward_ratio, b"2.5");
        assert_eq!(rate.commission_bps, 500);
        assert_eq!(rate.slashes[0].fraction, "0.2");
        assert_eq!(rate.slashes[0].reward_ratio, "1.5");
        let second = apply(
            2,
            vec![kv(
                "distribution",
                &current,
                reward_at(5, "800000000000000000000"),
            )],
        )?;
        assert!(second.changes.is_empty());
        assert_eq!(second.val_rates[0].reward_ratio, b"3");
        let deleted = apply(
            3,
            vec![unbond, redelegate, validator]
                .into_iter()
                .map(|key| Kv {
                    store: "staking".into(),
                    key: hex::encode(key),
                    delete: true,
                    ..Default::default()
                })
                .collect(),
        )?;
        assert!(deleted.val_rates[0].removed);
        assert_eq!(deleted.changes[0].staking.len(), 2);
        assert!(
            deleted.changes[0]
                .staking
                .iter()
                .all(|s| s.shares.is_empty())
        );
        Ok(())
    }
}
