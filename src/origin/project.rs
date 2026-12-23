use super::{
    Block, correlation, events,
    registry::{Chain, Denoms, Registry},
    staking,
};
use crate::{db::Tx, state, wire::*};
use anyhow::{Context, Result, ensure};
use prost::Message;
use std::collections::{BTreeMap, BTreeSet};

pub type Portfolio = BTreeMap<Vec<u8>, ChainDelta>;
pub fn account(out: &mut Portfolio, chain: u32, key: Vec<u8>) -> &mut ChainDelta {
    out.entry(key.clone()).or_insert_with(|| ChainDelta {
        chain_id: chain,
        addr_key: key,
        ..Default::default()
    })
}

pub fn parse_integer(text: &str) -> Result<Vec<u8>> {
    ensure!(
        !text.is_empty() && text.len() <= 78 && text.bytes().all(|b| b.is_ascii_digit()),
        "invalid base-unit amount"
    );
    if let Ok(small) = text.parse::<u128>() {
        return Ok(small.to_be_bytes().to_vec());
    }
    let digits = text.parse::<num_bigint::BigUint>()?.to_bytes_be();
    ensure!(digits.len() <= 32, "amount exceeds 256 bits");
    let mut out = vec![0; 32];
    out[32 - digits.len()..].copy_from_slice(&digits);
    Ok(out)
}

#[derive(Clone, PartialEq, Message)]
pub struct Coin {
    #[prost(string, tag = "1")]
    pub denom: String,
    #[prost(string, tag = "2")]
    pub amount: String,
}

/// Cosmos SDK 0.50 writes sdk.IntValue. Older bank stores wrote Coin.
pub fn bank_value(denom: &str, value: &[u8]) -> Result<Vec<u8>> {
    if value.iter().all(u8::is_ascii_digit) {
        return parse_integer(std::str::from_utf8(value)?);
    }
    let coin = Coin::decode(value)?;
    ensure!(coin.denom == denom, "coin/key mismatch");
    parse_integer(&coin.amount)
}

pub fn prefixed(bytes: &[u8]) -> Result<(&[u8], &[u8])> {
    let (n, rest) = bytes.split_first().context("address length")?;
    ensure!(
        matches!(n, 20 | 32) && rest.len() >= *n as usize,
        "bad SDK address"
    );
    Ok(rest.split_at(*n as usize))
}
pub fn bank_key(key: &[u8]) -> Result<(&[u8], &str)> {
    let (owner, raw) = prefixed(key.strip_prefix(&[2]).context("bank balance prefix")?)?;
    ensure!(!raw.is_empty());
    Ok((owner, std::str::from_utf8(raw)?))
}

fn balance(c: &mut ChainDelta, id: u32, amount: Vec<u8>) -> Result<()> {
    ensure!(
        !c.balances.iter().any(|b| b.denom_id == id),
        "duplicate source for balance"
    );
    c.balances.push(Balance {
        denom_id: id,
        amount,
    });
    Ok(())
}

#[derive(Clone, PartialEq, Message)]
struct Deposit {
    #[prost(string, tag = "1")]
    available: String,
    #[prost(string, tag = "2")]
    total: String,
}

fn exchange(
    chain: &Chain,
    denoms: &mut Denoms,
    key: &[u8],
    value: Option<&[u8]>,
    out: &mut Portfolio,
) -> Result<()> {
    let prefix = hex::decode(&chain.deposit_prefix)?;
    ensure!(!prefix.is_empty());
    let Some(suffix) = key.strip_prefix(prefix.as_slice()) else {
        return Ok(());
    };
    ensure!(suffix.len() > 32, "invalid exchange deposit key");
    let (sub, raw) = suffix.split_at(32);
    if chain.ignored(&sub[..20]) {
        return Ok(());
    }
    let owner = state::address(60, &sub[..20])?;
    let (available, total) = if let Some(v) = value {
        let d = Deposit::decode(v)?;
        // LegacyDec protobuf encodes the integer coefficient (18 decimal places).
        (parse_integer(&d.available)?, parse_integer(&d.total)?)
    } else {
        (vec![0; 16], vec![0; 16])
    };
    account(out, chain.id, owner).subaccounts.push(Subaccount {
        nonce: sub[20..].to_vec(),
        denom_id: denoms.id(chain.id, std::str::from_utf8(raw)?)?,
        available,
        total,
        scale: 18,
        negative: false,
    });
    Ok(())
}

#[derive(Clone, PartialEq, Message)]
struct DydxId {
    #[prost(string, tag = "1")]
    owner: String,
    #[prost(uint32, tag = "2")]
    number: u32,
}
#[derive(Clone, PartialEq, Message)]
struct AssetPosition {
    #[prost(uint32, tag = "1")]
    asset_id: u32,
    #[prost(bytes, tag = "2")]
    quantums: Vec<u8>,
}
#[derive(Clone, PartialEq, Message)]
struct DydxSubaccount {
    #[prost(message, optional, tag = "1")]
    id: Option<DydxId>,
    #[prost(message, repeated, tag = "2")]
    assets: Vec<AssetPosition>,
}

fn dydx(
    chain: &Chain,
    denoms: &mut Denoms,
    key: &[u8],
    value: Option<&[u8]>,
    out: &mut Portfolio,
) -> Result<()> {
    let Some(bytes) = key.strip_prefix(b"SA:") else {
        return Ok(());
    };
    let id = DydxId::decode(bytes)?;
    let owner = chain.key(&id.owner)?;
    let mut assets = BTreeMap::new();
    if let Some(v) = value {
        let sub = DydxSubaccount::decode(v)?;
        ensure!(sub.id.as_ref() == Some(&id), "dYdX owner mismatch");
        for p in sub.assets {
            // dtypes.SerializableInt uses math/big.Int.GobEncode.
            let (sign, mag) = p.quantums.split_first().context("empty quantums")?;
            ensure!(
                matches!(sign, 2 | 3) && mag.len() <= 16 && chain.assets.contains_key(&p.asset_id),
                "unmapped dYdX position"
            );
            let mut amount = [0; 16];
            amount[16 - mag.len()..].copy_from_slice(mag);
            ensure!(assets.insert(p.asset_id, (*sign == 3, amount)).is_none());
        }
    }
    let mut nonce = vec![0; 12];
    nonce[8..].copy_from_slice(&id.number.to_be_bytes());
    for (asset, raw) in &chain.assets {
        let (negative, total) = assets.remove(asset).unwrap_or_default();
        // Net collateral is not necessarily withdrawable. Never infer buying power.
        account(out, chain.id, owner.clone())
            .subaccounts
            .push(Subaccount {
                nonce: nonce.clone(),
                denom_id: denoms.id(chain.id, raw)?,
                available: vec![0; 16],
                total: total.to_vec(),
                negative,
                scale: 0,
            });
    }
    Ok(())
}

// Complete, height-pinned gRPC snapshots must also clear denominations no
// longer returned by AllBalances. Never clear independently queried contracts.
fn fallback(
    tx: &Tx<'_>,
    chain: &Chain,
    b: &Block,
    denoms: &mut Denoms,
    out: &mut Portfolio,
) -> Result<()> {
    ensure!(
        b.changes.iter().all(|kv| match kv.store.as_str() {
            "staking" => chain.comet_staking,
            "distribution" =>
                chain.comet_staking || (chain.tracks("withdraw") && kv.key.starts_with("03")),
            "acc" => chain.tracks("auth") && kv.key.starts_with("01"),
            "authz" => chain.tracks("authz") && kv.key.starts_with("01"),
            "feegrant" => chain.tracks("feegrant") && kv.key.starts_with("00"),
            _ => false,
        }),
        "unexpected KV input for Comet fallback"
    );
    for (addr, coins) in &b.bank {
        let owner = chain.key(addr)?;
        let c = account(out, chain.id, owner.clone());
        let mut seen = BTreeSet::new();
        for (raw, text) in coins {
            let id = denoms.id(chain.id, raw)?;
            balance(c, id, parse_integer(text)?)?;
            seen.insert(id);
        }
        state::balances::visit(tx, &owner, Some(chain.id.try_into()?), |_, id, value, _| {
            let raw = &denoms.lookup(id)?.raw_denom;
            if !seen.contains(&id)
                && !chain.contracts.values().any(|name| name == raw)
                && value != [0; 16]
            {
                balance(c, id, vec![0; 16])?;
            }
            Ok(())
        })?;
    }
    Ok(())
}

pub fn block(
    tx: &mut Tx<'_>,
    registry: &Registry,
    chain: &Chain,
    b: Block,
    denoms: &mut Denoms,
) -> Result<BlockFrame> {
    project(tx, registry, chain, b, denoms, false)
}

pub(super) fn seed_block(
    tx: &mut Tx<'_>,
    registry: &Registry,
    chain: &Chain,
    b: Block,
    denoms: &mut Denoms,
) -> Result<BlockFrame> {
    project(tx, registry, chain, b, denoms, true)
}

fn project(
    tx: &mut Tx<'_>,
    registry: &Registry,
    chain: &Chain,
    mut b: Block,
    denoms: &mut Denoms,
    seed: bool,
) -> Result<BlockFrame> {
    ensure!(
        !seed || b.sdk_results.is_empty(),
        "unexpected SDK results in seed"
    );
    super::injective::normalize(chain, &mut b)?;
    let mut out = Portfolio::new();
    let mut frame = BlockFrame {
        chain_id: chain.id,
        height: b.height,
        time_ms: b.time_ms,
        observed_ms: b.observed_ms,
        block_hash: hex::decode(&b.hash)?,
        ..Default::default()
    };
    if chain.uses_bank_queries() {
        fallback(tx, chain, &b, denoms, &mut out)?;
    } else {
        ensure!(b.bank.is_empty(), "unexpected bank snapshot");
    }
    // Last write wins within a block. Sort for deterministic fan-out.
    let mut kv = BTreeMap::new();
    for change in &b.changes {
        let val = if change.delete {
            None
        } else {
            Some(hex::decode(&change.value)?)
        };
        kv.insert((change.store.as_str(), hex::decode(&change.key)?), val);
    }
    for ((store, key), v) in &kv {
        ensure!(!key.is_empty(), "empty store key");
        match *store {
            "bank" if key[0] == 2 => {
                let (raw, denom) = bank_key(key)?;
                if chain.ignored(raw) {
                    continue;
                }
                let amount = match v {
                    Some(val) => bank_value(denom, val)?,
                    None => vec![0; 16],
                };
                let owner = state::address(chain.coin_type, raw)?;
                balance(
                    account(&mut out, chain.id, owner),
                    denoms.id(chain.id, denom)?,
                    amount,
                )?;
            }
            "exchange" if chain.adapter == "injective" => {
                exchange(chain, denoms, key, v.as_deref(), &mut out)?
            }
            "subaccounts" if chain.adapter == "dydx" => {
                dydx(chain, denoms, key, v.as_deref(), &mut out)?
            }
            _ => {}
        }
    }
    frame.val_rates = staking::project(tx, chain, denoms, &kv, &mut out)?;
    let required = events::contract_reads(chain, &b)?;
    let mut received = BTreeSet::new();
    for read in &b.contracts {
        ensure!(
            read.height == b.height
                && (seed || required.contains(&(read.contract.clone(), read.owner.clone()))),
            "unexpected contract balance"
        );
        ensure!(
            received.insert((read.contract.clone(), read.owner.clone())),
            "duplicate contract read"
        );
        let raw = chain
            .contracts
            .get(&read.contract)
            .context("unregistered contract")?;
        let owner = chain.key(&read.owner)?;
        balance(
            account(&mut out, chain.id, owner),
            denoms.id(chain.id, raw)?,
            parse_integer(&read.amount)?,
        )?;
    }
    ensure!(
        seed || required == received,
        "missing height-pinned contract read"
    );
    frame.authority = super::authority::project(tx, chain, &b, &kv, seed)?;
    let signals =
        events::collect_with_authority(registry, chain, &b, &mut out, frame.authority.first())?;
    frame.journeys = correlation::correlate(tx, signals, b.time_ms, b.height)?;
    frame.changes = out.into_values().collect();
    Ok(frame)
}
