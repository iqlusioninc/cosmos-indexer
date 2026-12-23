//! Opt-in Cosmos SDK account authority, sourced from the same commit as the
//! portfolio. Private TxRaw input is never copied into the replication frame.
mod grants;
mod keys;
mod messages;
pub(crate) use messages::{candidate, hints};

use super::{Block, project::prefixed, registry::Chain};
use crate::{db::Tx, state, wire::*};
use anyhow::{Result, ensure};
use prost::Message;
use std::collections::BTreeMap;

#[derive(Clone, PartialEq, Message)]
struct Any {
    #[prost(string, tag = "1")]
    type_url: String,
    #[prost(bytes, tag = "2")]
    value: Vec<u8>,
}

type Changes<'a> = BTreeMap<(&'a str, Vec<u8>), Option<Vec<u8>>>;

pub(super) fn project(
    tx: &Tx<'_>,
    chain: &Chain,
    b: &Block,
    kv: &Changes<'_>,
    seed: bool,
) -> Result<Vec<Authority>> {
    ensure!(
        chain.authority.as_slice() == b.authority_modules.as_ref(),
        "authority capture does not match registry"
    );
    ensure!(
        b.authority_txs.is_empty() || (!seed && !chain.authority.is_empty()),
        "unexpected authority transactions"
    );
    if chain.authority.is_empty() {
        return Ok(Vec::new());
    }
    let mut rows = Authority {
        chains: vec![AuthorityCoverage {
            chain_id: chain.id,
            network: chain.network.clone(),
            hrp: chain.hrp.clone(),
            coin_type: chain.coin_type,
            modules: chain.authority.clone(),
            height: b.height,
            time_ms: b.time_ms,
            partial: chain.partial_authority(),
            ..Default::default()
        }],
        ..Default::default()
    };
    let mut rotations = messages::extract(tx, chain, b, &mut rows)?;
    for ((store, key), value) in kv {
        let v = value.as_deref();
        match (*store, key[0]) {
            ("authz", 1) | ("feegrant", 0) if chain.tracks(store) => {
                rows.granted
                    .push(grants::decode(chain, b.height, store, &key[1..], v)?);
            }
            ("distribution", 3) if chain.tracks("withdraw") => {
                let (owner, rest) = prefixed(&key[1..])?;
                ensure!(rest.is_empty(), "malformed withdrawal key");
                let recipient = match v {
                    Some(raw) if raw != owner => chain.label(raw)?,
                    _ => String::new(),
                };
                rows.withdrawals.push(Withdrawal {
                    chain_id: chain.id,
                    height: b.height,
                    delegator: chain.label(owner)?,
                    recipient,
                });
            }
            ("acc", 1) if chain.tracks("auth") => {
                let mut row = keys::account(chain, b.height, &key[1..], v)?;
                let rotated = rotations.remove(&row.address);
                let previous = state::authority::current(tx, &row.addr_key, chain.id)?;
                if let Some(expected) = rotated.as_ref().or(previous.as_ref()) {
                    let same = !row.removed
                        && expected.key_bytes == row.key_bytes
                        && expected.key_type == row.key_type;
                    ensure!(
                        rotated.is_none() || same,
                        "final authentication key disagrees with rotation"
                    );
                    if same {
                        if rotated.is_none() {
                            // Sequence and vesting changes do not affect authority.
                            continue;
                        }
                        row.natural_address.clone_from(&expected.natural_address);
                    }
                }
                rows.keys.push(row);
            }
            _ => {}
        }
    }
    ensure!(
        rotations.is_empty(),
        "rotation without committed account state"
    );
    Ok(vec![rows])
}
