//! Read account public keys, independent of balance ownership. A key's own
//! address is a reverse lookup hint. The stable account address is canonical.
use super::Any;
use crate::{
    origin::{Event, registry::Chain},
    wire::*,
};
use anyhow::{Context, Result, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use prost::Message;
use ripemd::Ripemd160;
use serde_json::Value;
use sha2::{Digest, Sha256};

const SECP: &str = "/cosmos.crypto.secp256k1.PubKey";
const ED: &str = "/cosmos.crypto.ed25519.PubKey";
const MULTI: &str = "/cosmos.crypto.multisig.LegacyAminoPubKey";
pub(super) const ROTATE: &str = "/cosmos.auth.v1beta1.MsgRotatePubKey";
pub(super) const LEGACY: &str = "/cosmos.auth.v1beta1.MsgChangePubKey";
pub(super) const EVENT: &str = "cosmos.auth.v1beta1.EventRotatePubKey";

#[derive(Clone, PartialEq, Message)]
struct Account {
    #[prost(string, tag = "1")]
    address: String,
    #[prost(message, optional, tag = "2")]
    key: Option<Any>,
}
#[derive(Clone, PartialEq, Message)]
struct Bytes {
    #[prost(bytes, tag = "1")]
    key: Vec<u8>,
}
#[derive(Clone, PartialEq, Message)]
struct Multi {
    #[prost(uint32, tag = "1")]
    threshold: u32,
    #[prost(message, repeated, tag = "2")]
    public_keys: Vec<Any>,
}

fn simple(a: &Any, size: usize) -> Result<Vec<u8>> {
    let b = Bytes::decode(a.value.as_slice())?.key;
    ensure!(
        b.len() == size && (size != 33 || matches!(b[0], 2 | 3)),
        "invalid public key encoding"
    );
    Ok(b)
}

// LegacyAminoPubKey.Address() hashes the legacy binary form, including the
// registered concrete type prefixes. Ordering and nesting are significant.
fn amino(a: &Any, depth: u8) -> Result<Option<Vec<u8>>> {
    ensure!(depth <= 16, "nested multisig too deep");
    let mut out = Vec::new();
    match a.type_url.as_str() {
        SECP | ED => {
            let (prefix, size) = if a.type_url == SECP {
                ([0xeb, 0x5a, 0xe9, 0x87, 0x21], 33)
            } else {
                ([0x16, 0x24, 0xde, 0x64, 0x20], 32)
            };
            out.extend_from_slice(&prefix);
            out.extend_from_slice(&simple(a, size)?);
        }
        MULTI => {
            let m = Multi::decode(a.value.as_slice())?;
            ensure!(m.threshold != 0 && m.threshold as usize <= m.public_keys.len());
            out.extend_from_slice(&[0x22, 0xc1, 0xf7, 0xe2, 0x08]);
            prost::encoding::encode_varint(m.threshold.into(), &mut out);
            for p in &m.public_keys {
                let Some(sub) = amino(p, depth + 1)? else {
                    return Ok(None);
                };
                out.push(0x12);
                prost::encode_length_delimiter(sub.len(), &mut out)?;
                out.extend_from_slice(&sub);
            }
        }
        _ => return Ok(None),
    }
    Ok(Some(out))
}

fn natural(chain: &Chain, a: &Any) -> Result<String> {
    match a.type_url.as_str() {
        SECP => chain.label(&Ripemd160::digest(Sha256::digest(simple(a, 33)?))),
        ED => chain.label(&Sha256::digest(simple(a, 32)?)[..20]),
        MULTI => match amino(a, 0)? {
            Some(b) => chain.label(&Sha256::digest(b)[..20]),
            None => Ok(String::new()),
        },
        // Fork-specific address schemes require an authoritative event.
        _ => Ok(String::new()),
    }
}

fn binding(chain: &Chain, address: &str, height: u64, key: Option<Any>) -> Result<AccountKey> {
    let mut row = AccountKey {
        chain_id: chain.id,
        address: address.into(),
        addr_key: chain.key(address)?,
        height,
        ..Default::default()
    };
    if let Some(k) = key {
        ensure!(
            k.type_url.starts_with('/') && !k.value.is_empty(),
            "empty account public key"
        );
        row.natural_address = natural(chain, &k)?;
        row.key_type = k.type_url;
        row.key_bytes = k.value;
    }
    Ok(row)
}

pub(super) fn account(
    chain: &Chain,
    height: u64,
    raw: &[u8],
    value: Option<&[u8]>,
) -> Result<AccountKey> {
    let address = chain.label(raw)?;
    let Some(value) = value else {
        return Ok(AccountKey {
            removed: true,
            ..binding(chain, &address, height, None)?
        });
    };
    let a = Any::decode(value)?;
    let depth = match a.type_url.as_str() {
        "/cosmos.auth.v1beta1.BaseAccount" => 0,
        "/cosmos.auth.v1beta1.ModuleAccount"
        | "/cosmos.vesting.v1beta1.BaseVestingAccount"
        | "/ethermint.types.v1.EthAccount"
        | "/injective.types.v1beta1.EthAccount" => 1,
        "/cosmos.vesting.v1beta1.ContinuousVestingAccount"
        | "/cosmos.vesting.v1beta1.DelayedVestingAccount"
        | "/cosmos.vesting.v1beta1.PeriodicVestingAccount"
        | "/cosmos.vesting.v1beta1.PermanentLockedAccount" => 2,
        // Account implementations can have arbitrary wire layouts. Keep
        // authority unavailable until their layout has been verified.
        _ => return binding(chain, &address, height, None),
    };
    let mut buf = a.value;
    for _ in 0..depth {
        buf = Bytes::decode(buf.as_slice())?.key;
    }
    let base = Account::decode(buf.as_slice())?;
    ensure!(
        base.address == address,
        "auth account/store address mismatch"
    );
    binding(chain, &address, height, base.key)
}

fn attr(event: &Event, field: &str) -> Result<String> {
    let mut vals = event.attributes.iter().filter(|a| a.key == field);
    let value = &vals.next().context("rotation attribute missing")?.value;
    ensure!(vals.next().is_none(), "duplicate rotation attribute");
    if value.starts_with('"') {
        Ok(serde_json::from_str(value)?)
    } else {
        Ok(value.clone())
    }
}

fn json_key(v: &Value, depth: u8) -> Result<Any> {
    ensure!(depth <= 16);
    if let (Some(url), Some(b64)) = (v["type_url"].as_str(), v["value"].as_str()) {
        return Ok(Any {
            type_url: url.into(),
            value: STANDARD.decode(b64)?,
        });
    }
    let name = v["@type"].as_str().context("expected typed rotation key")?;
    let value = if name == MULTI {
        let threshold = v["threshold"]
            .as_u64()
            .context("multisig threshold")?
            .try_into()?;
        let children = v["public_keys"]
            .as_array()
            .or_else(|| v["publicKeys"].as_array())
            .context("public keys")?;
        let public_keys = children
            .iter()
            .map(|k| json_key(k, depth + 1))
            .collect::<Result<_>>()?;
        Multi {
            threshold,
            public_keys,
        }
        .encode_to_vec()
    } else {
        Bytes {
            key: STANDARD.decode(v["key"].as_str().context("expected public key")?)?,
        }
        .encode_to_vec()
    };
    Ok(Any {
        type_url: name.into(),
        value,
    })
}

fn at_tx(mut row: AccountKey, event: &Event, field: &str, index: u32) -> Result<AccountKey> {
    let addr = attr(event, field)?;
    ensure!(
        row.natural_address.is_empty() || row.natural_address == addr,
        "rotation key address mismatch"
    );
    row.natural_address = addr;
    row.ordered = true;
    row.tx_index = index;
    Ok(row)
}

pub(super) fn matches_rotation(msg: &Any) -> bool {
    matches!(msg.type_url.as_str(), ROTATE | LEGACY)
}

pub(super) fn rotation(
    chain: &Chain,
    block: &super::Block,
    msg: &Any,
    index: u32,
    hash: Vec<u8>,
    old_key: impl FnOnce(&str) -> Result<Any>,
) -> Result<KeyRotation> {
    let legacy = msg.type_url == LEGACY;
    let kind = if legacy { "change_pubkey" } else { EVENT };
    let mut events = block.executions[index as usize]
        .events
        .iter()
        .filter(|e| e.kind == kind);
    let event = events.next().context("missing committed rotation event")?;
    ensure!(events.next().is_none(), "ambiguous rotation");
    // Both drafts encode address and new_pub_key at tags 1 and 2.
    let request = Account::decode(msg.value.as_slice())?;
    let address = attr(event, "address")?;
    ensure!(address == request.address, "rotation account mismatch");
    let next = request.key.context("missing replacement key")?;
    let (old, from, to) = if legacy {
        (
            old_key(&address)?,
            "old_pubkey_address",
            "new_pubkey_address",
        )
    } else {
        let json = |field| json_key(&serde_json::from_str(&attr(event, field)?)?, 0);
        ensure!(
            json("new_pub_key")? == next,
            "rotation request and event disagree"
        );
        (
            json("old_pub_key")?,
            "old_pub_key_address",
            "new_pub_key_address",
        )
    };
    let bind = |key| binding(chain, &address, block.height, Some(key));
    Ok(KeyRotation {
        keys: vec![
            at_tx(bind(old)?, event, from, index)?,
            at_tx(bind(next)?, event, to, index)?,
        ],
        tx_hash: hash,
        time_ms: block.time_ms,
    })
}
