//! Decode the **remaining** authority from committed KV rows. Transaction
//! contents alone cannot tell us what was spent, replaced, consumed or pruned.
use super::Any;
use crate::{
    origin::project::{parse_integer, prefixed},
    origin::registry::Chain,
    wire::{GrantCoin, GrantLimit, Permission},
};
use anyhow::{Context, Result, ensure};
use prost::Message;

#[derive(Clone, PartialEq, Message)]
struct Time {
    #[prost(int64, tag = "1")]
    seconds: i64,
    #[prost(int32, tag = "2")]
    nanos: i32,
}
fn millis(t: Option<Time>) -> Result<u64> {
    let Some(t) = t else { return Ok(0) };
    ensure!((0..1_000_000_000).contains(&t.nanos));
    // A truncated block clock must never hide a still-active submillisecond
    // deadline. Zero denotes no expiration, even for a pre-epoch timestamp.
    let ms = i128::from(t.seconds) * 1000 + (i128::from(t.nanos) + 999_999) / 1_000_000;
    Ok(ms.max(1).try_into()?)
}

#[derive(Clone, PartialEq, Message)]
struct Grant {
    #[prost(message, optional, tag = "1")]
    authorization: Option<Any>,
    #[prost(message, optional, tag = "2")]
    expiration: Option<Time>,
}
#[derive(Clone, PartialEq, Message)]
struct Generic {
    #[prost(string, tag = "1")]
    msg: String,
}
#[derive(Clone, PartialEq, Message)]
struct Send {
    #[prost(message, repeated, tag = "1")]
    spend: Vec<GrantCoin>,
    #[prost(string, repeated, tag = "2")]
    recipients: Vec<String>,
}
#[derive(Clone, PartialEq, Message)]
struct Validators {
    #[prost(string, repeated, tag = "1")]
    address: Vec<String>,
}
#[derive(Clone, PartialEq, Message)]
struct Stake {
    #[prost(message, optional, tag = "1")]
    max: Option<GrantCoin>,
    #[prost(message, optional, tag = "2")]
    allow: Option<Validators>,
    #[prost(message, optional, tag = "3")]
    deny: Option<Validators>,
    #[prost(uint32, tag = "4")]
    kind: u32,
}
#[derive(Clone, PartialEq, Message)]
struct Transfer {
    #[prost(message, repeated, tag = "1")]
    allocations: Vec<Allocation>,
}
#[derive(Clone, PartialEq, Message)]
struct Allocation {
    #[prost(string, tag = "1")]
    port: String,
    #[prost(string, tag = "2")]
    channel: String,
    #[prost(message, repeated, tag = "3")]
    spend: Vec<GrantCoin>,
    #[prost(string, repeated, tag = "4")]
    allow: Vec<String>,
    #[prost(string, repeated, tag = "5")]
    memos: Vec<String>,
}
#[derive(Clone, PartialEq, Message)]
struct FeeGrant {
    #[prost(string, tag = "1")]
    granter: String,
    #[prost(string, tag = "2")]
    grantee: String,
    #[prost(message, optional, tag = "3")]
    allowance: Option<Any>,
}
#[derive(Clone, PartialEq, Message)]
struct Basic {
    #[prost(message, repeated, tag = "1")]
    spend: Vec<GrantCoin>,
    #[prost(message, optional, tag = "2")]
    expiration: Option<Time>,
}
#[derive(Clone, PartialEq, Message)]
struct Periodic {
    #[prost(message, optional, tag = "1")]
    basic: Option<Basic>,
    #[prost(message, optional, tag = "2")]
    period: Option<Time>,
    #[prost(message, repeated, tag = "3")]
    limit: Vec<GrantCoin>,
    #[prost(message, repeated, tag = "4")]
    remaining: Vec<GrantCoin>,
    #[prost(message, optional, tag = "5")]
    reset: Option<Time>,
}
#[derive(Clone, PartialEq, Message)]
struct Allowed {
    #[prost(message, optional, tag = "1")]
    allowance: Option<Any>,
    #[prost(string, repeated, tag = "2")]
    messages: Vec<String>,
}

fn opaque(row: &mut Permission, a: &Any) {
    row.opaque = true;
    row.opaque_value.clone_from(&a.value);
}
fn limit(kind: &str, coins: Vec<GrantCoin>) -> GrantLimit {
    GrantLimit {
        kind: kind.into(),
        coins,
        ..Default::default()
    }
}

fn authz(row: &mut Permission, value: &[u8]) -> Result<()> {
    let grant = Grant::decode(value)?;
    row.expires_ms = millis(grant.expiration)?;
    let a = grant.authorization.context("empty authorization")?;
    row.authorization_type.clone_from(&a.type_url);
    let bytes = a.value.as_slice();
    let msg = match a.type_url.as_str() {
        "/cosmos.authz.v1beta1.GenericAuthorization" => Generic::decode(bytes)?.msg,
        "/cosmos.bank.v1beta1.SendAuthorization" => {
            let s = Send::decode(bytes)?;
            row.limits.push(GrantLimit {
                allow: s.recipients,
                ..limit("spend", s.spend)
            });
            "/cosmos.bank.v1beta1.MsgSend".into()
        }
        "/cosmos.staking.v1beta1.StakeAuthorization" => {
            let s = Stake::decode(bytes)?;
            ensure!(s.allow.is_none() || s.deny.is_none());
            let action = match s.kind {
                1 => "Delegate",
                2 => "Undelegate",
                3 => "BeginRedelegate",
                4 => "CancelUnbondingDelegation",
                _ => {
                    opaque(row, &a);
                    return Ok(());
                }
            };
            row.limits.push(GrantLimit {
                allow: s.allow.unwrap_or_default().address,
                deny: s.deny.unwrap_or_default().address,
                ..limit("stake", s.max.into_iter().collect())
            });
            format!("/cosmos.staking.v1beta1.Msg{action}")
        }
        "/ibc.applications.transfer.v1.TransferAuthorization" => {
            let t = Transfer::decode(bytes)?;
            for v in t.allocations {
                row.limits.push(GrantLimit {
                    port: v.port,
                    channel: v.channel,
                    allow: v.allow,
                    memos: v.memos,
                    ..limit("transfer", v.spend)
                });
            }
            "/ibc.applications.transfer.v1.MsgTransfer".into()
        }
        _ => {
            opaque(row, &a);
            return Ok(());
        }
    };
    ensure!(
        msg.starts_with('/') && (row.message_type.is_empty() || row.message_type == msg),
        "authorization/store message mismatch"
    );
    row.message_type = msg;
    Ok(())
}

pub(super) fn grant_message(value: &[u8]) -> Result<String> {
    let mut row = Permission::default();
    authz(&mut row, value)?;
    Ok(row.message_type)
}

fn basic(row: &mut Permission, b: Basic) -> Result<()> {
    row.expires_ms = millis(b.expiration)?;
    row.limits.push(limit("spend", b.spend));
    Ok(())
}

fn allowance(row: &mut Permission, a: &Any, wrapped: bool) -> Result<()> {
    let bytes = a.value.as_slice();
    match a.type_url.as_str() {
        "/cosmos.feegrant.v1beta1.BasicAllowance" => basic(row, Basic::decode(bytes)?)?,
        "/cosmos.feegrant.v1beta1.PeriodicAllowance" => {
            let p = Periodic::decode(bytes)?;
            basic(row, p.basic.context("periodic basic allowance")?)?;
            row.period_ms = millis(p.period)?;
            row.period_reset_ms = millis(p.reset)?;
            row.limits.push(limit("period_limit", p.limit));
            row.limits.push(limit("period_left", p.remaining));
        }
        "/cosmos.feegrant.v1beta1.AllowedMsgAllowance" if !wrapped => {
            let grant = Allowed::decode(bytes)?;
            row.allowed_messages = grant.messages;
            allowance(
                row,
                &grant.allowance.context("missing inner allowance")?,
                true,
            )?;
            if row.opaque {
                opaque(row, a);
            }
        }
        _ => opaque(row, a),
    }
    Ok(())
}

pub(super) fn decode(
    chain: &Chain,
    height: u64,
    store: &str,
    key: &[u8],
    value: Option<&[u8]>,
) -> Result<Permission> {
    let (first, rest) = prefixed(key)?;
    let (second, suffix) = prefixed(rest)?;
    // x/feegrant keys are grantee-first. x/authz keys are granter-first.
    let (from, to) = if store == "authz" {
        (first, second)
    } else {
        ensure!(suffix.is_empty(), "trailing feegrant key data");
        (second, first)
    };
    let mut row = Permission {
        chain_id: chain.id,
        kind: store.into(),
        height,
        granter: chain.label(from)?,
        grantee: chain.label(to)?,
        message_type: std::str::from_utf8(suffix)?.to_owned(),
        removed: value.is_none(),
        ..Default::default()
    };
    if store == "authz" {
        ensure!(
            row.message_type.starts_with('/'),
            "missing granted message type"
        );
        if let Some(b) = value {
            authz(&mut row, b)?;
        }
    } else if let Some(b) = value {
        let g = FeeGrant::decode(b)?;
        ensure!(
            g.granter == row.granter && g.grantee == row.grantee,
            "feegrant/store address mismatch"
        );
        let a = g.allowance.context("missing allowance")?;
        row.authorization_type.clone_from(&a.type_url);
        allowance(&mut row, &a, false)?;
    }
    for l in &row.limits {
        for coin in &l.coins {
            ensure!(!coin.denom.is_empty());
            parse_integer(&coin.amount)?;
        }
    }
    Ok(row)
}
