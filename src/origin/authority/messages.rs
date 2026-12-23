//! Select activity from successful SDK messages. A memo, a failed
//! transaction, or a similarly named wasm event is never a grant or rekey.
use super::{Any, Block, grants, keys};
use crate::{db::Tx, origin::registry::Chain, state, wire::*};
use anyhow::{Context, Result, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use prost::Message;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

const GRANT: &str = "/cosmos.authz.v1beta1.MsgGrant";
const REVOKE: &str = "/cosmos.authz.v1beta1.MsgRevoke";
const EXEC: &str = "/cosmos.authz.v1beta1.MsgExec";
const ALLOW: &str = "/cosmos.feegrant.v1beta1.MsgGrantAllowance";
const DISALLOW: &str = "/cosmos.feegrant.v1beta1.MsgRevokeAllowance";
const WITHDRAW: &str = "/cosmos.distribution.v1beta1.MsgSetWithdrawAddress";

#[derive(Clone, PartialEq, Message)]
struct TxRaw {
    #[prost(bytes, tag = "1")]
    body: Vec<u8>,
    #[prost(bytes, tag = "2")]
    auth_info: Vec<u8>,
}
#[derive(Clone, PartialEq, Message)]
struct AuthInfo {
    #[prost(message, repeated, tag = "1")]
    signers: Vec<SignerInfo>,
}
#[derive(Clone, PartialEq, Message)]
struct SignerInfo {
    #[prost(message, optional, tag = "1")]
    key: Option<Any>,
}
#[derive(Clone, PartialEq, Message)]
struct Body {
    #[prost(message, repeated, tag = "1")]
    messages: Vec<Any>,
}
#[derive(Clone, PartialEq, Message)]
struct Pair {
    #[prost(string, tag = "1")]
    from: String,
    #[prost(string, tag = "2")]
    to: String,
    #[prost(bytes, tag = "3")]
    payload: Vec<u8>,
}
#[derive(Clone, PartialEq, Message)]
struct Exec {
    #[prost(string, tag = "1")]
    grantee: String,
    #[prost(message, repeated, tag = "2")]
    messages: Vec<Any>,
}
#[derive(Clone, PartialEq, Message)]
struct First {
    #[prost(string, tag = "1")]
    signer: String,
}
#[derive(Clone, PartialEq, Message)]
struct Vote {
    #[prost(string, tag = "2")]
    voter: String,
}
#[derive(Clone, PartialEq, Message)]
struct Transfer {
    #[prost(string, tag = "4")]
    sender: String,
}
#[derive(Clone, PartialEq, Message)]
struct MultiSend {
    #[prost(message, repeated, tag = "1")]
    inputs: Vec<First>,
}

// Authz executes each submessage on behalf of its declared signer. Never
// assume an unknown protobuf's first field is a signer or a recipient.
fn signer(msg: &Any) -> Result<String> {
    let v = msg.value.as_slice();
    Ok(match msg.type_url.as_str() {
        "/cosmos.bank.v1beta1.MsgSend"
        | "/cosmos.staking.v1beta1.MsgDelegate"
        | "/cosmos.staking.v1beta1.MsgUndelegate"
        | "/cosmos.staking.v1beta1.MsgBeginRedelegate"
        | "/cosmos.staking.v1beta1.MsgCancelUnbondingDelegation"
        | "/cosmos.distribution.v1beta1.MsgWithdrawDelegatorReward"
        | "/cosmwasm.wasm.v1.MsgExecuteContract"
        | "/cosmwasm.wasm.v1.MsgInstantiateContract"
        | "/cosmwasm.wasm.v1.MsgMigrateContract"
        | GRANT
        | REVOKE
        | EXEC
        | ALLOW
        | DISALLOW
        | WITHDRAW => First::decode(v)?.signer,
        "/cosmos.gov.v1.MsgVote"
        | "/cosmos.gov.v1beta1.MsgVote"
        | "/cosmos.gov.v1.MsgVoteWeighted"
        | "/cosmos.gov.v1beta1.MsgVoteWeighted" => Vote::decode(v)?.voter,
        "/ibc.applications.transfer.v1.MsgTransfer" => Transfer::decode(v)?.sender,
        "/cosmos.bank.v1beta1.MsgMultiSend" => {
            let mut inputs = MultiSend::decode(v)?.inputs;
            ensure!(inputs.len() == 1, "authz multisend requires a single input");
            inputs.pop().unwrap().signer
        }
        _ => String::new(),
    })
}

fn actions(
    chain: &Chain,
    msg: &Any,
    mut base: AuthorityAction,
    out: &mut Vec<AuthorityAction>,
) -> Result<()> {
    let name = msg.type_url.as_str();
    let action = match name {
        GRANT if chain.tracks("authz") => "grant",
        REVOKE if chain.tracks("authz") => "revoke",
        ALLOW if chain.tracks("feegrant") => "allow_fees",
        DISALLOW if chain.tracks("feegrant") => "revoke_fees",
        WITHDRAW if chain.tracks("withdraw") => "set_withdraw",
        EXEC if chain.tracks("authz") => {
            let exec = Exec::decode(msg.value.as_slice())?;
            base.action = "execute".into();
            base.grantee = exec.grantee;
            for (idx, inner) in exec.messages.into_iter().enumerate() {
                ensure!(
                    !keys::matches_rotation(&inner),
                    "delegated rotation is unsupported"
                );
                out.push(AuthorityAction {
                    inner_index: idx.try_into()?,
                    granter: signer(&inner)?,
                    message_type: inner.type_url,
                    ..base.clone()
                });
            }
            return Ok(());
        }
        _ => return Ok(()),
    };
    let pair = Pair::decode(msg.value.as_slice())?;
    base.granter = pair.from;
    base.grantee = pair.to;
    base.action = action.into();
    base.message_type = match name {
        GRANT => grants::grant_message(&pair.payload)?,
        REVOKE => String::from_utf8(pair.payload)?,
        _ => name.into(),
    };
    out.push(base);
    Ok(())
}

pub(super) fn extract(
    tx: &Tx<'_>,
    chain: &Chain,
    b: &Block,
    rows: &mut Authority,
) -> Result<BTreeMap<String, AccountKey>> {
    let mut latest = BTreeMap::<String, AccountKey>::new();
    let mut selected = BTreeMap::new();
    for record in &b.authority_txs {
        ensure!(
            (record.index as usize) < b.executions.len()
                && selected.insert(record.index, &record.data).is_none(),
            "invalid authority transaction index"
        );
    }
    for (i, result) in b.executions.iter().enumerate() {
        if result.code != 0 {
            continue;
        }
        let index = i.try_into()?;
        let rotation_event = chain.tracks("auth")
            && result
                .events
                .iter()
                .any(|e| matches!(e.kind.as_str(), keys::EVENT | "change_pubkey"));
        let Some(data) = selected.get(&index) else {
            ensure!(!rotation_event, "missing rotation transaction");
            continue;
        };
        let raw = STANDARD.decode(data)?;
        let hash = hex::decode(&result.hash)?;
        ensure!(
            hash.as_slice() == &Sha256::digest(&raw)[..],
            "authority transaction hash mismatch"
        );
        let envelope = TxRaw::decode(raw.as_slice())?;
        let body = Body::decode(envelope.body.as_slice())?;
        let mut rotated = false;
        for (pos, msg) in body.messages.iter().enumerate() {
            if keys::matches_rotation(msg) && chain.tracks("auth") {
                ensure!(body.messages.len() == 1, "rotation must stand alone");
                let row = keys::rotation(chain, b, msg, index, hash.clone(), |address| {
                    let key = match latest.get(address) {
                        Some(k) => Some(k.clone()),
                        None => state::authority::current(tx, &chain.key(address)?, chain.id)?,
                    };
                    if let Some(k) = key
                        && !k.key_type.is_empty()
                    {
                        return Ok(Any {
                            type_url: k.key_type,
                            value: k.key_bytes,
                        });
                    }
                    let info = AuthInfo::decode(envelope.auth_info.as_slice())?;
                    ensure!(info.signers.len() == 1);
                    info.signers[0]
                        .key
                        .clone()
                        .context("missing previous account key")
                })?;
                let after = &row.keys[1];
                latest.insert(after.address.clone(), after.clone());
                rows.rotations.push(row);
                rotated = true;
            } else {
                actions(
                    chain,
                    msg,
                    AuthorityAction {
                        chain_id: chain.id,
                        height: b.height,
                        time_ms: b.time_ms,
                        tx_index: index,
                        msg_index: pos.try_into()?,
                        tx_hash: hash.clone(),
                        ..Default::default()
                    },
                    &mut rows.actions,
                )?;
            }
        }
        ensure!(
            rotated == rotation_event,
            "rotation event without a top-level request"
        );
    }
    Ok(latest)
}

pub(crate) fn candidate(chain: &Chain, raw: &[u8]) -> bool {
    chain.authority.iter().any(|m| {
        let name = match m.as_str() {
            "auth" => "/cosmos.auth.v1beta1.Msg",
            "authz" => "/cosmos.authz.v1beta1.Msg",
            "feegrant" => "/cosmos.feegrant.v1beta1.Msg",
            "withdraw" => WITHDRAW,
            _ => return false,
        };
        raw.windows(name.len()).any(|part| part == name.as_bytes())
    })
}

type Hints = std::collections::BTreeSet<(&'static str, Vec<u8>)>;

/// The Comet adapter can only nominate store keys. Query their committed
/// values at this height and label the coverage partial, even with a seed.
pub(crate) fn hints(chain: &Chain, b: &Block) -> Result<Hints> {
    let mut out = Hints::new();
    let lp = |label: &str| -> Result<Vec<u8>> {
        let raw = chain.raw(label)?;
        Ok([&[raw.len() as u8][..], &raw].concat())
    };
    let grant = |from: &str, to: &str, msg: &str| -> Result<Vec<u8>> {
        ensure!(msg.starts_with('/') && msg.len() <= 512);
        Ok([&[1][..], &lp(from)?, &lp(to)?, msg.as_bytes()].concat())
    };
    let fee =
        |from: &str, to: &str| -> Result<Vec<u8>> { Ok([&[0][..], &lp(to)?, &lp(from)?].concat()) };
    let account = |addr: &str| -> Result<Vec<u8>> { Ok([&[1][..], &chain.raw(addr)?].concat()) };
    let mut changes = vec![];
    for t in &b.authority_txs {
        let raw = STANDARD.decode(&t.data)?;
        let envelope = TxRaw::decode(raw.as_slice())?;
        for msg in Body::decode(envelope.body.as_slice())?.messages {
            if keys::matches_rotation(&msg) && chain.tracks("auth") {
                out.insert((
                    "acc",
                    account(&First::decode(msg.value.as_slice())?.signer)?,
                ));
            } else {
                actions(chain, &msg, AuthorityAction::default(), &mut changes)?;
            }
        }
    }
    for a in changes {
        if a.granter.is_empty() {
            continue;
        }
        match a.action.as_str() {
            "set_withdraw" => {
                out.insert(("distribution", [&[3][..], &lp(&a.granter)?].concat()));
            }
            "grant" | "revoke" | "execute" if !a.message_type.is_empty() => {
                out.insert(("authz", grant(&a.granter, &a.grantee, &a.message_type)?));
            }
            "allow_fees" | "revoke_fees" => {
                out.insert(("feegrant", fee(&a.granter, &a.grantee)?));
            }
            _ => {}
        }
    }
    // Feegrant ante writes can commit even when message execution failed.
    for events in std::iter::once(&b.events).chain(b.executions.iter().map(|t| &t.events)) {
        if chain.tracks("auth") {
            for address in crate::origin::events::touched(chain, events) {
                out.insert(("acc", account(&address)?));
            }
        }
        for e in events {
            let attr = |name| -> Result<String> {
                let v = e.attr(name).context("missing authority attribute")?;
                if v.starts_with('"') {
                    Ok(serde_json::from_str(v)?)
                } else {
                    Ok(v.into())
                }
            };
            match e.kind.as_str() {
                "cosmos.authz.v1beta1.EventGrant" | "cosmos.authz.v1beta1.EventRevoke"
                    if chain.tracks("authz") =>
                {
                    out.insert((
                        "authz",
                        grant(&attr("granter")?, &attr("grantee")?, &attr("msg_type_url")?)?,
                    ));
                }
                "set_feegrant" | "revoke_feegrant" | "update_feegrant" | "use_feegrant"
                    if chain.tracks("feegrant") =>
                {
                    out.insert(("feegrant", fee(&attr("granter")?, &attr("grantee")?)?));
                }
                "set_withdraw_address"
                    if chain.tracks("withdraw") && e.attr("delegator").is_some() =>
                {
                    out.insert((
                        "distribution",
                        [&[3][..], &lp(&attr("delegator")?)?].concat(),
                    ));
                }
                _ => {}
            }
        }
    }
    Ok(out)
}
