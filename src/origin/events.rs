//! Balance amounts come from committed state. Events provide transaction
//! attribution, cross-chain links, and targeted reads for non-native tokens.
use super::{
    Block, Event,
    cctp::{self, Log},
    correlation::{Outcome, Packet, Signal},
    project::{Portfolio, account},
    registry::{Chain, Registry},
};
use crate::{state, wire::TxSummary};
use anyhow::{Context, Result, ensure};
use serde::Deserialize;
use std::collections::BTreeSet;

pub(crate) fn logs(event: &Event) -> Result<Vec<Log>> {
    if !matches!(event.kind.as_str(), "tx_log" | "ethereum_tx" | "ethereumTx") {
        return Ok(vec![]);
    }
    let mut out = vec![];
    for attr in &event.attributes {
        if matches!(attr.key.as_str(), "txLog" | "tx_log" | "log") {
            let value: serde_json::Value = serde_json::from_str(&attr.value)?;
            if value.is_array() {
                out.extend(serde_json::from_value::<Vec<Log>>(value)?);
            } else {
                out.push(serde_json::from_value(value)?);
            }
        }
    }
    Ok(out)
}

/// A registered transfer identifies the accounts to refresh and the transaction
/// participants. Only the bank or a height-pinned balanceOf supplies the amount.
pub(crate) struct TokenTransfer<'a> {
    pub contract: &'a str,
    pub bank: bool,
    pub owners: Vec<Vec<u8>>,
}

pub(crate) fn transfer<'a>(chain: &'a Chain, log: &Log) -> Result<Option<TokenTransfer<'a>>> {
    if log.removed || log.topics.len() != 3 {
        return Ok(None);
    }
    let (contract, bank) = if let Some(contract) = chain
        .mts
        .iter()
        .find(|a| a.eq_ignore_ascii_case(&log.address))
    {
        (contract, true)
    } else if let Some((contract, denom)) = chain
        .contracts
        .get_key_value(&log.address.to_ascii_lowercase())
        && denom.starts_with("erc20:")
    {
        (contract, false)
    } else {
        return Ok(None);
    };
    if log.topics[0] != cctp::topic(cctp::TRANSFER_EVENT) {
        return Ok(None);
    }
    let mut owners = Vec::new();
    for topic in &log.topics[1..] {
        let word = cctp::unhex(topic)?;
        let owner = cctp::evm_address(&word)?;
        if owner != [0; 20] && !chain.ignored(owner) {
            owners.push(owner.to_vec());
        }
    }
    Ok(Some(TokenTransfer {
        contract,
        bank,
        owners,
    }))
}

pub fn contract_reads(chain: &Chain, b: &Block) -> Result<BTreeSet<(String, String)>> {
    let mut pending = BTreeSet::new();
    if chain.contracts.is_empty() {
        return Ok(pending);
    }
    for event in b.events.iter().chain(
        b.executions
            .iter()
            .filter(|e| e.code == 0)
            .flat_map(|e| &e.events),
    ) {
        if event.kind == "wasm"
            && let Some(contract) = event.attr("_contract_address")
            && chain.contracts.contains_key(contract)
        {
            for attr in &event.attributes {
                if matches!(
                    attr.key.as_str(),
                    "from" | "to" | "sender" | "recipient" | "owner" | "by" | "contract"
                ) && chain.raw(&attr.value).is_ok()
                {
                    pending.insert((contract.into(), attr.value.clone()));
                }
            }
        }
        for log in logs(event)? {
            if let Some(token) = transfer(chain, &log)?
                && !token.bank
            {
                for owner in token.owners {
                    pending.insert((
                        token.contract.to_string(),
                        format!("0x{}", hex::encode(owner)),
                    ));
                }
            }
        }
    }
    Ok(pending)
}

pub fn touched(chain: &Chain, events: &[Event]) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    for event in events {
        for a in &event.attributes {
            if matches!(
                a.key.as_str(),
                "sender"
                    | "recipient"
                    | "receiver"
                    | "spender"
                    | "delegator"
                    | "withdraw_address"
                    | "address"
                    | "from"
                    | "to"
            ) && let Ok(raw) = chain.raw(&a.value)
                && !chain.ignored(&raw)
                && let Ok(addr) = chain.label(&raw)
            {
                out.insert(addr);
            }
        }
    }
    out
}

#[derive(Deserialize)]
struct Transfer {
    sender: String,
    receiver: String,
    amount: String,
    denom: String,
}
struct Sent {
    packet: Packet,
    sender: Vec<u8>,
    denom: String,
    amount: u128,
}

fn packet_transfer(e: &Event) -> Option<Transfer> {
    if let Some(value) = e.attr("packet_data_hex") {
        serde_json::from_slice(&hex::decode(value).ok()?).ok()
    } else {
        serde_json::from_str(e.attr("packet_data")?).ok()
    }
}

fn acknowledgement(e: &Event) -> Option<bool> {
    let v: serde_json::Value = if let Some(hex) = e.attr("packet_ack_hex") {
        serde_json::from_slice(&hex::decode(hex).ok()?).ok()?
    } else {
        serde_json::from_str(e.attr("packet_ack")?).ok()?
    };
    if v.get("result").is_some() {
        Some(true)
    } else if v.get("error").is_some() {
        Some(false)
    } else {
        None
    }
}

fn packet_event(
    registry: &Registry,
    chain: &Chain,
    event: &Event,
    tx_hash: &str,
    signals: &mut Vec<Signal>,
    sent: &mut Vec<Sent>,
    participants: &mut BTreeSet<Vec<u8>>,
) -> Result<()> {
    let kind = event.kind.as_str();
    if !matches!(
        kind,
        "send_packet"
            | "recv_packet"
            | "acknowledge_packet"
            | "write_acknowledgement"
            | "timeout_packet"
    ) {
        return Ok(());
    }
    if event.attr("packet_src_port") != Some("transfer") {
        return Ok(());
    }
    let channel = event.attr("packet_src_channel").context("source channel")?;
    let dest_side = matches!(kind, "write_acknowledgement" | "recv_packet");
    let local = if dest_side {
        event
            .attr("packet_dst_channel")
            .context("destination channel")?
    } else {
        channel
    };
    let Some(other) = chain.channels.get(&format!("transfer/{local}")) else {
        return Ok(());
    };
    let source = if dest_side { *other } else { chain.id };
    let packet = Packet {
        source,
        port: "transfer".into(),
        channel: channel.into(),
        sequence: event
            .attr("packet_sequence")
            .context("IBC sequence")?
            .parse()?,
    };
    packet.id()?;
    if kind == "send_packet" {
        let Some(data) = packet_transfer(event) else {
            return Ok(());
        };
        let Ok(sender) = chain.raw(&data.sender) else {
            return Ok(());
        };
        let owner = state::address(chain.coin_type, &sender)?;
        participants.insert(owner.clone());
        let mut keys = vec![owner];
        if let Ok(dest) = registry.chain(*other)
            && let Ok(receiver) = dest.key(&data.receiver)
        {
            keys.push(receiver);
        }
        signals.push(Signal::Send {
            packet: packet.clone(),
            tx: tx_hash.into(),
            participants: keys,
        });
        if let Ok(amount) = data.amount.parse() {
            sent.push(Sent {
                packet,
                sender,
                denom: data.denom,
                amount,
            });
        }
    } else {
        if kind == "acknowledge_packet" {
            signals.push(Signal::Acknowledged {
                packet: packet.clone(),
            });
        }
        let outcome = match (kind, acknowledgement(event)) {
            ("recv_packet", _) => Outcome::Received,
            ("timeout_packet", _) => Outcome::TimedOut,
            ("write_acknowledgement", Some(false)) => Outcome::AwaitingRefund,
            ("acknowledge_packet", Some(false)) => Outcome::Refunded,
            (_, Some(true)) => Outcome::Completed,
            _ => return Ok(()),
        };
        // A relayer often pays the fee. Index the packet owner's history
        // even when an acknowledgement changes no bank balance.
        if let Some(data) = packet_transfer(event) {
            let address = if dest_side {
                &data.receiver
            } else {
                &data.sender
            };
            if let Ok(owner) = chain.raw(address)
                && !chain.ignored(&owner)
            {
                participants.insert(state::address(chain.coin_type, &owner)?);
            }
        }
        signals.push(Signal::Receipt {
            write_ack: kind == "write_acknowledgement",
            packet,
            tx: tx_hash.into(),
            outcome,
        });
    }
    Ok(())
}

fn collect_events(
    registry: &Registry,
    chain: &Chain,
    events: &[Event],
    tx_hash: &str,
    signals: &mut Vec<Signal>,
) -> Result<BTreeSet<Vec<u8>>> {
    let mut participants = touched(chain, events)
        .iter()
        .map(|a| chain.key(a))
        .collect::<Result<BTreeSet<_>>>()?;
    let mut sent = Vec::new();
    let mut mints = Vec::new();
    for event in events {
        packet_event(
            registry,
            chain,
            event,
            tx_hash,
            signals,
            &mut sent,
            &mut participants,
        )?;
        if chain.coin_type == 60 {
            for log in logs(event)? {
                if let Some(token) = transfer(chain, &log)? {
                    for owner in token.owners {
                        participants.insert(state::address(chain.coin_type, &owner)?);
                    }
                }
                if chain.adapter == "injective"
                    && !chain.cctp_denom.is_empty()
                    && let Some(mint) = cctp::mint(&log)?
                {
                    mints.push(mint);
                }
            }
        }
    }
    // Only link an unambiguous, same-transaction packet from the actual
    // recipient for the exact net USDC amount. Independent sends stay separate.
    let single = mints.len() == 1 && !tx_hash.is_empty();
    for mint in mints {
        participants.insert(state::address(60, &mint.owner)?);
        let matches = sent
            .iter()
            .filter(|s| {
                s.sender == mint.owner && s.amount == mint.net && s.denom == chain.cctp_denom
            })
            .collect::<Vec<_>>();
        let packet = (single && matches.len() == 1).then(|| matches[0].packet.clone());
        if !tx_hash.is_empty() {
            signals.push(mint.signal(tx_hash, packet)?);
        }
    }
    Ok(participants)
}

pub fn collect(
    registry: &Registry,
    chain: &Chain,
    b: &Block,
    out: &mut Portfolio,
) -> Result<Vec<Signal>> {
    collect_with_authority(registry, chain, b, out, None)
}

pub(super) fn collect_with_authority(
    registry: &Registry,
    chain: &Chain,
    b: &Block,
    out: &mut Portfolio,
    authority: Option<&crate::wire::Authority>,
) -> Result<Vec<Signal>> {
    let mut additional = std::collections::BTreeMap::<u32, BTreeSet<Vec<u8>>>::new();
    if let Some(rows) = authority {
        for a in &rows.actions {
            for who in [&a.granter, &a.grantee] {
                if !who.is_empty() {
                    additional
                        .entry(a.tx_index)
                        .or_default()
                        .insert(chain.key(who)?);
                }
            }
        }
        for row in &rows.rotations {
            for k in &row.keys {
                additional
                    .entry(k.tx_index)
                    .or_default()
                    .insert(k.addr_key.clone());
            }
        }
    }
    let mut signals = Vec::new();
    collect_events(registry, chain, &b.events, "", &mut signals)?;
    for (index, tx) in b.executions.iter().enumerate() {
        let hash = hex::decode(&tx.hash)?;
        ensure!(hash.len() == 32, "invalid transaction hash");
        let mut keys = if tx.code == 0 {
            collect_events(registry, chain, &tx.events, &tx.hash, &mut signals)?
        } else {
            touched(chain, &tx.events)
                .iter()
                .map(|a| chain.key(a))
                .collect::<Result<_>>()?
        };
        if let Some(extra) = additional.remove(&index.try_into()?) {
            keys.extend(extra);
        }
        let kind = tx
            .events
            .iter()
            .find(|e| e.kind == "message")
            .and_then(|e| e.attr("action"))
            .unwrap_or("transaction");
        for owner in keys {
            account(out, chain.id, owner).transactions.push(TxSummary {
                chain_id: chain.id,
                height: b.height,
                index: index.try_into()?,
                tx_hash: hash.clone(),
                time_ms: b.time_ms,
                code: tx.code,
                kind: kind.chars().filter(char::is_ascii).take(128).collect(),
            });
        }
    }
    Ok(signals)
}
