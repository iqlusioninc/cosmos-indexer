//! Persistent path joins. A packet can arrive before the source event, and an
//! on-chain mint can race the off-chain attestation poller. Aliases are only
//! introduced by a shared, verified identifier, never an amount or timestamp.
use crate::{
    db::{Table, Tx},
    wire::CrossChainJourney,
};
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

mod retention;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(deny_unknown_fields)]
pub struct Packet {
    pub source: u32,
    pub port: String,
    pub channel: String,
    pub sequence: u64,
}
impl Packet {
    pub fn id(&self) -> Result<String> {
        ensure!(self.source > 0 && self.port == "transfer" && self.sequence > 0);
        let number = self
            .channel
            .strip_prefix("channel-")
            .context("channel")?
            .parse::<u64>()?;
        ensure!(self.channel == format!("channel-{number}"));
        Ok(format!(
            "ibc/{}/{}/{}/{}",
            self.source, self.port, self.channel, self.sequence
        ))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct BurnId {
    pub domain: u32,
    pub tx: String,
    pub index: u32,
}
impl BurnId {
    pub fn id(&self) -> Result<String> {
        ensure!(
            matches!(self.domain, 0 | 3 | 5 | 6),
            "unsupported CCTP source"
        );
        if self.domain == 5 {
            ensure!(bs58::decode(&self.tx).into_vec()?.len() == 64);
        } else {
            ensure!(hex::decode(self.tx.strip_prefix("0x").context("burn hash")?)?.len() == 32);
            ensure!(self.tx == self.tx.to_ascii_lowercase());
        }
        Ok(format!("burn/{}/{}/{}", self.domain, self.tx, self.index))
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Signal {
    Burn {
        burn: BurnId,
        participants: Vec<Vec<u8>>,
    },
    Attestation {
        burn: BurnId,
        nonce: String,
    },
    Mint {
        domain: u32,
        nonce: String,
        tx: String,
        packet: Option<Packet>,
        participants: Vec<Vec<u8>>,
    },
    Send {
        packet: Packet,
        tx: String,
        participants: Vec<Vec<u8>>,
    },
    Acknowledged {
        packet: Packet,
    },
    Receipt {
        packet: Packet,
        write_ack: bool,
        tx: String,
        outcome: Outcome,
    },
}
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Outcome {
    Received,
    Completed,
    TimedOut,
    Refunded,
    AwaitingRefund,
}

#[derive(Default, Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
struct Path {
    send_height: Option<u64>,
    ack_height: Option<u64>,
    ack_tx: String,
    acknowledged: bool,
    burn: Option<BurnId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    burn_fingerprint: Option<[u8; 32]>,
    nonce: Option<String>,
    packet: Option<String>,
    participants: BTreeSet<Vec<u8>>,
    sent: String,
    minted: String,
    destination: String,
    outcome: Option<Outcome>,
    time: u64,
}

impl Path {
    fn keys(&self) -> Result<Vec<String>> {
        let mut ids = vec![];
        if let Some(b) = &self.burn {
            ids.push(b.id()?);
        }
        if let Some(n) = &self.nonce {
            ids.push(n.clone());
        }
        if let Some(p) = &self.packet {
            ids.push(p.clone());
        }
        Ok(ids)
    }
    fn uid(&self) -> Result<Vec<u8>> {
        Ok(blake3::hash(
            self.keys()?
                .first()
                .context("missing path identity")?
                .as_bytes(),
        )
        .as_bytes()[..16]
            .to_vec())
    }
    fn merge(&mut self, other: &Self) -> Result<()> {
        macro_rules! merge_option {
            ($name:ident) => {
                if let Some(v) = &other.$name {
                    ensure!(
                        self.$name.as_ref().is_none_or(|x| x == v),
                        "conflicting journey link"
                    );
                    self.$name = Some(v.clone());
                }
            };
        }
        merge_option!(send_height);
        merge_option!(ack_height);
        self.acknowledged |= other.acknowledged;
        merge_option!(burn);
        merge_option!(burn_fingerprint);
        merge_option!(nonce);
        merge_option!(packet);
        for (ours, theirs) in [
            (&mut self.sent, &other.sent),
            (&mut self.ack_tx, &other.ack_tx),
            (&mut self.minted, &other.minted),
        ] {
            if !theirs.is_empty() {
                ensure!(ours.is_empty() || ours == theirs, "conflicting journey tx");
                ours.clone_from(theirs);
            }
        }
        if let Some(outcome) = other.outcome {
            match (self.outcome, outcome) {
                (Some(Outcome::Received), Outcome::TimedOut)
                | (Some(Outcome::TimedOut), Outcome::Received) => {
                    anyhow::bail!("receipt after timeout")
                }
                (Some(_), Outcome::Received) => {}
                (Some(Outcome::Received), _) => {
                    self.outcome = Some(outcome);
                    self.destination.clone_from(&other.destination);
                }
                (Some(Outcome::Refunded), Outcome::AwaitingRefund) => {}
                (Some(Outcome::AwaitingRefund), Outcome::Refunded) | (None, _) => {
                    self.outcome = Some(outcome);
                    self.destination.clone_from(&other.destination);
                }
                (Some(prev), _) => ensure!(prev == outcome, "conflicting packet outcome"),
            }
        }
        self.participants.extend(other.participants.iter().cloned());
        ensure!(self.participants.len() <= 8 && self.participants.iter().all(|a| a.len() == 16));
        self.time = self.time.max(other.time);
        Ok(())
    }
    fn journey(&self) -> Result<CrossChainJourney> {
        let stage = match self.outcome {
            Some(Outcome::AwaitingRefund) if self.acknowledged => "REFUNDED",
            Some(Outcome::Received) | None if self.acknowledged => "ACKNOWLEDGED",
            Some(Outcome::Received) => "AWAITING_ACK",
            Some(Outcome::Completed) => "COMPLETED",
            Some(Outcome::TimedOut) => "TIMED_OUT",
            Some(Outcome::Refunded) => "REFUNDED",
            Some(Outcome::AwaitingRefund) => "AWAITING_REFUND",
            None if self.packet.is_some() => "IBC_IN_FLIGHT",
            None if !self.minted.is_empty() => "COMPLETED",
            None if self.nonce.is_some() => "ATTESTATION_READY",
            None => "BURNED_ON_SOURCE",
        };
        Ok(CrossChainJourney {
            uid: self.uid()?,
            addr_keys: self.participants.iter().cloned().collect(),
            stage: stage.into(),
            cctp_id: self
                .nonce
                .as_deref()
                .unwrap_or_default()
                .as_bytes()
                .to_vec(),
            ibc_id: self
                .packet
                .as_deref()
                .unwrap_or_default()
                .as_bytes()
                .to_vec(),
            terminal: matches!(
                stage,
                "COMPLETED" | "TIMED_OUT" | "REFUNDED" | "ACKNOWLEDGED"
            ),
            ibc_send_tx: self.sent.clone(),
            ibc_send_height: self.send_height.unwrap_or_default(),
            ibc_ack_tx: self.ack_tx.clone(),
            ibc_ack_height: self.ack_height.unwrap_or_default(),
            ibc_acknowledged: self.acknowledged,
            source_tx: self
                .burn
                .as_ref()
                .map_or_else(|| self.sent.clone(), |b| b.tx.clone()),
            destination_tx: if self.destination.is_empty() {
                self.minted.clone()
            } else {
                self.destination.clone()
            },
            updated_ms: self.time,
        })
    }
}

fn nonce_id(domain: u32, nonce: &str) -> Result<String> {
    ensure!(matches!(domain, 0 | 3 | 5 | 6));
    let bytes = hex::decode(nonce.strip_prefix("0x").unwrap_or(nonce))?;
    ensure!(bytes.len() == 32 && bytes.iter().any(|&b| b != 0));
    Ok(format!("cctp/{domain}/29/{}", hex::encode(bytes)))
}

pub fn correlate(
    tx: &mut Tx<'_>,
    signals: Vec<Signal>,
    time: u64,
    height: u64,
) -> Result<Vec<CrossChainJourney>> {
    let mut changes = BTreeMap::new();
    if height > 0 {
        retention::sweep(tx, time)?;
    }
    for signal in signals {
        let mut path = Path {
            time,
            ..Default::default()
        };
        match signal {
            Signal::Burn { burn, participants } => {
                path.burn = Some(burn);
                path.participants.extend(participants);
                ensure!(!path.participants.is_empty() && path.participants.len() <= 8);
                let mut hasher = blake3::Hasher::new();
                for key in &path.participants {
                    ensure!(key.len() == 16);
                    hasher.update(key);
                }
                path.burn_fingerprint = Some(*hasher.finalize().as_bytes());
            }
            Signal::Attestation { burn, nonce } => {
                path.nonce = Some(nonce_id(burn.domain, &nonce)?);
                path.burn = Some(burn);
            }
            Signal::Mint {
                domain,
                nonce,
                tx,
                packet,
                participants,
            } => {
                path.nonce = Some(nonce_id(domain, &nonce)?);
                path.packet = packet.map(|p| p.id()).transpose()?;
                ensure!(!tx.is_empty());
                path.minted = tx;
                path.participants.extend(participants);
            }
            Signal::Send {
                packet,
                tx,
                participants,
            } => {
                path.packet = Some(packet.id()?);
                path.sent = tx;
                path.send_height = Some(height);
                path.participants.extend(participants);
            }
            Signal::Acknowledged { packet } => {
                path.packet = Some(packet.id()?);
                path.acknowledged = true;
            }
            Signal::Receipt {
                write_ack,
                packet,
                tx,
                outcome,
            } => {
                path.packet = Some(packet.id()?);
                if write_ack {
                    path.ack_tx = tx.clone();
                    path.ack_height = Some(height);
                }
                path.destination = tx;
                path.outcome = Some(outcome);
            }
        }
        if retention::duplicate(tx, &path)? {
            continue;
        }
        let mut previous = vec![];
        for id in path.keys()? {
            if let Some(v) = tx.get(Table::Origin, id.as_bytes())? {
                let other: Path = serde_json::from_slice(&v)?;
                path.merge(&other)?;
                previous.push(other);
            }
        }
        ensure!(path.participants.len() <= 8 && path.participants.iter().all(|k| k.len() == 16));
        let journey = path.journey()?;
        for other in previous {
            other.cancel(tx)?;
            let mut alias = other.journey()?;
            if alias.uid != journey.uid && !alias.addr_keys.is_empty() {
                alias.stage = "LINKED".into();
                alias.terminal = true;
                changes.insert(alias.uid.clone(), alias);
            }
        }
        let data = serde_json::to_vec(&path)?;
        let keys = path.keys()?;
        path.schedule(tx, &keys[0])?;
        for id in keys {
            tx.put(Table::Origin, id.as_bytes(), &data)?;
        }
        if !journey.addr_keys.is_empty() {
            changes.insert(journey.uid.clone(), journey);
        }
    }
    Ok(changes.into_values().collect())
}

#[cfg(test)]
mod tests;
