//! Strict CCTP V2 decoding for transfers into domain 29. This module tracks
//! status only. It never submits attestations or infers an account balance.
use super::correlation::{BurnId, Packet, Signal};
use crate::state;
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use sha3::{Digest, Keccak256};

pub const SOL_MESSENGER: &str = "CCTPV2vPZJS2u2BBsUoscuikbYjnpFmbFsvVuJdgUMQe";
pub const SOL_USDC: &str = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v";
pub const HUB: u32 = 29;
pub const MESSENGER: &str = "0x28b5a0e9c621a5badaa536219b3a228c8168cf5d";
pub const TRANSMITTER: &str = "0x81d40f21f12a8f0e3252bccb954d722d4c464b64";
pub const BURN_EVENT: &str =
    "DepositForBurn(address,uint256,address,bytes32,uint32,bytes32,bytes32,uint256,uint32,bytes)";
pub const RECEIVE_EVENT: &str = "MessageReceived(address,uint32,bytes32,bytes32,uint32,bytes)";
pub const TRANSFER_EVENT: &str = "Transfer(address,address,uint256)";
pub const WITHDRAW_EVENT: &str = "MintAndWithdraw(address,uint256,address,uint256)";
pub const INJ_USDC: &str = "0xa00C59fF5a080D2b954d0c75e46E22a0c371235a";

/// Circle's mainnet source contracts. Both halves of a transfer check the
/// same token, including a mint observed before its source listener catches up.
/// https://developers.circle.com/stablecoins/usdc-contract-addresses
pub fn evm_source(domain: u32) -> Result<(u64, &'static str)> {
    Ok(match domain {
        0 => (1, "0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48"),
        3 => (42161, "0xaf88d065e77c8cC2239327C5EDb3A432268e5831"),
        6 => (8453, "0x833589fCD6eDb6E08f4c7C32D4f71b54bdA02913"),
        _ => anyhow::bail!("unsupported CCTP EVM source"),
    })
}

#[derive(Debug, Deserialize, Serialize, Clone, Default)]
#[serde(rename_all = "camelCase")]
pub struct Log {
    pub address: String,
    pub topics: Vec<String>,
    pub data: String,
    #[serde(default)]
    pub transaction_hash: String,
    #[serde(default)]
    pub log_index: String,
    #[serde(default)]
    pub removed: bool,
}
pub fn topic(signature: &str) -> String {
    format!("0x{}", hex::encode(Keccak256::digest(signature.as_bytes())))
}
pub fn unhex(s: &str) -> Result<Vec<u8>> {
    Ok(hex::decode(
        s.strip_prefix("0x").context("expected 0x prefix")?,
    )?)
}
fn word(bytes: &[u8], n: usize) -> Result<&[u8]> {
    bytes.get(n * 32..n * 32 + 32).context("truncated EVM log")
}
fn small(w: &[u8]) -> Result<u32> {
    ensure!(w.len() == 32 && w[..28] == [0; 28]);
    Ok(u32::from_be_bytes(w[28..].try_into()?))
}
fn amount(w: &[u8]) -> Result<u128> {
    ensure!(w.len() == 32 && w[..16] == [0; 16]);
    Ok(u128::from_be_bytes(w[16..].try_into()?))
}
pub fn evm_address(w: &[u8]) -> Result<&[u8]> {
    ensure!(w.len() == 32 && w[..12] == [0; 12], "invalid EVM address");
    Ok(&w[12..])
}

// Unlike ABI address fields, mintRecipient is an arbitrary bytes32. Preserve
// every bit when matching attestations. Keep canonical spool records readable.
pub(crate) fn recipient_word(raw: &[u8]) -> Result<Vec<u8>> {
    ensure!(raw.len() == 32, "invalid mint recipient");
    Ok(if raw[..12] == [0; 12] {
        &raw[12..]
    } else {
        raw
    }
    .to_vec())
}

// TokenMessengerV2 calls AddressUtils.toAddress when minting on EVM.
// https://github.com/circlefin/evm-cctp-contracts/blob/master/src/messages/v2/AddressUtils.sol
fn mint_owner(word: &[u8]) -> Result<&[u8]> {
    ensure!(matches!(word.len(), 20 | 32), "invalid recipient length");
    Ok(&word[word.len() - 20..])
}
fn dynamic(bytes: &[u8], offset_word: usize) -> Result<&[u8]> {
    let offset = small(word(bytes, offset_word)?)? as usize;
    ensure!(offset == (offset_word + 1) * 32);
    let size = small(word(bytes, offset / 32)?)? as usize;
    ensure!(size <= 65536 && bytes.len() == offset + 32 + size.next_multiple_of(32));
    Ok(&bytes[offset + 32..offset + 32 + size])
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Clone)]
pub struct Burn {
    pub id: BurnId,
    pub token: Vec<u8>,
    pub recipient: Vec<u8>,
    pub depositor: Vec<u8>,
    pub amount: String,
    pub max_fee: String,
    pub hook: Vec<u8>,
    pub caller: Vec<u8>,
    pub finality: u32,
}
impl Burn {
    pub fn signal(&self) -> Result<Signal> {
        let coin = if self.id.domain == 5 { 501 } else { 60 };
        Ok(Signal::Burn {
            burn: self.id.clone(),
            participants: vec![
                state::address(coin, &self.depositor)?,
                state::address(60, mint_owner(&self.recipient)?)?,
            ],
        })
    }
    /// Match by immutable burn content, not the order of an Iris response.
    pub fn attested(&self, message: &[u8]) -> Result<Option<Signal>> {
        let other = message_burn(self.id.clone(), message)?;
        if self != &other {
            return Ok(None);
        }
        ensure!(message[12..44] != [0; 32], "unassigned nonce");
        Ok(Some(Signal::Attestation {
            burn: self.id.clone(),
            nonce: hex::encode(&message[12..44]),
        }))
    }
}

pub fn burn(domain: u32, log: &Log, token: &str) -> Result<Option<Burn>> {
    if log.removed
        || !log.address.eq_ignore_ascii_case(MESSENGER)
        || log.topics.first() != Some(&topic(BURN_EVENT))
    {
        return Ok(None);
    }
    ensure!(matches!(domain, 0 | 3 | 6) && log.topics.len() == 4);
    let data = unhex(&log.data)?;
    if small(word(&data, 2)?)? != HUB || evm_address(&unhex(&log.topics[1])?)? != unhex(token)? {
        return Ok(None);
    }
    ensure!(evm_address(word(&data, 3)?)? == unhex(MESSENGER)?);
    let index = u32::from_str_radix(log.log_index.strip_prefix("0x").context("log index")?, 16)?;
    let id = BurnId {
        domain,
        tx: log.transaction_hash.to_lowercase(),
        index,
    };
    id.id()?;
    Ok(Some(Burn {
        id,
        token: unhex(&log.topics[1])?,
        recipient: recipient_word(word(&data, 1)?)?,
        depositor: evm_address(&unhex(&log.topics[2])?)?.to_vec(),
        amount: amount(word(&data, 0)?)?.to_string(),
        max_fee: amount(word(&data, 5)?)?.to_string(),
        hook: dynamic(&data, 6)?.to_vec(),
        caller: word(&data, 4)?.to_vec(),
        finality: small(&unhex(&log.topics[3])?)?,
    }))
}

pub fn message_burn(id: BurnId, message: &[u8]) -> Result<Burn> {
    ensure!(
        (376..=65912).contains(&message.len()),
        "invalid V2 burn size"
    );
    let u32_at = |n: usize| u32::from_be_bytes(message[n..n + 4].try_into().unwrap());
    ensure!(
        u32_at(0) == 1 && u32_at(4) == id.domain && u32_at(8) == HUB && u32_at(148) == 1,
        "wrong CCTP domain or version"
    );
    ensure!(evm_address(&message[76..108])? == unhex(MESSENGER)?);
    let depositor = if id.domain == 5 {
        ensure!(message[44..76] == bs58::decode(SOL_MESSENGER).into_vec()?);
        message[248..280].to_vec()
    } else {
        ensure!(evm_address(&message[44..76])? == unhex(MESSENGER)?);
        evm_address(&message[248..280])?.to_vec()
    };
    Ok(Burn {
        id,
        token: message[152..184].to_vec(),
        recipient: recipient_word(&message[184..216])?,
        depositor,
        amount: amount(&message[216..248])?.to_string(),
        max_fee: amount(&message[280..312])?.to_string(),
        hook: message[376..].to_vec(),
        caller: message[108..140].to_vec(),
        finality: u32_at(140),
    })
}

pub struct Mint {
    pub domain: u32,
    pub nonce: String,
    pub owner: Vec<u8>,
    pub net: u128,
    pub fee: u128,
    pub finality: u32,
    body_hash: blake3::Hash,
}

impl Mint {
    pub fn signal(&self, tx: &str, packet: Option<Packet>) -> Result<Signal> {
        ensure!(!tx.is_empty(), "missing destination transaction");
        Ok(Signal::Mint {
            domain: self.domain,
            nonce: self.nonce.clone(),
            tx: tx.into(),
            packet,
            participants: vec![state::address(60, &self.owner)?],
        })
    }

    /// Used by the read-only auditor. Compare every byte, including the
    /// executed fee, expiration and hook data, with the destination event.
    pub fn matches_message(&self, bytes: &[u8]) -> Result<bool> {
        Ok(bytes.len() >= 376
            && bytes[4..8] == self.domain.to_be_bytes()
            && bytes[12..44] == unhex(&self.nonce)?
            && bytes[144..148] == self.finality.to_be_bytes()
            && blake3::hash(&bytes[148..]) == self.body_hash)
    }

    pub fn matches_withdraw(&self, event: &Log) -> Result<bool> {
        if event.removed
            || !event.address.eq_ignore_ascii_case(MESSENGER)
            || event.topics.first() != Some(&topic(WITHDRAW_EVENT))
        {
            return Ok(false);
        }
        let data = unhex(&event.data)?;
        ensure!(
            data.len() == 64 && event.topics.len() == 3,
            "invalid MintAndWithdraw"
        );
        Ok(evm_address(&unhex(&event.topics[1])?)? == self.owner
            && evm_address(&unhex(&event.topics[2])?)? == unhex(INJ_USDC)?
            && amount(word(&data, 0)?)? == self.net
            && amount(word(&data, 1)?)? == self.fee)
    }
}

pub fn mint(log: &Log) -> Result<Option<Mint>> {
    if log.removed
        || !log.address.eq_ignore_ascii_case(TRANSMITTER)
        || log.topics.first() != Some(&topic(RECEIVE_EVENT))
    {
        return Ok(None);
    }
    ensure!(log.topics.len() == 4);
    let data = unhex(&log.data)?;
    let domain = small(word(&data, 0)?)?;
    if !matches!(domain, 0 | 3 | 5 | 6) {
        return Ok(None);
    }
    // The transmitter can carry other applications and the messenger
    // can burn other assets. Never attach those to a USDC IBC packet.
    if domain == 5 && word(&data, 1)? != bs58::decode(SOL_MESSENGER).into_vec()? {
        return Ok(None);
    }
    if domain != 5 && evm_address(word(&data, 1)?)? != unhex(MESSENGER)? {
        return Ok(None);
    }
    let body = dynamic(&data, 2)?;
    if body.len() < 228 || body[..4] != 1u32.to_be_bytes() {
        return Ok(None);
    }
    let token = &body[4..36];
    let is_usdc = if domain == 5 {
        token == bs58::decode(SOL_USDC).into_vec()?
    } else {
        token[..12] == [0; 12] && token[12..] == unhex(evm_source(domain)?.1)?
    };
    if !is_usdc {
        return Ok(None);
    }
    let fee = amount(&body[164..196])?;
    let max_fee = amount(&body[132..164])?;
    let gross = amount(&body[68..100])?;
    ensure!(fee <= max_fee && max_fee < gross, "invalid CCTP fee");
    let net = gross - fee;
    let nonce = unhex(&log.topics[2])?;
    ensure!(nonce.len() == 32 && nonce != [0; 32], "invalid CCTP nonce");
    Ok(Some(Mint {
        domain,
        nonce: log.topics[2].clone(),
        owner: mint_owner(&body[36..68])?.to_vec(),
        net,
        fee,
        finality: small(&unhex(&log.topics[3])?)?,
        body_hash: blake3::hash(body),
    }))
}
