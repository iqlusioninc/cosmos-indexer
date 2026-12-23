//! Layout 4 puts small portfolios and their last-change sequence in a
//! single leaf record. Large accounts spill once to individually keyed
//! balances. Layouts 2 and 3 retain their separate address metadata.
use super::{amount, seq_of, tagged};
use crate::{
    db::{Table, Tx},
    wire::Balance,
};
use anyhow::{Context, Result, ensure};
use prost::encoding::{decode_varint, encode_varint, encoded_len_varint};
use std::collections::BTreeSet;

const TABLE: Table = Table::Balance;
// Leave room for LMDB's record header, the account key and a second node on
// a 4 KiB leaf. A zero chain ID is reserved for the expanded-layout marker.
const MAX_PACKED: usize = 1900;
const EXPANDED: &[u8] = &[0];
type Id = (u16, u32);

pub(super) fn key(owner: &[u8], chain: u16, denom: u32) -> Vec<u8> {
    [owner, &chain.to_be_bytes(), &denom.to_be_bytes()].concat()
}

pub(super) fn parse(key: &[u8]) -> Result<Id> {
    ensure!(key.len() == 22, "invalid balance key");
    let id = (
        u16::from_be_bytes(key[16..18].try_into()?),
        u32::from_be_bytes(key[18..].try_into()?),
    );
    ensure!(id.0 != 0 && id.1 != 0);
    Ok(id)
}

fn integer(input: &mut &[u8]) -> Result<u64> {
    let len = input.len();
    let n = decode_varint(input)?;
    ensure!(
        n != 0 && len - input.len() == encoded_len_varint(n),
        "invalid packed integer"
    );
    Ok(n)
}

// Every entry carries its own sequence, including zero-valued tombstones.
fn encode(out: &mut Vec<u8>, chain: u16, b: &Balance, seq: u64) {
    encode_varint(u64::from(chain), out);
    encode_varint(u64::from(b.denom_id), out);
    encode_varint(seq, out);
    let first = b
        .amount
        .iter()
        .position(|n| *n != 0)
        .unwrap_or(b.amount.len());
    let digits = &b.amount[first..];
    out.push(digits.len() as u8);
    out.extend_from_slice(digits);
}

struct Entry<'a> {
    id: Id,
    seq: u64,
    digits: &'a [u8],
    encoded: &'a [u8],
}

impl Entry<'_> {
    fn value<'a>(&self, buffer: &'a mut [u8; 32]) -> &'a [u8] {
        let n = self.digits.len();
        buffer[32 - n..].copy_from_slice(self.digits);
        &buffer[if n > 16 { 0 } else { 16 }..]
    }
}

fn unpack(mut data: &[u8], mut visit: impl FnMut(Entry<'_>) -> Result<()>) -> Result<()> {
    ensure!(data.len() <= MAX_PACKED, "oversized packed balances");
    let mut previous = (0, 0);
    while !data.is_empty() {
        let start = data;
        let id = (
            u16::try_from(integer(&mut data)?)?,
            u32::try_from(integer(&mut data)?)?,
        );
        ensure!(previous < id, "unordered packed balances");
        previous = id;
        let seq = integer(&mut data)?;
        let (&n, tail) = data.split_first().context("missing packed amount")?;
        ensure!(n <= 32, "invalid packed width");
        let (digits, rest) = tail
            .split_at_checked(usize::from(n))
            .context("truncated packed amount")?;
        ensure!(digits.first() != Some(&0), "padded packed amount");
        visit(Entry {
            id,
            seq,
            digits,
            encoded: &start[..start.len() - rest.len()],
        })?;
        data = rest;
    }
    Ok(())
}

// Read a packed list or spill marker. Only layout 4 carries the account
// watermark on the same row. It may be newer than every balance in it.
fn packed(tx: &Tx<'_>, owner: &[u8]) -> Result<Option<(Vec<u8>, u64)>> {
    if !tx.inline_balances() {
        return Ok(tx.get(TABLE, owner)?.map(|row| (row, 0)));
    }
    let Some(mut data) = tx.get(Table::Meta, owner)? else {
        return Ok(None);
    };
    let seq = seq_of(&data)?;
    data.truncate(data.len() - 8);
    Ok(Some((data, seq)))
}

fn save(tx: &mut Tx<'_>, owner: &[u8], data: Vec<u8>, seq: u64) -> Result<()> {
    if tx.inline_balances() {
        tx.put(Table::Meta, owner, &tagged(data, seq))
    } else if data.is_empty() {
        tx.delete(TABLE, owner)
    } else {
        tx.put(TABLE, owner, &data)
    }
}

pub(super) fn touch(tx: &mut Tx<'_>, owner: &[u8], seq: u64) -> Result<()> {
    if tx.inline_balances() {
        let (data, _) = packed(tx, owner)?.unwrap_or_default();
        save(tx, owner, data, seq)
    } else {
        tx.put(Table::Meta, owner, &seq.to_be_bytes())
    }
}

pub(crate) fn visit(
    tx: &Tx<'_>,
    owner: &[u8],
    only: Option<u16>,
    read: impl FnMut(u16, u32, &[u8], u64) -> Result<()>,
) -> Result<()> {
    visit_with_meta(tx, owner, only, None, read)
}

// A sync already loaded the owner's metadata from this same transaction.
pub(super) fn visit_with_meta(
    tx: &Tx<'_>,
    owner: &[u8],
    only: Option<u16>,
    meta: Option<&[u8]>,
    mut read: impl FnMut(u16, u32, &[u8], u64) -> Result<()>,
) -> Result<()> {
    ensure!(owner.len() == 16);
    if tx.packed_balances() {
        let row;
        let data = if tx.inline_balances()
            && let Some(meta) = meta
        {
            ensure!(meta.len() >= 8, "truncated account");
            &meta[..meta.len() - 8]
        } else {
            let Some((data, _)) = packed(tx, owner)? else {
                return Ok(());
            };
            row = data;
            &row[..]
        };
        if data != EXPANDED {
            return unpack(data, |row| {
                if only.is_none_or(|c| c == row.id.0) {
                    read(row.id.0, row.id.1, row.value(&mut [0; 32]), row.seq)?;
                }
                Ok(())
            });
        }
    }
    let mut prefix = owner.to_vec();
    if let Some(chain) = only {
        prefix.extend_from_slice(&chain.to_be_bytes());
    }
    tx.scan(TABLE, &prefix, |k, v| {
        if tx.packed_balances() && k == owner && v == EXPANDED {
            return Ok(true);
        }
        let (chain, denom) = parse(k)?;
        let seq = seq_of(v)?;
        let (_, value) = amount(&v[..v.len() - 8])?;
        read(chain, denom, value, seq)?;
        Ok(true)
    })
}

// Merge two sorted streams, copying unchanged records without re-encoding.
fn merge(data: &[u8], chain: u16, seq: u64, changes: &[Balance]) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(data.len() + changes.len() * 16);
    let mut incoming = changes.iter().peekable();
    unpack(data, |row| {
        while let Some(b) = incoming.next_if(|b| (chain, b.denom_id) < row.id) {
            encode(&mut out, chain, b, seq);
        }
        if let Some(b) = incoming.next_if(|b| (chain, b.denom_id) == row.id) {
            encode(&mut out, chain, b, seq);
        } else {
            out.extend_from_slice(row.encoded);
        }
        Ok(())
    })?;
    for b in incoming {
        encode(&mut out, chain, b, seq);
    }
    Ok(out)
}

pub(super) fn update(
    tx: &mut Tx<'_>,
    owner: &[u8],
    chain: u16,
    seq: u64,
    mut changes: Vec<Balance>,
) -> Result<bool> {
    ensure!(owner.len() == 16 && seq > 0 && chain > 0);
    if changes.is_empty() {
        touch(tx, owner, seq)?;
        return Ok(false);
    }
    changes.sort_unstable_by_key(|b| b.denom_id);
    let mut previous = 0;
    let mut deleted = false;
    for b in &changes {
        ensure!(
            b.denom_id > previous && amount(&b.amount).is_ok(),
            "invalid or duplicate balance"
        );
        previous = b.denom_id;
        deleted |= b.amount == [0; 16];
    }
    if !tx.inline_balances() {
        touch(tx, owner, seq)?;
    }
    if tx.packed_balances() {
        let (data, _) = packed(tx, owner)?.unwrap_or_default();
        if data != EXPANDED {
            if changes.len() <= MAX_PACKED / 4 {
                let packed = merge(&data, chain, seq, &changes)?;
                if packed.len() <= MAX_PACKED {
                    save(tx, owner, packed, seq)?;
                    return Ok(deleted);
                }
            }
            // Conversion and all new rows commit in the same transaction.
            unpack(&data, |row| {
                let value = row.value(&mut [0; 32]).to_vec();
                tx.put(
                    TABLE,
                    &key(owner, row.id.0, row.id.1),
                    &tagged(value, row.seq),
                )
            })?;
        }
        if data != EXPANDED || tx.inline_balances() {
            save(tx, owner, EXPANDED.to_vec(), seq)?;
        }
    }
    for b in changes {
        tx.put(
            TABLE,
            &key(owner, chain, b.denom_id),
            &tagged(b.amount, seq),
        )?;
    }
    Ok(deleted)
}

pub(super) fn remove(tx: &mut Tx<'_>, owner: &[u8], ids: BTreeSet<Id>) -> Result<()> {
    if ids.is_empty() {
        return Ok(());
    }
    if tx.packed_balances() {
        let (data, seq) = packed(tx, owner)?.context("missing balances")?;
        if data != EXPANDED {
            let mut out = Vec::with_capacity(data.len());
            unpack(&data, |row| {
                if !ids.contains(&row.id) {
                    out.extend_from_slice(row.encoded);
                }
                Ok(())
            })?;
            return save(tx, owner, out, seq);
        }
    }
    for (chain, denom) in ids {
        tx.delete(TABLE, &key(owner, chain, denom))?;
    }
    Ok(())
}
#[cfg(test)]
mod tests;
