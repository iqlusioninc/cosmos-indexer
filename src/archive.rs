//! Immutable objects are materialized before the LMDB head moves. A failed
//! commit may leave an unreferenced object. Replaying it is idempotent.
use crate::{
    db::{Table, Tx},
    wire::*,
};
use anyhow::{Result, ensure};
use prost::Message;
use sha2::{Digest, Sha256};
use std::{collections::BTreeSet, io::Write, path::Path};

pub const BUCKET_SIZE: usize = 50;
const MAX_HISTORY_BYTES: usize = 8 << 20;

pub fn immutable(path: &Path, bytes: &[u8]) -> Result<()> {
    install(path, bytes, None)
}

// A bucket's identity is the digest of the Protobuf, not of the Zstd
// transport encoding. Independent processes may link different encoders.
pub fn history_file(path: &Path, expected: &[u8]) -> Result<Vec<u8>> {
    let info = std::fs::symlink_metadata(path)?;
    ensure!(
        info.is_file() && info.len() <= MAX_HISTORY_BYTES as u64,
        "invalid history file"
    );
    let decoded = zstd::bulk::decompress(&std::fs::read(path)?, MAX_HISTORY_BYTES)?;
    ensure!(
        Sha256::digest(&decoded).as_slice() == expected,
        "history digest mismatch"
    );
    Ok(decoded)
}

fn install(path: &Path, bytes: &[u8], history: Option<&[u8]>) -> Result<()> {
    let parent = path.parent().unwrap_or(Path::new("."));
    std::fs::create_dir_all(parent)?;
    let mut tmp = tempfile::NamedTempFile::new_in(parent)?;
    tmp.write_all(bytes)?;
    tmp.as_file().sync_all()?;
    match tmp.persist_noclobber(path) {
        Ok(_) => std::fs::File::open(parent)?.sync_all()?,
        Err(e) if e.error.kind() == std::io::ErrorKind::AlreadyExists => {
            if let Some(original) = history {
                ensure!(
                    history_file(path, &Sha256::digest(original))? == original,
                    "history conflict"
                );
            } else {
                ensure!(
                    !path.is_symlink() && std::fs::read(path)? == bytes,
                    "immutable object conflict"
                );
            }
        }
        Err(e) => return Err(e.into()),
    }
    Ok(())
}

pub(crate) fn validate_asset(e: &DenomMeta) -> Result<()> {
    ensure!(e.denom_id != 0 && (1..=65535).contains(&e.chain_id));
    ensure!(
        e.symbol.len() <= 128 && e.ibc_trace.len() <= 4096,
        "oversized asset label"
    );
    ensure!(!e.raw_denom.is_empty() && e.raw_denom.len() <= 256 && e.decimals <= 38);
    if !e.ibc_trace.is_empty() {
        ensure!(
            e.raw_denom
                == format!(
                    "ibc/{}",
                    hex::encode_upper(Sha256::digest(e.ibc_trace.as_bytes()))
                ),
            "incorrect IBC trace hash"
        );
    }
    ensure!(
        e.manual_redeem_at_ms == 0 || (e.pause_at_ms > 0 && e.pause_at_ms <= e.manual_redeem_at_ms),
        "invalid lifecycle order"
    );
    ensure!(matches!(
        e.lifecycle.as_str(),
        "ACTIVE" | "ACTIVE_CANONICAL" | "DEPRECATED_MIGRATE" | "PAUSED" | "PAUSED_MANUAL_REDEEM"
    ));
    Ok(())
}

pub(crate) fn validate_dictionary(root: &Path, dict: &DenomDictionary) -> Result<()> {
    ensure!(
        dict.version > 0 && !dict.entries.is_empty(),
        "empty dictionary"
    );
    let mut seen = BTreeSet::new();
    for (i, e) in dict.entries.iter().enumerate() {
        validate_asset(e)?;
        ensure!(e.denom_id as usize == i + 1);
        ensure!(
            seen.insert((e.chain_id, &e.raw_denom)),
            "duplicate denomination"
        );
    }
    let dir = root.join("denoms");
    if dict.version > 1 {
        let prev = DenomDictionary::decode(
            std::fs::read(dir.join(format!("v{}.pb", dict.version - 1)))?.as_slice(),
        )?;
        ensure!(prev.version == dict.version - 1 && prev.entries.len() <= dict.entries.len());
        for (old, new) in prev.entries.iter().zip(&dict.entries) {
            ensure!(
                (old.chain_id, old.denom_id, &old.raw_denom, old.decimals)
                    == (new.chain_id, new.denom_id, &new.raw_denom, new.decimals),
                "denom identity and scale are immutable"
            );
        }
    }
    Ok(())
}

pub fn dictionary(root: &Path, dict: DenomDictionary) -> Result<()> {
    validate_dictionary(root, &dict)?;
    publish_dictionary(root, &dict)
}

pub(crate) fn publish_dictionary(root: &Path, dict: &DenomDictionary) -> Result<()> {
    immutable(
        &root.join("denoms").join(format!("v{}.pb", dict.version)),
        &dict.encode_to_vec(),
    )
}

pub fn head(tx: &Tx<'_>, addr: &[u8]) -> Result<HistoryHead> {
    match tx.get(Table::Head, addr)? {
        Some(v) => Ok(HistoryHead::decode(v.as_slice())?),
        None => Ok(HistoryHead {
            addr_key: addr.to_vec(),
            ..Default::default()
        }),
    }
}

pub fn append(
    tx: &mut Tx<'_>,
    root: Option<&Path>,
    key: &[u8],
    chain: u32,
    height: u64,
    entries: Vec<TxSummary>,
) -> Result<()> {
    if entries.is_empty() {
        return Ok(());
    }
    let mut head = head(tx, key)?;
    let mut last = None;
    for entry in entries {
        ensure!(
            entry.chain_id == chain
                && entry.height == height
                && entry.tx_hash.len() == 32
                && entry.kind.len() <= 128,
            "invalid transaction summary"
        );
        ensure!(
            last.is_none_or(|i| i < entry.index),
            "transactions out of order"
        );
        last = Some(entry.index);
        head.entries.push(entry);
        if head.entries.len() == BUCKET_SIZE {
            let bucket = HistoryBucket {
                number: head.sealed,
                entries: std::mem::take(&mut head.entries),
                previous_bucket: std::mem::take(&mut head.latest_bucket),
            };
            let bytes = bucket.encode_to_vec();
            let digest = Sha256::digest(&bytes);
            if let Some(root) = root {
                let path = root
                    .join("history")
                    .join(format!("{}.pb.zst", hex::encode(digest)));
                install(&path, &zstd::encode_all(&bytes[..], 3)?, Some(&bytes))?;
            }
            head.latest_bucket = digest.to_vec();
            head.sealed = head
                .sealed
                .checked_add(1)
                .ok_or_else(|| anyhow::anyhow!("history overflow"))?;
        }
    }
    tx.put(Table::Head, key, &head.encode_to_vec())
}

/// Ensure that clients can fetch a dictionary before announcing it through
/// JetStream. The receipt is private to the local origin and names the exact
/// destination. The archiver writes it atomically after a successful PUT.
pub struct PublicationGate {
    root: std::path::PathBuf,
    receipts: std::path::PathBuf,
    confirmed: u32,
}

impl PublicationGate {
    pub fn new(root: std::path::PathBuf, destination: &str) -> Result<Self> {
        ensure!(!destination.is_empty(), "empty archive destination");
        let id = hex::encode(Sha256::digest(destination.as_bytes()));
        let receipts = root.join(".published").join(id);
        Ok(Self {
            root,
            receipts,
            confirmed: 0,
        })
    }

    pub async fn wait(&mut self, version: u32, timeout: std::time::Duration) -> Result<()> {
        if version == self.confirmed {
            return Ok(());
        }
        ensure!(version > self.confirmed, "publication regressed");
        let key = format!("denoms/v{version}.pb");
        let expected = Sha256::digest(std::fs::read(self.root.join(&key))?);
        let marker = self.receipts.join(&key);
        let start = std::time::Instant::now();
        loop {
            match std::fs::read(&marker) {
                Ok(bytes) => {
                    ensure!(bytes == expected[..], "wrong archive receipt for {key}");
                    self.confirmed = version;
                    return Ok(());
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    ensure!(
                        start.elapsed() < timeout,
                        "waiting for archive receipt for {key}"
                    );
                    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                }
                Err(e) => return Err(e.into()),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn immutable_history_survives_codec_changes_but_rejects_corruption() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("page");
        let raw = b"a sealed protobuf page".repeat(50);
        let first = zstd::bulk::compress(&raw, 1)?;
        let retry = zstd::encode_all(&raw[..], 3)?;
        assert_ne!(first, retry);
        install(&path, &first, Some(&raw))?;
        install(&path, &retry, Some(&raw))?;
        assert_eq!(std::fs::read(&path)?, first);
        assert!(immutable(&path, &retry).is_err());
        assert!(install(&path, &retry, Some(b"different")).is_err());
        std::fs::write(&path, &first[..first.len() - 1])?;
        assert!(install(&path, &retry, Some(&raw)).is_err());
        Ok(())
    }

    #[tokio::test]
    async fn gate_requires_matching_version_and_destination() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let root = tmp.path();
        let mut gate = PublicationGate::new(root.to_owned(), "file:///one")?;
        let key = "denoms/v1.pb";
        let timeout = std::time::Duration::ZERO;
        immutable(&root.join(key), b"version-1")?;
        assert!(gate.wait(1, timeout).await.is_err());
        let mut other = PublicationGate::new(root.to_owned(), "file:///two")?;
        immutable(&other.receipts.join(key), b"corrupt")?;
        assert!(gate.wait(1, timeout).await.is_err());
        assert!(other.wait(1, timeout).await.is_err());
        immutable(&gate.receipts.join(key), &Sha256::digest(b"version-1"))?;
        gate.wait(1, timeout).await?;
        gate.wait(1, timeout).await?;
        assert!(gate.wait(2, timeout).await.is_err());
        Ok(())
    }
}
