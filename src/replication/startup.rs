//! Bounded replay while the new reader is still out of rotation. Live
//! delivery always uses a separate transaction and notification per frame.
use super::*;
use crate::{db::Db, state};
use std::collections::BTreeMap;

pub const TAG: u32 = u32::MAX - 1;
pub const FRAME_LIMIT: usize = 128;
const TARGET_BYTES: usize = 8 << 20;
// Stop after reaching the target. The last frame can itself be 16 MiB.
pub const MAX_BYTES: usize = TARGET_BYTES + MAX_FRAME_BYTES + 4;

/// A contiguous prefix of a known backlog, stamped from stream metadata.
pub struct Batch {
    start: u64,
    last: u64,
    bytes: Vec<u8>,
}

impl Batch {
    pub fn new(applied: u64) -> Self {
        Self {
            start: applied,
            last: applied,
            bytes: Vec::new(),
        }
    }
    pub fn count(&self) -> usize {
        (self.last - self.start) as usize
    }
    pub fn full(&self) -> bool {
        self.count() >= FRAME_LIMIT || self.bytes.len() >= TARGET_BYTES
    }
    pub fn push(&mut self, seq: u64, payload: &[u8]) -> Result<()> {
        ensure!(!self.full(), "startup batch is full");
        ensure!(
            self.last.checked_add(1) == Some(seq),
            "delivery gap or replay"
        );
        let body = stamp(seq, payload)?;
        self.bytes
            .extend_from_slice(&(body.len() as u32).to_be_bytes());
        self.bytes.extend_from_slice(&body);
        self.last = seq;
        Ok(())
    }
    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }
}

impl<R: AsyncBufRead + Unpin, W: AsyncWrite + Unpin> Replica<R, W> {
    /// Advance the delivery cursor only after the reader's durable ACK.
    pub async fn replay(&mut self, batch: &Batch) -> Result<()> {
        ensure!(
            self.startup && batch.start == self.applied && batch.last > self.applied,
            "invalid startup replay"
        );
        self.writer.write_u32(TAG).await?;
        self.writer.write_u32(batch.bytes.len().try_into()?).await?;
        self.writer.write_all(&batch.bytes).await?;
        self.writer.flush().await?;
        ensure!(
            ack(&mut self.reader).await? == batch.last,
            "unexpected startup ack"
        );
        self.applied = batch.last;
        Ok(())
    }
}

#[derive(Default)]
pub struct Applied {
    pub seq: u64,
    pub frames: usize,
    pub encoded: u64,
    pub summaries: u64,
    pub timestamps: BTreeMap<u32, u64>,
}

/// Decode one frame at a time. A gap, invalid transition or incomplete
/// envelope drops the whole transaction, including all earlier watermarks.
pub fn install(db: &Db, mut body: &[u8]) -> Result<Applied> {
    ensure!(!body.is_empty() && body.len() <= MAX_BYTES);
    let mut tx = db.begin(true)?;
    let mut stats = Applied::default();
    let start = body.len();
    while !body.is_empty() {
        ensure!(stats.frames < FRAME_LIMIT && start - body.len() < TARGET_BYTES);
        let length =
            u32::from_be_bytes(body.get(..4).context("short length")?.try_into()?) as usize;
        ensure!(
            (1..=MAX_FRAME_BYTES).contains(&length) && body.len() - 4 >= length,
            "invalid startup frame length"
        );
        let frame = BlockFrame::decode(&body[4..4 + length])?;
        stats.seq = frame.global_seq;
        stats.frames += 1;
        stats.encoded += length as u64;
        stats.summaries += frame
            .changes
            .iter()
            .map(|delta| delta.transactions.len() as u64)
            .sum::<u64>();
        if frame.chain_id != 0 {
            stats.timestamps.insert(frame.chain_id, frame.time_ms);
        }
        state::write_frame(&mut tx, frame, None)?;
        body = &body[4 + length..];
    }
    tx.commit()?;
    Ok(stats)
}
