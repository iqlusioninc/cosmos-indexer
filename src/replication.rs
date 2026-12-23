//! Bridge between a sequence-aware private log and the loopback replica.
//! Only advance the consumer cursor after the durable LMDB acknowledgement.
use crate::wire::BlockFrame;
use anyhow::{Context, Result, ensure};
use prost::Message;
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWrite, AsyncWriteExt};

pub mod startup;
pub const MAX_FRAME_BYTES: usize = 16 << 20;

pub fn resume(applied: u64, first: u64, last: u64) -> Result<u64> {
    let next = applied.checked_add(1).context("sequence overflow")?;
    ensure!(
        applied <= last,
        "log behind replica; verify stream identity"
    );
    ensure!(
        next >= first,
        "checkpoint required: replay window exhausted"
    );
    Ok(next)
}

pub fn stamp(seq: u64, payload: &[u8]) -> Result<Vec<u8>> {
    let mut frame = BlockFrame::decode(payload)?;
    ensure!(
        seq > 0 && (frame.global_seq == 0 || frame.global_seq == seq),
        "frame/stream sequence mismatch"
    );
    frame.global_seq = seq;
    let encoded = frame.encode_to_vec();
    ensure!(encoded.len() <= MAX_FRAME_BYTES);
    Ok(encoded)
}

pub struct Replica<R, W> {
    reader: R,
    writer: W,
    applied: u64,
    last_tip: u64,
    startup: bool,
}
async fn ack(reader: &mut (impl AsyncBufRead + Unpin)) -> Result<u64> {
    let mut line = String::new();
    ensure!(
        reader.read_line(&mut line).await? != 0,
        "replica disconnected"
    );
    Ok(line.trim_end().parse()?)
}
impl<R: AsyncBufRead + Unpin, W: AsyncWrite + Unpin> Replica<R, W> {
    pub async fn connect(mut reader: R, writer: W) -> Result<Self> {
        let applied = ack(&mut reader).await?;
        Ok(Self {
            reader,
            writer,
            applied,
            last_tip: applied,
            startup: true,
        })
    }
    pub fn applied(&self) -> u64 {
        self.applied
    }
    // Revoke readiness before rebuilding a lost JetStream consumer. Keep the
    // last durable cursor and tip, both of which must remain monotonic.
    pub async fn suspend(&mut self) -> Result<()> {
        self.writer.write_u32(u32::MAX).await?;
        self.writer.flush().await?;
        Ok(())
    }
    pub async fn heartbeat(&mut self, tip: u64) -> Result<()> {
        ensure!(
            tip >= self.applied && tip >= self.last_tip,
            "log tip regressed"
        );
        self.startup = false;
        self.writer.write_u32(0).await?;
        self.writer.write_u64(tip).await?;
        self.writer.flush().await?;
        self.last_tip = tip;
        Ok(())
    }
    pub async fn apply(&mut self, seq: u64, payload: &[u8]) -> Result<()> {
        ensure!(
            Some(seq) == self.applied.checked_add(1),
            "delivery gap or replay"
        );
        let body = stamp(seq, payload)?;
        self.startup = false;
        self.writer.write_u32(body.len().try_into()?).await?;
        self.writer.write_all(&body).await?;
        self.writer.flush().await?;
        ensure!(
            ack(&mut self.reader).await? == seq,
            "unexpected replica ack"
        );
        self.applied = seq;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, BufReader};
    #[tokio::test]
    async fn ordered_tail_and_stale_reader() -> Result<()> {
        let (launcher, replica) = tokio::io::duplex(256);
        let (rx, tx) = tokio::io::split(launcher);
        let worker = tokio::spawn(async move {
            let mut io = replica;
            io.write_all(b"41\n").await.unwrap();
            assert_eq!(io.read_u32().await.unwrap(), 0);
            assert_eq!(io.read_u64().await.unwrap(), 43);
            assert_eq!(io.read_u32().await.unwrap(), u32::MAX);
            for next in [42, 43] {
                let mut bytes = vec![0; io.read_u32().await.unwrap() as usize];
                io.read_exact(&mut bytes).await.unwrap();
                assert_eq!(BlockFrame::decode(&bytes[..]).unwrap().global_seq, next);
                io.write_all(b"42\n").await.unwrap();
            }
        });
        let mut replica = Replica::connect(BufReader::new(rx), tx).await?;
        assert_eq!(resume(41, 42, 43)?, 42);
        assert!(resume(40, 42, 43).is_err());
        assert!(resume(44, 42, 43).is_err());
        replica.heartbeat(43).await?;
        replica.suspend().await?;
        assert!(replica.heartbeat(42).await.is_err());
        let body = BlockFrame {
            chain_id: 3,
            height: 1,
            ..Default::default()
        }
        .encode_to_vec();
        assert!(replica.apply(43, &body).await.is_err());
        replica.apply(42, &body).await?;
        assert!(replica.apply(42, &body).await.is_err());
        assert!(replica.apply(43, &body).await.is_err());
        assert_eq!(replica.applied(), 42);
        worker.await?;
        Ok(())
    }
}
