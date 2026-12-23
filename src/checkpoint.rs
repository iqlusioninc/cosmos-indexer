//! Standard seekable Zstandard. Each independent frame covers at most 8 MiB
//! of the compact LMDB. Old streaming decoders skip the final seek table.
//! https://github.com/facebook/zstd/blob/dev/contrib/seekable_format/zstd_seekable_compression_format.md
use anyhow::{Context, Result, ensure};
use cosmos_edge::db::map_size;
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    io::{Read, Write},
    os::unix::fs::FileExt,
    sync::mpsc::sync_channel,
    thread,
};

const BLOCK: usize = 8 << 20;
const SKIPPABLE: u32 = 0x184D_2A5E;
const SEEKABLE: u32 = 0x8F92_EAB1;
const FOOTER: usize = 9;
const HEADER: usize = 8;

fn workers(frames: usize) -> Result<usize> {
    let n = match std::env::var("EDGE_CHECKPOINT_WORKERS") {
        Ok(value) => value.parse::<usize>()?,
        Err(_) => thread::available_parallelism()
            .map_or(1, usize::from)
            .min(4),
    };
    ensure!((1..=8).contains(&n), "expected 1–8 checkpoint workers");
    Ok(n.min(frames))
}

fn emit(file: &mut File, hash: &mut Sha256, bytes: &[u8]) -> Result<()> {
    file.write_all(bytes)?;
    hash.update(bytes);
    Ok(())
}

pub(super) fn pack(source: &File, target: &mut File) -> Result<(String, Vec<u8>)> {
    let limit = map_size()?;
    let size = usize::try_from(source.metadata()?.len())?;
    ensure!((8192..=limit).contains(&size), "invalid LMDB size");
    let frames = size.div_ceil(BLOCK);
    let count = workers(frames)?;
    let mut index_bytes = Vec::with_capacity(HEADER + frames * 40 + FOOTER);
    let mut table = Vec::with_capacity(HEADER + frames * 8 + FOOTER);
    table.extend(SKIPPABLE.to_le_bytes());
    table.extend(((frames * 8 + FOOTER) as u32).to_le_bytes());
    let mut hash = Sha256::new();
    // A bounded channel per lane preserves order and backpressure even when
    // one part compresses much more slowly than its neighbours.
    thread::scope(|scope| -> Result<()> {
        let mut lanes = Vec::new();
        for lane in 0..count {
            let (tx, rx) = sync_channel(1);
            lanes.push(rx);
            scope.spawn(move || {
                let mut codec = match zstd::bulk::Compressor::new(3) {
                    Ok(codec) => codec,
                    Err(error) => {
                        let _ = tx.send((Err(error), 0));
                        return;
                    }
                };
                let mut buffer = vec![0; BLOCK.min(size)];
                for index in (lane..frames).step_by(count) {
                    let offset = index * BLOCK;
                    let len = (size - offset).min(BLOCK);
                    let result = source
                        .read_exact_at(&mut buffer[..len], offset as u64)
                        .and_then(|()| codec.compress(&buffer[..len]))
                        .map(|data| (blake3::hash(&data), data));
                    let failed = result.is_err();
                    if tx.send((result, len)).is_err() || failed {
                        break;
                    }
                }
            });
        }
        for index in 0..frames {
            let (bytes, raw) = lanes[index % count].recv()?;
            let (frame_digest, bytes) = bytes?;
            index_bytes.extend_from_slice(frame_digest.as_bytes());
            emit(target, &mut hash, &bytes)?;
            table.extend(u32::try_from(bytes.len())?.to_le_bytes());
            table.extend((raw as u32).to_le_bytes());
        }
        Ok(())
    })?;
    table.extend((frames as u32).to_le_bytes());
    table.push(0); // No per-frame checksum. The signed digest covers the complete object.
    table.extend(SEEKABLE.to_le_bytes());
    emit(target, &mut hash, &table)?;
    ensure!(
        target.metadata()?.len() <= limit as u64,
        "checkpoint exceeds object limit"
    );
    // The signed manifest commits separately to this optional index. A reader
    // can authenticate each range before decoding, while still checking the
    // digest of the standard .zst object before opening the resulting DB.
    index_bytes.extend_from_slice(&table);
    Ok((hex::encode(hash.finalize()), index_bytes))
}

#[derive(Debug)]
struct Frame {
    offset: u64,
    packed: usize,
    raw: usize,
}

fn word(data: &[u8]) -> usize {
    u32::from_le_bytes(data[..4].try_into().unwrap()) as usize
}

fn seek_table(file: &File, length: usize) -> Result<Option<Vec<Frame>>> {
    let limit = map_size()?;
    if length < FOOTER {
        return Ok(None);
    }
    let mut footer = [0; FOOTER];
    file.read_exact_at(&mut footer, (length - FOOTER) as u64)?;
    if word(&footer[5..]) != SEEKABLE as usize {
        return Ok(None);
    }
    let n = word(&footer);
    ensure!(
        footer[4] == 0 && (1..=limit / BLOCK).contains(&n),
        "invalid checkpoint index"
    );
    let mut table = vec![0; HEADER + n * 8 + FOOTER];
    let start = length
        .checked_sub(table.len())
        .context("truncated seek table")?;
    file.read_exact_at(&mut table, start as u64)?;
    let (frames, covered) = parse_table(&table, limit)?;
    ensure!(covered == start, "seek table does not cover checkpoint");
    Ok(Some(frames))
}

fn parse_table(table: &[u8], limit: usize) -> Result<(Vec<Frame>, usize)> {
    ensure!(table.len() >= HEADER + FOOTER);
    let (entries, footer) = table.split_at(table.len() - FOOTER);
    let n = word(footer);
    ensure!(
        (1..=limit / BLOCK).contains(&n)
            && entries.len() == HEADER + n * 8
            && footer[4] == 0
            && word(&footer[5..]) == SEEKABLE as usize
            && word(table) == SKIPPABLE as usize
            && word(&table[4..]) == n * 8 + FOOTER,
        "invalid seek table header"
    );
    let mut frames = Vec::with_capacity(n);
    let mut pos = 0;
    for (i, entry) in entries[HEADER..].as_chunks::<8>().0.iter().enumerate() {
        let packed = word(entry);
        let raw = word(&entry[4..]);
        ensure!(
            (1..=BLOCK).contains(&raw)
                && (raw == BLOCK || i + 1 == n)
                && (1..=zstd::compress_bound(raw)).contains(&packed),
            "invalid checkpoint frame size"
        );
        frames.push(Frame {
            offset: pos as u64,
            packed,
            raw,
        });
        pos += packed;
    }
    ensure!(
        pos + table.len() <= limit,
        "checkpoint exceeds object limit"
    );
    Ok((frames, pos))
}

fn unpack_block(
    codec: &mut zstd::bulk::Decompressor<'_>,
    compressed: &[u8],
    raw: &mut [u8],
) -> Result<()> {
    ensure!(
        codec.decompress_to_buffer(compressed, raw)? == raw.len(),
        "wrong decompressed frame length"
    );
    Ok(())
}

fn unpack_frames(source: &File, target: &File, frames: &[Frame]) -> Result<u64> {
    let size = ((frames.len() - 1) * BLOCK + frames.last().unwrap().raw) as u64;
    let count = workers(frames.len())?;
    target.set_len(size)?;
    thread::scope(|scope| -> Result<()> {
        let mut handles = Vec::new();
        for lane in 0..count {
            handles.push(scope.spawn(move || -> Result<()> {
                let mut codec = zstd::bulk::Decompressor::new()?;
                let mut compressed = Vec::new();
                let mut output = vec![0; BLOCK.min(size as usize)];
                for i in (lane..frames.len()).step_by(count) {
                    let frame = &frames[i];
                    compressed.resize(frame.packed, 0);
                    source.read_exact_at(&mut compressed, frame.offset)?;
                    let raw = &mut output[..frame.raw];
                    unpack_block(&mut codec, &compressed, raw)?;
                    target.write_all_at(raw, (i * BLOCK) as u64)?;
                }
                Ok(())
            }));
        }
        for handle in handles {
            handle
                .join()
                .map_err(|_| anyhow::anyhow!("checkpoint worker failed"))??;
        }
        Ok(())
    })?;
    Ok(size)
}

struct Block {
    i: usize,
    compressed: Vec<u8>,
    output: Vec<u8>,
}

const ALIGN: usize = 4096;

/// A signed SHA-256 digest authenticates the per-frame BLAKE3 checksums
/// followed by a verbatim copy of the Zstandard seek table. Until the final
/// check passes, target is an unlinked or private staging file.
pub(super) fn stream(
    source: impl Read,
    digest: &str,
    index: impl Read,
    index_digest: &str,
    target: &File,
) -> Result<()> {
    let direct = match std::env::var("EDGE_CHECKPOINT_DIRECT").as_deref() {
        Ok("1") => true,
        Ok("0") | Err(std::env::VarError::NotPresent) => false,
        _ => anyhow::bail!("set EDGE_CHECKPOINT_DIRECT to 0 or 1"),
    };
    stream_with_io(source, digest, index, index_digest, target, direct)
}

fn stream_with_io(
    mut source: impl Read,
    digest: &str,
    index: impl Read,
    index_digest: &str,
    target: &File,
    direct: bool,
) -> Result<()> {
    let limit = map_size()?;
    let index_limit = limit / BLOCK * 40 + HEADER + FOOTER;
    let mut data = Vec::new();
    index.take(index_limit as u64 + 1).read_to_end(&mut data)?;
    ensure!(
        (HEADER + FOOTER + 40..=index_limit).contains(&data.len()),
        "bad index size"
    );
    ensure!(
        hex::encode(Sha256::digest(&data)) == index_digest,
        "checkpoint index digest mismatch"
    );
    let n = word(&data[data.len() - FOOTER..]);
    ensure!(
        (1..=limit / BLOCK).contains(&n) && n * 40 + HEADER + FOOTER == data.len(),
        "bad index length"
    );
    let (hashes, table) = data.split_at(n * 32);
    let (frames, _) = parse_table(table, limit)?;
    let size = (n - 1) * BLOCK + frames[n - 1].raw;
    ensure!((8192..=limit).contains(&size), "invalid LMDB size");
    // The signed frame index gives the uncompressed size. Refuse to
    // consume the operator's post-restore headroom on a bounded volume.
    if let Some(value) = std::env::var_os("EDGE_RESTORE_RESERVE_MIB") {
        #[cfg(target_os = "linux")]
        {
            let reserve = value
                .to_str()
                .and_then(|s| s.parse::<u64>().ok())
                .and_then(|n| n.checked_mul(1 << 20))
                .context("invalid EDGE_RESTORE_RESERVE_MIB")?;
            let fs = rustix::fs::fstatvfs(target)?;
            let free = fs.f_bavail.saturating_mul(fs.f_frsize);
            ensure!(
                free.saturating_sub(reserve) >= size as u64,
                "checkpoint requires {size} bytes and {reserve} bytes of headroom, {free} available"
            );
        }
        #[cfg(not(target_os = "linux"))]
        anyhow::bail!("EDGE_RESTORE_RESERVE_MIB={value:?} requires Linux");
    }
    target.set_len(size as u64)?;
    let count = workers(n)?;
    #[cfg(target_os = "linux")]
    let flags = if direct && size.is_multiple_of(ALIGN) {
        use rustix::fs::{FallocateFlags, OFlags, fallocate, fcntl_getfl, fcntl_setfl};
        // Allocate the private staging file before parallel positioned writes.
        // Leave the file usable with buffered I/O after the workers exit.
        let previous = fcntl_getfl(target)?;
        fallocate(target, FallocateFlags::empty(), 0, size as u64)
            .context("preallocate checkpoint for direct I/O")?;
        fcntl_setfl(target, previous | OFlags::DIRECT).context("enable checkpoint direct I/O")?;
        Some(previous)
    } else {
        None
    };
    #[cfg(target_os = "linux")]
    let direct = flags.is_some();
    #[cfg(not(target_os = "linux"))]
    ensure!(!direct, "checkpoint direct I/O requires Linux");
    let mut hash = Sha256::new();
    let result = thread::scope(|scope| -> Result<()> {
        let mut handles = Vec::new();
        let mut lanes = Vec::new();
        // Serialize buffered writes to avoid contention on the inode lock.
        // Direct I/O uses disjoint aligned writes from the decoders.
        let (recycle, free) = sync_channel(3 * count + 2);
        for _ in 0..(3 * count + 2) {
            recycle.send(Block {
                i: 0,
                compressed: vec![0; zstd::compress_bound(BLOCK.min(size))],
                output: vec![0; BLOCK.min(size) + if direct { ALIGN - 1 } else { 0 }],
            })?;
        }
        let frames = &frames;
        let (save, pending) = sync_channel::<Block>(count);
        if !direct {
            let written = recycle.clone();
            handles.push(scope.spawn(move || -> Result<()> {
                for buf in pending {
                    target
                        .write_all_at(&buf.output[..frames[buf.i].raw], (buf.i * BLOCK) as u64)?;
                    written.send(buf)?;
                }
                Ok(())
            }));
        }
        for _ in 0..count {
            let (tx, rx) = sync_channel::<Block>(1);
            lanes.push(tx);
            let save = save.clone();
            let recycle = recycle.clone();
            handles.push(scope.spawn(move || -> Result<()> {
                let mut codec = zstd::bulk::Decompressor::new()?;
                for mut buf in rx {
                    let i = buf.i;
                    let bytes = &buf.compressed[..frames[i].packed];
                    ensure!(
                        blake3::hash(bytes).as_bytes()[..] == hashes[i * 32..(i + 1) * 32],
                        "checkpoint frame {i} digest mismatch"
                    );
                    let offset = if direct {
                        let offset = buf.output.as_ptr().align_offset(ALIGN);
                        ensure!(offset < ALIGN, "cannot align checkpoint buffer");
                        offset
                    } else {
                        0
                    };
                    let output = &mut buf.output[offset..offset + frames[i].raw];
                    unpack_block(&mut codec, bytes, output)?;
                    if direct {
                        target.write_all_at(output, (i * BLOCK) as u64)?;
                        recycle.send(buf)?;
                    } else {
                        save.send(buf)?;
                    }
                }
                Ok(())
            }));
        }
        drop(save);
        drop(recycle);
        // Each worker can have at most one waiting frame. A slow disk also
        // backpressures the HTTP range fetcher through the input pipe.
        let result = (|| -> Result<()> {
            for (i, frame) in frames.iter().enumerate() {
                let mut buf = free.recv()?;
                buf.i = i;
                source.read_exact(&mut buf.compressed[..frame.packed])?;
                hash.update(&buf.compressed[..frame.packed]);
                lanes[i % count]
                    .send(buf)
                    .map_err(|_| anyhow::anyhow!("checkpoint worker stopped"))?;
            }
            let mut trailer = vec![0; table.len()];
            source.read_exact(&mut trailer)?;
            ensure!(
                trailer == table && source.read(&mut [0])? == 0,
                "invalid checkpoint trailer"
            );
            hash.update(&trailer);
            ensure!(hex::encode(hash.finalize()) == digest, "digest mismatch");
            Ok(())
        })();
        drop(lanes);
        for handle in handles {
            handle
                .join()
                .map_err(|_| anyhow::anyhow!("checkpoint worker failed"))??;
        }
        result
    });
    #[cfg(target_os = "linux")]
    if let Some(flags) = flags {
        rustix::fs::fcntl_setfl(target, flags)?;
    }
    result?;
    target.sync_all()?;
    Ok(())
}

pub(super) fn unpack(mut source: &File, digest: &str, mut target: &File) -> Result<()> {
    use std::io::Seek;
    let limit = map_size()?;
    let len = usize::try_from(source.metadata()?.len())?;
    ensure!((1..=limit).contains(&len), "invalid checkpoint size");
    // Verify before passing data to the decoder or opening an LMDB environment.
    let mut hash = Sha256::new();
    source.rewind()?;
    let mut block = vec![0; 1 << 20];
    loop {
        let n = source.read(&mut block)?;
        if n == 0 {
            break;
        }
        hash.update(&block[..n]);
    }
    ensure!(hex::encode(hash.finalize()) == digest, "digest mismatch");
    let size = match seek_table(source, len)? {
        Some(frames) => unpack_frames(source, target, &frames)?,
        None => {
            source.rewind()?;
            let decoder = zstd::Decoder::new(source)?;
            std::io::copy(&mut decoder.take(limit as u64 + 1), &mut target)?
        }
    };
    ensure!((8192..=limit as u64).contains(&size), "invalid LMDB size");
    target.sync_all()?;
    Ok(())
}
#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempfile;

    #[cfg(target_os = "linux")]
    #[test]
    #[ignore = "requires Linux and a filesystem supporting O_DIRECT"]
    fn direct_restore_checks_each_frame_and_resets_file_flags() -> Result<()> {
        let source = tempfile()?;
        let data: Vec<u8> = (0..BLOCK * 2 + ALIGN).map(|n| (n % 251) as u8).collect();
        source.write_all_at(&data, 0)?;
        let mut file = tempfile()?;
        let (digest, index) = pack(&source, &mut file)?;
        let mut bytes = vec![0; file.metadata()?.len() as usize];
        file.read_exact_at(&mut bytes, 0)?;
        let idx = hex::encode(Sha256::digest(&index));
        let out = tempfile()?;
        let flags = rustix::fs::fcntl_getfl(&out)?;
        stream_with_io(&bytes[..], &digest, &index[..], &idx, &out, true)?;
        assert_eq!(rustix::fs::fcntl_getfl(&out)?, flags);
        let mut read = vec![0; data.len()];
        out.read_exact_at(&mut read, 0)?;
        assert_eq!(read, data);

        let frame = &seek_table(&file, bytes.len())?.unwrap()[1];
        bytes[frame.offset as usize] ^= 1;
        let changed = hex::encode(Sha256::digest(&bytes));
        let rejected = tempfile()?;
        let err =
            stream_with_io(&bytes[..], &changed, &index[..], &idx, &rejected, true).unwrap_err();
        assert!(err.to_string().contains("frame 1 digest mismatch"));
        assert_eq!(rustix::fs::fcntl_getfl(&rejected)?, flags);
        Ok(())
    }

    #[test]
    fn seekable_and_streaming_compatibility() -> Result<()> {
        let source = tempfile()?;
        let data: Vec<u8> = (0..BLOCK * 2 + 12345).map(|n| (n % 251) as u8).collect();
        source.write_all_at(&data, 0)?;
        let mut file = tempfile()?;
        let (digest, index) = pack(&source, &mut file)?;
        let len = file.metadata()?.len() as usize;
        let frames = seek_table(&file, len)?.unwrap();
        assert_eq!(frames.len(), 3);
        assert_eq!(frames[2].raw, 12345);
        let mut bytes = vec![0; len];
        file.read_exact_at(&mut bytes, 0)?;
        assert_eq!(hex::encode(Sha256::digest(&bytes)), digest);
        assert_eq!(zstd::decode_all(&bytes[..])?, data);
        let out = tempfile()?;
        unpack(&file, &digest, &out)?;
        let mut read = vec![0; data.len()];
        out.read_exact_at(&mut read, 0)?;
        assert_eq!(read, data);
        let index_digest = hex::encode(Sha256::digest(&index));
        let via_stream = tempfile()?;
        stream(&bytes[..], &digest, &index[..], &index_digest, &via_stream)?;
        read.fill(0);
        via_stream.read_exact_at(&mut read, 0)?;
        assert_eq!(read, data);
        let rejected = tempfile()?;
        assert!(stream(&bytes[..], &digest, &index[..], "bad", &rejected).is_err());
        assert_eq!(rejected.metadata()?.len(), 0);
        let mut wrong = bytes.clone();
        wrong[0] ^= 1;
        let changed = hex::encode(Sha256::digest(&wrong));
        let err = stream(&wrong[..], &changed, &index[..], &index_digest, &rejected).unwrap_err();
        assert!(err.to_string().contains("frame 0 digest mismatch"));
        assert!(stream(&bytes[..], &changed, &index[..], &index_digest, &rejected).is_err());
        assert!(
            stream(
                &bytes[..len - 1],
                &digest,
                &index[..],
                &index_digest,
                &rejected
            )
            .is_err()
        );
        bytes.push(1);
        assert!(stream(&bytes[..], &digest, &index[..], &index_digest, &rejected).is_err());
        let mut bogus = index;
        let n = bogus.len();
        bogus[n - 9..n - 5].copy_from_slice(&u32::MAX.to_le_bytes());
        let bogus_digest = hex::encode(Sha256::digest(&bogus));
        assert!(stream(&bytes[..len], &digest, &bogus[..], &bogus_digest, &rejected).is_err());

        // A stale digest, mismatched entry or excessive count must not
        // allocate, decompress or install an advertised database.
        let invalid = tempfile()?;
        file.write_all_at(&[1], (len - 5) as u64)?;
        assert!(unpack(&file, &digest, &invalid).is_err());
        assert_eq!(invalid.metadata()?.len(), 0);
        assert!(seek_table(&file, len).is_err());
        file.write_all_at(&[0], (len - 5) as u64)?;
        file.write_all_at(&0u32.to_le_bytes(), (len - FOOTER - 8) as u64)?;
        assert!(seek_table(&file, len).is_err());
        file.write_all_at(&u32::MAX.to_le_bytes(), (len - FOOTER) as u64)?;
        assert!(seek_table(&file, len).is_err());
        Ok(())
    }

    #[test]
    fn old_checkpoint_without_seek_table() -> Result<()> {
        let raw = vec![1; 65536];
        let packed = zstd::encode_all(raw.as_slice(), 3)?;
        let source = tempfile()?;
        source.write_all_at(&packed, 0)?;
        let out = tempfile()?;
        unpack(&source, &hex::encode(Sha256::digest(packed)), &out)?;
        let mut data = vec![0; raw.len()];
        out.read_exact_at(&mut data, 0)?;
        assert_eq!(data, raw);
        Ok(())
    }
}
