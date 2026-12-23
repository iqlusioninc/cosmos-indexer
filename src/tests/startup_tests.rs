use super::*;

fn packet(seq: u64) -> BlockFrame {
    let mut update = frame(seq);
    update.time_ms = 1_800_000_000_000 + seq;
    update.changes[0].transactions.push(TxSummary {
        chain_id: 1,
        height: update.height,
        index: 1,
        tx_hash: blake3::hash(&seq.to_be_bytes()).as_bytes().to_vec(),
        ..Default::default()
    });
    update
}

fn batch(range: std::ops::RangeInclusive<u64>) -> Result<startup::Batch> {
    let mut out = startup::Batch::new(range.start() - 1);
    for seq in range {
        out.push(seq, &packet(seq).encode_to_vec())?;
    }
    Ok(out)
}

#[test]
fn replay_and_live_commits_have_identical_views_after_restart() -> Result<()> {
    let root = tempfile::tempdir()?;
    let reference = Db::open(&root.path().join("control"))?;
    let reader = root.path().join("reader");
    let n = startup::FRAME_LIMIT as u64;
    for seq in 1..=n {
        state::apply(&reference, packet(seq))?;
    }
    let mut group = batch(1..=n)?;
    assert!(group.full());
    assert!(group.push(n + 1, &packet(n + 1).encode_to_vec()).is_err());
    {
        let db = Db::open(&reader)?;
        let mut oversized = group.bytes().to_vec();
        oversized.extend_from_slice(batch(n + 1..=n + 1)?.bytes());
        assert!(startup::install(&db, &oversized).is_err());
        assert_eq!(db.begin(false)?.number(b"seq")?, 0);
        let applied = startup::install(&db, group.bytes())?;
        assert_eq!(
            (applied.seq, applied.frames as u64, applied.summaries),
            (n, n, n)
        );
        assert_eq!(applied.timestamps[&1], packet(n).time_ms);
    }
    let db = Db::open(&reader)?;
    assert!(startup::install(&db, group.bytes()).is_err());
    state::apply(&db, packet(n + 1))?;
    state::apply(&reference, packet(n + 1))?;
    for known_global_seq in [0, 1, 49, n - 1, n, n + 1] {
        let q = SyncRequest {
            known_global_seq,
            include_history: true,
            include_tips: true,
            ..request()
        };
        assert_eq!(state::sync(&db, &q)?, state::sync(&reference, &q)?);
    }
    Ok(())
}

#[test]
fn startup_rolls_back_a_bad_suffix_and_blocks_reads_until_heartbeat() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let app = App {
        options: Default::default(),
        db: Arc::new(Db::open(temp.path())?),
        feed: Default::default(),
    };
    app.feed.lock().unwrap().required.insert(1, 0);
    let mut first = batch(1..=2)?;
    assert!(first.push(4, &packet(4).encode_to_vec()).is_err());
    let next = batch(3..=3)?;
    let mut wrong_height = packet(3);
    wrong_height.height += 1;
    let mut mislabeled = startup::Batch::new(2);
    mislabeled.push(3, &wrong_height.encode_to_vec())?;
    let gap = batch(4..=4)?;
    for suffix in [
        &[0u8][..],
        &[0u8; 4],
        &u32::MAX.to_be_bytes(),
        gap.bytes(),
        &next.bytes()[..next.bytes().len() - 1],
        mislabeled.bytes(),
    ] {
        assert!(install_backlog(&app, &[first.bytes(), suffix].concat()).is_err());
        assert_eq!(app.db.begin(false)?.number(b"seq")?, 0);
        assert!(state::sync(&app.db, &request())?.chains.is_empty());
        assert_eq!(app.feed.lock().unwrap().commits, 0);
    }
    assert_eq!(install_backlog(&app, first.bytes())?, 2);
    let f = app.feed.lock().unwrap();
    assert_eq!(f.required[&1], packet(2).time_ms);
    assert_eq!(
        (f.commits, f.startup_frames, f.startup_batches, f.summaries),
        (2, 2, 1, 2)
    );
    assert!(!f.ready());
    drop(f);
    // A suspended live consumer cannot reactivate startup mode.
    let mut wire = vec![];
    wire.write_all(&0u32.to_be_bytes())?;
    wire.write_all(&2u64.to_be_bytes())?;
    wire.write_all(&u32::MAX.to_be_bytes())?;
    wire.write_all(&startup::TAG.to_be_bytes())?;
    wire.write_all(&(next.bytes().len() as u32).to_be_bytes())?;
    wire.write_all(next.bytes())?;
    let error = consume(&app, &wire[..]).unwrap_err().to_string();
    assert!(error.contains("after live traffic"), "{error}");
    assert_eq!(app.db.begin(false)?.number(b"seq")?, 2);
    Ok(())
}

#[tokio::test]
async fn sender_requires_final_durable_ack_and_locks_out_late_batches() -> Result<()> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader};
    for ack in [b"".as_slice(), b"1\n", b"3\n", b"2\n"] {
        let (pipe, mut peer) = tokio::io::duplex(128);
        let (rx, tx) = tokio::io::split(pipe);
        let responder = tokio::spawn(async move {
            peer.write_all(b"0\n").await.unwrap();
            assert_eq!(peer.read_u32().await.unwrap(), startup::TAG);
            let mut raw = vec![0; peer.read_u32().await.unwrap() as usize];
            peer.read_exact(&mut raw).await.unwrap();
            assert_eq!(raw, batch(1..=2).unwrap().bytes());
            peer.write_all(ack).await.unwrap();
            if ack == b"2\n" {
                assert_eq!(peer.read_u32().await.unwrap(), 0);
                assert_eq!(peer.read_u64().await.unwrap(), 2);
                assert_eq!(peer.read_u32().await.unwrap(), u32::MAX);
            }
        });
        let mut link = replication::Replica::connect(BufReader::new(rx), tx).await?;
        let result = link.replay(&batch(1..=2)?).await;
        if ack == b"2\n" {
            result?;
            assert_eq!(link.applied(), 2);
            link.heartbeat(2).await?;
            link.suspend().await?;
            assert!(link.replay(&batch(3..=4)?).await.is_err());
        } else {
            assert!(result.is_err());
            assert_eq!(link.applied(), 0);
        }
        responder.await?;
    }
    Ok(())
}
