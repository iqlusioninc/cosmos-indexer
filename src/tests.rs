use super::*;
fn frame(seq: u64) -> BlockFrame {
    BlockFrame {
        global_seq: seq,
        chain_id: 1,
        height: seq + 10,
        changes: vec![ChainDelta {
            addr_key: vec![1; 16],
            chain_id: 1,
            balances: vec![Balance {
                denom_id: 1,
                amount: (seq as u128).to_be_bytes().to_vec(),
            }],
            ..Default::default()
        }],
        ..Default::default()
    }
}
fn request() -> SyncRequest {
    SyncRequest {
        addr_keys: vec![vec![1; 16], vec![2; 16]],
        include_journeys: true,
        ..Default::default()
    }
}
#[test]
fn gaps_rollback_and_restart() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = Db::open(dir.path())?;
    state::apply(&db, frame(1))?;
    for seq in [1, 3] {
        assert!(state::apply(&db, frame(seq)).is_err())
    }
    let mut bad = frame(2);
    bad.height += 1;
    assert!(state::apply(&db, bad).is_err());
    let mut bad = frame(2);
    bad.changes.push(ChainDelta::default());
    assert!(state::apply(&db, bad).is_err());
    drop(db);
    let db = Db::open(dir.path())?;
    let r = state::sync(&db, &request())?;
    assert_eq!(r.global_seq, 1);
    assert_eq!(r.chains[0].balances[0].amount, 1u128.to_be_bytes());
    Ok(())
}
#[test]
fn journeys_and_deletions() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = Db::open(dir.path())?;
    let mut q = request();
    let mut f = frame(1);
    f.journeys.push(CrossChainJourney {
        uid: vec![4; 16],
        addr_keys: q.addr_keys.clone(),
        stage: "sent".into(),
        ..Default::default()
    });
    state::apply(&db, f.clone())?;
    let r = state::sync(&db, &q)?;
    assert_eq!((r.status, r.active_journeys.len()), (2, 1));
    q.known_global_seq = 1;
    assert_eq!(state::sync(&db, &q)?.status, 0);
    f.global_seq += 1;
    f.height += 1;
    f.changes[0].balances[0].amount.fill(0);
    f.journeys[0].terminal = true;
    state::apply(&db, f)?;
    let r = state::sync(&db, &q)?;
    assert_eq!(r.status, 1);
    assert!(r.active_journeys.is_empty());
    assert_eq!(r.chains[0].balances[0].amount, [0; 16]);
    q.known_global_seq = 0;
    assert!(state::sync(&db, &q)?.chains.is_empty());
    q.known_global_seq = 3;
    assert!(state::sync(&db, &q).is_err());
    Ok(())
}
#[test]
fn unrelayed_ack_survives_the_recent_window_and_restarts() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = Db::open(dir.path())?;
    let mut q = request();
    let mut pending = CrossChainJourney {
        uid: vec![99; 16],
        addr_keys: q.addr_keys.clone(),
        stage: "COMPLETED".into(),
        ibc_id: b"ibc/1/transfer/channel-12/47".to_vec(),
        ibc_ack_tx: "01".repeat(32),
        ibc_ack_height: 41,
        ibc_send_height: 30,
        ibc_send_tx: "02".repeat(32),
        terminal: true,
        ..Default::default()
    };
    let mut f = frame(1);
    f.journeys.push(pending.clone());
    state::apply(&db, f)?;
    for n in 2..=14 {
        let mut f = frame(n);
        f.journeys.push(CrossChainJourney {
            uid: vec![n as u8; 16],
            ibc_acknowledged: true,
            ibc_id: format!("ibc/1/transfer/channel-12/{}", 47 + n).into_bytes(),
            ..pending.clone()
        });
        state::apply(&db, f)?;
    }
    drop(db);
    let db = Db::open(dir.path())?;
    q.addr_keys.truncate(1);
    let r = state::sync(&db, &q)?;
    assert!(r.active_journeys.is_empty());
    assert_eq!(r.recent_journeys.len(), 9);
    let ack = r
        .recent_journeys
        .iter()
        .find(|j| !j.ibc_acknowledged)
        .unwrap();
    assert_eq!(ack.uid, pending.uid);
    assert_eq!(ack.addr_keys, q.addr_keys);
    assert_eq!(ack.ibc_ack_tx, "01".repeat(32));
    q.known_global_seq = r.global_seq;
    pending.ibc_acknowledged = true;
    let mut f = frame(15);
    f.journeys.push(pending.clone());
    state::apply(&db, f)?;
    let r = state::sync(&db, &q)?;
    assert_eq!(r.recent_journeys.len(), 8);
    assert!(r.recent_journeys.iter().all(|j| j.ibc_acknowledged));
    assert_eq!(r.recent_journeys[0].uid, pending.uid);
    Ok(())
}
#[test]
fn readiness() {
    let mut f = Feed::default();
    assert!(!f.ready());
    f.tip = Some((15, Instant::now()));
    assert!(!f.ready());
    f.applied = 1;
    assert!(f.ready());
    f.tip = Some((15, Instant::now() - Duration::from_secs(6)));
    assert!(!f.ready());
}
#[test]
fn checkpoint_waits_for_outbox_confirmation() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = Db::open(dir.path())?;
    state::apply(&db, frame(1))?;
    let set_pending = || -> Result<()> {
        let mut tx = db.begin(true)?;
        tx.put(db::Table::Origin, b"outbox", b"pending")?;
        tx.commit()
    };
    set_pending()?;
    assert!(wait_published(&db, 1, Duration::ZERO).is_err());
    std::thread::scope(|scope| -> Result<()> {
        let handle = scope.spawn(|| -> Result<()> {
            std::thread::sleep(Duration::from_millis(10));
            let mut tx = db.begin(true)?;
            tx.delete(db::Table::Origin, b"outbox")?;
            tx.commit()
        });
        wait_published(&db, 1, Duration::from_secs(2))?;
        handle.join().unwrap()
    })?;
    state::apply(&db, frame(2))?;
    set_pending()?;
    wait_published(&db, 1, Duration::ZERO)?;
    assert!(wait_published(&db, 2, Duration::ZERO).is_err());
    assert!(wait_published(&db, 3, Duration::ZERO).is_err());
    Ok(())
}

#[test]
fn checkpoint_exports_one_read_view_across_batches() -> Result<()> {
    use db::Table;
    let root = tempfile::tempdir()?;
    let source = Db::open(&root.path().join("live"))?;
    state::apply(&source, frame(1))?;
    let rows = 10000u64;
    {
        let mut tx = source.begin(true)?;
        let mut value = [0xa5; 1800];
        for id in 0..rows {
            value[..8].copy_from_slice(&id.to_be_bytes());
            tx.put(Table::Head, &id.to_be_bytes(), &value)?;
        }
        tx.put(Table::Origin, b"private", b"active writer data")?;
        tx.put(Table::Sys, b"raw_seq", &500u64.to_be_bytes())?;
        tx.commit()?;
    }
    let view = source.begin(false)?;
    // Hold the published sequence while another transaction overwrites rows
    // in both output batches and advances the live tip.
    {
        let mut tx = source.begin(true)?;
        for id in [0, rows - 1] {
            tx.put(Table::Head, &id.to_be_bytes(), b"newer")?;
        }
        tx.commit()?;
    }
    state::apply(&source, frame(2))?;
    let target = root.path().join("export");
    view.export_reader(&target)?;
    assert!(view.export_reader(&target).is_err());
    drop(view);
    let reader = Db::open(&target)?;
    let copy = reader.begin(false)?;
    assert_eq!(source.begin(false)?.number(b"seq")?, 2);
    assert_eq!(copy.number(b"seq")?, 1);
    assert!(!has_private_data(&copy)?);
    let mut seen = 0u64;
    copy.scan(Table::Head, &[], |key, value| {
        if key.len() == 8 {
            ensure!(key == seen.to_be_bytes() && value.len() == 1800 && value[..8] == *key);
            seen += 1;
        }
        Ok(true)
    })?;
    assert_eq!(seen, rows);
    assert_eq!(state::sync(&reader, &request())?.global_seq, 1);
    Ok(())
}

#[test]
fn checkpoint() -> Result<()> {
    use sha2::{Digest, Sha256};
    let dir = tempfile::tempdir()?;
    let db = Db::open(&dir.path().join("src"))?;
    state::apply(&db, frame(1))?;
    // A partial private store has no dictionary marker. Redaction must
    // remove both that table and the old bytes in its unused pages.
    let secret = b"synthetic-private-record";
    {
        let mut tx = db.begin(true)?;
        tx.put(db::Table::Origin, b"arbitrary", secret)?;
        tx.put(db::Table::Sys, b"raw_seq", &9u64.to_be_bytes())?;
        tx.commit()?;
    }
    let file = dir.path().join("snapshot");
    snapshot(&db, &file, None)?;
    let raw = zstd::decode_all(std::fs::File::open(&file)?)?;
    assert!(!raw.windows(secret.len()).any(|window| window == secret));
    assert!(has_private_data(&db.begin(false)?)?);
    let dest = dir.path().join("restore");
    let digest = hex::encode(Sha256::digest(std::fs::read(&file)?));
    assert!(restore(&dest, &file, "bad", 1).is_err());
    assert!(restore(&dest, &file, &digest, 2).is_err());
    restore(&dest, &file, &digest, 1)?;
    let restored = Db::open(&dest)?;
    assert!(!has_private_data(&restored.begin(false)?)?);
    state::apply(&restored, frame(2))?;
    assert_eq!(state::sync(&restored, &request())?.global_seq, 2);
    Ok(())
}
#[tokio::test]
async fn http_and_sse() -> Result<()> {
    use axum::{
        body::{Body, to_bytes},
        http::Request,
    };
    use http_body_util::BodyExt;
    use tower::ServiceExt;
    let dir = tempfile::tempdir()?;
    let app = App {
        options: Default::default(),
        db: Arc::new(Db::open(dir.path())?),
        feed: Default::default(),
    };
    let router = routes(app.clone());
    let post = |path: &'static str| {
        Request::post(path)
            .body(Body::from(request().encode_to_vec()))
            .unwrap()
    };
    assert_eq!(
        router.clone().oneshot(post("/v1/sync")).await?.status(),
        503
    );
    app.feed.lock().unwrap().tip = Some((0, Instant::now()));
    let mut body = router
        .clone()
        .oneshot(post("/v1/stream"))
        .await?
        .into_body();
    let f = frame(1).encode_to_vec();
    let buf = [(f.len() as u32).to_be_bytes().as_slice(), &f].concat();
    assert!(consume(&app, &buf[..]).is_err()); // EOF after one frame
    let event = tokio::time::timeout(Duration::from_secs(1), body.frame())
        .await?
        .unwrap()?
        .into_data()
        .unwrap();
    assert_eq!(event, "event: sync\ndata: 1\n\n");
    drop(body);
    assert!(app.feed.lock().unwrap().listeners.is_empty());
    let response = router.oneshot(post("/v1/sync")).await?;
    assert_eq!(response.status(), 200);
    let r = SyncResponse::decode(to_bytes(response.into_body(), 1024).await?)?;
    assert_eq!((r.global_seq, r.chains.len()), (1, 1));
    Ok(())
}

#[tokio::test]
async fn sse_coalesces_balance_changes_without_losing_validator_subscriptions() -> Result<()> {
    use axum::{body::Body, http::Request};
    use http_body_util::BodyExt;
    use tower::ServiceExt;
    let dir = tempfile::tempdir()?;
    let app = App {
        options: Default::default(),
        db: Arc::new(Db::open(dir.path())?),
        feed: Default::default(),
    };
    app.feed.lock().unwrap().tip = Some((0, Instant::now()));
    let mut body = routes(app.clone())
        .oneshot(Request::post("/v1/stream").body(Body::from(request().encode_to_vec()))?)
        .await?
        .into_body();
    async fn event(body: &mut Body, seq: u64) -> Result<()> {
        let got = tokio::time::timeout(Duration::from_secs(1), body.frame())
            .await?
            .context("stream closed")??
            .into_data()
            .unwrap();
        assert_eq!(got, format!("event: sync\ndata: {seq}\n\n"));
        Ok(())
    }
    let commit = |f: BlockFrame| commit_frame(&app, f, 0);
    let stake = |seq, shares: &str| {
        let mut f = frame(seq);
        f.changes[0].staking.push(Stake {
            validator: vec![7; 20],
            kind: "DELEGATION".into(),
            denom_id: 1,
            shares: shares.to_owned(),
            ..Default::default()
        });
        f
    };
    let rate = |seq: u64| {
        let mut f = frame(seq);
        f.changes.clear();
        f.val_rates.push(ValRewardRate {
            chain_id: 1,
            validator: vec![7; 20],
            denom_id: 1,
            reward_ratio: seq.to_string().into_bytes(),
            ..Default::default()
        });
        f
    };
    let counts = || {
        let f = app.feed.lock().unwrap();
        (f.stream_rescans, f.listeners.len())
    };
    commit(frame(1))?;
    event(&mut body, 1).await?;
    assert_eq!(counts(), (0, 2));
    // Update the delegation, a balance, then the new rate before polling.
    // The stream must refresh its interests and catch up to the latest view.
    commit(stake(2, "100"))?;
    commit(frame(3))?;
    commit(rate(4))?;
    event(&mut body, 4).await?;
    assert_eq!(counts(), (1, 3));
    commit(rate(5))?;
    event(&mut body, 5).await?;
    assert_eq!(counts(), (1, 3));
    commit(stake(6, ""))?;
    commit(rate(7))?;
    event(&mut body, 7).await?;
    assert_eq!(counts(), (2, 2));
    commit(rate(8))?;
    assert!(
        tokio::time::timeout(Duration::from_millis(10), body.frame())
            .await
            .is_err()
    );
    commit(frame(9))?;
    event(&mut body, 9).await?;
    assert_eq!(counts(), (2, 2));
    drop(body);
    assert_eq!(counts(), (2, 0));
    Ok(())
}

#[test]
#[ignore = "synthetic benchmark"]
fn lookup_benchmark() -> Result<()> {
    let count = std::env::var("ACCOUNTS")
        .unwrap_or("10000".into())
        .parse::<u128>()?;
    ensure!(count > 0);
    let profile = std::env::var("BENCH_PROFILE").unwrap_or_else(|_| "uniform".into());
    ensure!(matches!(profile.as_str(), "uniform" | "varied" | "wallet"));
    let history = profile == "wallet";
    let realistic = profile != "uniform";
    // Hash and then sort before loading so insertion order stays comparable
    // across profiles. Account lookups still visit non-adjacent pages.
    let mut keys = Vec::<[u8; 16]>::new();
    if realistic {
        for id in 0..count {
            let digest = blake3::hash(&id.to_be_bytes());
            keys.push(digest.as_bytes()[..16].try_into()?);
        }
        keys.sort_unstable();
        ensure!(keys.windows(2).all(|pair| pair[0] != pair[1]));
    }
    let account_key = |id: u128| {
        if realistic {
            keys[id as usize]
        } else {
            id.to_be_bytes()
        }
    };
    let mut num_summaries = 0_u64;
    eprintln!("loading profile {profile}");
    let dir = tempfile::tempdir()?;
    let db = Db::open(dir.path())?;
    let mut seq = 0;
    let build = Instant::now();
    let batch = 5000;
    for start in (0..count).step_by(batch as usize) {
        if start % 250000 == 0 {
            eprintln!("loaded {start}/{count} after {:?}", build.elapsed());
        }
        for chain in 1u32..=25 {
            seq += 1;
            let height = (start / batch) as u64 + 1;
            let changes = (start..count.min(start + batch))
                .map(|id| {
                    let key = account_key(id);
                    let mut input = [0u8; 20];
                    input[..16].copy_from_slice(&key);
                    input[16..].copy_from_slice(&chain.to_be_bytes());
                    let amount = if realistic {
                        let hash = blake3::hash(&input);
                        1 + u64::from_be_bytes(hash.as_bytes()[..8].try_into().unwrap()) as u128
                    } else {
                        1
                    };
                    let mut transactions = vec![];
                    if history && chain == 1 {
                        let n = (u16::from_be_bytes([key[14], key[15]]) % 50) as u32;
                        num_summaries += u64::from(n);
                        for i in 0..n {
                            input[16..].copy_from_slice(&(i + 100).to_be_bytes());
                            transactions.push(TxSummary {
                                chain_id: chain,
                                height,
                                index: ((id - start) as u32) * 50 + i,
                                tx_hash: blake3::hash(&input).as_bytes().to_vec(),
                                time_ms: 1_800_000_000_000 + height * 6000,
                                kind: "transfer".into(),
                                code: 0,
                            });
                        }
                    }
                    ChainDelta {
                        addr_key: key.to_vec(),
                        chain_id: chain,
                        balances: vec![Balance {
                            denom_id: chain,
                            amount: amount.to_be_bytes().to_vec(),
                        }],
                        transactions,
                        ..Default::default()
                    }
                })
                .collect();
            state::apply(
                &db,
                BlockFrame {
                    global_seq: seq,
                    chain_id: chain,
                    height,
                    changes,
                    ..Default::default()
                },
            )?;
        }
    }
    println!(
        "built in {:?}, data.mdb={} bytes, history={num_summaries} summaries",
        build.elapsed(),
        std::fs::metadata(dir.path().join("data.mdb"))?.len()
    );
    let mut samples = Vec::new();
    let mut fast = Vec::new();
    let mut sizes = Vec::new();
    for i in 0..10000u128 {
        let key = account_key(i * 104729 % count).to_vec();
        let q = SyncRequest {
            addr_keys: vec![key],
            include_history: history,
            include_journeys: history,
            ..Default::default()
        };
        let start = Instant::now();
        let r = state::sync(&db, &q)?;
        samples.push(start.elapsed());
        assert_eq!(r.chains.len(), 25);
        sizes.push(r.encoded_len());
        let q = SyncRequest {
            known_global_seq: r.global_seq,
            ..q
        };
        let start = Instant::now();
        assert_eq!(state::sync(&db, &q)?.status, 0);
        fast.push(start.elapsed());
    }
    fast.sort();
    sizes.sort();
    println!(
        "full protobuf bytes p50 {} p99 {}",
        sizes[4999], sizes[9899]
    );
    println!("unchanged p50 {:?}, p99 {:?}", fast[4999], fast[9899]);
    if std::env::var_os("BENCH_CHECKPOINT").is_some() {
        let tmp = tempfile::tempdir()?;
        let file = tmp.path().join("copy.zst");
        let started = Instant::now();
        let (_, digest, index) = checkpoint_file(&db, &file)?;
        let index_digest = hex::encode(<sha2::Sha256 as sha2::Digest>::digest(&index));
        println!(
            "checkpoint {:?}, {} bytes",
            started.elapsed(),
            file.metadata()?.len()
        );
        let started = Instant::now();
        install_replica(&tmp.path().join("cold"), seq, |out| {
            checkpoint::stream(
                std::fs::File::open(&file)?,
                &digest,
                &index[..],
                &index_digest,
                out,
            )
        })?;
        println!(
            "stream restore from local compressed file {:?}",
            started.elapsed()
        );
        if let Some(path) = std::env::var_os("BENCH_RECOVERY_DIR") {
            ensure!(
                profile == "varied",
                "recovery requires BENCH_PROFILE=varied"
            );
            recovery::write(Path::new(&path), count, &file, &index, &digest)?;
        }
        if std::env::var("BENCH_KEEP").as_deref() == Ok("1") {
            // Retain the synthetic checkpoint for repeated recovery runs
            // without paying for a second five-million-account import.
            std::fs::remove_dir_all(tmp.path().join("cold"))?;
            std::fs::write(file.with_extension("idx"), index)?;
            println!(
                "saved {seq} {digest} {}",
                tmp.keep().join("copy.zst").display()
            );
        }
    }
    samples.sort();
    println!(
        "{count} accounts, 25 chains, full lookup p50 {:?}, p99 {:?}",
        samples[4999], samples[9899]
    );
    if std::env::var("BENCH_LIVE").as_deref() == Ok("1") {
        mixed::run(db, seq, count, account_key)?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "in-process load test; does not measure TCP, TLS or kernel limits"]
async fn streams_benchmark() -> Result<()> {
    use axum::{body::Body, http::Request};
    use http_body_util::BodyExt;
    use tower::ServiceExt;
    let count = std::env::var("STREAMS")
        .unwrap_or("50000".into())
        .parse::<usize>()?;
    let dir = tempfile::tempdir()?;
    let app = App {
        db: Arc::new(Db::open(dir.path())?),
        feed: Default::default(),
        options: Default::default(),
    };
    let router = routes(app.clone());
    let start = Instant::now();
    let mut streams = Vec::with_capacity(count);
    for i in 0..count {
        if i % 1000 == 0 {
            app.feed.lock().unwrap().tip = Some((0, Instant::now()));
        }
        let key = if i == 0 {
            vec![1; 16]
        } else {
            (i as u128).to_be_bytes().to_vec()
        };
        let q = SyncRequest {
            addr_keys: vec![key],
            ..Default::default()
        };
        let r = router
            .clone()
            .oneshot(Request::post("/v1/stream").body(Body::from(q.encode_to_vec()))?)
            .await?;
        assert_eq!(r.status(), 200);
        streams.push(r.into_body());
    }
    assert_eq!(app.feed.lock().unwrap().active, count);
    println!(
        "{count} concurrent response bodies in {:?}",
        start.elapsed()
    );
    let start = Instant::now();
    let changes = state::apply(&app.db, frame(1))?;
    app.feed.lock().unwrap().notify(changes, 1);
    let e = tokio::time::timeout(Duration::from_secs(2), streams[0].frame())
        .await?
        .unwrap()?
        .into_data()
        .unwrap();
    assert_eq!(e, "event: sync\ndata: 1\n\n");
    println!("one subscriber notified in {:?}", start.elapsed());
    drop(streams);
    assert!(app.feed.lock().unwrap().listeners.is_empty());
    Ok(())
}

mod accelerated;
mod mixed;
mod recovery;
mod startup_tests;
