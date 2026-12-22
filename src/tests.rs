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
fn checkpoint() -> Result<()> {
    use sha2::{Digest, Sha256};
    let dir = tempfile::tempdir()?;
    let db = Db::open(&dir.path().join("src"))?;
    state::apply(&db, frame(1))?;
    let file = dir.path().join("snapshot");
    snapshot(&db, &file)?;
    let dest = dir.path().join("restore");
    let digest = hex::encode(Sha256::digest(std::fs::read(&file)?));
    assert!(restore(&dest, &file, "bad", 1).is_err());
    assert!(restore(&dest, &file, &digest, 2).is_err());
    restore(&dest, &file, &digest, 1)?;
    let restored = Db::open(&dest)?;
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

#[test]
#[ignore = "synthetic benchmark"]
fn lookup_benchmark() -> Result<()> {
    let count = std::env::var("ACCOUNTS")
        .unwrap_or("10000".into())
        .parse::<u128>()?;
    ensure!(count > 0);
    let dir = tempfile::tempdir()?;
    let db = Db::open(dir.path())?;
    let mut seq = 0;
    for start in (0..count).step_by(1000) {
        for chain in 1..=25 {
            seq += 1;
            let changes = (start..count.min(start + 1000))
                .map(|id| ChainDelta {
                    addr_key: id.to_be_bytes().to_vec(),
                    chain_id: chain,
                    balances: vec![Balance {
                        denom_id: chain,
                        amount: 1u128.to_be_bytes().to_vec(),
                    }],
                })
                .collect();
            state::apply(
                &db,
                BlockFrame {
                    global_seq: seq,
                    chain_id: chain,
                    height: (start / 1000) as u64 + 1,
                    changes,
                    ..Default::default()
                },
            )?;
        }
    }
    let mut samples = Vec::new();
    for i in 0..10000u128 {
        let key = (i * 104729 % count).to_be_bytes().to_vec();
        let q = SyncRequest {
            addr_keys: vec![key],
            ..Default::default()
        };
        let start = Instant::now();
        let r = state::sync(&db, &q)?;
        samples.push(start.elapsed());
        assert_eq!(r.chains.len(), 25);
    }
    samples.sort();
    println!(
        "{count} accounts, 25 chains, full lookup p50 {:?}, p99 {:?}",
        samples[4999], samples[9899]
    );
    Ok(())
}
