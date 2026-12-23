//! Measure the actual HTTP server, active writer and random LMDB reads together.
use super::*;
use std::{process::Command, sync::mpsc, thread};

const PERIOD: Duration = Duration::from_millis(100);
const BATCH: u128 = 100;

pub(super) fn run(
    db: Db,
    initial: u64,
    accounts: u128,
    key: impl Fn(u128) -> [u8; 16] + Sync,
) -> Result<()> {
    let peers = std::env::var("CONNECTIONS")
        .unwrap_or("50000".into())
        .parse::<usize>()?;
    ensure!((1..=50000).contains(&peers) && accounts >= (peers as u128).max(BATCH));
    let app = App {
        db: Arc::new(db),
        feed: Arc::new(Mutex::new(Feed {
            applied: initial,
            tip: Some((initial, Instant::now())),
            ..Default::default()
        })),
        options: Default::default(),
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(3)
        .enable_all()
        .build()?;
    let listener = runtime.block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))?;
    let port = listener.local_addr()?.port();
    let router = routes(app.clone());
    let server = runtime.spawn(async move { axum::serve(listener, router).await });
    let mut keys = tempfile::NamedTempFile::new()?;
    for n in 0..peers {
        keys.write_all(&key(n as u128 * 104729 % accounts))?;
    }
    keys.flush()?;
    let mut client = Command::new("node")
        .args(["--max-old-space-size=4096", "tools/sse-load.mjs"])
        .env("EDGE_PORT", port.to_string())
        .env("CONNECTIONS", peers.to_string())
        .env("HOT_STREAMS", (peers / 100).max(1).to_string())
        .env("BENCH_KEYS", keys.path())
        .spawn()?;
    let begin = Instant::now();
    let mut frames = 0u64;
    let stride = if (accounts - 1).is_multiple_of(104729) {
        1
    } else {
        104729
    };
    let mut active_frames = 0u64;
    let mut peak = 0;
    let result = thread::scope(|scope| -> Result<()> {
        let (stop, done) = mpsc::channel::<()>();
        let app_ref = &app;
        let address = &key;
        let reader = scope.spawn(move || -> Result<Vec<Duration>> {
            let mut samples = Vec::new();
            let mut index = 0;
            while let Err(mpsc::RecvTimeoutError::Timeout) =
                done.recv_timeout(Duration::from_millis(2))
            {
                if app_ref.feed.lock().unwrap().active != peers {
                    continue;
                }
                index = (index + 104729) % accounts;
                let query = SyncRequest {
                    addr_keys: vec![address(index).to_vec()],
                    include_history: true,
                    include_journeys: true,
                    ..Default::default()
                };
                let start = Instant::now();
                let reply = state::sync(&app_ref.db, &query)?;
                samples.push(start.elapsed());
                ensure!(reply.status == 2 && reply.chains.len() == 25);
            }
            Ok(samples)
        });
        let mut next = begin;
        loop {
            if let Some(status) = client.try_wait()? {
                ensure!(status.success(), "SSE client failed");
                break;
            }
            ensure!(
                !server.is_finished() && begin.elapsed() < Duration::from_secs(420),
                "server stopped or test expired"
            );
            let last = initial + frames;
            let chain = (last % 25) as u32 + 1;
            let height = last / 25 + 1;
            let now = chrono::Utc::now().timestamp_millis() as u64;
            let mut changes = Vec::with_capacity(BATCH as usize);
            for i in 0..BATCH {
                // The first account drives 1% of the streams. Spread remaining
                // writes throughout the DB, avoiding duplicates in one frame.
                let index = if i == 0 {
                    0
                } else {
                    1 + ((BATCH - 1) * u128::from(frames) + i - 1) * stride % (accounts - 1)
                };
                changes.push(ChainDelta {
                    chain_id: chain,
                    addr_key: key(index).to_vec(),
                    balances: vec![Balance {
                        denom_id: chain,
                        amount: u128::from(last + 1).to_be_bytes().to_vec(),
                    }],
                    ..Default::default()
                });
            }
            let block = BlockFrame {
                global_seq: last + 1,
                chain_id: chain,
                height,
                changes,
                time_ms: now,
                observed_ms: now,
                ..Default::default()
            };
            let bytes = block.encoded_len();
            commit_frame(&app, block, bytes)?;
            {
                let mut feed = app.feed.lock().unwrap();
                feed.tip = Some((last + 1, Instant::now()));
                peak = peak.max(feed.active);
                active_frames += u64::from(feed.active == peers);
            }
            frames += 1;
            next += PERIOD;
            thread::sleep(next.saturating_duration_since(Instant::now()));
        }
        drop(stop);
        let mut samples = reader
            .join()
            .map_err(|_| anyhow::anyhow!("read thread failed"))??;
        ensure!(
            peak == peers && active_frames > 0 && samples.len() >= 100,
            "insufficient samples under full load"
        );
        samples.sort_unstable();
        let p = |percent: usize| samples[(samples.len() * percent).div_ceil(100) - 1];
        let elapsed = begin.elapsed().as_secs_f64();
        println!(
            "live TCP clients {peak}, frames {frames} (fully connected {active_frames}), {:.1} mutations/s, {} local reads, p50 {:?}, p99 {:?}",
            frames as f64 * BATCH as f64 / elapsed,
            samples.len(),
            p(50),
            p(99)
        );
        let mut report = String::new();
        {
            let feed = app.feed.lock().unwrap();
            ensure!(feed.stream_rescans == 0, "unexpected live staking rescan");
            feed.commit_time.report(&mut report, "commit");
            feed.sync_time.report(&mut report, "sync");
        }
        println!("{report}");
        Ok(())
    });
    if result.is_err() {
        let _ = client.kill();
        let _ = client.wait();
    }
    result
}
