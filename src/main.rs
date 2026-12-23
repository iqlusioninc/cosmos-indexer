use anyhow::{Context, Result, ensure};
use axum::{
    Router,
    body::Bytes,
    extract::{DefaultBodyLimit, State},
    http::{StatusCode as Code, header},
    response::{
        IntoResponse,
        sse::{Event, Sse},
    },
    routing::{get, post},
};
use cosmos_edge::{
    db,
    replication::{self, startup},
    state, wire,
};
use db::Db;
use prost::Message;
use std::{
    collections::HashMap,
    io::{Read, Write},
    path::Path,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::sync::watch;
use wire::*;

mod access;
mod checkpoint;
mod cli;
mod demo;
mod live;
mod metrics;
use live::{Feed, stream};
struct Options {
    access: access::Access,
    stream_limit: usize,
    archive: Option<std::path::PathBuf>,
    private_buckets: bool,
}
impl Default for Options {
    fn default() -> Self {
        Self {
            stream_limit: 60000,
            access: Default::default(),
            archive: None,
            private_buckets: false,
        }
    }
}
#[derive(Clone)]
struct App {
    db: Arc<Db>,
    options: Arc<Options>,
    feed: Arc<Mutex<Feed>>,
}
async fn health(State(a): State<App>) -> Code {
    if a.feed.lock().unwrap().ready() {
        Code::OK
    } else {
        Code::SERVICE_UNAVAILABLE
    }
}
fn query(body: Bytes) -> Result<SyncRequest, Code> {
    SyncRequest::decode(body)
        .ok()
        .filter(state::valid)
        .ok_or(Code::BAD_REQUEST)
}
async fn sync(State(a): State<App>, body: Bytes) -> Result<impl IntoResponse, Code> {
    let start = Instant::now();
    let q = query(body)?;
    if !a.feed.lock().unwrap().ready() {
        return Err(Code::SERVICE_UNAVAILABLE);
    }
    let (status, encoded) = tokio::task::spawn_blocking(move || {
        state::sync(&a.db, &q).map(|response| (response.status, response.encode_to_vec()))
    })
    .await
    .map_err(|_| Code::INTERNAL_SERVER_ERROR)?
    .map_err(|_| Code::SERVICE_UNAVAILABLE)?;
    {
        let mut feed = a.feed.lock().unwrap();
        if !feed.ready() {
            return Err(Code::SERVICE_UNAVAILABLE);
        }
        feed.syncs += 1;
        feed.sync_time.observe(start.elapsed().as_micros() as u64);
        feed.unchanged += u64::from(status == 0);
        feed.sync_bytes += encoded.len() as u64;
    }
    Ok((
        [
            (header::CONTENT_TYPE, "application/x-protobuf"),
            (header::CACHE_CONTROL, "private, no-store"),
        ],
        encoded,
    ))
}
async fn authority(State(a): State<App>, body: Bytes) -> Result<impl IntoResponse, Code> {
    use state::authority::{self, Lookup};
    let q = wire::AuthorityRequest::decode(body)
        .ok()
        .filter(authority::valid)
        .ok_or(Code::BAD_REQUEST)?;
    if !a.feed.lock().unwrap().ready() {
        return Err(Code::SERVICE_UNAVAILABLE);
    }
    let result = tokio::task::spawn_blocking(move || authority::query(&a.db, &q))
        .await
        .map_err(|_| Code::INTERNAL_SERVER_ERROR)?
        .map_err(|_| Code::SERVICE_UNAVAILABLE)?;
    if !a.feed.lock().unwrap().ready() {
        return Err(Code::SERVICE_UNAVAILABLE);
    }
    let value = match result {
        Lookup::Unknown => return Err(Code::NOT_FOUND),
        Lookup::Behind => return Err(Code::SERVICE_UNAVAILABLE),
        Lookup::Changed => return Err(Code::CONFLICT),
        Lookup::Found(value) => value,
    };
    Ok((
        [
            (header::CONTENT_TYPE, "application/x-protobuf"),
            (header::CACHE_CONTROL, "private, no-store"),
        ],
        value.encode_to_vec(),
    ))
}

fn commit_frame(a: &App, frame: BlockFrame, encoded_len: usize) -> Result<()> {
    let seq = frame.global_seq;
    let start = Instant::now();
    let chain = frame.chain_id;
    let time_ms = frame.time_ms;
    let observed = frame.observed_ms;
    let summaries = frame
        .changes
        .iter()
        .map(|delta| delta.transactions.len() as u64)
        .sum::<u64>();
    let router = a.options.access.routers.get(&chain);
    let observed_txs = router.map(|r| r.matches(&frame));
    let changes = state::apply_to(&a.db, frame, a.options.archive.as_deref())?;
    if let Some((r, txs)) = router.zip(observed_txs) {
        r.commit(txs);
    }
    {
        let mut f = a.feed.lock().unwrap();
        f.commits += 1;
        f.frame_bytes += encoded_len as u64;
        f.summaries += summaries;
        let elapsed = start.elapsed().as_micros() as u64;
        f.commit_us += elapsed;
        f.commit_time.observe(elapsed);
        f.last_commit_ms = chrono::Utc::now().timestamp_millis();
        if observed != 0 {
            if let Some(ms) = (f.last_commit_ms as u64).checked_sub(observed) {
                f.source_time.observe(ms.saturating_mul(1000));
            } else {
                f.skew += 1;
            }
        }
        if let Some(time) = f.required.get_mut(&chain) {
            *time = time_ms;
        }
        f.notify(changes, seq);
    }

    Ok(())
}
fn install_backlog(a: &App, body: &[u8]) -> Result<u64> {
    // This code runs only on the single feed thread, before its first
    // heartbeat. No subscription can have been admitted yet.
    ensure!(
        a.options.archive.is_none(),
        "archives require single-frame delivery"
    );
    {
        let feed = a.feed.lock().unwrap();
        ensure!(
            feed.tip.is_none() && feed.next == 0,
            "startup replay after readiness"
        );
    }
    let start = Instant::now();
    let stats = startup::install(&a.db, body)?;
    let mut feed = a.feed.lock().unwrap();
    feed.commits += stats.frames as u64;
    feed.startup_frames += stats.frames as u64;
    feed.startup_batches += 1;
    feed.startup_us += start.elapsed().as_micros() as u64;
    feed.frame_bytes += stats.encoded;
    feed.summaries += stats.summaries;
    feed.last_commit_ms = chrono::Utc::now().timestamp_millis();
    for (id, timestamp) in stats.timestamps {
        if let Some(time) = feed.required.get_mut(&id) {
            *time = timestamp;
        }
    }
    feed.applied = stats.seq;
    Ok(stats.seq)
}

// Private stdin protocol: length-prefixed frames, zero for a tip heartbeat,
// u32::MAX to withdraw readiness, u32::MAX-1 for a startup batch.
fn consume(a: &App, mut stdin: impl Read) -> Result<()> {
    let mut starting = true;
    loop {
        let mut len = [0; 4];
        stdin.read_exact(&mut len)?;
        let n = u32::from_be_bytes(len) as usize;
        if n == u32::MAX as usize {
            a.feed.lock().unwrap().tip = None;
            continue;
        }
        if n == startup::TAG as usize {
            ensure!(starting, "startup replay after live traffic");
            stdin.read_exact(&mut len)?;
            let size = u32::from_be_bytes(len) as usize;
            ensure!((1..=startup::MAX_BYTES).contains(&size));
            let mut bytes = vec![0; size];
            stdin.read_exact(&mut bytes)?;
            let seq = install_backlog(a, &bytes)?;
            println!("{seq}");
            std::io::stdout().flush()?;
            continue;
        }
        starting = false;
        if n == 0 {
            let mut tip = [0; 8];
            stdin.read_exact(&mut tip)?;
            let mut f = a.feed.lock().unwrap();
            let tip = u64::from_be_bytes(tip);
            ensure!(
                tip >= f.applied && f.tip.is_none_or(|(prev, _)| tip >= prev),
                "tip regressed"
            );
            f.tip = Some((tip, Instant::now()));
            continue;
        }
        ensure!(n <= replication::MAX_FRAME_BYTES);
        let mut buf = vec![0; n];
        stdin.read_exact(&mut buf)?;
        let frame = BlockFrame::decode(&buf[..])?;
        let seq = frame.global_seq;
        commit_frame(a, frame, n)?;
        println!("{seq}");
        std::io::stdout().flush()?;
    }
}
fn wait_published(db: &Db, seq: u64, budget: Duration) -> Result<()> {
    let start = Instant::now();
    loop {
        let current = db.begin(false)?;
        let tip = current.number(b"seq")?;
        ensure!(tip >= seq, "writer sequence regressed");
        // The writer cannot prepare a later sequence while this one is pending.
        if tip > seq || current.get(db::Table::Origin, b"outbox")?.is_none() {
            return Ok(());
        }
        drop(current);
        ensure!(start.elapsed() < budget, "unpublished frame in checkpoint");
        std::thread::sleep(Duration::from_millis(25));
    }
}

fn has_private_data(tx: &db::Tx<'_>) -> Result<bool> {
    let mut present = tx.get(db::Table::Sys, b"raw_seq")?.is_some();
    tx.scan(db::Table::Origin, &[], |_, _| {
        present = true;
        Ok(false)
    })?;
    Ok(present)
}

fn checkpoint_file(db: &Db, path: &Path) -> Result<(u64, String, Vec<u8>)> {
    let dir = tempfile::tempdir()?;
    let source = dir.path().join("reader");
    let tx = db.begin(false)?;
    let seq = tx.number(b"seq")?;
    let pending = tx.get(db::Table::Origin, b"outbox")?.is_some();
    tx.export_reader(&source)?;
    drop(tx);
    if pending {
        wait_published(db, seq, Duration::from_secs(5))?;
    }
    {
        let copy = Db::open(&source)?;
        let view = copy.begin(false)?;
        ensure!(
            view.number(b"seq")? == seq && !has_private_data(&view)?,
            "invalid reader export"
        );
    }
    let mut file = tempfile::NamedTempFile::new_in(path.parent().unwrap())?;
    let (digest, index) = checkpoint::pack(
        &std::fs::File::open(source.join("data.mdb"))?,
        file.as_file_mut(),
    )?;
    file.as_file().sync_all()?;
    file.persist_noclobber(path)?;
    Ok((seq, digest, index))
}
fn snapshot(db: &Db, path: &Path, index_path: Option<&Path>) -> Result<()> {
    let (seq, digest, index) = checkpoint_file(db, path)?;
    if let Some(path) = index_path {
        let mut file = tempfile::NamedTempFile::new_in(path.parent().unwrap())?;
        file.write_all(&index)?;
        file.as_file().sync_all()?;
        file.persist_noclobber(path)?;
    }
    println!("{seq} {digest}");
    Ok(())
}
fn restore(target: &Path, path: &Path, digest: &str, seq: u64) -> Result<()> {
    ensure!(path.is_file());
    install_replica(target, seq, |file| {
        checkpoint::unpack(&std::fs::File::open(path)?, digest, file)
    })
}
fn install_replica(
    target: &Path,
    seq: u64,
    unpack: impl FnOnce(&std::fs::File) -> Result<()>,
) -> Result<()> {
    ensure!(!target.exists());
    let dir = tempfile::tempdir_in(target.parent().unwrap())?;
    let file = std::fs::File::create_new(dir.path().join("data.mdb"))?;
    unpack(&file)?;
    {
        let db = Db::open(dir.path())?;
        let tx = db.begin(false)?;
        ensure!(tx.number(b"seq")? == seq);
        ensure!(
            !has_private_data(&tx)?,
            "private origin checkpoint cannot be used as a reader"
        );
    }
    std::fs::rename(dir.path(), target)?;
    Ok(())
}
async fn metrics(State(a): State<App>) -> Result<String, Code> {
    use std::fmt::Write as _;
    let map_bytes = a.db.map_bytes();
    let (tips, file_bytes, volume) = tokio::task::spawn_blocking(move || -> Result<_> {
        Ok((
            state::tips(&a.db.begin(false)?)?,
            a.db.file_bytes()?,
            a.db.volume_bytes()?,
        ))
    })
    .await
    .map_err(|_| Code::INTERNAL_SERVER_ERROR)?
    .map_err(|_| Code::SERVICE_UNAVAILABLE)?;
    let mut out = String::new();
    for router in a.options.access.routers.values() {
        router.report(&mut out);
    }
    let f = a.feed.lock().unwrap();
    f.sync_time.report(&mut out, "sync");
    f.commit_time.report(&mut out, "commit");
    f.source_time.report(&mut out, "source_to_commit");
    if let Some((total, available)) = volume {
        writeln!(out, "cosmos_edge_volume_bytes {total}").unwrap();
        writeln!(out, "cosmos_edge_volume_available_bytes {available}").unwrap();
    }
    for (key, value) in [
        ("started_timestamp_ms", f.started.0),
        ("frame_bytes_total", f.frame_bytes),
        ("summaries_total", f.summaries),
        ("sync_bytes_total", f.sync_bytes),
        ("stream_opens_total", f.next),
        ("stream_rescans_total", f.stream_rescans),
        ("lmdb_file_bytes", file_bytes),
        ("lmdb_map_bytes", map_bytes),
        ("future_observations_total", f.skew),
        ("ready", u64::from(f.ready())),
        ("applied_seq", f.applied),
        (
            "lag_frames",
            f.tip.map_or(0, |(n, _)| n.saturating_sub(f.applied)),
        ),
        ("streams", f.active as u64),
        ("sync_total", f.syncs),
        ("unchanged_total", f.unchanged),
        ("commits_total", f.commits),
        ("startup_batches_total", f.startup_batches),
        ("startup_frames_total", f.startup_frames),
        ("startup_microseconds_total", f.startup_us),
        ("commit_microseconds_total", f.commit_us),
        ("last_commit_timestamp_ms", f.last_commit_ms as u64),
        (
            "heartbeat_age_ms",
            f.tip
                .map_or(u64::MAX, |(_, t)| t.elapsed().as_millis() as u64),
        ),
    ] {
        writeln!(out, "cosmos_edge_{key} {value}").unwrap();
    }
    for t in tips {
        writeln!(
            out,
            r#"cosmos_edge_height{{chain="{}"}} {}"#,
            t.chain_id, t.height
        )
        .unwrap();
        writeln!(
            out,
            r#"cosmos_edge_block_timestamp_ms{{chain="{}"}} {}"#,
            t.chain_id, t.time_ms
        )
        .unwrap();
    }
    Ok(out)
}

async fn bucket(
    State(a): State<App>,
    axum::extract::Path(prefix): axum::extract::Path<String>,
) -> Result<impl IntoResponse, Code> {
    if !a.options.private_buckets {
        return Err(Code::NOT_FOUND);
    }
    if prefix.len() != 5
        || !prefix
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
    {
        return Err(Code::BAD_REQUEST);
    }
    let value = u32::from_str_radix(&prefix, 16).map_err(|_| Code::BAD_REQUEST)?;
    if !a.feed.lock().unwrap().ready() {
        return Err(Code::SERVICE_UNAVAILABLE);
    }
    let out = tokio::task::spawn_blocking(move || state::bucket(&a.db, value, 5, 64))
        .await
        .map_err(|_| Code::INTERNAL_SERVER_ERROR)?
        .map_err(|_| Code::SERVICE_UNAVAILABLE)?
        .ok_or(Code::NOT_FOUND)?;
    if !a.feed.lock().unwrap().ready() {
        return Err(Code::SERVICE_UNAVAILABLE);
    }
    Ok((
        [
            (header::CONTENT_TYPE, "application/x-protobuf"),
            (header::CACHE_CONTROL, "public, max-age=1, s-maxage=2"),
        ],
        out.encode_to_vec(),
    ))
}
fn routes(app: App) -> Router {
    let transactions = Router::new()
        .route("/v1/simulate", post(access::submit))
        .route("/v1/broadcast", post(access::submit))
        .route("/v1/broadcast/direct", post(access::submit))
        .layer(DefaultBodyLimit::max(256 * 1024));
    Router::new()
        .route("/v1/bucket/{prefix}", get(bucket))
        .route("/v1/sync", post(sync))
        .route("/v1/authority", post(authority))
        .route("/v1/stream", post(stream))
        .route("/v1/tx/stream", post(access::receipt))
        .layer(DefaultBodyLimit::max(1024))
        .merge(transactions)
        .route_layer(axum::middleware::from_fn_with_state(
            app.clone(),
            access::authorize,
        ))
        .route("/healthz", get(health))
        .route("/metrics", get(metrics))
        .with_state(app)
}
#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let path = std::env::var("EDGE_DB").unwrap_or("./data".into());
    let path = Path::new(&path);
    match args.as_slice() {
        [op, file] if op == "replay" => cli::replay(path, Path::new(file))?,
        [op, hash, a, b] if op == "compare-history" => {
            let digest = hex::decode(hash)?;
            let read = |p: &String| cosmos_edge::archive::history_file(Path::new(p), &digest);
            ensure!(read(a)? == read(b)?, "history conflict");
        }
        [op] if op == "inspect" => cli::inspect(path)?,
        [op] if op == "query" => cli::query_json(path)?,
        [op, file, dir] if op == "dictionary" => cli::dictionary(Path::new(file), Path::new(dir))?,
        [op, coin, raw] if op == "key" => println!(
            "{}",
            hex::encode(state::address(coin.parse()?, &hex::decode(raw)?)?)
        ),
        [op, file, index @ ..] if op == "snapshot" && index.len() <= 1 => snapshot(
            &Db::open(path)?,
            Path::new(file),
            index.first().map(Path::new),
        )?,
        [op, file, digest, seq] if op == "restore" => {
            restore(path, Path::new(file), digest, seq.parse()?)?
        }
        [op, digest, seq, index, index_digest] if op == "restore-stream" => {
            install_replica(path, seq.parse()?, |file| {
                checkpoint::stream(
                    std::io::stdin().lock(),
                    digest,
                    std::fs::File::open(index)?,
                    index_digest,
                    file,
                )
            })?
        }
        [op] if op == "demo" => demo::serve().await?,
        [op] if op == "serve" => {
            let db = Arc::new(Db::open(path)?);
            let applied = db.begin(false)?.number(b"seq")?;
            let options = Options {
                access: access::Access::load()?,
                stream_limit: std::env::var("EDGE_MAX_STREAMS")
                    .unwrap_or("60000".into())
                    .parse()?,
                archive: std::env::var_os("EDGE_ARCHIVE").map(Into::into),
                private_buckets: std::env::var("EDGE_PREFIX_BUCKETS").as_deref() == Ok("1"),
            };
            let mut required = HashMap::new();
            for chain in std::env::var("EDGE_REQUIRED_CHAINS")
                .unwrap_or_default()
                .split(',')
                .filter(|s| !s.is_empty())
            {
                required.insert(chain.parse::<u32>()?, 0);
            }
            for tip in state::tips(&db.begin(false)?)? {
                if let Some(time) = required.get_mut(&tip.chain_id) {
                    *time = tip.time_ms;
                }
            }
            let app = App {
                db,
                options: Arc::new(options),
                feed: Arc::new(Mutex::new(Feed {
                    applied,
                    required,
                    max_age_ms: std::env::var("EDGE_MAX_CHAIN_AGE_MS")
                        .unwrap_or("60000".into())
                        .parse()?,
                    ..Default::default()
                })),
            };
            let listener = tokio::net::TcpListener::bind((
                "127.0.0.1",
                std::env::var("EDGE_PORT")
                    .unwrap_or("8080".into())
                    .parse::<u16>()?,
            ))
            .await?;
            println!("{applied}");
            std::io::stdout().flush()?;
            let worker = app.clone();
            std::thread::spawn(move || {
                if let Err(e) = consume(&worker, std::io::stdin().lock()) {
                    worker.feed.lock().unwrap().tip = None;
                    eprintln!("feed stopped: {e}");
                }
            });
            let router = if std::env::var("EDGE_LOCAL_OBJECTS").as_deref() == Ok("1") {
                let dir = app
                    .options
                    .archive
                    .clone()
                    .context("local objects require EDGE_ARCHIVE")?;
                demo::local_objects(routes(app), dir)
            } else {
                routes(app)
            };
            axum::serve(listener, router).await?;
        }
        _ => {
            anyhow::bail!(
                "expected demo | serve | inspect | query | replay FILE | compare-history HASH FILE FILE | dictionary FILE DIR | key COIN HEX | snapshot FILE [INDEX] | restore FILE SHA256 SEQ | restore-stream SHA256 SEQ INDEX INDEX_SHA256"
            )
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
