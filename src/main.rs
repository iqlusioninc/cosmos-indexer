mod db;
mod state;
pub mod wire;
use anyhow::{Result, ensure};
use axum::{
    Router,
    body::Bytes,
    extract::{DefaultBodyLimit, State},
    http::{StatusCode as Code, header},
    response::{
        IntoResponse,
        sse::{Event, KeepAlive, Sse},
    },
    routing::{get, post},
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

#[derive(Default)]
struct Feed {
    tip: Option<(u64, Instant)>,
    applied: u64,
    listeners: HashMap<Vec<u8>, watch::Sender<u64>>,
}
impl Feed {
    fn ready(&self) -> bool {
        self.tip.is_some_and(|(n, t)| {
            t.elapsed() < Duration::from_secs(5) && n >= self.applied && n - self.applied < 15
        })
    }
}
#[derive(Clone)]
struct App {
    db: Arc<Db>,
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
    let q = query(body)?;
    if !a.feed.lock().unwrap().ready() {
        return Err(Code::SERVICE_UNAVAILABLE);
    }
    let out = tokio::task::spawn_blocking(move || state::sync(&a.db, &q))
        .await
        .map_err(|_| Code::INTERNAL_SERVER_ERROR)?
        .map_err(|_| Code::SERVICE_UNAVAILABLE)?;
    Ok((
        [
            (header::CONTENT_TYPE, "application/x-protobuf"),
            (header::CACHE_CONTROL, "private, no-store"),
        ],
        out.encode_to_vec(),
    ))
}
struct Subscription(App, Vec<Vec<u8>>, Vec<watch::Receiver<u64>>);
impl Drop for Subscription {
    fn drop(&mut self) {
        self.2.clear();
        let mut f = self.0.feed.lock().unwrap();
        for k in &self.1 {
            if f.listeners.get(k).is_some_and(|s| s.receiver_count() == 0) {
                f.listeners.remove(k);
            }
        }
    }
}
async fn changed(rx: &mut [watch::Receiver<u64>]) {
    match rx {
        [a] => {
            let _ = a.changed().await;
        }
        [a, b] => tokio::select! {_=a.changed()=>{},_=b.changed()=>{}},
        [a, b, c] => tokio::select! {_=a.changed()=>{},_=b.changed()=>{},_=c.changed()=>{}},
        _ => unreachable!(),
    }
}
async fn stream(State(a): State<App>, body: Bytes) -> Result<impl IntoResponse, Code> {
    let q = query(body)?;
    let mut f = a.feed.lock().unwrap();
    if !f.ready() || q.known_global_seq > f.applied {
        return Err(Code::SERVICE_UNAVAILABLE);
    }
    let receivers = q
        .addr_keys
        .iter()
        .map(|k| {
            f.listeners
                .entry(k.clone())
                .or_insert_with(|| watch::channel(0).0)
                .subscribe()
        })
        .collect();
    let mut sub = Subscription(a.clone(), q.addr_keys, receivers);
    let initial = f.applied;
    drop(f);
    let events = async_stream::stream! {
    let mut last=q.known_global_seq;
    if initial>last{yield Ok::<_,std::convert::Infallible>(Event::default().event("sync").data(initial.to_string()));last=initial;}
    loop{
    let notified=tokio::time::timeout(Duration::from_secs(2),changed(&mut sub.2)).await.is_ok();
    let (ready,n)={let f=a.feed.lock().unwrap();(f.ready(),f.applied)};
    if !ready{break}
    if notified && n>last{last=n;yield Ok(Event::default().event("sync").data(n.to_string()));}
    }
    };
    Ok((
        [(header::CACHE_CONTROL, "private, no-store")],
        Sse::new(events).keep_alive(KeepAlive::default()),
    ))
}
// Private stdin protocol: length-prefixed frames; zero length introduces a tip heartbeat.
fn consume(a: &App, mut stdin: impl Read) -> Result<()> {
    loop {
        let mut len = [0; 4];
        stdin.read_exact(&mut len)?;
        let n = u32::from_be_bytes(len) as usize;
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
        ensure!(n <= 16 << 20);
        let mut buf = vec![0; n];
        stdin.read_exact(&mut buf)?;
        let frame = BlockFrame::decode(&buf[..])?;
        let seq = frame.global_seq;
        let dict = frame.denom_dict_ver != 0
            && u64::from(frame.denom_dict_ver) != a.db.begin(false)?.number(b"dict")?;
        let keys = state::apply(&a.db, frame)?;
        {
            let mut f = a.feed.lock().unwrap();
            f.applied = seq;
            if let Some((tip, _)) = &mut f.tip {
                *tip = (*tip).max(seq);
            }
            if dict {
                for s in f.listeners.values() {
                    s.send_replace(seq);
                }
            } else {
                for k in keys {
                    if let Some(s) = f.listeners.get(&k) {
                        s.send_replace(seq);
                    }
                }
            }
        }
        println!("{seq}");
        std::io::stdout().flush()?;
    }
}
fn snapshot(db: &Db, path: &Path) -> Result<()> {
    use sha2::{Digest, Sha256};
    let dir = tempfile::tempdir()?;
    db.copy(dir.path())?;
    let copy = Db::open(dir.path())?;
    let seq = copy.begin(false)?.number(b"seq")?;
    let mut file = tempfile::NamedTempFile::new_in(path.parent().unwrap())?;
    zstd::stream::copy_encode(
        std::fs::File::open(dir.path().join("data.mdb"))?,
        &mut file,
        3,
    )?;
    let mut hash = Sha256::new();
    std::io::copy(&mut std::fs::File::open(file.path())?, &mut hash)?;
    file.persist_noclobber(path)?;
    println!("{seq} {}", hex::encode(hash.finalize()));
    Ok(())
}
fn restore(target: &Path, path: &Path, digest: &str, seq: u64) -> Result<()> {
    use sha2::{Digest, Sha256};
    ensure!(!target.exists());
    let dir = tempfile::tempdir_in(target.parent().unwrap())?;
    let mut hash = Sha256::new();
    let mut src = std::fs::File::open(path)?;
    std::io::copy(&mut src, &mut hash)?;
    ensure!(hex::encode(hash.finalize()) == digest, "digest mismatch");
    std::io::Seek::rewind(&mut src)?;
    let mut file = std::fs::File::create(dir.path().join("data.mdb"))?;
    zstd::stream::copy_decode(src, &mut file)?;
    file.sync_all()?;
    {
        let db = Db::open(dir.path())?;
        ensure!(db.begin(false)?.number(b"seq")? == seq);
    }
    std::fs::rename(dir.path(), target)?;
    Ok(())
}
fn routes(app: App) -> Router {
    Router::new()
        .route("/healthz", get(health))
        .route("/v1/sync", post(sync))
        .route("/v1/stream", post(stream))
        .layer(DefaultBodyLimit::max(1024))
        .with_state(app)
}
#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let path = std::env::var("EDGE_DB").unwrap_or("./data".into());
    let path = Path::new(&path);
    match args.as_slice() {
        [op, coin, raw] if op == "key" => println!(
            "{}",
            hex::encode(state::address(coin.parse()?, &hex::decode(raw)?)?)
        ),
        [op, file] if op == "snapshot" => snapshot(&Db::open(path)?, Path::new(file))?,
        [op, file, digest, seq] if op == "restore" => {
            restore(path, Path::new(file), digest, seq.parse()?)?
        }
        [op] if op == "serve" => {
            let db = Arc::new(Db::open(path)?);
            let applied = db.begin(false)?.number(b"seq")?;
            let app = App {
                db,
                feed: Arc::new(Mutex::new(Feed {
                    applied,
                    ..Default::default()
                })),
            };
            let listener = tokio::net::TcpListener::bind(("127.0.0.1", 8080)).await?;
            println!("{applied}");
            std::io::stdout().flush()?;
            let worker = app.clone();
            std::thread::spawn(move || {
                if let Err(e) = consume(&worker, std::io::stdin().lock()) {
                    worker.feed.lock().unwrap().tip = None;
                    eprintln!("feed stopped: {e}");
                }
            });
            axum::serve(listener, routes(app)).await?;
        }
        _ => {
            anyhow::bail!("expected serve | key COIN HEX | snapshot FILE | restore FILE SHA256 SEQ")
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
