//! Loopback-only test network. Uses the real reducer, frame commit, history
//! archiver, request handler and subscription logic. No RPCs or signing.
use super::*;
use cosmos_edge::origin::{Attr, Block, Event, Execution, Input, Kv, Origin, registry::Registry};
use sha2::{Digest, Sha256};
use std::path::PathBuf;

struct Demo {
    _dir: tempfile::TempDir,
    archive: PathBuf,
    app: App,
    origin: Origin,
    registry: Registry,
    hub: String,
    height: u64,
}
fn kv(store: &str, key: &[u8], value: &[u8]) -> Kv {
    Kv {
        store: store.into(),
        key: hex::encode(key),
        value: hex::encode(value),
        delete: false,
    }
}
fn coin(denom: &str, n: u128) -> Kv {
    kv(
        "bank",
        &[&[2, 20][..], &[17; 20], denom.as_bytes()].concat(),
        n.to_string().as_bytes(),
    )
}
fn event(kind: &str, attrs: &[(&str, &str)]) -> Event {
    Event {
        kind: kind.into(),
        attributes: attrs
            .iter()
            .map(|(k, v)| Attr {
                key: (*k).into(),
                value: (*v).into(),
            })
            .collect(),
    }
}
impl Demo {
    fn new() -> Result<Self> {
        let dir = tempfile::tempdir()?;
        let mut registry: Registry =
            serde_json::from_str(include_str!("../examples/registry.json"))?;
        let mut sample = include_str!("../examples/authority.jsonl").lines();
        let Input::Block(before) = serde_json::from_str(sample.next().unwrap())? else {
            unreachable!()
        };
        let Input::Block(mut after) = serde_json::from_str(sample.next().unwrap())? else {
            unreachable!()
        };
        registry
            .chains
            .iter_mut()
            .find(|c| c.id == 1)
            .unwrap()
            .authority = before.authority_modules.to_vec();
        let hub = registry.chain(1)?.label(&[17; 20])?;
        let archive = dir.path().join("objects");
        // Seed the actual writer and export a private-state-free reader.
        // All demo chain states are empty at 99 except the Hub permissions.
        let writer = dir.path().join("origin");
        let reader = dir.path().join("edge");
        let mut input = Vec::new();
        for c in registry.chains.iter().filter(|c| c.enabled) {
            let seed = Block {
                chain_id: c.id,
                network: c.network.clone(),
                height: before.height,
                time_ms: before.time_ms,
                hash: before.hash.clone(),
                authority_modules: c.authority.clone().into(),
                changes: if c.id == 1 {
                    before.changes.clone()
                } else {
                    Vec::new()
                },
                ..Default::default()
            };
            let mut chunk = serde_json::to_vec(&Input::Block(seed))?;
            chunk.push(b'\n');
            let digest = hex::encode(Sha256::digest(&chunk));
            input.extend_from_slice(&chunk);
            serde_json::to_writer(
                &mut input,
                &serde_json::json!({
                    "complete_chain":c.id,"chunks":1,"sha256":digest
                }),
            )?;
            input.push(b'\n');
        }
        cosmos_edge::origin::seed(&writer, registry.clone(), archive.clone(), input.as_slice())?;
        Db::open(&writer)?.begin(false)?.export_reader(&reader)?;
        let app = App {
            db: Arc::new(Db::open(&reader)?),
            feed: Default::default(),
            options: Default::default(),
        };
        let origin = Origin::open(
            &dir.path().join("origin"),
            registry.clone(),
            archive.clone(),
        )?;
        let d = Self {
            app,
            origin,
            registry,
            _dir: dir,
            archive,
            hub,
            height: 100,
        };
        after.time_ms = chrono::Utc::now().timestamp_millis() as u64;
        after.observed_ms = after.time_ms;
        after.changes.push(coin("uatom", 42_000_000));
        after.executions.extend((4..=52).map(|i| Execution {
            hash: hex::encode(Sha256::digest(format!("demo/1/100/{i}"))),
            events: vec![event("transfer", &[("recipient", &d.hub)])],
            code: 0,
        }));
        d.commit(after)?;
        d.submit(2, 100, vec![coin("uosmo", 83_905_000)], vec![])?;
        d.submit(
            3,
            100,
            vec![coin("adydx", 2_000_000_000_000_000_000)],
            vec![],
        )?;
        let mut deposit = vec![];
        for (tag, n) in [(10, 20), (18, 25)] {
            let units = format!("{n}000000000000000000000000");
            deposit.extend([tag, units.len() as u8]);
            deposit.extend(units.as_bytes());
        }
        let key = [&[0xab][..], &[17; 20], &[0; 12], b"erc20:demo"].concat();
        let data = serde_json::json!({
            "sender":d.registry.chain(4)?.label(&[17;20])?,
            "receiver":d.registry.chain(2)?.label(&[17;20])?,
            "amount":"7000000","denom":"erc20:demo"
        })
        .to_string();
        let packet = event(
            "send_packet",
            &[
                ("packet_src_port", "transfer"),
                ("packet_src_channel", "channel-8"),
                ("packet_dst_channel", "channel-9"),
                ("packet_sequence", "99"),
                ("packet_data", &data),
            ],
        );
        d.submit(
            4,
            100,
            vec![
                coin("inj", 4_500_000_000_000_000_000),
                coin("erc20:demo", 99_000_000),
                kv("exchange", &key, &deposit),
            ],
            vec![vec![packet]],
        )?;
        d.heartbeat();
        Ok(d)
    }
    fn heartbeat(&self) {
        let mut feed = self.app.feed.lock().unwrap();
        feed.tip = Some((feed.applied, Instant::now()));
    }
    fn submit(
        &self,
        id: u32,
        height: u64,
        changes: Vec<Kv>,
        events: Vec<Vec<Event>>,
    ) -> Result<()> {
        let hash = |i: usize| hex::encode(Sha256::digest(format!("demo/{id}/{height}/{i}")));
        let time_ms = chrono::Utc::now().timestamp_millis() as u64;
        let b = Block {
            authority_modules: self.registry.chain(id)?.authority.clone().into(),
            chain_id: id,
            network: self.registry.chain(id)?.network.clone(),
            height,
            hash: hash(0),
            time_ms,
            observed_ms: time_ms,
            changes,
            executions: events
                .into_iter()
                .enumerate()
                .map(|(i, events)| Execution {
                    hash: hash(i + 1),
                    events,
                    code: 0,
                })
                .collect(),
            ..Default::default()
        };
        self.commit(b)
    }
    fn commit(&self, b: Block) -> Result<()> {
        let f = self
            .origin
            .prepare(self.origin.source_seq()? + 1, Input::Block(b))?
            .ok_or_else(|| anyhow::anyhow!("repeated demo input"))?;
        let seq = f.global_seq;
        let size = f.encoded_len();
        commit_frame(&self.app, f, size)?;
        self.origin.confirm(seq)
    }
    fn tick(&mut self) -> Result<()> {
        self.height += 1;
        self.submit(
            1,
            self.height,
            vec![coin(
                "uatom",
                42_000_000 + (self.height - 100) as u128 * 1000,
            )],
            vec![vec![event("transfer", &[("recipient", &self.hub)])]],
        )?;
        self.heartbeat();
        Ok(())
    }
    fn router(&self) -> Router {
        local_objects(routes(self.app.clone()), self.archive.clone())
    }
}

// A loopback stand-in for the public R2 objects. Never mount the directory
// itself, which can also contain upload journals and writer metadata.
pub(super) fn local_objects(router: Router, root: PathBuf) -> Router {
    let history = root.join("history");
    let denoms = root.join("denoms");
    let proofs = root.join("proofs");
    router
        .route(
            "/denoms/{file}",
            get(
                move |axum::extract::Path(file): axum::extract::Path<String>| async move {
                    let v = file
                        .strip_prefix('v')
                        .and_then(|s| s.strip_suffix(".pb"))
                        .ok_or(Code::BAD_REQUEST)?;
                    if v.starts_with('0')
                        || v.parse::<u32>().is_err()
                        || !v.bytes().all(|b| b.is_ascii_digit())
                    {
                        return Err(Code::BAD_REQUEST);
                    }
                    public_file(denoms, file, None, "application/x-protobuf").await
                },
            ),
        )
        .route(
            "/history/{file}",
            get(
                move |axum::extract::Path(file): axum::extract::Path<String>| async move {
                    let hash = file.strip_suffix(".pb.zst").ok_or(Code::BAD_REQUEST)?;
                    if hash.len() != 64 || !hash.bytes().all(|b| b.is_ascii_hexdigit()) {
                        return Err(Code::BAD_REQUEST);
                    }
                    let expected = hex::decode(hash).map_err(|_| Code::BAD_REQUEST)?;
                    public_file(history, file, Some(expected), "application/x-protobuf").await
                },
            ),
        )
        .route(
            "/proofs/{file}",
            get(
                move |axum::extract::Path(file): axum::extract::Path<String>| async move {
                    // The name hashes the lookup tuple. The wallet verifies the
                    // contents against a separately pinned application root.
                    let id = file.strip_suffix(".json").ok_or(Code::BAD_REQUEST)?;
                    if id.len() != 64 || !id.bytes().all(|c| matches!(c, b'0'..=b'9' | b'a'..=b'f'))
                    {
                        return Err(Code::BAD_REQUEST);
                    }
                    public_file(proofs, file, None, "application/json").await
                },
            ),
        )
}

async fn public_file(
    dir: PathBuf,
    file: String,
    digest: Option<Vec<u8>>,
    media: &'static str,
) -> Result<impl IntoResponse, Code> {
    let body = tokio::task::spawn_blocking(move || {
        let path = dir.join(file);
        if dir.is_symlink() || path.is_symlink() || !path.is_file() {
            return Err(Code::NOT_FOUND);
        }
        if let Some(expected) = digest {
            cosmos_edge::archive::history_file(&path, &expected)
                .map_err(|_| Code::INTERNAL_SERVER_ERROR)
        } else {
            std::fs::read(path).map_err(|_| Code::NOT_FOUND)
        }
    })
    .await
    .map_err(|_| Code::INTERNAL_SERVER_ERROR)??;
    // A fresh lab can reuse a dictionary version from a prior invocation.
    Ok((
        [
            (header::CONTENT_TYPE, media),
            (header::CACHE_CONTROL, "no-store"),
        ],
        body,
    ))
}

pub async fn serve() -> Result<()> {
    let mut demo = Demo::new()?;
    let listener = tokio::net::TcpListener::bind((
        "127.0.0.1",
        std::env::var("EDGE_PORT")
            .unwrap_or("8080".into())
            .parse::<u16>()?,
    ))
    .await?;
    eprintln!(
        "Synthetic local demo at http://{}\nWatch these addresses\n{}\n0x{}",
        listener.local_addr()?,
        demo.hub,
        hex::encode([17; 20])
    );
    let router = demo.router();
    std::thread::spawn(move || {
        loop {
            std::thread::sleep(Duration::from_secs(2));
            if let Err(err) = demo.tick() {
                eprintln!("demo stopped {err}");
                break;
            }
        }
    });
    axum::serve(listener, router).await?;
    Ok(())
}

#[tokio::test]
async fn demo_roundtrip() -> Result<()> {
    use axum::{
        body::{Body, to_bytes},
        http::Request,
    };
    use tower::ServiceExt;
    let mut d = Demo::new()?;
    let router = d.router();
    let reply = router
        .clone()
        .oneshot(Request::get("/denoms/v1.pb").body(Body::empty())?)
        .await?;
    assert_eq!(reply.status(), 200);
    assert_eq!(
        to_bytes(reply.into_body(), 1 << 20).await?,
        d.registry.dictionary.encode_to_vec()
    );
    for path in [
        "/denoms/manifest.json",
        "/denoms/v01.pb",
        "/history/index.pb",
        "/history/%2E%2E%2Fsecret",
        "/proofs/index.json",
        "/proofs/%2E%2E%2Fsecret",
    ] {
        assert!(
            router
                .clone()
                .oneshot(Request::get(path).body(Body::empty())?)
                .await?
                .status()
                .is_client_error()
        );
    }
    let proof_dir = d.archive.join("proofs");
    std::fs::create_dir_all(&proof_dir)?;
    let name = format!("{}.json", "a".repeat(64));
    let url = format!("/proofs/{name}");
    let object = proof_dir.join(&name);
    std::fs::write(&object, b"{}")?;
    let get_proof = || {
        router
            .clone()
            .oneshot(Request::get(&url).body(Body::empty()).unwrap())
    };
    let reply = get_proof().await?;
    assert_eq!(reply.status(), 200);
    assert_eq!(reply.headers()[header::CONTENT_TYPE], "application/json");
    std::fs::remove_file(&object)?;
    std::os::unix::fs::symlink(d.archive.join("denoms/v1.pb"), object)?;
    assert_eq!(get_proof().await?.status(), 404);
    let mut q = SyncRequest {
        addr_keys: vec![
            state::address(118, &[17; 20])?,
            state::address(60, &[17; 20])?,
        ],
        include_history: true,
        include_journeys: true,
        ..Default::default()
    };
    let res = router
        .clone()
        .oneshot(Request::post("/v1/sync").body(Body::from(q.encode_to_vec()))?)
        .await?;
    assert_eq!(res.status(), 200);
    let snapshot = SyncResponse::decode(to_bytes(res.into_body(), 1 << 20).await?)?;
    assert!(snapshot.authority.is_empty());
    let request = wire::AuthorityRequest {
        addr_key: q.addr_keys[0].clone(),
        chain_id: 1,
        view: "key".into(),
        height: 100,
        position: "before".into(),
        tx_index: 2,
        ..Default::default()
    };
    let res = router
        .clone()
        .oneshot(Request::post("/v1/authority").body(Body::from(request.encode_to_vec()))?)
        .await?;
    assert_eq!(res.status(), 200);
    assert_eq!(res.headers()[header::CACHE_CONTROL], "private, no-store");
    let key = wire::Authority::decode(to_bytes(res.into_body(), 1 << 20).await?)?;
    assert!(key.chains[0].seeded);
    assert_eq!(key.keys[0].tx_index, 0);
    assert!(key.keys[0].ordered);
    assert_eq!(key.keys[0].key_bytes[2], 2);
    let mut opted = q.clone();
    opted.include_authority = true;
    let current = &state::sync(&d.app.db, &opted)?.authority[0];
    assert_eq!(current.rotations.len(), 2);
    assert_eq!(current.granted.len(), 2);
    assert_eq!(current.withdrawals.len(), 1);
    assert_eq!(current.actions[0].action, "execute");
    assert_eq!(snapshot.chains.len(), 4);
    assert_eq!(snapshot.active_journeys.len(), 1);
    let hash = &snapshot.history[0].latest_bucket;
    let url = format!("/history/{}.pb.zst", hex::encode(hash));
    let res = router
        .oneshot(Request::get(url).body(Body::empty())?)
        .await?;
    let body = to_bytes(res.into_body(), 1 << 20).await?;
    assert_eq!(Sha256::digest(&body).as_slice(), hash);
    assert_eq!(HistoryBucket::decode(body)?.entries.len(), 50);
    q.known_global_seq = snapshot.global_seq;
    q.known_denom_dict_ver = 1;
    d.tick()?;
    let delta = state::sync(&d.app.db, &q)?;
    assert_eq!(delta.status, 1);
    assert_eq!(delta.chains.len(), 1);
    opted.known_global_seq = snapshot.global_seq;
    opted.known_denom_dict_ver = 1;
    let legacy = state::sync(&d.app.db, &opted)?;
    assert_eq!(legacy.authority.len(), 1);
    opted.known_authority_seq = current.global_seq;
    let reused = state::sync(&d.app.db, &opted)?;
    assert!(reused.authority_unchanged && reused.authority.is_empty());
    assert_eq!(reused.chains, delta.chains);
    assert!(reused.encoded_len() < legacy.encoded_len());
    eprintln!(
        "Populated permissions delta {} bytes, unchanged permissions {} bytes",
        legacy.encoded_len(),
        reused.encoded_len()
    );
    eprintln!("demo account {}", d.hub);
    Ok(())
}
