//! Optional proposer-aware delivery. The indexer's replication feed carries
//! committed events only. No signed transaction waits for a broker round trip.
mod admission;
mod comet;
pub mod gateway;
mod observer;
mod peer;
mod priority;
mod stats;

use crate::{
    rpc::{self, Node},
    wire::{BlockFrame, TxSummary},
};
use admission::Admissions;
pub use admission::{Admission, Error};
use anyhow::{Context, Result, ensure};
use comet::Address;
use observer::{Cursor, Observer, Schedule, Target};
use peer::{Endpoint, Peer};
use serde::Deserialize;
use sha2::{Digest, Sha256};
pub use stats::Observed;
use stats::Stats;
use std::{
    collections::{HashMap, HashSet},
    fmt::Write,
    fs,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::{
    sync::{Semaphore, mpsc, watch},
    time::timeout,
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    client_pem: PathBuf,
    chains: Vec<Chain>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Chain {
    chain_id: u32,
    network: String,
    comet: String,
    #[serde(default)]
    websocket: Option<String>,
    poll_ms: u64,
    freshness_ms: u64,
    max_block_age_ms: u64,
    cutoff_margin_ms: u64,
    deadline_ms: u64,
    gateways: Vec<Endpoint>,
    #[serde(default)]
    backup_sentries: Vec<String>,
}

pub const SENTRY: u32 = 0;
pub const FAST: u32 = 1;
pub const RELIABLE: u32 = 2;
pub const PROPOSER: u32 = 3;

pub struct TxRouter {
    id: u32,
    primary: Node,
    backup: Vec<Node>,
    peers: HashMap<Address, Arc<Peer>>,
    schedule: Mutex<Option<Schedule>>,
    deadline: Duration,
    admissions: Arc<Admissions>,
    attempts: Arc<Semaphore>,
    stats: Mutex<Stats>,
}

enum Send {
    Sentry(Node),
    Gateway(Arc<Peer>, Target),
}
struct Plan {
    jobs: Vec<(usize, Send)>,
    fallback: &'static str,
    target: u64,
}

impl TxRouter {
    pub fn load(path: &Path, sentries: &HashMap<u32, Node>) -> Result<HashMap<u32, Arc<Self>>> {
        let config: Config = serde_json::from_slice(&fs::read(path)?)?;
        let id = reqwest::Identity::from_pem(&fs::read(config.client_pem)?)?;
        let mut routers = HashMap::new();
        let mut networks = HashSet::new();
        ensure!(
            (1..=64).contains(&config.chains.len()),
            "invalid routing chain count"
        );
        for c in config.chains {
            comet::network(&c.network)?;
            ensure!(
                networks.insert(c.network.clone()) && !routers.contains_key(&c.chain_id),
                "duplicate route network or chain"
            );
            let primary = sentries
                .get(&c.chain_id)
                .context("routing requires a primary sentry")?
                .clone();
            ensure!(
                (25..=1000).contains(&c.poll_ms)
                    && (2 * c.poll_ms..=5000).contains(&c.freshness_ms)
                    && (1000..=120000).contains(&c.max_block_age_ms)
                    && (1..=2000).contains(&c.cutoff_margin_ms)
                    && (50..=5000).contains(&c.deadline_ms),
                "invalid route timing"
            );
            ensure!(
                (1..=300).contains(&c.gateways.len()) && c.backup_sentries.len() <= 2,
                "invalid gateway or backup count"
            );
            let mut peers = HashMap::new();
            let mut urls = HashSet::from([primary.origin().clone()]);
            let deadline = Duration::from_millis(c.deadline_ms);
            for g in c.gateways {
                ensure!(
                    urls.insert(comet::endpoint(&g.origin)?),
                    "duplicate gateway"
                );
                let peer = Peer::new(g, &c.network, &id, deadline)?;
                ensure!(
                    peers.insert(peer.validator, peer).is_none(),
                    "duplicate validator"
                );
            }
            let mut backup = vec![];
            for url in c.backup_sentries {
                ensure!(
                    urls.insert(comet::endpoint(&url)?),
                    "duplicate backup endpoint"
                );
                backup.push(Node::new(&url)?);
            }
            let router = Arc::new(Self {
                id: c.chain_id,
                primary,
                peers,
                backup,
                deadline,
                schedule: Mutex::default(),
                stats: Mutex::default(),
                admissions: Admissions::new(64),
                attempts: Arc::new(Semaphore::new(320)),
            });
            let freshness = Duration::from_millis(c.freshness_ms);
            let observer = Observer {
                rpc: comet::Rpc::new(&c.comet, freshness)?,
                network: c.network,
                max_block_age_ms: c.max_block_age_ms,
                freshness,
                margin: c.cutoff_margin_ms,
            };
            let mut hints = match c.websocket {
                Some(url) => Some(crate::source::hints(
                    url,
                    serde_json::json!({
                        "jsonrpc":"2.0","id":1,"method":"subscribe","params":{"query":"tm.event='NewRound'"}
                    }),
                )?),
                None => None,
            };
            let weak = Arc::downgrade(&router);
            tokio::spawn(async move {
                let mut cursor = Cursor::default();
                let interval = Duration::from_millis(c.poll_ms);
                loop {
                    let result = timeout(freshness, observer.observe(&mut cursor)).await;
                    {
                        let Some(owner) = weak.upgrade() else {
                            return;
                        };
                        owner.refresh(result.ok().and_then(Result::ok));
                    }
                    match &mut hints {
                        Some(rx) => {
                            tokio::select! {
                                _=tokio::time::sleep(interval)=>{},
                                hint=rx.recv()=>if hint.is_none(){hints=None;},
                            }
                        }
                        None => tokio::time::sleep(interval).await,
                    }
                }
            });
            routers.insert(c.chain_id, router);
        }
        Ok(routers)
    }

    fn refresh(&self, result: Option<(Schedule, Option<bool>)>) {
        let schedule = result.map(|(s, _)| s);
        *self.schedule.lock().unwrap() = schedule;
        if let Some(s) = schedule {
            for target in std::iter::once(s.current).chain(s.future.into_iter().flatten()) {
                if let Some(p) = self.peers.get(&target.validator) {
                    p.warm(s.current.height - 1);
                }
            }
        }
        let mut stats = self.stats.lock().unwrap();
        stats.prune();
        if let Some((_, Some(hit))) = result {
            stats.checked += 1;
            stats.matched += u64::from(hit);
        }
        if schedule.is_none() {
            stats.observer_errors += 1;
        }
    }

    fn plan(&self, mode: u32) -> Result<Plan, Error> {
        let schedule = *self.schedule.lock().unwrap();
        let now = Instant::now();
        let [first, second] = schedule.map_or([None, None], |s| s.select(now));
        let mut jobs = Vec::with_capacity(5);
        let mut fallback = "";
        if mode != SENTRY {
            let primary = first.and_then(|t| self.peers.get(&t.validator).map(|p| (t, p)));
            if let Some((t, p)) = primary
                && p.usable(t)
            {
                jobs.push((1, Send::Gateway(p.clone(), t)));
            } else {
                fallback = match (first, primary) {
                    (None, _) => "no_schedule",
                    (_, None) => "not_enrolled",
                    _ => "not_ready",
                };
                let mut stats = self.stats.lock().unwrap();
                if mode == PROPOSER {
                    stats.no_route += 1;
                    return Err(Error::NoRoute);
                }
                stats.fallback += 1;
            }
            if mode == RELIABLE
                && let Some(t) = second
                && first.is_none_or(|p| p.validator != t.validator)
                && let Some(p) = self.peers.get(&t.validator)
                && p.usable(t)
            {
                jobs.push((2, Send::Gateway(p.clone(), t)));
            }
        }
        if mode != PROPOSER {
            jobs.push((0, Send::Sentry(self.primary.clone())));
        }
        if mode == RELIABLE {
            jobs.extend(self.backup.iter().cloned().map(|n| (3, Send::Sentry(n))));
        }
        Ok(Plan {
            jobs,
            fallback,
            target: first.map_or(0, |t| t.height),
        })
    }

    pub async fn broadcast(self: &Arc<Self>, mode: u32, bytes: Vec<u8>) -> Admission {
        if mode > PROPOSER || bytes.len() > 250_000 || rpc::signed(&bytes).is_err() {
            return Err(Error::NoRoute);
        }
        let hash = Sha256::digest(&bytes).into();
        let router = self.clone();
        self.admissions
            .run((mode, hash), async move {
                let plan = router.plan(mode)?;
                router.race(plan, mode, bytes, hash).await
            })
            .await
    }

    async fn race(
        self: Arc<Self>,
        plan: Plan,
        mode: u32,
        bytes: Vec<u8>,
        hash: [u8; 32],
    ) -> Admission {
        let start = Instant::now();
        let count = plan.jobs.len();
        let capacity = Arc::new(
            self.attempts
                .clone()
                .try_acquire_many_owned(count as u32)
                .map_err(|_| Error::Busy)?,
        );
        let (tx, mut rx) = mpsc::channel(count);
        self.stats
            .lock()
            .unwrap()
            .start(hash, mode as usize, plan.target);
        // Each job has a deadline and a permit independent of the caller.
        // Returning a fast sentry receipt must not cancel proposer delivery.
        for (path, job) in plan.jobs {
            let tx = tx.clone();
            let tx_bytes = bytes.clone();
            let router = self.clone();
            let slots = capacity.clone();
            tokio::spawn(async move {
                let result = timeout(router.deadline, async {
                    match job {
                        Send::Sentry(node) => node.broadcast(tx_bytes).await,
                        Send::Gateway(peer, target) => peer.deliver(target, tx_bytes, hash).await,
                    }
                })
                .await
                .ok()
                .and_then(Result::ok);
                {
                    let mut stats = router.stats.lock().unwrap();
                    stats.deliveries[path] += 1;
                    stats.check_us[path] += start.elapsed().as_micros() as u64;
                    stats.errors[path] += u64::from(result.is_none());
                    stats.accepts[path] += u64::from(result.as_ref().is_some_and(|r| r.code == 0));
                }
                let _ = tx.send((path, result)).await;
                drop(slots);
            });
        }
        drop(tx);
        let mut rejected = None;
        let mut answered = 0;
        while let Some((path, result)) = rx.recv().await {
            let Some(mut result) = result else {
                continue;
            };
            answered += 1;
            result.attempts = count as u32;
            result.elapsed_ms = start.elapsed().as_millis() as u32;
            result.fallback = plan.fallback.into();
            if result.code == 0 {
                result.accepted_by = stats::path(path).into();
                return Ok(result);
            }
            if rejected.is_none() || path == 0 {
                rejected = Some(result);
            }
        }
        // A timeout can conceal acceptance. Never report a final rejection
        // because a competing path happened to return a non-zero code.
        if answered != count {
            return Err(Error::Unknown);
        }
        rejected.ok_or(Error::Unknown)
    }

    pub fn matches(&self, frame: &BlockFrame) -> Vec<Observed> {
        self.stats.lock().unwrap().matches(frame)
    }
    pub fn commit(&self, results: Vec<Observed>) {
        self.stats.lock().unwrap().commit(results)
    }
    pub fn listen(&self, hash: &[u8; 32]) -> Option<watch::Receiver<Option<TxSummary>>> {
        self.stats.lock().unwrap().listen(hash)
    }

    pub fn report(&self, out: &mut String) {
        let schedule = *self.schedule.lock().unwrap();
        let now = Instant::now();
        let target = schedule.and_then(|s| s.select(now)[0]);
        let usable =
            target.is_some_and(|t| self.peers.get(&t.validator).is_some_and(|p| p.usable(t)));
        for (k, v) in [
            (
                "observer_ready",
                u64::from(schedule.is_some_and(|s| s.expires > now)),
            ),
            ("height", schedule.map_or(0, |s| s.current.height)),
            ("round", schedule.map_or(0, |s| s.current.round as u64)),
            ("target", target.map_or(0, |t| t.height)),
            ("gateway_ready", u64::from(usable)),
        ] {
            writeln!(out, "cosmos_edge_route_{k}{{chain=\"{}\"}} {v}", self.id).unwrap();
        }
        self.stats.lock().unwrap().report(self.id, out);
    }
}
