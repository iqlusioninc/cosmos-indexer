//! Replica-local, bounded observation of submitted hashes. Never put a
//! transaction hash, validator endpoint or wallet key in metric labels.
use crate::wire::{BlockFrame, TxSummary};
use std::{
    collections::HashMap,
    fmt::Write,
    time::{Duration, Instant},
};
use tokio::sync::watch;

const TTL: Duration = Duration::from_secs(120);
const METHODS: [&str; 4] = ["sentry", "fast", "reliable", "proposer"];
const PATHS: [&str; 4] = ["sentry", "proposer", "following", "backup"];

struct Record {
    started: Instant,
    method: usize,
    target: u64,
    result: watch::Sender<Option<TxSummary>>,
}

#[derive(Default)]
pub(super) struct Stats {
    pending: HashMap<[u8; 32], Record>,
    pruned: Option<Instant>,
    pub observer_errors: u64,
    pub checked: u64,
    pub matched: u64,
    pub fallback: u64,
    pub no_route: u64,
    pub dropped: u64,
    pub deliveries: [u64; 4],
    pub accepts: [u64; 4],
    pub errors: [u64; 4],
    pub check_us: [u64; 4],
    sent: [u64; 4],
    included: [u64; 4],
    succeeded: [u64; 4],
    target_hits: [u64; 4],
    observed_us: [u64; 4],
}

pub type Observed = ([u8; 32], TxSummary);

impl Stats {
    pub fn start(&mut self, hash: [u8; 32], method: usize, target: u64) {
        if self.pending.contains_key(&hash) {
            return;
        }
        if self.pending.len() >= 8192 {
            self.dropped += 1;
            return;
        }
        self.sent[method] += 1;
        self.pending.insert(
            hash,
            Record {
                started: Instant::now(),
                method,
                target,
                result: watch::channel(None).0,
            },
        );
    }
    pub fn prune(&mut self) {
        if self
            .pruned
            .is_none_or(|p| p.elapsed() >= Duration::from_secs(1))
        {
            self.pending.retain(|_, r| r.started.elapsed() < TTL);
            self.pruned = Some(Instant::now());
        }
    }
    pub fn listen(&self, hash: &[u8; 32]) -> Option<watch::Receiver<Option<TxSummary>>> {
        self.pending
            .get(hash)
            .filter(|r| r.started.elapsed() < TTL)
            .map(|r| r.result.subscribe())
    }
    pub fn matches(&self, frame: &BlockFrame) -> Vec<Observed> {
        if self.pending.is_empty() {
            return vec![];
        }
        frame
            .changes
            .iter()
            .flat_map(|d| &d.transactions)
            .filter_map(|tx| {
                let key: [u8; 32] = tx.tx_hash.as_slice().try_into().ok()?;
                (tx.chain_id == frame.chain_id
                    && tx.height == frame.height
                    && self.pending.contains_key(&key))
                .then(|| (key, tx.clone()))
            })
            .collect()
    }
    pub fn commit(&mut self, observed: Vec<Observed>) {
        for (key, tx) in observed {
            let Some(r) = self.pending.get(&key) else {
                continue;
            };
            if r.result.borrow().is_some() || r.started.elapsed() >= TTL {
                continue;
            }
            let i = r.method;
            self.included[i] += 1;
            self.succeeded[i] += u64::from(tx.code == 0);
            self.target_hits[i] += u64::from(tx.height == r.target);
            self.observed_us[i] += r.started.elapsed().as_micros() as u64;
            r.result.send_replace(Some(tx));
        }
    }
    pub fn report(&self, id: u32, out: &mut String) {
        for (k, n) in [
            ("observer_errors", self.observer_errors),
            ("predictions_checked", self.checked),
            ("predictions_matched", self.matched),
            ("sentry_fallbacks", self.fallback),
            ("no_route", self.no_route),
            ("untracked", self.dropped),
        ] {
            writeln!(out, "cosmos_edge_route_{k}_total{{chain=\"{id}\"}} {n}").unwrap();
        }
        for (label, names, counters) in [
            (
                "path",
                PATHS,
                [
                    ("attempts", self.deliveries),
                    ("accepted", self.accepts),
                    ("transport_errors", self.errors),
                    ("check_microseconds", self.check_us),
                ]
                .as_slice(),
            ),
            (
                "mode",
                METHODS,
                [
                    ("submitted", self.sent),
                    ("observed", self.included),
                    ("executed", self.succeeded),
                    ("target_hits", self.target_hits),
                    ("observed_microseconds", self.observed_us),
                ]
                .as_slice(),
            ),
        ] {
            for (k, items) in counters {
                for (name, n) in names.iter().zip(items) {
                    writeln!(
                        out,
                        "cosmos_edge_route_{k}_total{{chain=\"{id}\",{label}=\"{name}\"}} {n}"
                    )
                    .unwrap();
                }
            }
        }
    }
}
pub(super) fn path(index: usize) -> &'static str {
    PATHS[index]
}
