//! Live subscriptions coalesce invalidations. The HTTP watermark, not the last
//! SSE event, is the cursor for the next sync.
use super::*;
use std::collections::BTreeSet;

#[derive(Clone, Copy)]
pub(super) struct Notice {
    sequence: u64,
    // A later balance change may replace an unread staking notification.
    // Remember the last change that could have altered the watched set.
    staking_sequence: u64,
}

#[derive(Default)]
pub struct Feed {
    pub started: metrics::Started,
    pub frame_bytes: u64,
    pub summaries: u64,
    pub sync_bytes: u64,
    pub tip: Option<(u64, Instant)>,
    pub applied: u64,
    pub(super) listeners: HashMap<Vec<u8>, HashMap<u64, watch::Sender<Notice>>>,
    pub stream_rescans: u64,
    pub active: usize,
    pub next: u64,
    pub syncs: u64,
    pub sync_time: metrics::Histogram,
    pub commit_time: metrics::Histogram,
    pub source_time: metrics::Histogram,
    pub skew: u64,
    pub unchanged: u64,
    pub commits: u64,
    pub startup_batches: u64,
    pub startup_frames: u64,
    pub startup_us: u64,
    pub commit_us: u64,
    pub last_commit_ms: i64,
    pub required: HashMap<u32, u64>,
    pub max_age_ms: u64,
}

impl Feed {
    pub fn ready(&self) -> bool {
        let now = chrono::Utc::now().timestamp_millis() as u64;
        self.tip.is_some_and(|(n, t)| {
            t.elapsed() < Duration::from_secs(5) && n >= self.applied && n - self.applied < 15
        }) && self
            .required
            .values()
            .all(|ts| *ts != 0 && now.saturating_sub(*ts) < self.max_age_ms && *ts <= now + 5000)
    }

    pub fn notify(&mut self, changes: state::Changes, seq: u64) {
        self.applied = seq;
        if let Some((tip, _)) = &mut self.tip {
            *tip = (*tip).max(seq);
        }
        let send = |key: &[u8], listeners: &HashMap<u64, watch::Sender<Notice>>| {
            let staking = changes.staking.contains(key);
            for sender in listeners.values() {
                sender.send_if_modified(|notice| {
                    if notice.sequence == seq && (!staking || notice.staking_sequence == seq) {
                        return false;
                    }
                    notice.sequence = seq;
                    if staking {
                        notice.staking_sequence = seq;
                    }
                    true
                });
            }
        };
        if changes.broadcast {
            for (key, group) in &self.listeners {
                send(key, group);
            }
        } else {
            for key in changes.keys {
                if let Some(group) = self.listeners.get(&key) {
                    send(&key, group);
                }
            }
        }
    }
}

struct Subscription {
    app: App,
    id: u64,
    interests: BTreeSet<Vec<u8>>,
    addr_keys: Vec<Vec<u8>>,
    authority: bool,
    sender: watch::Sender<Notice>,
    rx: watch::Receiver<Notice>,
}

fn unlink(f: &mut Feed, k: &[u8], id: u64) {
    if let Some(group) = f.listeners.get_mut(k) {
        group.remove(&id);
        if group.is_empty() {
            f.listeners.remove(k);
        }
    }
}

impl Subscription {
    fn new(app: App, q: SyncRequest) -> Result<Self, Code> {
        let mut f = app.feed.lock().unwrap();
        if !f.ready() || q.known_global_seq > f.applied {
            return Err(Code::SERVICE_UNAVAILABLE);
        }
        if f.active >= app.options.stream_limit {
            return Err(Code::TOO_MANY_REQUESTS);
        }
        f.active += 1;
        f.next += 1;
        let id = f.next;
        let (sender, rx) = watch::channel(Notice {
            sequence: f.applied,
            staking_sequence: 0,
        });
        drop(f);
        Ok(Self {
            app,
            id,
            interests: Default::default(),
            addr_keys: q.addr_keys,
            authority: q.include_authority,
            sender,
            rx,
        })
    }

    async fn refresh(&mut self) -> Result<u64, Code> {
        // The DB read is outside the listener lock. Retry if the indexer
        // notified subscribers between opening the read view and registering.
        for _ in 0..8 {
            let db = self.app.db.clone();
            let keys = self.addr_keys.clone();
            let (seq, mut next) =
                tokio::task::spawn_blocking(move || state::watch_keys(&db, &keys))
                    .await
                    .map_err(|_| Code::INTERNAL_SERVER_ERROR)?
                    .map_err(|_| Code::SERVICE_UNAVAILABLE)?;
            if self.authority {
                state::authority::subscribe(&mut next, &self.addr_keys);
            }
            let mut f = self.app.feed.lock().unwrap();
            if !f.ready() {
                return Err(Code::SERVICE_UNAVAILABLE);
            }
            if f.applied > seq {
                continue;
            }
            if !self.interests.is_empty() {
                f.stream_rescans += 1;
            }
            for key in self.interests.difference(&next) {
                unlink(&mut f, key, self.id);
            }
            for key in next.difference(&self.interests) {
                f.listeners
                    .entry(key.clone())
                    .or_default()
                    .insert(self.id, self.sender.clone());
            }
            self.interests = next;
            return Ok(f.applied);
        }
        Err(Code::SERVICE_UNAVAILABLE)
    }

    fn next_notice(&mut self) -> Option<Notice> {
        // A broadcast can touch several keys on this subscription, including
        // a late staking key. Take the complete notice after notify releases
        // the feed lock, so we can't consume half of an update.
        let f = self.app.feed.lock().unwrap();
        if !f.ready() {
            return None;
        }
        Some(*self.rx.borrow_and_update())
    }
}
impl Drop for Subscription {
    fn drop(&mut self) {
        let mut f = self.app.feed.lock().unwrap();
        for key in &self.interests {
            unlink(&mut f, key, self.id);
        }
        f.active -= 1;
    }
}

pub async fn stream(
    State(a): State<App>,
    axum::Extension(expiry): axum::Extension<access::Expires>,
    body: Bytes,
) -> Result<impl IntoResponse, Code> {
    let q = query(body)?;
    let mut last = q.known_global_seq;
    let mut sub = Subscription::new(a, q)?;
    let mut current = sub.refresh().await?;
    let events = async_stream::stream! {
        loop {
            if chrono::Utc::now().timestamp()>=expiry.0{break;}
            if current>last {
                last=current;
                yield Ok::<_,std::convert::Infallible>(Event::default().event("sync").data(last.to_string()));
            }
            match tokio::time::timeout(Duration::from_secs(2),sub.rx.changed()).await{
                Ok(Ok(()))=>{
                    let Some(notice)=sub.next_notice() else {break};
                    if notice.staking_sequence>current {
                        let Ok(next)=sub.refresh().await else {break};
                        current=next;
                    } else {
                        // A validator-rate or balance change cannot introduce a
                        // new validator. No read transaction per subscriber.
                        current=current.max(notice.sequence);
                    }
                }
                // Send a heartbeat only after a fresh feed check. A half-open
                // connection must become visible to clients before LB drain.
                Err(_) if sub.app.feed.lock().unwrap().ready() && chrono::Utc::now().timestamp()<expiry.0=>{
                    yield Ok(Event::default().comment("ok"));
                }
                _=>break,
            }
        }
    };
    Ok((
        [
            (header::CACHE_CONTROL, "private, no-store"),
            (header::HeaderName::from_static("x-accel-buffering"), "no"),
        ],
        Sse::new(events),
    ))
}

#[tokio::test]
async fn authority_expiry_only_notifies_both_opted_in_accounts() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let app = App {
        db: Arc::new(Db::open(temp.path())?),
        options: Default::default(),
        feed: Default::default(),
    };
    let frame = |seq| BlockFrame {
        global_seq: seq,
        chain_id: 1,
        height: seq,
        time_ms: seq * 1000,
        authority: vec![Authority {
            chains: vec![AuthorityCoverage {
                chain_id: 1,
                network: "example".into(),
                hrp: "cosmos".into(),
                coin_type: 118,
                height: seq,
                time_ms: seq * 1000,
                modules: vec!["authz".into()],
                ..Default::default()
            }],
            ..Default::default()
        }],
        ..Default::default()
    };
    let mut first = frame(1);
    let label =
        |byte| bech32::encode::<bech32::Bech32>(bech32::Hrp::parse("cosmos").unwrap(), &[byte; 20]);
    first.authority[0].granted.push(Permission {
        chain_id: 1,
        height: 1,
        kind: "authz".into(),
        message_type: "/cosmos.gov.v1.MsgVote".into(),
        authorization_type: "/cosmos.authz.v1beta1.GenericAuthorization".into(),
        granter: label(1)?,
        grantee: label(2)?,
        expires_ms: 2000,
        ..Default::default()
    });
    commit_frame(&app, first, 0)?;
    app.feed.lock().unwrap().tip = Some((1, Instant::now()));
    let mut subscriptions = Vec::new();
    for (byte, include) in [(1, true), (2, true), (1, false), (3, true)] {
        let q = SyncRequest {
            addr_keys: vec![state::address(118, &[byte; 20])?],
            known_global_seq: 1,
            include_authority: include,
            ..Default::default()
        };
        let mut sub = Subscription::new(app.clone(), q).unwrap();
        assert_eq!(sub.refresh().await.unwrap(), 1);
        subscriptions.push(sub);
    }
    commit_frame(&app, frame(2), 0)?;
    for (i, sub) in subscriptions.iter_mut().enumerate() {
        assert_eq!(sub.rx.has_changed()?, i < 2);
        if i < 2 {
            assert_eq!(sub.next_notice().unwrap().sequence, 2);
        }
    }
    drop(subscriptions);
    assert!(app.feed.lock().unwrap().listeners.is_empty());
    Ok(())
}
