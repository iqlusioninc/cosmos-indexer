//! A bounded in-memory table per chain. Never retains signed bytes after
//! delivery. A lost HTTP connection cannot cancel an in-flight admission.
use crate::wire::TxResult;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::sync::{Semaphore, watch};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Busy,
    NoRoute,
    Unknown,
}
pub type Admission = Result<TxResult, Error>;
type Key = (u32, [u8; 32]);
type Shared = watch::Receiver<Option<Admission>>;

struct Entry {
    result: Shared,
    expires: Option<Instant>,
}

pub struct Admissions {
    slots: Arc<Semaphore>,
    entries: Mutex<HashMap<Key, Entry>>,
}
impl Admissions {
    pub fn new(capacity: usize) -> Arc<Self> {
        Arc::new(Self {
            slots: Arc::new(Semaphore::new(capacity)),
            entries: Mutex::default(),
        })
    }

    pub async fn run(
        self: &Arc<Self>,
        key: Key,
        send: impl Future<Output = Admission> + Send + 'static,
    ) -> Admission {
        let (mut rx, reused) = {
            let mut entries = self.entries.lock().unwrap();
            let now = Instant::now();
            if let Some(entry) = entries.get(&key)
                && entry.expires.is_none_or(|end| end > now)
                && (entry.expires.is_some() || entry.result.has_changed().is_ok())
            {
                (entry.result.clone(), true)
            } else {
                let permit = self
                    .slots
                    .clone()
                    .try_acquire_owned()
                    .map_err(|_| Error::Busy)?;
                if entries.len() >= 4096 {
                    entries.retain(|_, e| match e.expires {
                        Some(t) => t > now,
                        None => e.result.has_changed().is_ok(),
                    });
                    if entries.len() >= 4096 {
                        return Err(Error::Busy);
                    }
                }
                let (tx, rx) = watch::channel(None);
                entries.insert(
                    key,
                    Entry {
                        result: rx.clone(),
                        expires: None,
                    },
                );
                let owner = self.clone();
                tokio::spawn(async move {
                    let result = send.await;
                    let mut table = owner.entries.lock().unwrap();
                    if result.as_ref().is_ok_and(|r| r.code == 0) {
                        if let Some(e) = table.get_mut(&key) {
                            e.expires = Some(Instant::now() + Duration::from_secs(15));
                        }
                    } else {
                        table.remove(&key);
                    }
                    tx.send_replace(Some(result));
                    drop(permit);
                });
                (rx, false)
            }
        };
        let mut result = rx
            .wait_for(Option::is_some)
            .await
            .map_err(|_| Error::Unknown)?
            .clone()
            .ok_or(Error::Unknown)??;
        result.reused |= reused;
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn coalesces_only_identical_policies_and_does_not_cache_failures() {
        let registry = Admissions::new(1);
        let owner = registry.clone();
        let (start, wait) = tokio::sync::oneshot::channel();
        let (finish, gate) = tokio::sync::oneshot::channel();
        let key = (3, [1; 32]);
        let first = tokio::spawn(async move {
            owner
                .run(key, async move {
                    start.send(()).unwrap();
                    gate.await.unwrap();
                    Ok(TxResult::default())
                })
                .await
        });
        wait.await.unwrap();
        first.abort();
        assert_eq!(
            registry.run((1, key.1), async { panic!() }).await,
            Err(Error::Busy)
        );
        finish.send(()).unwrap();
        assert!(registry.run(key, async { panic!() }).await.unwrap().reused);
        assert!(registry.run(key, async { panic!() }).await.unwrap().reused);
        let second = (2, key.1);
        assert_eq!(
            registry.run(second, async { Err(Error::Unknown) }).await,
            Err(Error::Unknown)
        );
        assert_eq!(
            registry
                .run(second, async {
                    Ok(TxResult {
                        code: 5,
                        ..Default::default()
                    })
                })
                .await
                .unwrap()
                .code,
            5
        );
        assert!(
            !registry
                .run(second, async { Ok(TxResult::default()) })
                .await
                .unwrap()
                .reused
        );
    }
}
