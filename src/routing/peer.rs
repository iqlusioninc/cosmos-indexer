//! Health-probed, allowlisted validator endpoints. URLs and TLS identities
//! are never accepted from a client, a chain event or a validator registry.
use super::{
    comet::{self, Address},
    gateway::Ready,
    observer::Target,
};
use crate::wire::{GatewayRequest, TxResult};
use anyhow::{Result, ensure};
use prost::Message;
use reqwest::{Certificate, Client, Identity};
use serde::Deserialize;
use std::{
    fs,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Endpoint {
    pub validator: String,
    pub origin: String,
    pub ca_pem: PathBuf,
}

#[derive(Default)]
struct Probe {
    checking: bool,
    last: Option<Instant>,
    live: Option<(Instant, u64)>,
}

pub(super) struct Peer {
    pub validator: Address,
    url: String,
    network: String,
    client: Client,
    health: Mutex<Probe>,
}

impl Peer {
    pub fn new(
        config: Endpoint,
        network: &str,
        id: &Identity,
        deadline: Duration,
    ) -> Result<Arc<Self>> {
        let origin = comet::endpoint(&config.origin)?;
        ensure!(origin.scheme() == "https", "gateway requires mTLS");
        let mut builder = comet::client(deadline)
            .identity(id.clone())
            .tls_built_in_root_certs(false)
            .min_tls_version(reqwest::tls::Version::TLS_1_3)
            .pool_idle_timeout(Duration::from_secs(45));
        let certs = Certificate::from_pem_bundle(&fs::read(config.ca_pem)?)?;
        ensure!(!certs.is_empty(), "gateway CA file is empty");
        for cert in certs {
            builder = builder.add_root_certificate(cert);
        }
        Ok(Arc::new(Self {
            validator: comet::address(&config.validator)?,
            url: origin.to_string(),
            network: network.into(),
            client: builder.build()?,
            health: Mutex::default(),
        }))
    }

    async fn status(&self) -> Result<u64> {
        let response = self
            .client
            .get(format!("{}v1/ready", self.url))
            .send()
            .await?;
        let r: Ready = serde_json::from_slice(&comet::read(response, 2048).await?)?;
        ensure!(
            r.network == self.network
                && comet::address(&r.validator)? == self.validator
                && r.height > 0
        );
        Ok(r.height)
    }

    pub fn warm(self: &Arc<Self>, tip: u64) {
        let mut h = self.health.lock().unwrap();
        let interval = if h.live.is_some_and(|(_, height)| height == tip) {
            1000
        } else {
            200
        };
        if h.checking
            || h.last
                .is_some_and(|t| t.elapsed() < Duration::from_millis(interval))
        {
            return;
        }
        h.checking = true;
        h.last = Some(Instant::now());
        let peer = self.clone();
        tokio::spawn(async move {
            let ok = peer.status().await.ok();
            let mut h = peer.health.lock().unwrap();
            h.live = ok.map(|height| (Instant::now(), height));
            h.checking = false;
        });
    }

    pub fn usable(&self, target: Target) -> bool {
        self.validator == target.validator
            && self.health.lock().unwrap().live.is_some_and(|(now, h)| {
                now.elapsed() < Duration::from_secs(3)
                    && target.height > h
                    && target.height - h <= 3
            })
    }

    pub async fn deliver(
        &self,
        target: Target,
        tx_bytes: Vec<u8>,
        digest: [u8; 32],
    ) -> Result<TxResult> {
        let r = GatewayRequest {
            network: self.network.clone(),
            validator: self.validator.to_vec(),
            height: target.height,
            round: target.round,
            tx_bytes,
        };
        let res = self
            .client
            .post(format!("{}v1/tx", self.url))
            .header("Content-Type", "application/x-protobuf")
            .body(r.encode_to_vec())
            .send()
            .await?;
        let result = TxResult::decode(comet::read(res, 4096).await?.as_slice())?;
        ensure!(
            result.tx_hash == digest
                && result.validator == target.validator
                && result.target_height == target.height
                && result.target_round == target.round,
            "mismatched validator receipt"
        );
        // Never reflect an arbitrary gateway payload into the public receipt.
        Ok(TxResult {
            code: result.code,
            tx_hash: digest.to_vec(),
            validator: target.validator.to_vec(),
            target_height: target.height,
            target_round: target.round,
            reused: result.reused,
            ..Default::default()
        })
    }
}
