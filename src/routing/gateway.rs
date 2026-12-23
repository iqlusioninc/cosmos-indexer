//! Validator-operated mTLS service. Only the configured local Comet node
//! receives transactions. No signing, keyring, forwarding URL or peer API.
use super::{
    admission::{Admissions, Error},
    comet::{self, Address, Rpc},
};
use crate::{
    rpc,
    wire::{GatewayRequest, TxResult},
};
use anyhow::{Context, Result, ensure};
use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, State},
    http::{StatusCode, header},
    response::IntoResponse,
    routing::{get, post},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use hyper_util::{
    rt::{TokioExecutor, TokioIo},
    server::conn::auto,
    service::TowerToHyperService,
};
use prost::Message;
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{
    fs,
    net::SocketAddr,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::{net::TcpListener, sync::Semaphore, time::timeout};
use tokio_rustls::{
    TlsAcceptor,
    rustls::{RootCertStore, ServerConfig, server::WebPkiClientVerifier},
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    listen: SocketAddr,
    network: String,
    validator: String,
    comet: String,
    client_ca_pem: PathBuf,
    server_pem: PathBuf,
    requests_per_second: u32,
    max_block_age_ms: u64,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Ready {
    pub network: String,
    pub validator: String,
    pub height: u64,
}

struct Gateway {
    config: Config,
    validator: Address,
    rpc: Rpc,
    budget: Mutex<(Instant, u32)>,
    probes: Mutex<(Instant, u32)>,
    admissions: Arc<Admissions>,
}

impl Gateway {
    fn permit(window: &Mutex<(Instant, u32)>, limit: u32) -> bool {
        let mut budget = window.lock().unwrap();
        if budget.0.elapsed() >= Duration::from_secs(1) {
            *budget = (Instant::now(), 0);
        }
        if budget.1 >= limit {
            return false;
        }
        budget.1 += 1;
        true
    }
    async fn tip(&self) -> Result<u64> {
        let (tip, status) = self
            .rpc
            .status(&self.config.network, self.config.max_block_age_ms)
            .await?;
        let info = &status["validator_info"];
        ensure!(
            comet::address(info["address"].as_str().context("expected validator")?)?
                == self.validator
                && comet::number(&info["voting_power"])? > 0,
            "expected active local validator"
        );
        Ok(tip)
    }

    async fn deliver(&self, r: GatewayRequest, digest: [u8; 32]) -> Result<TxResult> {
        let tip = self.tip().await?;
        // Allow the second target in a redundant submission and small tip
        // skew. Never pass a transaction to a validator after its target.
        ensure!(
            r.height > tip && r.height - tip <= 3,
            "missed or invalid height"
        );
        let v = self
            .rpc
            .call(
                "broadcast_tx_sync",
                json!({"tx":STANDARD.encode(&r.tx_bytes)}),
                256 * 1024,
            )
            .await?;
        ensure!(
            hex::decode(v["hash"].as_str().context("missing transaction hash")?)? == digest,
            "hash mismatch"
        );
        let code = u32::try_from(comet::number(&v["code"])?)?;
        Ok(TxResult {
            code,
            tx_hash: digest.to_vec(),
            validator: self.validator.to_vec(),
            target_height: r.height,
            target_round: r.round,
            ..Default::default()
        })
    }
}

async fn ready(State(g): State<Arc<Gateway>>) -> Result<Json<Ready>, StatusCode> {
    if !Gateway::permit(&g.probes, 128) {
        return Err(StatusCode::TOO_MANY_REQUESTS);
    }
    let height = g.tip().await.map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    Ok(Json(Ready {
        network: g.config.network.clone(),
        validator: hex::encode_upper(g.validator),
        height,
    }))
}

async fn submit(
    State(g): State<Arc<Gateway>>,
    raw: Bytes,
) -> Result<impl IntoResponse, StatusCode> {
    if !Gateway::permit(&g.budget, g.config.requests_per_second) {
        return Err(StatusCode::TOO_MANY_REQUESTS);
    }
    let request = GatewayRequest::decode(raw).map_err(|_| StatusCode::BAD_REQUEST)?;
    if request.network != g.config.network
        || request.validator != g.validator
        || request.height == 0
        || request.tx_bytes.len() > 250_000
        || rpc::signed(&request.tx_bytes).is_err()
    {
        return Err(StatusCode::BAD_REQUEST);
    }
    let digest = Sha256::digest(&request.tx_bytes).into();
    let admissions = g.admissions.clone();
    let result = admissions
        .run((0, digest), async move {
            g.deliver(request, digest).await.map_err(|_| Error::Unknown)
        })
        .await
        .map_err(|error| {
            if error == Error::Busy {
                StatusCode::TOO_MANY_REQUESTS
            } else {
                StatusCode::BAD_GATEWAY
            }
        })?;
    Ok((
        [
            (header::CONTENT_TYPE, "application/x-protobuf"),
            (header::CACHE_CONTROL, "no-store"),
        ],
        result.encode_to_vec(),
    ))
}

fn identity(config: &Config) -> Result<TlsAcceptor> {
    let pem = fs::read(&config.server_pem)?;
    let ca = fs::read(&config.client_ca_pem)?;
    let mut roots = RootCertStore::empty();
    for cert in rustls_pemfile::certs(&mut ca.as_slice()) {
        roots.add(cert?)?;
    }
    // Match the provider already linked by tonic and reqwest in this workspace.
    #[allow(
        deprecated,
        reason = "rustls 0.23 deprecates ring for lack of hybrid key exchange"
    )]
    let provider = Arc::new(tokio_rustls::rustls::crypto::ring::default_provider());
    let verifier =
        WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider.clone()).build()?;
    let certs = rustls_pemfile::certs(&mut pem.as_slice()).collect::<std::io::Result<Vec<_>>>()?;
    let key = rustls_pemfile::private_key(&mut pem.as_slice())?
        .context("server PEM needs a private key")?;
    let mut server = ServerConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&tokio_rustls::rustls::version::TLS13])?
        .with_client_cert_verifier(verifier)
        .with_single_cert(certs, key)?;
    server.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    Ok(TlsAcceptor::from(Arc::new(server)))
}

fn prepare(config: Config) -> Result<(Arc<Gateway>, TlsAcceptor)> {
    let comet = comet::endpoint(&config.comet)?;
    ensure!(
        matches!(comet.host_str(), Some("127.0.0.1" | "[::1]")),
        "gateway requires a loopback validator"
    );
    ensure!(
        config.listen.ip().is_loopback() && config.listen.port() != 0,
        "use a loopback listener behind a private tunnel"
    );
    ensure!(
        (1..=10000).contains(&config.requests_per_second)
            && (1000..=120000).contains(&config.max_block_age_ms),
        "invalid admission limits"
    );
    comet::network(&config.network)?;
    let validator = comet::address(&config.validator)?;
    let rpc = Rpc::new(&config.comet, Duration::from_millis(1500))?;
    let tls = identity(&config)?;
    let gateway = Arc::new(Gateway {
        config,
        rpc,
        validator,
        budget: Mutex::new((Instant::now(), 0)),
        probes: Mutex::new((Instant::now(), 0)),
        admissions: Admissions::new(64),
    });
    Ok((gateway, tls))
}

/// Read-only startup check for the gateway identity and local RPC. Never
/// binds a port, opens a keyring or submits a transaction.
pub async fn check(config: Config) -> Result<u64> {
    let (gateway, _) = prepare(config)?;
    gateway.tip().await
}

pub async fn serve(config: Config) -> Result<()> {
    let (gateway, tls) = prepare(config)?;
    let socket = TcpListener::bind(gateway.config.listen).await?;
    let app = Router::new()
        .route("/v1/ready", get(ready))
        .route("/v1/tx", post(submit))
        .layer(DefaultBodyLimit::max(256 * 1024))
        .with_state(gateway);
    let slots = Arc::new(Semaphore::new(128));
    loop {
        let (stream, _) = socket.accept().await?;
        let Ok(slot) = slots.clone().try_acquire_owned() else {
            continue;
        };
        let tls = tls.clone();
        let service = TowerToHyperService::new(app.clone());
        tokio::spawn(async move {
            let _slot = slot;
            let _ = stream.set_nodelay(true);
            let Ok(Ok(channel)) = timeout(Duration::from_secs(3), tls.accept(stream)).await else {
                return;
            };
            let mut server = auto::Builder::new(TokioExecutor::new());
            server.http2().max_concurrent_streams(32);
            // Periodically reauthenticate pooled connections.
            let _ = timeout(
                Duration::from_secs(600),
                server.serve_connection(TokioIo::new(channel), service),
            )
            .await;
        });
    }
}
