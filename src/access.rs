use super::*;
use axum::{extract::Request, middleware::Next, response::Response};
use cosmos_edge::routing::{self, TxRouter};
use cosmos_edge::rpc::{self, Node};
use hmac::{Hmac, Mac};
use sha2::Sha256;

#[derive(Default)]
pub struct Access {
    secret: Option<[u8; 32]>,
    nodes: HashMap<u32, Node>,
    pub routers: HashMap<u32, Arc<TxRouter>>,
    limits: Mutex<HashMap<(String, bool), Window>>,
}
struct Window {
    minute: i64,
    requests: usize,
}
#[derive(Clone, Copy)]
pub struct Expires(pub i64);

impl Access {
    pub fn load() -> Result<Self> {
        let mut out = Self::default();
        if let Some(file) = std::env::var_os("EDGE_TOKEN_KEY_FILE") {
            let mut key = [0; 32];
            hex::decode_to_slice(std::fs::read_to_string(file)?.trim(), &mut key)?;
            out.secret = Some(key);
        }
        if let Some(file) = std::env::var_os("EDGE_SENTRIES") {
            ensure!(
                out.secret.is_some(),
                "signed submissions require EDGE_TOKEN_KEY_FILE"
            );
            let data: HashMap<u32, String> = serde_json::from_slice(&std::fs::read(file)?)?;
            for (id, endpoint) in data {
                ensure!((1..=65535).contains(&id));
                out.nodes.insert(id, Node::new(&endpoint)?);
            }
        }
        if let Some(file) = std::env::var_os("EDGE_TX_ROUTES") {
            out.routers = TxRouter::load(Path::new(&file), &out.nodes)?;
        }
        Ok(out)
    }
    // The issuer signs v1.<scope>.<unix expiry>.<random 128-bit session>.
    // There are no wallet addresses in access tokens or metrics.
    fn check(&self, token: &str, relay: bool, now: i64) -> Result<Expires, Code> {
        let Some(key) = self.secret else {
            return if relay {
                Err(Code::NOT_FOUND)
            } else {
                Ok(Expires(i64::MAX))
            };
        };
        let denied = Code::UNAUTHORIZED;
        if token.len() > 160 {
            return Err(denied);
        }
        let (claims, signature) = token.rsplit_once('.').ok_or(denied)?;
        let mut mac =
            Hmac::<Sha256>::new_from_slice(&key).map_err(|_| Code::INTERNAL_SERVER_ERROR)?;
        mac.update(claims.as_bytes());
        mac.verify_slice(&hex::decode(signature).map_err(|_| denied)?)
            .map_err(|_| denied)?;
        let parts: Vec<_> = claims.split('.').collect();
        let ["v1", scope, exp, session] = parts.as_slice() else {
            return Err(denied);
        };
        let expiry = exp.parse::<i64>().map_err(|_| denied)?;
        if !matches!(*scope, "read" | "relay")
            || (relay && *scope != "relay")
            || session.len() != 32
            || !session.bytes().all(|b| b.is_ascii_hexdigit())
            || expiry <= now
            || expiry > now + 600
        {
            return Err(denied);
        }
        let minute = now / 60;
        let mut limits = self.limits.lock().unwrap();
        if limits.len() >= 200_000 {
            limits.retain(|_, v| v.minute == minute);
            if limits.len() >= 200_000 {
                return Err(Code::TOO_MANY_REQUESTS);
            }
        }
        let window = limits
            .entry((session.to_string(), relay))
            .or_insert(Window {
                minute,
                requests: 0,
            });
        if window.minute != minute {
            *window = Window {
                minute,
                requests: 0,
            };
        }
        if window.requests >= if relay { 20 } else { 300 } {
            return Err(Code::TOO_MANY_REQUESTS);
        }
        window.requests += 1;
        Ok(Expires(expiry))
    }
}

pub async fn authorize(
    State(app): State<App>,
    mut req: Request,
    next: Next,
) -> Result<Response, Code> {
    let relay = matches!(
        req.uri().path(),
        "/v1/simulate" | "/v1/broadcast" | "/v1/broadcast/direct" | "/v1/tx/stream"
    );
    let token = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer "))
        .unwrap_or("");
    let expires = app
        .options
        .access
        .check(token, relay, chrono::Utc::now().timestamp())?;
    req.extensions_mut().insert(expires);
    Ok(next.run(req).await)
}

pub async fn submit(
    State(app): State<App>,
    uri: axum::http::Uri,
    body: Bytes,
) -> Result<impl IntoResponse, Code> {
    if !app.feed.lock().unwrap().ready() {
        return Err(Code::SERVICE_UNAVAILABLE);
    }
    let request = TxRequest::decode(body).map_err(|_| Code::BAD_REQUEST)?;
    let node = app
        .options
        .access
        .nodes
        .get(&request.chain_id)
        .ok_or(Code::NOT_FOUND)?;
    if request.tx_bytes.is_empty() || request.tx_bytes.len() > 250_000 {
        return Err(Code::BAD_REQUEST);
    }
    let result = match uri.path() {
        "/v1/broadcast" | "/v1/broadcast/direct" => {
            let strict = uri.path() == "/v1/broadcast/direct";
            // A separate path prevents older edges from silently ignoring a
            // strict policy field and forwarding to the public sentry.
            if request.delivery > routing::PROPOSER
                || (request.delivery == routing::PROPOSER) != strict
            {
                return Err(Code::BAD_REQUEST);
            }
            rpc::signed(&request.tx_bytes).map_err(|_| Code::BAD_REQUEST)?;
            if let Some(router) = app.options.access.routers.get(&request.chain_id) {
                router
                    .broadcast(request.delivery, request.tx_bytes)
                    .await
                    .map_err(|e| match e {
                        routing::Error::NoRoute => Code::SERVICE_UNAVAILABLE,
                        routing::Error::Busy => Code::TOO_MANY_REQUESTS,
                        routing::Error::Unknown => Code::BAD_GATEWAY,
                    })?
            } else {
                if strict {
                    return Err(Code::SERVICE_UNAVAILABLE);
                }
                let mut r = node
                    .broadcast(request.tx_bytes)
                    .await
                    .map_err(|_| Code::BAD_GATEWAY)?;
                if r.code == 0 {
                    r.accepted_by = "sentry".into();
                }
                if request.delivery != routing::SENTRY {
                    r.fallback = "not_configured".into();
                }
                r.attempts = 1;
                r
            }
        }
        "/v1/simulate" if request.delivery == routing::SENTRY => node
            .simulate(request.tx_bytes)
            .await
            .map_err(|_| Code::BAD_GATEWAY)?,
        "/v1/simulate" => return Err(Code::BAD_REQUEST),
        _ => return Err(Code::NOT_FOUND),
    };
    Ok((
        [
            (header::CONTENT_TYPE, "application/x-protobuf"),
            (header::CACHE_CONTROL, "private, no-store"),
        ],
        result.encode_to_vec(),
    ))
}

pub async fn receipt(
    State(app): State<App>,
    axum::Extension(expiry): axum::Extension<Expires>,
    body: Bytes,
) -> Result<impl IntoResponse, Code> {
    use base64::{Engine, engine::general_purpose::STANDARD};
    static SLOTS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(4096);
    if !app.feed.lock().unwrap().ready() {
        return Err(Code::SERVICE_UNAVAILABLE);
    }
    let q = TxWatchRequest::decode(body).map_err(|_| Code::BAD_REQUEST)?;
    let hash: [u8; 32] = q.tx_hash.try_into().map_err(|_| Code::BAD_REQUEST)?;
    let mut rx = app
        .options
        .access
        .routers
        .get(&q.chain_id)
        .and_then(|r| r.listen(&hash))
        .ok_or(Code::NOT_FOUND)?;
    let slot = SLOTS.try_acquire().map_err(|_| Code::TOO_MANY_REQUESTS)?;
    let events = async_stream::stream! {
        let _slot=slot;
        loop{
            if chrono::Utc::now().timestamp()>=expiry.0 || !app.feed.lock().unwrap().ready(){break;}
            let current=rx.borrow_and_update().clone();
            if let Some(tx)=current {
                yield Ok::<_,std::convert::Infallible>(Event::default().event("included").data(STANDARD.encode(tx.encode_to_vec())));
                break;
            }
            match tokio::time::timeout(Duration::from_secs(2),rx.changed()).await {
                Ok(Ok(()))=>{},
                Ok(Err(_))=>break,
                Err(_) if app.feed.lock().unwrap().ready() && chrono::Utc::now().timestamp()<expiry.0=>{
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

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn expiry_scope_signature_and_budget() {
        let access = Access {
            secret: Some([1; 32]),
            ..Default::default()
        };
        let token = |scope: &str| {
            let claims = format!("v1.{scope}.1020.{}", hex::encode([3; 16]));
            let mut mac = Hmac::<Sha256>::new_from_slice(&[1; 32]).unwrap();
            mac.update(claims.as_bytes());
            format!("{}.{}", claims, hex::encode(mac.finalize().into_bytes()))
        };
        assert!(access.check(&token("read"), false, 1000).is_ok());
        assert!(access.check(&token("read"), true, 1000).is_err());
        assert!(access.check(&token("relay"), true, 1020).is_err());
        assert!(
            access
                .check(&token("read").replace("read", "relay"), true, 1000)
                .is_err()
        );
        assert!(Access::default().check("", true, 1000).is_err());
        for _ in 0..20 {
            assert!(access.check(&token("relay"), true, 1000).is_ok());
        }
        assert_eq!(
            access.check(&token("relay"), true, 1000).err(),
            Some(Code::TOO_MANY_REQUESTS)
        );
    }
}
