//! Restricted, bounded CometBFT RPC. These URLs come exclusively from the
//! operator. Signed bytes travel in POST bodies; never in queries or traces.
use anyhow::{Context, Result, ensure};
use reqwest::{Client, Response, redirect::Policy};
use serde_json::{Value, json};
use std::time::Duration;

pub type Address = [u8; 20];

pub fn address(s: &str) -> Result<Address> {
    let mut out = [0; 20];
    hex::decode_to_slice(s, &mut out)?;
    Ok(out)
}

pub fn integer(v: &Value) -> Result<i64> {
    match v.as_str() {
        Some(s) => Ok(s.parse()?),
        None => v.as_i64().context("expected integer"),
    }
}

pub fn number(v: &Value) -> Result<u64> {
    Ok(integer(v)?.try_into()?)
}

pub fn network(s: &str) -> Result<()> {
    ensure!(
        !s.is_empty()
            && s.len() <= 64
            && s.bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b)),
        "invalid network"
    );
    Ok(())
}

pub fn endpoint(s: &str) -> Result<reqwest::Url> {
    let url = crate::rpc::checked_url(s)?;
    ensure!(
        matches!(url.scheme(), "https" | "http") && url.path() == "/" && url.query().is_none(),
        "expected HTTPS or loopback origin"
    );
    Ok(url)
}

pub fn client(duration: Duration) -> reqwest::ClientBuilder {
    Client::builder()
        .timeout(duration)
        .redirect(Policy::none())
        .retry(reqwest::retry::never())
        .no_proxy()
        .tcp_nodelay(true)
}

pub async fn read(mut res: Response, max: usize) -> Result<Vec<u8>> {
    ensure!(
        res.status() == reqwest::StatusCode::OK,
        "upstream refused request"
    );
    ensure!(
        res.content_length().unwrap_or_default() <= max as u64,
        "body too large"
    );
    let mut out = Vec::new();
    while let Some(chunk) = res.chunk().await? {
        ensure!(out.len() + chunk.len() <= max, "body too large");
        out.extend_from_slice(&chunk);
    }
    Ok(out)
}

#[derive(Clone)]
pub struct Rpc {
    url: reqwest::Url,
    client: Client,
}

impl Rpc {
    pub fn new(url: &str, timeout: Duration) -> Result<Self> {
        Ok(Self {
            url: endpoint(url)?,
            client: client(timeout).build()?,
        })
    }
    pub async fn call(&self, method: &'static str, params: Value, max: usize) -> Result<Value> {
        let res = self
            .client
            .post(self.url.clone())
            .json(&json!({"jsonrpc":"2.0","id":1,"method":method,"params":params}))
            .send()
            .await?;
        let mut v: Value = serde_json::from_slice(&read(res, max).await?)?;
        ensure!(
            v["id"] == 1 && v["error"].is_null() && v["result"].is_object(),
            "Comet RPC {method} failed"
        );
        Ok(v["result"].take())
    }

    pub async fn status(&self, network: &str, max_age_ms: u64) -> Result<(u64, Value)> {
        let status = self.call("status", json!({}), 65536).await?;
        ensure!(
            status["node_info"]["network"] == network
                && status["sync_info"]["catching_up"] == false,
            "wrong or syncing network"
        );
        let info = &status["sync_info"];
        let height = number(&info["latest_block_height"])?;
        let time = timestamp(&info["latest_block_time"])?;
        let age = chrono::Utc::now().timestamp_millis().saturating_sub(time);
        ensure!(
            height > 0 && (-2000..=max_age_ms as i64).contains(&age),
            "stale network"
        );
        Ok((height, status))
    }
}

pub fn timestamp(v: &Value) -> Result<i64> {
    Ok(
        chrono::DateTime::parse_from_rfc3339(v.as_str().context("missing timestamp")?)?
            .timestamp_millis(),
    )
}
