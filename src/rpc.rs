//! Small subset of upstream Cosmos SDK gRPC. All channels are selected at
//! process startup. Client request bodies can never set a URL or RPC method.
use crate::{origin::project::Coin, wire::TxResult};
use anyhow::{Context, Result, ensure};
use prost::Message;
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tonic::{
    Request,
    codec::ProstCodec,
    transport::{Channel, ClientTlsConfig, Endpoint},
};

pub fn checked_url(url: &str) -> Result<reqwest::Url> {
    let u = reqwest::Url::parse(url)?;
    ensure!(
        u.username().is_empty() && u.password().is_none() && u.fragment().is_none(),
        "URL credentials and fragments not supported"
    );
    ensure!(
        matches!(u.scheme(), "https" | "wss")
            || (matches!(u.scheme(), "http" | "ws")
                && matches!(u.host_str(), Some("127.0.0.1" | "[::1]"))),
        "use TLS or loopback"
    );
    Ok(u)
}

pub fn http() -> Result<reqwest::Client> {
    Ok(reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .redirect(reqwest::redirect::Policy::none())
        .build()?)
}

#[derive(Clone)]
pub struct Node {
    channel: Channel,
    origin: Arc<reqwest::Url>,
}
impl Node {
    pub fn new(url: &str) -> Result<Self> {
        let u = checked_url(url)?;
        ensure!(matches!(u.scheme(), "http" | "https") && u.path() == "/" && u.query().is_none());
        let mut endpoint = Endpoint::from_shared(url.to_owned())?
            .connect_timeout(Duration::from_secs(3))
            .timeout(Duration::from_secs(5))
            .http2_keep_alive_interval(Duration::from_secs(30))
            .keep_alive_while_idle(true);
        if u.scheme() == "https" {
            endpoint = endpoint.tls_config(ClientTlsConfig::new().with_native_roots())?;
        }
        Ok(Self {
            channel: endpoint.connect_lazy(),
            origin: Arc::new(u),
        })
    }

    pub(crate) fn origin(&self) -> &reqwest::Url {
        &self.origin
    }

    async fn unary<A, B>(&self, path: &'static str, req: A, height: Option<u64>) -> Result<B>
    where
        A: Message + Default + 'static,
        B: Message + Default + 'static,
    {
        let mut client = tonic::client::Grpc::new(self.channel.clone());
        client.ready().await?;
        let mut request = Request::new(req);
        if let Some(height) = height {
            ensure!(height > 0);
            request
                .metadata_mut()
                .insert("x-cosmos-block-height", height.to_string().parse()?);
        }
        let response = client
            .unary(
                request,
                axum::http::uri::PathAndQuery::from_static(path),
                ProstCodec::<A, B>::default(),
            )
            .await?;
        if let Some(height) = height {
            let actual = response
                .metadata()
                .get("x-cosmos-block-height")
                .context("node omitted query height")?
                .to_str()?
                .parse::<u64>()?;
            ensure!(height == actual, "node returned another height");
        }
        Ok(response.into_inner())
    }

    pub async fn all_balances(
        &self,
        address: String,
        height: u64,
    ) -> Result<BTreeMap<String, String>> {
        let mut out = BTreeMap::new();
        let mut key = vec![];
        for _ in 0..256 {
            let request = AllBalances {
                address: address.clone(),
                pagination: Some(Page {
                    key: key.clone(),
                    limit: 500,
                }),
            };
            let result: BalancePage = self
                .unary(
                    "/cosmos.bank.v1beta1.Query/AllBalances",
                    request,
                    Some(height),
                )
                .await?;
            for coin in result.balances {
                ensure!(
                    out.insert(coin.denom, coin.amount).is_none(),
                    "overlapping bank pages"
                );
            }
            let next = result.pagination.unwrap_or_default().next;
            if next.is_empty() {
                return Ok(out);
            }
            ensure!(next != key, "repeated cursor");
            key = next;
        }
        anyhow::bail!("bank pagination exceeded limit")
    }

    pub async fn cw20(&self, contract: String, owner: String, height: u64) -> Result<String> {
        let data = serde_json::to_vec(&serde_json::json!({"balance":{"address":owner}}))?;
        let r: SmartResponse = self
            .unary(
                "/cosmwasm.wasm.v1.Query/SmartContractState",
                Smart { contract, data },
                Some(height),
            )
            .await?;
        let value: serde_json::Value = serde_json::from_slice(&r.data)?;
        Ok(value["balance"]
            .as_str()
            .context("invalid CW20 balance")?
            .into())
    }

    pub async fn simulate(&self, bytes: Vec<u8>) -> Result<TxResult> {
        let res: Simulated = self
            .unary(
                "/cosmos.tx.v1beta1.Service/Simulate",
                Simulate { bytes },
                None,
            )
            .await?;
        let gas = res.gas.context("simulation returned no gas estimate")?;
        Ok(TxResult {
            gas_used: gas.used,
            gas_wanted: gas.wanted,
            ..Default::default()
        })
    }

    pub async fn broadcast(&self, bytes: Vec<u8>) -> Result<TxResult> {
        signed(&bytes)?;
        let hash = Sha256::digest(&bytes).to_vec();
        // SYNC waits for CheckTx. Inclusion must be reconciled separately.
        let result: Broadcasted = self
            .unary(
                "/cosmos.tx.v1beta1.Service/BroadcastTx",
                Broadcast { bytes, mode: 2 },
                None,
            )
            .await?;
        let r = result.response.context("empty CheckTx response")?;
        ensure!(hex::decode(r.hash)? == hash, "sentry returned wrong hash");
        Ok(TxResult {
            code: r.code,
            tx_hash: hash,
            ..Default::default()
        })
    }
}

pub fn signed(bytes: &[u8]) -> Result<()> {
    let raw = TxRaw::decode(bytes)?;
    ensure!(
        !raw.body.is_empty()
            && !raw.auth.is_empty()
            && !raw.signatures.is_empty()
            && raw.signatures.iter().all(|s| !s.is_empty()),
        "signed TxRaw required"
    );
    Ok(())
}

#[derive(Clone, PartialEq, Message)]
struct AllBalances {
    #[prost(string, tag = "1")]
    address: String,
    #[prost(message, optional, tag = "2")]
    pagination: Option<Page>,
}
#[derive(Clone, PartialEq, Message)]
struct Page {
    #[prost(bytes, tag = "1")]
    key: Vec<u8>,
    #[prost(uint64, tag = "3")]
    limit: u64,
}
#[derive(Clone, PartialEq, Message)]
struct BalancePage {
    #[prost(message, repeated, tag = "1")]
    balances: Vec<Coin>,
    #[prost(message, optional, tag = "2")]
    pagination: Option<PageResponse>,
}
#[derive(Clone, PartialEq, Message)]
struct PageResponse {
    #[prost(bytes, tag = "1")]
    next: Vec<u8>,
}
#[derive(Clone, PartialEq, Message)]
struct Smart {
    #[prost(string, tag = "1")]
    contract: String,
    #[prost(bytes, tag = "2")]
    data: Vec<u8>,
}
#[derive(Clone, PartialEq, Message)]
struct SmartResponse {
    #[prost(bytes, tag = "1")]
    data: Vec<u8>,
}
#[derive(Clone, PartialEq, Message)]
struct TxRaw {
    #[prost(bytes, tag = "1")]
    body: Vec<u8>,
    #[prost(bytes, tag = "2")]
    auth: Vec<u8>,
    #[prost(bytes, repeated, tag = "3")]
    signatures: Vec<Vec<u8>>,
}
#[derive(Clone, PartialEq, Message)]
struct Simulate {
    #[prost(bytes, tag = "2")]
    bytes: Vec<u8>,
}
#[derive(Clone, PartialEq, Message)]
struct Simulated {
    #[prost(message, optional, tag = "1")]
    gas: Option<Gas>,
}
#[derive(Clone, PartialEq, Message)]
struct Gas {
    #[prost(uint64, tag = "1")]
    wanted: u64,
    #[prost(uint64, tag = "2")]
    used: u64,
}
#[derive(Clone, PartialEq, Message)]
struct Broadcast {
    #[prost(bytes, tag = "1")]
    bytes: Vec<u8>,
    #[prost(int32, tag = "2")]
    mode: i32,
}
#[derive(Clone, PartialEq, Message)]
struct Broadcasted {
    #[prost(message, optional, tag = "1")]
    response: Option<CheckTx>,
}
#[derive(Clone, PartialEq, Message)]
struct CheckTx {
    #[prost(string, tag = "2")]
    hash: String,
    #[prost(uint32, tag = "4")]
    code: u32,
}
