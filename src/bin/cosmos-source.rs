//! Capture finalized external observations in local spools for cosmos-stream.
use anyhow::{Result, ensure};
use cosmos_edge::{
    origin::registry::Registry,
    rpc::Node,
    source::{Spool, comet, external},
};
use std::{
    env::{args, var},
    path::Path,
};

#[tokio::main]
async fn main() -> Result<()> {
    let mode = args().nth(1).unwrap_or_default();
    if mode == "audit-cctp" {
        ensure!(
            args().len() == 3,
            "expected audit-cctp INJECTIVE_EVM_TX_HASH"
        );
        let receipt = args().nth(2).unwrap();
        let report = external::audit::check(
            &var("EVM_RPC")?,
            &receipt,
            var("SOURCE_RPC").ok().as_deref(),
        )
        .await?;
        println!("{}", serde_json::to_string(&report)?);
        return Ok(());
    }
    let spool = Spool::open(Path::new(&var("INDEXER_SPOOL")?))?;
    if mode == "iris" {
        return external::iris(&spool).await;
    }
    let start = var("START_HEIGHT")?.parse()?;
    ensure!(
        start > 0,
        "set START_HEIGHT to a finalized height or Solana slot"
    );
    let url = var("SOURCE_RPC")?;
    let ws = var("SOURCE_WS").unwrap_or_default();
    match mode.as_str() {
        "comet" => {
            ensure!(!ws.is_empty(), "Comet requires SOURCE_WS");
            let registry = Registry::load(Path::new(&var("INDEXER_REGISTRY")?))?;
            let chain = registry.chain(var("INDEXER_CHAIN_ID")?.parse()?)?;
            let grpc = Node::new(&var("SOURCE_GRPC")?)?;
            comet::poll(
                chain,
                &spool,
                start,
                &url,
                &ws,
                &grpc,
                var("COMET_BASE64_EVENTS").as_deref() == Ok("1"),
            )
            .await
        }
        "evm" => external::evm(var("CCTP_DOMAIN")?.parse()?, &spool, start, &url, &ws).await,
        "solana" => external::solana(&spool, start, &url, &ws).await,
        _ => anyhow::bail!("expected comet | evm | solana | iris | audit-cctp"),
    }
}
