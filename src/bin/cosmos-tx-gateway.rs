use anyhow::{Result, ensure};
use cosmos_edge::routing::gateway;

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    if args.len() == 1 && args[0] == "--help" {
        println!(
            "Usage: cosmos-tx-gateway CONFIG.json\nSee docs/routing.md for validator enrollment and mTLS."
        );
        return Ok(());
    }
    ensure!(args.len() == 1, "usage: cosmos-tx-gateway CONFIG.json");
    gateway::serve(serde_json::from_slice(&std::fs::read(&args[0])?)?).await
}
