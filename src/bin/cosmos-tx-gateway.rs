use anyhow::{Result, bail};
use cosmos_edge::routing::gateway;

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    const USAGE: &str = "Usage: cosmos-tx-gateway [--check] CONFIG.json\nSee docs/routing.md for validator enrollment and mTLS.";
    let read = |file: &std::ffi::OsString| -> Result<gateway::Config> {
        Ok(serde_json::from_slice(&std::fs::read(file)?)?)
    };
    match args.as_slice() {
        [op] if op == "--help" => println!("{USAGE}"),
        [file] => gateway::serve(read(file)?).await?,
        [op, file] if op == "--check" => println!(
            "Active validator verified at height {}",
            gateway::check(read(file)?).await?
        ),
        _ => bail!(USAGE),
    }
    Ok(())
}
