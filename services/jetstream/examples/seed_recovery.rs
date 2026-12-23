//! Load a synthetic recovery backlog into tools/broker_smoke.py's fresh
//! TLS cluster. Deliberately not a subcommand of the production bridge.
use anyhow::{Result, ensure};
use async_nats::{ConnectOptions, HeaderMap, header, jetstream};
use cosmos_edge::wire::BlockFrame;
use prost::Message;
use std::io::Read;

#[tokio::main]
async fn main() -> Result<()> {
    let snapshot = std::env::var("SNAPSHOT_SEQ")?.parse::<u64>()?;
    ensure!((25..=25_000).contains(&snapshot));
    let servers = (11..=13)
        .map(|i| format!("tls://127.0.0.{i}:4222"))
        .collect::<Vec<_>>();
    let password = std::fs::read_to_string(std::env::var("NATS_PASSWORD_FILE")?)?;
    let client = ConnectOptions::new()
        .require_tls(true)
        .add_root_certificates(std::env::var("NATS_CA")?.into())
        .user_and_password("admin".to_owned(), password.trim().to_owned())
        .connect(servers)
        .await?;
    let js = jetstream::new(client);
    let mut config: jetstream::stream::Config =
        serde_json::from_str(include_str!("../../../deploy/jetstream/BLOCKS.json"))?;
    config.first_sequence = Some(snapshot + 1);
    let stream = js.create_stream(config).await?;
    ensure!(
        stream.cached_info().state.last_sequence == snapshot
            && stream.cached_info().state.messages == 0,
        "expected a fresh test stream"
    );
    let mut input = std::io::stdin().lock();
    let mut mutations = 0;
    for i in 1..=5100 {
        let mut length = [0; 4];
        input.read_exact(&mut length)?;
        let n = u32::from_be_bytes(length) as usize;
        ensure!((1..=64 * 1024).contains(&n));
        let mut payload = vec![0; n];
        input.read_exact(&mut payload)?;
        let frame = BlockFrame::decode(&payload[..])?;
        let seq = snapshot + i;
        ensure!(frame.global_seq == seq);
        mutations += frame.changes.len();
        let mut headers = HeaderMap::new();
        headers.insert(header::NATS_EXPECTED_STREAM, "BLOCKS");
        headers.insert(header::NATS_EXPECTED_LAST_SEQUENCE, (seq - 1).to_string());
        headers.insert(header::NATS_MESSAGE_ID, format!("frame-{seq}"));
        let ack = js
            .publish_with_headers("cosmos.frames", headers, payload.into())
            .await?
            .await?;
        ensure!(ack.sequence == seq && ack.stream == "BLOCKS");
    }
    ensure!(input.read(&mut [0])? == 0 && mutations == 900_000);
    println!("Prepared 5100 replicated frames with {mutations} balance changes");
    Ok(())
}
