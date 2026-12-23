//! Thin async-nats adapter. No global ordering is inferred from chain heights.
use anyhow::{Context, Result, ensure};
use async_nats::{
    ConnectOptions, HeaderMap, header,
    jetstream::{
        self,
        consumer::{AckPolicy, DeliverPolicy, pull},
        context::PublishErrorKind,
        stream::Stream,
    },
};
use cosmos_edge::{
    archive::PublicationGate,
    audit::{MAX_SAMPLE, Sampler},
    origin::{Input, Origin, registry::Registry},
    replication::{Replica, resume, startup},
    rpc::Node,
    source,
    wire::BlockFrame,
};
use cosmos_stream::publish;
use futures_util::StreamExt;
use prost::{Message, bytes::Bytes};
use std::{
    env::var,
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};
use tokio::{io::BufReader, process::Command};

const INPUT_STREAM: &str = "OBSERVATIONS";
const BLOCK_STREAM: &str = "BLOCKS";
const INPUT_SUBJECT: &str = "cosmos.observations";
const BLOCK_SUBJECT: &str = "cosmos.frames";

async fn connect() -> Result<jetstream::Context> {
    let servers = var("NATS_URL")?;
    let role = match std::env::args().nth(1).as_deref() {
        Some("replica" | "bounds") => "replica",
        Some("aggregate") => "aggregate",
        Some("forward") => "forward",
        Some("provision") => "admin",
        _ => anyhow::bail!("expected forward | aggregate | replica | bounds | provision"),
    };
    let mut options = ConnectOptions::new()
        .custom_inbox_prefix(format!("_INBOX.{role}"))
        .require_tls(true)
        .connection_timeout(Duration::from_secs(5));
    if let Ok(ca) = var("NATS_CA") {
        options = options.add_root_certificates(ca.into());
    }
    if let Ok(file) = var("NATS_CREDS") {
        options = options.credentials_file(file).await?;
    } else {
        let password = std::fs::read_to_string(var("NATS_PASSWORD_FILE")?)?;
        options = options.user_and_password(var("NATS_USER")?, password.trim().into());
    }
    let client = options
        .connect(servers.split(',').map(str::to_string).collect::<Vec<_>>())
        .await?;
    Ok(jetstream::new(client))
}
async fn provision(js: jetstream::Context) -> Result<()> {
    // An explicit administrative operation. Do not edit or purge an existing log.
    let seeded = match var("STREAM_BOOTSTRAP")?.as_str() {
        "seeded" => true,
        "empty" => false,
        _ => anyhow::bail!("set STREAM_BOOTSTRAP to seeded or empty"),
    };
    for raw in [
        include_str!("../../../deploy/jetstream/OBSERVATIONS.json"),
        include_str!("../../../deploy/jetstream/BLOCKS.json"),
    ] {
        let mut config: jetstream::stream::Config = serde_json::from_str(raw)?;
        if seeded && config.name == BLOCK_STREAM {
            config.first_sequence = Some(2);
        }
        let stream = js.create_stream(config.clone()).await?;
        let actual = &stream.cached_info().config;
        ensure!(
            actual.subjects == config.subjects
                && actual.num_replicas == 3
                && actual.deny_delete
                && actual.deny_purge
        );
        let (first, last) = bounds(&stream);
        ensure!(
            last == config.first_sequence.unwrap_or(1) - 1,
            "expected a new stream"
        );
        println!("{} {first} {last}", actual.name);
    }
    Ok(())
}
fn bounds(stream: &Stream) -> (u64, u64) {
    let state = &stream.cached_info().state;
    (state.first_sequence, state.last_sequence)
}

// Starting on a surviving broker during a stream election is normal. Do
// not serve reads or alter the cursor until the stream returns its bounds.
async fn block_stream(js: &jetstream::Context) -> Result<Stream> {
    let started = std::time::Instant::now();
    loop {
        match js.get_stream(BLOCK_STREAM).await {
            Ok(stream) => return Ok(stream),
            Err(error) if started.elapsed() >= Duration::from_secs(15) => return Err(error.into()),
            Err(_) => tokio::time::sleep(Duration::from_millis(250)).await,
        }
    }
}

async fn tail(stream: &Stream, applied: u64) -> Result<pull::Stream> {
    let (first, last) = bounds(stream);
    let start_sequence = resume(applied, first, last)?;
    let consumer = stream
        .create_consumer(pull::Config {
            deliver_policy: DeliverPolicy::ByStartSequence { start_sequence },
            ack_policy: AckPolicy::None,
            inactive_threshold: Duration::from_secs(60),
            ..Default::default()
        })
        .await?;
    // Each consumer is private and ephemeral. Restarts always read durable
    // state, never a broker-side cursor that can run ahead of an LMDB commit.
    Ok(consumer
        .stream()
        .max_messages_per_batch(64)
        .heartbeat(Duration::from_secs(1))
        .expires(Duration::from_secs(5))
        .messages()
        .await?)
}

/// A stream can survive the broker that owned an ephemeral consumer. Subscribe
/// from the LMDB cursor each time. A retention gap or rollback is terminal and
/// must go back to the signed-checkpoint supervisor.
async fn subscribe(
    js: &jetstream::Context,
    name: &str,
    applied: u64,
) -> Result<(Stream, pull::Stream)> {
    let started = std::time::Instant::now();
    loop {
        if let Ok(stream) = js.get_stream(name).await {
            let (first, last) = bounds(&stream);
            resume(applied, first, last)?;
            if let Ok(messages) = tail(&stream, applied).await {
                return Ok((stream, messages));
            }
        }
        ensure!(
            started.elapsed() < Duration::from_secs(30),
            "JetStream {name} resubscribe timed out"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

type Reader = Replica<BufReader<tokio::process::ChildStdout>, tokio::process::ChildStdin>;

/// Drain a fixed, already published prefix before sending the first
/// heartbeat. Never wait to fill a batch with new blocks. A consumer loss
/// discards the partial batch and resubscribes from the last acknowledged
/// commit. A lost reader ACK restarts both processes from durable state.
async fn catch_up(
    link: &mut Reader,
    messages: &mut pull::Stream,
    target: u64,
    limit: usize,
) -> Result<bool> {
    let initial = link.applied();
    if limit == 1 || target.saturating_sub(initial) < 15 {
        return Ok(true);
    }
    let mut transactions = 0;
    while link.applied() < target {
        let mut batch = startup::Batch::new(link.applied());
        while !batch.full() && batch.count() < limit {
            let Ok(Some(Ok(message))) =
                tokio::time::timeout(Duration::from_secs(5), messages.next()).await
            else {
                return Ok(false);
            };
            ensure!(message.subject.as_str() == BLOCK_SUBJECT);
            let seq = message
                .info()
                .map_err(|e| anyhow::anyhow!("{e}"))?
                .stream_sequence;
            batch.push(seq, &message.payload)?;
            if seq == target {
                break;
            }
        }
        tokio::time::timeout(Duration::from_secs(30), link.replay(&batch)).await??;
        transactions += 1;
    }
    eprintln!(
        "Startup replay committed {} frames in {transactions} transactions",
        target - initial
    );
    Ok(true)
}

async fn replicate(js: jetstream::Context) -> Result<()> {
    let mut starting = true;
    let mut limit = var("EDGE_STARTUP_BATCH_FRAMES")
        .unwrap_or_else(|_| startup::FRAME_LIMIT.to_string())
        .parse::<usize>()?;
    ensure!(
        (1..=startup::FRAME_LIMIT).contains(&limit),
        "invalid startup batch size"
    );
    if std::env::var_os("EDGE_ARCHIVE").is_some() {
        // Local archive writers cannot roll back published files with LMDB.
        limit = 1;
    }
    let mut child = Command::new(var("EDGE_BINARY").unwrap_or("cosmos-edge".into()))
        .arg("serve")
        .kill_on_drop(true)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()?;
    let mut link = Replica::connect(
        BufReader::new(child.stdout.take().context("ack pipe")?),
        child.stdin.take().context("input pipe")?,
    )
    .await?;
    loop {
        let (mut stream, mut messages) = subscribe(&js, BLOCK_STREAM, link.applied()).await?;
        if starting {
            if !catch_up(&mut link, &mut messages, bounds(&stream).1, limit).await? {
                link.suspend().await?;
                tokio::time::sleep(Duration::from_millis(300)).await;
                continue;
            }
            starting = false;
        }
        let mut timer = tokio::time::interval(Duration::from_secs(1));
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut stalled = 0;
        let mut previous = link.applied();
        loop {
            tokio::select! {
                biased;
                result=child.wait()=>anyhow::bail!("replica exited: {}",result?),
                _=timer.tick()=>{
                    let Ok(Ok(info))=tokio::time::timeout(Duration::from_secs(4),stream.info()).await else {break};
                    resume(link.applied(),info.state.first_sequence,info.state.last_sequence)?;
                    if info.state.last_sequence>link.applied() && previous==link.applied() {
                        stalled+=1;
                        if stalled>=3 {break;}
                    }else{
                        stalled=0;
                        link.heartbeat(info.state.last_sequence).await?;
                    }
                    previous=link.applied();
                }
                message=messages.next()=>{
                    let Some(Ok(msg))=message else {break};
                    ensure!(msg.subject.as_str()==BLOCK_SUBJECT);
                    let seq=msg.info().map_err(|e|anyhow::anyhow!("{e}"))?.stream_sequence;
                    tokio::time::timeout(Duration::from_secs(30),link.apply(seq,&msg.payload)).await??;
                }
            }
        }
        link.suspend().await?;
        eprintln!("reopening frame consumer after sequence {}", link.applied());
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

async fn publish_frame(
    js: &jetstream::Context,
    log: &mut Stream,
    origin: &Origin,
    gate: &mut Option<PublicationGate>,
    mut frame: BlockFrame,
) -> Result<()> {
    if let Some(g) = gate {
        g.wait(frame.denom_dict_ver, Duration::from_secs(30))
            .await?;
    }
    let seq = frame.global_seq;
    frame.global_seq = 0;
    let payload = Bytes::from(frame.encode_to_vec());
    let last = bounds(log).1;
    let verify = if last >= seq {
        true
    } else {
        let mut headers = HeaderMap::new();
        headers.insert(header::NATS_EXPECTED_STREAM, BLOCK_STREAM);
        headers.insert(header::NATS_EXPECTED_LAST_SEQUENCE, (seq - 1).to_string());
        headers.insert(header::NATS_MESSAGE_ID, format!("frame-{seq}"));
        match publish(js, BLOCK_SUBJECT, headers, payload.clone()).await {
            Ok(ack) => {
                ensure!(
                    ack.sequence == seq && ack.stream == BLOCK_STREAM,
                    "wrong stream acknowledgement"
                );
                ack.duplicate
            }
            Err(error) if matches!(error.kind(), PublishErrorKind::WrongLastSequence) => true,
            Err(error) => return Err(error.into()),
        }
    };
    if verify {
        // An earlier attempt may have committed while its PubAck was lost.
        // A conflict must never silently advance the origin cursor.
        let stored = log.get_raw_message(seq).await?;
        ensure!(
            stored.sequence == seq && stored.payload == payload,
            "publication conflict"
        );
    }
    origin.confirm(seq)
}

async fn aggregate(js: jetstream::Context) -> Result<()> {
    let registry = Registry::load(Path::new(&var("INDEXER_REGISTRY")?))?;
    let db = PathBuf::from(var("ORIGIN_DB")?);
    let allow_empty = var("STREAM_BOOTSTRAP").as_deref() == Ok("empty");
    ensure!(
        allow_empty || db.join("data.mdb").is_file(),
        "seed the writer database before starting the live origin"
    );
    let origin = Origin::open(&db, registry.clone(), var("EDGE_ARCHIVE")?.into())?;
    if !allow_empty {
        origin.require_seed()?;
    }
    let mut gate = match var("ARCHIVE_DESTINATION") {
        Ok(dest) => Some(PublicationGate::new(var("EDGE_ARCHIVE")?.into(), &dest)?),
        Err(std::env::VarError::NotPresent) => None,
        Err(e) => return Err(e.into()),
    };
    let mut sampler = std::env::var_os("AUDIT_ACTIVE_DIR")
        .map(|dir| Sampler::new(dir.into(), MAX_SAMPLE))
        .transpose()?;
    let mut log = block_stream(&js).await?;
    if let Some(f) = origin.pending()? {
        publish_frame(&js, &mut log, &origin, &mut gate, f).await?;
    }
    loop {
        let (_, mut messages) = subscribe(&js, INPUT_STREAM, origin.source_seq()?).await?;
        while let Some(Ok(message)) = messages.next().await {
            ensure!(message.subject.as_str() == INPUT_SUBJECT);
            let seq = message
                .info()
                .map_err(|e| anyhow::anyhow!("{e}"))?
                .stream_sequence;
            let input: Input = serde_json::from_slice(&message.payload)?;
            if let (Some(s), Input::Block(b)) = (&mut sampler, &input)
                && s.observe(registry.chain(b.chain_id)?, b).is_err()
            {
                eprintln!("audit sampler unavailable on chain {}", b.chain_id);
            }
            if let Some(f) = origin.prepare(seq, input)? {
                publish_frame(&js, &mut log, &origin, &mut gate, f).await?;
            }
        }
        eprintln!(
            "reopening observation consumer after sequence {}",
            origin.source_seq()?
        );
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

async fn forward(js: jetstream::Context) -> Result<()> {
    let path = PathBuf::from(var("INDEXER_SPOOL")?);
    let registry = Registry::load(Path::new(&var("INDEXER_REGISTRY")?))?;
    let grpc = var("SOURCE_GRPC")
        .ok()
        .as_deref()
        .map(Node::new)
        .transpose()?;
    let evm = var("EVM_RPC").ok();
    std::fs::create_dir_all(&path)?;
    let mut wake = source::SpoolWake::new(&path);
    loop {
        let mut files = Vec::new();
        for entry in std::fs::read_dir(&path)? {
            let entry = entry?;
            if entry.file_type()?.is_file() && entry.path().extension().is_some_and(|e| e == "json")
            {
                files.push(entry.path());
            }
        }
        files.sort();
        if files.is_empty() {
            wake.wait().await;
            continue;
        }
        for file in files {
            let mut input: Input = serde_json::from_slice(&std::fs::read(&file)?)?;
            if let Input::Block(b) = &mut input {
                let chain = registry.chain(b.chain_id)?;
                ensure!(b.network == chain.network);
                source::enrich(chain, b, grpc.as_ref(), evm.as_deref()).await?;
            }
            let mut headers = HeaderMap::new();
            headers.insert(header::NATS_EXPECTED_STREAM, INPUT_STREAM);
            headers.insert(header::NATS_MESSAGE_ID, input.message_id()?);
            let payload = serde_json::to_vec(&input)?;
            let ack = publish(&js, INPUT_SUBJECT, headers, payload.into()).await?;
            ensure!(ack.stream == INPUT_STREAM);
            std::fs::remove_file(file)?;
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let js = connect().await?;
    match std::env::args().nth(1).as_deref() {
        Some("provision") => provision(js).await,
        Some("forward") => forward(js).await,
        Some("aggregate") => aggregate(js).await,
        Some("replica") => replicate(js).await,
        Some("bounds") => {
            let (first, last) = bounds(&block_stream(&js).await?);
            println!("{first} {last}");
            Ok(())
        }
        _ => anyhow::bail!("expected forward | aggregate | replica | bounds | provision"),
    }
}
