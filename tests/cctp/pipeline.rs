//! Decode the same synthetic burn, attested body and mint at every stage.
//! No network credentials, signed messages or actual funds are involved.
use super::*;
use axum::{
    Json, Router,
    extract::Query,
    http::StatusCode,
    routing::{get, post},
};
use cosmos_edge::source::{Spool, external as listener};
use serde_json::Value;
use std::{
    collections::HashMap,
    future::Future,
    sync::{Arc, Mutex},
    time::Duration,
};

const USDC: &str = "0x833589fCD6eDb6E08f4c7C32D4f71b54bdA02913";

fn fixture() -> Result<(cctp::Log, Value, Event)> {
    let token = padded(&cctp::unhex(USDC)?);
    let recipient = padded(&[7; 20]);
    let sender = padded(&[9; 20]);
    let messenger = padded(&cctp::unhex(cctp::MESSENGER)?);
    let threshold = 1000u32.to_be_bytes();
    let nonce = [2; 32];
    let log = cctp::Log {
        address: cctp::MESSENGER.into(),
        transaction_hash: hex0(&[3; 32]),
        log_index: "0x5".into(),
        topics: vec![
            cctp::topic(cctp::BURN_EVENT),
            hex0(&token),
            hex0(&sender),
            hex0(&padded(&threshold)),
        ],
        data: hex0(
            &[
                padded(&[101]),
                recipient.clone(),
                padded(&[29]),
                messenger.clone(),
                padded(&[]),
                padded(&[2]),
                padded(&[224]),
                padded(&[]),
            ]
            .concat(),
        ),
        ..Default::default()
    };
    // The source log includes only the max fee. The V2 body assigns a
    // nonce and charges 1 unit, leaving exactly 100 for the IBC packet.
    let mut msg = vec![0; 376];
    msg[3] = 1;
    msg[7] = 6;
    msg[11] = 29;
    msg[12..44].copy_from_slice(&nonce);
    msg[44..76].copy_from_slice(&messenger);
    msg[76..108].copy_from_slice(&messenger);
    msg[140..144].copy_from_slice(&threshold);
    msg[144..148].copy_from_slice(&threshold);
    msg[151] = 1;
    msg[152..184].copy_from_slice(&token);
    msg[184..216].copy_from_slice(&recipient);
    msg[247] = 101;
    msg[248..280].copy_from_slice(&sender);
    msg[311] = 2;
    msg[343] = 1;
    let received = received_log(&hex0(&nonce), msg[148..].to_vec())?;
    let iris =
        json!({"messages":[{"status":"complete","attestation":"0xab","message":hex0(&msg)}]});
    Ok((log, iris, received))
}

pub(super) fn sdk_result(events: &[Event]) -> Result<SdkResult> {
    use base64::{Engine, engine::general_purpose::STANDARD};
    // Encode the wire fields independently of the production decoder.
    fn bytes(dst: &mut Vec<u8>, number: u8, value: &[u8]) {
        dst.push((number << 3) | 2);
        prost::encoding::encode_varint(value.len() as u64, dst);
        dst.extend(value);
    }
    let mut response = vec![];
    bytes(&mut response, 1, hex0(&[27; 32]).as_bytes());
    for event in events.iter().filter(|e| e.kind == "tx_log") {
        let log: cctp::Log = serde_json::from_str(event.attr("txLog").unwrap())?;
        let mut entry = vec![];
        bytes(&mut entry, 1, log.address.as_bytes());
        for topic in log.topics {
            bytes(&mut entry, 2, topic.as_bytes());
        }
        bytes(&mut entry, 3, &cctp::unhex(&log.data)?);
        bytes(&mut response, 2, &entry);
    }
    let mut any = vec![];
    bytes(&mut any, 1, b"/injective.evm.v1.MsgEthereumTxResponse");
    bytes(&mut any, 2, &response);
    let mut msg = vec![];
    bytes(&mut msg, 2, &any);
    Ok(SdkResult {
        index: 0,
        data: STANDARD.encode(msg),
    })
}

#[test]
fn base_to_injective_to_osmosis() -> Result<()> {
    let (log, iris, received) = fixture()?;
    let burn = cctp::burn(6, &log, USDC)?.unwrap();
    let signal = burn.signal()?;
    let mut changes = listener::match_iris(&[burn], &iris)?.unwrap();
    assert_eq!(changes.len(), 1);
    let attested = changes.pop().unwrap();
    for typed in [true, false] {
        track_base_to_osmosis(
            external(10, signal.clone()),
            external(20, attested.clone()),
            received.clone(),
            typed,
        )?;
    }
    Ok(())
}

async fn until(future: impl Future<Output = Result<()>>, ready: impl Fn() -> bool) -> Result<()> {
    tokio::select! {
        r=future => {r?;anyhow::bail!("listener exited before the durable handoff")}
        _=tokio::time::sleep(Duration::from_secs(12)) => anyhow::bail!("listener did not persist output"),
        ()=async{while !ready(){tokio::time::sleep(Duration::from_millis(20)).await}}=>Ok(()),
    }
}

#[tokio::test]
#[ignore = "requires loopback TCP, exercised separately in CI"]
async fn finalized_source_to_cosmos() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let (log, iris, received) = fixture()?;
    let mut item = serde_json::to_value(log)?;
    item["blockNumber"] = json!("0x64");
    let ranges = Arc::new(Mutex::new(Vec::new()));
    let seen = ranges.clone();
    let requests = Arc::new(Mutex::new(0usize));
    let polls = requests.clone();
    let routes = Router::new()
        .route(
            "/rpc",
            post(move |Json(request): Json<Value>| {
                let item = item.clone();
                let seen = seen.clone();
                async move {
                    let result = match request["method"].as_str().unwrap() {
                        "eth_chainId" => json!("0x2105"),
                        "eth_getBlockByNumber" => {
                            assert_eq!(request["params"], json!(["finalized", false]));
                            let next = if seen.lock().unwrap().is_empty() {
                                "0x64"
                            } else {
                                "0x65"
                            };
                            json!({"number":next})
                        }
                        "eth_getLogs" => {
                            let filter = &request["params"][0];
                            assert_eq!(filter["address"], cctp::MESSENGER);
                            assert_eq!(filter["topics"], json!([cctp::topic(cctp::BURN_EVENT)]));
                            let mut ranges = seen.lock().unwrap();
                            ranges.push((filter["fromBlock"].clone(), filter["toBlock"].clone()));
                            if ranges.len() == 1 {
                                json!([item])
                            } else {
                                json!([])
                            }
                        }
                        other => panic!("unexpected method {other}"),
                    };
                    Json(json!({"id":request["id"],"jsonrpc":"2.0","result":result}))
                }
            }),
        )
        .route(
            "/messages/6",
            get(move |Query(args): Query<HashMap<String, String>>| {
                let polls = polls.clone();
                let iris = iris.clone();
                async move {
                    assert_eq!(args["transactionHash"], hex0(&[3; 32]));
                    let mut count = polls.lock().unwrap();
                    *count += 1;
                    if *count == 1 {
                        (StatusCode::NOT_FOUND, Json(json!({})))
                    } else {
                        (StatusCode::OK, Json(iris))
                    }
                }
            }),
        );
    let socket = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await?;
    let endpoint = format!("http://{}", socket.local_addr()?);
    let server = tokio::spawn(async move { axum::serve(socket, routes).await });
    let rpc = format!("{endpoint}/rpc");
    let cursor = root.join(".next");
    let spool = Spool::open(root)?;
    // A wrong provider cannot bind the spool identity or consume a cursor.
    let bad = tokio::time::timeout(
        Duration::from_secs(5),
        listener::evm(3, &spool, 98, &rpc, ""),
    )
    .await?;
    assert!(bad.unwrap_err().to_string().contains("wrong EVM chain"));
    assert!(!cursor.exists() && !root.join(".source").exists());
    until(listener::evm(6, &spool, 98, &rpc, ""), || cursor.exists()).await?;
    let first: Input = serde_json::from_slice(&std::fs::read(
        root.join("00000000000000000100-000000.json"),
    )?)?;
    // Restart with an older configured height. The persisted next block wins.
    let spool = Spool::open(root)?;
    until(listener::evm(6, &spool, 98, &rpc, ""), || {
        std::fs::read_to_string(&cursor).is_ok_and(|n| n == "102")
    })
    .await?;
    assert_eq!(
        *ranges.lock().unwrap(),
        [
            (json!("0x62"), json!("0x64")),
            (json!("0x65"), json!("0x65"))
        ]
    );
    let pending = root.join("pending");
    assert_eq!(std::fs::read_dir(&pending)?.count(), 1);
    until(
        listener::iris_at(&spool, &format!("{endpoint}/messages")),
        || std::fs::read_dir(&pending).unwrap().next().is_none(),
    )
    .await?;
    assert_eq!(*requests.lock().unwrap(), 2);
    let completed = std::fs::read_dir(root)?
        .flatten()
        .find(|f| f.file_name().to_string_lossy().starts_with("iris-"))
        .unwrap();
    let ready: Input = serde_json::from_slice(&std::fs::read(completed.path())?)?;
    server.abort();
    track_base_to_osmosis(first, ready, received, true)
}
