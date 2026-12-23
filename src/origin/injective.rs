//! Injective's SDK message server returns EVM logs in MsgEthereumTxResponse.
//! The Ethereum hash in ABCI attributes alone cannot reconstruct those logs.
//! Keep only logs, never arbitrary contract return data, in the block feed.
use super::{
    Attr, Block, Event,
    cctp::{self, Log},
    registry::Chain,
};
use anyhow::{Context, Result, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use prost::Message;
use std::collections::BTreeSet;

#[derive(Clone, PartialEq, Message)]
struct TxMsgData {
    #[prost(message, repeated, tag = "1")]
    legacy: Vec<Envelope>,
    #[prost(message, repeated, tag = "2")]
    responses: Vec<Envelope>,
}

// MsgData and google.protobuf.Any share the same two field numbers.
#[derive(Clone, PartialEq, Message)]
struct Envelope {
    #[prost(string, tag = "1")]
    kind: String,
    #[prost(bytes = "vec", tag = "2")]
    data: Vec<u8>,
}

#[derive(Clone, PartialEq, Message)]
struct Response {
    #[prost(string, tag = "1")]
    hash: String,
    #[prost(message, repeated, tag = "2")]
    logs: Vec<EvmLog>,
    #[prost(string, tag = "4")]
    vm_error: String,
}

#[derive(Clone, PartialEq, Message)]
struct EvmLog {
    #[prost(string, tag = "1")]
    address: String,
    #[prost(string, repeated, tag = "2")]
    topics: Vec<String>,
    #[prost(bytes = "vec", tag = "3")]
    data: Vec<u8>,
    #[prost(uint64, tag = "8")]
    index: u64,
    #[prost(bool, tag = "9")]
    removed: bool,
}

fn parse(raw: &[u8]) -> Result<Option<Vec<Log>>> {
    let data = TxMsgData::decode(raw)?;
    let legacy = data.responses.is_empty();
    let messages = if legacy { data.legacy } else { data.responses };
    let mut out = None;
    for item in messages {
        let kind = item.kind.trim_start_matches('/');
        if kind != "injective.evm.v1.MsgEthereumTxResponse"
            && !(legacy && kind == "injective.evm.v1.MsgEthereumTx")
        {
            continue;
        }
        let response = Response::decode(item.data.as_slice())?;
        let logs = out.get_or_insert_with(Vec::new);
        if !response.vm_error.is_empty() {
            continue;
        }
        if !response.logs.is_empty() {
            ensure!(
                cctp::unhex(&response.hash)?.len() == 32,
                "invalid EVM response hash"
            );
        }
        for log in response.logs {
            ensure!(
                !log.removed && cctp::unhex(&log.address)?.len() == 20 && log.topics.len() <= 4,
                "invalid finalized EVM log"
            );
            for topic in &log.topics {
                ensure!(cctp::unhex(topic)?.len() == 32, "invalid EVM log topic");
            }
            logs.push(Log {
                address: log.address,
                topics: log
                    .topics
                    .into_iter()
                    .map(|v| v.to_ascii_lowercase())
                    .collect(),
                data: format!("0x{}", hex::encode(log.data)),
                transaction_hash: response.hash.clone(),
                log_index: format!("0x{:x}", log.index),
                removed: false,
            });
        }
    }
    Ok(out)
}

pub(crate) fn normalize(chain: &Chain, block: &mut Block) -> Result<()> {
    if block.sdk_results.is_empty() {
        return Ok(());
    }
    ensure!(chain.adapter == "injective", "unexpected SDK results");
    let mut seen = BTreeSet::new();
    for result in std::mem::take(&mut block.sdk_results) {
        ensure!(seen.insert(result.index), "duplicate SDK result");
        let tx = block
            .executions
            .get_mut(result.index as usize)
            .context("missing execution for SDK result")?;
        if tx.code != 0 {
            continue;
        }
        let bytes = STANDARD.decode(result.data)?;
        let Some(logs) = parse(&bytes).context("invalid SDK transaction result")? else {
            continue;
        };
        // Some forks also emit the same logs as ABCI attributes. A typed
        // result wins, even when the EVM reverted and the log list is empty.
        for event in &mut tx.events {
            if matches!(event.kind.as_str(), "tx_log" | "ethereum_tx" | "ethereumTx") {
                event
                    .attributes
                    .retain(|a| !matches!(a.key.as_str(), "txLog" | "tx_log" | "log"));
            }
        }
        if !logs.is_empty() {
            tx.events.push(Event {
                kind: "tx_log".into(),
                attributes: vec![Attr {
                    key: "txLog".into(),
                    value: serde_json::to_string(&logs)?,
                }],
            });
        }
    }
    Ok(())
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        origin::{Execution, SdkResult, events},
        source::comet,
    };
    use serde_json::json;

    fn result(error: &str, removed: bool) -> String {
        let response = Response {
            hash: format!("0x{}", "01".repeat(32)),
            vm_error: error.into(),
            logs: vec![EvmLog {
                address: cctp::TRANSMITTER.into(),
                topics: vec![format!("0x{}", "AA".repeat(32))],
                data: vec![0xab, 0xcd],
                index: 19,
                removed,
            }],
        };
        let any = Envelope {
            kind: "/injective.evm.v1.MsgEthereumTxResponse".into(),
            data: response.encode_to_vec(),
        };
        STANDARD.encode(
            TxMsgData {
                responses: vec![Envelope::default(), any],
                legacy: vec![],
            }
            .encode_to_vec(),
        )
    }

    #[test]
    fn comet_and_plugin_expand_the_same_successful_response_once() -> Result<()> {
        let chain = Chain {
            id: 4,
            network: "ephemeral".into(),
            adapter: "injective".into(),
            ..Default::default()
        };
        let block = json!({"block":{"header":{"chain_id":chain.network,"height":"5","time":"2026-08-09T00:00:00Z"},"data":{"txs":["AQ=="]}},"block_id":{"hash":"12".repeat(32)}});
        let duplicate = Event {
            kind: "tx_log".into(),
            attributes: vec![Attr {
                key: "txLog".into(),
                value: "invalid duplicate".into(),
            }],
        };
        let receipt =
            json!({"height":"5","txs_results":[{"events":[duplicate],"data":result("",false)}]});
        let from_node = comet::decode(&chain, 5, &block, &receipt, false)?;
        let mut plugin = Block {
            executions: vec![Execution {
                events: vec![duplicate],
                ..Default::default()
            }],
            sdk_results: vec![SdkResult {
                index: 0,
                data: result("", false),
            }],
            ..Default::default()
        };
        normalize(&chain, &mut plugin)?;
        normalize(&chain, &mut plugin)?;
        assert!(plugin.sdk_results.is_empty());
        let actual = &plugin.executions[0].events;
        assert_eq!(json!(actual), json!(from_node.executions[0].events));
        let mut found = vec![];
        for event in actual {
            found.extend(events::logs(event)?);
        }
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].data, "0xabcd");
        assert_eq!(found[0].log_index, "0x13");
        assert_eq!(found[0].topics, vec![format!("0x{}", "aa".repeat(32))]);
        let mut changed = receipt;
        changed["txs_results"][0]["data"] = json!(result("reverted", false));
        let reverted = comet::decode(&chain, 5, &block, &changed, false)?;
        for event in &reverted.executions[0].events {
            assert!(events::logs(event)?.is_empty());
        }
        changed["txs_results"][0]["data"] = json!(result("", true));
        assert!(comet::decode(&chain, 5, &block, &changed, false).is_err());
        Ok(())
    }
}
