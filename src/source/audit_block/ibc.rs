//! Verify a successful, single-hop ICS-20 delivery at known block heights.
//! The replay uses actual transaction results and the recipient's committed
//! state on both sides of receipt. No tx index, signing or relaying required.
use super::*;
use crate::origin::{Event, correlation::Packet};
use num_bigint::BigUint;
use sha2::{Digest, Sha256};
use std::os::unix::fs::DirBuilderExt;

#[derive(Serialize)]
pub struct Report {
    source: u32,
    destination: u32,
    channel: String,
    counterparty: String,
    sequence: u64,
    send_height: u64,
    receive_height: u64,
    acknowledgement_height: u64,
    blocks: u64,
    wallet_checks: usize,
    credit_matches: bool,
}

impl Report {
    fn parse(registry: &Registry, args: &[String]) -> Result<Self> {
        let [from, channel, other, seq, sent, received, ack] = args else {
            anyhow::bail!(
                "expected SOURCE_ID CHANNEL COUNTERPARTY_CHANNEL SEQUENCE SEND_HEIGHT RECEIVE_HEIGHT ACK_HEIGHT"
            );
        };
        let source = from.parse()?;
        let lookup = |id, chan: &str| {
            registry
                .chains
                .iter()
                .find(|row| row.id == id)
                .and_then(|c| c.channels.get(&format!("transfer/{chan}")))
                .copied()
                .context("channel not registered")
        };
        let destination = lookup(source, channel)?;
        ensure!(
            lookup(destination, other)? == source,
            "inconsistent channel endpoints"
        );
        let report = Self {
            source,
            destination,
            channel: channel.clone(),
            counterparty: other.clone(),
            sequence: seq.parse()?,
            send_height: sent.parse()?,
            receive_height: received.parse()?,
            acknowledgement_height: ack.parse()?,
            blocks: 0,
            wallet_checks: 0,
            credit_matches: false,
        };
        report.id()?;
        ensure!(
            report.send_height >= 2
                && report.receive_height >= 2
                && report
                    .acknowledgement_height
                    .checked_sub(report.send_height)
                    .is_some_and(|n| (1..=64).contains(&n)),
            "expected a successful packet acknowledged within 64 source blocks"
        );
        Ok(report)
    }

    fn id(&self) -> Result<String> {
        Packet {
            source: self.source,
            port: "transfer".into(),
            channel: self.channel.clone(),
            sequence: self.sequence,
        }
        .id()
    }

    fn event<'a>(&self, b: &'a Block, kind: &str) -> Result<(&'a str, &'a Event)> {
        let mut matches = b
            .executions
            .iter()
            .filter(|tx| tx.code == 0)
            .flat_map(|tx| tx.events.iter().map(move |e| (tx.hash.as_str(), e)))
            .filter(|(_, e)| {
                e.kind == kind
                    && e.attr("packet_src_port") == Some("transfer")
                    && e.attr("packet_dst_port") == Some("transfer")
                    && e.attr("packet_src_channel") == Some(&self.channel)
                    && e.attr("packet_dst_channel") == Some(&self.counterparty)
                    && e.attr("packet_sequence")
                        .and_then(|s| s.parse::<u64>().ok())
                        == Some(self.sequence)
            });
        let row = matches
            .next()
            .with_context(|| format!("missing {kind} event"))?;
        ensure!(matches.next().is_none(), "ambiguous {kind} event");
        ensure!(
            row.1
                .attributes
                .iter()
                .filter(|a| a.key.starts_with("packet_"))
                .map(|a| a.key.as_str())
                .collect::<std::collections::BTreeSet<_>>()
                .len()
                == row
                    .1
                    .attributes
                    .iter()
                    .filter(|a| a.key.starts_with("packet_"))
                    .count(),
            "duplicate packet attributes"
        );
        Ok(row)
    }

    fn wallet(
        &mut self,
        db: &Db,
        transfer: &Transfer,
        receipt: Option<&str>,
        acknowledged: bool,
    ) -> Result<()> {
        let id = self.id()?;
        for owner in [&transfer.sender, &transfer.receiver] {
            let view = state::sync(
                db,
                &SyncRequest {
                    addr_keys: vec![owner.clone()],
                    include_journeys: true,
                    ..Default::default()
                },
            )?;
            let mut matches = view
                .active_journeys
                .iter()
                .chain(&view.recent_journeys)
                .filter(|j| j.ibc_id == id.as_bytes());
            let journey = matches.next().context("wallet lost packet")?;
            ensure!(
                matches.next().is_none()
                    && journey.uid == blake3::hash(id.as_bytes()).as_bytes()[..16]
                    && journey.ibc_send_tx == transfer.tx
                    && journey.ibc_send_height == self.send_height
                    && journey.ibc_acknowledged == acknowledged
                    && journey.addr_keys == std::slice::from_ref(owner),
                "inconsistent relay reference"
            );
            if let Some(hash) = receipt {
                ensure!(
                    journey.terminal
                        && journey.stage == "COMPLETED"
                        && journey.ibc_ack_height == self.receive_height
                        && journey.ibc_ack_tx == hash,
                    "incorrect delivery status or acknowledgement reference"
                );
            } else {
                ensure!(
                    !journey.terminal
                        && journey.stage == "IBC_IN_FLIGHT"
                        && journey.ibc_ack_height == 0
                        && journey.ibc_ack_tx.is_empty(),
                    "premature packet completion"
                );
            }
            self.wallet_checks += 1;
        }
        Ok(())
    }
}

fn packet_bytes(e: &Event) -> Result<Vec<u8>> {
    if let Some(raw) = e.attr("packet_data_hex") {
        Ok(hex::decode(raw)?)
    } else {
        Ok(e.attr("packet_data")
            .context("missing ICS-20 packet body")?
            .as_bytes()
            .to_vec())
    }
}

fn voucher(channel: &str, other: &str, denom: &str) -> Result<String> {
    ensure!(
        !denom.is_empty() && denom.len() <= 2048 && denom.bytes().all(|c| c.is_ascii_graphic())
    );
    let trace = match denom.strip_prefix(&format!("transfer/{channel}/")) {
        Some(remaining) => {
            ensure!(!remaining.is_empty());
            if !remaining.starts_with("transfer/channel-") {
                return Ok(remaining.into());
            }
            remaining.to_string()
        }
        None => format!("transfer/{other}/{denom}"),
    };
    Ok(format!("ibc/{}", hex::encode_upper(Sha256::digest(trace))))
}

struct Transfer {
    tx: String,
    body: Vec<u8>,
    sender: Vec<u8>,
    receiver: Vec<u8>,
    bank: Vec<u8>,
    amount: BigUint,
}

impl Transfer {
    fn sent(report: &Report, origin: &Chain, dest: &Chain, b: &Block) -> Result<Self> {
        let (tx, e) = report.event(b, "send_packet")?;
        let body = packet_bytes(e)?;
        let data: Value = serde_json::from_slice(&body)?;
        let field = |k: &str| data[k].as_str().context("missing ICS-20 field");
        let denom = voucher(&report.channel, &report.counterparty, field("denom")?)?;
        let receiver = dest.raw(field("receiver")?)?;
        let amount = BigUint::from_bytes_be(&project::parse_integer(field("amount")?)?);
        ensure!(amount != BigUint::default(), "empty transfer");
        Ok(Self {
            tx: tx.into(),
            body,
            sender: origin.key(field("sender")?)?,
            receiver: state::address(dest.coin_type, &receiver)?,
            bank: native::balance_key(&receiver, &denom),
            amount,
        })
    }

    fn received(&self, report: &Report, b: &Block) -> Result<String> {
        let (tx, e) = report.event(b, "recv_packet")?;
        let (written, _) = report.event(b, "write_acknowledgement")?;
        ensure!(
            tx == written && self.body == packet_bytes(e)?,
            "packet body or receipt transaction changed"
        );
        Ok(tx.into())
    }
}

pub async fn check(
    mut registry: Registry,
    source: &str,
    destination: &str,
    args: &[String],
    record: Option<&Path>,
) -> Result<Report> {
    let mut report = Report::parse(&registry, args)?;
    let from = for_sample(&mut registry, report.source)?;
    let to = for_sample(&mut registry, report.destination)?;
    let http = rpc::http()?;
    let src = Source {
        http: http.clone(),
        url: source,
        grpc: None,
    };
    let dst = Source {
        http: http.clone(),
        url: destination,
        grpc: None,
    };
    let status = src.rpc("status", json!({})).await?;
    let (_, a) = select_height(&status, &from, Some(report.acknowledgement_height), None)?;
    let status = dst.rpc("status", json!({})).await?;
    let (h, b) = select_height(&status, &to, Some(report.receive_height), None)?;

    // Export a temporary, partial observation window for a second pass
    // through the live broker, replica and JS client. Never export the RPC
    // addresses or reuse a spool or writable operator configuration.
    if let Some(dir) = record {
        std::fs::DirBuilder::new().mode(0o700).create(dir)?;
        serde_json::to_writer(
            std::fs::File::create_new(dir.join("registry.json"))?,
            &registry,
        )?;
    }
    let mut replay = Replay::open(registry)?;
    replay.record = record.map(Path::to_owned);
    let (sent, _) = src.block(&from, report.send_height, a).await?;
    let mut last = sent.hash.clone();
    let transfer = Transfer::sent(&report, &from, &to, &sent)?;
    replay.commit(sent, &[])?;
    report.wallet(&replay.reader, &transfer, None, false)?;

    let (prev, _) = dst.block(&to, h - 1, b).await?;
    let (receive, parent) = dst.block(&to, h, b).await?;
    ensure!(parent == prev.hash, "inconsistent destination parent hash");
    let hash = transfer.received(&report, &receive)?;
    let before = Observation::read(&dst, &to, h - 1, &transfer.bank).await?;
    let after = Observation::read(&dst, &to, h, &transfer.bank).await?;
    ensure!(
        BigUint::from_bytes_be(&before.expected) + &transfer.amount
            == BigUint::from_bytes_be(&after.expected),
        "destination block did not credit exactly the packet amount"
    );
    replay.commit(prev, std::slice::from_ref(&before))?;
    replay.commit(receive, std::slice::from_ref(&after))?;
    report.credit_matches = true;
    report.wallet(&replay.reader, &transfer, Some(&hash), false)?;

    for height in report.send_height + 1..=report.acknowledgement_height {
        let (block, parent) = src.block(&from, height, a).await?;
        ensure!(parent == last, "inconsistent source parent hash");
        if height == report.acknowledgement_height {
            report.event(&block, "acknowledge_packet")?;
        }
        last = block.hash.clone();
        replay.commit(block, &[])?;
    }
    report.wallet(&replay.reader, &transfer, Some(&hash), true)?;
    report.blocks = replay.seq;
    if let Some(dir) = record {
        let expected = json!({
            "report":report, "packet":report.id()?, "sender":hex::encode(&transfer.sender),
            "receiver":hex::encode(&transfer.receiver), "denom":after.denom,
            "before":BigUint::from_bytes_be(&before.expected).to_string(),
            "amount":transfer.amount.to_string(),
            "after":BigUint::from_bytes_be(&after.expected).to_string(),
            "send_tx":transfer.tx,"receive_tx":hash,
        });
        serde_json::to_writer(
            std::fs::File::create_new(dir.join("expected.json"))?,
            &expected,
        )?;
    }
    Ok(report)
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::origin::{Attr, Execution};

    fn arguments() -> Vec<String> {
        ["1", "channel-141", "channel-0", "12", "10", "20", "15"]
            .map(String::from)
            .to_vec()
    }

    #[test]
    fn recognizes_source_returns_and_vouchers() -> Result<()> {
        let atom = "ibc/27394FB092D2ECCD56123C74F36E4C1F926001CEADA9CA97EA622B25F41E5EB2";
        assert_eq!(voucher("channel-141", "channel-0", "uatom")?, atom);
        assert_eq!(
            voucher("channel-0", "channel-141", "transfer/channel-0/uatom")?,
            "uatom"
        );
        assert_eq!(
            voucher(
                "channel-7",
                "channel-1",
                "transfer/channel-7/transfer/channel-0/uatom"
            )?,
            atom
        );
        assert_eq!(
            voucher(
                "channel-0",
                "channel-141",
                "transfer/channel-0/factory/issuer/sub"
            )?,
            "factory/issuer/sub"
        );
        assert!(voucher("channel-0", "channel-141", "transfer/channel-0/").is_err());
        Ok(())
    }

    #[test]
    fn packet_identity_requires_both_channels_sequence_and_one_success() -> Result<()> {
        let registry = Registry::load(Path::new("config/chains.json"))?;
        let mut args = arguments();
        let report = Report::parse(&registry, &args)?;
        for (i, wrong) in [
            (0, "2"),
            (2, "channel-33"),
            (3, "0"),
            (4, "16"),
            (5, "0"),
            (6, "400"),
        ] {
            let old = std::mem::replace(&mut args[i], wrong.into());
            assert!(Report::parse(&registry, &args).is_err());
            args[i] = old;
        }
        let mut e = Event {
            kind: "send_packet".into(),
            attributes: [
                ("packet_src_port", "transfer"),
                ("packet_dst_port", "transfer"),
                ("packet_src_channel", "channel-141"),
                ("packet_dst_channel", "channel-0"),
                ("packet_sequence", "12"),
            ]
            .into_iter()
            .map(|(key, v)| Attr {
                key: key.into(),
                value: v.into(),
            })
            .collect(),
        };
        let mut block = Block::default();
        block.executions.push(Execution {
            code: 1,
            hash: "ab".repeat(32),
            events: vec![e.clone()],
        });
        assert!(report.event(&block, "send_packet").is_err());
        block.executions[0].code = 0;
        report.event(&block, "send_packet")?;
        block.executions[0].events.push(e.clone());
        assert!(report.event(&block, "send_packet").is_err());
        e.attributes.push(e.attributes[0].clone());
        block.executions[0].events = vec![e];
        assert!(report.event(&block, "send_packet").is_err());
        Ok(())
    }
}
