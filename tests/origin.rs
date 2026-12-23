use anyhow::Result;
use cosmos_edge::{
    db::Db,
    origin::{
        cctp,
        correlation::{BurnId, Signal},
        registry::Registry,
        *,
    },
    state,
    wire::*,
};
use prost::Message;
use serde_json::json;
use std::path::Path;

fn registry() -> Registry {
    Registry::load(Path::new("examples/registry.json")).unwrap()
}
fn block(id: u32, h: u64) -> Block {
    Block {
        chain_id: id,
        network: registry().chain(id).unwrap().network.clone(),
        height: h,
        time_ms: 1000 * h,
        hash: hex::encode([h as u8; 32]),
        ..Default::default()
    }
}
fn bank(owner: u8, denom: &str, amount: &str) -> Kv {
    Kv {
        store: "bank".into(),
        key: hex::encode([&[2, 20][..], &[owner; 20], denom.as_bytes()].concat()),
        value: hex::encode(amount),
        delete: amount.is_empty(),
    }
}
fn prepare(o: &Origin, input: Input) -> Result<BlockFrame> {
    let f = o.prepare(o.source_seq()? + 1, input)?.unwrap();
    o.confirm(f.global_seq)?;
    Ok(f)
}
fn run(o: &Origin, b: Block) -> Result<BlockFrame> {
    prepare(o, Input::Block(b))
}

#[test]
fn origin_crash_replay_and_drift_detection() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = dir.path().join("origin");
    let open = || Origin::open(&db, registry(), dir.path().join("cdn"));
    let o = open()?;
    let mut b = block(1, 10);
    b.changes.push(bank(3, "uatom", "42"));
    b.changes.push(bank(3, "ibc/NEW", "123"));
    let input = Input::Block(b.clone());
    let frame = o.prepare(1, input.clone())?.unwrap();
    assert_eq!(frame.denom_dict_ver, 2);
    assert!(dir.path().join("cdn/denoms/v2.pb").exists());
    drop(o);
    let o = open()?;
    assert_eq!(o.pending()?, Some(frame));
    assert!(o.prepare(2, input.clone()).is_err());
    assert!(o.confirm(2).is_err());
    o.confirm(1)?;
    assert!(o.prepare(2, input)?.is_none());
    assert!(o.prepare(3, Input::Block(block(1, 12))).is_err());
    let mut bad = block(1, 11);
    bad.changes.push(bank(3, "uatom", "-1"));
    assert!(o.prepare(3, Input::Block(bad)).is_err());
    assert_eq!(o.source_seq()?, 2);
    let mut next = block(1, 11);
    next.changes.push(bank(3, "uatom", ""));
    let f = run(&o, next)?;
    assert_eq!(f.global_seq, 2);
    assert_eq!(f.changes[0].balances[0].amount, [0; 16]);
    Ok(())
}

#[test]
fn comet_staking_rejects_competing_bank_input() -> Result<()> {
    let mut config = registry();
    config
        .chains
        .iter_mut()
        .find(|c| c.id == 5)
        .unwrap()
        .comet_staking = true;
    let dir = tempfile::tempdir()?;
    let o = Origin::open(
        &dir.path().join("origin"),
        config,
        dir.path().join("archive"),
    )?;
    let mut b = block(5, 10);
    b.bank
        .entry(registry().chain(5)?.label(&[1; 20])?)
        .or_default()
        .insert("ucoin".into(), "12".into());
    b.changes.push(bank(1, "ucoin", "12"));
    assert!(run(&o, b.clone()).is_err());
    b.changes.clear();
    let f = run(&o, b)?;
    assert_eq!(f.changes.len(), 1);
    assert_eq!(f.changes[0].balances.len(), 1);
    Ok(())
}

#[test]
fn fallback_and_margin() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let o = Origin::open(
        &dir.path().join("origin"),
        registry(),
        dir.path().join("cdn"),
    )?;
    let owner = registry().chain(5)?.label(&[1; 20])?;
    let mut b = block(5, 10);
    b.bank
        .entry(owner.clone())
        .or_default()
        .insert("ucoin".into(), "9".into());
    run(&o, b)?;
    let mut b = block(5, 11);
    b.bank.entry(owner).or_default();
    assert_eq!(run(&o, b)?.changes[0].balances[0].amount, [0; 16]);
    let mut b = block(4, 1);
    b.changes.push(Kv {
        store: "exchange".into(),
        key: hex::encode([&[0xab][..], &[7; 20], &[8; 12], b"inj"].concat()),
        value: hex::encode(b"\x0a\x013\x12\x015"),
        delete: false,
    });
    b.changes.push(bank(7, "erc20:demo", "100"));
    let f = run(&o, b)?;
    assert_eq!(f.changes.len(), 1);
    assert_eq!(f.changes[0].addr_key, state::address(60, &[7; 20])?);
    assert_eq!(f.changes[0].subaccounts[0].nonce, [8; 12]);
    assert_eq!(f.changes[0].subaccounts[0].total, 5u128.to_be_bytes());
    assert_eq!(f.changes[0].balances.len(), 1);
    let owner = registry().chain(3)?.label(&[5; 20])?;
    let mut id = vec![10, owner.len() as u8];
    id.extend(owner.as_bytes());
    id.extend([16, 9]);
    let mut value = vec![10, id.len() as u8];
    value.extend(&id);
    value.extend([18, 4, 18, 2, 3, 55]);
    let mut b = block(3, 15);
    b.changes.push(Kv {
        store: "subaccounts".into(),
        key: hex::encode([&b"SA:"[..], &id].concat()),
        value: hex::encode(value),
        delete: false,
    });
    let f = run(&o, b)?;
    let s = &f.changes[0].subaccounts[0];
    assert!(s.negative);
    assert_eq!(s.total, 55u128.to_be_bytes());
    assert_eq!(s.nonce[11], 9);
    Ok(())
}

fn attr(key: &str, val: &str) -> Attr {
    Attr {
        key: key.into(),
        value: val.into(),
    }
}
fn log_event(log: cctp::Log) -> Event {
    Event {
        kind: "tx_log".into(),
        attributes: vec![attr("txLog", &serde_json::to_string(&log).unwrap())],
    }
}
fn padded(raw: &[u8]) -> Vec<u8> {
    [vec![0; 32 - raw.len()], raw.to_vec()].concat()
}
fn hex0(raw: &[u8]) -> String {
    format!("0x{}", hex::encode(raw))
}
fn mint(nonce: &str) -> Result<Event> {
    let mut body = vec![0; 228];
    body[3] = 1;
    body[16..36].copy_from_slice(&cctp::unhex(cctp::evm_source(6)?.1)?);
    body[48..68].fill(7);
    body[99] = 100;
    received_log(nonce, body)
}
fn received_log(nonce: &str, body: Vec<u8>) -> Result<Event> {
    let length = body.len();
    let mut data = [
        padded(&[6]),
        padded(&cctp::unhex(cctp::MESSENGER)?),
        padded(&[96]),
        padded(&(length as u32).to_be_bytes()),
        body,
    ]
    .concat();
    data.resize(128 + length.next_multiple_of(32), 0);
    Ok(log_event(cctp::Log {
        address: cctp::TRANSMITTER.into(),
        topics: vec![
            cctp::topic(cctp::RECEIVE_EVENT),
            hex0(&[0; 32]),
            nonce.into(),
            hex0(&padded(&1000u32.to_be_bytes())),
        ],
        data: hex0(&data),
        ..Default::default()
    }))
}
fn packet(kind: &str, seq: &str) -> Result<Event> {
    let data = json!({"sender":registry().chain(4)?.label(&[7;20])?,"receiver":registry().chain(2)?.label(&[8;20])?,"amount":"100","denom":"erc20:demo"});
    Ok(Event {
        kind: kind.into(),
        attributes: vec![
            attr("packet_src_port", "transfer"),
            attr("packet_src_channel", "channel-8"),
            attr("packet_dst_channel", "channel-9"),
            attr("packet_sequence", seq),
            attr("packet_data", &data.to_string()),
            attr("packet_ack", r#"{"result":"AQ=="}"#),
        ],
    })
}
fn external(time_ms: u64, s: Signal) -> Input {
    Input::External {
        time_ms,
        signals: vec![s],
    }
}
fn with_events(id: u32, events: Vec<Event>) -> Block {
    let mut b = block(id, 20);
    b.executions.push(Execution {
        hash: b.hash.clone(),
        events,
        code: 0,
    });
    b
}

#[path = "cctp/pipeline.rs"]
mod cctp_pipeline;

fn track_base_to_osmosis(
    burn_input: Input,
    attestation_input: Input,
    received: Event,
    typed_result: bool,
) -> Result<()> {
    let dir = tempfile::tempdir()?;
    let o = Origin::open(
        &dir.path().join("origin"),
        registry(),
        dir.path().join("cdn"),
    )?;
    let edge = Db::open(&dir.path().join("replica"))?;
    let source = state::address(60, &[9; 20])?;
    let recipient = state::address(118, &[8; 20])?;
    let mut q = SyncRequest {
        addr_keys: vec![source],
        include_journeys: true,
        ..Default::default()
    };
    let first = prepare(&o, burn_input)?;
    assert_eq!(first.journeys[0].addr_keys.len(), 2);
    let uid = first.journeys[0].uid.clone();
    state::apply(&edge, first)?;
    assert_eq!(
        state::sync(&edge, &q)?.active_journeys[0].stage,
        "BURNED_ON_SOURCE"
    );
    let ready = prepare(&o, attestation_input)?;
    state::apply(&edge, ready)?;
    assert_eq!(
        state::sync(&edge, &q)?.active_journeys[0].stage,
        "ATTESTATION_READY"
    );
    let transfer = log_event(cctp::Log {
        address: hex0(&[0x11; 20]),
        topics: vec![
            cctp::topic(cctp::TRANSFER_EVENT),
            hex0(&[0; 32]),
            hex0(&padded(&[7; 20])),
        ],
        data: hex0(&padded(&[100])),
        ..Default::default()
    });
    let mut b = with_events(4, vec![received, packet("send_packet", "42")?, transfer]);
    if typed_result {
        // The node supplies the results but no synthetic tx_log events.
        let tx = &mut b.executions[0];
        b.sdk_results.push(cctp_pipeline::sdk_result(&tx.events)?);
        tx.events.retain(|event| event.kind != "tx_log");
    }
    b.changes.push(bank(7, "erc20:demo", "100"));
    let frame = run(&o, b)?;
    assert_eq!(frame.changes[0].balances.len(), 1);
    state::apply(&edge, frame)?;
    q.addr_keys.push(recipient);
    let sync = state::sync(&edge, &q)?;
    assert_eq!(sync.active_journeys.len(), 1);
    assert_eq!(sync.active_journeys[0].stage, "IBC_IN_FLIGHT");
    assert_eq!(sync.active_journeys[0].uid, uid);
    let mut b = with_events(2, vec![packet("write_acknowledgement", "42")?]);
    b.changes.push(bank(8, "ibc/USDC", "100"));
    state::apply(&edge, run(&o, b)?)?;
    q.known_global_seq = 3;
    let r = state::sync(&edge, &q)?;
    assert!(r.active_journeys.is_empty());
    assert_eq!(r.recent_journeys.len(), 1);
    assert_eq!(r.recent_journeys[0].stage, "COMPLETED");
    assert_eq!(r.recent_journeys[0].uid, uid);
    assert_eq!(r.chains[0].balances[0].amount, 100u128.to_be_bytes());
    assert!(!r.recent_journeys[0].ibc_acknowledged);
    let mut ack = block(4, 21);
    ack.executions.push(Execution {
        hash: ack.hash.clone(),
        code: 0,
        events: vec![packet("acknowledge_packet", "42")?],
    });
    let frame = run(&o, ack)?;
    let sender = state::address(60, &[7; 20])?;
    let history = frame.changes.iter().find(|c| c.addr_key == sender).unwrap();
    assert_eq!(history.transactions.len(), 1);
    assert_eq!(history.transactions[0].height, 21);
    state::apply(&edge, frame)?;
    let end = state::sync(&edge, &q)?;
    assert_eq!(end.recent_journeys.len(), 1);
    assert_eq!(end.recent_journeys[0].uid, uid);
    assert!(end.recent_journeys[0].ibc_acknowledged);
    Ok(())
}

#[test]
fn ambiguous_packet_and_out_of_order_receipt() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let o = Origin::open(
        &dir.path().join("origin"),
        registry(),
        dir.path().join("cdn"),
    )?;
    run(
        &o,
        with_events(2, vec![packet("write_acknowledgement", "42")?]),
    )?;
    let f = run(
        &o,
        with_events(
            4,
            vec![
                mint(&hex0(&[3; 32]))?,
                packet("send_packet", "42")?,
                packet("send_packet", "43")?,
            ],
        ),
    )?;
    assert_eq!(f.journeys.len(), 3);
    assert!(
        f.journeys
            .iter()
            .all(|j| j.ibc_id.is_empty() || j.cctp_id.is_empty())
    );
    assert!(
        f.journeys
            .iter()
            .any(|j| j.ibc_id.ends_with(b"/42") && j.terminal)
    );
    Ok(())
}

#[test]
fn legacy_bank_value() -> Result<()> {
    let bytes = project::Coin {
        denom: "uatom".into(),
        amount: "100".into(),
    }
    .encode_to_vec();
    assert_eq!(project::bank_value("uatom", &bytes)?, 100u128.to_be_bytes());
    assert!(project::bank_value("wrong", &bytes).is_err());
    Ok(())
}

#[test]
fn seeded_same_height_chunks_and_tip_barrier() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("seed");
    let root = dir.path().join("objects");
    let mut r = registry();
    r.chains.iter_mut().for_each(|c| c.enabled = c.id == 1);
    let chunk = |n, h| {
        let mut b = block(1, h);
        b.changes.push(bank(n, "uatom", "10"));
        serde_json::to_string(&Input::Block(b)).unwrap()
    };
    let data = format!("{}\n{}", chunk(1, 5), chunk(2, 6));
    assert!(seed(&path, r.clone(), root.clone(), data.as_bytes()).is_err());
    assert!(!path.exists());
    let data = format!("{}\n{}", chunk(1, 5), chunk(2, 5));
    assert!(seed(&path, r.clone(), root.clone(), data.as_bytes()).is_err());
    assert!(!path.exists());
    use sha2::{Digest, Sha256};
    let digest = hex::encode(Sha256::digest(format!("{data}\n").as_bytes()));
    let seal = json!({"complete_chain":1,"chunks":2,"sha256":digest});
    let data = format!("{data}\n{seal}");
    seed(&path, r.clone(), root.clone(), data.as_bytes())?;
    let db = Db::open(&path)?;
    let q = SyncRequest {
        addr_keys: vec![
            state::address(118, &[1; 20])?,
            state::address(118, &[2; 20])?,
        ],
        ..Default::default()
    };
    assert_eq!(state::sync(&db, &q)?.chains.len(), 2);
    drop(db);
    let o = Origin::open(&path, r, root)?;
    assert_eq!(run(&o, block(1, 6))?.global_seq, 2);
    Ok(())
}

#[test]
fn relay_receipt_progression_and_late_attestation() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let origin = Origin::open(
        &dir.path().join("origin"),
        registry(),
        dir.path().join("objects"),
    )?;
    let edge = Db::open(&dir.path().join("edge"))?;
    let nonce = hex0(&[2; 32]);
    let q = SyncRequest {
        addr_keys: vec![state::address(118, &[8; 20])?],
        include_journeys: true,
        ..Default::default()
    };
    state::apply(
        &edge,
        run(
            &origin,
            with_events(4, vec![mint(&nonce)?, packet("send_packet", "9")?]),
        )?,
    )?;
    state::apply(
        &edge,
        run(&origin, with_events(2, vec![packet("recv_packet", "9")?]))?,
    )?;
    let received = state::sync(&edge, &q)?.active_journeys.remove(0);
    assert_eq!(received.stage, "AWAITING_ACK");
    assert_eq!(received.ibc_send_height, 20);
    assert_eq!(received.ibc_send_tx, hex::encode([20; 32]));
    let mut ack = block(2, 21);
    ack.executions.push(Execution {
        hash: ack.hash.clone(),
        code: 0,
        events: vec![packet("write_acknowledgement", "9")?],
    });
    state::apply(&edge, run(&origin, ack)?)?;
    let completed = state::sync(&edge, &q)?.recent_journeys.remove(0);
    assert_eq!(completed.ibc_ack_height, 21);
    assert_eq!(completed.ibc_ack_tx, hex::encode([21; 32]));
    assert!(!completed.ibc_acknowledged);
    let burn = BurnId {
        domain: 6,
        tx: hex0(&[3; 32]),
        index: 3,
    };
    let attested = prepare(
        &origin,
        external(22000, Signal::Attestation { burn, nonce }),
    )?;
    state::apply(&edge, attested)?;
    let after = state::sync(&edge, &q)?;
    assert_eq!(after.recent_journeys.len(), 1);
    assert_ne!(completed.uid, after.recent_journeys[0].uid);
    let mut processed = block(4, 21);
    let mut event = packet("acknowledge_packet", "9")?;
    event.attributes.retain(|a| a.key != "packet_ack");
    processed.executions.push(Execution {
        hash: processed.hash.clone(),
        code: 0,
        events: vec![event],
    });
    state::apply(&edge, run(&origin, processed)?)?;
    let finished = state::sync(&edge, &q)?;
    assert_eq!(finished.recent_journeys.len(), 1);
    assert!(finished.recent_journeys[0].ibc_acknowledged);
    assert_eq!(finished.recent_journeys[0].stage, "COMPLETED");
    Ok(())
}

#[test]
fn redundant_source_catches_up_without_rewinding_any_tip() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let o = Origin::open(
        &dir.path().join("origin"),
        registry(),
        dir.path().join("objects"),
    )?;
    for h in 100..103 {
        run(&o, block(1, h))?;
    }
    let mut conflict = block(1, 100);
    conflict.hash = hex::encode([99; 32]);
    assert!(o.prepare(4, Input::Block(conflict)).is_err());
    assert!(o.prepare(4, Input::Block(block(1, 99))).is_err());
    assert!(o.prepare(4, Input::Block(block(1, 100)))?.is_none());
    assert_eq!(o.source_seq()?, 4);
    assert_eq!(run(&o, block(1, 103))?.global_seq, 4);
    Ok(())
}

#[test]
fn failed_frame_cannot_consume_an_immutable_denom_version() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let objects = dir.path().join("objects");
    let o = Origin::open(&dir.path().join("origin"), registry(), objects.clone())?;
    run(&o, block(1, 1))?;
    let mut bad = block(1, 2);
    bad.time_ms = 1;
    bad.changes.push(bank(3, "bad", "9"));
    assert!(o.prepare(2, Input::Block(bad)).is_err());
    assert!(!objects.join("denoms/v2.pb").exists());
    let mut unknown = registry().dictionary;
    unknown.version = 2;
    let mut added = unknown.entries[0].clone();
    added.denom_id = unknown.entries.len() as u32 + 1;
    added.chain_id = 500;
    unknown.entries.push(added);
    assert!(
        o.prepare(
            2,
            Input::Metadata {
                time_ms: 1000,
                dictionary: unknown
            }
        )
        .is_err()
    );
    for h in 2..5 {
        let mut b = block(1, h);
        b.changes.push(bank(3, &format!("asset{h}"), "9"));
        let f = run(&o, b)?;
        assert_eq!(f.denom_dict_ver as u64, h);
        assert!(objects.join(format!("denoms/v{h}.pb")).is_file());
    }
    Ok(())
}

#[test]
fn exchange_legacy_decimal_and_bank_support_large_integer_coefficients() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let mut r = Registry::load(Path::new("config/chains.json"))?;
    let inj = r.chains.iter_mut().find(|c| c.id == 4).unwrap();
    inj.enabled = true;
    assert_eq!(inj.deposit_prefix, "01");
    let db = tmp.path().join("origin");
    let o = Origin::open(&db, r, tmp.path().join("cdn"))?;
    let mut b = block(4, 1);
    b.network = "injective-1".into();
    let thousand_inj = format!("1{}", "0".repeat(39));
    let mut deposit = vec![10, 1, b'1', 18, 40];
    deposit.extend_from_slice(thousand_inj.as_bytes());
    b.changes.push(Kv {
        store: "exchange".into(),
        key: hex::encode([&[1][..], &[7; 20], &[0; 12], b"inj"].concat()),
        value: hex::encode(deposit),
        delete: false,
    });
    let max = (num_bigint::BigUint::from(1u8) << 256usize) - 1usize;
    b.changes.push(bank(7, "inj", &max.to_string()));
    let f = run(&o, b)?;
    drop(o);
    let db = Db::open(&db)?;
    let p = state::sync(
        &db,
        &SyncRequest {
            addr_keys: vec![f.changes[0].addr_key.clone()],
            ..Default::default()
        },
    )?;
    let total = &p.chains[0].subaccounts[0].total;
    assert_eq!(total.len(), 32);
    assert_eq!(
        num_bigint::BigUint::from_bytes_be(total).to_string(),
        thousand_inj
    );
    assert_eq!(p.chains[0].balances[0].amount, [255; 32]);
    assert!(project::parse_integer(&(max + 1usize).to_string()).is_err());
    Ok(())
}

#[test]
fn candidate_registry_keeps_ids_stable_and_starts_disabled() -> Result<()> {
    let r = Registry::load(Path::new("config/chains.json"))?;
    assert_eq!(r.chains.len(), 30);
    let provenance: serde_json::Value =
        serde_json::from_slice(&std::fs::read("config/provenance.json")?)?;
    let reserved = provenance["reserved_chain_ids"].as_array().unwrap();
    for chain in &r.chains {
        assert!(!chain.enabled && !reserved.contains(&json!(chain.id)));
        assert!(
            r.dictionary
                .entries
                .iter()
                .any(|e| e.chain_id == chain.id && e.raw_denom == chain.bond)
        );
    }
    let temp = tempfile::tempdir()?;
    cosmos_edge::archive::dictionary(temp.path(), r.dictionary)?;
    Ok(())
}
#[test]
fn voucher_metadata_follows_the_verified_local_channel_and_bank_hash() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut config = registry();
    let hash = "ibc/27394FB092D2ECCD56123C74F36E4C1F926001CEADA9CA97EA622B25F41E5EB2";
    config.chains[0]
        .channels
        .insert("transfer/channel-141".into(), 2);
    config.chains[1]
        .channels
        .insert("transfer/channel-0".into(), 1);
    let cdn = dir.path().join("cdn");
    let open = || Origin::open(&dir.path().join("origin"), config.clone(), cdn.clone());
    let o = open()?;
    let mut b = block(2, 10);
    b.changes.push(bank(7, hash, "7000000"));
    // Same amount and a different trace hash do not inherit a display scale.
    let unknown = format!("ibc/{}", "01".repeat(32));
    b.changes.push(bank(8, &unknown, "7000000"));
    let frame = run(&o, b)?;
    assert_eq!(frame.denom_dict_ver, 2);
    let dict = DenomDictionary::decode(std::fs::read(cdn.join("denoms/v2.pb"))?.as_slice())?;
    let voucher = dict.entries.iter().find(|e| e.raw_denom == hash).unwrap();
    assert_eq!(voucher.chain_id, 2);
    assert_eq!(voucher.symbol, "ATOM");
    assert_eq!(voucher.decimals, 6);
    assert_eq!(voucher.ibc_trace, "transfer/channel-0/uatom");
    let other = dict
        .entries
        .iter()
        .find(|e| e.raw_denom == unknown)
        .unwrap();
    assert!(other.symbol.is_empty() && other.ibc_trace.is_empty());
    drop(o);
    let o = open()?;
    let mut next = block(2, 11);
    next.changes.push(bank(7, hash, "9000000"));
    let frame = run(&o, next)?;
    assert_eq!(frame.denom_dict_ver, 2);
    assert_eq!(frame.changes[0].balances[0].denom_id, voucher.denom_id);
    drop(o);
    let mut unverified = config;
    unverified.chains[0].channels.clear();
    let other_cdn = dir.path().join("unverified-cdn");
    let o = Origin::open(
        &dir.path().join("unverified"),
        unverified,
        other_cdn.clone(),
    )?;
    let mut b = block(2, 1);
    b.changes.push(bank(7, hash, "1"));
    run(&o, b)?;
    let dict = DenomDictionary::decode(std::fs::read(other_cdn.join("denoms/v2.pb"))?.as_slice())?;
    let asset = dict.entries.last().unwrap();
    assert_eq!(asset.raw_denom, hash);
    assert!(asset.symbol.is_empty() && asset.ibc_trace.is_empty());
    Ok(())
}
#[test]
fn metadata_is_atomic_and_only_returns_missing_or_changed_rows() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let config = registry();
    let mut dict = config.dictionary.clone();
    let o = Origin::open(&dir.path().join("origin"), config, dir.path().join("cdn"))?;
    let db = Db::open(&dir.path().join("reader"))?;
    let mut b = block(1, 10);
    b.changes.push(bank(3, "uatom", "42"));
    let initial = run(&o, b)?;
    assert_eq!(initial.denom_changes, dict.entries);
    let mut query = SyncRequest {
        addr_keys: vec![state::address(118, &[3; 20])?],
        include_denoms: true,
        ..Default::default()
    };
    let mut out_of_order = initial.clone();
    out_of_order.denom_changes.swap(1, 2);
    assert!(state::apply(&db, out_of_order).is_err());
    state::apply(&db, initial)?;
    let r = state::sync(&db, &query)?;
    assert!(r.denoms_current);
    assert_eq!(r.denoms, dict.entries[0..1]);
    query.known_denom_ids = vec![1];
    query.known_denom_dict_ver = 1;
    query.known_global_seq = r.global_seq;
    let mut b = block(1, 11);
    b.changes.push(bank(3, "uatom", "45"));
    let next = run(&o, b)?;
    assert_eq!(next.denom_count, 0);
    assert!(next.denom_changes.is_empty());
    state::apply(&db, next)?;
    let r = state::sync(&db, &query)?;
    assert!(r.denoms_current && r.denoms.is_empty());
    assert_eq!(r.status, 1);
    query.known_global_seq = r.global_seq;
    dict.version = 2;
    dict.entries[0].symbol = "changed".into();
    dict.entries[1].symbol = "unrelated".into();
    let patch = prepare(
        &o,
        Input::Metadata {
            time_ms: 12000,
            dictionary: dict.clone(),
        },
    )?;
    assert_eq!(patch.denom_changes, dict.entries[..2]);
    let mut forged = patch.clone();
    forged.denom_changes[1].decimals = 4;
    assert!(state::apply(&db, forged).is_err());
    assert_eq!(state::sync(&db, &query)?.status, 0);
    let mut missing = patch.clone();
    missing.denom_count += 1;
    assert!(state::apply(&db, missing).is_err());
    state::apply(&db, patch)?;
    let r = state::sync(&db, &query)?;
    assert!(r.chains.is_empty() && r.denoms_current);
    assert_eq!(r.denoms, dict.entries[..1]);
    query.known_global_seq = r.global_seq;
    query.known_denom_dict_ver = r.denom_dict_ver;
    let mut b = block(1, 12);
    b.changes.push(bank(3, "uother", "3"));
    let next = run(&o, b)?;
    assert_eq!(next.denom_changes.len(), 1);
    state::apply(&db, next)?;
    let r = state::sync(&db, &query)?;
    assert_eq!(r.denoms.len(), 1);
    assert_eq!(r.denoms[0].raw_denom, "uother");
    assert!(r.denoms_current);
    // Fully upgraded clients can still use a legacy replica and vice versa.
    let mut old = run(&o, block(1, 13))?;
    old.denom_dict_ver += 1;
    state::apply(&db, old)?;
    assert!(!state::sync(&db, &query)?.denoms_current);
    query.known_denom_ids = vec![1, 1];
    assert!(state::sync(&db, &query).is_err());
    query.known_denom_ids = (1..=129).collect();
    assert!(state::sync(&db, &query).is_err());
    Ok(())
}
