use anyhow::Result;
use cosmos_edge::{archive, db::Db, state, wire::*};
use prost::Message;
use sha2::{Digest, Sha256};

fn frame(n: u64) -> BlockFrame {
    BlockFrame {
        global_seq: n,
        chain_id: 1,
        height: n,
        time_ms: n * 1000,
        ..Default::default()
    }
}
fn request(since: u64) -> SyncRequest {
    SyncRequest {
        addr_keys: vec![vec![2; 16]],
        known_global_seq: since,
        include_journeys: true,
        include_history: true,
        ..Default::default()
    }
}
fn delta() -> ChainDelta {
    ChainDelta {
        chain_id: 1,
        addr_key: vec![2; 16],
        ..Default::default()
    }
}
fn stake() -> Stake {
    Stake {
        kind: "DELEGATION".into(),
        validator: vec![3; 20],
        shares: "50.2".into(),
        start_ratio: "0.1".into(),
        denom_id: 1,
        ..Default::default()
    }
}
fn rate(r: &str) -> ValRewardRate {
    ValRewardRate {
        validator: vec![3; 20],
        chain_id: 1,
        denom_id: 1,
        reward_ratio: r.as_bytes().to_vec(),
        commission_bps: 20,
        ..Default::default()
    }
}

#[test]
fn local_rewards_and_nonce_isolation() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = Db::open(dir.path())?;
    let mut f = frame(1);
    let mut c = delta();
    c.staking.push(stake());
    for n in 1..=2 {
        c.subaccounts.push(Subaccount {
            nonce: vec![n; 12],
            denom_id: 2,
            available: 1u128.to_be_bytes().to_vec(),
            total: 2u128.to_be_bytes().to_vec(),
            ..Default::default()
        })
    }
    f.changes.push(c);
    f.val_rates.push(rate("0.1"));
    state::apply(&db, f)?;
    let full = state::sync(&db, &request(0))?;
    assert_eq!(full.chains[0].subaccounts.len(), 2);
    assert_eq!(full.val_rates, [rate("0.1")]);
    let mut f = frame(2);
    f.val_rates.push(rate("0.25"));
    let changes = state::apply(&db, f)?;
    assert_eq!(changes.keys.len(), 1);
    assert_eq!(changes.keys.first().unwrap().len(), 26);
    let diff = state::sync(&db, &request(1))?;
    assert!(diff.chains.is_empty());
    assert_eq!(diff.val_rates, [rate("0.25")]);
    let mut other = request(1);
    other.addr_keys[0].fill(7);
    assert_eq!(state::sync(&db, &other)?.status, 0);
    let mut f = frame(3);
    let mut c = delta();
    c.staking.push(Stake {
        shares: String::new(),
        ..stake()
    });
    f.changes.push(c);
    state::apply(&db, f)?;
    assert!(
        state::sync(&db, &request(2))?.chains[0].staking[0]
            .shares
            .is_empty()
    );
    assert!(state::sync(&db, &request(0))?.val_rates.is_empty());
    Ok(())
}

#[test]
fn linked_history_seals_before_commit() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = Db::open(&dir.path().join("db"))?;
    for n in 1..=2 {
        let mut f = frame(n);
        let mut c = delta();
        for i in 0..51 {
            c.transactions.push(TxSummary {
                chain_id: 1,
                height: n,
                index: i,
                tx_hash: vec![i as u8; 32],
                ..Default::default()
            });
        }
        f.changes.push(c);
        state::apply_to(&db, f, Some(dir.path()))?;
    }
    let head = state::sync(&db, &request(0))?.history.remove(0);
    assert_eq!(head.sealed, 2);
    assert_eq!(head.entries.len(), 2);
    let mut hash = head.latest_bucket;
    for index in [1, 0] {
        let bytes = zstd::decode_all(std::fs::File::open(
            dir.path()
                .join(format!("history/{}.pb.zst", hex::encode(&hash))),
        )?)?;
        assert_eq!(Sha256::digest(&bytes).to_vec(), hash);
        let bucket = HistoryBucket::decode(&bytes[..])?;
        assert_eq!(bucket.number, index);
        assert_eq!(bucket.entries.len(), 50);
        hash = bucket.previous_bucket;
    }
    assert!(hash.is_empty());
    Ok(())
}

#[test]
fn versioned_metadata_and_immutable_identity() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut d = DenomDictionary {
        version: 1,
        entries: vec![DenomMeta {
            denom_id: 1,
            chain_id: 1,
            raw_denom: "ucoin".into(),
            decimals: 6,
            lifecycle: "ACTIVE".into(),
            ..Default::default()
        }],
    };
    archive::dictionary(dir.path(), d.clone())?;
    archive::dictionary(dir.path(), d.clone())?;
    d.version = 2;
    d.entries[0].decimals = 8;
    assert!(archive::dictionary(dir.path(), d.clone()).is_err());
    d.entries[0].decimals = 6;
    d.entries[0].lifecycle = "DEPRECATED_MIGRATE".into();
    archive::dictionary(dir.path(), d)?;
    Ok(())
}

#[test]
fn bucket_threshold_and_health_controls() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = Db::open(dir.path())?;
    let mut f = frame(1);
    for i in 0..6 {
        let mut c = delta();
        c.addr_key[2] = if i == 5 { 0x10 } else { i };
        c.balances.push(Balance {
            denom_id: 1,
            amount: 1u128.to_be_bytes().to_vec(),
        });
        f.changes.push(c);
    }
    state::apply(&db, f)?;
    assert_eq!(
        state::bucket(&db, 0x02020, 5, 64)?.unwrap().accounts.len(),
        5
    );
    assert!(state::bucket(&db, 0x02021, 5, 64)?.is_none());
    state::apply(
        &db,
        BlockFrame {
            global_seq: 2,
            mark_degraded: vec![1],
            ..Default::default()
        },
    )?;
    let diff = state::sync(&db, &request(1))?;
    assert_eq!(diff.degraded_chains, [1]);
    assert_eq!(diff.status, 1);
    state::apply(
        &db,
        BlockFrame {
            global_seq: 3,
            mark_healthy: vec![1],
            ..Default::default()
        },
    )?;
    assert!(state::sync(&db, &request(2))?.degraded_chains.is_empty());
    Ok(())
}

#[test]
fn browser_vectors() -> Result<()> {
    for v in serde_json::from_str::<Vec<serde_json::Value>>(include_str!("address.json"))? {
        let raw = hex::decode(v["input"].as_str().unwrap())?;
        assert_eq!(
            hex::encode(state::address(
                v["coin"].as_u64().unwrap().try_into()?,
                &raw
            )?),
            v["key"]
        );
    }
    Ok(())
}
