use super::*;
use crate::db::Db;

const DAY: u64 = 86_400_000;

fn packet(n: u64) -> Packet {
    Packet {
        source: 4,
        port: "transfer".into(),
        channel: "channel-0".into(),
        sequence: n,
    }
}
fn send(n: u64) -> Signal {
    Signal::Send {
        packet: packet(n),
        tx: "send".into(),
        participants: vec![vec![1; 16]],
    }
}
fn ack(n: u64) -> Signal {
    Signal::Acknowledged { packet: packet(n) }
}
fn receipt(n: u64, outcome: Outcome) -> Signal {
    Signal::Receipt {
        packet: packet(n),
        tx: "receipt".into(),
        write_ack: matches!(outcome, Outcome::Completed | Outcome::AwaitingRefund),
        outcome,
    }
}
fn record(tx: &Tx<'_>, n: u64) -> Result<bool> {
    Ok(tx.get(Table::Origin, packet(n).id()?.as_bytes())?.is_some())
}
fn count(tx: &Tx<'_>, prefix: &[u8]) -> Result<usize> {
    let mut n = 0;
    tx.scan(Table::Origin, prefix, |_, _| {
        n += 1;
        Ok(true)
    })?;
    Ok(n)
}

#[test]
fn only_settled_ibc_records_expire_and_both_ends_can_arrive_first() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = Db::open(dir.path())?;
    let mut tx = db.begin(true)?;
    correlate(
        &mut tx,
        vec![
            receipt(1, Outcome::Completed),
            send(1),
            ack(1),
            send(2),
            receipt(2, Outcome::TimedOut),
            send(3),
            receipt(3, Outcome::AwaitingRefund),
            ack(3),
            send(4),
            receipt(4, Outcome::Completed),
            ack(5),
            send(5),
            send(6),
            receipt(6, Outcome::AwaitingRefund),
            send(7),
            receipt(7, Outcome::Received),
            receipt(8, Outcome::TimedOut),
            send(9),
        ],
        50,
        1,
    )?;
    assert_eq!(count(&tx, b"retire/")?, 3);
    correlate(&mut tx, vec![], 50 + DAY - 1, 2)?;
    assert_eq!(count(&tx, b"ibc/")?, 9);
    // No expiry from an off-chain observer's clock.
    correlate(&mut tx, vec![], 50 + DAY, 0)?;
    assert_eq!(count(&tx, b"ibc/")?, 9);
    correlate(&mut tx, vec![], 50 + DAY, 3)?;
    for n in 1..=9 {
        assert_eq!(record(&tx, n)?, n > 3);
    }
    correlate(
        &mut tx,
        vec![ack(4), receipt(5, Outcome::Completed), send(8)],
        100 + DAY,
        4,
    )?;
    assert_eq!(count(&tx, b"retire/")?, 3);
    correlate(&mut tx, vec![], 100 + 2 * DAY, 5)?;
    for n in 1..=9 {
        assert_eq!(record(&tx, n)?, matches!(n, 6 | 7 | 9));
    }
    assert_eq!(count(&tx, b"retire/")?, 0);
    Ok(())
}

#[test]
fn bounded_cleanup_is_atomic_and_continues_after_restart() -> Result<()> {
    let dir = tempfile::tempdir()?;
    {
        let db = Db::open(dir.path())?;
        let mut tx = db.begin(true)?;
        let paths = (1..=139)
            .flat_map(|n| [send(n), receipt(n, Outcome::TimedOut)])
            .collect();
        correlate(&mut tx, paths, 100, 1)?;
        tx.commit()?;
        let mut tx = db.begin(true)?;
        correlate(&mut tx, vec![], 100 + DAY, 2)?;
        assert_eq!(count(&tx, b"ibc/")?, 11);
        // Drop the transaction to simulate an aborted block.
    }
    let db = Db::open(dir.path())?;
    let mut tx = db.begin(true)?;
    assert_eq!(count(&tx, b"retire/")?, 139);
    correlate(&mut tx, vec![], 100 + DAY, 2)?;
    assert_eq!(count(&tx, b"retire/")?, 11);
    tx.commit()?;
    let mut tx = db.begin(true)?;
    correlate(&mut tx, vec![], 101 + DAY, 3)?;
    assert_eq!(count(&tx, b"ibc/")?, 0);
    assert_eq!(count(&tx, b"retire/")?, 0);
    Ok(())
}

#[test]
fn cctp_relink_cancels_expiry_and_keeps_compact_deduplication_receipts() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let burn = BurnId {
        domain: 6,
        tx: format!("0x{}", "13".repeat(32)),
        index: 3,
    };
    let nonce = "ab".repeat(32);
    let mint = Signal::Mint {
        domain: 6,
        nonce: nonce.clone(),
        tx: "send".into(),
        packet: Some(packet(1)),
        participants: vec![vec![1; 16]],
    };
    let observed = Signal::Burn {
        burn: burn.clone(),
        participants: vec![vec![3; 16], vec![1; 16]],
    };
    let ready = Signal::Attestation {
        burn: burn.clone(),
        nonce: nonce.clone(),
    };
    let db = Db::open(dir.path())?;
    let mut tx = db.begin(true)?;
    correlate(&mut tx, vec![receipt(1, Outcome::Completed), ack(1)], 1, 1)?;
    // The send and mint arrive in the same finalized transaction.
    correlate(&mut tx, vec![send(1), mint], 2, 2)?;
    assert_eq!(count(&tx, b"retire/")?, 0);
    correlate(&mut tx, vec![ready.clone()], 3, 0)?;
    correlate(&mut tx, vec![], DAY + 10, 3)?;
    assert!(record(&tx, 1)?);
    let events = correlate(&mut tx, vec![observed.clone()], DAY + 11, 0)?;
    assert!(
        events
            .iter()
            .any(|j| j.stage == "COMPLETED" && j.addr_keys.len() == 2)
    );
    assert_eq!(count(&tx, b"retire/")?, 1);
    correlate(&mut tx, vec![], 2 * DAY + 11, 4)?;
    for prefix in [b"ibc/".as_slice(), b"cctp/", b"burn/", b"retire/"] {
        assert_eq!(count(&tx, prefix)?, 0);
    }
    assert_eq!(count(&tx, b"settled/")?, 2);
    tx.commit()?;
    drop(db);
    let db = Db::open(dir.path())?;
    let mut tx = db.begin(true)?;
    assert!(correlate(&mut tx, vec![ready, observed], 5 * DAY, 0)?.is_empty());
    assert_eq!(count(&tx, b"burn/")?, 0);
    let conflict = Signal::Burn {
        burn: burn.clone(),
        participants: vec![vec![7; 16]],
    };
    assert!(correlate(&mut tx, vec![conflict], 5 * DAY, 0).is_err());
    let wrong = Signal::Attestation {
        burn: burn.clone(),
        nonce: "99".repeat(32),
    };
    assert!(correlate(&mut tx, vec![wrong], 5 * DAY, 0).is_err());
    let wrong = Signal::Attestation {
        burn: BurnId { index: 8, ..burn },
        nonce,
    };
    assert!(correlate(&mut tx, vec![wrong], 5 * DAY, 0).is_err());
    Ok(())
}
