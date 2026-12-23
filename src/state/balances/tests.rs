use super::*;
use crate::db::Db;
use std::collections::BTreeMap;

const OWNER: &[u8; 16] = &[42; 16];

fn coin(id: u32, amount: Vec<u8>) -> Balance {
    Balance {
        denom_id: id,
        amount,
    }
}

type Model = BTreeMap<Id, (u64, Vec<u8>)>;

fn check(tx: &Tx<'_>, expected: &Model, only: Option<u16>) -> Result<()> {
    let mut observed = Model::new();
    visit(tx, OWNER, only, |chain, denom, value, seq| {
        let id = (chain, denom);
        assert!(observed.last_key_value().is_none_or(|(last, _)| *last < id));
        observed.insert(id, (seq, value.to_vec()));
        Ok(())
    })?;
    let mut wanted = expected.clone();
    wanted.retain(|id, _| only.is_none_or(|chain| id.0 == chain));
    assert_eq!(observed, wanted);
    Ok(())
}

#[test]
fn small_wallet_spill_preserves_sequences_deletions_and_wide_amounts() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let db = Db::open(tmp.path())?;
    let mut expected = Model::new();
    for (i, chain) in [65535u16, 4, 1, 4, 130, 5, 9, 1, 65535]
        .into_iter()
        .enumerate()
    {
        let seq = u64::MAX - 10 + i as u64;
        let mut tx = db.begin(true)?;
        let mut changes = vec![
            coin(u32::MAX, vec![255; 32]),
            coin(128, vec![0; 16]),
            coin(1, (i as u128).to_be_bytes().to_vec()),
            coin(5, [vec![0; 15], vec![1; 17]].concat()),
        ];
        if i >= 5 {
            changes.extend((10..75).rev().map(|id| coin(id, vec![id as u8; 32])));
        }
        for b in &changes {
            expected.insert((chain, b.denom_id), (seq, b.amount.clone()));
        }
        assert!(update(&mut tx, OWNER, chain, seq, changes)?);
        let account = tx.get(Table::Meta, OWNER)?.unwrap();
        assert_eq!(seq_of(&account)?, seq);
        assert_eq!(&account[..account.len() - 8] == EXPANDED, i >= 5);
        assert!(tx.get(TABLE, OWNER)?.is_none());
        check(&tx, &expected, None)?;
        check(&tx, &expected, Some(chain))?;
        check(&tx, &expected, Some(6))?;
        if matches!(i, 2 | 6) {
            let removed = BTreeSet::from([(chain, 128), (4, 128)]);
            remove(&mut tx, OWNER, removed.clone())?;
            expected.retain(|id, _| !removed.contains(id));
            check(&tx, &expected, None)?;
        }
        tx.commit()?;
    }
    drop(db);
    let db = Db::open(tmp.path())?;
    let tx = db.begin(false)?;
    assert_eq!(tx.number(b"schema")?, 4);
    check(&tx, &expected, None)
}

#[test]
fn marker_updates_preserve_coins_and_the_last_deletion_preserves_the_watermark() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let db = Db::open(tmp.path())?;
    let mut tx = db.begin(true)?;
    update(&mut tx, OWNER, 3, 1, vec![coin(2, vec![0; 16])])?;
    update(&mut tx, OWNER, 1, 2, vec![])?;
    check(&tx, &Model::from([((3, 2), (1, vec![0; 16]))]), None)?;
    remove(&mut tx, OWNER, BTreeSet::from([(3, 2)]))?;
    assert_eq!(tx.get(Table::Meta, OWNER)?.unwrap(), 2u64.to_be_bytes());
    check(&tx, &Model::new(), None)?;
    tx.commit()
}

#[test]
fn v3_databases_keep_separate_account_and_balance_records_across_export() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let source = tmp.path().join("old");
    let replica = tmp.path().join("copy");
    let mut row = vec![];
    encode(&mut row, 5, &coin(2, vec![1; 16]), 3);
    {
        let db = Db::open(&source)?;
        let mut tx = db.begin(true)?;
        tx.put(Table::Sys, b"schema", &3u64.to_be_bytes())?;
        tx.put(Table::Meta, OWNER, &4u64.to_be_bytes())?;
        tx.put(TABLE, OWNER, &row)?;
        tx.commit()?;
    }
    let mut expected = Model::from([((5, 2), (3, vec![1; 16]))]);
    {
        let db = Db::open(&source)?;
        let mut tx = db.begin(true)?;
        check(&tx, &expected, None)?;
        update(&mut tx, OWNER, 8, 5, vec![coin(7, vec![2; 16])])?;
        expected.insert((8, 7), (5, vec![2; 16]));
        tx.commit()?;
        db.begin(false)?.export_reader(&replica)?;
    }
    let db = Db::open(&replica)?;
    let tx = db.begin(false)?;
    assert_eq!(tx.number(b"schema")?, 3);
    assert_eq!(tx.get(Table::Meta, OWNER)?.unwrap(), 5u64.to_be_bytes());
    assert!(tx.get(TABLE, OWNER)?.is_some());
    check(&tx, &expected, None)
}

#[test]
fn v2_databases_keep_the_original_rows_on_read_write_and_reopen() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    {
        let db = Db::open(tmp.path())?;
        let mut tx = db.begin(true)?;
        tx.put(Table::Sys, b"schema", &2u64.to_be_bytes())?;
        tx.put(TABLE, &key(OWNER, 1, 2), &tagged(vec![1; 16], 3))?;
        tx.commit()?;
    }
    let mut expected = Model::from([((1, 2), (3, vec![1; 16]))]);
    {
        let db = Db::open(tmp.path())?;
        let mut tx = db.begin(true)?;
        check(&tx, &expected, None)?;
        update(&mut tx, OWNER, 3, 4, vec![coin(7, vec![2; 16])])?;
        expected.insert((3, 7), (4, vec![2; 16]));
        assert_eq!(tx.get(TABLE, OWNER)?, None);
        assert_eq!(
            tx.get(TABLE, &key(OWNER, 3, 7))?,
            Some(tagged(vec![2; 16], 4))
        );
        tx.commit()?;
    }
    let db = Db::open(tmp.path())?;
    let tx = db.begin(false)?;
    assert!(!tx.packed_balances());
    assert_eq!(tx.number(b"schema")?, 2);
    check(&tx, &expected, None)
}

#[test]
fn rejects_truncated_out_of_order_padded_and_ambiguous_records() -> Result<()> {
    let mut bytes = vec![];
    encode(&mut bytes, u16::MAX, &coin(u32::MAX, vec![1; 32]), u64::MAX);
    for i in 1..bytes.len() {
        assert!(unpack(&bytes[..i], |_| Ok(())).is_err());
    }
    for invalid in [
        vec![1, 1, 1, 1, 0],
        vec![1, 1, 1, 33],
        vec![1, 1, 0, 0],
        vec![1, 0, 1, 0],
        vec![0, 1, 1, 0],
        vec![129, 0, 1, 1, 0],
        vec![1, 2, 3, 0, 1, 1, 3, 0],
        bytes.repeat(2),
        vec![1; MAX_PACKED + 1],
    ] {
        assert!(unpack(&invalid, |_| Ok(())).is_err());
    }
    let tmp = tempfile::tempdir()?;
    let db = Db::open(tmp.path())?;
    let mut tx = db.begin(true)?;
    for invalid in [
        vec![coin(0, vec![0; 16])],
        vec![coin(1, vec![0; 32])],
        vec![coin(1, vec![0; 16]); 2],
    ] {
        assert!(update(&mut tx, OWNER, 1, 1, invalid).is_err());
        assert_eq!(tx.get(TABLE, OWNER)?, None);
    }
    Ok(())
}

#[test]
fn aborted_expansion_keeps_only_original_row() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let db = Db::open(tmp.path())?;
    let mut tx = db.begin(true)?;
    update(&mut tx, OWNER, 1, 1, vec![coin(1, vec![3; 16])])?;
    tx.commit()?;
    let mut tx = db.begin(true)?;
    update(
        &mut tx,
        OWNER,
        2,
        2,
        (1..=600).map(|i| coin(i, vec![7; 16])).collect(),
    )?;
    assert_eq!(
        tx.get(Table::Meta, OWNER)?,
        Some(tagged(EXPANDED.to_vec(), 2))
    );
    drop(tx);
    let tx = db.begin(false)?;
    check(&tx, &Model::from([((1, 1), (1, vec![3; 16]))]), None)?;
    assert!(tx.get(TABLE, &key(OWNER, 2, 599))?.is_none());
    Ok(())
}
