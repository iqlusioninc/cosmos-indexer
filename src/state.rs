use crate::{
    db::{Db, Tx},
    wire::*,
};
use anyhow::{Result, ensure};
use prost::Message;
use std::collections::{BTreeMap, BTreeSet};

pub fn address(coin: u32, raw: &[u8]) -> Result<Vec<u8>> {
    ensure!(matches!(raw.len(), 20 | 32));
    let mut h = blake3::Hasher::new();
    h.update(b"cosmos-edge:v1")
        .update(&coin.to_be_bytes())
        .update(raw);
    Ok(h.finalize().as_bytes()[..16].to_vec())
}

#[derive(Clone, PartialEq, Message)]
struct Asset {
    #[prost(uint32, tag = "1")]
    chain: u32,
    #[prost(message, required, tag = "2")]
    balance: Balance,
    #[prost(uint64, tag = "3")]
    seq: u64,
}
#[derive(Clone, PartialEq, Message)]
struct Account {
    #[prost(message, repeated, tag = "1")]
    assets: Vec<Asset>,
    #[prost(message, repeated, tag = "2")]
    journeys: Vec<CrossChainJourney>,
    #[prost(uint64, tag = "3")]
    seq: u64,
}
fn read(tx: &Tx, key: &[u8]) -> Result<Account> {
    ensure!(key.len() == 16);
    Ok(Account::decode(
        tx.get(key)?.unwrap_or_default().as_slice(),
    )?)
}
pub fn apply(db: &Db, f: BlockFrame) -> Result<BTreeSet<Vec<u8>>> {
    let mut tx = db.begin(true)?;
    let seq = f.global_seq;
    ensure!(
        Some(seq) == tx.number(b"seq")?.checked_add(1),
        "sequence gap or replay"
    );
    ensure!((1..=65535).contains(&f.chain_id));
    let tip = f.chain_id.to_be_bytes();
    let last = tx.number(&tip)?;
    ensure!(
        f.height > 0 && (last == 0 || Some(f.height) == last.checked_add(1)),
        "height gap or replay"
    );
    let mut touched = BTreeSet::new();
    for c in f.changes {
        ensure!(c.chain_id == f.chain_id);
        let mut a = read(&tx, &c.addr_key)?;
        for b in c.balances {
            ensure!(b.denom_id != 0 && b.amount.len() == 16);
            a.assets
                .retain(|x| x.chain != c.chain_id || x.balance.denom_id != b.denom_id);
            a.assets.push(Asset {
                chain: c.chain_id,
                balance: b,
                seq,
            });
        }
        a.seq = seq;
        tx.put(&c.addr_key, &a.encode_to_vec())?;
        touched.insert(c.addr_key);
    }
    for j in f.journeys {
        ensure!(j.uid.len() == 16 && !j.addr_keys.is_empty() && !j.stage.is_empty());
        for k in &j.addr_keys {
            let mut a = read(&tx, k)?;
            a.journeys.retain(|old| old.uid != j.uid);
            if !j.terminal {
                a.journeys.push(j.clone())
            }
            a.seq = seq;
            tx.put(k, &a.encode_to_vec())?;
            touched.insert(k.clone());
        }
    }
    if f.denom_dict_ver != 0 {
        let ver = u64::from(f.denom_dict_ver);
        ensure!(ver >= tx.number(b"dict")?);
        tx.put(b"dict", &ver.to_be_bytes())?;
    }
    tx.put(&tip, &f.height.to_be_bytes())?;
    tx.put(b"seq", &seq.to_be_bytes())?;
    tx.commit()?;
    Ok(touched)
}
pub fn valid(q: &SyncRequest) -> bool {
    (1..=3).contains(&q.addr_keys.len())
        && q.addr_keys.iter().all(|k| k.len() == 16)
        && q.addr_keys.iter().collect::<BTreeSet<_>>().len() == q.addr_keys.len()
}
pub fn sync(db: &Db, q: &SyncRequest) -> Result<SyncResponse> {
    ensure!(valid(q));
    let tx = db.begin(false)?;
    let global_seq = tx.number(b"seq")?;
    let since = q.known_global_seq;
    ensure!(since <= global_seq, "replica behind client");
    let denom_dict_ver = tx.number(b"dict")?.try_into()?;
    let mut out = SyncResponse {
        global_seq,
        denom_dict_ver,
        ..Default::default()
    };
    let mut accounts = Vec::new();
    for key in &q.addr_keys {
        accounts.push((key, read(&tx, key)?))
    }
    if since != 0
        && q.known_denom_dict_ver == denom_dict_ver
        && accounts.iter().all(|(_, a)| a.seq <= since)
    {
        return Ok(out);
    }
    out.status = if since == 0 { 2 } else { 1 };
    let mut seen = BTreeSet::new();
    for (key, a) in accounts {
        let mut chains = BTreeMap::<u32, Vec<Balance>>::new();
        for x in a.assets {
            if x.seq > since && (since != 0 || x.balance.amount != [0; 16]) {
                chains.entry(x.chain).or_default().push(x.balance);
            }
        }
        for (chain_id, balances) in chains {
            out.chains.push(ChainDelta {
                addr_key: key.clone(),
                chain_id,
                balances,
            })
        }
        if q.include_journeys {
            for j in a.journeys {
                if seen.insert(j.uid.clone()) {
                    out.active_journeys.push(j)
                }
            }
        }
    }
    Ok(out)
}
