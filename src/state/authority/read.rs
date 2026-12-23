use super::*;

const MAX_PAGE_BYTES: usize = 1024 * 1024;
const PAGE: usize = 64;
const VIEWS: [(&str, Table); 7] = [
    ("key", Table::AccountKeys),
    ("withdrawals", Table::Withdrawal),
    ("controlled", Table::Controlled),
    ("granted", Table::Granted),
    ("received", Table::Received),
    ("rotations", Table::Rotations),
    ("actions", Table::AuthorityActions),
];

pub fn valid(q: &AuthorityRequest) -> bool {
    if q.addr_key.len() != 16
        || !(1..=65535).contains(&q.chain_id)
        || !VIEWS.iter().any(|(name, _)| q.view == *name)
    {
        return false;
    }
    if q.view == "key" {
        return q.cursor.is_empty()
            && q.revision == 0
            && match q.position.as_str() {
                "" | "end" => q.tx_index == 0,
                "before" | "after" => q.height > 0,
                _ => false,
            };
    }
    q.height == 0
        && q.position.is_empty()
        && q.tx_index == 0
        && ((q.cursor.is_empty() && q.revision == 0)
            || (q.revision > 0
                && q.cursor.len()
                    == match q.view.as_str() {
                        "rotations" => 16,
                        "actions" => 24,
                        "controlled" => 16,
                        "granted" | "received" => 48,
                        _ => 0,
                    }
                && !q.cursor.is_empty()))
}

fn page(
    tx: &Tx<'_>,
    table: Table,
    prefix: &[u8],
    cursor: &[u8],
    limit: usize,
    view: &mut Authority,
    bytes: &mut usize,
) -> Result<()> {
    let mut count = 0;
    let lower = [prefix, cursor].concat();
    tx.scan_from(table, prefix, &lower, |id, value| {
        if !cursor.is_empty() && id == lower {
            return Ok(true);
        }
        let linked = match table {
            Table::Controlled => Some(
                tx.get(Table::AccountKeys, value)?
                    .context("dangling reverse account")?,
            ),
            Table::Received => Some(
                tx.get(Table::Granted, value)?
                    .context("dangling reverse grant")?,
            ),
            _ => None,
        };
        let row = linked.as_deref().unwrap_or(value);
        if count >= limit || *bytes + row.len() > MAX_PAGE_BYTES {
            view.truncated = true;
            return Ok(false);
        }
        match table {
            Table::AccountKeys => view.keys.push(AccountKey::decode(row)?),
            Table::Controlled => view.controlled.push(AccountKey::decode(row)?),
            Table::Granted => view.granted.push(Permission::decode(row)?),
            Table::Received => view.received.push(Permission::decode(row)?),
            Table::Withdrawal => view.withdrawals.push(Withdrawal::decode(row)?),
            Table::Rotations => view.rotations.push(KeyRotation::decode(row)?),
            Table::AuthorityActions => view.actions.push(AuthorityAction::decode(row)?),
            _ => anyhow::bail!("unsupported authority table"),
        }
        view.next_cursor = id[prefix.len()..].to_vec();
        count += 1;
        *bytes += row.len() + 8;
        Ok(true)
    })
}

pub(in crate::state) fn summary(
    tx: &Tx<'_>,
    keys: &[Vec<u8>],
    global_seq: u64,
) -> Result<Authority> {
    let mut view = Authority {
        global_seq,
        ..Default::default()
    };
    tx.scan(Table::Sys, COVERAGE, |_, value| {
        view.chains.push(AuthorityCoverage::decode(value)?);
        Ok(true)
    })?;
    if view.chains.is_empty() {
        return Ok(view);
    }
    let mut bytes = 0;
    for &(_, table) in &VIEWS {
        for key in keys {
            let limit = if matches!(table, Table::AuthorityActions | Table::Rotations) {
                16
            } else {
                64
            };
            page(tx, table, key, &[], limit, &mut view, &mut bytes)?;
        }
    }
    view.next_cursor.clear();
    Ok(view)
}

fn historical(tx: &Tx<'_>, q: &AuthorityRequest, prefix: &[u8]) -> Result<Option<AccountKey>> {
    let slot = match q.position.as_str() {
        "before" => u64::from(q.tx_index),
        "after" => u64::from(q.tx_index) + 1,
        _ => u64::MAX,
    };
    // A key first learned from a KV diff has no known intra-block position.
    // Do not claim it (or the superseded key) for a transaction in that block.
    if slot != u64::MAX
        && tx
            .get(
                Table::KeyHistory,
                &[prefix, &activation(q.height, u64::MAX)].concat(),
            )?
            .is_some()
    {
        return Ok(None);
    }
    let mut result = None;
    let lower = [prefix, &activation(q.height, slot)].concat();
    tx.scan_from(Table::KeyHistory, prefix, &lower, |_, value| {
        let row = AccountKey::decode(value)?;
        if !row.removed {
            result = Some(row);
        }
        Ok(false)
    })?;
    // A first signing transaction can simultaneously reveal a key in ante
    // and replace it. The final KV row contains only the replacement. The
    // old key in the event proves this exact pre-state, no earlier interval.
    if q.position == "before" && result.as_ref().is_none_or(|k| k.key_type.is_empty()) {
        let id = [prefix, &activation(q.height, u64::from(q.tx_index) + 1)].concat();
        if let Some(data) = tx.get(Table::Rotations, &id)? {
            let rotation = KeyRotation::decode(data.as_slice())?;
            let mut old = rotation
                .keys
                .into_iter()
                .next()
                .context("missing old key")?;
            old.witnessed_before = true;
            return Ok(Some(old));
        }
    }
    Ok(result)
}

#[derive(Debug)]
pub enum Lookup {
    Found(Box<Authority>),
    Unknown,
    Behind,
    Changed,
}

pub fn query(db: &Db, q: &AuthorityRequest) -> Result<Lookup> {
    ensure!(valid(q));
    let tx = db.begin(false)?;
    let global_seq = tx.number(b"seq")?;
    if global_seq < q.minimum_seq {
        return Ok(Lookup::Behind);
    }
    let prefix = owner_prefix(&q.addr_key, q.chain_id)?;
    let Some(raw) = tx.get(Table::Sys, &[COVERAGE, &prefix[16..]].concat())? else {
        return Ok(Lookup::Unknown);
    };
    let c = AuthorityCoverage::decode(raw.as_slice())?;
    if tx.get(Table::Degraded, &prefix[16..])?.is_some() {
        return Ok(Lookup::Behind);
    }
    let supported = match q.view.as_str() {
        "key" | "controlled" | "rotations" => c.modules.iter().any(|s| s == "auth"),
        "withdrawals" => c.modules.iter().any(|s| s == "withdraw"),
        "actions" => true,
        _ => c.modules.iter().any(|s| s == "authz" || s == "feegrant"),
    };
    if !supported
        || q.height > c.height
        || (q.height != 0 && q.height < c.since_height)
        || (c.seeded
            && q.height == c.since_height
            && matches!(q.position.as_str(), "before" | "after"))
    {
        return Ok(Lookup::Unknown);
    }
    let revision = tx.number(&watch(&q.addr_key))?;
    if q.revision != 0 && revision != q.revision {
        return Ok(Lookup::Changed);
    }
    let mut view = Authority {
        chains: vec![c],
        global_seq,
        revision,
        ..Default::default()
    };
    if q.height != 0 {
        if let Some(row) = historical(&tx, q, &prefix)? {
            view.keys.push(row);
        }
    } else {
        let (_, table) = VIEWS
            .iter()
            .find(|(name, _)| *name == q.view)
            .context("missing read view")?;
        page(&tx, *table, &prefix, &q.cursor, PAGE, &mut view, &mut 0)?;
        if !view.truncated {
            view.next_cursor.clear();
        }
    }
    Ok(Lookup::Found(Box::new(view)))
}
