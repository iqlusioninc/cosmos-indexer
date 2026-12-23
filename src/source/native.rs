//! Event-directed reads for a node that does not load ADR-038 plugins.
//! Only committed KV values enter the reducer. Never apply event amount deltas.
use super::*;
#[cfg(test)]
use crate::origin::cctp;
use crate::origin::{Event, Kv, staking};
use base64::{Engine, engine::general_purpose::STANDARD};
use std::collections::BTreeSet;

type Keys = BTreeSet<(&'static str, Vec<u8>)>;

fn prefixed(address: &[u8]) -> Vec<u8> {
    [&[address.len() as u8][..], address].concat()
}

pub(super) fn balance_key(owner: &[u8], denom: &str) -> Vec<u8> {
    [&[2][..], &prefixed(owner), denom.as_bytes()].concat()
}

fn bank_key(owner: &[u8], denom: &str, keys: &mut Keys) {
    keys.insert(("bank", balance_key(owner, denom)));
}

fn bank(chain: &Chain, event: &Event, who: &str, keys: &mut Keys) -> Result<()> {
    let owner = chain.raw(event.attr(who).context("missing bank owner")?)?;
    if chain.ignored(&owner) {
        return Ok(());
    }
    for coin in event
        .attr("amount")
        .context("missing bank amount")?
        .split(',')
    {
        if coin.is_empty() {
            continue;
        }
        let denom = coin.trim_start_matches(|c: char| c.is_ascii_digit());
        ensure!(
            coin.len() > denom.len()
                && !denom.is_empty()
                && denom.len() <= 256
                && denom.bytes().all(|c| c.is_ascii_graphic()),
            "invalid bank coin"
        );
        bank_key(&owner, denom, keys);
    }
    Ok(())
}

fn mts(chain: &Chain, event: &Event, keys: &mut Keys) -> Result<()> {
    // A token event can identify an owner even if the bank module emitted
    // no separate coin_received. Its amount must never be applied as a delta.
    for log in events::logs(event)? {
        if let Some(token) = events::transfer(chain, &log)?
            && token.bank
        {
            let denom = format!("erc20:{}", token.contract);
            for owner in token.owners {
                bank_key(&owner, &denom, keys);
            }
        }
    }
    Ok(())
}

fn exchange_key(chain: &Chain, id: &str, denom: &str, keys: &mut Keys) -> Result<()> {
    ensure!(chain.adapter == "injective" && chain.coin_type == 60);
    let prefix = hex::decode(&chain.deposit_prefix)?;
    ensure!(
        !prefix.is_empty()
            && !denom.is_empty()
            && denom.len() <= 256
            && denom.bytes().all(|c| c.is_ascii_graphic())
    );
    let raw = match id.strip_prefix("0x") {
        Some(v) => hex::decode(v)?,
        None => STANDARD.decode(id)?,
    };
    ensure!(raw.len() == 32, "invalid exchange account");
    if !chain.ignored(&raw[..20]) {
        keys.insert((
            "exchange",
            [prefix.as_slice(), &raw, denom.as_bytes()].concat(),
        ));
    }
    Ok(())
}

fn deposit(chain: &Chain, event: &Event, keys: &mut Keys) -> Result<()> {
    // SDK typed events encode bytes as a JSON string. Some SDK versions
    // remove the quotes when converting the attribute to ABCI.
    let id = event.attr("subaccount_id").context("missing subaccount")?;
    let sub = if id.starts_with('"') {
        serde_json::from_str::<String>(id)?
    } else {
        id.to_string()
    };
    let coin: Value = serde_json::from_str(event.attr("amount").context("missing deposit coin")?)?;
    exchange_key(
        chain,
        &sub,
        coin["denom"].as_str().context("missing deposit denom")?,
        keys,
    )
}

fn deposits(chain: &Chain, event: &Event, keys: &mut Keys) -> Result<()> {
    let records: Value = serde_json::from_str(
        event
            .attr("deposit_updates")
            .context("missing exchange updates")?,
    )?;
    for record in records.as_array().context("expected deposit updates")? {
        let denom = record["denom"].as_str().context("missing deposit denom")?;
        for change in record["deposits"].as_array().context("missing deposits")? {
            let id = change["subaccount_id"]
                .as_str()
                .context("missing subaccount")?;
            exchange_key(chain, id, denom, keys)?;
        }
    }
    Ok(())
}

fn validator(chain: &Chain, address: &str) -> Result<Vec<u8>> {
    validator_address(chain, address, "valoper")
}

fn validator_address(chain: &Chain, address: &str, suffix: &str) -> Result<Vec<u8>> {
    let (hrp, raw) = bech32::decode(address)?;
    ensure!(
        hrp.as_str() == format!("{}{suffix}", chain.hrp)
            && raw.len() == 20
            && bech32::encode::<bech32::Bech32>(hrp, &raw)? == address,
        "unexpected validator"
    );
    Ok(prefixed(&raw))
}

fn staking_keys(
    chain: &Chain,
    event: &Event,
    actors: &BTreeSet<String>,
    keys: &mut Keys,
) -> Result<()> {
    let paired = matches!(event.kind.as_str(), "redelegate" | "complete_redelegation");
    let fields: &[&str] = if paired {
        &["source_validator", "destination_validator"]
    } else {
        &["validator"]
    };
    let mut vals = Vec::new();
    for name in fields {
        let Some(address) = event.attr(name) else {
            return Ok(());
        };
        let val = validator(chain, address)?;
        keys.insert(("distribution", [&[6][..], &val].concat()));
        if !matches!(event.kind.as_str(), "rewards" | "commission") {
            keys.insert(("staking", [&[0x21][..], &val].concat()));
        }
        vals.push(val);
    }
    let owners = if let Some(owner) = event.attr("delegator") {
        vec![chain.raw(owner)?]
    } else if event.kind == "create_validator" {
        vec![vals[0][1..].to_vec()]
    } else if paired {
        // Some SDK versions omit delegator from the redelegate event.
        // A same-tx withdraw/message event identifies candidate owners.
        actors
            .iter()
            .map(|a| chain.raw(a))
            .collect::<Result<Vec<_>>>()?
    } else {
        vec![]
    };
    for raw in owners {
        if chain.ignored(&raw) {
            continue;
        }
        let owner = prefixed(&raw);
        for val in &vals {
            keys.insert(("staking", [&[0x31][..], &owner, val].concat()));
            keys.insert(("distribution", [&[4][..], val, &owner].concat()));
        }
        if paired {
            keys.insert((
                "staking",
                [&[0x34][..], &owner, &vals[0], &vals[1]].concat(),
            ));
        } else if matches!(
            event.kind.as_str(),
            "unbond" | "cancel_unbonding_delegation" | "complete_unbonding"
        ) {
            keys.insert(("staking", [&[0x32][..], &owner, &vals[0]].concat()));
        }
    }
    Ok(())
}

/// Collect only bank keys for a read-only, limited block audit. The amount
/// string identifies a denom, never the balance to write into the index.
pub(super) fn audit_keys(chain: &Chain, block: &Block) -> Result<Vec<Vec<u8>>> {
    let mut keys = Keys::new();
    let events = block
        .executions
        .iter()
        .flat_map(|tx| tx.events.iter())
        .chain(&block.events);
    for e in events {
        match e.kind.as_str() {
            "coin_received" => bank(chain, e, "receiver", &mut keys)?,
            "coin_spent" => bank(chain, e, "spender", &mut keys)?,
            "tx_log" | "ethereum_tx" | "ethereumTx" if chain.adapter == "injective" => {
                mts(chain, e, &mut keys)?
            }
            _ => {}
        }
    }
    Ok(keys.into_iter().map(|(_, key)| key).collect())
}

fn select(chain: &Chain, events: &[Event], keys: &mut Keys) -> Result<()> {
    let mut actors = None;
    for e in events {
        if chain.uses_bank_queries()
            && matches!(
                e.kind.as_str(),
                "coin_received" | "coin_spent" | "tx_log" | "ethereum_tx" | "ethereumTx"
            )
        {
            continue;
        }
        match e.kind.as_str() {
            // The SDK also emits a jail-only event with no address field.
            "slash" => {
                if let Some(address) = e.attr("address") {
                    let cons = validator_address(chain, address, "valcons")?;
                    keys.insert(("staking", [&[0x22][..], &cons].concat()));
                }
            }
            "tx_log" | "ethereum_tx" | "ethereumTx" if !chain.mts.is_empty() => {
                mts(chain, e, keys)?
            }
            "coin_received" => bank(chain, e, "receiver", keys)?,
            "coin_spent" => bank(chain, e, "spender", keys)?,
            "injective.exchange.v1beta1.EventBatchDepositUpdate"
            | "injective.exchange.v2.EventBatchDepositUpdate" => deposits(chain, e, keys)?,
            "injective.exchange.v1beta1.EventSubaccountDeposit"
            | "injective.exchange.v2.EventSubaccountDeposit"
            | "injective.exchange.v1beta1.EventSubaccountWithdraw"
            | "injective.exchange.v2.EventSubaccountWithdraw" => deposit(chain, e, keys)?,
            "rewards"
            | "commission"
            | "create_validator"
            | "edit_validator"
            | "withdraw_rewards"
            | "delegate"
            | "unbond"
            | "cancel_unbonding_delegation"
            | "complete_unbonding"
            | "redelegate"
            | "complete_redelegation" => {
                staking_keys(
                    chain,
                    e,
                    actors.get_or_insert_with(|| events::touched(chain, events)),
                    keys,
                )?;
            }
            _ => {}
        }
    }
    Ok(())
}

fn decode(height: u64, store: &str, key: &[u8], result: &Value) -> Result<(Kv, Option<Vec<u8>>)> {
    let row = &result["response"];
    ensure!(
        row.is_object()
            && row.get("code").is_none_or(|v| v.as_u64() == Some(0))
            && row["height"]
                .as_str()
                .context("missing ABCI height")?
                .parse::<u64>()?
                == height,
        "ABCI query failed or changed height"
    );
    ensure!(
        STANDARD.decode(row["key"].as_str().context("missing ABCI key")?)? == key,
        "ABCI query returned a different key"
    );
    let bytes = match row.get("value") {
        None | Some(Value::Null) => None,
        Some(Value::String(value)) => Some(STANDARD.decode(value)?),
        _ => anyhow::bail!("invalid ABCI value"),
    };
    let mut history = None;
    if store == "distribution"
        && let Some(value) = &bytes
        && let Some(period) = staking::required_period(key[0], value)?
    {
        ensure!(key.len() >= 22 && key[1] == 20);
        if key[0] == 8 {
            ensure!(
                key.len() == 38 && key[30..] == period.to_be_bytes(),
                "slash period mismatch"
            );
        }
        history = Some([&[5][..], &key[1..22], &period.to_le_bytes()].concat());
    }
    Ok((
        Kv {
            store: store.into(),
            key: hex::encode(key),
            delete: bytes.is_none(),
            value: bytes.as_deref().map(hex::encode).unwrap_or_default(),
        },
        history,
    ))
}

pub(super) async fn query(
    client: &reqwest::Client,
    url: &str,
    height: u64,
    store: &str,
    key: Vec<u8>,
) -> Result<(Kv, Option<Vec<u8>>)> {
    let params = json!({
        "path":format!("/store/{store}/key"), "data":hex::encode_upper(&key),
        "height":height.to_string(), "prove":false
    });
    let result = json_rpc(client, url, "abci_query", params).await?;
    decode(height, store, &key, &result)
        .with_context(|| format!("{store} state at height {height}"))
}

// Slashing identifies the validator by consensus address. Resolve its
// operator at H-1, before a possible removal. More than one slash or an
// unrelated delegation can advance the period in the same block, so query
// every period closed at H. The slash key is big-endian, history is little-endian.
fn slash_periods(
    height: u64,
    operator: &[u8],
    before: &Kv,
    after: &Kv,
    keys: &mut Keys,
) -> Result<()> {
    ensure!(operator.len() == 20 && height > 1);
    let validator = prefixed(operator);
    keys.insert(("staking", [&[0x21][..], &validator].concat()));
    if after.delete {
        return Ok(());
    }
    let period = |r: &Kv| -> Result<u64> {
        ensure!(!r.delete, "missing previous reward period");
        staking::required_period(6, &hex::decode(&r.value)?)?.context("invalid current rewards")
    };
    let start = period(before)?;
    let end = period(after)?;
    ensure!(
        end >= start && end - start <= 65536,
        "invalid slash period span"
    );
    for id in start..end {
        keys.insert((
            "distribution",
            [
                &[8][..],
                &validator,
                &height.to_be_bytes(),
                &(id + 1).to_be_bytes(),
            ]
            .concat(),
        ));
    }
    Ok(())
}

async fn resolve_slashes(
    client: &reqwest::Client,
    url: &str,
    b: &mut Block,
    keys: &mut Keys,
) -> Result<()> {
    let height = b.height;
    let lookups = keys
        .iter()
        .filter(|(store, key)| *store == "staking" && key[0] == 0x22)
        .cloned()
        .collect::<Vec<_>>();
    for lookup in lookups {
        ensure!(height > 1, "no previous validator state");
        keys.remove(&lookup);
        let (record, _) = query(client, url, height - 1, "staking", lookup.1).await?;
        let operator = hex::decode(record.value)?;
        ensure!(
            !record.delete && operator.len() == 20,
            "missing slash operator"
        );
        let current = [&[6, 20][..], &operator].concat();
        let ((before, _), (after, history)) = tokio::try_join!(
            query(client, url, height - 1, "distribution", current.clone()),
            query(client, url, height, "distribution", current.clone()),
        )?;
        slash_periods(height, &operator, &before, &after, keys)?;
        keys.remove(&("distribution", current));
        if let Some(key) = history {
            keys.insert(("distribution", key));
        }
        b.changes.push(after);
    }
    Ok(())
}

pub(super) async fn populate(
    chain: &Chain,
    client: &reqwest::Client,
    url: &str,
    b: &mut Block,
) -> Result<()> {
    ensure!(b.changes.is_empty() && b.bank.is_empty());
    let mut keys = Keys::new();
    if !chain.uses_bank_queries() || chain.comet_staking {
        select(chain, &b.events, &mut keys)?;
        for tx in &b.executions {
            select(chain, &tx.events, &mut keys)?;
        }
    }
    if chain.uses_bank_queries() {
        ensure!(
            keys.iter()
                .all(|(name, _)| matches!(*name, "staking" | "distribution")),
            "only staking and distribution may supplement gRPC balances"
        );
    }
    if !chain.authority.is_empty() {
        keys.extend(crate::origin::authority::hints(chain, b)?);
    }
    resolve_slashes(client, url, b, &mut keys).await?;
    let height = b.height;
    let mut history_reads = BTreeSet::new();
    while !keys.is_empty() {
        for (store, key) in &keys {
            if *store == "distribution" && key[0] == 5 {
                history_reads.insert(key.clone());
            }
        }
        let mut queries = futures_util::stream::iter(keys)
            .map(|(store, key)| query(client, url, height, store, key))
            .buffered(32);
        keys = Keys::new();
        while let Some((change, period)) = queries.try_next().await? {
            b.changes.push(change);
            if let Some(history) = period
                && !history_reads.contains(&history)
            {
                keys.insert(("distribution", history));
            }
        }
    }
    Ok(())
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::origin::Attr;

    fn event(kind: &str, attrs: &[(&str, &str)]) -> Event {
        Event {
            kind: kind.into(),
            attributes: attrs
                .iter()
                .map(|(k, v)| Attr {
                    key: k.to_string(),
                    value: v.to_string(),
                })
                .collect(),
        }
    }

    fn chain() -> Chain {
        Chain {
            hrp: "inj".into(),
            adapter: "injective".into(),
            coin_type: 60,
            deposit_prefix: "01".into(),
            ..Default::default()
        }
    }

    #[test]
    fn bank_and_exchange_use_separate_committed_keys() -> Result<()> {
        let chain = chain();
        let sub = [17u8; 32];
        let addr = chain.label(&sub[..20])?;
        let updates = json!([{"denom":"inj","deposits":[{"subaccount_id":STANDARD.encode(sub)}]}]);
        let mut keys = Keys::new();
        select(
            &chain,
            &[
                event(
                    "coin_spent",
                    &[("spender", &addr), ("amount", "21inj,3erc20:0xAC")],
                ),
                event(
                    "coin_received",
                    &[("receiver", &addr), ("amount", "123inj")],
                ),
                event("ethereum_tx", &[("receiver", &addr), ("amount", "123inj")]),
                event(
                    "injective.exchange.v2.EventBatchDepositUpdate",
                    &[("deposit_updates", &updates.to_string())],
                ),
            ],
            &mut keys,
        )?;
        assert_eq!(keys.len(), 3);
        let key = [&[2, 20][..], &sub[..20], b"inj"].concat();
        assert!(keys.contains(&("bank", key.clone())));
        assert!(keys.contains(&("exchange", [&[1][..], &sub, b"inj"].concat())));
        let reply = json!({"response":{"key":STANDARD.encode(&key),"height":"12","value":STANDARD.encode("988")}});
        assert!(decode(11, "bank", &key, &reply).is_err());
        assert!(decode(12, "bank", &[0], &reply).is_err());
        let (kv, period) = decode(12, "bank", &key, &reply)?;
        assert_eq!(kv.value, hex::encode("988"));
        assert!(!kv.delete && period.is_none());
        let mut reply = reply;
        reply["response"]["value"] = Value::Null;
        assert!(decode(12, "bank", &key, &reply)?.0.delete);
        reply["response"]["code"] = json!(18);
        assert!(decode(12, "bank", &key, &reply).is_err());
        assert!(
            select(
                &chain,
                &[event("injective.exchange.v2.EventBatchDepositUpdate", &[])],
                &mut keys
            )
            .is_err()
        );
        Ok(())
    }

    #[test]
    fn evm_only_receiver_has_one_summary_and_one_read() -> Result<()> {
        use crate::origin::{Execution, project::Portfolio, registry::Registry};
        let mut chain = chain();
        chain.id = 4;
        let contract = format!("0x{}", "ab".repeat(20));
        chain
            .contracts
            .insert(contract.clone(), format!("erc20:{contract}"));
        let dest = [25; 20];
        let log = cctp::Log {
            address: format!("0x{}", "AB".repeat(20)),
            topics: vec![
                cctp::topic(cctp::TRANSFER_EVENT),
                format!("0x{:064}", 0),
                format!("0x{}{}", "00".repeat(12), hex::encode(dest)),
            ],
            ..Default::default()
        };
        let event = event(
            "tx_log",
            &[("txLog", &serde_json::to_string(&[&log, &log])?)],
        );
        let tx = Execution {
            hash: "12".repeat(32),
            events: vec![event],
            ..Default::default()
        };
        let mut block = Block {
            executions: vec![tx],
            height: 3,
            ..Default::default()
        };
        let registry = Registry {
            chains: vec![chain.clone()],
            dictionary: Default::default(),
        };
        let mut out = Portfolio::new();
        events::collect(&registry, &chain, &block, &mut out)?;
        assert_eq!(out.len(), 1);
        assert_eq!(out[&chain.key(&chain.label(&dest)?)?].transactions.len(), 1);
        assert_eq!(
            events::contract_reads(&chain, &block)?,
            BTreeSet::from([(contract.clone(), format!("0x{}", hex::encode(dest)))])
        );
        chain.contracts.clear();
        chain.mts.push(contract);
        out.clear();
        events::collect(&registry, &chain, &block, &mut out)?;
        assert_eq!(out.len(), 1);
        assert!(events::contract_reads(&chain, &block)?.is_empty());
        out.clear();
        block.executions[0].code = 1;
        events::collect(&registry, &chain, &block, &mut out)?;
        assert!(out.is_empty());
        Ok(())
    }

    #[test]
    fn mts_uses_the_registered_case_and_never_double_counts() -> Result<()> {
        let mut chain = chain();
        let contract = "0xa00C59fF5a080D2b954d0c75e46E22a0c371235a";
        chain.mts.push(contract.to_string());
        let dest = [9; 20];
        let log = cctp::Log {
            address: contract.to_ascii_lowercase(),
            topics: vec![
                cctp::topic(cctp::TRANSFER_EVENT),
                format!("0x{:064}", 0),
                format!("0x{}", hex::encode([&[0; 12][..], &dest].concat())),
            ],
            data: "0x123456".into(),
            ..Default::default()
        };
        let mut keys = Keys::new();
        select(
            &chain,
            &[event("tx_log", &[("txLog", &serde_json::to_string(&log)?)])],
            &mut keys,
        )?;
        let denom = format!("erc20:{contract}");
        assert_eq!(
            keys,
            Keys::from([("bank", [&[2, 20][..], &dest, denom.as_bytes()].concat())])
        );
        select(
            &chain,
            &[event(
                "coin_received",
                &[
                    ("receiver", &chain.label(&dest)?),
                    ("amount", &format!("350{denom}")),
                ],
            )],
            &mut keys,
        )?;
        assert_eq!(keys.len(), 1);
        Ok(())
    }

    #[test]
    fn direct_and_batch_deposit_events_query_one_record() -> Result<()> {
        let sub = [3u8; 32];
        let id = STANDARD.encode(sub);
        let amount = r#"{"denom":"inj","amount":"90000000000000"}"#;
        let mut keys = Keys::new();
        select(&chain(), &[
            event("injective.exchange.v2.EventSubaccountDeposit",
                  &[("subaccount_id", &json!(&id).to_string()), ("amount",amount)]),
            event("injective.exchange.v1beta1.EventSubaccountWithdraw",
                  &[("subaccount_id",&id), ("amount",amount)]),
            event("injective.exchange.v2.EventBatchDepositUpdate",
                  &[("deposit_updates",&json!([{"denom":"inj","deposits":[{"subaccount_id":format!("0x{}",hex::encode(sub))}]}]).to_string())])
        ], &mut keys)?;
        assert_eq!(
            keys,
            Keys::from([("exchange", [&[1][..], &sub, b"inj"].concat())])
        );
        Ok(())
    }

    #[test]
    fn staking_includes_start_period_and_unbonding() -> Result<()> {
        let chain = chain();
        let owner = chain.label(&[12; 20])?;
        let val = bech32::encode::<bech32::Bech32>(bech32::Hrp::parse("injvaloper")?, &[13; 20])?;
        let mut keys = Keys::new();
        select(
            &chain,
            &[event(
                "unbond",
                &[("validator", &val), ("delegator", &owner)],
            )],
            &mut keys,
        )?;
        assert_eq!(keys.len(), 5);
        for (store, key) in keys {
            if store == "distribution" {
                let raw = if key[0] == 4 { [8, 11] } else { [16, 12] };
                let resp = json!({"response":{"height":"44","key":STANDARD.encode(&key),"value":STANDARD.encode(raw)}});
                let (_, period) = decode(44, store, &key, &resp)?;
                assert_eq!(
                    period.unwrap(),
                    [&[5, 20][..], &[13; 20], &11u64.to_le_bytes()].concat()
                );
            }
        }
        Ok(())
    }

    #[test]
    fn slash_resolves_consensus_address_and_all_periods_closed_within_a_block() -> Result<()> {
        let chain = chain();
        let cons = bech32::encode::<bech32::Bech32>(bech32::Hrp::parse("injvalcons")?, &[1; 20])?;
        let mut keys = Keys::new();
        select(
            &chain,
            &[
                event("slash", &[("address", &cons)]),
                event("slash", &[("jailed", &cons)]),
                event("slash", &[("address", &cons)]),
            ],
            &mut keys,
        )?;
        assert_eq!(
            keys,
            Keys::from([("staking", [&[0x22, 20][..], &[1; 20]].concat())])
        );
        assert!(
            select(
                &chain,
                &[event("slash", &[("address", &chain.label(&[1; 20])?)])],
                &mut keys
            )
            .is_err()
        );
        keys.clear();

        let v = [9; 20];
        let rewards = |n| Kv {
            value: hex::encode([16, n]),
            ..Default::default()
        };
        slash_periods(44, &v, &rewards(5), &rewards(8), &mut keys)?;
        assert_eq!(keys.len(), 4);
        assert!(keys.contains(&("staking", [&[0x21, 20][..], &v].concat())));
        for id in 5..8u64 {
            let key = [&[8, 20][..], &v, &44u64.to_be_bytes(), &id.to_be_bytes()].concat();
            assert!(keys.contains(&("distribution", key.clone())));
            let mut row = json!({"response":{"height":"44","key":STANDARD.encode(&key)}});
            // No slash for an ordinary delegation in that same block.
            if id == 6 {
                let (empty, period) = decode(44, "distribution", &key, &row)?;
                assert!(empty.delete && period.is_none());
                continue;
            }
            row["response"]["value"] = json!(STANDARD.encode([8, id as u8, 18, 1, b'0']));
            let (_, history) = decode(44, "distribution", &key, &row)?;
            assert_eq!(
                history.unwrap(),
                [&[5, 20][..], &v, &id.to_le_bytes()].concat()
            );
            row["response"]["value"] = json!(STANDARD.encode([8, 9]));
            assert!(decode(44, "distribution", &key, &row).is_err());
        }
        assert!(slash_periods(44, &v, &rewards(8), &rewards(7), &mut keys).is_err());
        assert!(
            slash_periods(
                44,
                &v,
                &Kv {
                    delete: true,
                    ..Default::default()
                },
                &rewards(7),
                &mut keys
            )
            .is_err()
        );
        Ok(())
    }
}
