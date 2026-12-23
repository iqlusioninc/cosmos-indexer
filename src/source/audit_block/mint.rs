//! Check a direct CCTP credit against the committed Injective bank. Only
//! the actual bank KV can change the balance during this partial replay.
use super::*;
use crate::origin::cctp::{self, Burn, Mint};
use num_bigint::BigUint;

pub(crate) struct Capture {
    registry: Registry,
    prev: Block,
    block: Block,
    before: Observation,
    after: Observation,
}

pub(crate) async fn capture(url: &str, file: &Path, height: u64, mint: &Mint) -> Result<Capture> {
    let mut registry = Registry::load(file)?;
    let chain = for_sample(&mut registry, 4)?;
    ensure!(
        chain.network == "injective-1"
            && chain.coin_type == 60
            && chain.adapter == "injective"
            && chain.cctp_denom == format!("erc20:{}", cctp::INJ_USDC)
            && chain
                .mts
                .iter()
                .any(|address| address.eq_ignore_ascii_case(cctp::INJ_USDC)),
        "expected the Injective mainnet MTS profile"
    );
    let source = Source {
        http: rpc::http()?,
        url,
        grpc: None,
    };
    let status = source.rpc("status", json!({})).await?;
    let (_, legacy) = select_height(&status, &chain, Some(height), None)?;
    let (prev, _) = source
        .block(&chain, height - 1, legacy)
        .await
        .context("mint predecessor")?;
    let (block, parent) = source
        .block(&chain, height, legacy)
        .await
        .context("mint block")?;
    ensure!(prev.hash == parent, "inconsistent mint block parent");
    let key = native::balance_key(&mint.owner, &chain.cctp_denom);
    let before = Observation::read(&source, &chain, height - 1, &key)
        .await
        .context("bank before mint")?;
    let after = Observation::read(&source, &chain, height, &key)
        .await
        .context("bank after mint")?;
    Ok(Capture {
        registry,
        prev,
        block,
        before,
        after,
    })
}

impl Capture {
    // Only project the captured bank data once the source receipt has
    // finalized and its exact burn index has been verified.
    pub(crate) fn check(
        self,
        burn: &Burn,
        message: &[u8],
        mint: &Mint,
        record: Option<&Path>,
    ) -> Result<()> {
        let packet = Direct {
            burn,
            message,
            mint,
        };
        let destination = packet.execution(&self.block)?;
        let height = self.block.height;
        let mut replay = Replay::sample(self.registry, record)?;
        replay.commit(self.prev, std::slice::from_ref(&self.before))?;
        packet.replay(
            &mut replay,
            self.block,
            &destination,
            &self.before,
            &self.after,
        )?;
        if let Some(dir) = record {
            ensure!(replay.seq == 4);
            let hash = blake3::hash(burn.id.id()?.as_bytes());
            let expected = json!({
                "height":height, "domain":burn.id.domain, "frames":replay.seq,
                "uid":hex::encode(&hash.as_bytes()[..16]), "receiver":hex::encode(&self.after.account),
                "cctp_id":format!("cctp/{}/29/{}",burn.id.domain,hex::encode(&message[12..44])),
                "denom":self.after.denom, "burn_tx":burn.id.tx, "mint_tx":destination,
                "before":BigUint::from_bytes_be(&self.before.expected).to_string(),
                "amount":mint.net.to_string(), "fee":mint.fee.to_string(), "burned":burn.amount,
                "after":BigUint::from_bytes_be(&self.after.expected).to_string(),
            });
            serde_json::to_writer(
                std::fs::File::create_new(dir.join("expected.json"))?,
                &expected,
            )?;
        }
        Ok(())
    }
}

struct Direct<'a> {
    burn: &'a Burn,
    message: &'a [u8],
    mint: &'a Mint,
}

impl Direct<'_> {
    // The journey uses the Cosmos execution hash. Bind the EVM receipt to
    // that execution by matching its nonce and full attested message body.
    fn execution(&self, block: &Block) -> Result<String> {
        let mut found = None;
        for tx in block.executions.iter().filter(|tx| tx.code == 0) {
            for event in &tx.events {
                for log in events::logs(event)? {
                    if let Some(mint) = cctp::mint(&log)?
                        && mint.matches_message(self.message)?
                    {
                        ensure!(
                            found.replace(tx.hash.clone()).is_none(),
                            "ambiguous Injective mint"
                        );
                    }
                }
            }
        }
        found.context("no matching MessageReceived in successful Cosmos transactions")
    }

    fn replay(
        &self,
        replay: &mut Replay,
        block: Block,
        destination: &str,
        before: &Observation,
        after: &Observation,
    ) -> Result<()> {
        ensure!(
            before.account == after.account
                && after.account == state::address(60, &self.mint.owner)?
                && before.denom == after.denom
                && BigUint::from_bytes_be(&before.expected) + self.mint.net
                    == BigUint::from_bytes_be(&after.expected),
            "expected one direct net USDC credit with no other balance changes"
        );
        let uid = blake3::hash(self.burn.id.id()?.as_bytes());
        let height = block.height;
        let id = block.chain_id;
        for (stage, signal) in [
            ("BURNED_ON_SOURCE", self.burn.signal()?),
            (
                "ATTESTATION_READY",
                self.burn.attested(self.message)?.context("wrong message")?,
            ),
        ] {
            replay.submit(Input::External {
                time_ms: block.time_ms,
                signals: vec![signal],
            })?;
            // Neither external observation may affect the actual bank.
            before.verify(&replay.reader, id, height - 1)?;
            let view = state::sync(
                &replay.reader,
                &SyncRequest {
                    addr_keys: vec![after.account.clone()],
                    include_journeys: true,
                    ..Default::default()
                },
            )?;
            ensure!(
                view.active_journeys
                    .iter()
                    .any(|j| j.uid == uid.as_bytes()[..16] && j.stage == stage),
                "missing {stage} journey before mint"
            );
        }
        let since = replay.seq;
        replay.commit(block, std::slice::from_ref(after))?;
        for cursor in [since, 0] {
            let view = state::sync(
                &replay.reader,
                &SyncRequest {
                    addr_keys: vec![after.account.clone()],
                    include_journeys: true,
                    known_global_seq: cursor,
                    include_denoms: true,
                    ..Default::default()
                },
            )?;
            let matches = |j: &&crate::wire::CrossChainJourney| j.uid == uid.as_bytes()[..16];
            let mut done = view.recent_journeys.iter().filter(matches);
            let entry = done.next().context("mint journey missing from wallet")?;
            ensure!(
                done.next().is_none()
                    && !view.active_journeys.iter().any(|j| matches(&j))
                    && entry.stage == "COMPLETED"
                    && entry.terminal
                    && entry.ibc_id.is_empty()
                    && entry.source_tx == self.burn.id.tx
                    && entry.destination_tx == destination,
                "wrong or duplicate wallet journey"
            );
            let denom = view
                .denoms
                .iter()
                .find(|d| d.chain_id == id && d.raw_denom == after.denom)
                .context("missing USDC denomination")?;
            let mut coins = view
                .chains
                .iter()
                .filter(|c| c.chain_id == id)
                .flat_map(|c| &c.balances)
                .filter(|b| b.denom_id == denom.denom_id);
            ensure!(
                coins.next().is_some_and(|b| b.amount == after.expected) && coins.next().is_none(),
                "wrong USDC credit in wallet"
            );
        }
        Ok(())
    }
}

#[cfg(test)]
pub(crate) fn exercise(burn: &Burn, message: &[u8], mint: &Mint, event: &cctp::Log) -> Result<()> {
    use crate::origin::{Attr, Event, Execution};
    let mut registry = Registry::load(Path::new("config/chains.json"))?;
    let chain = for_sample(&mut registry, 4)?;
    let source = Direct {
        burn,
        message,
        mint,
    };
    let observation = |amount: u128| -> Result<Observation> {
        Ok(Observation {
            account: state::address(60, &mint.owner)?,
            denom: chain.cctp_denom.clone(),
            expected: amount.to_be_bytes().to_vec(),
            change: Kv {
                store: "bank".into(),
                key: hex::encode(native::balance_key(&mint.owner, &chain.cctp_denom)),
                value: hex::encode(amount.to_string()),
                delete: false,
            },
        })
    };
    let prev = Block {
        chain_id: 4,
        network: "injective-1".into(),
        height: 10,
        time_ms: 1000,
        hash: "01".repeat(32),
        ..Default::default()
    };
    let mut block = Block {
        height: 11,
        time_ms: 1600,
        hash: "02".repeat(32),
        ..prev.clone()
    };
    let execution = Execution {
        hash: "07".repeat(32),
        code: 0,
        events: vec![Event {
            kind: "tx_log".into(),
            attributes: vec![Attr {
                key: "txLog".into(),
                value: serde_json::to_string(event)?,
            }],
        }],
    };
    assert!(source.execution(&block).is_err());
    block.executions.push(Execution {
        code: 1,
        ..execution.clone()
    });
    assert!(source.execution(&block).is_err());
    block.executions.clear();
    block.executions.push(execution.clone());
    let hash = source.execution(&block)?;
    block.executions.push(execution);
    assert!(source.execution(&block).is_err());
    block.executions.pop();
    let mut replay = Replay::open(registry.clone())?;
    let before = observation(10)?;
    replay.commit(prev.clone(), std::slice::from_ref(&before))?;
    assert!(
        source
            .replay(
                &mut replay,
                block.clone(),
                &hash,
                &before,
                &observation(10 + mint.net * 2)?
            )
            .is_err()
    );
    let dir = std::env::var_os("CCTP_TEST_OUTPUT").map(PathBuf::from);
    Capture {
        registry,
        prev,
        block,
        before,
        after: observation(10 + mint.net)?,
    }
    .check(burn, message, mint, dir.as_deref())
}
