//! A real receipt supplies observations, not a snapshot of the chain. Exercise
//! journey reduction and wallet reads without manufacturing any bank state.
use super::*;
use crate::{
    db::Db,
    origin::correlation::correlate,
    replication, state,
    wire::{BlockFrame, SyncRequest, SyncResponse},
};
use prost::Message;

const ORDERS: [[usize; 3]; 6] = [
    [0, 1, 2],
    [0, 2, 1],
    [1, 0, 2],
    [1, 2, 0],
    [2, 0, 1],
    [2, 1, 0],
];

fn sync(reader: &Db, owner: &[u8], since: u64) -> Result<SyncResponse> {
    let response = state::sync(
        reader,
        &SyncRequest {
            addr_keys: vec![owner.to_owned()],
            include_journeys: true,
            known_global_seq: since,
            ..Default::default()
        },
    )?;
    ensure!(
        response.chains.is_empty(),
        "a transfer event changed a balance"
    );
    Ok(response)
}

pub(super) fn verify(
    burn: &Burn,
    message: &[u8],
    mint: &cctp::Mint,
    destination: &str,
) -> Result<usize> {
    ensure!(
        mint.matches_message(message)?,
        "nonce or mint body mismatch"
    );
    let signals = [
        burn.signal()?,
        burn.attested(message)?
            .context("attestation differs from receipt")?,
        mint.signal(destination, None)?,
    ];
    let Signal::Burn { participants, .. } = &signals[0] else {
        anyhow::bail!("expected a burn observation")
    };
    let recipient = state::address(60, &mint.owner)?;
    ensure!(
        participants.len() == 2 && participants[1] == recipient,
        "recipient changed"
    );
    let digest = blake3::hash(burn.id.id()?.as_bytes());
    let uid = &digest.as_bytes()[..16];
    for order in ORDERS {
        let tmp = tempfile::tempdir()?;
        let writer = Db::open(&tmp.path().join("writer"))?;
        let reader_path = tmp.path().join("reader");
        let reader = Db::open(&reader_path)?;
        let mut seq = 0;
        for (step, i) in order.into_iter().enumerate() {
            // Use ordinal observation times in this isolated database. Iris
            // can arrive before either on-chain listener, producing no frame.
            let time_ms = step as u64 + 1;
            let mut tx = writer.begin(true)?;
            let journeys = correlate(&mut tx, vec![signals[i].clone()], time_ms, 0)?;
            tx.commit()?;
            if journeys.is_empty() {
                ensure!(step == 0 && i == 1, "missing journey update");
                continue;
            }
            seq += 1;
            let frame = BlockFrame {
                time_ms,
                journeys,
                ..Default::default()
            };
            let payload = replication::stamp(seq, &frame.encode_to_vec())?;
            state::apply(&reader, BlockFrame::decode(&payload[..])?)?;
            if order == ORDERS[0] && step < 2 {
                let view = sync(&reader, &recipient, seq - 1)?;
                let expected = ["BURNED_ON_SOURCE", "ATTESTATION_READY"][step];
                ensure!(
                    view.active_journeys.len() == 1
                        && view.recent_journeys.is_empty()
                        && view.active_journeys[0].uid == uid
                        && view.active_journeys[0].stage == expected,
                    "missing intermediate stage"
                );
            }
        }
        // Observe the final delta and a cold read after closing LMDB.
        drop(reader);
        let reader = Db::open(&reader_path)?;
        for owner in participants {
            for since in [seq - 1, 0] {
                let view = sync(&reader, owner, since)?;
                ensure!(
                    view.global_seq == seq
                        && view.active_journeys.is_empty()
                        && view.recent_journeys.len() == 1,
                    "duplicate or missing completed transfer"
                );
                let j = &view.recent_journeys[0];
                ensure!(
                    j.uid == uid
                        && j.stage == "COMPLETED"
                        && j.terminal
                        && j.addr_keys == std::slice::from_ref(owner)
                        && j.source_tx == burn.id.tx
                        && j.destination_tx == destination
                        && j.ibc_id.is_empty(),
                    "inconsistent wallet transfer"
                );
            }
        }
    }
    Ok(ORDERS.len())
}
