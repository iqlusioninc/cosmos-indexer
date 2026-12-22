//! Only retire paths after observing *both* ends. A local terminal stage is
//! insufficient: a successful receive still needs an acknowledgement, and
//! an attestation can outrun the burn listener. Keep edge history independent.
use super::{Outcome, Path, Table, Tx};
use anyhow::{Result, ensure};

const QUEUE: &[u8] = b"retire/";
const GRACE_MS: u64 = 86_400_000;
const BATCH: usize = 128;

impl Path {
    fn settled(&self) -> bool {
        if self.packet.is_some() {
            if self.send_height.is_none() || self.sent.is_empty() {
                return false;
            }
            match self.outcome {
                Some(Outcome::TimedOut) => {}
                Some(Outcome::Completed | Outcome::AwaitingRefund | Outcome::Refunded)
                    if self.acknowledged
                        && self.ack_height.is_some()
                        && !self.ack_tx.is_empty() => {}
                _ => return false,
            }
        }
        if self.burn.is_some() || self.nonce.is_some() {
            self.burn_fingerprint.is_some()
                && self.burn.is_some()
                && self.nonce.is_some()
                && !self.minted.is_empty()
        } else {
            self.packet.is_some()
        }
    }

    fn ticket(&self) -> Result<Vec<u8>> {
        Ok([QUEUE, &self.time.to_be_bytes(), &self.uid()?].concat())
    }

    pub(super) fn schedule(&self, tx: &mut Tx<'_>, primary: &str) -> Result<()> {
        if self.settled() {
            tx.put(Table::Origin, &self.ticket()?, primary.as_bytes())?;
        }
        Ok(())
    }

    pub(super) fn cancel(&self, tx: &mut Tx<'_>) -> Result<()> {
        if self.settled() {
            tx.delete(Table::Origin, &self.ticket()?)?;
        }
        Ok(())
    }
}

// IBC events come from sequential finalized blocks. Off-chain burn and Iris
// observers may replay an old range after a restart, so keep compact receipts
// for the two identifiers even after deleting the large JSON records.
fn receipt(id: &str) -> Vec<u8> {
    [
        b"settled/".as_slice(),
        blake3::hash(id.as_bytes()).as_bytes(),
    ]
    .concat()
}

fn remember(tx: &mut Tx<'_>, path: &Path) -> Result<()> {
    if let (Some(b), Some(n), Some(participants)) =
        (&path.burn, &path.nonce, &path.burn_fingerprint)
    {
        let burn = b.id()?;
        let mut binding = Vec::with_capacity(64);
        binding.extend_from_slice(blake3::hash(n.as_bytes()).as_bytes());
        binding.extend_from_slice(participants);
        tx.put(Table::Origin, &receipt(&burn), &binding)?;
        tx.put(
            Table::Origin,
            &receipt(n),
            blake3::hash(burn.as_bytes()).as_bytes(),
        )?;
    }
    Ok(())
}

pub(super) fn duplicate(tx: &Tx<'_>, path: &Path) -> Result<bool> {
    let Some(burn) = &path.burn else {
        if let Some(nonce) = &path.nonce {
            ensure!(
                tx.get(Table::Origin, &receipt(nonce))?.is_none(),
                "reused settled mint nonce"
            );
        }
        return Ok(false);
    };
    let burn = burn.id()?;
    let binding = tx.get(Table::Origin, &receipt(&burn))?;
    if let Some(nonce) = &path.nonce {
        let paired = tx.get(Table::Origin, &receipt(nonce))?;
        match (binding, paired) {
            (None, None) => return Ok(false),
            (Some(binding), Some(paired)) => {
                ensure!(
                    binding.len() == 64
                        && binding[..32] == blake3::hash(nonce.as_bytes()).as_bytes()[..]
                        && paired == blake3::hash(burn.as_bytes()).as_bytes(),
                    "changed settled attestation"
                );
            }
            _ => anyhow::bail!("conflicting settled CCTP identifiers"),
        }
    } else if let Some(binding) = binding {
        ensure!(
            binding.len() == 64
                && path
                    .burn_fingerprint
                    .as_ref()
                    .is_some_and(|fp| binding[32..] == *fp),
            "changed settled burn"
        );
    } else {
        return Ok(false);
    }
    Ok(true)
}

pub(super) fn sweep(tx: &mut Tx<'_>, time: u64) -> Result<()> {
    let Some(cutoff) = time.checked_sub(GRACE_MS) else {
        return Ok(());
    };
    let mut due = Vec::new();
    tx.scan(Table::Origin, QUEUE, |k, v| {
        ensure!(k.len() == QUEUE.len() + 8 + 16, "invalid retirement ticket");
        let finished = u64::from_be_bytes(k[QUEUE.len()..QUEUE.len() + 8].try_into()?);
        if finished > cutoff {
            return Ok(false);
        }
        due.push((k.to_vec(), v.to_vec()));
        Ok(due.len() < BATCH)
    })?;
    for (ticket, key) in due {
        tx.delete(Table::Origin, &ticket)?;
        let Some(raw) = tx.get(Table::Origin, &key)? else {
            continue;
        };
        let path: Path = serde_json::from_slice(&raw)?;
        if !path.settled() || path.ticket()? != ticket {
            continue;
        }
        let keys = path.keys()?;
        ensure!(keys[0].as_bytes() == key, "retirement key mismatch");
        for alias in keys.iter().skip(1) {
            ensure!(
                tx.get(Table::Origin, alias.as_bytes())?.as_ref() == Some(&raw),
                "divergent journey aliases"
            );
        }
        remember(tx, &path)?;
        for alias in keys {
            tx.delete(Table::Origin, alias.as_bytes())?;
        }
    }
    Ok(())
}
