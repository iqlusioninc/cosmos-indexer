//! CometBFT 0.38 validator-set progression, for routing hints only. We
//! refresh from the node at every height. No consensus decisions use this.
use super::comet::{self, Address};
use anyhow::{Context, Result, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

const MAX: i64 = i64::MAX / 8;

#[derive(Clone, Copy)]
struct Validator {
    power: i64,
    priority: i64,
}

#[derive(Default)]
pub(super) struct Set(BTreeMap<Address, Validator>);

impl Set {
    pub fn size(&self) -> usize {
        self.0.len()
    }
    pub fn contains(&self, addr: &Address) -> bool {
        self.0.contains_key(addr)
    }
    pub fn add(&mut self, v: &Value) -> Result<()> {
        let addr = comet::address(v["address"].as_str().context("missing consensus address")?)?;
        let power = comet::integer(&v["voting_power"])?;
        let priority = comet::integer(&v["proposer_priority"])?;
        ensure!(
            (1..=MAX).contains(&power)
                && self.0.insert(addr, Validator { power, priority }).is_none(),
            "invalid power or duplicate validator"
        );
        Ok(())
    }

    fn total(&self) -> Result<i64> {
        let total: i128 = self.0.values().map(|v| i128::from(v.power)).sum();
        ensure!(
            total > 0 && total <= i128::from(MAX),
            "invalid voting power"
        );
        Ok(total as i64)
    }

    // Updates in the results of H-1 first affect H+1. Keep existing
    // priorities. The penalty for a new member uses the total before removals.
    pub fn update(&mut self, changes: &Value) -> Result<()> {
        let mut total = self.total()?;
        if changes.is_null() {
            return Ok(());
        }
        let mut changed = BTreeSet::new();
        let mut added = Vec::new();
        for item in changes.as_array().context("invalid validator updates")? {
            let key = &item["pub_key"];
            let raw = match key["type"].as_str() {
                Some("tendermint/PubKeyEd25519") => &key["value"],
                None if key["Sum"]["type"] == "tendermint.crypto.PublicKey_Ed25519" => {
                    &key["Sum"]["value"]["ed25519"]
                }
                None if key["Sum"]["Ed25519"].is_string() => &key["Sum"]["Ed25519"],
                None => &key["ed25519"],
                _ => anyhow::bail!("unsupported update key"),
            };
            let raw = STANDARD.decode(raw.as_str().context("missing Ed25519 key")?)?;
            ensure!(raw.len() == 32, "invalid Ed25519 public key");
            let addr: Address = Sha256::digest(raw)[..20].try_into()?;
            let power = comet::integer(&item["power"])?;
            ensure!(
                (0..=MAX).contains(&power) && changed.insert(addr),
                "invalid validator update"
            );
            if power == 0 {
                ensure!(self.0.remove(&addr).is_some(), "unknown validator removal");
            } else if let Some(v) = self.0.get_mut(&addr) {
                total = total
                    .checked_add(power - v.power)
                    .context("invalid power update")?;
                v.power = power;
            } else {
                total = total.checked_add(power).context("invalid new power")?;
                added.push((addr, power));
            }
        }
        ensure!((1..=2 * MAX).contains(&total), "invalid pre-removal total");
        let priority = -(total + (total >> 3));
        for (addr, power) in added {
            self.0.insert(addr, Validator { power, priority });
        }
        if !changed.is_empty() {
            self.normalize()?;
        }
        Ok(())
    }

    fn normalize(&mut self) -> Result<i64> {
        let total = self.total()?;
        let window = 2 * i128::from(total);
        let mut it = self.0.values().map(|v| i128::from(v.priority));
        let first = it.next().context("empty validator set")?;
        let (lo, hi) = it.fold((first, first), |(a, b), x| (a.min(x), b.max(x)));
        let ratio = ((hi - lo + window - 1) / window).max(1);
        let mut sum = 0i128;
        for v in self.0.values_mut() {
            v.priority = (i128::from(v.priority) / ratio) as i64;
            sum += i128::from(v.priority);
        }
        // Go math/big.Int.Div rounds toward negative infinity for n>0.
        let mean = sum.div_euclid(self.0.len() as i128) as i64;
        for v in self.0.values_mut() {
            v.priority = v.priority.saturating_sub(mean);
        }
        Ok(total)
    }

    pub fn advance(&mut self) -> Result<Address> {
        let total = self.normalize()?;
        // BTreeMap order breaks ties in favour of the smaller address.
        let mut best = None;
        for (&addr, v) in &mut self.0 {
            v.priority = v.priority.saturating_add(v.power);
            if best.is_none_or(|(_, p)| v.priority > p) {
                best = Some((addr, v.priority));
            }
        }
        let (addr, priority) = best.context("empty validator set")?;
        self.0.get_mut(&addr).unwrap().priority = priority.saturating_sub(total);
        Ok(addr)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    fn set(v: &[(u8, i64, i64)]) -> Set {
        Set(v
            .iter()
            .map(|&(a, p, s)| {
                (
                    [a; 20],
                    Validator {
                        power: p,
                        priority: s,
                    },
                )
            })
            .collect())
    }

    #[test]
    fn weighted_rotation_tie_and_rescale() {
        let mut s = set(&[(2, 1, 0), (1, 3, 0)]);
        let got: Vec<_> = (0..8).map(|_| s.advance().unwrap()[0]).collect();
        assert_eq!(got, [1, 1, 2, 1, 1, 1, 2, 1]);
        let mut s = set(&[(1, 1, -10), (2, 1, 3)]);
        s.normalize().unwrap();
        assert_eq!((s.0[&[1; 20]].priority, s.0[&[2; 20]].priority), (-1, 1));
        let mut s = set(&[(1, 1, -1), (2, 1, 0)]);
        s.normalize().unwrap();
        assert_eq!(s.0[&[1; 20]].priority, 0);
    }

    #[test]
    fn changes_preserve_priority_and_apply_once() {
        let address = |n: u8| -> Address { Sha256::digest([n; 32])[..20].try_into().unwrap() };
        let change = |n: u8, p: i64| json!({"power":p.to_string(),"pub_key":{"type":"tendermint/PubKeyEd25519","value":STANDARD.encode([n;32])}});
        let mut s = Set::default();
        s.0.insert(
            address(1),
            Validator {
                priority: 1,
                power: 5,
            },
        );
        s.0.insert(
            address(2),
            Validator {
                priority: -1,
                power: 5,
            },
        );
        s.update(&json!([change(2, 0), change(1, 6), change(3, 4)]))
            .unwrap();
        assert_eq!(s.size(), 2);
        assert_eq!(s.0[&address(1)].priority - s.0[&address(3)].priority, 17);
        assert_eq!(s.advance().unwrap(), address(1));
        assert!(s.update(&json!([change(1, 4), change(1, 4)])).is_err());
        assert!(
            s.update(&json!([{"power":"5","pub_key":{"type":"custom"}}]))
                .is_err()
        );
    }
}
