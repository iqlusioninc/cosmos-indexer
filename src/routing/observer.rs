//! Keep one live, height-pinned schedule per chain. Nothing on the
//! submission path waits for RPC or a replicated BlockFrame.
use super::{
    comet::{self, Address, Rpc},
    priority::Set,
};
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::time::{Duration, Instant};

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub(super) struct Target {
    pub height: u64,
    pub round: u32,
    pub validator: Address,
}

#[derive(Debug, Copy, Clone)]
pub(super) struct Schedule {
    pub current: Target,
    pub future: [Option<Target>; 3],
    pub expires: Instant,
    pub cutoff: Option<Instant>,
}

impl Schedule {
    pub fn select(&self, now: Instant) -> [Option<Target>; 2] {
        if now >= self.expires {
            [None, None]
        } else if self.cutoff.is_some_and(|t| now < t) {
            [Some(self.current), self.future[0]]
        } else {
            [self.future[0], self.future[1]]
        }
    }
}

pub(super) struct Observer {
    pub rpc: Rpc,
    pub network: String,
    pub max_block_age_ms: u64,
    pub freshness: Duration,
    pub margin: u64,
}

async fn validators(rpc: &Rpc, height: u64) -> Result<Set> {
    let mut set = Set::default();
    let mut expected = None;
    for page in 1..=16 {
        let params = json!({"height":height.to_string(),"page":page.to_string(),"per_page":"100"});
        let data = rpc.call("validators", params, 1024 * 1024).await?;
        let total = usize::try_from(comet::number(&data["total"])?)?;
        let rows = data["validators"]
            .as_array()
            .context("missing validators")?;
        ensure!(
            comet::number(&data["block_height"])? == height
                && (1..=1600).contains(&total)
                && *expected.get_or_insert(total) == total
                && (1..=100).contains(&rows.len())
                && rows.len() as u64 == comet::number(&data["count"])?,
            "inconsistent validator page"
        );
        for row in rows {
            set.add(row)?;
        }
        if set.size() == total {
            return Ok(set);
        }
        ensure!(
            set.size() < total && rows.len() == 100,
            "incomplete validator page"
        );
    }
    anyhow::bail!("too many validator pages")
}

async fn forecast(rpc: &Rpc, mut set: Set, height: u64) -> Result<[Option<Target>; 3]> {
    let before = height - 1;
    let result = rpc
        .call(
            "block_results",
            json!({"height":before.to_string()}),
            16 * 1024 * 1024,
        )
        .await?;
    ensure!(
        comet::number(&result["height"])? == before,
        "mismatched results height"
    );
    set.update(
        result
            .get("validator_updates")
            .context("missing validator updates")?,
    )?;
    let mut next = [None; 3];
    for (offset, t) in next.iter_mut().enumerate() {
        *t = Some(Target {
            height: height + 1 + offset as u64,
            round: 0,
            validator: set.advance()?,
        });
    }
    Ok(next)
}

fn position(
    state: &Value,
    tip: u64,
    margin: u64,
    now: Instant,
    wall: i64,
) -> Result<(Target, u32, Option<Instant>)> {
    let r = &state["round_state"];
    let mut parts = r["height/round/step"]
        .as_str()
        .context("expected consensus position")?
        .split('/');
    let height: u64 = parts.next().context("missing height")?.parse()?;
    let round: u32 = parts.next().context("missing round")?.parse()?;
    let step: u32 = parts.next().context("missing step")?.parse()?;
    ensure!(
        height == tip + 1 && parts.next().is_none() && (1..=8).contains(&step),
        "inconsistent consensus position"
    );
    let validator = comet::address(
        r["proposer"]["address"]
            .as_str()
            .context("missing proposer")?,
    )?;
    // NewRound can be followed immediately by proposal construction. Only
    // use the upcoming NewHeight window; later rounds may reuse a valid block.
    let time_left = comet::timestamp(&r["start_time"])?
        .saturating_sub(wall)
        .saturating_sub(margin as i64);
    let cutoff = (round == 0
        && step == 1
        && (1..=120_000).contains(&time_left)
        && r["proposal_block_hash"].as_str().is_none_or(str::is_empty)
        && r["valid_block_hash"].as_str().is_none_or(str::is_empty))
    .then(|| now + Duration::from_millis(time_left as u64));
    Ok((
        Target {
            height,
            round,
            validator,
        },
        step,
        cutoff,
    ))
}

#[derive(Default)]
pub(super) struct Cursor {
    last: Option<(u64, u32, u32)>,
    projection: Option<(u64, [Option<Target>; 3])>,
    checked: Option<(u64, Address)>,
}
impl Observer {
    pub async fn observe(&self, cursor: &mut Cursor) -> Result<(Schedule, Option<bool>)> {
        let start = Instant::now();
        let ((tip, _), state) = tokio::try_join!(
            self.rpc.status(&self.network, self.max_block_age_ms),
            self.rpc.call("consensus_state", json!({}), 1024 * 1024)
        )?;
        let (current, step, cutoff) = position(
            &state,
            tip,
            self.margin,
            Instant::now(),
            chrono::Utc::now().timestamp_millis(),
        )?;
        let height = current.height;
        let pos = (height, current.round, step);
        ensure!(
            cursor.last.is_none_or(|previous| previous <= pos),
            "consensus position regressed"
        );
        let expires = start + self.freshness;
        let mut prediction = None;
        let future = match cursor.projection {
            Some((h, f)) if h == height => f,
            _ => {
                let set = validators(&self.rpc, height).await?;
                ensure!(
                    set.contains(&current.validator),
                    "proposer outside validator set"
                );
                if let Some((h, addr)) = cursor.checked
                    && h == height
                    && current.round == 0
                {
                    prediction = Some(current.validator == addr);
                }
                // Some nodes prune results or use other key types. The node's
                // actual upcoming proposer is still usable during NewHeight.
                let f = forecast(&self.rpc, set, height).await.unwrap_or([None; 3]);
                cursor.checked = f[0].map(|t| (t.height, t.validator));
                cursor.projection = Some((height, f));
                f
            }
        };
        cursor.last = Some(pos);
        ensure!(Instant::now() < expires, "expired schedule");
        Ok((
            Schedule {
                current,
                expires,
                cutoff,
                future,
            },
            prediction,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn cutoff_and_new_round_cannot_reopen_a_proposal() -> Result<()> {
        let now = Instant::now();
        let mut response = json!({"round_state":{"height/round/step":"43/0/1","start_time":"2026-01-01T00:00:01Z","proposer":{"address":"AA".repeat(20)}}});
        let wall = comet::timestamp(&response["round_state"]["start_time"])? - 100;
        let (current, _, cutoff) = position(&response, 42, 30, now, wall)?;
        let next = Target {
            height: 44,
            round: 0,
            validator: [2; 20],
        };
        let s = Schedule {
            current,
            future: [Some(next), None, None],
            expires: now + Duration::from_secs(1),
            cutoff,
        };
        assert_eq!(s.select(now), [Some(current), Some(next)]);
        assert_eq!(
            s.select(now + Duration::from_millis(70)),
            [Some(next), None]
        );
        assert_eq!(s.select(s.expires), [None, None]);
        for p in ["43/0/2", "43/1/1", "43/1/3", "43/0/8"] {
            response["round_state"]["height/round/step"] = json!(p);
            assert!(position(&response, 42, 30, now, wall)?.2.is_none());
        }
        assert!(position(&response, 43, 30, now, wall).is_err());
        Ok(())
    }
}
