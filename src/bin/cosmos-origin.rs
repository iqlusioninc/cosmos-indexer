//! Offline recorded-input replay. Live JetStream publication uses the same Origin.
use anyhow::{Context, Result};
use cosmos_edge::origin::{Origin, registry::Registry};
use std::{
    io::{BufRead, Write},
    path::Path,
};

fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    if let [cmd, config, db, archive] = args.as_slice()
        && cmd == "seed"
    {
        return cosmos_edge::origin::seed(
            Path::new(db),
            Registry::load(Path::new(config))?,
            archive.into(),
            std::io::stdin().lock(),
        );
    }
    let [config, db, archive] = args.as_slice() else {
        anyhow::bail!("cosmos-origin REGISTRY.json DB ARCHIVE < observations.jsonl > frames.jsonl")
    };
    let origin = Origin::open(
        Path::new(db),
        Registry::load(Path::new(config))?,
        archive.into(),
    )?;
    let mut out = std::io::stdout().lock();
    let mut send = |frame: cosmos_edge::wire::BlockFrame| -> Result<()> {
        serde_json::to_writer(&mut out, &frame)?;
        writeln!(out)?;
        out.flush()?;
        origin.confirm(frame.global_seq)
    };
    if let Some(frame) = origin.pending()? {
        send(frame)?;
    }
    for line in std::io::stdin().lock().lines() {
        let seq = origin
            .source_seq()?
            .checked_add(1)
            .context("sequence overflow")?;
        let input = serde_json::from_str(&line?)?;
        if let Some(frame) = origin
            .prepare(seq, input)
            .with_context(|| format!("observation {seq}"))?
        {
            send(frame)?;
        }
    }
    Ok(())
}
