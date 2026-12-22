//! Offline recorded-input replay. Live JetStream publication uses the same Origin.
use anyhow::{Context, Result, ensure};
use cosmos_edge::{
    audit::{MAX_SAMPLE, Sampler},
    db::{Db, Table},
    origin::{Input, Origin, registry::Registry},
    wire::DenomDictionary,
};
use prost::Message;
use std::{
    io::{BufRead, Write},
    path::Path,
};

// The copy contains all private origin tables and the publication outbox.
// This is never a source for the edge checkpoint publisher.
fn private_copy(from: &Path, to: &Path) -> Result<()> {
    ensure!(
        from.join("data.mdb").is_file() && !to.exists(),
        "private copy needs an existing writer and fresh target"
    );
    let tmp = tempfile::tempdir_in(to.parent().context("private backup parent")?)?;
    Db::open(from)?.copy(tmp.path())?;
    let metadata = {
        let copy = Db::open(tmp.path())?;
        let tx = copy.begin(false)?;
        let dict = DenomDictionary::decode(
            tx.get(Table::Origin, b"dictionary")?
                .context("private origin data missing")?
                .as_slice(),
        )?;
        let seq = tx.number(b"seq")?;
        ensure!(
            seq > 0 && dict.version > 0 && tx.get(Table::Origin, b"seed_chains")?.is_some(),
            "expected a seeded private origin"
        );
        serde_json::json!({
            "schema":tx.number(b"schema")?,
            "seq":seq,
            "raw_seq":tx.number(b"raw_seq")?,
            "pending":tx.get(Table::Origin,b"outbox")?.is_some(),
            "dictionary":dict.version,
        })
    };
    std::fs::remove_file(tmp.path().join("lock.mdb"))?;
    std::fs::File::open(tmp.path().join("data.mdb"))?.sync_all()?;
    std::fs::File::open(tmp.path())?.sync_all()?;
    std::fs::rename(tmp.path(), to)?;
    println!("{metadata}");
    Ok(())
}

fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    if let [cmd, config] = args.as_slice()
        && cmd == "check-registry"
    {
        let registry = Registry::load(Path::new(config))?;
        ensure!(
            registry.dictionary.version == 1,
            "expected the initial dictionary"
        );
        let staging = tempfile::tempdir()?;
        cosmos_edge::archive::dictionary(staging.path(), registry.dictionary)?;
        let enabled: Vec<_> = registry
            .chains
            .iter()
            .filter(|c| c.enabled)
            .map(|c| c.id)
            .collect();
        println!(
            "{}",
            serde_json::json!({"enabled":enabled,"chains":registry.chains.len()})
        );
        return Ok(());
    }
    if let [cmd, db, target] = args.as_slice()
        && cmd == "copy-private"
    {
        return private_copy(Path::new(db), Path::new(target));
    }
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
    let registry = Registry::load(Path::new(config))?;
    let origin = Origin::open(Path::new(db), registry.clone(), archive.into())?;
    let mut sampler = std::env::var_os("AUDIT_ACTIVE_DIR")
        .map(|dir| Sampler::new(dir.into(), MAX_SAMPLE))
        .transpose()?;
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
        if let (Some(s), Input::Block(block)) = (&mut sampler, &input) {
            s.observe(registry.chain(block.chain_id)?, block)?;
        }
        if let Some(frame) = origin
            .prepare(seq, input)
            .with_context(|| format!("observation {seq}"))?
        {
            send(frame)?;
        }
    }
    if let Some(mut s) = sampler {
        s.flush(&registry)?;
    }
    Ok(())
}
