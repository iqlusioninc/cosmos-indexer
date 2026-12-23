use crate::*;
use cosmos_edge::archive;
use std::{io::BufRead, path::PathBuf};

pub fn replay(path: &Path, file: &Path) -> Result<()> {
    let db = Db::open(path)?;
    let root = std::env::var_os("EDGE_ARCHIVE").map(PathBuf::from);
    let mut seq = db.begin(false)?.number(b"seq")?;
    for line in std::io::BufReader::new(std::fs::File::open(file)?).lines() {
        let frame: BlockFrame = serde_json::from_str(&line?)?;
        seq = frame.global_seq;
        state::apply_to(&db, frame, root.as_deref())?;
    }
    println!("{seq}");
    Ok(())
}

pub fn inspect(path: &Path) -> Result<()> {
    let db = Db::open(path)?;
    let tx = db.begin(false)?;
    let volume = db.volume_bytes()?;
    println!(
        "{}",
        serde_json::json!({
            "seq":tx.number(b"seq")?,
            "dict":tx.number(b"dict")?,
            "schema":tx.number(b"schema")?,
            "lmdb_file_bytes":db.file_bytes()?,
            "lmdb_map_bytes":db.map_bytes(),
            "volume_bytes":volume.map(|v|v.0),
            "available_bytes":volume.map(|v|v.1),
            "tips":state::tips(&tx)?
        })
    );
    Ok(())
}

pub fn query_json(path: &Path) -> Result<()> {
    let db = Db::open(path)?;
    for line in std::io::stdin().lock().lines() {
        let q = serde_json::from_str(&line?)?;
        println!("{}", serde_json::to_string(&state::sync(&db, &q)?)?);
    }
    Ok(())
}

pub fn dictionary(file: &Path, dir: &Path) -> Result<()> {
    archive::dictionary(dir, serde_json::from_slice(&std::fs::read(file)?)?)
}
