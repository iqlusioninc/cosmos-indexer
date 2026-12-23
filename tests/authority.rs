use anyhow::Result;
use cosmos_edge::{
    db::Db,
    origin::{self, Block, Input, Origin, registry::Registry},
    state::{
        self,
        authority::{self, Lookup},
    },
    wire::*,
};
use sha2::{Digest, Sha256};
use std::path::Path;

fn inputs() -> (Registry, Block, Block) {
    let mut r = Registry::load(Path::new("examples/registry.json")).unwrap();
    let mut blocks = include_str!("../examples/authority.jsonl")
        .lines()
        .map(|line| {
            let Input::Block(b) = serde_json::from_str(line).unwrap() else {
                panic!()
            };
            b
        });
    let seed = blocks.next().unwrap();
    for c in &mut r.chains {
        c.enabled = c.id == 1;
    }
    r.chains[0].authority = seed.authority_modules.to_vec();
    (r, seed, blocks.next().unwrap())
}

fn seed(dir: &Path, r: Registry, b: Block) -> Result<(Origin, Db)> {
    let mut line = serde_json::to_vec(&Input::Block(b))?;
    line.push(b'\n');
    let digest = hex::encode(Sha256::digest(&line));
    serde_json::to_writer(
        &mut line,
        &serde_json::json!({"complete_chain":1,"chunks":1,"sha256":digest}),
    )?;
    let path = dir.join("writer");
    let objects = dir.join("objects");
    origin::seed(&path, r.clone(), objects.clone(), line.as_slice())?;
    Db::open(&path)?
        .begin(false)?
        .export_reader(&dir.join("edge"))?;
    Ok((
        Origin::open(&path, r, objects)?,
        Db::open(&dir.join("edge"))?,
    ))
}

fn request(addr_key: Vec<u8>, view: &str) -> AuthorityRequest {
    AuthorityRequest {
        addr_key,
        chain_id: 1,
        view: view.into(),
        ..Default::default()
    }
}
fn lookup(db: &Db, q: &AuthorityRequest) -> Result<Authority> {
    let Lookup::Found(row) = authority::query(db, q)? else {
        anyhow::bail!("missing view {q:?}")
    };
    Ok(*row)
}
fn packet(n: u64, permissions: Vec<Permission>) -> BlockFrame {
    let mut f = BlockFrame {
        global_seq: n,
        chain_id: 1,
        height: n,
        time_ms: n * 1000,
        ..Default::default()
    };
    f.authority.push(Authority {
        chains: vec![AuthorityCoverage {
            chain_id: 1,
            network: "hub-demo".into(),
            hrp: "cosmos".into(),
            coin_type: 118,
            height: n,
            time_ms: f.time_ms,
            modules: vec!["authz".into(), "feegrant".into()],
            ..Default::default()
        }],
        granted: permissions,
        ..Default::default()
    });
    f
}
fn sync(db: &Db, owner: &[u8], seq: u64, include: bool) -> Result<SyncResponse> {
    state::sync(
        db,
        &SyncRequest {
            addr_keys: vec![owner.to_vec()],
            known_global_seq: seq,
            include_authority: include,
            ..Default::default()
        },
    )
}

#[test]
fn stable_account_and_reverse_control_across_rotations() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (r, initial, block) = inputs();
    let chain = r.chain(1)?.clone();
    let (o, edge) = seed(dir.path(), r, initial)?;
    let owner = state::address(118, &[17; 20])?;
    let operator = state::address(118, &[34; 20])?;
    let mut q = request(owner.clone(), "key");
    let first = lookup(&edge, &q)?;
    assert!(first.chains[0].seeded && !first.chains[0].partial);
    let reverse = |k: &AccountKey| -> Result<AuthorityRequest> {
        Ok(request(chain.key(&k.natural_address)?, "controlled"))
    };
    let old = reverse(&first.keys[0])?;
    assert_eq!(lookup(&edge, &old)?.controlled, first.keys);
    // Hash, event, envelope, and committed final state must agree. All
    // failures must leave the writer at its original sequence.
    let mut variants = Vec::new();
    let mut wrong = block.clone();
    wrong.executions[0].hash = hex::encode([0; 32]);
    variants.push(wrong);
    let mut wrong = block.clone();
    wrong.executions[0].events[1].attributes[0].value = chain.label(&[33; 20])?;
    variants.push(wrong);
    let mut wrong = block.clone();
    wrong.authority_txs = Box::default();
    variants.push(wrong);
    let mut wrong = block.clone();
    wrong.changes.remove(0);
    variants.push(wrong);
    let mut wrong = block.clone();
    wrong.authority_modules = Box::default();
    variants.push(wrong);
    for bad in variants {
        assert!(o.prepare(1, Input::Block(bad)).is_err());
        assert_eq!(o.source_seq()?, 0);
        assert!(o.pending()?.is_none());
    }
    let f = o.prepare(1, Input::Block(block.clone()))?.unwrap();
    assert_eq!(f.global_seq, 2);
    assert_eq!(f.authority[0].rotations.len(), 2);
    assert_eq!(
        f.changes
            .iter()
            .find(|c| c.addr_key == owner)
            .unwrap()
            .transactions
            .len(),
        3
    );
    assert_eq!(
        f.changes
            .iter()
            .find(|c| c.addr_key == operator)
            .unwrap()
            .transactions
            .len(),
        1
    );
    let mut broken = f.clone();
    broken.authority[0].rotations.swap(0, 1);
    assert!(state::apply(&edge, broken).is_err());
    assert_eq!(lookup(&edge, &q)?.keys, first.keys);
    state::apply(&edge, f)?;
    o.confirm(2)?;
    assert!(lookup(&edge, &old)?.controlled.is_empty());
    let now = lookup(&edge, &q)?;
    assert_eq!(lookup(&edge, &reverse(&now.keys[0])?)?.controlled, now.keys);
    let summary = sync(&edge, &owner, 0, true)?.authority.remove(0);
    assert_eq!(summary.keys, now.keys);
    assert_eq!(summary.rotations[0].keys[1].tx_index, 2);
    assert_eq!(summary.rotations[1].keys[1].tx_index, 0);
    let intermediate = &summary.rotations[1].keys[1];
    assert!(
        lookup(&edge, &reverse(intermediate)?)?
            .controlled
            .is_empty()
    );
    assert_eq!(summary.withdrawals.len(), 1);
    assert_eq!(summary.granted.len(), 2);
    assert_eq!(summary.actions[0].granter, now.keys[0].address);
    let received = lookup(&edge, &request(operator.clone(), "received"))?;
    assert_eq!(received.received.len(), 2);
    assert_eq!(
        received
            .received
            .iter()
            .find(|g| g.kind == "authz")
            .unwrap()
            .limits[0]
            .coins[0]
            .amount,
        "750000"
    );
    assert_eq!(
        received
            .received
            .iter()
            .find(|g| g.kind == "feegrant")
            .unwrap()
            .allowed_messages,
        ["/cosmos.bank.v1beta1.MsgSend"]
    );
    assert_eq!(
        lookup(&edge, &request(operator, "actions"))?.actions,
        summary.actions
    );
    assert!(sync(&edge, &owner, 0, false)?.authority.is_empty());
    // The same height can have three distinct signing keys.
    q.height = 100;
    for (pos, i, key) in [
        ("before", 0, &first.keys[0]),
        ("after", 0, intermediate),
        ("before", 1, intermediate),
        ("before", 2, intermediate),
        ("after", 2, &now.keys[0]),
        ("end", 0, &now.keys[0]),
    ] {
        q.position = pos.into();
        q.tx_index = i;
        assert_eq!(lookup(&edge, &q)?.keys[0].key_bytes, key.key_bytes);
    }
    q.height = 98;
    assert!(matches!(authority::query(&edge, &q)?, Lookup::Unknown));
    q.height = 99;
    q.position = "before".into();
    assert!(matches!(authority::query(&edge, &q)?, Lookup::Unknown));
    q.height = 100;
    edge.begin(false)?.export_reader(&dir.path().join("copy"))?;
    let copy = Db::open(&dir.path().join("copy"))?;
    assert_eq!(lookup(&copy, &q)?, lookup(&edge, &q)?);
    assert_eq!(sync(&copy, &owner, 0, true)?.authority[0], summary);
    // A failed execution creates no authority activity. Sequence-only
    // account writes are filtered. Resetting withdrawal restores self.
    let mut next = block.clone();
    next.height += 1;
    next.time_ms += 1000;
    next.hash = hex::encode([101; 32]);
    for exec in &mut next.executions {
        exec.code = 1;
    }
    next.changes.truncate(1);
    let (_, seed, _) = inputs();
    for mut k in seed.changes.into_iter().skip(1) {
        k.delete = true;
        k.value.clear();
        next.changes.push(k);
    }
    let f = o.prepare(2, Input::Block(next))?.unwrap();
    let delta = &f.authority[0];
    assert!(delta.keys.is_empty() && delta.actions.is_empty() && delta.rotations.is_empty());
    state::apply(&edge, f)?;
    let diff = sync(&edge, &owner, 2, true)?.authority.remove(0);
    assert!(diff.granted.is_empty() && diff.withdrawals.is_empty());
    assert_eq!(diff.keys, now.keys);
    Ok(())
}

fn grant(height: u64, operator: u8, expires_ms: u64) -> Permission {
    let (r, _, _) = inputs();
    let chain = r.chain(1).unwrap();
    Permission {
        chain_id: 1,
        height,
        kind: "authz".into(),
        message_type: "/cosmos.bank.v1beta1.MsgSend".into(),
        authorization_type: "/cosmos.authz.v1beta1.GenericAuthorization".into(),
        granter: chain.label(&[17; 20]).unwrap(),
        grantee: chain.label(&[operator; 20]).unwrap(),
        expires_ms,
        ..Default::default()
    }
}

#[test]
fn expiration_replacement_and_paginated_reverse_index_are_atomic() -> Result<()> {
    let d = tempfile::tempdir()?;
    let db = Db::open(d.path())?;
    let owner = state::address(118, &[17; 20])?;
    let grantee = state::address(118, &[90; 20])?;
    let mut grants: Vec<_> = (20..90).map(|i| grant(1, i, 0)).collect();
    grants.push(grant(1, 90, 3000));
    state::apply(&db, packet(1, grants))?;
    let mut q = request(owner.clone(), "granted");
    let page = lookup(&db, &q)?;
    assert!(page.truncated && page.granted.len() == 64 && !page.chains[0].seeded);
    q.cursor = page.next_cursor.clone();
    q.revision = page.revision;
    let next = lookup(&db, &q)?;
    assert_eq!(next.granted.len(), 7);
    assert!(next.next_cursor.is_empty());
    assert!(next.granted.iter().all(|g| !page.granted.contains(g)));
    let mut invalid = q.clone();
    invalid.cursor.push(1);
    assert!(!authority::valid(&invalid));
    state::apply(&db, packet(2, vec![grant(2, 90, 4000)]))?;
    assert!(matches!(authority::query(&db, &q)?, Lookup::Changed));
    let mut reverse = request(grantee.clone(), "received");
    assert_eq!(lookup(&db, &reverse)?.received[0].expires_ms, 4000);
    state::apply(&db, packet(3, vec![]))?;
    assert_eq!(lookup(&db, &reverse)?.received.len(), 1);
    assert_eq!(sync(&db, &grantee, 2, true)?.status, 0);
    state::apply(&db, packet(4, vec![]))?;
    assert!(lookup(&db, &reverse)?.received.is_empty());
    let r = sync(&db, &grantee, 3, true)?;
    assert_eq!(r.status, 1);
    assert!(r.authority[0].received.is_empty());
    let mut cached = SyncRequest {
        addr_keys: vec![grantee.clone()],
        known_global_seq: 3,
        include_authority: true,
        known_authority_seq: 2,
        ..Default::default()
    };
    let expired = state::sync(&db, &cached)?;
    assert!(!expired.authority_unchanged && expired.authority[0].received.is_empty());
    cached.known_authority_seq = 4;
    assert!(!state::valid(&cached));
    assert_eq!(sync(&db, &grantee, 3, false)?.status, 0);
    reverse.minimum_seq = 5;
    assert!(matches!(authority::query(&db, &reverse)?, Lookup::Behind));
    let mut missing = packet(5, vec![]);
    missing.authority.clear();
    assert!(state::apply(&db, missing).is_err());
    let mut control = BlockFrame {
        global_seq: 5,
        mark_degraded: vec![1],
        ..Default::default()
    };
    state::apply(&db, control.clone())?;
    assert!(matches!(authority::query(&db, &reverse)?, Lookup::Behind));
    control.global_seq = 6;
    control.mark_degraded.clear();
    control.mark_healthy = vec![1];
    state::apply(&db, control)?;
    assert!(lookup(&db, &reverse)?.received.is_empty());
    Ok(())
}

#[test]
fn pre_rotation_evidence_never_backdates_a_first_reveal() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (r, mut initial, block) = inputs();
    initial.changes.retain(|x| x.store != "acc");
    let (o, db) = seed(dir.path(), r, initial)?;
    let f = o.prepare(1, Input::Block(block))?.unwrap();
    let witnessed = f.authority[0].rotations[0].keys[0].clone();
    state::apply(&db, f)?;
    let mut q = request(witnessed.addr_key.clone(), "key");
    q.height = 99;
    assert!(lookup(&db, &q)?.keys.is_empty());
    q.height = 100;
    q.position = "before".into();
    let old = lookup(&db, &q)?.keys.remove(0);
    assert!(old.witnessed_before);
    assert_eq!(old.key_bytes, witnessed.key_bytes);
    q.position = "after".into();
    let new = lookup(&db, &q)?.keys.remove(0);
    assert!(!new.witnessed_before);
    assert_ne!(new.key_bytes, old.key_bytes);
    Ok(())
}

#[test]
fn legacy_change_event_uses_preceding_binding_and_signed_new_key() -> Result<()> {
    use base64::{Engine, engine::general_purpose::STANDARD};
    let dir = tempfile::tempdir()?;
    let (r, initial, mut block) = inputs();
    let (o, db) = seed(dir.path(), r, initial)?;
    for index in [0, 2] {
        let row = &mut block.authority_txs[index];
        let mut raw = STANDARD.decode(&row.data)?;
        let marker = b"MsgRotatePubKey";
        let pos = raw.windows(marker.len()).position(|p| p == marker).unwrap();
        raw[pos..pos + marker.len()].copy_from_slice(b"MsgChangePubKey");
        row.data = STANDARD.encode(&raw);
        let tx = &mut block.executions[index];
        tx.hash = hex::encode(Sha256::digest(raw));
        tx.events[0].attributes[0].value = "/cosmos.auth.v1beta1.MsgChangePubKey".into();
        let e = &mut tx.events[1];
        e.kind = "change_pubkey".into();
        e.attributes.retain(|a| a.key.ends_with("address"));
        for a in &mut e.attributes {
            a.key = a.key.replace("pub_key", "pubkey");
            a.value = serde_json::from_str(&a.value)?;
        }
    }
    let f = o.prepare(1, Input::Block(block))?.unwrap();
    let rotations = &f.authority[0].rotations;
    assert_eq!(rotations.len(), 2);
    assert_eq!(
        rotations[0].keys[1].key_bytes,
        rotations[1].keys[0].key_bytes
    );
    state::apply(&db, f)?;
    assert_eq!(
        lookup(&db, &request(state::address(118, &[17; 20])?, "rotations"))?
            .rotations
            .len(),
        2
    );
    Ok(())
}
