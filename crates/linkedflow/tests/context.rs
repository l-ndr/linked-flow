//! A context window follows session order and the caller's token budget,
//! including when the history is shared, corrected or archived.
use anyhow::Result;
use linkedflow::{Batch, Directory, Engine, Event, Insert, Options, Patch, Start, Write};
use serde_json::{Value, json};
use std::{process::Command, sync::Arc, time::Duration};
use uuid::Uuid;

fn session(db: &Engine, from: Option<Uuid>) -> Result<Uuid> {
    let s = db.write(Write::Start(Start {
        title: "window".into(),
        from,
        ..Default::default()
    }))?;
    Ok(serde_json::from_value(s["id"].clone())?)
}

fn event(n: u128, count: Value) -> Event {
    serde_json::from_value(json!({
        "id":Uuid::from_u128(n), "kind":"user", "body":"abc", "meta":{"tokenCount":count}
    }))
    .unwrap()
}

fn append(db: &Engine, sid: Uuid, expected_head: Option<Uuid>, entities: Vec<Event>) -> Result<()> {
    db.write(Write::Append(
        sid,
        Batch {
            expected_head,
            entities,
            embedding_model: None,
        },
    ))?;
    Ok(())
}

#[test]
fn clients_can_raise_or_lower_the_default_context_budget() -> Result<()> {
    let root = tempfile::tempdir()?;
    let db = Engine::open(root.path())?;
    let id = session(&db, None)?;
    // The middle event's zero count falls back to three estimated tokens.
    // Charging it for free would let the first event into the window.
    append(
        &db,
        id,
        None,
        vec![
            event(1, json!(1)),
            event(2, json!(0)),
            event(3, json!(399_997)),
        ],
    )?;
    let window = db.context(id, None)?;
    assert_eq!(window["budget"], 400_000);
    assert_eq!(window["tokens"], 400_000);
    assert_eq!(window["estimated_entities"], 1);
    assert_eq!(window["cutoff"], "tokens");
    assert_eq!(window["entities"][0]["depth"], 2);
    assert_eq!(db.context(id, Some(400_000))?, window);
    for request in [400_001, u64::MAX] {
        let larger = db.context(id, Some(request))?;
        assert_eq!(larger["budget"], request);
        assert_eq!(larger["tokens"], 400_001);
        assert_eq!(larger["entities"][0]["depth"], 1);
        assert!(larger["cutoff"].is_null());
    }
    let smaller = db.context(id, Some(399_999))?;
    assert_eq!(smaller["budget"], 399_999);
    assert_eq!(smaller["tokens"], 399_997);
    assert_eq!(smaller["entities"][0]["depth"], 3);
    assert_eq!(db.history(id, 0, 3)?.len(), 3);
    Ok(())
}

#[test]
fn patches_affect_shared_events_but_insertions_follow_the_session() -> Result<()> {
    let root = tempfile::tempdir()?;
    let db = Engine::open(root.path())?;
    let id = session(&db, None)?;
    let empty = db.context(id, None)?;
    assert_eq!(empty["budget"], 400_000);
    assert_eq!(empty["tokens"], 0);
    assert_eq!(empty["entities"], json!([]));
    assert!(empty["cutoff"].is_null());
    assert!(db.context(id, Some(0)).is_err());
    let (a, b, c) = (event(1, json!(3)), event(2, json!(4)), event(3, json!(9)));
    let (first, middle, last) = (a.id, b.id, c.id);
    append(&db, id, None, vec![a, c])?;
    let fork = session(&db, Some(last))?;
    db.write(Write::Insert(
        id,
        Box::new(Insert {
            operation_id: "correct".into(),
            expected_revision: db.session(id)?["revision"].as_u64().unwrap(),
            after: first,
            before: last,
            after_depth: 1,
            entity: b,
            embedding_model: None,
        }),
    ))?;
    let single = db.context(id, Some(9))?;
    assert_eq!(single["entities"][0]["predecessor"], json!(middle));
    assert_eq!(single["entities"][0]["parent"], json!(first));
    assert_eq!(single["cutoff"], "tokens");
    let patch = db.write(Write::Patch(
        last,
        Patch {
            expected_revision: 0,
            meta: json!({"tokenCount":1}),
        },
    ))?;
    let current = db.context(id, Some(5))?;
    assert_eq!(current["tokens"], 5);
    assert_eq!(current["estimated_entities"], 0);
    assert_eq!(current["depth"], 3);
    assert_eq!(current["head"], json!(last));
    assert_eq!(current["revision"], db.session(id)?["revision"]);
    let rows = &current["entities"];
    assert_eq!(rows[0]["id"], json!(middle));
    assert_eq!(rows[0]["depth"], 2);
    assert_eq!(rows[0]["predecessor"], json!(first));
    assert_eq!(rows[1]["tokens"], 1);
    assert_eq!(rows[1]["estimated"], false);
    assert_eq!(rows[1]["metadata_revision"], patch["metadata_revision"]);
    let inherited = db.context(fork, Some(5))?;
    assert_eq!(inherited["tokens"], 4);
    assert_eq!(inherited["entities"][0]["id"], json!(first));
    assert!(inherited["cutoff"].is_null());
    drop(db);
    let reply = Command::new(env!("CARGO_BIN_EXE_lf"))
        .env_remove("LF_EXPECTED_STORE_ID")
        .arg(root.path())
        .args(["context", &id.to_string(), "5"])
        .output()?;
    assert!(reply.status.success());
    assert_eq!(serde_json::from_slice::<Value>(&reply.stdout)?, current);
    Ok(())
}

#[test]
fn estimates_round_up_and_excluded_bodies_stay_cold() -> Result<()> {
    let root = tempfile::tempdir()?;
    let cold = tempfile::tempdir()?;
    let db = Engine::with_options(
        root.path(),
        Options {
            archive: Some(Arc::new(Directory(cold.path().into()))),
            ..Default::default()
        },
    )?;
    let id = session(&db, None)?;
    append(
        &db,
        id,
        None,
        vec![event(1, json!(1)), event(2, json!(u64::MAX))],
    )?;
    assert!(db.archive_one(Duration::ZERO)?);
    let empty = db.context(id, None)?;
    assert_eq!(empty["entities"], json!([]));
    assert_eq!(empty["cutoff"], "tokens");
    let mut missing = event(3, Value::Null);
    missing.meta = json!({});
    append(
        &db,
        id,
        Some(Uuid::from_u128(2)),
        vec![
            missing,
            event(4, json!(0)),
            event(5, json!(-1)),
            event(6, json!(1.5)),
            event(7, json!("7")),
        ],
    )?;
    let local = db.context(id, Some(u64::MAX))?;
    assert_eq!(local["estimated_entities"], 5);
    // The compact record ["abc",{}] occupies ten bytes.
    assert_eq!(local["tokens"], 15);
    assert_eq!(local["entities"][0]["estimated"], true);
    assert_eq!(local["entities"][0]["tokens"], 3);
    assert_eq!(db.stats()?["cold"]["range_requests"], 0);
    Ok(())
}

#[test]
fn tiny_counts_cannot_bypass_byte_or_entity_limits() -> Result<()> {
    let root = tempfile::tempdir()?;
    let db = Engine::open(root.path())?;
    let id = session(&db, None)?;
    let mut head = None;
    for n in (1..=2100).step_by(100) {
        let rows = (n..n + 100).map(|i| event(i, json!(1))).collect();
        append(&db, id, head, rows)?;
        head = Some(Uuid::from_u128(n + 99));
    }
    let tiny = db.context(id, None)?;
    assert_eq!(tiny["cutoff"], "entities");
    assert_eq!(tiny["tokens"], 2048);
    assert_eq!(tiny["entities"][0]["depth"], 53);
    assert_eq!(tiny["entities"][2047]["depth"], 2100);
    for i in 2101..=2105 {
        let mut large = event(i, json!(1));
        large.body = json!(" ".repeat(900_000));
        append(&db, id, head, vec![large])?;
        head = Some(Uuid::from_u128(i));
    }
    let large = db.context(id, None)?;
    assert_eq!(large["cutoff"], "bytes");
    assert_eq!(large["tokens"], 4);
    assert_eq!(large["entities"][0]["depth"], 2102);
    Ok(())
}
