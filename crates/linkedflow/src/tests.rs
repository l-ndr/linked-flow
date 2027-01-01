//! What must hold across the whole store, checked against its tables and files.

use crate::{
    engine::{Engine, Options},
    model::{Batch, DIM, Event, Insert, Patch, Record, Search, Start, State, Write},
    read,
    search::{postings, vector},
    session::{load_session, metadata, order},
    storage::{CATALOG, Directory, EVENTS, FORMAT, ROOT, SKETCHES, VECTORS, pack},
};
use anyhow::{Context, Result};
use redb::{ReadableDatabase, ReadableTable, TableDefinition as Def};
use serde_json::json;
use std::{fs, path::Path, sync::Arc};
use uuid::Uuid;

#[test]
fn a_store_in_another_format_is_refused() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let db = Engine::open(tmp.path())?;
    let mut manifest = pack(&read::manifest(&db.db.begin_read()?)?)?;
    assert_eq!(manifest[0], CATALOG);
    for tag in [0, 11, 0x80, CATALOG + 1, u8::MAX] {
        manifest[0] = tag;
        assert!(crate::storage::migrate::manifest(&manifest).is_err());
    }
    let tx = db.db.begin_write()?;
    tx.open_table(ROOT)?.insert(0, manifest.as_slice())?;
    tx.commit()?;
    drop(db);
    for db in [Engine::open(tmp.path()), Engine::open_existing(tmp.path())] {
        let err = db.err().context("opened")?;
        assert!(err.to_string().contains("unsupported catalog format"));
    }
    Ok(())
}

#[test]
fn missing_manifest_never_reinitializes_other_tables() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let db = Engine::open(tmp.path())?;
    let file = db.log.path(1);
    let tx = db.db.begin_write()?;
    tx.delete_table(ROOT)?;
    tx.commit()?;
    drop(db);
    fs::remove_file(file)?;
    // An empty local segment directory alone cannot identify a new store.
    for _ in 0..2 {
        let error = Engine::open(tmp.path()).err().context("reset catalog")?;
        assert!(error.to_string().contains("missing manifest"));
    }
    Ok(())
}

#[test]
fn wrong_store_is_rejected_before_segment_recovery() -> Result<()> {
    let root = tempfile::tempdir()?;
    let path = root.path().join("work");
    let wrong = Uuid::new_v4();
    assert!(Engine::open_pinned(&path, Options::default(), wrong).is_err());
    assert!(!path.exists());
    let db = Engine::open(&path)?;
    let id = db.store_id();
    let tail = db.log.path(1);
    drop(db);
    fs::write(&tail, b"pending")?;
    assert!(Engine::open_pinned(&path, Options::default(), wrong).is_err());
    assert_eq!(fs::read(&tail)?, b"pending");
    let db = Engine::open_pinned(&path, Options::default(), id)?;
    assert_eq!(db.store_id(), id);
    assert_eq!(fs::metadata(&tail)?.len(), 0);
    Ok(())
}

#[test]
fn nested_store_and_archive_keep_absolute_paths() -> Result<()> {
    let tmp = tempfile::tempdir_in(".")?;
    let relative = Path::new(tmp.path().file_name().unwrap());
    let root = relative.join("new/local/store");
    let cold = relative.join("new/remote/archive");
    let db = Engine::with_options(
        &root,
        Options {
            archive: Some(Arc::new(Directory(cold.clone()))),
            ..Default::default()
        },
    )?;
    assert!(db.log.dir.is_absolute());
    let bound = db.log.archive.as_ref().unwrap().directory_path().unwrap();
    assert!(bound.is_absolute());
    assert_eq!(bound.canonicalize()?, cold.canonicalize()?);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        for directory in [root, cold, relative.join("new")] {
            assert_eq!(directory.metadata()?.permissions().mode() & 0o077, 0);
        }
    }
    Ok(())
}

#[cfg(unix)]
#[test]
fn reject_redirected_segments_and_archive_aliases() -> Result<()> {
    use std::os::unix::fs::symlink;
    let tmp = tempfile::tempdir()?;
    let hot = tmp.path().join("segments");
    let cold = tmp.path().join("cold");
    fs::create_dir(&cold)?;
    symlink(&cold, &hot)?;
    assert!(Engine::open(tmp.path()).is_err());
    assert!(fs::read_dir(&cold)?.next().is_none());
    fs::remove_file(&hot)?;
    let options = |dir| Options {
        archive: Some(Arc::new(Directory(dir))),
        ..Default::default()
    };
    assert!(Engine::with_options(tmp.path(), options(hot.clone())).is_err());
    let db = Engine::with_options(tmp.path(), options(cold.clone()))?;
    let session = db.write(Write::Start(Start {
        title: "alias".into(),
        ..Default::default()
    }))?;
    let id = Uuid::new_v4();
    db.write(Write::Append(
        serde_json::from_value(session["id"].clone())?,
        serde_json::from_value(json!({
            "expectedHead":null, "entities":[{"id":id,"kind":"message","body":"retained"}]
        }))?,
    ))?;
    fs::remove_dir(&cold)?;
    symlink(&hot, &cold)?;
    assert!(db.archive_one(std::time::Duration::ZERO).is_err());
    assert_eq!(db.stats()?["archived_segments"], 0);
    assert_eq!(db.entity(id)?["body"], "retained");
    fs::remove_file(&cold)?;
    fs::create_dir(&cold)?;
    assert!(db.archive_one(std::time::Duration::ZERO)?);
    assert_eq!(db.verify()?, 1);
    Ok(())
}

#[test]
fn stale_and_missing_filter_entries_can_be_rebuilt_offline() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let mut db = Engine::open(tmp.path())?;
    let start = db.write(Write::Start(serde_json::from_value(
        json!({"title":"filters"}),
    )?))?;
    let sid = serde_json::from_value(start["id"].clone())?;
    let id = Uuid::new_v4();
    db.write(Write::Append(sid, serde_json::from_value(json!({
        "expectedHead":null, "entities":[{
            "id":id,"kind":"message","body":"text","meta":{"value":0.125},"embedding":vec![1.0;DIM]
        }]
    }))?))?;
    let seq = db.revision()?;
    let row = read::record(&db.db.begin_read()?, seq)?;
    assert_eq!(Record::identity(&pack(&row)?)?, (id, sid));
    let original = db.stats()?;
    let mut edits = metadata::Edits::default();
    edits.add(seq, &json!({"value":0.25}));
    let tx = db.db.begin_write()?;
    edits.flush(&tx)?;
    tx.commit()?;
    assert_eq!(
        db.verify().unwrap_err().to_string(),
        "stale metadata filter entry"
    );
    assert_eq!(db.rebuild_filters()?, 1);
    assert_eq!(db.verify()?, 1);
    assert_eq!(db.stats()?, original);
    let key = metadata::key("value", &json!(0.125)).unwrap();
    let tx = db.db.begin_write()?;
    tx.open_table(metadata::FIELDS)?
        .remove((key.as_slice(), seq >> 16))?;
    tx.commit()?;
    assert_eq!(
        db.verify().unwrap_err().to_string(),
        "missing metadata filter block"
    );
    db.rebuild_filters()?;
    drop(db);
    let db = Engine::open_existing(tmp.path())?;
    assert_eq!(db.verify()?, 1);
    assert_eq!(db.stats()?, original);
    let query: Search = serde_json::from_value(json!({"q":"text", "filters":{"value":0.125}}))?;
    assert_eq!(db.search(&query)?["entities"][0]["id"], json!(id));
    Ok(())
}

#[test]
fn verify_detects_damaged_metadata_and_embedding_indexes() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let db = Engine::open(tmp.path())?;
    let session = db.write(Write::Start(serde_json::from_value(
        json!({"title":"check", "orgId":"org", "ownerId":"user"}),
    )?))?;
    let sid = serde_json::from_value(session["id"].clone())?;
    let id = Uuid::new_v4();
    db.write(Write::Append(
        sid,
        serde_json::from_value(json!({
            "expectedHead":null, "entities":[{
                "id":id,"kind":"message","body":"text","embedding":vec![1.0;DIM]
            }]
        }))?,
    ))?;
    let seq = db.revision()?;
    db.write(Write::Patch(
        id,
        Patch {
            expected_revision: 0,
            meta: json!({"color":"blue"}),
        },
    ))?;
    assert_eq!(db.verify()?, 1);
    let revision = db.revision()?;
    let row = read::record(&db.db.begin_read()?, seq)?;
    let key = (row.at, seq);
    let tx = db.db.begin_write()?;
    tx.open_table(metadata::META)?
        .insert(seq, (revision, b"{".as_slice()))?;
    tx.commit()?;
    assert!(db.verify().is_err());

    let tx = db.db.begin_write()?;
    tx.open_table(metadata::META)?
        .insert(seq, (revision, br#"{"color":"blue"}"#.as_slice()))?;
    tx.open_table(VECTORS)?
        .insert(key, [0u8; DIM + 4].as_slice())?;
    tx.commit()?;
    assert!(db.verify().is_err());

    let tx = db.db.begin_write()?;
    tx.open_table(VECTORS)?
        .insert(key, vector::quantize(&[1.0; DIM])?.as_slice())?;
    let mut page = tx.open_table(SKETCHES)?.get(0)?.unwrap().value().to_vec();
    page[16] ^= 1;
    tx.open_table(SKETCHES)?.insert(0, page.as_slice())?;
    tx.commit()?;
    assert!(db.verify().is_err());

    let tx = db.db.begin_write()?;
    page[16] ^= 1;
    tx.open_table(SKETCHES)?.insert(0, page.as_slice())?;
    tx.commit()?;
    assert_eq!(db.verify()?, 1);
    let tx = db.db.begin_write()?;
    let s = load_session(&tx, sid)?;
    metadata::feed(&tx, &s, false)?;
    tx.commit()?;
    assert!(db.verify().is_err());
    Ok(())
}

#[test]
fn verify_rejects_two_events_pointing_to_the_same_body() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let db = Engine::open(tmp.path())?;
    let s = db.write(Write::Start(Start {
        title: "frame layout".into(),
        ..Default::default()
    }))?;
    db.write(Write::Append(
        serde_json::from_value(s["id"].clone())?,
        serde_json::from_value(json!({"expectedHead":null, "entities":[
            {"id":Uuid::new_v4(),"kind":"message","body":"first"},
            {"id":Uuid::new_v4(),"kind":"message","body":"second"}
        ]}))?,
    ))?;
    assert_eq!(db.verify()?, 2);
    let seq = db.revision()?;
    let mut second = read::record(&db.db.begin_read()?, seq)?;
    second.loc = read::record(&db.db.begin_read()?, seq - 1)?.loc;
    let tx = db.db.begin_write()?;
    tx.open_table(EVENTS)?
        .insert(seq, pack(&second)?.as_slice())?;
    tx.commit()?;
    // The checksum and both JSON envelopes are valid, but one event
    // now returns the other event's text.
    assert_eq!(db.entity(second.id)?["body"], "first");
    assert!(db.verify().is_err());
    Ok(())
}

#[test]
fn verify_checks_a_fork_without_local_events() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let db = Engine::open(tmp.path())?;
    let create = |from| {
        Write::Start(Start {
            title: "test".into(),
            from,
            ..Default::default()
        })
    };
    let source = serde_json::from_value(db.write(create(None))?["id"].clone())?;
    let event = Uuid::new_v4();
    db.write(Write::Append(
        source,
        serde_json::from_value(
            json!({"expectedHead":null,"entities":[{"id":event,"kind":"message","body":"first"}]}),
        )?,
    ))?;
    let fork = db.write(create(Some(event)))?;
    let id: Uuid = serde_json::from_value(fork["id"].clone())?;
    assert_eq!(db.verify()?, 1);
    let tx = db.db.begin_write()?;
    tx.open_table(order::ROOTS)?
        .remove((id.as_u128(), fork["revision"].as_u64().unwrap()))?;
    tx.commit()?;
    assert!(db.verify().is_err());
    Ok(())
}
#[test]
fn repair_and_metadata_preserve_record_locations_postings_and_vectors() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let db = Engine::open(tmp.path())?;
    let s = db.write(Write::Start(Start {
        title: "demo".into(),
        ..Default::default()
    }))?;
    let sid = serde_json::from_value(s["id"].clone())?;
    let [a, b, x] = [Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4()];
    let events = [a, b].map(|id| Event {
        id,
        kind: "message".into(),
        body: json!("fixed body"),
        meta: json!({"label":"red"}),
        added_at: None,
        embedding: Some(vec![0.5; DIM]),
        state: State::Done,
    });
    db.write(Write::Append(
        sid,
        Batch {
            entities: events.into(),
            embedding_model: None,
            expected_head: None,
        },
    ))?;
    let old = db.db.begin_read()?;
    let before = fs::read(db.log.path(1))?;
    let repair: Insert = serde_json::from_value(
        json!({"operationId":"op","after":a,"before":b,"afterDepth":1,
        "expectedRevision":3,"entity":{"id":x,"kind":"tool_result","body":"fixed body","embedding":vec![0.7;DIM]}}),
    )?;
    db.write(Write::Insert(sid, Box::new(repair)))?;
    db.write(Write::Patch(
        a,
        Patch {
            expected_revision: 0,
            meta: json!({"label":"blue"}),
        },
    ))?;
    assert!(fs::read(db.log.path(1))?.starts_with(&before));
    let new = db.db.begin_read()?;
    macro_rules! unchanged {
        ($def:expr) => {{
            let current = new.open_table($def)?;
            for entry in old.open_table($def)?.iter()? {
                let (k, v) = entry?;
                assert_eq!(current.get(k.value())?.unwrap().value(), v.value());
            }
        }};
    }
    unchanged!(EVENTS);
    // The first batch of events started the only posting tree.
    unchanged!(Def::<&[u8], &[u8]>::new(&postings::name(2)));
    unchanged!(VECTORS);
    assert!(
        new.open_table(SKETCHES)?
            .get(0)?
            .unwrap()
            .value()
            .starts_with(old.open_table(SKETCHES)?.get(0)?.unwrap().value())
    );
    Ok(())
}

#[test]
fn compaction_respects_a_failed_writer() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let mut db = Engine::open(tmp.path())?;
    db.writer.get_mut().failed = true;
    assert!(db.compact().is_err());
    assert!(db.maintain().is_err());
    assert!(!db.writer_available());
    drop(db);
    assert!(Engine::open_existing(tmp.path())?.writer_available());
    Ok(())
}

#[test]
fn untagged_store_opens_in_place_and_restore_upgrades_only_the_copy() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("store");
    let db = Engine::open(&path)?;
    let mut m = read::manifest(&db.db.begin_read()?)?;
    m.version = 1;
    let tx = db.db.begin_write()?;
    crate::storage::save_manifest(&tx, &m)?;
    tx.commit()?;
    assert!(Engine::upgrade_catalog(&path, None).is_err());
    drop(db);
    assert!(Engine::upgrade_catalog(&path, Some(Uuid::new_v4())).is_err());
    let db = Engine::open_existing_pinned(&path, m.store)?;
    db.write(Write::Start(Start {
        title: "one".into(),
        ..Default::default()
    }))?;
    let pack = tmp.path().join("store.lfpack");
    db.backup(&pack)?;
    let dest = tmp.path().join("restored");
    Engine::restore(&pack, &dest)?;
    let restored = Engine::open_existing_pinned(&dest, m.store)?;
    assert_eq!(restored.stats()?["version"], FORMAT);
    assert_eq!(restored.stats()?["upgrade_available"], false);
    assert_eq!(restored.revision()?, 1);
    let original = Engine::open_existing(&path)?.stats()?;
    assert_eq!(original["version"], 1);
    assert_eq!(original["upgrade_available"], true);
    assert_eq!(Engine::upgrade_catalog(&path, Some(m.store))?, FORMAT);
    Ok(())
}

#[test]
fn compact_formats_keep_their_layout_until_upgrade() -> Result<()> {
    for version in [8, 9, 10] {
        check_compact_format(version)?;
    }
    Ok(())
}

fn check_compact_format(version: u8) -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = Engine::open(dir.path())?;
    let mut m = read::manifest(&db.db.begin_read()?)?;
    m.version = version;
    let tx = db.db.begin_write()?;
    crate::storage::save_manifest(&tx, &m)?;
    tx.commit()?;
    drop(db);

    let db = Engine::open_existing_pinned(dir.path(), m.store)?;
    let id = serde_json::from_value(
        db.write(Write::Start(Start {
            title: "upgrade".into(),
            ..Default::default()
        }))?["id"]
            .clone(),
    )?;
    let text = (0..5000)
        .map(|n| format!("keyword{n} "))
        .collect::<String>();
    let mut head = None;
    for body in [text, "latest".into()] {
        let event: Event =
            serde_json::from_value(json!({"id":Uuid::new_v4(),"body":body,"kind":"user"}))?;
        let next = event.id;
        db.write(Write::Append(
            id,
            Batch {
                expected_head: head,
                entities: vec![event],
                embedding_model: None,
            },
        ))?;
        head = Some(next);
    }
    let q = Search {
        q: "keyword33".into(),
        ..Default::default()
    };
    let before = db.search(&q)?["entities"][0]["id"].clone();
    assert!(before.is_string());
    if version < 10 {
        assert!(!db.compact_postings()?);
    }
    assert_eq!(db.stats()?["version"], version);
    assert_eq!(db.stats()?["upgrade_available"], true);
    let rev = db.revision()?;
    drop(db);
    Engine::upgrade_catalog(dir.path(), Some(m.store))?;
    let mut db = Engine::open_existing_pinned(dir.path(), m.store)?;
    assert_eq!(db.maintain()?["packed_runs"], 1);
    assert_eq!(db.stats()?["version"], FORMAT);
    assert_eq!(db.revision()?, rev);
    assert_eq!(db.search(&q)?["entities"][0]["id"], before);
    assert_eq!(db.verify()?, 2);
    Ok(())
}
