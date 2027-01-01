use anyhow::Result;
use linkedflow::*;
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use uuid::Uuid;

fn uid(n: u128) -> Uuid {
    Uuid::from_u128(n)
}

fn session(db: &Engine) -> Result<Uuid> {
    let s = db.write(Write::Start(serde_json::from_value(
        json!({"title":"project","orgId":"org","ownerId":"dev"}),
    )?))?;
    Ok(serde_json::from_value(s["id"].clone())?)
}

fn event(n: u128, body: Value) -> Event {
    serde_json::from_value(json!({"id":uid(n),"kind":"message","body":body})).unwrap()
}

fn append(s: Uuid, head: Option<Uuid>, events: Vec<Event>) -> Write {
    Write::Append(
        s,
        Batch {
            expected_head: head,
            entities: events,
            embedding_model: None,
        },
    )
}

fn deferred(db: &Engine, writes: Vec<Write>) -> Result<()> {
    for reply in db.write_group_deferred(writes)? {
        reply?;
    }
    Ok(())
}

fn query(q: &str) -> Search {
    Search {
        q: q.into(),
        ..Default::default()
    }
}

#[test]
fn scoped_recency_and_rank_fusion_survive_compaction_and_reopen() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut db = Engine::open(root.path())?;
    let now = chrono::Utc::now();
    // The older tie arrives later. Each distractor violates just one filter.
    for (id, days, text, vector, org, owner) in [
        (1, 14, "needle", true, "org", "dev"),
        (2, 56, "needle", true, "org", "dev"),
        (3, 1, "needle", false, "org", "dev"),
        (4, 2, "other", true, "org", "dev"),
        (5, 0, "needle needle", true, "other", "dev"),
        (6, 0, "needle needle", true, "org", "other"),
        (7, 0, "needle needle", true, "org", "dev"),
    ] {
        let s = db.write(Write::Start(Start {
            title: "project".into(),
            org_id: Some(org.into()),
            owner_id: Some(owner.into()),
            ..Default::default()
        }))?;
        let mut e = event(id, json!(text));
        e.added_at = Some(now - chrono::Duration::days(days));
        e.embedding = vector.then(|| vec![1.; DIM]);
        e.meta = json!({"active": id != 7});
        db.write(append(
            serde_json::from_value(s["id"].clone())?,
            None,
            vec![e],
        ))?;
    }
    // Seal the run containing the hits without changing their term frequencies.
    let words = (0..4100).map(|i| format!("word{i} ")).collect::<String>();
    db.write(append(session(&db)?, None, vec![event(8, json!(words))]))?;
    let check = |db: &Engine| -> Result<()> {
        for (mode, expected) in [
            (Mode::Keyword, &[3, 1, 2][..]),
            (Mode::Semantic, &[4, 1, 2]),
            (Mode::Hybrid, &[1, 2, 3, 4]),
        ] {
            let hits = db.search(&Search {
                mode,
                embedding: (mode != Mode::Keyword).then(|| vec![1.; DIM]),
                org_id: Some("org".into()),
                owner_id: Some("dev".into()),
                filters: [("active".into(), json!(true))].into(),
                ..query("needle")
            })?;
            let entities = hits["entities"].as_array().unwrap();
            let sessions = hits["sessions"].as_array().unwrap();
            assert_eq!(entities.len(), expected.len());
            assert_eq!(sessions.len(), expected.len());
            for (i, &id) in expected.iter().enumerate() {
                assert_eq!(entities[i]["id"], json!(uid(id)));
                assert_eq!(sessions[i]["entity_id"], json!(uid(id)));
                assert_eq!(sessions[i]["score"], entities[i]["score"]);
                // Equal relevance gives rank one on each matching path. After
                // one and four half-lives the bonus is 0.75/2 and 0.75/16.
                if id == 1 || id == 2 {
                    let paths = if mode == Mode::Hybrid { 2. } else { 1. };
                    let boost = if id == 1 { 1.375 } else { 1.046875 };
                    let score = entities[i]["score"].as_f64().unwrap();
                    assert!((score * 61. / paths - boost).abs() < 0.001);
                }
            }
        }
        Ok(())
    };
    check(&db)?;
    db.compact()?;
    drop(db);
    let db = Engine::open_existing(root.path())?;
    assert_eq!(db.stats()?["packed_trees"], 1);
    check(&db)
}

#[test]
fn pending_is_durable_and_does_not_delay_metadata_vectors_or_retries() -> Result<()> {
    let root = tempfile::tempdir()?;
    let path = root.path().join("main");
    let db = Engine::open(&path)?;
    let s = session(&db)?;
    let mut e = event(1, json!({"text":"Original answer"}));
    e.meta = json!({"status":"obsolete"});
    e.embedding = Some(vec![1.; DIM]);
    e.added_at = Some("2024-01-01T00:00:00Z".parse()?);
    let cmd = append(s, None, vec![e, event(2, json!("Final answer"))]);
    let replies = db.write_group_deferred(vec![
        cmd.clone(),
        cmd,
        append(s, None, vec![event(3, json!("conflict"))]),
        append(s, Some(uid(2)), vec![event(4, Value::Null)]),
    ])?;
    assert_eq!(replies[0].as_ref().unwrap()["replay"], false);
    assert_eq!(replies[1].as_ref().unwrap()["replay"], true);
    assert!(matches!(replies[2], Err(Fault::Conflict(_))));
    assert!(matches!(replies[3], Err(Fault::Invalid(_))));
    db.write(Write::Patch(
        uid(1),
        Patch {
            expected_revision: 0,
            meta: json!({"status":"resolved"}),
        },
    ))?;
    let status = TextIndexStatus {
        committed_through: 4,
        indexed_through: 1,
        pending_batches: 1,
    };
    assert_eq!(db.text_index_status()?, status);
    assert_eq!(db.entity(uid(1))?["body"]["text"], "Original answer");
    assert_eq!(db.verify()?, 2);
    let backup = root.path().join("saved.lfpack");
    db.backup(&backup)?;
    let dest = root.path().join("restored");
    Engine::restore(backup, &dest)?;
    for path in [path, dest] {
        let db = Engine::open_existing(&path)?;
        let invalid = serde_json::from_value(json!({"q":"answer","filters":{"bad":[1]}}))?;
        assert!(db.search(&invalid).is_err());
        let response = db.search_indexed(&query("answer"))?;
        assert_eq!(response["entities"], json!([]));
        assert_eq!(response["text_index"], json!(status));
        assert_eq!(
            db.search_indexed(&query("resolved"))?["entities"][0]["id"],
            json!(uid(1))
        );
        assert_eq!(
            db.search_indexed(&query("obsolete"))?["entities"],
            json!([])
        );
        let semantic = Search {
            embedding: Some(vec![1.; DIM]),
            mode: Mode::Semantic,
            ..Default::default()
        };
        assert_eq!(db.search(&semantic)?["entities"][0]["id"], json!(uid(1)));
        assert_eq!(db.text_index_status()?, status);
        let q = serde_json::from_value(
            json!({"q":"\"original answer\" resolved","orgId":"org","ownerId":"dev","filters":{"status":"resolved"}}),
        )?;
        assert_eq!(db.search(&q)?["entities"][0]["id"], json!(uid(1)));
        let hits = db.search_indexed(&query("answer"))?;
        assert_eq!(hits["entities"][0]["id"], json!(uid(2)));
        assert_eq!(hits["text_index"]["indexed_through"], 4);
        assert_eq!(db.index_pending()?, 0);
        assert_eq!(db.flush_text_index()?, 4);
        assert!(db.changes(4, 10)?.is_empty());
        assert_eq!(db.verify()?, 2);
    }
    Ok(())
}

#[test]
fn pending_survives_forks_and_insertions_without_replaying_the_order_tree() -> Result<()> {
    let root = tempfile::tempdir()?;
    let db = Engine::open(root.path())?;
    let s = session(&db)?;
    deferred(
        &db,
        vec![append(
            s,
            None,
            vec![event(1, json!("first")), event(3, json!("last"))],
        )],
    )?;
    let revision = db.revision()?;
    let fork = db.write(Write::Start(serde_json::from_value(
        json!({"title":"branch","from":uid(3),"ownerId":"branch"}),
    )?))?;
    let repair = Write::Insert(
        s,
        Box::new(Insert {
            expected_revision: revision,
            operation_id: "recover".into(),
            after: uid(1),
            before: uid(3),
            after_depth: 1,
            entity: event(2, json!("between")),
            embedding_model: None,
        }),
    );
    deferred(&db, vec![repair])?;
    assert_eq!(
        db.search_indexed(&query("between"))?["entities"][0]["depth"],
        2
    );
    assert_eq!(db.text_index_status()?.pending_batches, 1);
    let mut q = query("last");
    assert_eq!(db.search(&q)?["entities"][0]["depth"], 3);
    q.owner_id = Some("branch".into());
    let row = &db.search(&q)?["entities"][0];
    assert_eq!(row["session_id"], fork["id"]);
    assert_eq!(row["depth"], 2);
    assert_eq!(db.verify()?, 3);
    Ok(())
}

#[test]
fn bounded_work_and_large_inline_fallback() -> Result<()> {
    let root = tempfile::tempdir()?;
    let db = Engine::open(root.path())?;
    let s = session(&db)?;
    let make = |i| {
        append(
            s,
            (i > 1).then(|| uid(i - 1)),
            vec![event(i, json!("queued"))],
        )
    };
    deferred(&db, (1..=64).map(make).collect())?;
    deferred(
        &db,
        vec![
            make(65),
            append(
                s,
                Some(uid(65)),
                vec![event(
                    66,
                    json!(format!("inline {}", "x".repeat(128 << 10))),
                )],
            ),
        ],
    )?;
    assert_eq!(db.text_index_status()?.pending_batches, 65);
    assert_eq!(
        db.search_indexed(&query("inline"))?["entities"][0]["id"],
        json!(uid(66))
    );
    assert_eq!(db.index_pending()?, 64);
    assert_eq!(
        db.text_index_status()?,
        TextIndexStatus {
            committed_through: 67,
            indexed_through: 65,
            pending_batches: 1
        }
    );
    assert_eq!(db.index_pending()?, 1);
    deferred(
        &db,
        (67..=71)
            .map(|i| {
                append(
                    s,
                    Some(uid(i - 1)),
                    vec![event(i, json!("z".repeat(120 << 10)))],
                )
            })
            .collect(),
    )?;
    assert_eq!(db.index_pending()?, 4);
    assert_eq!(db.flush_text_index()?, 72);
    assert_eq!(db.verify()?, 71);
    Ok(())
}

#[test]
fn archive_waits_for_publication_and_failed_reads_are_retryable() -> Result<()> {
    let root = tempfile::tempdir()?;
    let path = root.path().join("hot");
    let db = Engine::with_options(
        &path,
        Options {
            archive: Some(Arc::new(Directory(root.path().join("cold")))),
            ..Default::default()
        },
    )?;
    let s = session(&db)?;
    deferred(
        &db,
        vec![append(s, None, vec![event(1, json!("retryable"))])],
    )?;
    assert!(!db.archive_one(Duration::ZERO)?);
    let sealed = path
        .join("segments")
        .join(format!("{}-0000000000000001.lfs", db.store_id().simple()));
    let hidden = root.path().join("unavailable");
    std::fs::rename(&sealed, &hidden)?;
    assert!(db.search(&query("retryable")).is_err());
    assert_eq!(db.text_index_status()?.pending_batches, 1);
    assert_eq!(db.stats()?["postings"], 0);
    std::fs::rename(hidden, sealed)?;
    assert_eq!(db.index_pending()?, 1);
    assert!(db.archive_one(Duration::ZERO)?);
    assert_eq!(
        db.search(&query("retryable"))?["entities"][0]["id"],
        json!(uid(1))
    );
    assert_eq!(db.stats()?["cold"]["range_requests"], 0);
    Ok(())
}

#[test]
fn abrupt_exit_after_partial_publication_resumes_at_the_next_batch() -> Result<()> {
    const STORE: &str = "LINKEDFLOW_TEST_PENDING_CHILD";
    if let Some(parent) = std::env::var_os(STORE) {
        let db = Engine::open(parent)?;
        let s = session(&db)?;
        let make = |i| {
            append(
                s,
                (i > 1).then(|| uid(i - 1)),
                vec![event(i, json!(format!("event{i}")))],
            )
        };
        deferred(&db, (1..=64).map(make).collect())?;
        deferred(&db, vec![make(65)])?;
        assert_eq!(db.index_pending()?, 64);
        // Bypass destructors on the open database and its active segment.
        std::process::exit(73)
    }
    let root = tempfile::tempdir()?;
    let status = std::process::Command::new(std::env::current_exe()?)
        .args([
            "--exact",
            "abrupt_exit_after_partial_publication_resumes_at_the_next_batch",
        ])
        .env(STORE, root.path())
        .status()?;
    assert_eq!(status.code(), Some(73));
    let db = Engine::open_existing(root.path())?;
    assert_eq!(
        db.text_index_status()?,
        TextIndexStatus {
            committed_through: 66,
            indexed_through: 65,
            pending_batches: 1
        }
    );
    assert_eq!(
        db.search_indexed(&query("event64"))?["entities"][0]["id"],
        json!(uid(64))
    );
    assert_eq!(
        db.search(&query("event65"))?["entities"][0]["id"],
        json!(uid(65))
    );
    assert_eq!(db.verify()?, 65);
    Ok(())
}

#[test]
fn concurrent_publication_and_strong_queries_observe_acknowledged_writes() -> Result<()> {
    use std::sync::Barrier;
    let root = tempfile::tempdir()?;
    let db = Engine::open(root.path())?;
    let s = session(&db)?;
    let gate = Barrier::new(3);
    std::thread::scope(|scope| -> Result<()> {
        let worker = scope.spawn(|| -> Result<()> {
            gate.wait();
            for _ in 0..16 {
                db.index_pending()?;
                std::thread::yield_now();
            }
            Ok(())
        });
        let reader = scope.spawn(|| -> Result<()> {
            gate.wait();
            for _ in 0..16 {
                let page = db.search_indexed(&query("notice"))?;
                let status = &page["text_index"];
                let indexed = status["indexed_through"].as_u64().unwrap();
                let committed = status["committed_through"].as_u64().unwrap();
                let count = page["entities"].as_array().unwrap().len() as u64;
                assert!((indexed - 1..=committed - 1).contains(&count));
            }
            Ok(())
        });
        gate.wait();
        for n in 1..=16 {
            deferred(
                &db,
                vec![append(
                    s,
                    (n > 1).then(|| uid(n - 1)),
                    vec![event(n, json!("notice"))],
                )],
            )?;
            if n % 4 == 0 {
                let q = Search {
                    mode: Mode::Hybrid,
                    embedding: Some(vec![1.; DIM]),
                    ..query("notice")
                };
                assert_eq!(
                    db.search(&q)?["entities"].as_array().unwrap().len(),
                    n as usize
                );
            }
        }
        reader.join().unwrap()?;
        worker.join().unwrap()?;
        assert_eq!(db.text_index_status()?.pending_batches, 0);
        assert_eq!(db.verify()?, 16);
        Ok(())
    })
}

#[test]
fn posting_rotation_preserves_search_and_deferred_batches_across_reopen() -> Result<()> {
    let root = tempfile::tempdir()?;
    let db = Engine::open(root.path())?;
    let sid = session(&db)?;
    let message = |i: u128, year: u16| -> Result<Event> {
        let mut e = event(i, json!("mixed phrase"));
        e.added_at = Some(format!("{year}-01-01T00:00:00Z").parse()?);
        e.meta = json!({"status":"mixed ready", "ok":true});
        Ok(e)
    };
    // Keep the first batch pending while the first tree fills.
    deferred(&db, vec![append(sid, None, vec![message(1, 2025)?])])?;
    let text = (0..53_000).map(|i| format!("word{i} ")).collect::<String>();
    for i in 2..=6 {
        db.write(append(sid, Some(uid(i - 1)), vec![event(i, json!(text))]))?;
    }
    assert_eq!(db.stats()?["posting_trees"], 1);
    deferred(
        &db,
        vec![append(sid, Some(uid(6)), vec![message(7, 2023)?])],
    )?;
    db.write(append(sid, Some(uid(7)), vec![message(8, 2024)?]))?;
    assert_eq!(db.stats()?["posting_trees"], 2);
    assert_eq!(
        db.search_indexed(&query("phrase"))?["entities"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    drop(db);

    let db = Engine::open_existing(root.path())?;
    // The first run has rotated but still needs its deferred first batch.
    assert!(!db.compact_postings()?);
    assert_eq!(db.index_pending()?, 2);
    assert_eq!(db.stats()?["posting_trees"], 2);
    let count = db.stats()?["postings"].clone();
    assert!(db.compact_postings()?);
    assert!(!db.compact_postings()?);
    assert_eq!(db.stats()?["packed_trees"], 1);
    // A patch joins the packed body by its original batch key.
    db.write(Write::Patch(
        uid(1),
        Patch {
            expected_revision: 0,
            meta: json!({"ok":false,"status":"mixed pending"}),
        },
    ))?;
    assert_eq!(db.stats()?["postings"], count);
    drop(db);

    let db = Engine::open_existing(root.path())?;
    let ids = |q: Search| -> Result<Vec<Uuid>> {
        db.search(&q)?["entities"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| Ok(serde_json::from_value(v["id"].clone())?))
            .collect()
    };
    assert_eq!(ids(query("mixed phrase"))?, [uid(1), uid(8), uid(7)]);
    assert_eq!(ids(query("\"mixed phrase\" ready"))?, [uid(8), uid(7)]);
    assert_eq!(ids(query("\"mixed phrase\" pending"))?, [uid(1)]);
    assert!(ids(query("\"phrase mixed\""))?.is_empty());
    let mut scoped = query("phrase");
    scoped.org_id = Some("org".into());
    scoped.owner_id = Some("dev".into());
    scoped.filters.insert("ok".into(), json!(false));
    assert_eq!(ids(scoped.clone())?, [uid(1)]);
    scoped.owner_id = Some("other".into());
    assert!(ids(scoped)?.is_empty());
    assert_eq!(db.verify()?, 8);
    Ok(())
}

#[test]
fn packed_blocks_merge_tied_and_backdated_batches_after_restore() -> Result<()> {
    let root = tempfile::tempdir()?;
    let path = root.path().join("store");
    let db = Engine::open(&path)?;
    let sid = session(&db)?;
    // 32 terms per append fill a small run in 128 batches. The positions
    // of "echo" alone span multiple blocks, including a split within a tie.
    let words = (0..31).map(|i| format!("w{i} ")).collect::<String>();
    let body = json!(format!("{words}{}", "echo ".repeat(96)));
    let newer = "2020-01-01T00:00:00.000001Z".parse()?;
    let older = "1950-01-01T00:00:00Z".parse()?;
    let make = |i| {
        let mut e = event(i, body.clone());
        e.added_at = Some(if i.is_multiple_of(2) { older } else { newer });
        append(sid, (i > 1).then(|| uid(i - 1)), vec![e])
    };
    for start in [1, 65, 129, 193] {
        for reply in db.write_group((start..start + 64).map(make).collect())? {
            reply?;
        }
    }
    db.write(make(257))?;
    let check = |db: &Engine| -> Result<()> {
        for (term, before, last) in [("echo", None, 257), ("\"w30 echo\"", Some(newer), 256)] {
            let mut q = query(term);
            q.limit = Some(100);
            q.before = before;
            let hits = db.search(&q)?;
            let rows = hits["entities"].as_array().unwrap();
            assert_eq!(rows.len(), 100);
            for (i, row) in rows.iter().enumerate() {
                assert_eq!(row["id"], json!(uid(last - 2 * i as u128)));
            }
        }
        Ok(())
    };
    check(&db)?;
    let stats = db.stats()?;
    assert_eq!(stats["posting_trees"], 3);
    for n in 1..=2 {
        assert!(db.compact_postings()?);
        assert_eq!(db.stats()?["packed_trees"], n);
        check(&db)?;
    }
    assert!(!db.compact_postings()?);
    let backup = root.path().join("saved.lfpack");
    db.backup(&backup)?;
    let copy = root.path().join("copy");
    Engine::restore(backup, &copy)?;
    for dir in [path, copy] {
        let db = Engine::open_existing(dir)?;
        let after = db.stats()?;
        assert_eq!(after["postings"], stats["postings"]);
        assert_eq!(after["revision"], stats["revision"]);
        assert_eq!(after["packed_trees"], 2);
        assert!(!db.compact_postings()?);
        check(&db)?;
    }
    Ok(())
}

#[test]
fn offline_packing_seals_the_tail_and_deferred_appends_start_a_new_tree() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut db = Engine::open(root.path())?;
    let sid = session(&db)?;
    let words = (0..5100).map(|i| format!("word{i} ")).collect::<String>();
    db.write(append(sid, None, vec![event(1, json!(words))]))?;
    let q = query("\"word4095 word4096\"");
    let hits = db.search(&q)?;
    assert_eq!(hits["entities"][0]["id"], json!(uid(1)));
    assert!(!db.compact_postings()?);
    assert!(db.compact()?);
    assert_eq!(db.stats()?["packed_trees"], 1);
    // The recency score changes as wall time advances.
    assert_eq!(
        db.search(&q)?["entities"][0]["id"],
        hits["entities"][0]["id"]
    );
    deferred(
        &db,
        vec![append(
            sid,
            Some(uid(1)),
            vec![event(2, json!("word4095 word4096"))],
        )],
    )?;
    assert_eq!(db.stats()?["posting_trees"], 2);
    assert_eq!(db.index_pending()?, 1);
    drop(db);
    let db = Engine::open_existing(root.path())?;
    assert_eq!(db.stats()?["packed_trees"], 1);
    assert_eq!(db.search(&q)?["entities"].as_array().unwrap().len(), 2);
    assert_eq!(db.verify()?, 2);
    Ok(())
}

#[test]
fn deferred_bytes_reserve_room_before_publication() -> Result<()> {
    let root = tempfile::tempdir()?;
    let db = Engine::open(root.path())?;
    let sid = session(&db)?;
    let body = json!("repeat ".repeat(1500));
    deferred(
        &db,
        vec![
            append(sid, None, vec![event(1, body.clone())]),
            append(sid, Some(uid(1)), vec![event(2, body)]),
        ],
    )?;
    assert_eq!(db.stats()?["posting_trees"], 2);
    assert_eq!(db.stats()?["postings"], 0);
    assert!(!db.compact_postings()?);
    assert_eq!(db.index_pending()?, 2);
    assert!(db.compact_postings()?);
    assert_eq!(
        db.search(&query("\"repeat repeat\""))?["entities"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    Ok(())
}

#[test]
fn small_commit_rotates_a_bulk_tree_without_losing_older_hits() -> Result<()> {
    let root = tempfile::tempdir()?;
    let db = Engine::open(root.path())?;
    let sid = session(&db)?;
    let words = (0..33_000)
        .map(|i| format!("token{i} "))
        .collect::<String>();
    // A multi-command import can keep filling the same tree.
    let commit = db.write_group(vec![
        append(sid, None, vec![event(1, json!(words))]),
        append(sid, Some(uid(1)), vec![event(2, json!(words))]),
    ])?;
    for answer in commit {
        answer?;
    }
    assert_eq!(db.stats()?["posting_trees"], 1);
    db.write(append(sid, Some(uid(2)), vec![event(3, json!("token0"))]))?;
    drop(db);
    let db = Engine::open_existing(root.path())?;
    assert_eq!(db.stats()?["posting_trees"], 2);
    assert_eq!(
        db.search(&query("token0"))?["entities"]
            .as_array()
            .unwrap()
            .len(),
        3
    );
    assert_eq!(db.verify()?, 3);
    Ok(())
}

#[test]
fn a_backup_keeps_search_revisions_and_pending_work() -> Result<()> {
    let root = tempfile::tempdir()?;
    let path = root.path().join("work");
    let db = Engine::open(&path)?;
    let sid = session(&db)?;
    let mut rows = vec![];
    for (i, at) in [
        "2020-01-02T00:00:00Z",
        "2020-01-01T00:00:00.000001Z",
        "2019-12-31T00:00:00Z",
    ]
    .into_iter()
    .enumerate()
    {
        let mut row = event(
            i as u128 + 1,
            json!(["shared phrase", "echo ".repeat(1000)]),
        );
        row.added_at = Some(at.parse()?);
        row.meta = json!({"label":"ready shared"});
        row.embedding = Some(vec![1.; DIM]);
        rows.push(row);
    }
    db.write(append(sid, None, rows))?;
    let mut q = query("\"shared phrase\" echo ready");
    q.before = Some("2020-01-02T00:00:00Z".parse()?);
    q.org_id = Some("org".into());
    let results = |db: &Engine| -> Result<_> {
        Ok(db.search_indexed(&q)?["entities"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r["id"].clone())
            .collect::<Vec<_>>())
    };
    let expected = vec![json!(uid(2)), json!(uid(3))];
    assert_eq!(results(&db)?, expected);
    let mut later = event(4, json!("late word"));
    later.added_at = Some("1950-02-01T00:00:00Z".parse()?);
    deferred(
        &db,
        vec![append(
            sid,
            Some(uid(3)),
            vec![later, event(5, json!("other"))],
        )],
    )?;
    let revision = db.revision()?;
    let status = db.text_index_status()?;
    let stats = db.stats()?;
    assert_eq!(status.pending_batches, 1);
    let backup = root.path().join("backup");
    db.backup(&backup)?;
    let dest = root.path().join("restored");
    Engine::restore(backup, &dest)?;
    let db = Engine::open_existing(dest)?;
    assert_eq!(db.text_index_status()?, status);
    assert_eq!(results(&db)?, expected);
    assert_eq!(db.index_pending()?, 1);
    assert_eq!(
        db.search(&query("late word"))?["entities"][0]["id"],
        json!(uid(4))
    );
    assert_eq!(db.revision()?, revision);
    assert_eq!(results(&db)?, expected);
    assert_eq!(db.verify()?, 5);
    for field in [
        "active_bytes",
        "vectors",
        "metadata_postings",
        "order_nodes",
        "order_roots",
    ] {
        assert_eq!(db.stats()?[field], stats[field]);
    }
    Ok(())
}
