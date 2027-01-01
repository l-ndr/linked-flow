use linkedflow::*;
use serde_json::{Value, json};
use std::{
    fs::{self, OpenOptions},
    io::Write as _,
    path::Path,
    sync::{Arc, Barrier},
    time::Duration,
};
use tempfile::tempdir;
use uuid::Uuid;
fn id(v: &Value) -> Uuid {
    serde_json::from_value(v.clone()).unwrap()
}
fn create(title: &str, from: Option<Uuid>) -> Write {
    Write::Start(Start {
        title: title.into(),
        from,
        ..Default::default()
    })
}
fn new(db: &Engine, title: &str, from: Option<Uuid>) -> Uuid {
    id(&db.write(create(title, from)).unwrap()["id"])
}
fn event(s: &str) -> Event {
    serde_json::from_value(json!({"id":Uuid::new_v4(),"kind":"message","body":s})).unwrap()
}
fn add(s: Uuid, head: Option<Uuid>, entities: Vec<Event>) -> Write {
    Write::Append(
        s,
        Batch {
            expected_head: head,
            entities,
            embedding_model: None,
        },
    )
}
fn archived(root: &Path, cold: &Path, cold_cache_bytes: usize) -> Engine {
    Engine::with_options(
        root,
        Options {
            archive: Some(Arc::new(Directory(cold.into()))),
            cold_cache_bytes,
            ..Default::default()
        },
    )
    .unwrap()
}
fn search(q: &str) -> Search {
    Search {
        q: q.into(),
        ..Default::default()
    }
}

#[test]
fn concurrent_readers_see_complete_scoped_batches_during_appends() {
    const BATCH: usize = 3;
    const COUNT: usize = 18;
    let root = tempdir().unwrap();
    let db = Engine::open(root.path()).unwrap();
    // Every combination shares its text and embedding with the others.
    // Dropping either filter would mix sessions in the results.
    let mut clients = Vec::new();
    for (org, owner) in [("a", "x"), ("a", "y"), ("b", "x"), ("b", "y")] {
        let session = db
            .write(Write::Start(Start {
                title: "build".into(),
                org_id: Some(org.into()),
                owner_id: Some(owner.into()),
                from: None,
                updated_at: None,
                source: None,
            }))
            .unwrap();
        let docs = (0..COUNT)
            .map(|n| {
                let mut row = event(&format!("deploy {org} {owner} step {n}"));
                row.embedding = Some(axis(1));
                row
            })
            .collect::<Vec<_>>();
        clients.push((id(&session["id"]), org, owner, docs));
    }

    let gate = Barrier::new(clients.len());
    std::thread::scope(|scope| {
        for (session, org, owner, docs) in &clients {
            let (db, gate) = (&db, &gate);
            // After each handoff the next append races the reader. The
            // writer can get at most one batch ahead, even on a slow disk.
            let (tx, rx) = std::sync::mpsc::sync_channel(0);
            scope.spawn(move || {
                gate.wait();
                let mut head = None;
                for (i, batch) in docs.chunks(BATCH).enumerate() {
                    db.write(add(*session, head, batch.to_vec())).unwrap();
                    head = Some(batch[BATCH - 1].id);
                    tx.send((i + 1) * BATCH).unwrap();
                }
            });
            scope.spawn(move || {
                let mut query = Search {
                    org_id: Some((*org).into()),
                    owner_id: Some((*owner).into()),
                    limit: Some(100),
                    ..search("deploy")
                };
                for acknowledged in rx {
                    // Each read has its own snapshot. Later calls may see
                    // a newer commit but must never go backwards.
                    let mut seen = acknowledged;
                    let mut check = |depth: usize| {
                        assert!((seen..=COUNT.min(acknowledged + BATCH)).contains(&depth));
                        assert_eq!(depth % BATCH, 0);
                        seen = depth;
                    };
                    let preview = db.session(*session).unwrap();
                    let depth = preview["depth"].as_u64().unwrap() as usize;
                    check(depth);
                    assert_eq!(preview["head"], json!(docs[depth - 1].id));
                    assert_eq!(preview["latest"][0]["id"], preview["head"]);
                    let page = db.history(*session, 0, 100).unwrap();
                    check(page.len());
                    for (row, expected) in page.iter().zip(docs) {
                        assert_eq!(row["id"], json!(expected.id));
                        assert_eq!(row["body"], expected.body);
                    }
                    for mode in [Mode::Keyword, Mode::Hybrid] {
                        query.mode = mode;
                        query.embedding = (mode == Mode::Hybrid).then(|| axis(1));
                        let result = db.search(&query).unwrap();
                        let hits = result["entities"].as_array().unwrap();
                        check(hits.len());
                        let mut actual: Vec<_> = hits.iter().map(|hit| id(&hit["id"])).collect();
                        let mut expected: Vec<_> =
                            docs[..hits.len()].iter().map(|d| d.id).collect();
                        actual.sort_unstable();
                        expected.sort_unstable();
                        assert_eq!(actual, expected);
                    }
                }
            });
        }
    });
    drop(db);
    let db = Engine::open(root.path()).unwrap();
    assert_eq!(db.verify().unwrap(), (clients.len() * COUNT) as u64);
    for (session, _, _, docs) in clients {
        assert_eq!(
            db.session(session).unwrap()["head"],
            json!(docs[COUNT - 1].id)
        );
    }
}

#[test]
fn vector_validation_precedes_scope_planning() {
    let root = tempdir().unwrap();
    let db = Engine::open(root.path()).unwrap();
    let mut q = Search {
        org_id: Some("".into()),
        embedding: Some(vec![f32::NAN; DIM]),
        ..search("text")
    };
    for (model, budget, message) in [
        (Some("wrong"), None, "embedding model mismatch"),
        (None, Some(0), "invalid vector candidate budget"),
        (None, None, "expected 384 finite coordinates"),
    ] {
        q.embedding_model = model.map(str::to_owned);
        q.vector_candidates = budget;
        assert_eq!(db.search(&q).unwrap_err().to_string(), message);
    }
}
#[test]
fn immutable_branch_and_cursors() {
    let root = tempdir().unwrap();
    let db = Engine::open(root.path()).unwrap();
    assert!(Engine::open(root.path()).is_err());
    let a = new(&db, "origin", None);
    let docs = (0..20)
        .map(|i| event(&format!("line {i}")))
        .collect::<Vec<_>>();
    let batch = add(a, None, docs.clone());
    db.write(batch.clone()).unwrap();
    let b = new(&db, "middle", Some(docs[15].id));
    let end = new(&db, "end", Some(docs[19].id));
    let mut fresh = event("on branch");
    fresh.state = State::Waiting;
    db.write(add(b, Some(docs[15].id), vec![fresh.clone()]))
        .unwrap();
    let c = new(&db, "nested", Some(fresh.id));
    db.write(add(c, Some(fresh.id), vec![event("leaf")]))
        .unwrap();
    db.write(add(a, Some(docs[19].id), vec![event("no leak")]))
        .unwrap();
    assert_eq!(db.write(batch).unwrap()["replay"], true);
    assert_eq!(db.history(end, 0, 100).unwrap().len(), 20);
    let page = db.history(c, 15, 10).unwrap();
    assert_eq!(
        page.iter()
            .map(|x| x["body"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["line 15", "on branch", "leaf"]
    );
    assert_eq!(db.session(c).unwrap()["latest"][9]["depth"], 9);
    assert_eq!(db.sessions(10, true, None).unwrap()[0]["id"], json!(b));
    assert_eq!(db.entity(docs[15].id).unwrap()["branches"], json!([b]));
    let first = db.changes(0, 2).unwrap();
    assert_eq!(first[1]["through"], 20);
    assert_eq!(
        db.changes(first[1]["cursor"].as_u64().unwrap(), 100)
            .unwrap()
            .len(),
        6
    );
    let rev = db.revision().unwrap();
    drop(db);
    let reopened = Engine::open(root.path()).unwrap();
    assert_eq!(reopened.revision().unwrap(), rev);
    assert_eq!(reopened.history(c, 15, 10).unwrap(), page);
    assert_eq!(reopened.verify().unwrap(), 23);
}

#[test]
fn conflicts_are_isolated_and_fork_races_have_one_winner() {
    let root = tempdir().unwrap();
    let db = Arc::new(Engine::open(root.path()).unwrap());
    let s = new(&db, "origin", None);
    let event1 = event("one");
    let mut invalid = event("two");
    invalid.embedding = Some(vec![1.]);
    let bad = add(s, None, vec![event1.clone(), invalid]);
    let results = db
        .write_group(vec![
            bad,
            add(s, None, vec![event1.clone()]),
            add(s, None, vec![event("lost")]),
        ])
        .unwrap();
    assert!(results[0].is_err() && results[1].is_ok() && results[2].is_err());
    let barrier = Arc::new(Barrier::new(8));
    let handles = (0..8)
        .map(|_| {
            let db = db.clone();
            let b = barrier.clone();
            std::thread::spawn(move || {
                b.wait();
                db.write(add(s, Some(event1.id), vec![event("next")]))
                    .is_ok()
            })
        })
        .collect::<Vec<_>>();
    assert_eq!(
        handles
            .into_iter()
            .filter_map(|h| h.join().unwrap().then_some(()))
            .count(),
        1
    );
    assert_eq!(db.history(s, 0, 20).unwrap().len(), 2);
    assert_eq!(db.changes(0, 100).unwrap().len(), 3);
}
fn axis(i: usize) -> Vec<f32> {
    let mut v = vec![0.; DIM];
    v[i] = 1.;
    v
}
#[test]
fn archived_search_phrase_date_recency_backfill_and_model_guard() {
    let root = tempdir().unwrap();
    let cold = tempdir().unwrap();
    let opts = || Options {
        archive: Some(Arc::new(Directory(cold.path().into()))),
        ..Default::default()
    };
    let db = Engine::with_options(root.path(), opts()).unwrap();
    let s = new(&db, "historic title", None);
    let mut old = event("black cat");
    old.added_at = Some("2020-01-01T00:00:00Z".parse().unwrap());
    old.embedding = Some(axis(0));
    let mut other = event("black and white cat");
    other.meta = json!({"tag":"zebra"});
    let fresh = event("black cat");
    db.write(add(
        s,
        None,
        vec![old.clone(), other.clone(), fresh.clone()],
    ))
    .unwrap();
    assert!(db.archive_one(Duration::ZERO).unwrap());
    drop(db);
    assert!(Engine::open(root.path()).is_err());
    let db = Engine::with_options(root.path(), opts()).unwrap();
    let results = db.search(&search("\"black cat\"")).unwrap();
    assert_eq!(results["entities"].as_array().unwrap().len(), 2);
    assert_eq!(results["entities"][0]["id"], json!(fresh.id));
    assert_eq!(
        db.search(&search("zebra")).unwrap()["entities"][0]["id"],
        json!(other.id)
    );
    assert_eq!(
        db.search(&search("historic")).unwrap()["sessions"][0]["id"],
        json!(s)
    );
    let before = Search {
        before: Some("2021-01-01T00:00:00Z".parse().unwrap()),
        ..search("black")
    };
    assert_eq!(
        db.search(&before).unwrap()["entities"][0]["id"],
        json!(old.id)
    );
    assert_eq!(db.pending_embeddings(10).unwrap().len(), 2);
    assert!(
        db.add_embeddings("wrong", vec![(fresh.id, axis(1))])
            .is_err()
    );
    assert_eq!(
        db.add_embeddings(db.embedding_model(), vec![(fresh.id, axis(1))])
            .unwrap(),
        1
    );
    assert_eq!(
        db.add_embeddings(db.embedding_model(), vec![(fresh.id, axis(2))])
            .unwrap(),
        0
    );
    assert_eq!(db.entity(fresh.id).unwrap()["embedding"][1], 1.);
    for budget in [None, Some(32)] {
        let q = Search {
            embedding: Some(axis(1)),
            vector_candidates: budget,
            ..Default::default()
        };
        assert_eq!(db.search(&q).unwrap()["entities"][0]["id"], json!(fresh.id));
    }
    assert_eq!(db.verify().unwrap(), 3);
    let object = fs::read_dir(cold.path())
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let mut bytes = fs::read(&object).unwrap();
    *bytes.last_mut().unwrap() ^= 1;
    fs::write(object, bytes).unwrap();
    assert!(db.entity(fresh.id).is_err());
    assert_eq!(
        db.search(&search("cat")).unwrap()["entities"]
            .as_array()
            .unwrap()
            .len(),
        3
    );
}

#[test]
fn orphan_tail_is_removed_committed_truncation_is_fatal() {
    let root = tempdir().unwrap();
    let db = Engine::open(root.path()).unwrap();
    let s = new(&db, "test", None);
    let e = event("committed");
    db.write(add(s, None, vec![e.clone()])).unwrap();
    drop(db);
    let file = fs::read_dir(root.path().join("segments"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let len = fs::metadata(&file).unwrap().len();
    OpenOptions::new()
        .append(true)
        .open(&file)
        .unwrap()
        .write_all(b"partial write")
        .unwrap();
    let db = Engine::open(root.path()).unwrap();
    assert_eq!(fs::metadata(&file).unwrap().len(), len);
    assert_eq!(db.entity(e.id).unwrap()["body"], "committed");
    drop(db);
    OpenOptions::new()
        .write(true)
        .open(&file)
        .unwrap()
        .set_len(len - 1)
        .unwrap();
    assert!(Engine::open(root.path()).is_err());
}

#[test]
fn multiple_frames_rotate_and_upload_failure_keeps_local_data() {
    struct Offline;
    impl Archive for Offline {
        fn put(&self, _: &str, _: Vec<u8>) -> anyhow::Result<()> {
            anyhow::bail!("offline")
        }
        fn range(&self, _: &str, _: u64, _: usize) -> anyhow::Result<Vec<u8>> {
            anyhow::bail!("unexpected read")
        }
    }
    let root = tempdir().unwrap();
    let db = Engine::with_options(
        root.path(),
        Options {
            archive: Some(Arc::new(Offline)),
            segment_bytes: 4096,
            ..Default::default()
        },
    )
    .unwrap();
    let session = new(&db, "rotation", None);
    let docs = (0..8)
        .map(|i| {
            let text = (0..1800)
                .map(|_| Uuid::new_v4().to_string())
                .collect::<Vec<_>>()
                .join(" ");
            event(&format!("event{i} {text}"))
        })
        .collect::<Vec<_>>();
    let first = docs[0].id;
    let last = docs.last().unwrap().id;
    db.write(add(session, None, docs.clone())).unwrap();
    assert_eq!(db.stats().unwrap()["active_segment"], 2);
    assert!(db.archive_one(Duration::ZERO).is_err());
    assert_eq!(db.entity(first).unwrap()["body"], docs[0].body);
    assert_eq!(
        db.history_at(session, None, 0, 100, 100, false)
            .unwrap()
            .len(),
        1
    );
    assert_eq!(db.history(session, 7, 100).unwrap()[0]["id"], json!(last));
    assert_eq!(db.verify().unwrap(), 8);
    drop(db);
    let db = Engine::open(root.path()).unwrap();
    db.write(add(session, Some(last), vec![event("continued")]))
        .unwrap();
    assert_eq!(db.verify().unwrap(), 9);
    assert_eq!(db.history(session, 8, 10).unwrap()[0]["body"], "continued");
}

#[test]
fn compressed_postings_mixed_ages_and_vector_cutoff() {
    let root = tempdir().unwrap();
    let db = Engine::open(root.path()).unwrap();
    let s = new(&db, "postings", None);
    let mut docs = (0..100)
        .map(|_| event(&"read event stream ".repeat(40)))
        .collect::<Vec<_>>();
    docs[3].added_at = Some("2001-01-01T00:00:00Z".parse().unwrap());
    docs[3].embedding = Some(axis(1));
    let point = docs[3].id;
    db.write(add(s, None, docs)).unwrap();
    let mut q = Search {
        q: "\"event stream\"".into(),
        embedding: Some(axis(1)),
        before: Some("2002-01-01T00:00:00Z".parse().unwrap()),
        ..Default::default()
    };
    let hit = db.search(&q).unwrap();
    assert_eq!(hit["mode"], "hybrid");
    assert_eq!(hit["entities"][0]["id"], json!(point));
    assert_eq!(hit["entities"][0]["cosine"], 1.);
    q.q.clear();
    q.embedding = Some(vec![1.; 384]);
    q.min_similarity = Some(0.5);
    assert_eq!(db.search(&q).unwrap()["entities"], json!([]));
    q.embedding_model = Some("other".into());
    assert!(db.search(&q).is_err());
}

#[test]
fn cold_history_limits_ranges_to_selected_frames_and_checks_every_checksum() {
    let root = tempdir().unwrap();
    let cold = tempdir().unwrap();
    let db = archived(root.path(), cold.path(), 0);
    let s = new(&db, "cold history", None);
    let local = first_segment(root.path());
    let mut head = None;
    let mut ends = Vec::new();
    for i in 0..64 {
        let mut docs = vec![event(&format!("frame {i}"))];
        if i == 31 {
            docs.push(event("same frame at the group boundary"));
        }
        let next = docs.last().unwrap().id;
        db.write(add(s, head, docs)).unwrap();
        ends.push(fs::metadata(&local).unwrap().len());
        head = Some(next);
    }
    let expected = db.history(s, 0, 100).unwrap();
    assert!(db.archive_one(Duration::ZERO).unwrap());
    assert_eq!(db.history_at(s, None, 0, 100, 100, true).unwrap().len(), 65);
    assert_eq!(db.stats().unwrap()["cold"]["range_requests"], 0);
    assert_eq!(
        db.history_at(s, None, 0, 100, 1, false).unwrap(),
        expected[..1]
    );
    assert_eq!(db.stats().unwrap()["cold"]["fetched_bytes"], ends[0]);
    assert_eq!(db.history(s, 0, 100).unwrap(), expected);
    let stats = db.stats().unwrap();
    assert_eq!(stats["cold"]["range_requests"], 3); // one point, then 32 + 32
    assert_eq!(stats["cold"]["fetched_bytes"], ends[0] + ends[63]);
    assert_eq!(stats["cold"]["cached_bytes"], 0);
    assert_eq!(db.verify().unwrap(), 65);
    let stats = db.stats().unwrap();
    assert_eq!(stats["cold"]["range_requests"], 5);
    assert_eq!(stats["cold"]["fetched_bytes"], ends[0] + 2 * ends[63]);

    let remote = cold.path().join(local.file_name().unwrap());
    let mut bytes = fs::read(&remote).unwrap();
    bytes[ends[2] as usize - 1] ^= 1;
    fs::write(&remote, bytes).unwrap();
    assert!(
        db.history(s, 1, 2)
            .unwrap_err()
            .to_string()
            .contains("checksum")
    );
    assert_eq!(db.stats().unwrap()["cold"]["range_requests"], 6);
}

#[test]
fn cold_history_skips_gaps_and_cache_hits_and_shares_frame_loads() {
    let root = tempdir().unwrap();
    let cold = tempdir().unwrap();
    let db = archived(root.path(), cold.path(), 4096);
    let s = new(&db, "main", None);
    let other = new(&db, "other", None);
    let docs = (0..6)
        .map(|i| event(&format!("row {i}")))
        .collect::<Vec<_>>();
    db.write(add(s, None, vec![docs[0].clone()])).unwrap();
    let local = first_segment(root.path());
    let len = || fs::metadata(&local).unwrap().len();
    let start = len();
    db.write(add(other, None, vec![event("unrequested")]))
        .unwrap();
    let gap = len() - start;
    for (prev, items) in [(0, 1..2), (1, 2..3), (2, 3..5), (4, 5..6)] {
        db.write(add(s, Some(docs[prev].id), docs[items].to_vec()))
            .unwrap();
    }
    let needed = len() - gap;
    let expected = db.history(s, 0, 100).unwrap();
    assert!(db.archive_one(Duration::ZERO).unwrap());
    db.entity(docs[2].id).unwrap();
    // The final two frames contain three rows. Readers must agree on the
    // boundaries even when one of them has already started loading a range.
    let barrier = Barrier::new(4);
    std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                barrier.wait();
                assert_eq!(db.history(s, 0, 100).unwrap(), expected);
            });
        }
    });
    db.entity(docs[5].id).unwrap();
    let stats = db.stats().unwrap();
    assert_eq!(stats["cold"]["range_requests"], 4); // warm, row 0, row 1, rows 3-5
    assert_eq!(stats["cold"]["fetched_bytes"], needed);
    assert_eq!(db.verify().unwrap(), 7);
    let checked = db.stats().unwrap();
    assert_eq!(checked["cold"]["range_requests"], 5);
    assert_eq!(checked["cold"]["fetched_bytes"], 2 * needed + gap);
    assert_eq!(
        checked["cold"]["cached_bytes"],
        stats["cold"]["cached_bytes"]
    );

    let remote = cold.path().join(local.file_name().unwrap());
    let mut bytes = fs::read(&remote).unwrap();
    *bytes.last_mut().unwrap() ^= 1;
    fs::write(&remote, bytes).unwrap();
    assert_eq!(db.history(s, 0, 100).unwrap(), expected);
    assert!(db.verify().unwrap_err().to_string().contains("checksum"));
    assert_eq!(db.stats().unwrap()["cold"]["range_requests"], 6);
}

#[test]
fn cold_cache_is_bounded_and_verification_bypasses_it() {
    let root = tempdir().unwrap();
    let cold = tempdir().unwrap();
    let db = archived(root.path(), cold.path(), 1024);
    let s = new(&db, "cold", None);
    let a = event(&"a".repeat(800));
    let b = event(&"b".repeat(800));
    db.write(add(s, None, vec![a.clone()])).unwrap();
    db.write(add(s, Some(a.id), vec![b.clone()])).unwrap();
    assert!(db.archive_one(Duration::ZERO).unwrap());
    assert_eq!(db.history_at(s, None, 0, 2, 100, true).unwrap().len(), 2);
    assert_eq!(db.stats().unwrap()["cold"]["range_requests"], 0);
    for id in [a.id, a.id, b.id, a.id] {
        db.entity(id).unwrap();
    }
    let stats = db.stats().unwrap();
    assert_eq!(stats["cold"]["range_requests"], 3);
    assert!(stats["cold"]["cached_bytes"].as_u64().unwrap() <= 1024);
    let file = fs::read_dir(cold.path())
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    fs::remove_file(file).unwrap();
    assert!(db.entity(a.id).is_ok());
    assert!(db.verify().is_err());
}

#[test]
fn backup_rejects_truncated_sealed_segments_before_publication() {
    let root = tempdir().unwrap();
    let db = Engine::with_options(
        root.path(),
        Options {
            segment_bytes: 4096,
            ..Default::default()
        },
    )
    .unwrap();
    let s = new(&db, "sealed", None);
    let a = event("first");
    db.write(add(s, None, vec![a.clone()])).unwrap();
    let path = first_segment(root.path());
    let first = fs::read(&path).unwrap();
    let text = (0..256u32)
        .map(|i| format!("{} ", blake3::hash(&i.to_le_bytes())))
        .collect::<String>();
    let b = event(&text);
    db.write(add(s, Some(a.id), vec![b.clone()])).unwrap();
    assert_eq!(db.stats().unwrap()["active_segment"], 2);
    db.write(add(s, Some(b.id), vec![event("active")])).unwrap();
    db.check_local_segments().unwrap();
    drop(db);
    fs::write(path, first).unwrap();
    let db = Engine::open_existing(root.path()).unwrap();
    assert!(db.check_local_segments().is_err());
    assert!(db.verify().is_err());
    let dest = root.path().join("saved.lfpack");
    let err = db.backup(&dest).unwrap_err();
    assert!(err.to_string().contains("segment length"));
    assert!(!dest.exists());
}

#[test]
fn snapshot_round_trip_no_clobber_and_corruption_handling() {
    let root = tempdir().unwrap();
    let path = root.path().join("local.lfdb");
    let restored = root.path().join("restored.lfdb");
    let pack = root.path().join("local.lfpack");
    assert!(Engine::open_existing(&path).is_err());
    assert!(!path.exists());
    let db = Engine::with_options(
        &path,
        Options {
            embedding_model: "custom".into(),
            ..Default::default()
        },
    )
    .unwrap();
    let s = new(&db, "local", None);
    let mut a = event("snapshot preview");
    a.embedding = Some(axis(1));
    db.write(add(s, None, vec![a.clone(), event("later")]))
        .unwrap();
    let f = new(&db, "fork", Some(a.id));
    db.write(add(f, Some(a.id), vec![event("branch")])).unwrap();
    let changes = db.changes(0, 100).unwrap();
    let original = db.history(f, 0, 100).unwrap();
    db.backup(&pack).unwrap();
    let segments = fs::read_dir(path.join("segments")).unwrap();
    let sizes: Vec<_> = segments
        .map(|entry| entry.unwrap().metadata().unwrap().len())
        .collect();
    assert_eq!(sizes.len(), 1);
    let bytes = fs::metadata(path.join("index.redb")).unwrap().len() + sizes[0];
    for (cap, count, message) in [
        (u64::MAX, 0, "restore segment limit exceeded"),
        (bytes - 1, 1, "restore byte limit exceeded"),
    ] {
        let err = Engine::restore_with_limits(&pack, &restored, cap, count).unwrap_err();
        assert_eq!(err.to_string(), message);
        assert!(!restored.exists());
    }
    Engine::restore_with_limits(&pack, root.path().join("bounded.lfdb"), bytes, 1).unwrap();
    assert!(Engine::open_existing(&path).unwrap().backup(&pack).is_err());
    assert!(Engine::restore(&pack, &path).is_err());
    Engine::restore(&pack, &restored).unwrap();
    let db = Engine::open_existing(&restored).unwrap();
    assert_eq!(db.embedding_model(), "custom");
    assert_eq!(db.history(f, 0, 100).unwrap(), original);
    assert_eq!(db.changes(0, 100).unwrap(), changes);
    assert_eq!(
        db.search(&Search {
            embedding: Some(axis(1)),
            ..Default::default()
        })
        .unwrap()["entities"][0]["id"],
        json!(a.id)
    );
    assert_eq!(db.entity(a.id).unwrap()["branches"], json!([f]));
    assert_eq!(db.verify().unwrap(), 3);
    let mut raw = fs::read(&pack).unwrap();
    *raw.last_mut().unwrap() ^= 1;
    fs::write(&pack, raw).unwrap();
    let invalid = root.path().join("corrupt.lfdb");
    assert!(Engine::restore(&pack, &invalid).is_err());
    assert!(!invalid.exists());
}

#[cfg(unix)]
#[test]
fn private_local_store_permissions() {
    use std::os::unix::fs::PermissionsExt;
    let root = tempdir().unwrap();
    let path = root.path().join("store");
    let db = Engine::open(&path).unwrap();
    let id = new(&db, "private", None);
    db.write(add(id, None, vec![event("body")])).unwrap();
    let snapshot = root.path().join("backup");
    db.backup(&snapshot).unwrap();
    let segment = fs::read_dir(path.join("segments"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    for file in [path.clone(), path.join("index.redb"), segment, snapshot] {
        assert_eq!(fs::metadata(file).unwrap().permissions().mode() & 0o077, 0);
    }
}

#[test]
fn archive_publish_is_retryable_and_never_replaces_a_collision() {
    let tmp = tempdir().unwrap();
    let archive = Directory(tmp.path().into());
    archive.put("segment", vec![1, 2, 3]).unwrap();
    archive.put("segment", vec![1, 2, 3]).unwrap();
    assert!(archive.put("segment", vec![3, 2, 1]).is_err());
    assert_eq!(archive.range("segment", 0, 3).unwrap(), [1, 2, 3]);
    assert_eq!(fs::read_dir(tmp.path()).unwrap().count(), 1);
}

#[test]
fn strict_open_never_creates_and_checks_the_model() {
    let tmp = tempdir().unwrap();
    let path = tmp.path().join("absent");
    assert!(Engine::open_existing_with_options(&path, Options::default()).is_err());
    assert!(!path.exists());
    drop(Engine::open(&path).unwrap());
    let opts = Options {
        embedding_model: "different".into(),
        ..Options::default()
    };
    assert!(Engine::open_existing_with_options(&path, opts).is_err());
    assert!(Engine::open_existing_with_options(&path, Options::default()).is_ok());
}

#[test]
fn strict_open_leaves_an_empty_catalog_untouched() {
    let root = tempdir().unwrap();
    let catalog = root.path().join("index.redb");
    fs::write(&catalog, []).unwrap();
    assert!(Engine::open_existing(root.path()).is_err());
    assert_eq!(fs::metadata(catalog).unwrap().len(), 0);
}

#[cfg(unix)]
#[test]
fn recovery_never_truncates_an_aliased_file() {
    let root = tempdir().unwrap();
    let path = root.path().join("store");
    drop(Engine::open(&path).unwrap());
    let active = first_segment(&path);
    // The committed tail is empty. A second name for a different file
    // must not turn that file's bytes into a recoverable surplus.
    let other = root.path().join("other");
    fs::write(&other, b"keep").unwrap();
    fs::remove_file(&active).unwrap();
    fs::hard_link(&other, &active).unwrap();
    let refused = Engine::open_existing(&path).is_err();
    assert_eq!(fs::read(&other).unwrap(), b"keep");
    assert!(refused);
    fs::remove_file(&active).unwrap();
    fs::hard_link(path.join("index.redb"), root.path().join("catalog")).unwrap();
    assert!(Engine::open_existing(&path).is_err());
    assert!(Engine::upgrade_catalog(&path, None).is_err());
}

fn first_segment(root: &std::path::Path) -> std::path::PathBuf {
    fs::read_dir(root.join("segments"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .min()
        .unwrap()
}

#[test]
fn recovery_only_removes_empty_rotation_orphans() {
    let root = tempdir().unwrap();
    let db = Engine::open(root.path()).unwrap();
    let store = id(&db.stats().unwrap()["store"]);
    drop(db);
    let next = root
        .path()
        .join("segments")
        .join(format!("{}-{:016x}.lfs", store.simple(), 2));
    fs::write(&next, b"unexpected data").unwrap();
    assert!(Engine::open_existing(root.path()).is_err());
    assert_eq!(fs::read(&next).unwrap(), b"unexpected data");
    fs::write(&next, []).unwrap();
    let db = Engine::open_existing(root.path()).unwrap();
    assert!(!next.exists());
    assert_eq!(db.verify().unwrap(), 0);
}

#[test]
fn archive_commit_controls_which_copy_is_authoritative() {
    let root = tempdir().unwrap();
    let cold = tempdir().unwrap();
    let options = || Options {
        archive: Some(Arc::new(Directory(cold.path().into()))),
        ..Default::default()
    };
    let db = Engine::with_options(root.path(), options()).unwrap();
    let s = new(&db, "publication", None);
    let a = event("original");
    db.write(add(s, None, vec![a.clone()])).unwrap();
    let local = first_segment(root.path());
    let remote = cold.path().join(local.file_name().unwrap());

    // Simulate an upload without a committed archive marker, and a lost hot file.
    fs::rename(&local, &remote).unwrap();
    assert!(db.entity(a.id).is_err());
    assert!(db.verify().is_err());
    assert_eq!(db.stats().unwrap()["cold"]["range_requests"], 0);
    fs::rename(&remote, &local).unwrap();
    assert!(db.archive_one(Duration::ZERO).unwrap());
    assert_eq!(db.entity(a.id).unwrap()["body"], a.body);
    drop(db);

    // Crash between commit and unlink, followed by an unavailable archive.
    fs::rename(&remote, &local).unwrap();
    let db = Engine::with_options(root.path(), options()).unwrap();
    assert!(db.verify().is_err());
    assert!(local.exists(), "retain the residual copy for recovery");
    fs::copy(&local, &remote).unwrap();
    assert_eq!(db.verify().unwrap(), 1);
}

#[test]
fn archive_rejects_corruption_and_whole_frame_truncation_before_upload() {
    let root = tempdir().unwrap();
    let cold = tempdir().unwrap();
    let db = archived(root.path(), cold.path(), 0);
    let s = new(&db, "integrity", None);
    let a = event("first");
    db.write(add(s, None, vec![a.clone()])).unwrap();
    let local = first_segment(root.path());
    let first = fs::read(&local).unwrap();
    db.write(add(s, Some(a.id), vec![event("second")])).unwrap();
    let complete = fs::read(&local).unwrap();
    let mut damaged = complete.clone();
    *damaged.last_mut().unwrap() ^= 1;
    for bad in [first, damaged] {
        fs::write(&local, bad).unwrap();
        assert!(db.archive_one(Duration::ZERO).is_err());
        assert!(local.exists());
        assert_eq!(db.stats().unwrap()["archived_segments"], 0);
        assert_eq!(fs::read_dir(cold.path()).unwrap().count(), 0);
    }

    // The first attempt sealed segment 1. More writes land in segment 2.
    let other = new(&db, "other", None);
    db.write(add(other, None, vec![event("third")])).unwrap();
    fs::write(&local, complete).unwrap();
    assert!(db.archive_one(Duration::ZERO).unwrap());
    assert!(db.archive_one(Duration::ZERO).unwrap());
    assert_eq!(db.verify().unwrap(), 3);
}

#[test]
fn title_window_uses_current_activity_instead_of_creation_time() {
    let root = tempdir().unwrap();
    let db = Engine::open(root.path()).unwrap();
    let historical = |time: &str| {
        Write::Start(Start {
            title: "shared title".into(),
            updated_at: Some(time.parse().unwrap()),
            ..Default::default()
        })
    };
    let s = id(&db.write(historical("2000-01-01T00:00:00Z")).unwrap()["id"]);
    for _ in 0..16 {
        let replies = db
            .write_group(vec![historical("2010-01-01T00:00:00Z"); 64])
            .unwrap();
        assert!(replies.iter().all(Result::is_ok));
    }
    db.write(add(s, None, vec![event("reactivated")])).unwrap();
    let mut query = search("\"shared title\"");
    query.limit = Some(1);
    assert_eq!(db.search(&query).unwrap()["sessions"][0]["id"], json!(s));
    query.before = Some("2005-01-01T00:00:00Z".parse().unwrap());
    assert_eq!(db.search(&query).unwrap()["sessions"], json!([]));
}

#[test]
fn title_ranking_respects_scope_phrases_and_cutoffs_on_both_paths() {
    let root = tempdir().unwrap();
    let db = Engine::open(root.path()).unwrap();
    let mut ids = vec![];
    for (i, title, org, owner) in [
        (1, "Alpha Beta", "a", "u"),
        (2, "alpha-beta", "a", "u"),
        (3, "alpha beta", "a", "v"),
        (4, "beta alpha", "a", "u"),
        (5, "alpha beta", "b", "u"),
        (6, "alpha beta", "a", "u"),
    ] {
        let session = db
            .write(Write::Start(Start {
                title: title.into(),
                from: None,
                source: None,
                org_id: Some(org.into()),
                owner_id: Some(owner.into()),
                updated_at: Some(format!("2020-01-0{i}T00:00:00Z").parse().unwrap()),
            }))
            .unwrap();
        ids.push(session["id"].clone());
    }
    let mut query = Search {
        org_id: Some("a".into()),
        owner_id: Some("u".into()),
        before: Some("2020-01-06T00:00:00Z".parse().unwrap()),
        limit: Some(1),
        ..search("\"alpha beta\"")
    };
    assert_eq!(db.search(&query).unwrap()["sessions"][0]["id"], ids[1]);
    query.limit = Some(20);
    let results = db.search(&query).unwrap();
    let rows = results["sessions"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["id"], ids[1]);
    assert_eq!(rows[1]["id"], ids[0]);
    query.filters.insert("tag".into(), json!("unrelated"));
    assert_eq!(db.search(&query).unwrap()["sessions"], json!([]));
}

#[test]
fn embedded_writes_cannot_persist_unreadable_json() {
    let root = tempdir().unwrap();
    let db = Engine::open(root.path()).unwrap();
    let s = new(&db, "depth", None);
    let mut e = event("plain");
    let nested = (0..127).fold(json!("leaf"), |v, _| Value::Array(vec![v]));
    e.body = nested.clone();
    let revision = db.revision().unwrap();
    assert!(db.write(add(s, None, vec![e.clone()])).is_err());
    assert_eq!(db.revision().unwrap(), revision);
    let mut valid = e.clone();
    valid.body = nested[0].clone();
    let results = db
        .write_group(vec![
            add(s, None, vec![e.clone()]),
            add(s, None, vec![valid.clone()]),
        ])
        .unwrap();
    assert!(matches!(results[0], Err(Fault::Invalid(_))));
    assert!(results[1].is_ok());
    assert_eq!(db.entity(e.id).unwrap()["body"], valid.body);
    let patch = Patch {
        expected_revision: 0,
        meta: json!({"nested": nested}),
    };
    assert!(db.write(Write::Patch(e.id, patch)).is_err());
    assert_eq!(db.entity(e.id).unwrap()["meta"], json!({}));
    assert_eq!(db.verify().unwrap(), 1);
}
