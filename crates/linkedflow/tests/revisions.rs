use anyhow::Result;
use linkedflow::*;
use serde_json::{Value, json};
use std::sync::{Arc, Barrier};
use uuid::Uuid;

fn uid(n: u128) -> Uuid {
    Uuid::from_u128(n)
}
fn sid(v: &Value) -> Uuid {
    serde_json::from_value(v["id"].clone()).unwrap()
}
fn rev(v: &Value) -> u64 {
    v["revision"].as_u64().unwrap()
}
fn event(n: u128) -> Event {
    let mut e: Event = serde_json::from_value(
        json!({"id":uid(n),"kind":"message","body":format!("event {n}"),
        "meta":{"authorId":"dev","status":"todo","number":1}}),
    )
    .unwrap();
    e.embedding = Some(vec![1.; DIM]);
    e
}
fn start(db: &Engine, v: Value) -> Result<Uuid> {
    Ok(sid(&db.write(Write::Start(serde_json::from_value(v)?))?))
}
fn append(db: &Engine, s: Uuid, head: Option<Uuid>, events: Vec<Event>) -> Result<u64> {
    Ok(rev(&db.write(Write::Append(
        s,
        Batch {
            expected_head: head,
            entities: events,
            embedding_model: None,
        },
    ))?))
}
fn repair(s: Uuid, r: u64, n: u128) -> Write {
    let mut x = event(n);
    x.kind = "tool_result".into();
    x.embedding = None;
    Write::Insert(
        s,
        Box::new(Insert {
            expected_revision: r,
            operation_id: format!("op-{n}"),
            after: uid(2),
            before: uid(3),
            after_depth: 2,
            entity: x,
            embedding_model: None,
        }),
    )
}
fn ids(v: &[Value]) -> Vec<u128> {
    v.iter().map(|v| sid(v).as_u128()).collect()
}
fn hits(db: &Engine, q: Value) -> Result<Vec<Value>> {
    Ok(db.search(&serde_json::from_value(q)?)?["entities"]
        .as_array()
        .unwrap()
        .clone())
}

#[test]
fn repaired_history_survives_restart_compaction_and_retry() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let db = Engine::open(tmp.path())?;
    let s = start(
        &db,
        json!({"title":"original","orgId":"lab","ownerId":"ann"}),
    )?;
    let mut docs = (1..=4).map(event).collect::<Vec<_>>();
    docs[3].state = State::Done;
    let r = append(&db, s, None, docs)?;
    let old = start(&db, json!({"title":"old","from":uid(3),"ownerId":"bea"}))?;
    let cursor = db.revision()?;
    let stats = db.stats()?;
    let mut bad = repair(s, r, 5);
    if let Write::Insert(_, p) = &mut bad {
        p.before = uid(4);
    }
    assert!(db.write(bad).is_err());
    assert_eq!(db.revision()?, cursor);
    let cmd = repair(s, r, 5);
    let next = rev(&db.write(cmd.clone())?);
    assert_eq!(db.stats()?["vectors"], stats["vectors"]);
    assert_eq!(db.pending_embeddings(10)?[0].id, uid(5));
    assert_eq!(db.session(s)?["head"], json!(uid(4)));
    assert_eq!(db.session(s)?["state"], "done");
    let change = &db.changes(cursor, 1)?[0];
    assert_eq!(change["kind"], "inserted");
    assert_eq!(change["previous_revision"], r);
    assert_eq!(change["after"], json!(uid(2)));
    assert!(db.stream_page(s, 4, 20, 1024, false).is_err());
    assert_eq!(
        ids(&db.history_at(s, Some(r), 0, 10, 10000, false)?),
        [1, 2, 3, 4]
    );
    let new = start(
        &db,
        json!({"title":"new","from":uid(3),"source":{"sessionId":s,"revision":next,"depth":4},"ownerId":"bea"}),
    )?;
    append(&db, s, Some(uid(4)), vec![event(6)])?;
    assert!(db.write(repair(s, r, 7)).is_err());
    let mut reused = cmd.clone();
    if let Write::Insert(_, p) = &mut reused {
        p.entity.body = json!("changed");
    }
    assert!(db.write(reused).is_err());
    drop(db);
    let mut db = Engine::open_existing(tmp.path())?;
    db.compact()?;
    let end = db.revision()?;
    assert_eq!(db.write(cmd)?["replay"], true);
    assert_eq!(db.revision()?, end);
    assert_eq!(db.verify()?, 6);
    assert_eq!(ids(&db.history(old, 0, 20)?), [1, 2, 3]);
    assert_eq!(ids(&db.history(new, 0, 20)?), [1, 2, 5, 3]);
    assert_eq!(ids(&db.history(s, 0, 20)?), [1, 2, 5, 3, 4, 6]);
    let page = db.history_at(s, Some(next), 3, 10, 10000, false)?;
    assert_eq!(page[0]["parent"], json!(uid(2)));
    assert_eq!(page[0]["predecessor"], json!(uid(5)));
    assert_eq!(page[0]["depth"], 4);
    let found = hits(&db, json!({"q":"event 3","ownerId":"bea","orgId":"lab"}))?;
    assert_eq!(found.len(), 2);
    for hit in found {
        let session: Uuid = serde_json::from_value(hit["session_id"].clone())?;
        assert!(session == old || session == new);
        assert_eq!(hit["depth"], if session == old { 3 } else { 4 });
    }
    assert_eq!(hits(&db, json!({"q":"event 3"}))?[0]["depth"], 4);
    Ok(())
}

#[test]
fn rare_anchor_preserves_phrases_metadata_and_independent_retrieval() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let db = Engine::open(tmp.path())?;
    let s = start(&db, json!({"title":"commonword titleonly"}))?;
    for i in 1..=10 {
        let mut e = event(i);
        e.body = json!(if i == 3 {
            "commonword x commonword"
        } else {
            "commonword"
        });
        if i == 4 {
            e.meta["tag"] = json!("x");
        }
        append(&db, s, (i > 1).then(|| uid(i - 1)), vec![e])?;
    }
    let mut both = ids(&hits(&db, json!({"q":"commonword x"}))?);
    both.sort_unstable();
    assert_eq!(both, [3, 4]);
    assert_eq!(
        ids(&hits(&db, json!({"q":"\"commonword x commonword\""}))?),
        [3]
    );
    assert!(hits(&db, json!({"q":"\"x commonword commonword\""}))?.is_empty());
    let query = Search {
        q: "commonword titleonly".into(),
        ..Default::default()
    };
    let result = db.search(&query)?;
    assert_eq!(result["entities"], json!([]));
    assert_eq!(result["sessions"][0]["id"], json!(s));
    let hybrid = Search {
        embedding: Some(vec![1.; DIM]),
        ..query
    };
    assert_eq!(
        db.search(&hybrid)?["entities"].as_array().unwrap().len(),
        10
    );
    Ok(())
}

#[test]
fn numeric_values_survive_reads_and_filter_removal() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let db = Engine::open(tmp.path())?;
    let session = start(&db, json!({"title":"numeric"}))?;
    // This decimal changes by one ULP if the parser rounds its integer
    // significand to f64 before applying the exponent.
    let value = 0.09007199254740997_f64;
    let mut e = event(1);
    e.body = json!({"text":"numeric","value":value});
    e.meta["value"] = json!(value);
    append(&db, session, None, vec![e])?;
    drop(db);
    let db = Engine::open_existing(tmp.path())?;
    let saved = db.entity(uid(1))?;
    assert_eq!(saved["body"]["value"], json!(value));
    assert_eq!(saved["meta"]["value"], json!(value));
    let filter = json!({"q":"numeric","filters":{"value":value}});
    assert_eq!(ids(&hits(&db, filter.clone())?), [1]);
    db.write(Write::Patch(
        uid(1),
        Patch {
            expected_revision: 0,
            meta: json!({"value":null}),
        },
    ))?;
    assert!(hits(&db, filter)?.is_empty());
    Ok(())
}

#[test]
fn metadata_changes_only_its_own_membership_and_terms() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let db = Engine::open(tmp.path())?;
    let s = start(&db, json!({"title":"zebra","orgId":"lab","userId":"alice"}))?;
    let mut a = event(1);
    a.body = json!("event todo");
    let r = append(&db, s, None, vec![a, event(2)])?;
    let first = db.entity(uid(1))?;
    let stats = db.stats()?;
    let patch = Write::Patch(
        uid(1),
        Patch {
            expected_revision: 0,
            meta: json!({"status":"fixed now","number":null,"flag":true}),
        },
    );
    let v = db.write(patch.clone())?;
    assert!(db.write(patch).is_err());
    assert_eq!(db.changes(r, 1)?[0]["kind"], "metadata");
    let revision = v["metadata_revision"].as_u64().unwrap();
    assert!(
        db.write(Write::Patch(
            uid(1),
            Patch {
                expected_revision: revision,
                meta: json!({"authorId":"x"})
            }
        ))
        .is_err()
    );
    assert_eq!(
        ids(&hits(&db, json!({"q":"todo","filters":{"status":"todo"}}))?),
        [2]
    );
    assert_eq!(
        ids(&hits(
            &db,
            json!({"q":"event \"fixed now\"","filters":{"flag":true}})
        )?),
        [1]
    );
    assert!(hits(&db, json!({"q":"\"todo fixed\""}))?.is_empty());
    assert!(hits(&db, json!({"q":"event","filters":{"number":"1"}}))?.is_empty());
    assert_eq!(
        ids(&hits(&db, json!({"q":"event","filters":{"number":1}}))?),
        [2]
    );
    assert_eq!(hits(&db, json!({"q":"todo"}))?.len(), 2);
    let new = db.write(Write::Update(
        s,
        Update {
            expected_revision: r,
            org_id: Some("newlab".into()),
            owner_id: Some("bob".into()),
            state: Some(State::Waiting),
        },
    ))?;
    assert_ne!(rev(&new), r);
    assert!(
        db.scoped_sessions(10, false, None, 0, Some("lab"), Some("alice"))?
            .is_empty()
    );
    assert_eq!(
        sid(&db.scoped_sessions(10, true, None, 0, None, Some("bob"))?[0]),
        s
    );
    assert!(
        db.search(&serde_json::from_value(
            json!({"q":"zebra","userId":"alice"})
        )?)?["sessions"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    drop(db);
    let mut db = Engine::open_existing(tmp.path())?;
    db.compact()?;
    let entity = db.entity(uid(1))?;
    assert_eq!(entity["metadata_revision"], revision);
    assert_eq!(
        entity["meta"],
        json!({"status":"fixed now","authorId":"dev","flag":true})
    );
    assert_eq!(entity["embedding"], first["embedding"]);
    assert_eq!(entity["body"], first["body"]);
    for k in ["active_bytes", "vectors", "postings", "order_nodes"] {
        assert_eq!(stats[k], db.stats()?[k])
    }
    assert_eq!(
        ids(&hits(
            &db,
            json!({"q":"fixed","orgId":"newlab","ownerId":"bob","authorId":"dev"})
        )?),
        [1]
    );
    Ok(())
}

#[test]
fn scoped_waiting_pages_match_the_global_feed_after_reassignment() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let db = Engine::open(tmp.path())?;
    // Equal timestamps exercise the ID tie-breaker. Entire runs of idle
    // sessions and out-of-scope waiters exercise seeks in both directions.
    let mut starts = Vec::new();
    for i in 0..60 {
        starts.push(Write::Start(serde_json::from_value(json!({
            "title":"work",
            "orgId": if (24..30).contains(&i) { "other" } else { "lab" },
            "ownerId": if (30..36).contains(&i) { "bea" } else { "ann" },
            "updatedAt":"2020-01-01T00:00:00Z",
        }))?));
    }
    let mut appends = Vec::new();
    for (i, result) in db.write_group(starts)?.into_iter().enumerate() {
        let mut e = event(i as u128 + 1);
        e.state = if matches!(i / 12, 1 | 4) {
            State::Idle
        } else {
            State::Waiting
        };
        e.added_at = Some(format!("2020-01-0{}T00:00:00Z", i / 12 + 1).parse()?);
        appends.push(Write::Append(
            sid(&result?),
            Batch {
                expected_head: None,
                entities: vec![e],
                embedding_model: None,
            },
        ));
    }
    assert!(
        db.scoped_sessions(1, true, None, 0, Some("lab"), None)?
            .is_empty()
    );
    for result in db.write_group(appends)? {
        result?;
    }
    let compare = || -> Result<()> {
        let all = db.scoped_sessions(100, true, None, 1, None, None)?;
        for (org, owner) in [
            (Some("lab"), Some("ann")),
            (Some("lab"), None),
            (None, Some("ann")),
            (Some("other"), Some("bea")),
            (Some("absent"), None),
        ] {
            let expected: Vec<_> = all
                .iter()
                .filter(|row| {
                    org.is_none_or(|v| row["org_id"] == v)
                        && owner.is_none_or(|v| row["owner_id"] == v)
                })
                .collect();
            let mut before = None;
            for page in expected.chunks(5) {
                let rows = db.scoped_sessions(5, true, before, 1, org, owner)?;
                assert_eq!(rows.iter().collect::<Vec<_>>(), page);
                before = rows.last().map(sid);
            }
            assert!(
                db.scoped_sessions(5, true, before, 1, org, owner)?
                    .is_empty()
            );
        }
        Ok(())
    };
    compare()?;
    let selected = db.scoped_sessions(2, true, None, 0, Some("lab"), Some("ann"))?;
    for (i, row) in selected.iter().enumerate() {
        db.write(Write::Update(
            sid(row),
            Update {
                expected_revision: rev(row),
                org_id: (i == 0).then(|| "other".into()),
                owner_id: (i == 0).then(|| "bea".into()),
                state: (i == 1).then_some(State::Done),
            },
        ))?;
    }
    compare()?;
    assert_eq!(db.verify()?, 60);
    Ok(())
}

#[test]
fn filters_precede_lexical_and_approximate_vector_limits() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let db = Engine::open(tmp.path())?;
    let s = start(&db, json!({"title":"one","orgId":"lab","ownerId":"ann"}))?;
    let mut a = event(1);
    a.meta["authorId"] = json!("rare");
    append(&db, s, None, vec![a])?;
    let other = start(
        &db,
        json!({"title":"other","orgId":"other","ownerId":"ann"}),
    )?;
    let mut head = None;
    for i in 0..45 {
        let first = 2 + i * 100;
        append(&db, other, head, (first..first + 100).map(event).collect())?;
        head = Some(uid(first + 99));
    }
    for selector in [
        json!({"orgId":"lab"}),
        json!({"authorId":"rare"}),
        json!({"ownerId":"ann","authorId":"rare"}),
    ] {
        let mut q = selector;
        q["q"] = json!("event");
        assert_eq!(ids(&hits(&db, q.clone())?), [1]);
        q["embedding"] = json!(vec![1.; DIM]);
        q["vectorCandidates"] = json!(1);
        assert_eq!(ids(&hits(&db, q.clone())?), [1]);
        q["mode"] = json!("semantic");
        assert_eq!(ids(&hits(&db, q)?), [1]);
    }
    // More than 4096 eligible events forces the filtered signature scan.
    let q = json!({"authorId":"dev","embedding":vec![1.;DIM],"vectorCandidates":1});
    let r = hits(&db, q)?;
    assert_eq!(r.len(), 1);
    assert_ne!(sid(&r[0]), uid(1));
    // More equal vectors than the ranking window. Traversal direction
    // must not change the winning IDs or their public order.
    for mode in ["semantic", "hybrid"] {
        let q = json!({"mode":mode,"q":"event","embedding":vec![1.;DIM],"limit":10});
        let forward = ids(&hits(&db, q.clone())?);
        assert_eq!(forward.len(), 10);
        assert_eq!(ids(&hits(&db, q)?), forward);
    }
    Ok(())
}

#[test]
fn concurrent_repairs_only_one_wins() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let db = Arc::new(Engine::open(tmp.path())?);
    let s = start(&db, json!({"title":"race"}))?;
    let r = append(&db, s, None, (1..=4).map(event).collect())?;
    let barrier = Arc::new(Barrier::new(4));
    let threads = (5..9)
        .map(|i| {
            let db = db.clone();
            let b = barrier.clone();
            std::thread::spawn(move || {
                b.wait();
                db.write(repair(s, r, i)).is_ok()
            })
        })
        .collect::<Vec<_>>();
    assert_eq!(
        threads
            .into_iter()
            .filter_map(|t| t.join().unwrap().then_some(()))
            .count(),
        1
    );
    assert_eq!(db.verify()?, 5);
    Ok(())
}

#[test]
fn previews_follow_order_and_forks_without_limiting_search() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let db = Engine::open(tmp.path())?;
    let s = start(&db, json!({"title":"source","ownerId":"a"}))?;
    let mut docs: Vec<_> = (1..=10).map(event).collect();
    docs[0].body = json!("firstneedle");
    docs[9].body = json!({"output":"é".repeat(121)});
    let rev = append(&db, s, None, docs)?;
    let branch = start(&db, json!({"title":"fork","from":uid(10),"ownerId":"b"}))?;
    db.write(repair(s, rev, 11))?;
    let summaries = db.history_at(s, None, 0, 20, usize::MAX, true)?;
    assert_eq!(summaries[0]["preview"], "");
    assert_eq!(summaries[2]["preview"], "event 11");
    assert_eq!(summaries[10]["preview"], "é".repeat(120));
    assert_eq!(db.session(branch)?["latest"][9]["preview"], "firstneedle");
    append(&db, s, Some(uid(10)), (12..=26).map(event).collect())?;
    drop(db);

    let db = Engine::open_existing(tmp.path())?;
    let q = json!({"q":"firstneedle","mode":"keyword","ownerId":"a"});
    let old = hits(&db, q)?;
    assert_eq!(ids(&old), [1]);
    assert_eq!(old[0]["preview"], "");
    assert_eq!(db.entity(uid(1))?["preview"], "firstneedle");
    assert_eq!(db.history(s, 0, 1)?[0]["body"], "firstneedle");
    let fork = hits(&db, json!({"q":"firstneedle","ownerId":"b"}))?;
    assert_eq!(fork[0]["preview"], "firstneedle");
    let tail = db.session(s)?;
    for i in 0..10 {
        assert_eq!(tail["latest"][i]["preview"], format!("event {}", 26 - i));
    }
    // A fork before the cached window must not fetch a cold transcript
    // under the writer lock or substitute a different event's snippet.
    let historical = start(&db, json!({"title":"historical","from":uid(1)}))?;
    assert_eq!(db.session(historical)?["latest"][0]["preview"], "");
    assert_eq!(db.history(historical, 0, 1)?[0]["preview"], "firstneedle");
    assert_eq!(db.verify()?, 26);
    Ok(())
}

#[test]
fn scoped_search_returns_stable_prefixes_for_forks_and_tied_events() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let db = Engine::open(tmp.path())?;
    let mut sessions = Vec::new();
    for i in 1..=3 {
        let s = start(&db, json!({"title":"neutral","orgId":"lab"}))?;
        let mut e = event(i);
        e.added_at = Some("2024-03-01T00:00:00Z".parse()?);
        append(&db, s, None, vec![e])?;
        sessions.push(s.as_u128());
        for _ in 0..3 {
            let fork = start(&db, json!({"title":"copy","from":uid(i)}))?;
            sessions.push(fork.as_u128());
        }
    }
    sessions.sort_unstable();
    for limit in 1..=sessions.len() {
        let query = serde_json::from_value(json!({"q":"event","orgId":"lab","limit":limit}))?;
        let page = db.search(&query)?;
        assert_eq!(ids(page["sessions"].as_array().unwrap()), sessions[..limit]);
    }
    Ok(())
}

#[test]
fn replay_ignores_nested_object_order_but_preserves_array_order() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let db = Engine::open(tmp.path())?;
    let s = start(&db, json!({"title":"keys"}))?;
    let ordered = json!([{"a":1,"z":2}, 3]);
    let reversed = json!([{"z":2,"a":1}, 3]);
    let batch = |value: Value| {
        let mut e = event(1);
        e.body = value.clone();
        e.meta = json!({"nested":value});
        Write::Append(
            s,
            Batch {
                expected_head: None,
                entities: vec![e, event(2), event(3)],
                embedding_model: None,
            },
        )
    };
    let revision = rev(&db.write(batch(reversed.clone()))?);
    assert_eq!(db.write(batch(ordered.clone()))?["replay"], true);
    assert!(db.write(batch(json!([3,{"a":1,"z":2}]))).is_err());
    let insert = |value: Value| {
        let mut cmd = repair(s, revision, 4);
        if let Write::Insert(_, x) = &mut cmd {
            x.entity.body = value.clone();
            x.entity.meta = json!({"nested":value});
        }
        cmd
    };
    db.write(insert(ordered))?;
    assert_eq!(db.write(insert(reversed))?["replay"], true);
    assert!(db.write(insert(json!([3,{"a":1,"z":2}]))).is_err());
    Ok(())
}
