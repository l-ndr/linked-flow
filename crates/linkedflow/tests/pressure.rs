//! cargo test --release --locked -p linkedflow --test pressure -- --ignored
//! Fixed work, no timing assertions. Each participant has one outstanding
//! operation. The coordinator advances only when every participant replies.
use anyhow::{Result, ensure};
use linkedflow::{Batch, Engine, Event, Fault, Mode, Search, Start, State, Write};
use serde_json::{Value, json};
use std::{
    sync::mpsc::{Receiver, SyncSender, sync_channel},
    thread,
};
use uuid::Uuid;

const ROUNDS: usize = 224;
const BATCH: usize = 8;
const PER_ROUND: usize = 2 * BATCH;
const SCOPES: [(&str, &str); 3] = [("north", "ann"), ("north", "bob"), ("south", "ann")];
const WRITERS: usize = SCOPES.len() * 2;
type Sessions = [Uuid; SCOPES.len()];

// A failed participant disconnects its own reply channel. No other sender
// can mask the failure or leave the coordinator stuck at a barrier.
fn participant<'s, I: Send + 's, O: Send + 's>(
    scope: &'s thread::Scope<'s, '_>,
    mut run: impl FnMut(I) -> Result<O> + Send + 's,
) -> (SyncSender<I>, Receiver<Result<O>>) {
    let (send, input) = sync_channel(1);
    let (reply, output) = sync_channel(1);
    scope.spawn(move || {
        for job in input {
            if reply.send(run(job)).is_err() {
                break;
            }
        }
    });
    (send, output)
}

fn event(round: usize, writer: usize, i: usize) -> Event {
    let id = (round * WRITERS + writer) * BATCH + i + 1;
    Event {
        id: Uuid::from_u128(id as u128),
        kind: "message".into(),
        body: json!(format!(
            "epoch{round} producer{writer} entry{i} verify complete publication"
        )),
        meta: json!({"writer":writer}),
        added_at: None,
        embedding: None,
        state: State::Running,
    }
}

fn append(
    db: &Engine,
    session: Uuid,
    writer: usize,
    round: usize,
    head: Option<Uuid>,
) -> Result<bool> {
    let mut batch = Batch {
        expected_head: head,
        entities: (0..BATCH).map(|i| event(round, writer, i)).collect(),
        embedding_model: None,
    };
    let submit = |b: &Batch| -> Result<_> {
        let commands = vec![Write::Append(session, b.clone())];
        let mut replies = if round.is_multiple_of(4) {
            db.write_group_deferred(commands)?
        } else {
            db.write_group(commands)?
        };
        Ok(replies.pop().unwrap())
    };
    // Both producers received the same head. Exactly one can advance it,
    // and no third producer can race the single retry.
    let (reply, retried) = match submit(&batch)? {
        Err(Fault::Conflict("head changed")) => {
            batch.expected_head =
                serde_json::from_value(db.session_preview(session, 0)?["head"].clone())?;
            (submit(&batch)??, true)
        }
        other => (other?, false),
    };
    let first = round * PER_ROUND + usize::from(retried) * BATCH + 1;
    assert_eq!(reply["first"], first);
    assert_eq!(reply["depth"], first + BATCH - 1);
    assert_eq!(reply["head"], json!(batch.entities.last().unwrap().id));
    assert_eq!(reply["replay"], false);
    if round.is_multiple_of(16) {
        let replay = submit(&batch)??;
        assert_eq!(replay["replay"], true);
        assert_eq!(replay["head"], reply["head"]);
    }
    Ok(retried)
}

fn check_round(db: &Engine, session: Uuid, scope: usize, round: usize) -> Result<()> {
    // Include the preceding head and any visible portion of the next round.
    // A snapshot can expose zero, one or both new batches, never a fraction.
    let start = round * PER_ROUND;
    let after = start.saturating_sub(1);
    let page = db.history(
        session,
        after as u64,
        2 * PER_ROUND + usize::from(start > 0),
    )?;
    let mut parent = Value::Null;
    let mut rows = page.as_slice();
    if start > 0 {
        parent = rows[0]["id"].clone();
        rows = &rows[1..];
    }
    ensure!(
        (PER_ROUND..=2 * PER_ROUND).contains(&rows.len()) && rows.len().is_multiple_of(BATCH),
        "incomplete batch in scope {scope}, round {round}"
    );
    let mut previous_writer = None;
    let revision = rows[0]["revision"].as_u64().unwrap();
    for (part, batch) in rows.as_chunks::<BATCH>().0.iter().enumerate() {
        let writer = batch[0]["meta"]["writer"].as_u64().unwrap() as usize;
        assert_eq!(writer / 2, scope);
        if part % 2 == 1 {
            assert_ne!(previous_writer, Some(writer));
        }
        previous_writer = Some(writer);
        for (i, row) in batch.iter().enumerate() {
            let expected = event(round + part / 2, writer, i);
            assert_eq!(row["id"], json!(expected.id));
            assert_eq!(row["body"], expected.body);
            assert_eq!(row["meta"], expected.meta);
            assert_eq!(row["depth"], start + part * BATCH + i + 1);
            assert_eq!(row["revision"], revision);
            assert_eq!(row["predecessor"], parent);
            assert_eq!(row["parent"], parent);
            parent = row["id"].clone();
        }
    }

    // All scopes use the same keyword. A missing owner or organization
    // predicate would admit an extra session into at least one query.
    let (org, owner) = SCOPES[scope];
    let result = db.search(&Search {
        q: format!("epoch{round}"),
        mode: Mode::Keyword,
        org_id: Some(org.into()),
        owner_id: Some(owner.into()),
        limit: Some(100),
        ..Default::default()
    })?;
    let mut hits = result["entities"]
        .as_array()
        .unwrap()
        .iter()
        .collect::<Vec<_>>();
    hits.sort_unstable_by_key(|hit| hit["depth"].as_u64().unwrap());
    assert_eq!(hits.len(), PER_ROUND);
    for (hit, row) in hits.into_iter().zip(rows) {
        assert_eq!(hit["session_id"], json!(session));
        assert_eq!(hit["id"], row["id"]);
        assert_eq!(hit["depth"], row["depth"]);
    }
    Ok(())
}

struct Observer {
    cursor: u64,
    depths: [usize; SCOPES.len()],
}
impl Observer {
    fn new() -> Self {
        Self {
            cursor: SCOPES.len() as u64,
            depths: [0; SCOPES.len()],
        }
    }

    fn page(&mut self, db: &Engine, sessions: &Sessions, limit: usize) -> Result<usize> {
        let changes = db.changes(self.cursor, limit)?;
        assert!(changes.len() <= limit);
        for row in &changes {
            let session: Uuid = serde_json::from_value(row["session_id"].clone())?;
            let slot = sessions.iter().position(|&s| s == session).unwrap();
            self.cursor += BATCH as u64;
            assert_eq!(row["kind"], "appended");
            assert_eq!(row["cursor"], self.cursor);
            assert_eq!(row["revision"], self.cursor);
            assert_eq!(row["first"], self.depths[slot] + 1);
            self.depths[slot] += BATCH;
            assert_eq!(row["through"], self.depths[slot]);
        }
        Ok(changes.len())
    }

    fn catch_up(&mut self, db: &Engine, sessions: &Sessions) -> Result<()> {
        while self.page(db, sessions, 37)? != 0 {}
        assert_eq!(self.depths, [ROUNDS * PER_ROUND; SCOPES.len()]);
        assert_eq!(self.cursor, db.revision()?);
        Ok(())
    }
}

#[test]
#[ignore = "prolonged durable write contention and concurrent search"]
fn competing_writers_publish_exactly_once_under_read_pressure() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = Engine::open(dir.path())?;
    let mut sessions = [Uuid::nil(); SCOPES.len()];
    for (slot, (org, owner)) in SCOPES.into_iter().enumerate() {
        let created = db.write(Write::Start(Start {
            title: "shared".into(),
            org_id: Some(org.into()),
            owner_id: Some(owner.into()),
            from: None,
            source: None,
            updated_at: None,
        }))?;
        sessions[slot] = serde_json::from_value(created["id"].clone())?;
    }
    let mut observer = Observer::new();
    thread::scope(|scope| -> Result<()> {
        let db = &db;
        let writers = (0..WRITERS)
            .map(|n| {
                participant(scope, move |(round, head)| {
                    append(db, sessions[n / 2], n, round, head)
                })
            })
            .collect::<Vec<_>>();
        let readers = (0..sessions.len())
            .map(|slot| {
                participant(scope, move |round| {
                    check_round(db, sessions[slot], slot, round)
                })
            })
            .collect::<Vec<_>>();
        // One page per round deliberately consumes fewer than six changes.
        let (pack, packed) = participant(scope, |()| db.compact_postings());
        let (poll, observed) = participant(scope, |()| observer.page(db, &sessions, 5));
        for round in 0..ROUNDS {
            let mut heads = [None; SCOPES.len()];
            for (slot, &session) in sessions.iter().enumerate() {
                let snapshot = db.session_preview(session, 0)?;
                assert_eq!(snapshot["depth"], round * PER_ROUND);
                heads[slot] = serde_json::from_value(snapshot["head"].clone())?;
            }
            for (n, (requests, _)) in writers.iter().enumerate() {
                requests.send((round, heads[n / 2]))?;
            }
            if round > 0 {
                for (requests, _) in &readers {
                    requests.send(round - 1)?;
                }
            }
            pack.send(())?;
            poll.send(())?;
            for pair in writers.as_chunks::<2>().0 {
                assert_ne!(pair[0].1.recv()??, pair[1].1.recv()??);
            }
            if round > 0 {
                for (_, replies) in &readers {
                    replies.recv()??;
                }
            }
            // Each previous round left at least one committed change
            // unread. Once five rounds have elapsed every page is full.
            packed.recv()??;
            assert!(observed.recv()?? >= round.min(5));
        }
        Ok(())
    })?;
    assert!(observer.cursor < db.revision()?);
    observer.catch_up(&db, &sessions)?;
    drop(db);

    let reopened = Engine::open_existing(dir.path())?;
    assert!(reopened.stats()?["packed_trees"].as_u64().unwrap() > 0);
    Observer::new().catch_up(&reopened, &sessions)?;
    for (slot, &session) in sessions.iter().enumerate() {
        for round in 0..ROUNDS {
            check_round(&reopened, session, slot, round)?;
        }
    }
    assert_eq!(reopened.verify()?, (ROUNDS * WRITERS * BATCH) as u64);
    Ok(())
}
