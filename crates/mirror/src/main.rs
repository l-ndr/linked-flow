//! The mirror's way into the database: tools/adapters/mirror.mjs runs it with
//! one group of imports or one page of the embedding queue. The short process
//! owns the store only for the duration of one group of imports.
use anyhow::{Context, Result, ensure};
use linkedflow::{Batch, Engine, Event, Fault, Search, Start, Write};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::HashSet,
    env,
    io::{self, Read},
};
use uuid::Uuid;

#[derive(Deserialize)]
struct Input {
    session: Option<Uuid>,
    head: Option<Uuid>,
    // Only a first import has creation parameters. Recover an interrupted
    // creation by its stable source tag, even before the first event exists.
    start: Option<Start>,
    events: Vec<Event>,
}

fn command(sid: Uuid, head: Option<Uuid>, events: &[Event]) -> Write {
    Write::Append(
        sid,
        Batch {
            expected_head: head,
            entities: events.to_vec(),
            embedding_model: None,
        },
    )
}

fn append(db: &Engine, sid: Uuid, head: Option<Uuid>, events: &[Event]) -> Result<Option<Uuid>> {
    if let Err(err) = db.write(command(sid, head, events)) {
        if matches!(
            err.downcast_ref::<Fault>(),
            Some(Fault::Invalid(
                "batch exceeds 4 MiB" | "too many distinct terms in one batch"
            ))
        ) && events.len() > 1
        {
            let (left, right) = events.split_at(events.len() / 2);
            return append(db, sid, append(db, sid, head, left)?, right);
        }
        return Err(err);
    }
    Ok(events.last().map(|event| event.id))
}

// Release the catalog lock between reading a bounded queue page and
// committing the vectors. Inference can run concurrently with ingestion.
fn helper(db: &Engine, action: &str, input: &[u8]) -> Result<()> {
    if action == "list" {
        let ids: HashSet<Uuid> = serde_json::from_slice(input)?;
        // Sparse selections (e.g. Codex among thousands of subagents)
        // need only point reads. Otherwise walk the feed in one open.
        let mut rows = vec![];
        if ids.len() <= 128 {
            for id in ids {
                let row = db.session_preview(id, 0)?;
                let updated: chrono::DateTime<chrono::Utc> =
                    serde_json::from_value(row["updated_at"].clone())?;
                rows.push(((updated, id), row));
            }
            rows.sort_unstable_by_key(|r| std::cmp::Reverse(r.0));
            println!(
                "{}",
                serde_json::to_string(&rows.into_iter().take(20).map(|r| r.1).collect::<Vec<_>>())?
            );
        } else {
            let mut result = Vec::new();
            let mut before = None;
            while result.len() < 20 {
                let page = db.scoped_sessions(100, false, before, 0, None, None)?;
                let last = page.len() < 100;
                for row in page {
                    let id = serde_json::from_value(row["id"].clone())?;
                    before = Some(id);
                    if ids.contains(&id) {
                        result.push(row);
                        if result.len() == 20 {
                            break;
                        }
                    }
                }
                if last {
                    break;
                }
            }
            println!("{}", serde_json::to_string(&result)?);
        }
        return Ok(());
    }
    let model = env::args().nth(3).context("missing model")?;
    ensure!(model == db.embedding_model(), "model mismatch");
    ensure!(action == "index", "unknown helper operation");
    // Commit the previous page and read the next one in a single open.
    let added = if input.is_empty() {
        0
    } else {
        db.add_embeddings(&model, serde_json::from_slice(input)?)?
    };
    let batch = db.pending_embeddings(96)?;
    let pairs: Vec<_> = batch.into_iter().map(|r| (r.id, r.text)).collect();
    println!("{}", serde_json::to_string(&(added, pairs))?);
    Ok(())
}

fn main() -> Result<()> {
    let len = env::var("LF_INPUT_BYTES")?.parse::<usize>()?;
    ensure!(len <= 12 << 20, "oversized mirror input");
    let mut bytes = vec![0; len];
    io::stdin().read_exact(&mut bytes)?;
    // The watcher releases the directory between batches and during inference.
    // Verify the checkpoint under the store lock on every open, including the
    // write after inference. Restored snapshots can retain the same UUID.
    let path = env::args_os().nth(1).context("missing database")?;
    let store = env::var("LF_EXPECTED_STORE_ID")?.parse()?;
    let revision = env::var("LF_MIRROR_REVISION")?.parse::<u64>()?;
    let db = Engine::open_existing_pinned(path, store)?;
    ensure!(
        db.revision()? >= revision,
        "mirror checkpoint ahead of store"
    );
    if let Some(action) = env::args().nth(2) {
        return helper(&db, &action, &bytes);
    }
    let mut requests: Vec<Input> = serde_json::from_slice(&bytes)?;
    ensure!((1..=32).contains(&requests.len()), "invalid group");
    let mut creates = vec![];
    let mut indices = vec![];
    for (i, request) in requests.iter_mut().enumerate() {
        if request.session.is_none() {
            let start = request.start.take().context("missing creation data")?;
            let tag = start
                .title
                .split_whitespace()
                .last()
                .context("missing source tag")?;
            ensure!(
                tag.starts_with("lf")
                    && tag.len() == 26
                    && tag[2..].bytes().all(|b| b.is_ascii_hexdigit()),
                "invalid tag"
            );
            let result = db.search(&Search {
                q: tag.into(),
                limit: Some(100),
                ..Default::default()
            })?;
            let hits = result["sessions"].as_array().context("bad search")?;
            ensure!(hits.len() < 100, "ambiguous source");
            for hit in hits {
                if hit["title"]
                    .as_str()
                    .is_some_and(|t| t.split_whitespace().last() == Some(tag))
                {
                    ensure!(request.session.is_none(), "duplicate source");
                    request.session = Some(serde_json::from_value(hit["id"].clone())?);
                }
            }
            if request.session.is_none() {
                indices.push(i);
                creates.push(Write::Start(start));
            }
        }
    }
    if !creates.is_empty() {
        for (i, reply) in indices.into_iter().zip(db.write_group(creates)?) {
            requests[i].session = Some(serde_json::from_value(reply?["id"].clone())?);
        }
    }
    let mut results: Vec<Value> = Vec::new();
    let mut writes = vec![];
    for request in &requests {
        let sid = request.session.context("missing session")?;
        let summary = db.session_preview(sid, 0)?;
        ensure!(summary["edited"] == false, "source session was edited");
        let current: Option<Uuid> = serde_json::from_value(summary["head"].clone())?;
        let mut head = request.head;
        let mut pending = request.events.as_slice();
        if current != head {
            // The previous run may have committed part of this block and
            // stopped before persisting its source offset. Validate each
            // replay through the engine's immutable event hashes.
            let committed = pending
                .iter()
                .position(|e| Some(e.id) == current)
                .context("source head diverged")?
                + 1;
            for chunk in pending[..committed].chunks(100) {
                head = append(&db, sid, head, chunk)?;
            }
            pending = &pending[committed..];
        }
        for chunk in pending.chunks(100) {
            writes.push((sid, head, chunk));
            head = chunk.last().map(|event| event.id);
        }
        results.push(json!({"session":sid,"head":head}));
    }
    for group in writes.chunks(64) {
        let commands = group.iter().map(|&(s, h, e)| command(s, h, e)).collect();
        for (&(sid, head, chunk), reply) in group.iter().zip(db.write_group(commands)?) {
            // A large or term-heavy chunk may need splitting. Later chunks
            // of that session will have missed their head. Retry in order.
            if reply.is_err() {
                append(&db, sid, head, chunk)?;
            }
        }
    }
    // The mirror releases its store between import groups. Pay for at
    // most one sealed run here so an old backlog cannot stall live sync.
    if !writes.is_empty() {
        db.compact_postings()?;
    }
    println!(
        "{}",
        json!({"results":results,"revision":db.revision()?.to_string()})
    );
    Ok(())
}
