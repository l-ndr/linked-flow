//! Durable embedded ingestion, no HTTP or model inference.
//! cargo run --release -p linkedflow-bench --bin ingest -- 4096 4 1 1 [vectors] [deferred|background]
//! Arguments: total events, concurrent producers, events/session batch,
//! independent sessions/group, optional supplied vectors. One outstanding
//! call per producer. "deferred" drains after all writers finish. "background"
//! overlaps one indexing worker with writes and measures the remaining drain.
//! Payload throughput counts uncompressed body text only.
use anyhow::{Result, ensure};
use linkedflow::{Batch, Engine, Mode, Search, Start, Write};
use serde_json::json;
use std::{
    sync::RwLock,
    thread,
    time::{Duration, Instant},
};
use uuid::Uuid;

use linkedflow_bench::{BODY, event, id};

struct Run {
    end: Instant,
    latency: Vec<Duration>,
    errors: usize,
}

fn produce(db: &Engine, gate: &RwLock<()>, groups: Vec<Vec<Write>>, deferred: bool) -> Run {
    let mut latency = Vec::with_capacity(groups.len());
    let mut errors = 0;
    drop(gate.read().unwrap());
    for mut group in groups {
        let before = Instant::now();
        let result = if !deferred && group.len() == 1 {
            db.write(group.pop().unwrap()).map(|_| ())
        } else {
            let results = if deferred {
                db.write_group_deferred(group)
            } else {
                db.write_group(group)
            };
            results.and_then(|results| {
                for result in results {
                    result?;
                }
                Ok(())
            })
        };
        latency.push(before.elapsed());
        if let Err(error) = result {
            if errors == 0 {
                eprintln!("first failed group for this producer: {error:#}");
            }
            errors += 1;
        }
    }
    Run {
        end: Instant::now(),
        latency,
        errors,
    }
}

fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let mut number = |default| -> Result<usize> {
        Ok(args
            .next()
            .map(|s| s.parse())
            .transpose()?
            .unwrap_or(default))
    };
    let count = number(4096)?;
    let producers = number(4)?;
    let batch = number(1)?;
    let group = number(1)?;
    let (mut vectors, mut deferred, mut background) = (false, false, false);
    for arg in args {
        match arg.as_str() {
            "vectors" if !vectors => vectors = true,
            "deferred" if !deferred => deferred = true,
            "background" if !deferred => {
                deferred = true;
                background = true;
            }
            _ => {
                anyhow::bail!(
                    "expected [events] [producers] [batch] [group] [vectors] [deferred|background]"
                )
            }
        }
    }
    ensure!((1..=256).contains(&producers), "expected 1..256 producers");
    ensure!(
        (1..=100).contains(&batch),
        "expected 1..100 events per batch"
    );
    ensure!(
        (1..=64).contains(&group),
        "expected 1..64 sessions per group"
    );
    let width = producers * group;
    ensure!(
        count > 0 && count.is_multiple_of(width * batch),
        "events must be a positive multiple of producers * batch * group"
    );
    ensure!(
        width * batch <= 32768,
        "more than 32768 events in one round"
    );
    let depth = count / width;
    let tmp = tempfile::tempdir()?;
    let db = Engine::open(tmp.path())?;
    let mut sessions = Vec::with_capacity(width);
    for i in 0..width {
        let session = db.write(Write::Start(Start {
            title: format!("Integration review {i}"),
            from: None,
            updated_at: None,
            org_id: Some(format!("org{}", i % 8)),
            owner_id: Some(format!("owner{i}")),
            source: None,
        }))?;
        sessions.push(serde_json::from_value::<Uuid>(session["id"].clone())?);
    }
    let revision = db.revision()? + count as u64;
    let mut elapsed = Duration::ZERO;
    let mut worker_tail = Duration::ZERO;
    let mut pending = 0;
    let mut latency = Vec::new();
    let mut errors = 0;
    // Prebuild a bounded window of groups outside the clock. A producer's
    // sessions never overlap another producer's, including across windows.
    let rounds = depth / batch;
    let window = (32_768 / (width * batch)).max(1);
    for first in (0..rounds).step_by(window) {
        let gate = RwLock::new(());
        let runs = thread::scope(|scope| -> Result<Vec<Run>> {
            // A fixed participant barrier would strand the earlier threads if
            // a later spawn failed. Dropping this guard releases every waiter.
            let setup = gate.write().unwrap();
            let mut handles = Vec::new();
            for (producer, owned) in sessions.chunks_exact(group).enumerate() {
                let mut groups = Vec::new();
                for round in first..(first + window).min(rounds) {
                    let mut commands = Vec::new();
                    for (slot, &session) in owned.iter().enumerate() {
                        let base = (producer * group + slot) * depth + round * batch;
                        commands.push(Write::Append(
                            session,
                            Batch {
                                expected_head: (round > 0).then(|| id(base as u64)),
                                entities: (1..=batch)
                                    .map(|j| event((base + j) as u64, vectors))
                                    .collect(),
                                embedding_model: None,
                            },
                        ));
                    }
                    groups.push(commands);
                }
                let (db, gate) = (&db, &gate);
                handles.push(scope.spawn(move || produce(db, gate, groups, deferred)));
            }
            // Stop the worker between windows so no indexing time is
            // hidden by fixture generation. Account for any in-flight commit.
            let (stop, signal) = std::sync::mpsc::channel::<()>();
            let worker = background.then(|| {
                let (db, gate) = (&db, &gate);
                scope.spawn(move || -> Result<()> {
                    drop(gate.read().unwrap());
                    while signal.try_recv() == Err(std::sync::mpsc::TryRecvError::Empty) {
                        if db.index_pending()? == 0
                            && signal.recv_timeout(Duration::from_millis(10))
                                != Err(std::sync::mpsc::RecvTimeoutError::Timeout)
                        {
                            break;
                        }
                    }
                    Ok(())
                })
            });
            let start = Instant::now();
            drop(setup);
            let runs = handles
                .into_iter()
                .map(|h| h.join().unwrap())
                .collect::<Vec<_>>();
            let end = runs.iter().map(|r| r.end).max().unwrap();
            elapsed += end - start;
            drop(stop);
            pending = db.text_index_status()?.pending_batches;
            if let Some(worker) = worker {
                worker.join().unwrap()?;
                worker_tail += end.elapsed();
            }
            Ok(runs)
        })?;
        for run in runs {
            latency.extend(run.latency);
            errors += run.errors;
        }
    }
    ensure!(
        errors == 0,
        "{errors} failed groups out of {}",
        latency.len()
    );
    ensure!(db.revision()? == revision, "unexpected committed revision");
    let drain = Instant::now();
    ensure!(
        db.flush_text_index()? == revision,
        "unexpected index cursor"
    );
    let drain = (worker_tail + drain.elapsed()).as_secs_f64();
    drop(db);
    let db = Engine::open(tmp.path())?;
    let stats = db.stats()?;
    let catalog_bytes = std::fs::metadata(tmp.path().join("index.redb"))?.len();
    let mut segment_bytes = 0u64;
    for file in std::fs::read_dir(tmp.path().join("segments"))? {
        segment_bytes += file?.metadata()?.len();
    }
    ensure!(
        db.text_index_status()?.indexed_through == revision,
        "index lag after reopen"
    );
    ensure!(
        stats["revision"] == revision && stats["entities"] == count,
        "reopen count mismatch"
    );
    ensure!(
        stats["vectors"] == if vectors { count } else { 0 },
        "vector count mismatch"
    );
    for (i, &session) in sessions.iter().enumerate() {
        let row = db.session_preview(session, 0)?;
        let head = (i + 1) * depth;
        ensure!(
            row["depth"] == depth && row["head"] == json!(id(head as u64)),
            "wrong session head"
        );
        let result = db.search(&Search {
            mode: Mode::Keyword,
            q: format!("request{head:016x}"),
            owner_id: Some(format!("owner{i}")),
            limit: Some(1),
            ..Default::default()
        })?;
        ensure!(
            result["entities"][0]["id"] == row["head"],
            "missing indexed head"
        );
    }
    latency.sort_unstable();
    let ms = |p: usize| latency[(latency.len() * p).div_ceil(100) - 1].as_secs_f64() * 1000.;
    let seconds = elapsed.as_secs_f64();
    let rate = count as f64 / seconds;
    println!(
        "{}",
        json!({
            "events":count, "producers":producers, "batch":batch, "group":group, "vectors":vectors,
            "deferred":deferred, "background":background,"pending_batches_after_writes":pending,"drain_seconds":drain,
            "searchable_events_per_sec":count as f64 / (seconds + drain),
            "catalog_bytes":catalog_bytes,"segment_bytes":segment_bytes,
            "groups":latency.len(), "errors":errors, "seconds":seconds, "events_per_sec":rate,
            "body_mib_per_sec":rate * BODY as f64 / 1048576.0, "revision":revision,
            "group_ms":{"p50":ms(50),"p95":ms(95),"p99":ms(99)}
        })
    );
    Ok(())
}
