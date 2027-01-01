//! Synthetic mixed load for embedded LinkedFlow. One new scratch store per trial.
//! cargo run --release -p linkedflow-bench --bin mixed -- [seconds writers readers batch group seed [pack]]
//! Readers cycle 30% top 10 sessions, 30% recent history, 20% keyword (half unique,
//! half topical), 20% org-filtered hybrid with supplied vectors. All writes include
//! embeddings. Throughput includes generation/validation and the in-flight tail.
//! Latency measures the calls only. No HTTP, encoder, permission checks or pacing.
use anyhow::{Context, Result, ensure};
use linkedflow::{Batch, Engine, Mode, Search, Start, Write};
use serde_json::{Value, json};
use std::{
    sync::{
        RwLock,
        atomic::{
            AtomicU64,
            Ordering::{Acquire, Release},
        },
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};
use uuid::Uuid;

use linkedflow_bench::{BODY, event, id, topic, vector};

// Each session has its own namespace for deterministic message IDs.
fn key(slot: usize, depth: u64) -> u64 {
    ((slot as u64 + 1) << 32) | depth
}

#[derive(Clone, Copy)]
struct Config {
    seconds: u64,
    writers: usize,
    readers: usize,
    batch: usize,
    group: usize,
    seed: usize,
    pack: bool,
}
impl Config {
    fn parse() -> Result<Self> {
        let mut args = std::env::args().skip(1);
        let mut arg = |default| -> Result<usize> {
            Ok(args
                .next()
                .map(|s| s.parse())
                .transpose()?
                .unwrap_or(default))
        };
        let c = Self {
            seconds: arg(8)? as u64,
            writers: arg(4)?,
            readers: arg(4)?,
            batch: arg(16)?,
            group: arg(2)?,
            seed: arg(8192)?,
            pack: match args.next().as_deref() {
                None => false,
                Some("pack") => true,
                _ => anyhow::bail!("use pack for background keyword packing"),
            },
        };
        ensure!(
            args.next().is_none(),
            "expected [seconds writers readers batch group seed [pack]]"
        );
        ensure!(
            (1..=60).contains(&c.seconds)
                && c.writers <= 64
                && c.readers <= 64
                && c.readers + c.writers > 0,
            "1..60 seconds and up to 64 writers and 64 readers"
        );
        ensure!(
            (1..=100).contains(&c.batch)
                && (1..=64).contains(&c.group)
                && c.group * c.batch <= 2048
                && c.writers * c.group * c.batch <= 16384,
            "batch 1..100, group 1..64, at most 2048 events per call and 16384 in flight"
        );
        ensure!(
            (c.width()..=131072).contains(&c.seed),
            "seed must cover every session (up to 131072)"
        );
        Ok(c)
    }
    fn width(self) -> usize {
        (self.writers * self.group).max(64)
    }
}

struct Session {
    slot: usize,
    sid: Uuid,
    depth: AtomicU64,
}
impl Session {
    fn depth(&self) -> u64 {
        self.depth.load(Acquire)
    }
    fn append(&self, n: usize) -> Write {
        let d = self.depth();
        Write::Append(
            self.sid,
            Batch {
                expected_head: (d != 0).then(|| id(key(self.slot, d))),
                entities: (1..=n as u64)
                    .map(|i| event(key(self.slot, d + i), true))
                    .collect(),
                embedding_model: None,
            },
        )
    }
    fn check(&self, db: &Engine) -> Result<()> {
        let d = self.depth();
        let expected = event(key(self.slot, d), true);
        let head = db.session_preview(self.sid, 0)?;
        let rows = db.history(self.sid, d - 1, 1)?;
        ensure!(
            head["depth"] == d
                && head["head"] == json!(expected.id)
                && rows.len() == 1
                && rows[0]["id"] == head["head"]
                && rows[0]["body"] == expected.body
                && rows[0]["meta"] == expected.meta,
            "fresh read mismatch in slot {}",
            self.slot
        );
        Ok(())
    }
}
fn setup(db: &Engine, c: Config) -> Result<Vec<Session>> {
    let mut sessions = Vec::with_capacity(c.width());
    for first in (0..c.width()).step_by(64) {
        let writes = (first..(first + 64).min(c.width()))
            .map(|i| {
                Write::Start(Start {
                    title: format!("Integration review {i}"),
                    from: None,
                    updated_at: None,
                    source: None,
                    org_id: Some(format!("org{}", i % 8)),
                    owner_id: Some(format!("owner{i}")),
                })
            })
            .collect();
        for r in db.write_group(writes)? {
            let sid = serde_json::from_value(r?["id"].clone())?;
            sessions.push(Session {
                slot: sessions.len(),
                sid,
                depth: AtomicU64::new(0),
            });
        }
    }
    ensure!(sessions.len() == c.width(), "setup session count mismatch");
    for chunk in sessions.chunks(16) {
        loop {
            let jobs = chunk
                .iter()
                .filter_map(|s| {
                    let n = c.seed / c.width() + usize::from(s.slot < c.seed % c.width())
                        - s.depth() as usize;
                    (n > 0).then_some((s, n.min(64)))
                })
                .collect::<Vec<_>>();
            if jobs.is_empty() {
                break;
            }
            let writes = jobs.iter().map(|(s, n)| s.append(*n)).collect();
            let replies = db.write_group(writes)?;
            ensure!(replies.len() == jobs.len(), "missing seed reply");
            for ((s, n), r) in jobs.into_iter().zip(replies) {
                let depth = s.depth() + n as u64;
                ensure!(r?["depth"] == depth, "wrong seed depth");
                s.depth.store(depth, Release);
            }
        }
    }
    ensure!(
        db.revision()? == (c.seed + c.width()) as u64,
        "seed revision mismatch"
    );
    Ok(sessions)
}

#[derive(Default)]
struct Samples {
    ack: Vec<u64>,
    read: [Vec<u64>; 4],
    checked: usize,
}
fn ns(t: Instant) -> u64 {
    t.elapsed().as_nanos() as u64
}
fn percentiles(values: &mut [u64]) -> Value {
    if values.is_empty() {
        return Value::Null;
    }
    values.sort_unstable();
    let ms = |p: usize| values[(values.len() * p).div_ceil(100) - 1] as f64 / 1e6;
    json!({"p50":ms(50),"p95":ms(95),"p99":ms(99)})
}

fn writer(
    db: &Engine,
    owned: &[Session],
    c: Config,
    end: Instant,
    wake: Option<mpsc::SyncSender<()>>,
) -> Result<Samples> {
    let mut s = Samples::default();
    while Instant::now() < end {
        let commands = owned
            .iter()
            .map(|session| session.append(c.batch))
            .collect();
        let t = Instant::now();
        if t >= end {
            break;
        }
        let replies = db.write_group(commands)?;
        s.ack.push(ns(t));
        if let Some(wake) = &wake {
            let _ = wake.try_send(());
        }
        ensure!(replies.len() == owned.len(), "missing acknowledgement");
        for (session, r) in owned.iter().zip(replies) {
            let result = r?;
            let d = session.depth() + c.batch as u64;
            ensure!(
                result["depth"] == d
                    && result["head"] == json!(id(key(session.slot, d)))
                    && result["replay"] == false,
                "bad append response"
            );
            session.depth.store(d, Release);
        }
        // No other thread writes to this session. A later head cannot hide a stale read.
        if (s.ack.len() - 1).is_multiple_of(16) {
            owned[s.checked % owned.len()].check(db)?;
            s.checked += 1;
        }
    }
    Ok(s)
}

fn reader(
    db: &Engine,
    sessions: &[Session],
    c: Config,
    worker: usize,
    end: Instant,
) -> Result<Samples> {
    let mut s = Samples::default();
    let mut state = (worker as u64 + 1) * 91873;
    let mut step = worker * 3;
    while Instant::now() < end {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        let active = c.writers * c.group;
        let width = if active != 0 && state >> 62 != 0 {
            active
        } else {
            sessions.len()
        };
        let session = &sessions[(state >> 24) as usize % width];
        let depth = session.depth();
        let n = key(session.slot, 1 + (state >> 8) % depth);
        let kind = [0, 1, 2, 3, 1, 0, 1, 2, 0, 3][step % 10];
        step += 1;
        let elapsed = match kind {
            0 => {
                let t = Instant::now();
                let rows = db.scoped_sessions(10, false, None, 1, None, None)?;
                let d = ns(t);
                ensure!(
                    rows.len() == 10 && rows[0]["latest"][0]["id"] == rows[0]["head"],
                    "recent head mismatch"
                );
                d
            }
            1 => {
                let after = depth.saturating_sub(10);
                let t = Instant::now();
                let rows = db.history(session.sid, after, 10)?;
                let d = ns(t);
                let last = rows
                    .get((depth - after - 1) as usize)
                    .context("short history")?;
                ensure!(
                    last["id"] == json!(id(key(session.slot, depth)))
                        && last["body"].as_str().is_some_and(|v| v.len() == BODY),
                    "history did not include the published head"
                );
                d
            }
            _ => {
                let hybrid = kind == 3;
                let unique = !hybrid && step % 10 == 3;
                let q = Search {
                    q: if unique {
                        format!("request{n:016x}")
                    } else {
                        format!("{} integration failure", topic(id(n).as_bytes()))
                    },
                    mode: if hybrid { Mode::Hybrid } else { Mode::Keyword },
                    org_id: Some(format!("org{}", session.slot % 8)),
                    owner_id: (!hybrid).then(|| format!("owner{}", session.slot)),
                    embedding: hybrid.then(|| vector(id(n).as_bytes())),
                    vector_candidates: hybrid.then_some(256),
                    limit: Some(10),
                    ..Default::default()
                };
                let t = Instant::now();
                let found = db.search(&q)?;
                let d = ns(t);
                let first = &found["entities"][0]["id"];
                ensure!(
                    !first.is_null() && (!unique || *first == json!(id(n))),
                    "missing search hit"
                );
                d
            }
        };
        s.read[kind].push(elapsed);
    }
    Ok(s)
}

fn main() -> Result<()> {
    let c = Config::parse()?;
    let tmp = tempfile::tempdir()?;
    let setup_start = Instant::now();
    let db = Engine::open(tmp.path())?;
    let sessions = setup(&db, c)?;
    let setup_secs = setup_start.elapsed().as_secs_f64();
    let gate = RwLock::new(Instant::now());
    let (runs, elapsed, drain) = thread::scope(|scope| -> Result<_> {
        // Readiness barrier plus a single release clock shared by every caller.
        let mut start = gate.write().unwrap();
        let (ready, wait) = mpsc::channel();
        // A single queued wake covers every completed commit. Measure
        // any maintenance continuing past the last client separately.
        let (wake, signals) = mpsc::sync_channel(1);
        let engine = &db;
        let worker = c.pack.then(|| {
            scope.spawn(move || -> Result<Instant> {
                for () in signals {
                    while engine.compact_postings()? {}
                }
                Ok(Instant::now())
            })
        });
        let mut handles = Vec::new();
        for i in 0..c.writers + c.readers {
            let (gate, ready, db, sessions) = (&gate, ready.clone(), &db, &sessions);
            let changed = (i < c.writers && c.pack).then(|| wake.clone());
            handles.push(scope.spawn(move || -> Result<_> {
                ready.send(())?;
                let end = *gate.read().unwrap() + Duration::from_secs(c.seconds);
                let result = if i < c.writers {
                    writer(
                        db,
                        &sessions[i * c.group..(i + 1) * c.group],
                        c,
                        end,
                        changed,
                    )?
                } else {
                    reader(db, sessions, c, i - c.writers, end)?
                };
                Ok((Instant::now(), result))
            }));
        }
        drop(ready);
        for _ in &handles {
            wait.recv()?;
        }
        let begin = Instant::now();
        *start = begin;
        drop(start);
        if c.pack {
            let _ = wake.try_send(());
        }
        drop(wake);
        let mut finish = begin;
        let mut runs = Vec::new();
        for h in handles {
            let (done, samples) = h.join().map_err(|_| anyhow::anyhow!("worker panicked"))??;
            finish = finish.max(done);
            runs.push(samples);
        }
        let drain = match worker {
            Some(w) => w
                .join()
                .map_err(|_| anyhow::anyhow!("packing worker panicked"))??
                .saturating_duration_since(finish),
            None => Duration::ZERO,
        };
        Ok((runs, (finish - begin).as_secs_f64(), drain.as_secs_f64()))
    })?;
    let mut all = Samples::default();
    for mut run in runs {
        all.ack.append(&mut run.ack);
        all.checked += run.checked;
        for (dst, src) in all.read.iter_mut().zip(&mut run.read) {
            dst.append(src);
        }
    }
    let groups = all.ack.len();
    let events = groups * c.batch * c.group;
    let revision = (c.seed + c.width() + events) as u64;
    ensure!(db.revision()? == revision, "live revision mismatch");
    drop(db);
    let db = Engine::open_existing(tmp.path())?;
    let stats = db.stats()?;
    if c.pack {
        ensure!(!db.compact_postings()?, "undrained keyword run");
    }
    ensure!(
        db.revision()? == revision
            && db.text_index_status()?.indexed_through == revision
            && stats["sessions"] == c.width()
            && stats["entities"] == c.seed + events
            && stats["vectors"] == c.seed + events,
        "reopen mismatch"
    );
    for s in &sessions {
        s.check(&db)?;
    }
    let mut by_type = json!({});
    let mut reads = 0;
    for (kind, samples) in ["recent", "history", "keyword", "hybrid"]
        .iter()
        .zip(&mut all.read)
    {
        let count = samples.len();
        reads += count;
        by_type[*kind] =
            json!({"count":count,"ops_per_sec":count as f64/elapsed,"ms":percentiles(samples)});
    }
    ensure!(
        (c.writers == 0 || groups > 0) && (c.readers == 0 || reads > 0),
        "missing samples"
    );
    println!(
        "{}",
        json!({"seconds_requested":c.seconds,"seconds":elapsed,"setup_seconds":setup_secs,
        "writers":c.writers,"readers":c.readers,"batch":c.batch,"group":c.group,"seed":c.seed,
        "sessions":c.width(),"events":events,"groups":groups,"vectors":true,"errors":0,
        "pack":c.pack,"packed_trees":stats["packed_trees"],"posting_trees":stats["posting_trees"],
        "drain_seconds":drain,
        "events_per_sec":events as f64/elapsed,"groups_per_sec":groups as f64/elapsed,
        "group_ms":percentiles(&mut all.ack),"reads":reads,"reads_per_sec":reads as f64/elapsed,
        "by_type":by_type,"read_after_ack_checks":all.checked,"reopen_heads_checked":c.width(),
        "reopened_entities":stats["entities"],"reopened_vectors":stats["vectors"],"revision":revision})
    );
    Ok(())
}
