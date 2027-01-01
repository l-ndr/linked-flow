//! Repeatable filesystem benchmark. The optional second argument turns on
//! synthetic, clustered vector input. No live workspace data is used.
use anyhow::{Result, ensure};
use linkedflow::*;
use serde_json::{Value, json};
use std::{
    fs,
    path::Path,
    sync::Arc,
    time::{Duration, Instant},
};
use uuid::Uuid;

fn sample(mut f: impl FnMut() -> Result<()>, n: usize, name: &str) -> Result<()> {
    f()?;
    let mut ms = Vec::new();
    for _ in 0..n {
        let start = Instant::now();
        f()?;
        ms.push(start.elapsed().as_secs_f64() * 1e3)
    }
    ms.sort_by(f64::total_cmp);
    println!(
        "{name}: p50 {:.3} ms p95 {:.3} ms",
        ms[n / 2],
        ms[(n * 95).div_ceil(100) - 1]
    );
    Ok(())
}
fn id(v: &Value) -> Uuid {
    serde_json::from_value(v.clone()).unwrap()
}
fn vector(mut state: u64) -> Vec<f32> {
    state = state.wrapping_add(1).wrapping_mul(11400714819323198485);
    (0..DIM)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            ((state >> 40) as f32 / 8388608.) - 1.
        })
        .collect()
}
fn clustered(doc: u64) -> Vec<f32> {
    let mut center = vector(doc % 500);
    for (x, y) in center.iter_mut().zip(vector(doc + 65536)) {
        *x = (*x + y * 0.55) * 0.6;
    }
    center
}

fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let count = args.next().as_deref().unwrap_or("10000").parse::<u64>()?;
    let vectors = match args.next().as_deref() {
        None => false,
        Some("vectors") if args.next().is_none() => true,
        _ => anyhow::bail!("expected search [events] [vectors]"),
    };
    ensure!(
        count > 0 && count.is_multiple_of(100),
        "events must be a positive multiple of 100"
    );
    let group = std::env::var("GROUP")
        .unwrap_or("1".into())
        .parse::<usize>()?;
    ensure!((1..=64).contains(&group), "expected GROUP from 1 to 64");
    let tmp = tempfile::tempdir()?;
    let path = tmp.path();
    let db = Engine::open(path)?;
    let diffuse = std::env::var_os("DIFFUSE").is_some();
    let embedding = if diffuse { vector } else { clustered };
    let mut current = Uuid::nil();
    let mut total = 0;
    let start = Instant::now();
    for first in (0..count / 100).step_by(group) {
        let range = first..(first + group as u64).min(count / 100);
        let created = db.write_group(
            range
                .clone()
                .map(|batch| {
                    Write::Start(Start {
                        title: format!("Synthetic run {batch}"),
                        ..Default::default()
                    })
                })
                .collect(),
        )?;
        let mut writes = Vec::new();
        for (batch, created) in range.zip(created) {
            current = id(&created?["id"]);
            let entities = (0..100)
                .map(|i| {
                    let uuid = Uuid::new_v4();
                    let extra = if i == 1 { "sapphire " } else { "" };
                    let body = format!(
                        "Testing linked events {extra}{uuid} {}",
                        "src/example.ts exported function test result\n".repeat(20)
                    );
                    total += body.len();
                    Event {
                        id: uuid,
                        kind: "message".into(),
                        body: Value::String(body),
                        meta: json!({}),
                        added_at: None,
                        state: if i == 99 {
                            State::Waiting
                        } else {
                            State::Running
                        },
                        embedding: vectors.then(|| embedding(batch * 100 + i)),
                    }
                })
                .collect();
            writes.push(Write::Append(
                current,
                Batch {
                    expected_head: None,
                    entities,
                    embedding_model: None,
                },
            ));
        }
        for outcome in db.write_group(writes)? {
            outcome?;
        }
    }
    let elapsed = start.elapsed().as_secs_f64();
    println!(
        "{count} events, {:.2}s, {:.0} events/s, raw bytes {total}",
        elapsed,
        count as f64 / elapsed
    );
    fn bytes(path: &Path) -> u64 {
        fs::read_dir(path)
            .unwrap()
            .map(|e| e.unwrap().metadata().unwrap().len())
            .sum()
    }
    println!(
        "catalog {} bytes, segments {} bytes",
        fs::metadata(path.join("index.redb"))?.len(),
        bytes(&path.join("segments"))
    );
    println!("{}", db.stats()?);
    println!("{}", db.space()?);
    sample(
        || {
            assert_eq!(
                db.sessions(20, false, None)?.len(),
                20.min((count / 100) as usize)
            );
            Ok(())
        },
        40,
        "feed",
    )?;
    let titles = Search {
        q: "\"synthetic run\"".into(),
        ..Default::default()
    };
    sample(
        || {
            let results = db.search(&titles)?;
            assert_eq!(
                results["sessions"].as_array().unwrap().len(),
                20.min((count / 100) as usize)
            );
            assert!(results["entities"].as_array().unwrap().is_empty());
            Ok(())
        },
        40,
        "common title",
    )?;
    for q in ["sapphire", "function", "\"exported function\""] {
        let query = Search {
            q: q.into(),
            ..Default::default()
        };
        sample(
            || {
                assert!(
                    !db.search(&query)?["entities"]
                        .as_array()
                        .unwrap()
                        .is_empty()
                );
                Ok(())
            },
            40,
            q,
        )?;
    }
    sample(
        || {
            assert_eq!(db.history(current, 5, 50)?.len(), 50);
            Ok(())
        },
        40,
        "load 50",
    )?;
    if vectors {
        let lookup = |i: u64, budget: Option<usize>| -> Result<Vec<Uuid>> {
            let query = Search {
                embedding: Some(embedding(i + count * 5)),
                limit: Some(10),
                vector_candidates: budget,
                ..Default::default()
            };
            Ok(db.search(&query)?["entities"]
                .as_array()
                .unwrap()
                .iter()
                .map(|r| id(&r["id"]))
                .collect())
        };
        let mut exact = Vec::new();

        sample(
            || {
                exact.push(lookup(exact.len() as u64, None)?);
                Ok(())
            },
            40,
            "vector full",
        )?;
        for budget in [256, 1024, 4096] {
            let mut candidates = Vec::new();
            sample(
                || {
                    candidates.push(lookup(candidates.len() as u64, Some(budget))?);
                    Ok(())
                },
                40,
                &format!("vector {budget}"),
            )?;
            let hits: usize = exact
                .iter()
                .zip(&candidates)
                .map(|(a, b)| a.iter().filter(|id| b.contains(id)).count())
                .sum();
            println!(
                "mean recall@10 {:.3}",
                hits as f64 / (10 * exact.len()) as f64
            );
        }
    }
    drop(db);
    let t = Instant::now();
    let db = Engine::open_existing_with_options(
        path,
        Options {
            archive: Some(Arc::new(Directory(path.join("cold")))),
            ..Default::default()
        },
    )?;
    println!("reopen {:.3} ms", t.elapsed().as_secs_f64() * 1000.);
    assert_eq!(db.stats()?["entities"], count);
    let start = Instant::now();
    while db.archive_one(Duration::ZERO)? {}
    println!(
        "directory offload {:.3} ms",
        start.elapsed().as_secs_f64() * 1000.
    );
    let start = Instant::now();
    assert_eq!(db.verify()?, count);
    println!(
        "verify archived store {:.3} ms",
        start.elapsed().as_secs_f64() * 1000.
    );
    Ok(())
}
