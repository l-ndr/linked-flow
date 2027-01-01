//! Count object requests and compressed bytes with deterministic local data.
//! The optional first argument injects latency in milliseconds per range.
use anyhow::{Result, ensure};
use linkedflow::{
    Archive, Batch, DIM, Directory, Engine, Event, Options, Search, Start, State, Write,
};
use serde_json::json;
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use uuid::Uuid;

struct Measured(Directory, Duration);
impl Archive for Measured {
    fn validate(&self, segments: &std::path::Path) -> Result<()> {
        self.0.validate(segments)
    }
    fn put(&self, key: &str, data: Vec<u8>) -> Result<()> {
        self.0.put(key, data)
    }
    fn range(&self, key: &str, offset: u64, len: usize) -> Result<Vec<u8>> {
        std::thread::sleep(self.1);
        self.0.range(key, offset, len)
    }
}

fn main() -> Result<()> {
    let ms = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "2".into())
        .parse::<u64>()?;
    ensure!(ms <= 1000);
    let root = tempfile::tempdir()?;
    let cold = Directory(root.path().join("cold"));
    let db = Engine::with_options(
        root.path().join("store"),
        Options {
            cold_cache_bytes: 4 << 20,
            archive: Some(Arc::new(Measured(cold, Duration::from_millis(ms)))),
            ..Default::default()
        },
    )?;
    let session = db.write(Write::Start(Start {
        title: "archive".into(),
        ..Default::default()
    }))?;
    let sid = serde_json::from_value(session["id"].clone())?;
    let mut head = None;
    // One frame per message, as in a live stream with individual commits.
    for n in 1..=100 {
        let id = Uuid::from_u128(n);
        let event = Event {
            id,
            kind: "message".into(),
            body: json!(format!("offline {n} {}", "message ".repeat(100))),
            meta: json!({}),
            state: State::Done,
            added_at: None,
            embedding: Some(vec![1.0; DIM]),
        };
        db.write(Write::Append(
            sid,
            Batch {
                expected_head: head,
                entities: vec![event],
                embedding_model: None,
            },
        ))?;
        head = Some(id);
    }
    let payload = db.stats()?["active_bytes"].as_u64().unwrap();
    ensure!(db.archive_one(Duration::ZERO)?);
    let query = Search {
        q: "offline".into(),
        embedding: Some(vec![1.0; DIM]),
        ..Default::default()
    };
    ensure!(db.search(&query)?["entities"].as_array().unwrap().len() == 20);
    ensure!(db.history_at(sid, None, 0, 100, usize::MAX, true)?.len() == 100);
    ensure!(db.stats()?["cold"]["range_requests"] == 0);
    println!("injected_ms={ms} frames=100 payload_bytes={payload} search_and_summary_requests=0");
    for pass in ["cold", "cached"] {
        let before = db.stats()?;
        let start = Instant::now();
        let rows = db.history(sid, 0, 100)?;
        let elapsed = start.elapsed();
        ensure!(rows.len() == 100);
        for (i, row) in rows.iter().enumerate() {
            ensure!(row["id"] == json!(Uuid::from_u128(i as u128 + 1)));
            ensure!(row["body"] == format!("offline {} {}", i + 1, "message ".repeat(100)));
        }
        let after = db.stats()?;
        let delta = |key: &str| {
            after["cold"][key].as_u64().unwrap() - before["cold"][key].as_u64().unwrap()
        };
        let (ranges, bytes) = (delta("range_requests"), delta("fetched_bytes"));
        if pass == "cold" {
            ensure!(bytes == payload);
        } else {
            ensure!((ranges, bytes) == (0, 0));
        }
        println!(
            "{pass} ranges={ranges} bytes={bytes} ms={:.3}",
            elapsed.as_secs_f64() * 1000.
        );
    }
    Ok(())
}
