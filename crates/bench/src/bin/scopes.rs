//! Warm, in-process lookups across many mostly idle sessions. All data is
//! synthetic and the directory is removed on exit.
use anyhow::{Result, ensure};
use linkedflow::{Batch, Engine, Event, Search, Start, State, Write};
use serde_json::json;
use std::time::Instant;
use uuid::Uuid;

fn sample(name: &str, mut check: impl FnMut() -> Result<()>) -> Result<()> {
    check()?;
    let mut samples = [0.0; 40];
    for sample in &mut samples {
        let start = Instant::now();
        check()?;
        *sample = start.elapsed().as_secs_f64() * 1e6;
    }
    samples.sort_unstable_by(f64::total_cmp);
    println!("{name} p50={:.2} p95={:.2} us", samples[19], samples[37]);
    Ok(())
}

fn main() -> Result<()> {
    let count: usize = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "10000".into())
        .parse()?;
    ensure!(count >= 100);
    let dir = tempfile::tempdir()?;
    let db = Engine::open(dir.path())?;
    let mut head = None;
    let mut active = Uuid::nil();
    for start in (0..count).step_by(64) {
        let writes = (start..(start + 64).min(count))
            .map(|i| {
                Write::Start(Start {
                    title: if i == 0 {
                        "investigation pin"
                    } else {
                        "investigation"
                    }
                    .into(),
                    org_id: Some("team".into()),
                    owner_id: Some(if i == 0 { "one" } else { "other" }.into()),
                    from: None,
                    updated_at: None,
                    source: None,
                })
            })
            .collect();
        for (i, reply) in db.write_group(writes)?.into_iter().enumerate() {
            let result = reply?;
            if start + i == 0 {
                active = serde_json::from_value(result["id"].clone())?;
            }
        }
        if start == 0 {
            for _ in 0..12 {
                let entities = (0..100)
                    .map(|_| Event {
                        id: Uuid::new_v4(),
                        kind: "message".into(),
                        body: json!("indexed ".repeat(50)),
                        meta: json!({"tag": true}),
                        state: State::Waiting,
                        added_at: None,
                        embedding: None,
                    })
                    .collect();
                let result = db.write(Write::Append(
                    active,
                    Batch {
                        entities,
                        expected_head: head,
                        embedding_model: None,
                    },
                ))?;
                head = serde_json::from_value(result["head"].clone())?;
            }
        }
    }
    println!("sessions={count}");
    sample("waiting in organization", || {
        let page = db.scoped_sessions(20, true, None, 0, Some("team"), None)?;
        ensure!(page.len() == 1 && page[0]["id"] == json!(active));
        Ok(())
    })?;
    for (label, text, owner, expected) in [
        ("missing title term", "investigation absent", None, 0),
        ("rare title term", "investigation pin", None, 1),
        ("one owner", "investigation", Some("one"), 1),
        ("common title", "investigation", None, 20),
        ("compressed postings", "indexed", None, 1),
    ] {
        let query = Search {
            q: text.into(),
            owner_id: owner.map(str::to_owned),
            ..Default::default()
        };
        sample(label, || {
            let results = db.search(&query)?;
            ensure!(results["sessions"].as_array().unwrap().len() == expected);
            if expected == 1 {
                ensure!(results["sessions"][0]["id"] == json!(active));
            }
            Ok(())
        })?;
    }
    Ok(())
}
