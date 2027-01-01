//! Replay a pinned, parent-first OpenAssistant export. Run inside the prepared data directory.
use anyhow::{Context, Result, ensure};
use linkedflow::{Batch, DIM, Engine, Event, Mode, Options, Search, Start, State, Write};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet},
    fs,
    io::{BufRead, BufReader, Read},
    time::Instant,
};
use uuid::Uuid;

fn group(db: &Engine, commands: Vec<Write>) -> Result<Vec<Value>> {
    if commands.is_empty() {
        return Ok(Vec::new());
    }
    Ok(db
        .write_group(commands)?
        .into_iter()
        .collect::<Result<_, _>>()?)
}

const EVENTS: usize = 87_285;
const INITIAL: usize = 12_000;

fn vector(source: &mut impl Read) -> Result<Vec<f32>> {
    let mut buf = [0; DIM * 4];
    source.read_exact(&mut buf)?;
    Ok(buf
        .as_chunks::<4>()
        .0
        .iter()
        .map(|b| f32::from_le_bytes(*b))
        .collect())
}

fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let phase = args.next().context("expected load, complete or query")?;
    let path = args.next().context("expected database path")?;
    ensure!(args.next().is_none(), "unexpected argument");
    match phase.as_str() {
        "load" => load(&path),
        "complete" => complete(Engine::open_existing(path)?),
        "query" => query(Engine::open_existing(path)?),
        _ => anyhow::bail!("unknown phase"),
    }
}

// Wake at most one background worker. Include its final drain in elapsed time.
fn load(path: &str) -> Result<()> {
    ensure!(!std::path::Path::new(path).exists());
    let model = "sentence-transformers/all-MiniLM-L6-v2";
    let options = Options {
        embedding_model: model.into(),
        ..Default::default()
    };
    let db = Engine::with_options(path, options)?;

    let db = std::sync::Arc::new(db);
    let (send, receive) = std::sync::mpsc::sync_channel::<()>(1);
    let worker = {
        let copy = db.clone();
        std::thread::spawn(move || -> Result<usize> {
            let mut n = 0;
            while receive.recv().is_ok() {
                while copy.compact_postings()? {
                    n += 1
                }
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
            while copy.compact_postings()? {
                n += 1
            }
            Ok(n)
        })
    };
    let mut vectors = BufReader::new(fs::File::open("matrix.f32")?);
    let input = BufReader::new(fs::File::open("input.jsonl")?);
    let mut heads = HashMap::<Uuid, Uuid>::new();
    let mut parent_of = HashMap::<Uuid, Option<Uuid>>::new();
    let mut children = HashSet::new();

    let (mut total, mut branches, mut roots, mut bytes, mut vector_count) = (0u64, 0, 0, 0, 0);
    let mut lines = input.lines().peekable();
    let mut samples = Vec::new();
    let mut write_seconds = 0.0;
    let start = Instant::now();
    while lines.peek().is_some() {
        let mut create = vec![];
        let mut batch = vec![];
        for _ in 0..64 {
            let Some(line) = lines.peek() else { break };
            let mut r: Value =
                serde_json::from_str(line.as_ref().map_err(|e| anyhow::anyhow!("{e}"))?)?;
            let parent = serde_json::from_value::<Option<Uuid>>(r["parent"].clone())?;
            if parent.is_some_and(|id| !heads.contains_key(&id)) {
                break;
            }
            lines.next();
            let id = serde_json::from_value::<Uuid>(r["id"].clone())?;
            let tree = serde_json::from_value::<Uuid>(r["tree"].clone())?;
            let when = serde_json::from_value(r["date"].clone())?;
            let session = if let Some(p) = parent.filter(|&x| children.insert(x)) {
                Some(heads[&p])
            } else {
                if parent.is_some() {
                    branches += 1;
                } else {
                    roots += 1;
                }
                create.push(Write::Start(Start {
                    title: format!("Conversation {total}"),
                    from: parent,
                    org_id: Some(format!("org{}", tree.as_u128() % 8)),
                    owner_id: Some(format!("user{}", tree.as_u128() % 512)),
                    updated_at: Some(when),
                    ..Default::default()
                }));
                None
            };
            let body = r["body"].take();
            let text = body.as_str().context("missing body")?;
            bytes += text.len();

            let v = vector(&mut vectors)?;
            let embedding = if r["vector"] == true {
                vector_count += 1;
                Some(v)
            } else {
                None
            };
            let e = Event {
                id,
                kind: r["kind"].as_str().context("missing kind")?.to_string(),
                body,
                meta: json!({"lang":r["lang"]}),
                state: State::Done,
                added_at: Some(when),
                embedding,
            };
            ensure!(parent_of.insert(id, parent).is_none());
            batch.push((id, session, parent, e));
            total += 1;
        }
        ensure!(!batch.is_empty(), "not in parent-first order");
        let now = Instant::now();
        let mut created = group(&db, create)?.into_iter();
        let mut writes = vec![];
        for (id, sid, parent, e) in batch {
            let s = match sid {
                Some(s) => s,
                None => serde_json::from_value(created.next().unwrap()["id"].clone())?,
            };
            heads.insert(id, s);
            writes.push(Write::Append(
                s,
                Batch {
                    expected_head: parent,
                    entities: vec![e],
                    embedding_model: None,
                },
            ));
        }
        let tick = Instant::now();
        group(&db, writes)?;
        samples.push(tick.elapsed().as_secs_f64() * 1000.0);
        let _ = send.try_send(());
        write_seconds += now.elapsed().as_secs_f64();
    }

    drop(send);
    let packed = worker
        .join()
        .map_err(|_| anyhow::anyhow!("packing worker failed"))??;
    let seconds = start.elapsed().as_secs_f64();
    samples.sort_unstable_by(f64::total_cmp);
    let stats = db.stats()?;
    ensure!(
        total == EVENTS as u64
            && vector_count == INITIAL
            && stats["entities"] == total
            && stats["vectors"] == INITIAL
            && stats["sessions"] == branches + roots
            && branches == 34959
            && roots == 10363
            && bytes == 47485534
    );
    println!(
        "{}",
        json!({"events":total,"initial_vectors":vector_count,"forks":branches,"roots":roots,"body_bytes":bytes,
    "seconds":seconds,"write_seconds":write_seconds,"events_per_second":total as f64/seconds,
    "maintenance_steps":packed,"append_groups":samples.len(),"group_p50_ms":samples[samples.len()/2],
    "group_p95_ms":samples[(samples.len()*95).div_ceil(100)-1],"group_p99_ms":samples[(samples.len()*99).div_ceil(100)-1]})
    );
    drop(db);
    let db = Engine::open_existing(path)?;
    ensure!(db.verify()? == EVENTS as u64);
    let mut leaves: Vec<_> = heads
        .keys()
        .copied()
        .filter(|id| !children.contains(id))
        .collect();
    leaves.sort_unstable();
    let mut checks = 0;
    for id in leaves.iter().step_by(43) {
        let ids = db.history(heads[id], 0, 100)?;
        let mut next = Some(*id);
        for e in ids.iter().rev() {
            ensure!(next == Some(serde_json::from_value(e["id"].clone())?));
            next = parent_of[&next.unwrap()];
        }
        ensure!(next.is_none());
        checks += 1;
    }
    println!("{}", json!({"checked_paths":checks}));

    Ok(())
}

fn complete(db: Engine) -> Result<()> {
    ensure!(db.stats()?["pending_embeddings"] == EVENTS - INITIAL);
    let rev = db.revision()?;
    let mut source = BufReader::new(fs::File::open("matrix.f32")?);
    let mut batch = Vec::with_capacity(100);
    let mut n = 0;
    let start = Instant::now();
    for line in BufReader::new(fs::File::open("input.jsonl")?).lines() {
        let row: Value = serde_json::from_str(&line?)?;
        let v = vector(&mut source)?;
        if row["vector"] != true {
            batch.push((serde_json::from_value(row["id"].clone())?, v));
            if batch.len() == 100 {
                n += db.add_embeddings(db.embedding_model(), std::mem::take(&mut batch))?;
            }
        }
    }
    if !batch.is_empty() {
        n += db.add_embeddings(db.embedding_model(), batch)?;
    }
    let seconds = start.elapsed().as_secs_f64();
    ensure!(n == EVENTS - INITIAL && db.revision()? == rev && db.stats()?["vectors"] == EVENTS);
    println!("{}", json!({"added":n,"seconds":seconds}));
    Ok(())
}

// Preserve ranked IDs across engine builds without recording any message text.
fn query(db: Engine) -> Result<()> {
    let mut probes = vec![];
    let mut source = BufReader::new(fs::File::open("matrix.f32")?);
    for line in BufReader::new(fs::File::open("input.jsonl")?).lines() {
        let r: Value = serde_json::from_str(&line?)?;
        let embedding = vector(&mut source)?;
        if r["vector"] != true {
            continue;
        }
        let tree = serde_json::from_value::<Uuid>(r["tree"].clone())?.as_u128();
        let mut words = r["body"]
            .as_str()
            .context("missing text")?
            .split_whitespace();
        let mut prev = "";
        for word in &mut words {
            let ok = (4..20).contains(&word.len()) && word.bytes().all(|b| b.is_ascii_alphabetic());
            if ok && !prev.is_empty() && prev != word {
                probes.push((prev.to_owned(), format!("{prev} {word}"), tree, embedding));
                break;
            }
            prev = if ok { word } else { "" };
        }
        if probes.len() == 32 {
            break;
        }
    }
    ensure!(probes.len() == 32);
    for kind in [
        "keyword",
        "and",
        "phrase",
        "hybrid",
        "hybrid1024",
        "semantic",
        "orgHybrid",
        "ownerAndOrg",
    ] {
        let mut times = vec![];
        let mut first = vec![];
        let mut fingerprint = None;
        let mut n = 0;
        for pass in 0..4 {
            let mut hash = blake3::Hasher::new();
            for (word, pair, tree, vector) in &probes {
                let scoped = matches!(kind, "orgHybrid" | "ownerAndOrg");
                let semantic = kind == "semantic";
                let hybrid = matches!(kind, "hybrid" | "hybrid1024" | "orgHybrid" | "ownerAndOrg");
                let q = Search {
                    q: match kind {
                        "semantic" => String::new(),
                        "phrase" => format!("\"{pair}\""),
                        "and" | "ownerAndOrg" => pair.clone(),
                        _ => word.clone(),
                    },
                    mode: if hybrid {
                        Mode::Hybrid
                    } else if semantic {
                        Mode::Semantic
                    } else {
                        Mode::Keyword
                    },
                    org_id: scoped.then(|| format!("org{}", tree % 8)),
                    owner_id: (kind == "ownerAndOrg").then(|| format!("user{}", tree % 512)),
                    embedding: (semantic || hybrid).then(|| vector.clone()),
                    vector_candidates: (kind == "hybrid1024").then_some(1024),
                    half_life_days: Some(0.01),
                    limit: Some(10),
                    ..Default::default()
                };
                let t = Instant::now();
                let page = db.search(&q)?;
                let ms = t.elapsed().as_secs_f64() * 1e3;
                if pass != 0 {
                    times.push(ms);
                } else {
                    first.push(ms);
                }
                let hits = page["entities"].as_array().unwrap();
                ensure!(!hits.is_empty() && hits.len() <= 10);
                if pass == 0 {
                    n += hits.len();
                }
                hash.update(&[hits.len() as u8]);
                for row in hits {
                    let id = serde_json::from_value::<Uuid>(row["id"].clone())?;
                    hash.update(id.as_bytes());
                }
                for session in page["sessions"].as_array().unwrap() {
                    if scoped {
                        ensure!(session["org_id"] == json!(q.org_id));
                    }
                    if q.owner_id.is_some() {
                        ensure!(session["owner_id"] == json!(q.owner_id));
                    }
                }
            }
            let digest = hash.finalize();
            ensure!(
                *fingerprint.get_or_insert(digest) == digest,
                "unstable ranked entity IDs for {kind}"
            );
        }
        first.sort_unstable_by(f64::total_cmp);
        times.sort_unstable_by(f64::total_cmp);
        println!(
            "{}",
            json!({"operation":kind,"hits":n,"n":times.len(),"first_pass_p50_ms":first[15],"p50_ms":times[47],"p95_ms":times[91],"ordered":fingerprint.unwrap().to_hex().to_string()})
        );
    }
    Ok(())
}
