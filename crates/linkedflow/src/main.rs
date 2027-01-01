// Local, direct opens only. No listener, credentials, or HTTP client.
use anyhow::{Context, Result, bail, ensure};
use linkedflow::*;
use serde_json::{Value, json};
use std::{
    env,
    io::{self, BufRead, Read, Write as _},
    path::Path,
};
use uuid::Uuid;

const BIN: &str = env!("CARGO_BIN_NAME");
const HELP: &str = r#"LinkedFlow stores and searches conversations on local disk.

Usage
  $0 DATABASE.lfdb COMMAND [ARGS]
  $0 --help | -h | help
  $0 --version | -V

Commands

  init [MODEL_ID]               create a local store (default MiniLM)
  new TITLE                     create session, print ID
  create                        session JSON on stdin, optional updatedAt and from
  fork ENTITY TITLE             branch including this event, print ID
  append SESSION                ingest JSONL from stdin, print head
  batch SESSION                 atomic append with expectedHead JSON on stdin
  insert SESSION                splice missing event using JSON on stdin
  patch ENTITY                  patch metadata using JSON on stdin
  update SESSION                change org, owner or state using JSON on stdin

  ls [waiting]                  recent sessions with previews
  feed                          filtered session list JSON on stdin
  session SESSION               current head, activity and state
  context SESSION [TOKENS]      newest events within a budget (default 400000)
  show SESSION [AFTER_DEPTH]    print history as JSONL
  page SESSION AFTER COUNT [REV] one bounded JSON page
  get ENTITY                    read entity and branches
  search TERMS                  keyword and quoted phrase search
  query                         hybrid/vector search JSON on stdin
  changes [CURSOR]              read up to 100 committed changes

  stats                         show store identity, format, upgrade status and counts
  space                         measure catalog tables and local files
  maintain                      pack keyword runs and reclaim pages if worthwhile
  verify                        check catalog, keyword blocks and transcript integrity
  upgrade                       convert a backed-up catalog offline
  compact                       pack keyword runs and force page compaction
  repack NEW_DIRECTORY          combine small frames in a verified local copy with a new UUID
  flush-index                   publish all deferred body terms
  rebuild-filters               rebuild scalar filters from stored metadata
  backup FILE.lfpack            verify a local store and write a portable snapshot
  restore FILE.lfpack [MAX_BYTES [MAX_SEGMENTS]]
                                restore to a new DATABASE.lfdb

Set LF_EXPECTED_STORE_ID to pin commands to an existing store UUID.

Examples
  $0 work.lfdb init
  sid=$($0 work.lfdb new "Investigate retries")
  echo '{"kind":"user","body":"Check retries"}' | $0 work.lfdb append "$sid"
  $0 work.lfdb search retries
  $0 work.lfdb show "$sid""#;
const MODEL: &str = "sentence-transformers/all-MiniLM-L6-v2";

fn input<T: serde::de::DeserializeOwned>() -> Result<T> {
    let mut bytes = Vec::new();
    io::stdin()
        .take((MAX_REQUEST + 1) as u64)
        .read_to_end(&mut bytes)?;
    ensure!(bytes.len() <= MAX_REQUEST, "input too large");
    ensure!(
        !bytes.iter().all(u8::is_ascii_whitespace),
        "expected JSON on stdin"
    );
    serde_json::from_slice(&bytes).context("invalid JSON input on stdin")
}

// println! panics once the reader of a pipe has left.
macro_rules! print_line {
    ($($line:tt)*) => { writeln!(io::stdout(), $($line)*) };
}

fn ingest(db: &Engine, id: Uuid) -> Result<()> {
    let mut head = serde_json::from_value(db.session_preview(id, 0)?["head"].take())?;
    let mut batch = Vec::new();
    let mut bytes = 0;
    let mut stdin = io::stdin().lock();
    let mut buf = Vec::new();
    let mut received = false;
    let mut line = 0;
    loop {
        buf.clear();
        let size = stdin
            .by_ref()
            .take((MAX_REQUEST + 1) as u64)
            .read_until(b'\n', &mut buf)?;
        line += 1;
        ensure!(size <= MAX_REQUEST, "line {line} is larger than 4 MiB");
        if !batch.is_empty() && (size == 0 || batch.len() == 100 || bytes + size > 3_900_000) {
            let out = db.write(Write::Append(
                id,
                Batch {
                    expected_head: head,
                    entities: std::mem::take(&mut batch),
                    embedding_model: None,
                },
            ))?;
            head = serde_json::from_value(out["head"].clone())?;
            print_line!("{}", out["head"].as_str().context("missing head")?)?;
            bytes = 0;
        }
        if size == 0 {
            ensure!(received, "append expects one or more JSON events on stdin");
            break;
        }
        if buf.iter().all(u8::is_ascii_whitespace) {
            continue;
        }
        let mut fields: serde_json::Map<String, Value> = serde_json::from_slice(&buf)
            .with_context(|| format!("line {line} is not a JSON object"))?;
        fields.entry("id").or_insert_with(|| json!(Uuid::new_v4()));
        let e: Event = serde_json::from_value(fields.into())
            .with_context(|| format!("line {line} is not an event"))?;
        bytes += size;
        batch.push(e);
        received = true;
    }
    Ok(())
}

// Local encoder protocol. Hold the exclusive handle once for the backfill.
fn enrich(db: &Engine, model: &str) -> Result<()> {
    ensure!(model == db.embedding_model(), "model mismatch");
    let mut reader = io::stdin().lock();
    loop {
        let rows = db.pending_embeddings(16)?;
        print_line!(
            "{}",
            json!(rows.iter().map(|r| &r.text).collect::<Vec<_>>())
        )?;
        io::stdout().flush()?;
        if rows.is_empty() {
            break;
        }
        let mut line = String::new();
        reader.by_ref().take(1 << 20).read_line(&mut line)?;
        let vectors: Vec<Vec<f32>> = serde_json::from_str(&line)?;
        ensure!(vectors.len() == rows.len(), "wrong vector count");
        db.add_embeddings(model, rows.iter().map(|r| r.id).zip(vectors).collect())?;
    }
    Ok(())
}
fn main() -> Result<()> {
    let result = run();
    // Stop quietly when the reader of a pipe has seen enough (`lf ... | head`),
    // with the status a shell reports for it: `append` may have input left.
    if let Err(e) = &result
        && let Some(e) = e.downcast_ref::<io::Error>()
        && e.kind() == io::ErrorKind::BrokenPipe
    {
        std::process::exit(141);
    }
    result
}

fn run() -> Result<()> {
    let args = env::args().skip(1).collect::<Vec<_>>();
    for arg in args.iter().take(2) {
        match arg.as_str() {
            "--help" | "-h" | "help" => {
                print_line!("{}", HELP.replace("$0", BIN))?;
                return Ok(());
            }
            "--version" | "-V" => {
                print_line!("{BIN} {}", env!("CARGO_PKG_VERSION"))?;
                return Ok(());
            }
            _ => {}
        }
    }
    ensure!(
        args.len() >= 2,
        "expected {BIN} DATABASE.lfdb COMMAND, see {BIN} --help"
    );
    let path = Path::new(&args[0]);
    let command = args[1].as_str();
    let arg = || {
        args.get(2)
            .with_context(|| format!("missing argument for {command}, see {BIN} --help"))
    };
    let id = || {
        arg()?
            .parse::<Uuid>()
            .with_context(|| format!("{command} expects a UUID"))
    };
    let after = |i| -> Result<u64> {
        Ok(args
            .get(i)
            .map(|n: &String| n.parse())
            .transpose()?
            .unwrap_or_default())
    };
    let expected = env::var_os("LF_EXPECTED_STORE_ID")
        .map(|value| {
            value
                .to_str()
                .context("invalid LF_EXPECTED_STORE_ID")?
                .parse::<Uuid>()
                .context("invalid LF_EXPECTED_STORE_ID")
        })
        .transpose()?;
    ensure!(
        expected.is_none() || !matches!(command, "restore" | "init"),
        "LF_EXPECTED_STORE_ID requires an existing store"
    );
    if command == "upgrade" {
        ensure!(args.len() == 2, "unexpected upgrade arguments");
        let version = Engine::upgrade_catalog(path, expected)?;
        print_line!("{}", json!({"version": version}))?;
        return Ok(());
    }
    if command == "restore" {
        ensure!(args.len() <= 5, "unexpected restore arguments");
        let cap = |i: usize| -> Result<u64> {
            Ok(args
                .get(i)
                .map(|s| s.parse())
                .transpose()?
                .unwrap_or(u64::MAX))
        };
        return Engine::restore_with_limits(arg()?, path, cap(3)?, cap(4)?);
    }
    if command == "init" {
        ensure!(!path.try_exists()?, "init requires a new path");
        let db = Engine::with_options(
            path,
            Options {
                embedding_model: args.get(2).map(String::as_str).unwrap_or(MODEL).into(),
                ..Default::default()
            },
        )?;
        print_line!("{}", db.stats()?)?;
        return Ok(());
    }
    let mut db = match expected {
        Some(store) => Engine::open_existing_pinned(path, store)?,
        None => Engine::open_existing(path)?,
    };
    let result = match command {
        "new" | "fork" => {
            let from = if command == "fork" { Some(id()?) } else { None };
            let title = args[2 + usize::from(from.is_some())..].join(" ");
            ensure!(!title.trim().is_empty(), "{command} expects a title");
            let s = db.write(Write::Start(Start {
                title,
                from,
                ..Default::default()
            }))?;
            print_line!("{}", s["id"].as_str().context("missing id")?)?;
            return Ok(());
        }
        "create" => db.write(Write::Start(input()?))?,
        "insert" => db.write(Write::Insert(id()?, Box::new(input()?)))?,
        "patch" => db.write(Write::Patch(id()?, input()?))?,
        "update" => db.write(Write::Update(id()?, input()?))?,
        "feed" => {
            #[derive(serde::Deserialize)]
            #[serde(rename_all = "camelCase", deny_unknown_fields)]
            struct Feed {
                org_id: Option<String>,
                #[serde(alias = "userId")]
                owner_id: Option<String>,
                limit: Option<usize>,
                before: Option<Uuid>,
                latest: Option<usize>,
                waiting: Option<bool>,
            }
            let f: Feed = input()?;
            json!(db.scoped_sessions(
                f.limit.unwrap_or(20),
                f.waiting.unwrap_or(false),
                f.before,
                f.latest.unwrap_or(10),
                f.org_id.as_deref(),
                f.owner_id.as_deref()
            )?)
        }
        "session" => db.session_preview(id()?, 0)?,
        "context" => {
            ensure!(args.len() <= 4, "unexpected context arguments");
            db.context(id()?, args.get(3).map(|n| n.parse()).transpose()?)?
        }
        "page" => json!(db.history_at(
            id()?,
            args.get(5).map(|s| s.parse()).transpose()?,
            after(3)?,
            args.get(4).context("missing page size")?.parse()?,
            4 << 20,
            false
        )?),
        "append" => return ingest(&db, id()?),
        "batch" => db.write(Write::Append(id()?, input()?))?,
        "ls" => {
            let waiting = match args.get(2).map(String::as_str) {
                None => false,
                Some("waiting") => true,
                Some(other) => bail!("ls takes only waiting, not {other}"),
            };
            json!(db.sessions(20, waiting, None)?)
        }
        "get" => db.entity(id()?)?,
        "show" => {
            let mut depth = after(3)?;
            let id = id()?;
            loop {
                let rows = db.history_at(id, None, depth, 100, 4 << 20, false)?;
                if rows.is_empty() {
                    break;
                }
                for row in rows {
                    print_line!("{row}")?;
                    depth += 1;
                }
            }
            return Ok(());
        }
        "search" => {
            let q = args[2..].join(" ");
            ensure!(!q.trim().is_empty(), "search expects one or more terms");
            db.search(&Search {
                q,
                ..Default::default()
            })?
        }
        "query" => db.search(&input()?)?,
        "changes" => json!(db.changes(after(2)?, 100)?),
        "embed-stdio" => return enrich(&db, arg()?),
        "stats" => db.stats()?,
        "space" => db.space()?,
        "maintain" => db.maintain()?,
        "flush-index" => json!({"indexed_through":db.flush_text_index()?}),
        "verify" => json!({"verified":db.verify()?}),
        "rebuild-filters" => json!({"metadata_rows":db.rebuild_filters()?}),
        "compact" => json!({"compacted":db.compact()?}),
        "repack" => {
            ensure!(
                args.len() == 3,
                "repack expects a new destination directory"
            );
            return db.repack(arg()?);
        }
        "backup" => return db.backup(arg()?),
        _ => bail!("unknown command {command}, see {BIN} --help"),
    };
    print_line!("{result}")?;
    Ok(())
}
